# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Partition-scoped invalidation; window results are loaded from the database."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from decimal import Decimal
from threading import RLock
from typing import Any, Iterable, Sequence, TYPE_CHECKING
from uuid import uuid4

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from smplcache.context import _digest, _typed
from smplcache.smplcache import (
    Certificate,
    Decision,
    DecisionKind,
    QueryShape,
    WriteEvent,
    normalize_relation,
    _ambiguous_relation,
)
from smplcache.stateful_spec import exact_value_key

if TYPE_CHECKING:
    from smplcache.store_adapter import SmplCacheStore


@dataclass(frozen=True)
class WindowShape:
    source: QueryShape
    sql: str
    dialect: str
    partition_cols: tuple[str, ...]
    partition_positions: tuple[int, ...]
    output_width: int
    text_columns: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        if (
            not self.source.is_supported
            or self.source.context_keys
            or self.source.agg_fn is not None
            or self.source.topk is not None
            or self.source.group_cols
            or not self.partition_cols
            or len(set(self.partition_cols)) != len(self.partition_cols)
            or len(self.partition_positions) != len(self.partition_cols)
            or any(
                type(p) is not int or not 0 <= p < self.output_width
                for p in self.partition_positions
            )
            or not self.text_columns <= set(self.partition_cols)
        ):
            raise ValueError("window_profile_not_admitted")

    @property
    def name(self) -> str:
        return self.source.name

    @property
    def relation(self) -> str:
        return self.source.relation

    def partition_key(self, values: Sequence[Any]) -> tuple[Any, ...]:
        if isinstance(values, (str, bytes)) or len(values) != len(self.partition_cols):
            raise ValueError("window_partition_arity")
        atoms = []
        for col, value in zip(self.partition_cols, values):
            if value is None:
                atoms.append(("null",))
                continue
            kind, atom = exact_value_key(
                value, "ascii_binary" if col in self.text_columns else None
            )
            if (col in self.text_columns) != (kind == "text"):
                raise TypeError("window_partition_type_mismatch")
            # Canonical SQL numeric equality, independent of Decimal context/scale.
            atoms.append(
                (kind, atom) if kind == "text" else (kind, *atom.as_integer_ratio())
            )
        return tuple(atoms)


@dataclass(frozen=True)
class WindowExtractorResult:
    is_supported: bool
    reason: str = ""
    shape: WindowShape | None = None


def _only_args(node: exp.Expression, allowed: set[str]) -> None:
    if any(v for k, v in node.args.items() if k not in allowed):
        raise ValueError("window_modifier_not_admitted:" + type(node).__name__)


def parse_window_sql(
    sql: str,
    *,
    dialect: str = "postgres",
    name: str = "window_shape",
    unique_key: Iterable[str] = (),
    text_columns: Iterable[str] = (),
    security_cols: Iterable[str] = (),
) -> WindowExtractorResult:
    from smplcache.extractor import parse_sql, _has_sql_comment_outside_strings

    dialect = "tsql" if dialect == "mssql" else dialect
    try:
        if not isinstance(sql, str) or not sql.strip():
            raise ValueError("EmptyStatement")
        if _has_sql_comment_outside_strings(sql):
            raise ValueError("Comment")
        statements = sqlglot.parse(
            sql, read=dialect, error_level=sqlglot.ErrorLevel.RAISE
        )
        if len(statements) != 1 or type(statements[0]) is not exp.Select:
            raise ValueError("window_single_select_required")
        root = statements[0]
        assert isinstance(root, exp.Select)
        _only_args(root, {"expressions", "from_", "from", "where"})
        if any(
            (type(n) is exp.Identifier and n.quoted) or n.comments for n in root.walk()
        ):
            raise ValueError("QuotedIdentifier_or_Comment")
        projections: list[str | None] = []
        partition: tuple[str, ...] | None = None
        windows = []
        unique = frozenset(c.lower() for c in unique_key)
        for item in root.expressions:
            target = item.this if type(item) is exp.Alias else item
            if type(target) is exp.Column and type(target.this) is exp.Identifier:
                projections.append(target.name.lower())
                continue
            projections.append(None)
            if type(target) is not exp.Window:
                raise ValueError("window_projection_not_admitted")
            windows.append(target)
            _only_args(target, {"this", "partition_by", "order", "spec", "over"})
            if target.args.get("over") != "OVER":
                raise ValueError("window_over_required")
            parts = target.args.get("partition_by") or []
            if not parts or any(
                type(p) is not exp.Column or type(p.this) is not exp.Identifier
                for p in parts
            ):
                raise ValueError("window_partition_columns_required")
            cols = tuple(p.name.lower() for p in parts)
            if partition is not None and cols != partition:
                raise ValueError("window_mixed_partitions_not_admitted")
            partition = cols
            function = target.this
            ranking = type(function) in (exp.RowNumber, exp.Rank, exp.DenseRank)
            if ranking:
                _only_args(function, set())
            elif type(function) in (exp.Sum, exp.Count, exp.Min, exp.Max):
                _only_args(
                    function,
                    {"this", "big_int"} if type(function) is exp.Count else {"this"},
                )
                if not (
                    type(function.this) is exp.Column
                    and type(function.this.this) is exp.Identifier
                ) and not (
                    type(function) is exp.Count and type(function.this) is exp.Star
                ):
                    raise ValueError("window_argument_not_admitted")
                if type(function.this) is exp.Star:
                    _only_args(function.this, set())
            else:
                raise ValueError("window_function_not_admitted")
            order = target.args.get("order")
            order_cols = set()
            if order is not None:
                if type(order) is not exp.Order:
                    raise ValueError("window_order_not_admitted")
                _only_args(order, {"expressions"})
                for term in order.expressions:
                    if (
                        type(term) is not exp.Ordered
                        or type(term.this) is not exp.Column
                        or type(term.this.this) is not exp.Identifier
                    ):
                        raise ValueError("window_order_columns_required")
                    _only_args(term, {"this", "desc", "nulls_first"})
                    order_cols.add(term.this.name.lower())
            if ranking and not order_cols:
                raise ValueError("window_rank_order_required")
            if type(function) is exp.RowNumber and (
                not unique or not unique <= order_cols
            ):
                raise ValueError("window_row_number_total_order_required")
            frame = target.args.get("spec")
            if frame is not None:
                if (
                    ranking
                    or not order_cols
                    or type(frame) is not exp.WindowSpec
                    or frame.args.get("kind") != "ROWS"
                ):
                    raise ValueError("window_frame_not_admitted")
                _only_args(frame, {"kind", "start", "start_side", "end", "end_side"})
                for side in ("start", "end"):
                    bound = frame.args.get(side)
                    direction = frame.args.get(side + "_side")
                    if isinstance(bound, exp.Expression):
                        if (
                            type(bound) is not exp.Literal
                            or not bound.is_int
                            or int(bound.this) < 0
                            or direction not in ("PRECEDING", "FOLLOWING")
                        ):
                            raise ValueError("window_frame_bound_not_admitted")
                    elif bound not in (None, "UNBOUNDED", "CURRENT ROW"):
                        raise ValueError("window_frame_bound_not_admitted")
        if not windows or partition is None:
            raise ValueError("window_required")
        if any(c not in projections for c in partition):
            raise ValueError("window_partition_must_be_projected")
        # Validate every source reference and the WHERE through the ordinary parser.
        shadow = root.copy()
        shadow.set("expressions", [c.copy() for c in root.find_all(exp.Column)])
        result = parse_sql(
            shadow.sql(dialect=dialect),
            dialect=dialect,
            name=name,
            security_cols=security_cols,
        )
        if not result.is_supported or result.shape is None or result.shape.context_keys:
            raise ValueError("window_source_not_admitted:" + result.reason)
        table = next(root.find_all(exp.Table))
        if table.alias and any(
            c.table and c.table.lower() != table.alias.lower()
            for c in root.find_all(exp.Column)
        ):
            raise ValueError("window_unknown_qualifier")
        shape = WindowShape(
            result.shape,
            root.sql(dialect=dialect),
            dialect,
            partition,
            tuple(projections.index(c) for c in partition),
            len(projections),
            frozenset(c.lower() for c in text_columns),
        )
        return WindowExtractorResult(True, shape=shape)
    except (SqlglotError, TypeError, ValueError, StopIteration) as exc:
        return WindowExtractorResult(False, str(exc))


def _window_certificate(shape: WindowShape, event: WriteEvent) -> Certificate:
    return Certificate(
        shape.name,
        str(event.event_id),
        event.relation,
        DecisionKind.INVALIDATE,
        "",
        boundary_clock=event.boundary_clock,
        operation=event.operation,
        old_image_complete=bool(event.old_image_complete),
        new_image_complete=bool(event.new_image_complete),
        changed_cols_complete=bool(event.changed_cols_complete),
        required_evidence=list(shape.partition_cols),
    )


def window_affected_partitions(
    shape: WindowShape, event: WriteEvent
) -> tuple[Decision, frozenset[tuple[Any, ...]] | None]:
    """None means invalidate every partition; an empty set preserves all."""
    cert = _window_certificate(shape, event)
    rel = normalize_relation(event.relation)
    if (
        rel not in ("", "*")
        and rel != shape.relation
        and not _ambiguous_relation(shape.relation, rel)
    ):
        return Decision.preserve("unrelated_relation", cert), frozenset()
    if rel != shape.relation:
        return Decision.invalidate("ambiguous_relation", cert), None
    if event.schema_change or event.operation not in ("INSERT", "UPDATE", "DELETE"):
        return Decision.invalidate("window_global_change", cert), None
    old = {str(k).lower(): v for k, v in event.old.items()}
    new = {str(k).lower(): v for k, v in event.new.items()}
    unavailable = {str(c).lower() for c in event.unavailable_cols}
    if shape.source.security_cols & (event.derived_changed_cols() | unavailable):
        return Decision.invalidate("security_column_changed", cert), None
    op = event.operation
    if (
        (op == "INSERT" and (old or not new))
        or (op == "DELETE" and (new or not old))
        or (op == "UPDATE" and (not old or not new))
    ):
        return Decision.invalidate("invalid_event_payload", cert), None
    if (
        (op in ("UPDATE", "DELETE") and event.old_image_complete is False)
        or (op in ("UPDATE", "INSERT") and event.new_image_complete is False)
        or unavailable & set(shape.partition_cols)
    ):
        return Decision.invalidate("window_partition_evidence_missing", cert), None
    images = [r for r in (old, new) if r]
    cert.available_evidence = sorted(set.intersection(*(set(r) for r in images)))
    if any(not set(shape.partition_cols) <= r.keys() for r in images):
        return Decision.invalidate("window_partition_evidence_missing", cert), None
    try:
        affected = frozenset(
            shape.partition_key(tuple(r[c] for c in shape.partition_cols))
            for r in images
        )
    except (TypeError, ValueError):
        return Decision.invalidate("window_partition_type_unverified", cert), None
    return Decision.invalidate("window_partition_changed", cert), affected


@dataclass(frozen=True)
class WindowLoadTicket:
    key: str
    epoch: int
    nonce: str


class WindowPartitionedCache:
    """One owner, committed ordered CDC, guarded rereads; no window REPAIR."""

    def __init__(
        self,
        shape: WindowShape,
        *,
        source_id: str = "default",
        store: SmplCacheStore | None = None,
    ) -> None:
        from smplcache.store_adapter import InMemoryStoreAdapter

        if (
            not isinstance(shape, WindowShape)
            or type(source_id) is not str
            or not source_id
        ):
            raise ValueError("window_owner_profile_required")
        self.shape = shape
        self.store = store if store is not None else InMemoryStoreAdapter()
        self._namespace = (
            "smplwin:" + _digest(_typed((shape, source_id))) + ":" + uuid4().hex
        )
        self._keys: dict[tuple[Any, ...], str] = {}
        self._loads: dict[str, WindowLoadTicket] = {}
        self._load_parts: dict[str, tuple[Any, ...]] = {}
        self._events: dict[str, tuple[str, dict[str, Decision]]] = {}
        self._epoch = 0
        self._failed = False
        self._lock = RLock()

    def _ready(self) -> None:
        if self._failed:
            raise RuntimeError("window_publication_recovery_required")

    def _key(self, partition: Sequence[Any]) -> tuple[tuple[Any, ...], str]:
        atom = self.shape.partition_key(partition)
        return atom, self._namespace + ":" + _digest(_typed(atom))

    def get(self, partition: Sequence[Any]) -> Any | None:
        with self._lock:
            self._ready()
            atom, key = self._key(partition)
            if atom not in self._keys:
                return None
            stored = self.store.get(key)
            return (
                None
                if stored is None
                else [deepcopy(stored[i]) for i in sorted(stored)]
            )

    def begin_load(self, partition: Sequence[Any]) -> WindowLoadTicket:
        with self._lock:
            self._ready()
            atom, key = self._key(partition)
            ticket = WindowLoadTicket(key, self._epoch, uuid4().hex)
            self._loads[key] = ticket
            self._load_parts[key] = atom
            return ticket

    def finish_load(
        self, ticket: WindowLoadTicket, rows: Sequence[Sequence[Any]]
    ) -> None:
        with self._lock:
            self._ready()
            if self._loads.get(ticket.key) != ticket or ticket.epoch != self._epoch:
                raise ValueError("window_stale_or_foreign_load")
            atom = self._load_parts[ticket.key]
            staged = [tuple(row) for row in rows]
            for row in staged:
                if (
                    len(row) != self.shape.output_width
                    or self.shape.partition_key(
                        tuple(row[p] for p in self.shape.partition_positions)
                    )
                    != atom
                ):
                    raise ValueError("window_result_partition_mismatch")
                for value in row:
                    if (
                        value is not None
                        and type(value) not in (int, str, bool)
                        and not (isinstance(value, Decimal) and value.is_finite())
                    ):
                        raise TypeError("window_result_value_not_admitted")
            try:
                self.store.set(ticket.key, dict(enumerate(deepcopy(staged))))
            except Exception:
                self._failed = True
                raise
            self._keys[atom] = ticket.key
            del self._loads[ticket.key]
            del self._load_parts[ticket.key]

    def apply(self, event: WriteEvent) -> dict[str, Decision]:
        with self._lock:
            self._ready()
            if not event.event_id or str(event.event_id) == "unknown":
                self._failed = True
                raise ValueError("window_event_identity_required")
            try:
                signature = _digest(_typed(event))
                event_id = str(event.event_id)
                previous = self._events.get(event_id)
                if previous is not None:
                    if previous[0] != signature:
                        raise ValueError("window_conflicting_event")
                    return deepcopy(previous[1])
                decision, affected = window_affected_partitions(self.shape, event)
                self._epoch += 1
                self._loads.clear()
                self._load_parts.clear()
                remaining = dict(self._keys)
                results = {}
                for atom, key in self._keys.items():
                    if affected is None or atom in affected:
                        current = deepcopy(decision)
                        remaining.pop(atom)
                    else:
                        current = Decision.preserve(
                            (
                                "unrelated_relation"
                                if decision.reason == "unrelated_relation"
                                else "window_other_partition"
                            ),
                            deepcopy(decision.certificate),
                        )
                    self.store.apply_certified_decision(key, current)
                    results[key] = current
                self._keys = remaining
                self._events[event_id] = (signature, deepcopy(results))
                return results
            except Exception:
                self._failed = True
                raise
