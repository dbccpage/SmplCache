# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Exact two-branch SQL bags with signed integer multiplicities.

Source rows are retained by declared primary key. No sketch or lossy arithmetic
participates in admission, equality, or count cancellation.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Iterable, Mapping, Sequence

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
    certify_event,
    normalize_relation,
    _ambiguous_relation,
)
from smplcache.stateful_spec import exact_value_key


@dataclass(frozen=True)
class SetBranch:
    shape: QueryShape
    columns: tuple[str, ...]
    primary_key: str = "id"


@dataclass(frozen=True)
class SetOperationShape:
    branches: tuple[SetBranch, SetBranch]
    operator: str
    text_positions: frozenset[int] = frozenset()
    name: str = "set_shape"

    def __post_init__(self) -> None:
        if (
            self.operator not in ("UNION ALL", "UNION", "INTERSECT", "EXCEPT")
            or len(self.branches) != 2
        ):
            raise ValueError("set_operator_not_admitted")
        width = len(self.branches[0].columns)
        if (
            not width
            or len(self.branches[1].columns) != width
            or any(
                type(i) is not int or not 0 <= i < width for i in self.text_positions
            )
        ):
            raise ValueError("set_projection_arity_mismatch")
        for branch in self.branches:
            q = branch.shape
            if (
                not q.is_supported
                or q.agg_fn is not None
                or q.group_cols
                or q.context_keys
                or q.topk is not None
                or q.having is not None
                or q.count_distinct
                or q.aggregate_filter is not None
                or not branch.primary_key
            ):
                raise ValueError("set_branch_composition_not_admitted")
        if (
            self.branches[0].shape.relation == self.branches[1].shape.relation
            and self.branches[0].primary_key != self.branches[1].primary_key
        ):
            raise ValueError("set_primary_key_disagreement")

    def relations(self) -> frozenset[str]:
        return frozenset(normalize_relation(b.shape.relation) for b in self.branches)

    @property
    def relation(self) -> str:
        """Representative relation for transaction-level certificate labels only."""
        return self.branches[0].shape.relation

    def table_required_evidence(
        self, relation: str, pk_col: str = "id"
    ) -> frozenset[str]:
        return frozenset(
            c
            for b in self.branches
            if normalize_relation(b.shape.relation) == normalize_relation(relation)
            for c in (set(b.columns) | b.shape.required_evidence() | {b.primary_key})
        )


@dataclass(frozen=True)
class SetExtractorResult:
    is_supported: bool
    reason: str = ""
    shape: SetOperationShape | None = None


def certify_set_event(shape: SetOperationShape, event: WriteEvent) -> Decision:
    cert = Certificate(
        shape=shape.name,
        event_id=str(event.event_id),
        relation=event.relation,
        decision_kind=DecisionKind.INVALIDATE,
        reason_code="",
        boundary_clock=event.boundary_clock,
    )
    rel = normalize_relation(event.relation)
    if (
        rel not in ("", "*")
        and rel not in shape.relations()
        and not any(_ambiguous_relation(r, rel) for r in shape.relations())
    ):
        return Decision.preserve("unrelated_relation", cert)
    return Decision.invalidate("set_multiplicity_state_required", cert)


def parse_set_sql(
    sql: str,
    *,
    dialect: str = "postgres",
    name: str = "set_shape",
    primary_keys: Mapping[str, str] | None = None,
    text_positions: Iterable[int] = (),
) -> SetExtractorResult:
    from smplcache.extractor import parse_sql, _has_sql_comment_outside_strings

    if not isinstance(sql, str) or not sql.strip():
        return SetExtractorResult(False, "EmptyStatement")
    dialect = "tsql" if dialect == "mssql" else dialect
    text_positions = frozenset(text_positions)
    try:
        if _has_sql_comment_outside_strings(sql):
            raise ValueError("Comment")
        statements = sqlglot.parse(
            sql, read=dialect, error_level=sqlglot.ErrorLevel.RAISE
        )
        if len(statements) != 1:
            raise ValueError("MultiStatement")
        root = statements[0]
        if not isinstance(root, (exp.Union, exp.Intersect, exp.Except)):
            raise ValueError("set_operator_required")
        if any(
            v
            for k, v in root.args.items()
            if k not in ("this", "expression", "distinct")
        ):
            raise ValueError("set_modifier_not_admitted")
        operator = (
            "UNION"
            if type(root) is exp.Union
            else "INTERSECT" if type(root) is exp.Intersect else "EXCEPT"
        )
        if root.args.get("distinct") is False:
            if operator != "UNION":
                raise ValueError("set_all_variant_not_admitted")
            operator += " ALL"
        branches = []
        for branch in (root.this, root.expression):
            if type(branch) is not exp.Select:
                raise ValueError("set_two_leaf_branches_required")
            result = parse_sql(
                branch.sql(dialect=dialect),
                dialect=dialect,
                name=name,
                text_profile="ascii_binary" if tuple(text_positions) else None,
            )
            if not result.is_supported or result.shape is None:
                raise ValueError("set_branch:" + result.reason)
            columns = []
            for target in branch.expressions:
                col = target.this if type(target) is exp.Alias else target
                if type(col) is not exp.Column or type(col.this) is not exp.Identifier:
                    raise ValueError("set_projection_must_be_column")
                columns.append(col.name.lower())
            rel = result.shape.relation
            branches.append(
                SetBranch(
                    result.shape,
                    tuple(columns),
                    (primary_keys or {}).get(rel, "id").lower(),
                )
            )
        shape = SetOperationShape(
            (branches[0], branches[1]), operator, frozenset(text_positions), name
        )
        return SetExtractorResult(True, shape=shape)
    except (SqlglotError, TypeError, ValueError) as exc:
        return SetExtractorResult(False, str(exc))


class SetCache:
    def __init__(self, shape: SetOperationShape) -> None:
        self.shape = shape
        self._identity = _digest(_typed(shape))
        self.rows: dict[str, dict[Any, dict[str, Any]]] = {
            rel: {} for rel in shape.relations()
        }
        self.counts: tuple[dict[tuple[Any, ...], int], dict[tuple[Any, ...], int]] = (
            {},
            {},
        )
        # Tuple -> multiplicity; NULL is not distinct from NULL in SQL set operators.
        self.values: dict[tuple[Any, ...], int] = {}
        self.is_invalidated = True

    def invalidate(self) -> None:
        self.is_invalidated = True
        self.values.clear()
        self.counts = ({}, {})
        self.rows = {rel: {} for rel in self.shape.relations()}

    def _row(self, relation: str, raw: Mapping[str, Any]) -> tuple[Any, dict[str, Any]]:
        lower = {str(k).lower(): v for k, v in raw.items()}
        required = self.shape.table_required_evidence(relation)
        if not required <= lower.keys():
            raise ValueError("set_incomplete_evidence")
        row = {c: lower[c] for c in required}
        branch = next(
            b
            for b in self.shape.branches
            if normalize_relation(b.shape.relation) == relation
        )
        if row[branch.primary_key] is None:
            raise ValueError("set_primary_key_missing")
        key = exact_value_key(row[branch.primary_key], "ascii_binary")
        for b in self.shape.branches:
            if normalize_relation(b.shape.relation) == relation:
                self._projection(b, row)
                b.shape.predicate.matches(row)
        return key, row

    def _projection(self, branch: SetBranch, row: Mapping[str, Any]) -> tuple[Any, ...]:
        values: list[Any] = []
        for pos, col in enumerate(branch.columns):
            value = row[col]
            if value is None:
                values.append(None)
                continue
            text = pos in self.shape.text_positions
            key = exact_value_key(value, "ascii_binary" if text else None)
            if key[0] != ("text" if text else "number"):
                raise ValueError("set_column_type_profile_mismatch")
            values.append(key[1])
        return tuple(values)

    def _multiplicity(self, row: tuple[Any, ...]) -> int:
        left, right = self.counts[0].get(row, 0), self.counts[1].get(row, 0)
        if self.shape.operator == "UNION ALL":
            return left + right
        if self.shape.operator == "UNION":
            return int(left + right > 0)
        if self.shape.operator == "INTERSECT":
            return int(left > 0 and right > 0)
        return int(left > 0 and right == 0)

    def _delta(
        self, rel: str, row: Mapping[str, Any], weight: int
    ) -> set[tuple[Any, ...]]:
        touched = set()
        for index, branch in enumerate(self.shape.branches):
            if normalize_relation(
                branch.shape.relation
            ) != rel or not branch.shape.predicate.matches(row):
                continue
            value = self._projection(branch, row)
            count = self.counts[index].get(value, 0) + weight
            if count < 0:
                raise ValueError("set_negative_multiplicity")
            if count:
                self.counts[index][value] = count
            else:
                self.counts[index].pop(value, None)
            touched.add(value)
        return touched

    def _publish(self, touched: Iterable[tuple[Any, ...]]) -> None:
        for row in touched:
            count = self._multiplicity(row)
            if count:
                self.values[row] = count
            else:
                self.values.pop(row, None)

    @classmethod
    def from_tables(
        cls, shape: SetOperationShape, tables: Mapping[str, Sequence[Mapping[str, Any]]]
    ) -> SetCache:
        cache = cls(shape)
        cache.rebuild(tables)
        return cache

    def rebuild(self, tables: Mapping[str, Sequence[Mapping[str, Any]]]) -> None:
        self.invalidate()
        candidate = SetCache(self.shape)
        if set(tables) != self.shape.relations():
            raise ValueError("set_complete_snapshot_required")
        touched = set()
        for rel, rows in tables.items():
            for raw in rows:
                pk, row = candidate._row(rel, raw)
                if pk in candidate.rows[rel]:
                    raise ValueError("set_duplicate_primary_key")
                candidate.rows[rel][pk] = row
                touched.update(candidate._delta(rel, row, 1))
        candidate._publish(touched)
        candidate.is_invalidated = False
        self.__dict__.update(candidate.__dict__)

    def process(self, event: WriteEvent) -> Decision:
        rel = normalize_relation(event.relation)
        cert = Certificate(
            shape=self.shape.name,
            event_id=str(event.event_id),
            relation=rel,
            decision_kind=DecisionKind.PRESERVE,
            reason_code="",
            boundary_clock=event.boundary_clock,
        )
        if self._identity != _digest(_typed(self.shape)):
            self.invalidate()
            return Decision.invalidate("set_shape_mismatch", cert)
        if rel not in self.shape.relations():
            if rel in ("", "*") or any(
                _ambiguous_relation(r, rel) for r in self.shape.relations()
            ):
                self.invalidate()
                return Decision.invalidate("ambiguous_relation", cert)
            return Decision.preserve("unrelated_relation", cert)
        if self.is_invalidated:
            return Decision.invalidate("set_state_invalidated", cert)
        for branch in self.shape.branches:
            if normalize_relation(branch.shape.relation) != rel:
                continue
            # Reuse the row/evidence/security gate. The count result itself does
            # not decide set membership; signed branch counts below do that.
            shadow = replace(
                branch.shape,
                agg_fn="count_star",
                projection_cols=self.shape.table_required_evidence(rel),
            )
            decision = certify_event(shadow, event)
            if decision.kind in (DecisionKind.INVALIDATE, DecisionKind.UNSUPPORTED):
                self.invalidate()
                decision.certificate.shape = self.shape.name
                return decision
        try:
            old = self._row(rel, event.old) if event.old else None
            new = self._row(rel, event.new) if event.new else None
            if old is None and new is None:
                raise ValueError("set_incomplete_evidence")
            stored = self.rows[rel]
            if old is not None and stored.get(old[0]) != old[1]:
                raise ValueError("set_old_image_disagrees")
            if (
                new is not None
                and new[0] in stored
                and (old is None or new[0] != old[0])
            ):
                raise ValueError("set_duplicate_primary_key")
            touched = {
                self._projection(branch, image[1])
                for image in (old, new)
                if image is not None
                for branch in self.shape.branches
                if normalize_relation(branch.shape.relation) == rel
                and branch.shape.predicate.matches(image[1])
            }
            before = {value: self.values.get(value, 0) for value in touched}
            if old is not None:
                touched.update(self._delta(rel, old[1], -1))
                del stored[old[0]]
            if new is not None:
                touched.update(self._delta(rel, new[1], 1))
                stored[new[0]] = new[1]
            self._publish(touched)
        except (ValueError, TypeError, KeyError) as exc:
            self.invalidate()
            return Decision.invalidate(str(exc) or "set_invalid_evidence", cert)
        cert.operation = event.operation
        cert.required_evidence = sorted(self.shape.table_required_evidence(rel))
        cert.old_image_complete = bool(event.old_image_complete)
        cert.new_image_complete = bool(event.new_image_complete)
        cert.changed_cols_complete = bool(event.changed_cols_complete)
        if all(self.values.get(value, 0) == count for value, count in before.items()):
            return Decision.preserve("set_output_unchanged", cert)
        cert.repair_program = "signed_branch_multiplicities"
        return Decision.repair("set_signed_delta", cert)

    def checkpoint_state(self) -> dict[str, Any]:
        from smplcache.store_adapter import _encode_typed_item

        return {
            "type": "SetCache",
            "identity": self._identity,
            "rows": _encode_typed_item(
                {r: list(rows.values()) for r, rows in self.rows.items()}
            ),
            "values": _encode_typed_item(self.values),
            "is_invalidated": self.is_invalidated,
        }

    def restore_checkpoint(self, state: Mapping[str, Any]) -> None:
        from smplcache.store_adapter import _decode_typed_item

        if state.get("type") != "SetCache":
            raise ValueError("set_checkpoint_type_mismatch")

        if state.get("identity") != self._identity or self._identity != _digest(
            _typed(self.shape)
        ):
            raise ValueError("set_checkpoint_identity_mismatch")
        invalid = state.get("is_invalidated")
        if type(invalid) is not bool:
            raise ValueError("set_checkpoint_invalid_state")
        rows = _decode_typed_item(state["rows"])
        values = _decode_typed_item(state["values"])
        candidate = SetCache(self.shape)
        if invalid:
            if values or any(rows.values()) or set(rows) != self.shape.relations():
                raise ValueError("set_invalid_checkpoint_retains_state")
        else:
            candidate.rebuild(rows)
            if values != candidate.values or any(
                type(n) is not int for n in values.values()
            ):
                raise ValueError("set_checkpoint_result_mismatch")
        self.__dict__.update(candidate.__dict__)
