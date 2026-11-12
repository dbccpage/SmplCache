# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Private reconstruction and transaction-wide publication of admitted runtimes."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import asdict, dataclass, fields, is_dataclass
from decimal import Decimal
from typing import Any, Callable, Mapping, Sequence

from smplcache.context import ReadContext, _typed, bind_context
from smplcache.debezium import WalStreamProcessor
from smplcache.join import JoinCacheManager, MultiTableJoinShape
from smplcache.normal_forms import SortedMultisetExtremumCache
from smplcache.predicates import compare
from smplcache.stateful_spec import AGGREGATE_VALUE, exact_value_key
from smplcache.production import (
    MAX_TRANSACTION_ID,
    Identity,
    ProductionError,
    PostCommitError,
    Publisher,
    _postgres_decimal,
    binary_fingerprint,
    digest,
    encode,
    require,
)
from smplcache.setops import SetCache, SetOperationShape
from smplcache.smplcache import (
    AggregateCache,
    DecisionKind,
    QueryShape,
    _checked_group_atom,
    normalize_relation,
)
from smplcache.store_adapter import _extract_runtime_values
from smplcache.topk import TopKCache


def _numeric_constants(value: Any) -> None:
    """Check constants before typed fingerprints turn them into strings."""
    if isinstance(value, Decimal) or type(value) is int:
        _postgres_decimal(Decimal(value))
    elif is_dataclass(value) and not isinstance(value, type):
        for field in fields(value):
            _numeric_constants(getattr(value, field.name))
    elif isinstance(value, Mapping):
        for key, item in value.items():
            _numeric_constants(key)
            _numeric_constants(item)
    elif isinstance(value, (list, tuple, set, frozenset)):
        for item in value:
            _numeric_constants(item)


# Refusals that only mean "this coalesced generation is too large": a shorter
# prefix of the same committed transactions may still fit.
GENERATION_BUDGET_REASONS = frozenset(
    {
        "state_limit",
        "state_bytes_limit",
        "invalid_generation_state",
        "transaction_event_limit",
    }
)


# PostgreSQL numeric admits NaN and Infinity, which this engine's exact
# Decimal arithmetic cannot model. A relation holding one is refused for the
# bindings that read it, never for the whole namespace.
NONFINITE_NUMERIC_REASON = "source_numeric_nonfinite"
# wal2json prints a non-finite numeric as ``null``. In a nullable column
# whose schema does not prove every value finite, a WAL null is ambiguous, and
# no later read of the table can tell what the row held at that commit.
NULL_AMBIGUOUS_REASON = "source_numeric_null_ambiguous"

# ``pg_get_constraintdef`` text (PostgreSQL 16) of the validated CHECK
# constraints accepted as proof that a nullable numeric column is finite.
# NaN sorts above Infinity, so the range forms reject it too. Matching is by
# exact text: an unvalidated constraint ends in ``NOT VALID`` and anything
# else that differs is simply not recognised (a WAL null is then ambiguous).
_FINITE_CHECKS = (
    "CHECK ((({c} > '-Infinity'::numeric) AND ({c} < 'Infinity'::numeric)))",
    "CHECK ((({c} < 'Infinity'::numeric) AND ({c} > '-Infinity'::numeric)))",
    "CHECK ((({c} IS NULL) OR (({c} <> 'NaN'::numeric) AND ({c} <> ALL"
    " (ARRAY['Infinity'::numeric, '-Infinity'::numeric])))))",
)


# Refusal of any apply before ``set_numeric_guard``: an unarmed guard would
# read every WAL null as SQL NULL.
NUMERIC_GUARD_UNARMED = "numeric_guard_unarmed"
RUNTIME_INVALIDATED = "runtime_invalidated"
NULL_AMBIGUOUS_WARNING = (
    "nullable numeric column with no recognised validated finite CHECK: the"
    " first NULL written to it (by INSERT or UPDATE) refuses this binding"
    " with source_numeric_null_ambiguous until a new snapshot; declare it"
    " NOT NULL or add a finite CHECK"
)
OLD_IMAGE_NULL_RULE = "old_image_null"
OLD_IMAGE_NULL_WARNING = (
    "nullable columns: wal2json leaves a NULL column out of the REPLICA"
    " IDENTITY FULL old image, so the first UPDATE or DELETE of a row"
    " holding NULL in one of them arrives with an incomplete old image and"
    " can refuse this binding (context_column_changed, missing_evidence_old"
    " or schema_evolution) until a new snapshot, with or without a finite"
    " CHECK; only NOT NULL avoids it"
)


def referenced_columns(shape: Any) -> dict[str, frozenset[str] | None]:
    """relation -> the columns ``shape`` reads from it: select list,
    aggregate argument, predicates (WHERE, aggregate FILTER, membership),
    group and order keys, join keys and row keys. ``None`` means every
    column (a shape kind this function does not know)."""
    if isinstance(shape, QueryShape):
        columns = set(shape.required_evidence())
        if shape.topk is not None:
            columns.update(shape.topk.unique_key)
        return {
            normalize_relation(shape.relation): frozenset(
                str(c).lower() for c in columns
            )
        }
    if isinstance(shape, MultiTableJoinShape):
        return {
            relation: frozenset().union(
                shape.table_required_evidence(relation),
                *shape.table_dependency_set(relation).values(),
            )
            for relation in shape.relations()
        }
    if isinstance(shape, SetOperationShape):
        merged: dict[str, set[str]] = {}
        for branch in shape.branches:
            merged.setdefault(normalize_relation(branch.shape.relation), set()).update(
                str(c).lower()
                for c in (
                    *branch.shape.required_evidence(),
                    *branch.columns,
                    branch.primary_key,
                )
            )
        return {relation: frozenset(cols) for relation, cols in merged.items()}
    return {relation: None for relation in getattr(shape, "relations", lambda: ())()}


def _finite_checked(column: str, constraints: Sequence[Sequence[Any]]) -> bool:
    accepted = {form.format(c=column) for form in _FINITE_CHECKS}
    return any(
        len(constraint) >= 2 and constraint[0] == "c" and constraint[1] in accepted
        for constraint in constraints
    )


def event_units(payload: Mapping[str, Any]) -> int:
    """Budget units of one transaction: its changes, and at least one.

    The WAL processor emits a decision (``empty_transaction``) even for a
    transaction with no admitted change, so counting changes alone lets a
    run of empty transactions overflow the receipt budget.
    """
    return max(1, len(payload["change"]))


def lsn_text(offset: int) -> str:
    require(type(offset) is int and 0 <= offset < 2**64, "invalid_lsn")
    return f"{offset >> 32:X}/{offset & 0xFFFFFFFF:X}"


@dataclass(frozen=True)
class Binding:
    key: str
    shape: QueryShape | MultiTableJoinShape | SetOperationShape
    context: ReadContext

    def __post_init__(self) -> None:
        require(
            type(self.key) is str and 0 < len(self.key) <= 256, "invalid_binding_key"
        )
        require(isinstance(self.context, ReadContext), "trusted_context_required")
        require(
            not isinstance(self.shape, (QueryShape, MultiTableJoinShape))
            or self.shape.agg_fn != "avg",
            "postgres_avg_rounding_profile_unverified",
        )
        if isinstance(self.shape, QueryShape):
            require(
                self.shape.is_supported
                and (self.shape.agg_fn is not None or self.shape.topk is not None),
                "production_runtime_not_admitted",
            )
            require(
                self.shape.bound_context_key is None,
                "supply_unbound_registration_shape",
            )
        _numeric_constants(self.shape)
        _numeric_constants(self.context)
        _numeric_constants(self.bound_shape)

    @property
    def bound_shape(self) -> Any:
        return (
            bind_context(self.shape, self.context)
            if isinstance(self.shape, QueryShape)
            else self.shape
        )

    @property
    def relations(self) -> set[str]:
        if isinstance(self.shape, (MultiTableJoinShape, SetOperationShape)):
            return set(self.shape.relations())
        return {normalize_relation(self.shape.relation)}

    def build(self, tables: Mapping[str, Sequence[Mapping[str, Any]]]) -> Any:
        shape = self.bound_shape
        needed = {rel: tables[rel] for rel in self.relations}
        if isinstance(shape, SetOperationShape):
            return SetCache.from_tables(shape, needed)
        if isinstance(shape, MultiTableJoinShape):
            return JoinCacheManager(shape, needed)
        rows = needed[normalize_relation(shape.relation)]
        if shape.topk is not None:
            return TopKCache.from_rows(shape, rows)
        if shape.agg_fn in ("min", "max"):
            return SortedMultisetExtremumCache.from_rows(shape, rows)
        return AggregateCache.from_rows(shape, rows)


class RuntimeCatalog:
    def __init__(self, bindings: Sequence[Binding]) -> None:
        require(
            bool(bindings) and len({b.key for b in bindings}) == len(bindings),
            "duplicate_or_empty_bindings",
        )
        self.bindings = tuple(bindings)
        self._referenced = {b.key: referenced_columns(b.bound_shape) for b in bindings}
        # Set by the source once it has read the catalog metadata (``None``
        # until then, and no transaction is applied before that):
        # relation -> NOT NULL numeric columns (a WAL null there is
        # non-finite), relation -> nullable numeric columns a finite CHECK
        # proves finite, and relation -> the other nullable numeric columns
        # (a WAL null there is ambiguous).
        self._not_null_numeric: dict[str, frozenset[str]] | None = None
        self._checked_numeric: dict[str, frozenset[str]] | None = None
        self._ambiguous_numeric: dict[str, frozenset[str]] | None = None
        # relation -> every nullable column, of any type (reported only).
        self._nullable: dict[str, tuple[str, ...]] = {}

    def set_numeric_guard(self, metadata: Mapping[str, Any]) -> None:
        """Enable non-finite numeric refusal from the source schema alone.

        wal2json prints a NaN/Infinity numeric as ``null``, so in the WAL it is
        indistinguishable from SQL NULL, and the table cannot be asked
        afterwards: it has moved on from the commit being applied. Live table
        state is never consulted. The schema decides what a WAL null in a
        numeric column means, in the old or the new row image. It is part of
        the identity fingerprint (constraints by oid, so a dropped and
        re-added CHECK is a different schema), and the source checks it
        before a peek and again after the peeked rows are read, so the schema
        used here held without a break from the snapshot to the last commit
        of every batch applied:

        * NOT NULL column: it can only be non-finite, so the bindings reading
          the column are refused (``source_numeric_nonfinite``);
        * nullable column with a validated finite CHECK constraint
          (``_FINITE_CHECKS``): it is SQL NULL;
        * any other nullable column: it may be either, so the bindings
          reading the column are refused at the first one
          (``source_numeric_null_ambiguous``). Until then they are served:
          the snapshot tells NaN from NULL, and every later change is finite.

        Only the columns a binding's shape reads count for it (see
        :func:`referenced_columns`); a null in a column it never reads
        cannot change its value. A refused binding stays invalid, with the
        cause recorded in its output, until a new snapshot.
        """
        not_null: dict[str, frozenset[str]] = {}
        checked: dict[str, frozenset[str]] = {}
        ambiguous: dict[str, frozenset[str]] = {}
        for relation, meta in metadata.items():
            numeric = [col for col in meta["columns"] if col[1] == "numeric"]
            not_null[relation] = frozenset(
                col[0] for col in numeric if len(col) > 3 and col[3] is True
            )
            checked[relation] = frozenset(
                col[0]
                for col in numeric
                if col[0] not in not_null[relation]
                and _finite_checked(col[0], meta.get("constraints", ()))
            )
            ambiguous[relation] = frozenset(
                col[0]
                for col in numeric
                if col[0] not in not_null[relation] | checked[relation]
            )
        self._not_null_numeric, self._checked_numeric = not_null, checked
        self._ambiguous_numeric = ambiguous
        self._nullable = {
            relation: tuple(
                col[0]
                for col in meta["columns"]
                if not (len(col) > 3 and col[3] is True)
            )
            for relation, meta in metadata.items()
        }

    def _guard(
        self,
    ) -> tuple[
        dict[str, frozenset[str]], dict[str, frozenset[str]], dict[str, frozenset[str]]
    ]:
        """(not_null, finite_check, ambiguous), or a refusal while unarmed."""
        if (
            self._not_null_numeric is None
            or self._checked_numeric is None
            or self._ambiguous_numeric is None
        ):
            raise ProductionError(NUMERIC_GUARD_UNARMED)
        return self._not_null_numeric, self._checked_numeric, self._ambiguous_numeric

    def _reads(self, binding: Binding, relation: str, column: str) -> bool:
        columns = self._referenced[binding.key].get(relation)
        return columns is None or column in columns

    def numeric_report(self) -> dict[str, Any]:
        """How the armed guard classifies every numeric column, and the
        warnings an operator needs before bootstrap: one per binding and
        referenced column whose first WAL null will refuse that binding, and
        one per binding and relation with nullable columns (an UPDATE or
        DELETE of a row holding NULL there has an incomplete old image,
        which the runtime refuses, as it did before the numeric rule)."""
        not_null, checked, ambiguous = self._guard()
        columns = {
            relation: {
                "not_null": sorted(not_null[relation]),
                "finite_check": sorted(checked[relation]),
                "ambiguous": sorted(ambiguous[relation]),
            }
            for relation in sorted(ambiguous)
        }
        warnings: list[dict[str, Any]] = [
            {
                "key": binding.key,
                "relation": relation,
                "column": column,
                "rule": NULL_AMBIGUOUS_REASON,
                "warning": NULL_AMBIGUOUS_WARNING,
            }
            for binding in sorted(self.bindings, key=lambda b: b.key)
            for relation in sorted(binding.relations)
            for column in sorted(ambiguous.get(relation, ()))
            if self._reads(binding, relation, column)
        ]
        warnings += [
            {
                "key": binding.key,
                "relation": relation,
                "columns": list(self._nullable[relation]),
                "rule": OLD_IMAGE_NULL_RULE,
                "warning": OLD_IMAGE_NULL_WARNING,
            }
            for binding in sorted(self.bindings, key=lambda b: b.key)
            for relation in sorted(binding.relations)
            if self._nullable.get(relation)
        ]
        return {"numeric_columns": columns, "warnings": warnings}

    def _wal_nulls(
        self, transactions: Sequence[Mapping[str, Any]]
    ) -> dict[str, dict[str, tuple[int, str]]]:
        """Once per batch: relation -> {column: (index, reason)} for every
        guarded numeric column holding a WAL null (old or new image), with
        the index of the first transaction holding one, in first-seen order.
        Each binding then only looks its relations up."""
        all_not_null, _, all_ambiguous = self._guard()
        found: dict[str, dict[str, tuple[int, str]]] = {}
        for index, payload in enumerate(transactions):
            for change in payload["change"]:
                relation = change["table"]
                not_null = all_not_null.get(relation, frozenset())
                ambiguous = all_ambiguous.get(relation, frozenset())
                if not not_null and not ambiguous:
                    continue
                images = [
                    (change.get("columnnames", ()), change.get("columnvalues", ()))
                ]
                # Every old-image form the wal2json decoder accepts
                # (``debezium._decode_wal2json_v1_change``): ``oldkeys`` and
                # ``oldnames``/``oldvalues`` (names default to the new image's).
                old = change.get("oldkeys")
                if isinstance(old, Mapping):
                    images.append((old.get("keynames", ()), old.get("keyvalues", ())))
                if "oldvalues" in change:
                    images.append(
                        (
                            change.get("oldnames", change.get("columnnames", ())),
                            change["oldvalues"],
                        )
                    )
                for names, values in images:
                    for name, value in zip(names, values):
                        if value is not None:
                            continue
                        if name in not_null:
                            found.setdefault(relation, {}).setdefault(
                                name, (index, NONFINITE_NUMERIC_REASON)
                            )
                        elif name in ambiguous:
                            found.setdefault(relation, {}).setdefault(
                                name, (index, NULL_AMBIGUOUS_REASON)
                            )
        return found

    def _refusal(
        self,
        binding: Binding,
        nulls: Mapping[str, Mapping[str, tuple[int, str]]],
        offsets: Sequence[int],
    ) -> tuple[int, dict[str, Any]] | None:
        """``(index, refusal)`` for the first transaction holding a WAL null,
        in a column ``binding`` reads, that is or may be a non-finite
        numeric (within it: by relation name, then first seen), exactly as
        publishing that transaction alone would choose. The refusal's
        ``offset`` is that transaction's commit offset (``offsets[index]``),
        the receipt's own source clock."""
        best: tuple[tuple[int, int, int], dict[str, Any]] | None = None
        for rank, relation in enumerate(sorted(binding.relations)):
            for order, (column, (index, reason)) in enumerate(
                nulls.get(relation, {}).items()
            ):
                key = (index, rank, order)
                if self._reads(binding, relation, column) and (
                    best is None or key < best[0]
                ):
                    best = key, {
                        "reason": reason,
                        "relation": relation,
                        "column": column,
                        "offset": offsets[index],
                    }
        return None if best is None else (best[0][0], best[1])

    @property
    def fingerprint(self) -> str:
        return digest(
            [
                [b.key, _typed(b.shape), b.context.digest]
                for b in sorted(self.bindings, key=lambda x: x.key)
            ]
        )

    @property
    def relations(self) -> set[str]:
        return {rel for binding in self.bindings for rel in binding.relations}

    def _processor(self, binding: Binding, identity: Identity) -> WalStreamProcessor:
        return WalStreamProcessor(
            binding.bound_shape,
            stream_id=identity.stream,
            strict_transactions=True,
            complete_relations=frozenset(self.relations),
        )

    def validate_schema(self, metadata: Mapping[str, Any]) -> None:
        """Check even empty sources against declared columns, types and keys."""
        samples = {
            rel: {
                column[0]: (
                    False
                    if column[1] == "bool"
                    else (
                        ""
                        if column[1] in ("text", "varchar")
                        else Decimal(0) if column[1] == "numeric" else 0
                    )
                )
                for column in spec["columns"]
            }
            for rel, spec in metadata.items()
        }

        def single(shape: QueryShape) -> None:
            relation = normalize_relation(shape.relation)
            row = samples[relation]
            require(
                shape.required_evidence() <= row.keys(), "query_column_not_in_source"
            )
            shape.predicate.matches(row)
            if shape.aggregate_filter is not None:
                shape.aggregate_filter.predicate.matches(row)
            if shape.agg_fn in ("sum", "avg", "min", "max"):
                value = (
                    shape.aggregate_filter.literal
                    if shape.aggregate_filter is not None
                    and shape.aggregate_filter.use_literal
                    else row.get(shape.agg_col or "")
                )
                require(
                    value is None or type(value) is int or isinstance(value, Decimal),
                    "aggregate_source_type_unverified",
                )
            if shape.having is not None:
                shape.having.matches({AGGREGATE_VALUE: Decimal(0)})
            if shape.topk is not None:
                require(
                    set(shape.topk.unique_key)
                    >= set(metadata[relation]["primary_key"]),
                    "topk_key_not_source_unique",
                )
            # Key columns are checked from the declared column types alone. The
            # sample build at the end only keys rows its predicate admits, so a
            # filtered shape would otherwise pass here and fail at bootstrap.
            for column in shape.group_cols:
                _checked_group_atom(row[column])
            if shape.count_distinct:
                exact_value_key(row[shape.agg_col or ""], shape.distinct_text_profile)
            if shape.topk is not None:
                for column in {
                    *shape.topk.columns,
                    *shape.topk.unique_key,
                    *(term.column for term in shape.topk.order),
                }:
                    exact_value_key(row[column], shape.topk.text_profile)

        try:
            for binding in self.bindings:
                shape = binding.bound_shape
                if isinstance(shape, QueryShape):
                    single(shape)
                elif isinstance(shape, SetOperationShape):
                    for branch in shape.branches:
                        single(branch.shape)
                        require(
                            metadata[normalize_relation(branch.shape.relation)][
                                "primary_key"
                            ]
                            == [branch.primary_key],
                            "set_key_not_source_primary",
                        )
                    left_branch, right_branch = shape.branches
                    for index, (left_col, right_col) in enumerate(
                        zip(left_branch.columns, right_branch.columns)
                    ):
                        left_value = samples[
                            normalize_relation(left_branch.shape.relation)
                        ][left_col]
                        right_value = samples[
                            normalize_relation(right_branch.shape.relation)
                        ][right_col]
                        compare(left_value, "=", right_value)
                        require(
                            isinstance(left_value, str)
                            == (index in shape.text_positions),
                            "set_source_text_profile_mismatch",
                        )
                else:
                    for relation in shape.relations():
                        dependencies = shape.table_dependency_set(relation)
                        require(
                            set().union(*dependencies.values())
                            <= samples[relation].keys(),
                            "join_column_not_in_source",
                        )
                        require(
                            metadata[relation]["primary_key"] == ["id"],
                            "join_key_not_source_primary",
                        )
                    for qualifier, column, op, literal in shape.predicate_terms:
                        compare(
                            samples[shape.qualifier_to_relation(qualifier)][column],
                            op,
                            literal,
                        )
                    for join in shape.joins:
                        left = shape.qualifier_to_relation(join.left_qualifier)
                        right = shape.qualifier_to_relation(join.right_relation)
                        compare(
                            samples[left][join.left_key],
                            "=",
                            samples[right][join.right_key],
                        )
                    if shape.membership is not None:
                        left_row = samples[normalize_relation(shape.base_relation)]
                        right_row = samples[
                            normalize_relation(shape.joins[0].right_relation)
                        ]
                        shape.membership.left_predicate.matches(left_row)
                        shape.membership.right_predicate.matches(right_row)
                    if shape.agg_col is not None and shape.agg_fn in (
                        "sum",
                        "avg",
                        "min",
                        "max",
                    ):
                        qualifier, column = shape.agg_col
                        value = samples[shape.qualifier_to_relation(qualifier)][column]
                        require(
                            type(value) is int or isinstance(value, Decimal),
                            "aggregate_source_type_unverified",
                        )
                    for qualifier, column in shape.group_cols:
                        _checked_group_atom(
                            samples[shape.qualifier_to_relation(qualifier)][column]
                        )
                # Last, so the named refusals above keep their names: build
                # against one sample row, so shapes the runtime cannot hold
                # fail before any slot exists.
                binding.build({rel: [dict(samples[rel])] for rel in binding.relations})
        except (TypeError, KeyError, ValueError) as exc:
            raise ProductionError("query_source_type_or_column_mismatch") from exc

    def bootstrap(
        self,
        publisher: Publisher,
        tables: Mapping[str, Sequence[Mapping[str, Any]]],
        offset: int,
        acknowledge: Callable[[int], None],
        observed_at: int | None = None,
        poisoned: Mapping[str, Any] | None = None,
        keepalive: Callable[[], None] | None = None,
    ) -> dict[str, Any]:
        """``poisoned`` maps a relation holding a non-finite numeric (NaN or
        Infinity) to its column(s); bindings reading one are published
        invalid.
        ``keepalive`` is called before each binding is built, so a
        construction of many bindings can renew the caller's lease. It is
        not called during one build: a single build that outlasts the
        remaining lease is not renewed, and the publish is then refused by
        the lease reason with nothing published."""
        require(
            publisher.identity.queries == self.fingerprint, "query_catalog_mismatch"
        )
        require(
            len(self.bindings) <= publisher.authority.limits.max_outputs, "output_limit"
        )
        require(
            publisher.identity.binary == binary_fingerprint(), "binary_version_mismatch"
        )
        limits = publisher.authority.limits
        # One encode of the source tables serves the size check and the hash.
        tables_blob = encode(tables, limits)
        poisoned = {
            relation: sorted({columns} if type(columns) is str else set(columns))
            for relation, columns in (poisoned or {}).items()
        }
        outputs, snapshots = {}, {}
        receipts: list[dict[str, Any]] = [
            {"reason": "aligned_snapshot", "offset": offset}
        ]
        encoded = 0
        for binding in self.bindings:
            require(
                binding.context.source_id == publisher.identity.source,
                "context_source_mismatch",
            )
            if keepalive is not None:
                keepalive()
            # A column holding NaN/Infinity cannot be modelled exactly: only
            # the bindings reading it are refused. Others keep publishing.
            refusal = next(
                (
                    {
                        "reason": NONFINITE_NUMERIC_REASON,
                        "relation": relation,
                        "column": column,
                        "offset": offset,
                    }
                    for relation in sorted(binding.relations)
                    for column in poisoned.get(relation, ())
                    if self._reads(binding, relation, column)
                ),
                None,
            )
            bad = refusal is not None
            runtime = binding.build(
                {rel: [] for rel in binding.relations} if bad else tables
            )
            processor = self._processor(binding, publisher.identity)
            processor.watermark_lsn = lsn_text(offset)
            processor.last_boundary_clock = lsn_text(offset)
            snapshots[binding.key] = processor.checkpoint_state(runtime)
            outputs[binding.key] = {
                "context": binding.context.digest,
                "valid": not bad,
                "value": None if bad else _extract_runtime_values(runtime),
            }
            if refusal is not None:
                outputs[binding.key]["refusal"] = refusal
                receipts.append({"key": binding.key, "kind": "unsupported", **refusal})
            encoded = self._account(encoded, outputs, snapshots, binding.key, limits)
        doc, _ = publisher.authority.view()
        previous = None if doc["manifest"] is None else doc["manifest"]["offset"]
        return publisher.publish(
            acknowledge=acknowledge,
            expected_generation=doc["generation"],
            previous_offset=previous,
            offset=offset,
            transaction_id=f"snapshot:{offset}:{doc['policy_epoch']}",
            payload_hash=digest(tables_blob),
            outputs=outputs,
            snapshot=snapshots,
            receipts=receipts,
            bootstrap=True,
            observed_at=observed_at,
        )

    @staticmethod
    def _account(
        encoded: int,
        outputs: Mapping[str, Any],
        snapshots: Mapping[str, Any],
        key: str,
        limits: Any,
    ) -> int:
        """Encode one binding's output and checkpoint, once, and add it up.

        Re-encoding the accumulated generation per binding is O(B^2). The sum
        of the two value encodings alone is a lower bound on the encoded
        generation (which also carries keys and framing), so this early check
        never refuses a generation that fits; ``Authority.publish`` enforces
        the exact limit on the whole generation.
        """
        encoded += len(encode(outputs[key], limits).encode())
        encoded += len(encode(snapshots[key], limits).encode())
        require(encoded <= limits.max_bytes, "state_bytes_limit")
        return encoded

    def advance_idle(
        self,
        publisher: Publisher,
        offset: int,
        previous_offset: int,
        acknowledge: Callable[[int], None],
        observed_at: int | None = None,
    ) -> dict[str, Any]:
        """Publish unchanged state at a source-verified empty-WAL frontier."""
        require(
            publisher.identity.queries == self.fingerprint, "query_catalog_mismatch"
        )
        require(
            publisher.identity.binary == binary_fingerprint(), "binary_version_mismatch"
        )
        doc, _ = publisher.authority.view()
        current = doc["manifest"]
        require(current is not None, "aligned_snapshot_required")
        return publisher.publish(
            acknowledge=acknowledge,
            expected_generation=doc["generation"],
            previous_offset=previous_offset,
            offset=offset,
            transaction_id=f"idle:{offset}",
            payload_hash=digest(
                ["verified_empty_native_peek", previous_offset, offset]
            ),
            outputs=current["outputs"],
            snapshot=current["snapshot"],
            receipts=[{"reason": "verified_empty_native_peek", "offset": offset}],
            observed_at=observed_at,
        )

    def apply(
        self,
        publisher: Publisher,
        payload: dict[str, Any],
        offset: int,
        previous_offset: int,
        acknowledge: Callable[[int], None],
        state: tuple[dict[str, Any], int] | None = None,
        observed_at: int | None = None,
    ) -> dict[str, Any]:
        """Publish one committed transaction as one generation (see apply_many)."""
        return self.apply_many(
            publisher,
            [(payload, offset)],
            previous_offset,
            acknowledge,
            state=state,
            observed_at=observed_at,
        )

    def apply_many(
        self,
        publisher: Publisher,
        transactions: Sequence[tuple[dict[str, Any], int]],
        previous_offset: int,
        acknowledge: Callable[[int], None],
        state: tuple[dict[str, Any], int] | None = None,
        observed_at: int | None = None,
    ) -> dict[str, Any]:
        """Publish the longest prefix of ``transactions`` that fits one generation.

        A coalesced generation also carries every binding's checkpoint and a
        receipt per decision, so admissible source limits do not guarantee the
        combined generation fits ``Limits``. When it does not, the prefix is
        halved and retried before anything commits; the slot is acknowledged
        only through the published prefix, and the rest is applied by later
        polls. A single transaction that does not fit is refused exactly as
        before. ``observed_at`` is kept only if the whole batch is published.
        """
        count = len(transactions) if type(transactions) in (list, tuple) else 0
        if count > 1:
            # The event budget is known up front: cut to the longest prefix
            # within it (at least one transaction, refused alone if too big).
            budget, used, fits = publisher.authority.limits.max_events, 0, 0
            for payload, _ in transactions:
                used += event_units(payload) if type(payload) is dict else 1
                if used > budget:
                    break
                fits += 1
            count = max(1, fits)
        while True:
            try:
                return self._apply_prefix(
                    publisher,
                    transactions[:count] if count else transactions,
                    previous_offset,
                    acknowledge,
                    state=state,
                    observed_at=(observed_at if count == len(transactions) else None),
                )
            except PostCommitError:
                raise
            except ProductionError as exc:
                if count <= 1 or str(exc) not in GENERATION_BUDGET_REASONS:
                    raise
                count //= 2

    def _apply_prefix(
        self,
        publisher: Publisher,
        transactions: Sequence[tuple[dict[str, Any], int]],
        previous_offset: int,
        acknowledge: Callable[[int], None],
        state: tuple[dict[str, Any], int] | None = None,
        observed_at: int | None = None,
    ) -> dict[str, Any]:
        """Publish consecutive committed transactions as one generation.

        Only complete wal2json-v1 committed transaction envelopes are admitted,
        in strictly increasing commit-LSN order. Each is ingested in order, as
        it would be one generation at a time; only the intermediate states are
        not published. The generation's offset is the last commit LSN, so the
        slot is acknowledged once, after the single durable publish. The
        transactions together stay within ``max_events`` budget units (see
        :func:`event_units`: an empty transaction still costs one, because
        it still yields a decision and a receipt per binding).

        ``state`` is the caller's authority view from the same poll. Reusing it
        avoids a second read; it is only an early check, because
        ``Authority.publish`` re-validates fence, lease, generation and offset
        under the row lock with fresh server time.
        """
        require(
            publisher.identity.queries == self.fingerprint, "query_catalog_mismatch"
        )
        require(
            type(transactions) in (list, tuple) and len(transactions) > 0,
            "complete_transaction_required",
        )
        # Fail closed: without the schema-derived guard a WAL null that is
        # really NaN/Infinity would be applied as SQL NULL.
        self._guard()
        limits = publisher.authority.limits
        hashes: list[str] = []
        total_events = 0
        last = -1
        for payload, tx_offset in transactions:
            require(
                type(payload) is dict
                and type(payload.get("change")) is list
                and payload.get("xid") is not None,
                "complete_transaction_required",
            )
            require(
                type(tx_offset) is int and tx_offset > last,
                "old_or_reordered_source_offset",
            )
            last = tx_offset
            total_events += event_units(payload)
            require(total_events <= limits.max_events, "transaction_event_limit")
            hashes.append(digest(encode(payload, limits)))
        require(
            publisher.identity.binary == binary_fingerprint(), "binary_version_mismatch"
        )
        offset = last
        first_payload = transactions[0][0]
        if len(transactions) == 1:
            transaction_id = f"wal:{offset}:{first_payload['xid']}"
            payload_hash = hashes[0]
        else:
            transaction_id = (
                f"wal:{offset}:{first_payload['xid']}..{transactions[-1][0]['xid']}"
                f":{len(transactions)}"
            )
            payload_hash = digest(
                ["coalesced", [[o, h] for (_, o), h in zip(transactions, hashes)]]
            )
        require(
            len(transaction_id) <= MAX_TRANSACTION_ID, "invalid_transaction_identity"
        )
        doc, now = state if state is not None else publisher.authority.view()
        publisher.authority._owns(doc, publisher.lease, now)
        require(doc["identity"] == asdict(publisher.identity), "identity_mismatch")
        require(doc["manifest"] is not None, "aligned_snapshot_required")
        current = doc["manifest"]
        # Resolve a retry before decoding/applying any runtime state.
        for old in doc["history"]:
            if old["transaction_id"] == transaction_id:
                require(
                    old["payload_hash"] == payload_hash and old["offset"] == offset,
                    "conflicting_replay",
                )
                return publisher.publish(
                    acknowledge=acknowledge,
                    expected_generation=doc["generation"],
                    previous_offset=previous_offset,
                    offset=offset,
                    transaction_id=transaction_id,
                    payload_hash=payload_hash,
                    outputs=current["outputs"],
                    snapshot=current["snapshot"],
                    receipts=[],
                )
        require(current["offset"] == previous_offset, "source_gap_or_reorder")
        # Every transaction, not only the last, must be newer than the
        # durable offset: an overlapping batch would re-apply old ones.
        require(transactions[0][1] > previous_offset, "old_or_reordered_source_offset")
        normalized_all: list[dict[str, Any]] = []
        for payload, tx_offset in transactions:
            normalized = deepcopy(payload)
            normalized["nextlsn"] = lsn_text(tx_offset)
            for change in normalized["change"]:
                require(
                    type(change) is dict
                    and type(change.get("table")) is str
                    and type(change.get("schema")) is str,
                    "qualified_native_relation_required",
                )
                relation = change["schema"] + "." + change["table"]
                require(relation in self.relations, "foreign_native_relation")
                change["table"] = relation
            normalized_all.append(normalized)
        nulls = self._wal_nulls(normalized_all)
        tx_offsets = [tx_offset for _, tx_offset in transactions]
        outputs, snapshots = {}, {}
        receipts: list[dict[str, Any]] = []
        encoded = 0
        for binding in self.bindings:
            require(
                binding.key in current["snapshot"]
                and binding.key in current["outputs"],
                "incomplete_generation",
            )
            before = current["outputs"][binding.key]
            require(
                before["context"] == binding.context.digest,
                "checkpoint_context_mismatch",
            )
            if not before["valid"]:
                outputs[binding.key] = deepcopy(before)
                snapshots[binding.key] = deepcopy(current["snapshot"][binding.key])
                encoded = self._account(
                    encoded, outputs, snapshots, binding.key, limits
                )
                continue
            found = self._refusal(binding, nulls, tx_offsets)
            if found is not None and found[0] == 0:
                # Refused for this binding only; it stays invalid (even if the
                # value is later updated to a number) until a new snapshot.
                # The cause is part of the output, so later generations,
                # which copy an invalid output forward, keep it.
                outputs[binding.key] = {
                    "context": binding.context.digest,
                    "valid": False,
                    "value": None,
                    "refusal": found[1],
                }
                snapshots[binding.key] = deepcopy(current["snapshot"][binding.key])
                receipts.append({"key": binding.key, "kind": "unsupported", **found[1]})
                encoded = self._account(
                    encoded, outputs, snapshots, binding.key, limits
                )
                continue
            # A null first met in a later transaction: the transactions before
            # it are applied first, as publishing them one by one would, so
            # an earlier runtime invalidation keeps its own cause.
            stop = len(normalized_all) if found is None else found[0]
            # Empty seed is only a type/shape constructor; restore decodes the
            # complete auxiliary state before this private object sees any event.
            runtime = binding.build({rel: [] for rel in binding.relations})
            processor = self._processor(binding, publisher.identity)
            processor.restore_checkpoint(current["snapshot"][binding.key], runtime)
            decisions: list[Any] = []
            valid = True
            refusal: dict[str, Any] | None = None
            for index, normalized in enumerate(normalized_all[:stop]):
                tx_decisions, runtime = processor.ingest(normalized, runtime)
                require(processor._active_tx_id is None, "incomplete_transaction")
                decisions.extend(tx_decisions)
                refusing = [
                    d
                    for d in tx_decisions
                    if d.kind in (DecisionKind.INVALIDATE, DecisionKind.UNSUPPORTED)
                ]
                valid = not processor.is_invalidated and not refusing
                if not valid:
                    # Per-transaction publication would freeze this binding at
                    # the invalidating transaction; later ones skip it.
                    named = (
                        refusing
                        and type(refusing[0].reason) is str
                        and 0 < len(refusing[0].reason) <= 256
                    )
                    # The runtime's own first invalidating decision, kept
                    # with the output like a numeric refusal (its receipts
                    # last one generation), at that transaction's offset.
                    refusal = {
                        "reason": refusing[0].reason if named else RUNTIME_INVALIDATED,
                        "offset": tx_offsets[index],
                    }
                    break
            numeric = valid and found is not None
            if found is not None and numeric:
                valid, refusal = False, found[1]
            outputs[binding.key] = {
                "context": binding.context.digest,
                "valid": valid,
                "value": _extract_runtime_values(runtime) if valid else None,
            }
            if refusal is not None:
                outputs[binding.key]["refusal"] = refusal
            # The durable offset deduplicates whole transactions. Do not retain
            # unbounded per-row/transaction tombstones inside each checkpoint.
            processor._committed_tx_ids.clear()
            processor._committed_event_ids.clear()
            snapshots[binding.key] = processor.checkpoint_state(runtime)
            encoded = self._account(encoded, outputs, snapshots, binding.key, limits)
            receipts.extend(
                {
                    "key": binding.key,
                    "kind": d.kind.value,
                    "reason": d.reason,
                    "certificate": {
                        **asdict(d.certificate),
                        "decision_kind": d.certificate.decision_kind.value,
                        "context_cache_key": (
                            None
                            if d.certificate.context_cache_key is None
                            else str(d.certificate.context_cache_key)
                        ),
                    },
                }
                for d in decisions
            )
            if numeric and refusal is not None:
                # After the decisions of the transactions before it.
                receipts.append({"key": binding.key, "kind": "unsupported", **refusal})
        require(
            len(receipts) <= limits.max_events * limits.max_outputs,
            "invalid_generation_state",
        )
        return publisher.publish(
            acknowledge=acknowledge,
            expected_generation=doc["generation"],
            previous_offset=previous_offset,
            offset=offset,
            transaction_id=transaction_id,
            payload_hash=payload_hash,
            outputs=outputs,
            snapshot=snapshots,
            receipts=receipts,
            observed_at=observed_at,
        )
