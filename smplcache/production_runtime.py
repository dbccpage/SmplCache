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
from smplcache.stateful_spec import AGGREGATE_VALUE
from smplcache.production import (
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
# wal2json prints a non-finite numeric as ``null``. Where the schema neither
# forbids NULL nor proves every value finite, a WAL null is ambiguous and no
# later read of the table can tell what the row held at that commit.
NONFINITE_UNVERIFIABLE_REASON = "source_numeric_nonfinite_unverifiable"

# ``pg_get_constraintdef`` text (PostgreSQL 16) of the validated CHECK
# constraints accepted as proof that a nullable numeric column is finite.
# NaN sorts above Infinity, so the range forms reject it too. Matching is by
# exact text: an unvalidated constraint ends in ``NOT VALID`` and anything
# else that differs is simply not recognised (the binding is then refused).
_FINITE_CHECKS = (
    "CHECK ((({c} > '-Infinity'::numeric) AND ({c} < 'Infinity'::numeric)))",
    "CHECK ((({c} < 'Infinity'::numeric) AND ({c} > '-Infinity'::numeric)))",
    "CHECK ((({c} IS NULL) OR (({c} <> 'NaN'::numeric) AND ({c} <> ALL"
    " (ARRAY['Infinity'::numeric, '-Infinity'::numeric])))))",
)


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
        # Set by the source once it has read the catalog metadata:
        # relation -> NOT NULL numeric columns (a WAL null there is
        # non-finite), and relation -> the first numeric column whose
        # finiteness the schema does not guarantee.
        self._not_null_numeric: dict[str, frozenset[str]] = {}
        self._unverifiable_numeric: dict[str, str] = {}

    def set_numeric_guard(self, metadata: Mapping[str, Any]) -> None:
        """Enable non-finite numeric refusal from the source schema alone.

        wal2json prints a NaN/Infinity numeric as ``null``, so in the WAL it is
        indistinguishable from SQL NULL, and the table cannot be asked
        afterwards: it has moved on from the commit being applied. The schema
        (part of the identity fingerprint, re-checked on every peek) decides:

        * NOT NULL numeric column: a WAL null can only be non-finite, so the
          bindings reading the relation are refused when one appears
          (``source_numeric_nonfinite``);
        * nullable numeric column with a validated finite CHECK constraint
          (``_FINITE_CHECKS``): a WAL null is SQL NULL;
        * any other nullable numeric column: unverifiable, so every binding
          reading the relation is published invalid from the start
          (``source_numeric_nonfinite_unverifiable``).

        All numeric columns of a relation count, not only those a query
        names: this is the same whole-relation rule as the snapshot's.
        """
        not_null: dict[str, frozenset[str]] = {}
        unverifiable: dict[str, str] = {}
        for relation, meta in metadata.items():
            numeric = [col for col in meta["columns"] if col[1] == "numeric"]
            not_null[relation] = frozenset(
                col[0] for col in numeric if len(col) > 3 and col[3] is True
            )
            open_columns = sorted(
                col[0]
                for col in numeric
                if col[0] not in not_null[relation]
                and not _finite_checked(col[0], meta.get("constraints", ()))
            )
            if open_columns:
                unverifiable[relation] = open_columns[0]
        self._not_null_numeric, self._unverifiable_numeric = not_null, unverifiable

    def _unverifiable(self, binding: Binding) -> tuple[str, str] | None:
        """First (relation, column) the schema cannot prove finite."""
        for relation in sorted(binding.relations):
            if relation in self._unverifiable_numeric:
                return relation, self._unverifiable_numeric[relation]
        return None

    def _nonfinite_in(
        self, binding: Binding, transactions: Sequence[Mapping[str, Any]]
    ) -> tuple[str, str] | None:
        """First (relation, column) with a WAL null in a NOT NULL numeric."""
        for payload in transactions:
            for change in payload["change"]:
                relation = change["table"]
                columns = self._not_null_numeric.get(relation)
                if relation not in binding.relations or not columns:
                    continue
                pairs = list(
                    zip(change.get("columnnames", ()), change.get("columnvalues", ()))
                )
                old = change.get("oldkeys")
                if isinstance(old, Mapping):
                    pairs += list(
                        zip(old.get("keynames", ()), old.get("keyvalues", ()))
                    )
                for name, value in pairs:
                    if value is None and name in columns:
                        return relation, name
        return None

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
        except (TypeError, KeyError, ValueError) as exc:
            raise ProductionError("query_source_type_or_column_mismatch") from exc

    def bootstrap(
        self,
        publisher: Publisher,
        tables: Mapping[str, Sequence[Mapping[str, Any]]],
        offset: int,
        acknowledge: Callable[[int], None],
        observed_at: int | None = None,
        poisoned: Mapping[str, str] | None = None,
        keepalive: Callable[[], None] | None = None,
    ) -> dict[str, Any]:
        """``poisoned`` maps a relation holding a non-finite numeric (NaN or
        Infinity) to its column; bindings reading it are published invalid.
        ``keepalive`` is called before each binding is built, so a long
        construction can renew the caller's lease."""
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
        poisoned = dict(poisoned or {})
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
            # A relation holding NaN/Infinity cannot be modelled exactly, and
            # one whose schema cannot rule them out cannot be followed in the
            # WAL: only the bindings reading it are refused. Others publish.
            refusal: tuple[str, str, str] | None = None
            for relation in sorted(binding.relations):
                if relation in poisoned:
                    refusal = (NONFINITE_NUMERIC_REASON, relation, poisoned[relation])
                    break
            unverifiable = self._unverifiable(binding)
            if refusal is None and unverifiable is not None:
                refusal = (NONFINITE_UNVERIFIABLE_REASON, *unverifiable)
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
                receipts.append(
                    {
                        "key": binding.key,
                        "kind": "unsupported",
                        "reason": refusal[0],
                        "relation": refusal[1],
                        "column": refusal[2],
                    }
                )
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
        require(len(transaction_id) <= 256, "invalid_transaction_identity")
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
            # The static schema refusal comes first: it also covers a
            # generation bootstrapped before the guard was set.
            unverifiable = self._unverifiable(binding)
            nonfinite = unverifiable or self._nonfinite_in(binding, normalized_all)
            if nonfinite is not None:
                # Refused for this binding only; it stays invalid (even if the
                # value is later updated to a number) until a new snapshot.
                outputs[binding.key] = {
                    "context": binding.context.digest,
                    "valid": False,
                    "value": None,
                }
                snapshots[binding.key] = deepcopy(current["snapshot"][binding.key])
                receipts.append(
                    {
                        "key": binding.key,
                        "kind": "unsupported",
                        "reason": (
                            NONFINITE_UNVERIFIABLE_REASON
                            if unverifiable is not None
                            else NONFINITE_NUMERIC_REASON
                        ),
                        "relation": nonfinite[0],
                        "column": nonfinite[1],
                    }
                )
                encoded = self._account(
                    encoded, outputs, snapshots, binding.key, limits
                )
                continue
            # Empty seed is only a type/shape constructor; restore decodes the
            # complete auxiliary state before this private object sees any event.
            runtime = binding.build({rel: [] for rel in binding.relations})
            processor = self._processor(binding, publisher.identity)
            processor.restore_checkpoint(current["snapshot"][binding.key], runtime)
            decisions: list[Any] = []
            valid = True
            for normalized in normalized_all:
                tx_decisions, runtime = processor.ingest(normalized, runtime)
                require(processor._active_tx_id is None, "incomplete_transaction")
                decisions.extend(tx_decisions)
                valid = not processor.is_invalidated and not any(
                    d.kind in (DecisionKind.INVALIDATE, DecisionKind.UNSUPPORTED)
                    for d in tx_decisions
                )
                if not valid:
                    # Per-transaction publication would freeze this binding at
                    # the invalidating transaction; later ones skip it.
                    break
            outputs[binding.key] = {
                "context": binding.context.digest,
                "valid": valid,
                "value": _extract_runtime_values(runtime) if valid else None,
            }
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
