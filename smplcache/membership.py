# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Exact, bounded semi/anti-join profile for the existing join engine."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, TYPE_CHECKING

from smplcache.predicates import Predicate
from smplcache.stateful_spec import exact_value_key

if TYPE_CHECKING:
    from smplcache.join import JoinAuxState, MultiTableJoinShape


@dataclass(frozen=True)
class MembershipSpec:
    mode: str
    left_predicate: Predicate = field(default_factory=Predicate)
    right_predicate: Predicate = field(default_factory=Predicate)
    uncorrelated: bool = False
    text_profile: str | None = None
    projection_bag: bool = False

    def __post_init__(self) -> None:
        if self.mode not in ("IN", "NOT IN", "EXISTS", "NOT EXISTS"):
            raise ValueError("membership_mode_not_admitted")
        if self.uncorrelated and self.mode not in ("EXISTS", "NOT EXISTS"):
            raise ValueError("membership_mode_not_admitted")
        if self.text_profile not in (None, "ascii_binary"):
            raise ValueError("membership_key_profile_not_admitted")
        from smplcache.context import context_params

        if context_params(self.left_predicate.expression) or context_params(
            self.right_predicate.expression
        ):
            raise ValueError("membership_context_requires_scoped_owner")

    def key(self, value: Any) -> Any:
        if value is None:
            return None
        key = exact_value_key(value, self.text_profile)
        expected = "text" if self.text_profile == "ascii_binary" else "number"
        if key[0] != expected:
            raise TypeError("membership_key_profile_mismatch")
        return key


def validate_membership(shape: MultiTableJoinShape) -> None:
    spec = shape.membership
    if spec is None:
        if any(j.join_type in ("SEMI", "ANTI") for j in shape.joins):
            raise ValueError("membership_spec_required")
        return
    if (
        len(shape.joins) != 1
        or len(shape.relations()) != 2
        or shape.predicate_terms
        or shape.agg_fn not in ("sum", "count", "count_star")
    ):
        raise ValueError("membership_composition_not_admitted")
    join = shape.joins[0]
    from smplcache.smplcache import normalize_relation

    if shape.qualifier_to_relation(
        join.effective_right_qualifier
    ) != normalize_relation(join.right_relation):
        raise ValueError("membership_ambiguous_source_alias")
    expected = "ANTI" if spec.mode.startswith("NOT") else "SEMI"
    if (
        join.join_type != expected
        or join.left_qualifier != shape.effective_base_qualifier
    ):
        raise ValueError("membership_join_not_admitted")
    columns = (*shape.group_cols, *shape.projection_cols)
    if shape.agg_col is not None:
        columns += (shape.agg_col,)
    if any(q != shape.effective_base_qualifier for q, _ in columns):
        raise ValueError("membership_right_output_not_admitted")


def membership_filter_columns(
    shape: MultiTableJoinShape, relation: str
) -> frozenset[str]:
    spec = shape.membership
    if spec is None:
        return frozenset()
    from smplcache.smplcache import normalize_relation

    if relation == normalize_relation(shape.base_relation):
        return spec.left_predicate.columns
    if relation == normalize_relation(shape.joins[0].right_relation):
        return spec.right_predicate.columns
    return frozenset()


@dataclass
class MatchCounts:
    # NULL is a separate key: it contributes to NOT IN's poison and EXISTS total.
    counts: dict[Any, int] = field(default_factory=dict)
    total: int = 0

    def update(
        self, spec: MembershipSpec, column: str, row: Mapping[str, Any], weight: int
    ) -> None:
        key = spec.key(row[column])
        if not spec.right_predicate.matches(row):
            return
        count = self.counts.get(key, 0) + weight
        if count < 0 or self.total + weight < 0:
            raise ValueError("membership_negative_count")
        if count:
            self.counts[key] = count
        else:
            self.counts.pop(key, None)
        self.total += weight


def membership_identity(shape: MultiTableJoinShape) -> str:
    from smplcache.context import _digest, _typed

    return _digest(_typed(shape))


def restore_membership_manager(manager: Any, state: Mapping[str, Any]) -> None:
    """Rebuild indexes/counts from complete source custody and compare the result.

    Called only on a private staged manager by the WAL restore transaction.
    Serialized indexes are never trusted as a substitute for source rows.
    """
    from smplcache.join import JoinCacheManager
    from smplcache.store_adapter import _decode_typed_item, _deserialize_cache_values
    from smplcache.smplcache import _normalize_group_atom
    from decimal import Decimal

    if state.get("membership_identity") != membership_identity(manager.shape):
        raise ValueError("membership_checkpoint_identity_mismatch")
    aux = state.get("aux_state", {})
    cache = state.get("cache", {})
    if (
        aux.get("primary_keys") != manager.aux.primary_keys
        or aux.get("is_invalidated") is not False
        or aux.get("tombstone_overflowed") is not False
        or any(x["pks"] for x in aux.get("evicted_pks", []))
        or any(x["fks"] for x in aux.get("evicted_fk_buckets", []))
        or cache.get("_from_rows") is not True
    ):
        raise ValueError("membership_checkpoint_incomplete_state")
    tables: dict[str, list[dict[str, Any]]] = {}
    for entry in aux.get("table_rows", []):
        rel = entry["rel"]
        if rel in tables or rel not in manager.shape.relations():
            raise ValueError("membership_checkpoint_relation_mismatch")
        rows = []
        for item in entry["rows"]:
            row = dict(_decode_typed_item(item["row"]))
            pk = _decode_typed_item(item["pk"])
            if pk != _normalize_group_atom(row[manager.aux.pk_col_for(rel)]):
                raise ValueError("membership_checkpoint_primary_key_mismatch")
            rows.append(row)
        tables[rel] = rows
    if set(tables) != manager.shape.relations():
        raise ValueError("membership_checkpoint_incomplete_state")
    rebuilt = JoinCacheManager(manager.shape, tables, primary_keys=manager.primary_keys)
    groups = {}
    for item in cache.get("_group_state", []):
        key = _decode_typed_item(item["k"])
        if key in groups or type(item["nnc"]) is not int or type(item["rc"]) is not int:
            raise ValueError("membership_checkpoint_group_state_mismatch")
        groups[key] = (Decimal(item["s"]), item["nnc"], item["rc"])
    if (
        groups != rebuilt.cache._group_state
        or "values" not in cache
        or _deserialize_cache_values(cache["values"]) != rebuilt.cache.values
    ):
        raise ValueError("membership_checkpoint_result_mismatch")
    manager.cache = rebuilt.cache
    manager.aux_state = rebuilt.aux_state


def membership_matches(
    aux: JoinAuxState,
    fact: Mapping[str, Any],
    *,
    override_rel: str | None,
    removed_pk: Any,
    upserted: tuple[Any, dict[str, Any]] | None,
) -> bool:
    from smplcache.smplcache import normalize_relation

    shape = aux.shape
    spec = shape.membership
    assert spec is not None
    join = shape.joins[0]
    key = spec.key(fact[join.left_key])
    if not spec.left_predicate.matches(fact):
        return False
    counts = aux.membership_counts
    if counts is None:
        raise ValueError("membership_counts_missing")
    total = counts.total
    nulls = counts.counts.get(None, 0)
    matched = counts.counts.get(key, 0) if key is not None else 0
    right = normalize_relation(join.right_relation)
    if override_rel == right:
        adjustments: list[tuple[Mapping[str, Any], int]] = []
        if removed_pk is not None:
            adjustments.append((aux.table_rows[right][removed_pk], -1))
        if upserted is not None:
            adjustments.append((upserted[1], 1))
        for row, weight in adjustments:
            other = spec.key(row[join.right_key])
            if spec.right_predicate.matches(row):
                total += weight
                nulls += weight if other is None else 0
                matched += weight if key is not None and key == other else 0
    if min(total, nulls, matched) < 0:
        raise ValueError("membership_negative_count")
    if spec.uncorrelated:
        present = total > 0
    else:
        present = matched > 0
    if spec.mode in ("IN", "EXISTS"):
        return present
    if spec.mode == "NOT EXISTS":
        return not present
    # SQL: NULL NOT IN (empty subquery) is TRUE. A nonempty NULL-bearing
    # right side makes every unmatched value UNKNOWN, never WHERE TRUE.
    return total == 0 or (key is not None and nulls == 0 and not present)
