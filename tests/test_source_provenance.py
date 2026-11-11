# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""A cached answer equals the origin query, or the query is refused.

Counterexamples from the second review of the float PR:

- SQLite affinity stores the string "2" in an INTEGER column as 2, so the
  storage type is not provenance. The adapter's observed source kinds are, and
  the cold SUM refuses what the exact fold refuses.
- A write the adapter did not observe (directly on the connection) can put a
  float beside verified decimals. SQLite's ``total_changes`` detects it, and
  exact-decimal SUM eligibility is revoked rather than trusted.
- SQL equality joins REAL 10.0 to INTEGER 10, and TEXT '10' to INTEGER 10; the
  type-strict cache does neither. Such joins are refused on every rebuild
  path, so no path returns an answer that differs from the origin SQL.
- Predicate refusals reach the same explicit UNSUPPORTED outcome as float SUM
  refusals, with distinct reasons.
"""

from decimal import Decimal

import pytest

from smplcache import (
    UNCACHEABLE_FLOAT_AGGREGATE,
    UNCACHEABLE_SOURCE_TYPE,
    AggregateCache,
    DecisionKind,
    FloatNotExact,
    JoinCacheManager,
    QueryShape,
    SharedJoinAuxPool,
    SourceTypeRefused,
    WriteEvent,
    parse_join_sql,
    parse_sql,
)
from smplcache.substrate import ColdRebuildSubstrate

SUM = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
JOIN_SQL = (
    "SELECT c.tier, SUM(o.amount) FROM orders o "
    "JOIN customers c ON o.customer_id = c.id GROUP BY c.tier"
)
ORIGIN_SQL = (
    "SELECT c.tier, SUM(o.amount) FROM orders o "
    "JOIN customers c ON o.customer_id = c.id GROUP BY c.tier"
)


def _uncacheable(sub, shape, cache, event):
    decision, cache, rebuilt = sub.process_or_rebuild(
        shape, cache, event, apply_to_substrate=True, pk_col="id"
    )
    assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
    assert cache.values == {}
    return decision.reason, cache.uncacheable_reason


def test_affinity_coerced_string_is_refused_like_the_exact_fold():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
    sub.apply_write_event(WriteEvent("amounts", new={"id": 2, "amount": "2"}))
    stored = sub.conn.execute("SELECT typeof(amount) FROM amounts").fetchall()
    assert stored == [("integer",), ("integer",)]  # storage forgot the string
    with pytest.raises(SourceTypeRefused, match="invalid_evidence_type") as raised:
        sub.query_group_state(SUM)
    assert not isinstance(raised.value, FloatNotExact)
    with pytest.raises(TypeError):
        AggregateCache.from_rows(SUM, [{"amount": 1}, {"amount": "2"}])


def test_affinity_coerced_string_is_an_uncacheable_outcome():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
    cache = sub.rebuild_aggregate_cache(SUM)
    event = WriteEvent("amounts", new={"id": 2, "amount": "2"})
    assert _uncacheable(sub, SUM, cache, event) == (
        UNCACHEABLE_SOURCE_TYPE,
        "invalid_evidence_type",
    )


def test_unobserved_float_write_revokes_the_exact_decimal_sum():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.1")}])
    assert sub.query_group_state(SUM) == {(): (Decimal("0.1"), 1, 1)}
    sub.conn.execute("INSERT INTO amounts VALUES (2, 0.2)")  # behind the adapter
    sub.conn.commit()
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)
    # Revocation is sticky: an observed exact write cannot restore it.
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 3, "amount": Decimal("0.4")}), pk_col="id"
    )
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)


def test_observed_writes_keep_the_exact_decimal_sum():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.1")}])
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "amount": Decimal("0.2")}), pk_col="id"
    )
    assert sub.query_group_state(SUM) == {(): (Decimal("0.3"), 2, 2)}


def test_unobserved_integer_write_keeps_an_integer_sum():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
    sub.conn.execute("INSERT INTO amounts VALUES (2, 2)")
    sub.conn.commit()
    assert sub.query_group_state(SUM) == {(): (Decimal(3), 2, 2)}


def _join_substrate(customer_id, customer_pk):
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "orders", [{"id": 1, "customer_id": customer_id, "amount": 5}]
    )
    sub.create_and_seed_table("customers", [{"id": customer_pk, "tier": "gold"}])
    return sub


def _origin(sub):
    return dict(sub.conn.execute(ORIGIN_SQL).fetchall())


def _cached_paths(sub):
    """Every cold path's answer, or the refusal it raised."""
    shape = parse_join_sql(JOIN_SQL, name="a").shape
    results = {}
    try:
        state = sub.query_group_state(shape)
        results["sql"] = {k: v[0] for k, v in state.items()}
    except SourceTypeRefused as error:
        results["sql"] = error
    manager = JoinCacheManager(shape)
    try:
        sub.rebuild_join_manager(manager)
        results["manager"] = dict(manager.cache.values)
    except SourceTypeRefused as error:
        assert manager.cache.values == {} and manager.cache.uncacheable_reason
        results["manager"] = error
    pool = SharedJoinAuxPool(
        [shape],
        tables={
            "orders": [{"id": 9, "customer_id": 1, "amount": 1}],
            "customers": [{"id": 1, "tier": "gold"}],
        },
    )
    try:
        sub.rebuild_shared_join_pool(pool)
        results["pool"] = dict(pool.caches["a"].values)
    except SourceTypeRefused as error:
        assert pool.caches["a"].values == {} and "a" in pool.invalidated_queries
        results["pool"] = error
    return results


@pytest.mark.parametrize(
    ("customer_id", "customer_pk", "reason"),
    [
        (10.0, 10, "float_not_exact"),
        (10, "10", "mixed_join_key_types"),
    ],
)
def test_mixed_join_keys_are_refused_on_every_path(customer_id, customer_pk, reason):
    sub = _join_substrate(customer_id, customer_pk)
    assert _origin(sub) == {"gold": 5}  # SQL equality joins them
    for path, outcome in _cached_paths(sub).items():
        assert isinstance(outcome, SourceTypeRefused), (path, outcome)
        assert outcome.reason == reason, path


def test_unregistered_tables_are_checked_by_storage_kind():
    sub = ColdRebuildSubstrate()
    sub.conn.execute(
        "CREATE TABLE orders(id INTEGER, customer_id REAL, amount INTEGER)"
    )
    sub.conn.execute("CREATE TABLE customers(id INTEGER, tier TEXT)")
    sub.conn.execute("INSERT INTO orders VALUES (1, 10.0, 5)")
    sub.conn.execute("INSERT INTO customers VALUES (10, 'gold')")
    sub.conn.commit()
    assert _origin(sub) == {"gold": 5}
    with pytest.raises(FloatNotExact):
        sub.query_group_state(parse_join_sql(JOIN_SQL).shape)


def test_same_kind_join_keys_equal_the_origin_on_every_path():
    sub = _join_substrate(10, 10)
    origin = {k: Decimal(v) for k, v in _origin(sub).items()}
    assert origin == {"gold": Decimal(5)}
    for path, outcome in _cached_paths(sub).items():
        assert outcome == origin, path


def test_float_predicate_reaches_the_uncacheable_outcome():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1, "w": 0.5}])
    shape = parse_sql("SELECT SUM(amount) FROM amounts WHERE w > 0.1").shape
    event = WriteEvent("amounts", new={"id": 2, "amount": 2, "w": 0.7})
    assert _uncacheable(sub, shape, AggregateCache(), event) == (
        UNCACHEABLE_FLOAT_AGGREGATE,
        "float_not_exact",
    )


def test_incompatible_predicate_types_reach_the_uncacheable_outcome():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1, "w": "x"}])
    shape = parse_sql("SELECT SUM(amount) FROM amounts WHERE w > 3").shape
    event = WriteEvent("amounts", new={"id": 2, "amount": 2, "w": "y"})
    assert _uncacheable(sub, shape, AggregateCache(), event) == (
        UNCACHEABLE_SOURCE_TYPE,
        "incompatible_source_types",
    )
