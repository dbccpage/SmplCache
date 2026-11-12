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


def test_unobserved_integer_write_refuses_the_integer_sum():
    # INTEGER affinity rewrites ``'2'`` and ``2.0`` to ``2``, so a stored
    # integer after an unobserved write is no longer evidence of an integer
    # source. The integer column is refused, not certified (RD-9.2).
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
    sub.conn.execute("INSERT INTO amounts VALUES (2, 2)")
    sub.conn.commit()
    with pytest.raises(SourceTypeRefused):
        sub.query_group_state(SUM)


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
    # No declared types: SQLite stores each value as written, so the stored
    # kinds are the written ones.
    sub = ColdRebuildSubstrate()
    sub.conn.execute("CREATE TABLE orders(id, customer_id, amount)")
    sub.conn.execute("CREATE TABLE customers(id, tier TEXT)")
    sub.conn.execute("INSERT INTO orders VALUES (1, 10.0, 5)")
    sub.conn.execute("INSERT INTO customers VALUES (10, 'gold')")
    sub.conn.commit()
    assert _origin(sub) == {"gold": 5}
    with pytest.raises(FloatNotExact):
        sub.query_group_state(parse_join_sql(JOIN_SQL).shape)


def test_unregistered_typed_tables_have_unknown_source_provenance():
    # INTEGER/REAL affinity converts what is written: the stored kinds are
    # not the written ones, so typed reads are refused by name.
    sub = ColdRebuildSubstrate()
    sub.conn.execute(
        "CREATE TABLE orders(id INTEGER, customer_id REAL, amount INTEGER)"
    )
    sub.conn.execute("CREATE TABLE customers(id INTEGER, tier TEXT)")
    sub.conn.execute("INSERT INTO orders VALUES (1, 10, '5')")
    sub.conn.execute("INSERT INTO customers VALUES (10, 'gold')")
    sub.conn.commit()
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(parse_join_sql(JOIN_SQL).shape)
    assert caught.value.reason == "unknown_source_provenance"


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


# Third review: provenance ownership. The adapter owns the substrate's writes;
# anything it did not write revokes exact-decimal eligibility before a read.


def _seed_decimal(sub):
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.1")}])
    assert sub.query_group_state(SUM) == {(): (Decimal("0.1"), 1, 1)}


def test_a_write_from_another_connection_revokes_the_exact_decimal_sum(tmp_path):
    import sqlite3

    path = str(tmp_path / "substrate.db")
    sub = ColdRebuildSubstrate(database=path)
    _seed_decimal(sub)
    other = sqlite3.connect(path)
    before = sub.conn.total_changes
    other.execute("INSERT INTO amounts VALUES (2, 0.2)")
    other.commit()
    other.close()
    assert sub.conn.total_changes == before  # invisible to total_changes
    native = sub.conn.execute("SELECT SUM(amount) FROM amounts").fetchone()[0]
    assert native == 0.1 + 0.2
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)
    sub.close()


def test_set_watermark_does_not_absorb_an_unobserved_write():
    sub = ColdRebuildSubstrate()
    _seed_decimal(sub)
    sub.conn.execute("INSERT INTO amounts VALUES (2, 0.2)")
    sub.conn.commit()
    sub.set_watermark("0/1")
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)
    sub.set_watermark("0/2")
    with pytest.raises(FloatNotExact):  # permanently ineligible
        sub.query_group_state(SUM)


def test_seeding_another_table_does_not_absorb_an_unobserved_write():
    sub = ColdRebuildSubstrate()
    _seed_decimal(sub)
    sub.conn.execute("INSERT INTO amounts VALUES (2, 0.2)")
    sub.conn.commit()
    sub.create_and_seed_table("other", [{"id": 1, "x": 1}])
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)


def test_watermarked_adapter_writes_stay_exact():
    sub = ColdRebuildSubstrate()
    _seed_decimal(sub)
    sub.apply_write_event(
        WriteEvent(
            "amounts",
            new={"id": 2, "amount": Decimal("0.2")},
            boundary_clock="0/16B3748",
        ),
        pk_col="id",
    )
    sub.set_watermark("0/16B3750")
    assert sub.query_group_state(SUM) == {(): (Decimal("0.3"), 2, 2)}


@pytest.mark.parametrize("fn", ["min", "max"])
def test_cold_extremum_refuses_floats_like_the_row_path(fn):
    from smplcache import SortedMultisetExtremumCache

    shape = QueryShape(relation="amounts", agg_fn=fn, agg_col="amount")
    rows = [{"id": 1, "amount": 0.1}, {"id": 2, "amount": 0.5}]
    with pytest.raises(FloatNotExact):  # row path
        SortedMultisetExtremumCache(shape).rebuild(rows)

    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", rows)
    origin = sub.conn.execute(f"SELECT {fn}(amount) FROM amounts").fetchone()[0]
    assert type(origin) is float
    cache = SortedMultisetExtremumCache(shape)
    with pytest.raises(FloatNotExact):  # cold path, registered table
        sub.rebuild_extremum_cache(cache)
    assert cache.values == {} and cache.is_invalidated

    bare = ColdRebuildSubstrate()
    bare.conn.execute("CREATE TABLE amounts(id, amount)")
    bare.conn.executemany("INSERT INTO amounts VALUES (?, ?)", [(1, 0.1), (2, 0.5)])
    with pytest.raises(FloatNotExact):  # cold path, storage only
        bare.rebuild_extremum_cache(SortedMultisetExtremumCache(shape))


def test_cold_extremum_float_is_an_uncacheable_outcome():
    from smplcache import SortedMultisetExtremumCache

    shape = QueryShape(relation="amounts", agg_fn="min", agg_col="amount")
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
    cache = sub.rebuild_extremum_cache(SortedMultisetExtremumCache(shape))
    assert cache.values == {"extremum": Decimal(1)}
    decision, cache, rebuilt = sub.process_or_rebuild(
        shape,
        cache,
        WriteEvent("amounts", new={"id": 2, "amount": 0.5}),
        apply_to_substrate=True,
        pk_col="id",
    )
    assert (decision.kind, decision.reason, rebuilt) == (
        DecisionKind.UNSUPPORTED,
        UNCACHEABLE_FLOAT_AGGREGATE,
        False,
    )
    assert cache.values == {} and cache.uncacheable_reason == "float_not_exact"


def test_unregistered_float_group_by_is_an_uncacheable_outcome():
    sub = ColdRebuildSubstrate()
    sub.conn.execute("CREATE TABLE amounts(id, region, amount)")
    sub.conn.execute("INSERT INTO amounts VALUES (1, 0.5, 1)")
    shape = QueryShape(
        relation="amounts", agg_fn="sum", agg_col="amount", group_cols=("region",)
    )
    cache = AggregateCache()
    decision, cache, rebuilt = sub.process_or_rebuild(
        shape, cache, WriteEvent("amounts", new={"id": 2, "region": 0.5, "amount": 2})
    )
    assert (decision.reason, rebuilt) == (UNCACHEABLE_FLOAT_AGGREGATE, False)
    assert cache.uncacheable_reason == "float_not_exact"
