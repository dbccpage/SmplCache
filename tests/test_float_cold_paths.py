# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""No path from a binary float to an exact aggregate, cold paths included.

Each test is a counterexample from the review of the float PR. The event path
already refused float SUM repair; these show that the cold rebuilds refuse it
too, so none of them can manufacture ``Decimal("0.3")`` from ``0.1 + 0.2``.

- A float entering a verified-decimal column revokes its exact-decimal SUM for
  good, on SQLite and DuckDB.
- Join, shared-pool and per-shape pool rebuilds get the source float, not a
  Decimal made from it, and leave no stale value when they refuse.
- SQLite numeric TEXT is not exact evidence: the cold SUM refuses it, as the
  exact fold does, instead of disagreeing with SQLite's own float SUM.
- A refused cold rebuild is an explicit outcome (UNSUPPORTED
  ``uncacheable_float_aggregate``, ``rebuilt=False``, ``uncacheable_reason``),
  not an exception escaping ``process_or_rebuild``.
- Float row keys are tagged, so key identity agrees with ``_values_equal``.
"""

from decimal import Decimal

import pytest

from smplcache import (
    UNCACHEABLE_FLOAT_AGGREGATE,
    AggregateCache,
    DecisionKind,
    FloatKey,
    FloatNotExact,
    JoinCacheManager,
    QueryShape,
    SharedJoinAuxPool,
    WriteEvent,
    parse_join_sql,
)
from smplcache.smplcache import _normalize_group_atom, _values_equal
from smplcache.substrate import HAS_DUCKDB, ColdRebuildSubstrate

SUM = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
JOIN_SQL = (
    "SELECT c.tier, SUM(o.amount) FROM orders o "
    "JOIN customers c ON o.customer_id = c.id GROUP BY c.tier"
)
BACKENDS = ["sqlite"] + (["duckdb"] if HAS_DUCKDB else [])


def _float_event(row_id: int, amount: float) -> WriteEvent:
    return WriteEvent("amounts", new={"id": row_id, "amount": amount})


@pytest.mark.parametrize("backend", BACKENDS)
def test_decimal_to_float_transition_never_yields_an_exact_sum(backend):
    sub = ColdRebuildSubstrate(backend=backend)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.1")}])
    cache = sub.rebuild_aggregate_cache(SUM)
    assert cache.values == {(): Decimal("0.1")}

    decision, cache, rebuilt = sub.process_or_rebuild(
        SUM, cache, _float_event(2, 0.2), apply_to_substrate=True, pk_col="id"
    )

    assert (decision.kind, decision.reason) == (
        DecisionKind.UNSUPPORTED,
        UNCACHEABLE_FLOAT_AGGREGATE,
    )
    assert decision.certificate.reason_code == UNCACHEABLE_FLOAT_AGGREGATE
    assert rebuilt is False
    assert cache.values == {} and cache.uncacheable_reason == "float_not_exact"
    with pytest.raises(FloatNotExact):
        sub.rebuild_aggregate_cache(SUM)

    # Eligibility is not regained: later exact decimals cannot re-admit it.
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 3, "amount": Decimal("0.4")}), pk_col="id"
    )
    with pytest.raises(FloatNotExact):
        sub.rebuild_aggregate_cache(SUM)


def test_a_later_clean_rebuild_clears_the_uncacheable_mark():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 0.5}])
    cache = AggregateCache.from_rows(SUM, [{"amount": 1}])
    decision, cache, rebuilt = sub.process_or_rebuild(
        SUM, cache, _float_event(2, 0.25), apply_to_substrate=True, pk_col="id"
    )
    assert cache.uncacheable_reason == "float_not_exact" and rebuilt is False

    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 7}])
    decision, cache, rebuilt = sub.process_or_rebuild(
        SUM, cache, WriteEvent("amounts", new={"id": 2, "amount": 0.5})
    )
    assert decision.kind == DecisionKind.INVALIDATE and rebuilt is True
    assert cache.uncacheable_reason is None
    assert cache.values == {(): Decimal(7)}


def _float_join_substrate() -> ColdRebuildSubstrate:
    sub = ColdRebuildSubstrate()
    sub.conn.execute(
        "CREATE TABLE orders(id INTEGER, customer_id INTEGER, amount REAL)"
    )
    sub.conn.execute("CREATE TABLE customers(id INTEGER, tier TEXT)")
    sub.conn.executemany(
        "INSERT INTO orders VALUES (?, ?, ?)", [(1, 10, 0.1), (2, 10, 0.2)]
    )
    sub.conn.execute("INSERT INTO customers VALUES (10, 'gold')")
    sub.conn.commit()
    return sub


def _seeded_pool() -> SharedJoinAuxPool:
    shape = parse_join_sql(JOIN_SQL, name="a").shape
    exact = parse_join_sql(
        "SELECT c.tier, COUNT(*) FROM orders o "
        "JOIN customers c ON o.customer_id = c.id GROUP BY c.tier",
        name="b",
    ).shape
    tables = {
        "orders": [{"id": 9, "customer_id": 10, "amount": Decimal(1)}],
        "customers": [{"id": 10, "tier": "gold"}],
    }
    pool = SharedJoinAuxPool([shape, exact], tables=tables)
    assert pool.caches["a"].values == {"gold": Decimal(1)}
    return pool


def test_fetch_keeps_floats_on_the_untyped_path():
    rows = _float_join_substrate().fetch_table_rows("orders")
    assert [type(r["amount"]) for r in rows] == [float, float]


def test_join_manager_rebuild_refuses_a_real_sum_and_keeps_no_stale_value():
    sub = _float_join_substrate()
    manager = JoinCacheManager(parse_join_sql(JOIN_SQL).shape)
    manager.cache.values["gold"] = Decimal("99")  # a stale value to be dropped
    with pytest.raises(FloatNotExact, match="float_not_exact"):
        sub.rebuild_join_manager(manager)
    assert manager.cache.values == {}
    assert manager.cache.uncacheable_reason == "float_not_exact"
    assert manager.aux_state.is_invalidated


@pytest.mark.parametrize("only_shape", [False, True])
def test_pool_rebuilds_refuse_a_real_sum_per_shape(only_shape):
    sub = _float_join_substrate()
    pool = _seeded_pool()
    with pytest.raises(FloatNotExact, match=r"\['a'\]"):
        if only_shape:
            sub.rebuild_pool_shape(pool, "a")
        else:
            sub.rebuild_shared_join_pool(pool)
    assert pool.caches["a"].values == {}
    assert pool.caches["a"].uncacheable_reason == "float_not_exact"
    assert "a" in pool.invalidated_queries
    if not only_shape:
        # The exact sibling shape still rebuilt from the same snapshot.
        assert pool.caches["b"].values == {"gold": 2}
        assert "b" not in pool.invalidated_queries


def test_sql_join_group_state_refuses_a_real_sum():
    with pytest.raises(FloatNotExact):
        _float_join_substrate().query_group_state(parse_join_sql(JOIN_SQL).shape)


def test_numeric_text_sum_is_refused_not_parsed():
    sub = ColdRebuildSubstrate()
    sub.conn.execute("CREATE TABLE amounts(amount TEXT)")
    sub.conn.executemany("INSERT INTO amounts VALUES (?)", [("0.1",), ("0.2",)])
    native = sub.conn.execute("SELECT SUM(amount) FROM amounts").fetchone()[0]
    assert native == 0.1 + 0.2  # SQLite parses the text into a binary sum
    with pytest.raises(TypeError, match="invalid_evidence_type") as raised:
        sub.query_group_state(SUM)
    assert not isinstance(raised.value, FloatNotExact)
    with pytest.raises(TypeError):
        AggregateCache.from_rows(SUM, [{"amount": "0.1"}])  # the exact fold agrees


def test_verified_decimal_column_still_sums_exactly():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "amounts",
        [{"id": 1, "amount": Decimal("0.1")}, {"id": 2, "amount": Decimal("0.2")}],
    )
    assert sub.query_group_state(SUM) == {(): (Decimal("0.3"), 2, 2)}


def test_float_group_keys_are_refused_on_the_sql_path_too():
    sub = ColdRebuildSubstrate()
    sub.conn.execute("CREATE TABLE amounts(region REAL, amount INTEGER)")
    sub.conn.execute("INSERT INTO amounts VALUES (0.5, 1)")
    shape = QueryShape(
        relation="amounts", agg_fn="sum", agg_col="amount", group_cols=("region",)
    )
    with pytest.raises(TypeError, match="float group keys"):
        sub.query_group_state(shape)


@pytest.mark.parametrize(
    ("a", "b"),
    [(0.1, Decimal("0.1")), (1.0, 1), (0.5, Decimal("0.5")), (2.0, Decimal(2))],
)
def test_float_key_identity_agrees_with_value_equality(a, b):
    assert _values_equal(a, b) is False
    assert _normalize_group_atom(a) != _normalize_group_atom(b)
    assert _normalize_group_atom(a) == FloatKey(a)


def test_float_keys_follow_ieee_equality():
    assert _normalize_group_atom(0.0) == _normalize_group_atom(-0.0)
    assert hash(_normalize_group_atom(0.0)) == hash(_normalize_group_atom(-0.0))
    assert _normalize_group_atom(0.1 + 0.2) != _normalize_group_atom(0.3)
