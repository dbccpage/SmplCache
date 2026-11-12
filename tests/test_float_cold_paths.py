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


# Tables the adapter did not seed have untyped numeric columns here: SQLite
# keeps each value as written, so the stored float is the written one. (With
# a declared INTEGER or REAL type the adapter refuses them earlier, as
# unknown_source_provenance.)


def _float_join_substrate() -> ColdRebuildSubstrate:
    sub = ColdRebuildSubstrate()
    sub.conn.execute("CREATE TABLE orders(id, customer_id, amount)")
    sub.conn.execute("CREATE TABLE customers(id, tier TEXT)")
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
    # Untyped, so the text is stored and known as written (in a TEXT column
    # of a table the adapter did not seed, numeric text is refused earlier,
    # as unknown_source_provenance).
    sub.conn.execute("CREATE TABLE amounts(amount)")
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
    sub.conn.execute("CREATE TABLE amounts(region, amount)")
    sub.conn.execute("INSERT INTO amounts VALUES (0.5, 1)")
    shape = QueryShape(
        relation="amounts", agg_fn="sum", agg_col="amount", group_cols=("region",)
    )
    with pytest.raises(FloatNotExact, match="float group keys"):
        sub.query_group_state(shape)


# --- Second review: every float refusal is FloatNotExact and leaves no stale
# --- value, whichever check refuses it and whichever caller rebuilds.

GROUPED = QueryShape(
    relation="amounts", agg_fn="sum", agg_col="amount", group_cols=("region",)
)


def test_float_group_key_rebuild_is_an_explicit_outcome():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "amounts", [{"id": 1, "region": 0.25, "amount": 1}], pk_col="id"
    )
    cache = AggregateCache.from_rows(GROUPED, [{"region": "a", "amount": 1}])
    decision, cache, rebuilt = sub.process_or_rebuild(
        GROUPED,
        cache,
        WriteEvent("amounts", new={"id": 2, "region": 0.5, "amount": 3}),
        apply_to_substrate=True,
        pk_col="id",
    )
    assert (decision.kind, decision.reason) == (
        DecisionKind.UNSUPPORTED,
        UNCACHEABLE_FLOAT_AGGREGATE,
    )
    assert rebuilt is False
    assert cache.values == {} and cache.uncacheable_reason == "float_not_exact"


def test_an_uncacheable_cache_is_never_preserved():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "amounts", [{"id": 1, "amount": 0.5, "note": "x"}], pk_col="id"
    )
    cache = AggregateCache.from_rows(SUM, [{"amount": 1}])
    sub.process_or_rebuild(
        SUM, cache, _float_event(2, 0.25), apply_to_substrate=True, pk_col="id"
    )
    assert cache.uncacheable_reason == "float_not_exact"

    # A disjoint-column update would PRESERVE a live cache; an empty refused
    # one must rebuild (and is refused again) instead of being served as {}.
    decision, cache, rebuilt = sub.process_or_rebuild(
        SUM,
        cache,
        WriteEvent("amounts", old={"id": 1, "note": "x"}, new={"id": 1, "note": "y"}),
        apply_to_substrate=True,
        pk_col="id",
    )
    assert decision.reason == UNCACHEABLE_FLOAT_AGGREGATE and rebuilt is False

    # Once the floats are gone, the next event rebuilds cleanly.
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 7, "note": "y"}])
    decision, cache, rebuilt = sub.process_or_rebuild(
        SUM,
        cache,
        WriteEvent("amounts", old={"id": 1, "note": "y"}, new={"id": 1, "note": "z"}),
    )
    assert rebuilt is True and cache.uncacheable_reason is None
    assert cache.values == {(): Decimal(7)}


def _join_substrate(order_cols: str, orders: list[tuple]) -> ColdRebuildSubstrate:
    sub = ColdRebuildSubstrate()
    sub.conn.execute(f"CREATE TABLE orders({order_cols})")
    sub.conn.execute("CREATE TABLE customers(id, tier TEXT)")
    marks = ", ".join("?" * len(orders[0]))
    sub.conn.executemany(f"INSERT INTO orders VALUES ({marks})", orders)
    sub.conn.execute("INSERT INTO customers VALUES (10, 'gold')")
    sub.conn.commit()
    return sub


@pytest.mark.parametrize(
    ("sql", "order_cols", "orders"),
    [
        (  # a float in a predicate column
            "SELECT c.tier, SUM(o.amount) FROM orders o JOIN customers c "
            "ON o.customer_id = c.id WHERE o.price > 1 GROUP BY c.tier",
            "id, customer_id, amount, price",
            [(1, 10, 5, 1.5)],
        ),
        (  # a float in a GROUP BY column
            "SELECT o.price, SUM(o.amount) FROM orders o JOIN customers c "
            "ON o.customer_id = c.id GROUP BY o.price",
            "id, customer_id, amount, price",
            [(1, 10, 5, 1.5)],
        ),
        (  # a float join key
            "SELECT c.tier, COUNT(*) FROM orders o JOIN customers c "
            "ON o.customer_id = c.id GROUP BY c.tier",
            "id, customer_id",
            [(1, 10.0)],
        ),
    ],
    ids=["predicate", "group_key", "join_key"],
)
def test_join_manager_float_refusals_keep_no_stale_value(sql, order_cols, orders):
    sub = _join_substrate(order_cols, orders)
    manager = JoinCacheManager(parse_join_sql(sql).shape)
    manager.cache.values["stale"] = Decimal("99")
    with pytest.raises(FloatNotExact):
        sub.rebuild_join_manager(manager)
    assert manager.cache.values == {}
    assert manager.cache.uncacheable_reason == "float_not_exact"
    assert manager.aux_state.is_invalidated


def test_pool_float_join_key_refusal_drops_every_shape():
    sub = _join_substrate("id, customer_id, amount", [(1, 10.0, 1)])
    pool = _seeded_pool()
    with pytest.raises(FloatNotExact):
        sub.rebuild_shared_join_pool(pool)
    for name in ("a", "b"):
        assert pool.caches[name].values == {}
        assert pool.caches[name].uncacheable_reason == "float_not_exact"
        assert name in pool.invalidated_queries


def test_pool_event_returns_decisions_when_its_rebuild_refuses_a_float():
    pool = _seeded_pool()
    live = {
        "orders": [
            {"id": 9, "customer_id": 10, "amount": Decimal(1)},
            {"id": 10, "customer_id": 10, "amount": 0.5},
        ],
        "customers": [{"id": 10, "tier": "gold"}],
    }
    decisions = pool.process_event(
        WriteEvent("orders", new=live["orders"][1]), on_invalidate=lambda: live
    )
    assert decisions["a"].reason == "float_not_exact"
    assert pool.caches["a"].values == {}
    assert pool.caches["a"].uncacheable_reason == "float_not_exact"
    assert "a" in pool.invalidated_queries


def test_registry_refusal_leaves_no_seeded_runtime_state():
    from smplcache.store_adapter import RegisteredShapesRegistry

    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}], pk_col="id")
    shape = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount", name="t")
    registry = RegisteredShapesRegistry()
    registry.register_shape(
        shape, runtime_state=sub.rebuild_aggregate_cache(shape), substrate=sub
    )

    first = WriteEvent("amounts", new={"id": 2, "amount": 0.5}, event_id="e1")
    sub.apply_write_event(first, pk_col="id")
    (result,) = registry.process_write_event(first)  # refused, not raised
    assert result["reason"] == "float_not_exact"
    assert registry.store.get("t") is None
    assert registry.runtime_states["t"].uncacheable_reason == "float_not_exact"

    # Before the fix the stale runtime state repaired to 15, while origin's
    # SUM is 15.5: the refused float row silently vanished from the answer.
    second = WriteEvent("amounts", new={"id": 3, "amount": 5}, event_id="e2")
    sub.apply_write_event(second, pk_col="id")
    (result,) = registry.process_write_event(second)
    assert result["decision"] == "invalidate"
    assert registry.store.get("t") is None


def test_integral_float_in_an_integer_column_is_refused_on_sqlite():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "amounts", [{"id": 1, "region": 1, "amount": 1}], pk_col="id"
    )
    # INTEGER affinity stores 2.0 as the integer 2: only the taint can tell.
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "region": 2.0, "amount": 2.0}),
        pk_col="id",
    )
    assert [r["amount"] for r in sub.fetch_table_rows("amounts")] == [1, 2]
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)
    with pytest.raises(FloatNotExact):
        sub.query_group_state(
            QueryShape(relation="amounts", agg_fn="count_star", group_cols=("region",))
        )


@pytest.mark.parametrize("backend", BACKENDS)
def test_extremum_sql_cold_path_refuses_a_float(backend):
    from smplcache.normal_forms import SortedMultisetExtremumCache

    sub = ColdRebuildSubstrate(backend=backend)
    sub.create_and_seed_table(
        "t", [{"id": 1, "v": 0.1}, {"id": 2, "v": 0.7}], pk_col="id"
    )
    shape = QueryShape(relation="t", agg_fn="min", agg_col="v")
    ext = SortedMultisetExtremumCache(shape, agg_fn="min")
    # Before the fix this gave Decimal("0.1"), which is not the float's value.
    with pytest.raises(FloatNotExact):
        sub.rebuild_extremum_cache(ext)
    assert ext.values == {} and ext.is_invalidated

    decision, ext, rebuilt = sub.process_or_rebuild(
        shape,
        ext,
        WriteEvent("t", new={"id": 3, "v": 0.2}),
        apply_to_substrate=True,
        pk_col="id",
    )
    assert decision.reason == UNCACHEABLE_FLOAT_AGGREGATE and rebuilt is False


def test_float_keys_round_trip_the_store_wire():
    from smplcache.store_adapter import RedisStoreAdapter

    cache = AggregateCache(values={0.5: Decimal(1)})
    assert list(cache.values) == [FloatKey(0.5)]
    store = RedisStoreAdapter()
    store.set("k", dict(cache.values))
    assert store.get("k") == {FloatKey(0.5): Decimal(1)}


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


def test_the_uncacheable_mark_survives_a_checkpoint():
    from smplcache.debezium import WalStreamProcessor

    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 0.5}], pk_col="id")
    cache = AggregateCache.from_rows(SUM, [{"amount": 1}])
    sub.process_or_rebuild(
        SUM, cache, _float_event(2, 0.25), apply_to_substrate=True, pk_col="id"
    )
    proc = WalStreamProcessor(shape=SUM)
    restored = AggregateCache.from_rows(SUM, [{"amount": 1}])
    proc.restore_checkpoint(proc.checkpoint_state(cache), restored)
    assert restored.values == {}
    assert restored.uncacheable_reason == "float_not_exact"
