# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
# SPDX-License-Identifier: LicenseRef-Anomalon-Proprietary

from __future__ import annotations

import copy
from decimal import Decimal
from typing import Any, Literal

from hypothesis import given, settings, strategies as st
import pytest

from smplcache import (
    AggregateCache,
    ColdRebuildSubstrate,
    DecisionKind,
    JoinCacheManager,
    Predicate,
    QueryShape,
    SharedJoinAuxPool,
    SortedMultisetExtremumCache,
    WalParsedRecord,
    WalStreamProcessor,
    WriteEvent,
    parse_join_sql,
    parse_sql,
    rebuild_join_cache,
)
from smplcache.substrate import HAS_DUCKDB

SUBSTRATE_BACKENDS: list[Literal["sqlite", "duckdb"]] = (
    ["sqlite", "duckdb"] if HAS_DUCKDB else ["sqlite"]
)


@pytest.mark.parametrize("backend", SUBSTRATE_BACKENDS)
def test_substrate_cold_rebuild_full_lifecycle_sum_and_avg(
    backend: Literal["sqlite", "duckdb"],
) -> None:
    substrate = ColdRebuildSubstrate(backend=backend)
    initial_rows = [
        {
            "id": 1,
            "region": "us",
            "status": "paid",
            "amount": Decimal("100.00"),
            "notes": "a",
        },
        {
            "id": 2,
            "region": "us",
            "status": "paid",
            "amount": Decimal("50.00"),
            "notes": "b",
        },
        {
            "id": 3,
            "region": "eu",
            "status": "paid",
            "amount": Decimal("200.00"),
            "notes": "c",
        },
        {
            "id": 4,
            "region": "eu",
            "status": "pending",
            "amount": Decimal("90.00"),
            "notes": "d",
        },
    ]
    substrate.create_and_seed_table("orders", initial_rows, pk_col="id")

    sum_shape = parse_sql(
        "SELECT region, SUM(amount) FROM orders WHERE status = 'paid' GROUP BY region",
        name="sum_by_region",
    ).shape
    avg_shape = parse_sql(
        "SELECT region, AVG(amount) FROM orders WHERE status = 'paid' GROUP BY region",
        name="avg_by_region",
    ).shape
    assert sum_shape is not None
    assert avg_shape is not None

    sum_cache = substrate.rebuild_aggregate_cache(sum_shape)
    avg_cache = substrate.rebuild_aggregate_cache(avg_shape)
    assert sum_cache._from_rows is True
    assert avg_cache._from_rows is True
    assert sum_cache.values == {"us": Decimal("150.00"), "eu": Decimal("200.00")}
    assert avg_cache.values == {"us": Decimal("75.00"), "eu": Decimal("200.00")}

    # Step 1: KEEP (PRESERVE on disjoint column 'notes')
    ev_keep = WriteEvent(
        relation="orders",
        old={
            "id": 1,
            "region": "us",
            "status": "paid",
            "amount": Decimal("100.00"),
            "notes": "a",
        },
        new={
            "id": 1,
            "region": "us",
            "status": "paid",
            "amount": Decimal("100.00"),
            "notes": "updated",
        },
        changed_cols={"notes"},
        explicit_operation="UPDATE",
    )
    d1_sum, sum_cache, rebuilt1 = substrate.process_or_rebuild(
        sum_shape, sum_cache, ev_keep, apply_to_substrate=True
    )
    d1_avg, avg_cache, _ = substrate.process_or_rebuild(
        avg_shape, avg_cache, ev_keep, apply_to_substrate=False
    )
    assert d1_sum.kind == DecisionKind.PRESERVE
    assert d1_avg.kind == DecisionKind.PRESERVE
    assert rebuilt1 is False

    # Step 2: FIX IN PLACE (REPAIR on amount update)
    ev_repair = WriteEvent(
        relation="orders",
        old={
            "id": 2,
            "region": "us",
            "status": "paid",
            "amount": Decimal("50.00"),
            "notes": "b",
        },
        new={
            "id": 2,
            "region": "us",
            "status": "paid",
            "amount": Decimal("110.00"),
            "notes": "b",
        },
        changed_cols={"amount"},
        explicit_operation="UPDATE",
    )
    d2_sum, sum_cache, rebuilt2 = substrate.process_or_rebuild(
        sum_shape, sum_cache, ev_repair, apply_to_substrate=True
    )
    d2_avg, avg_cache, _ = substrate.process_or_rebuild(
        avg_shape, avg_cache, ev_repair, apply_to_substrate=False
    )
    assert d2_sum.kind == DecisionKind.REPAIR
    assert d2_avg.kind == DecisionKind.REPAIR
    assert rebuilt2 is False
    assert sum_cache.values == {"us": Decimal("210.00"), "eu": Decimal("200.00")}
    assert avg_cache.values == {"us": Decimal("105.00"), "eu": Decimal("200.00")}

    # Step 3: REREAD (INVALIDATE on incomplete WAL event after underlying DB mutation)
    substrate.apply_write_event(
        WriteEvent(
            relation="orders",
            old={
                "id": 4,
                "region": "eu",
                "status": "pending",
                "amount": Decimal("90.00"),
                "notes": "d",
            },
            new={
                "id": 4,
                "region": "eu",
                "status": "paid",
                "amount": Decimal("100.00"),
                "notes": "d",
            },
            explicit_operation="UPDATE",
        )
    )
    ev_incomplete = WriteEvent(
        relation="orders",
        old={"id": 4},
        new={"id": 4, "status": "paid"},
        changed_cols={"status", "amount"},
        unavailable_cols={"amount"},
        explicit_operation="UPDATE",
    )
    d3_sum, sum_cache, rebuilt3 = substrate.process_or_rebuild(
        sum_shape, sum_cache, ev_incomplete, apply_to_substrate=False
    )
    d3_avg, avg_cache, rebuilt3_avg = substrate.process_or_rebuild(
        avg_shape, avg_cache, ev_incomplete, apply_to_substrate=False
    )
    assert d3_sum.kind == DecisionKind.INVALIDATE
    assert d3_avg.kind == DecisionKind.INVALIDATE
    assert rebuilt3 is True
    assert rebuilt3_avg is True
    assert sum_cache._from_rows is True
    assert avg_cache._from_rows is True
    assert sum_cache.values == {"us": Decimal("210.00"), "eu": Decimal("300.00")}
    assert avg_cache.values == {"us": Decimal("105.00"), "eu": Decimal("150.00")}

    # Step 4: FIX IN PLACE after cold rebuild (verify _group_state sums and counts are exact)
    ev_post_rebuild = WriteEvent(
        relation="orders",
        old={
            "id": 3,
            "region": "eu",
            "status": "paid",
            "amount": Decimal("200.00"),
            "notes": "c",
        },
        new={
            "id": 3,
            "region": "eu",
            "status": "paid",
            "amount": Decimal("260.00"),
            "notes": "c",
        },
        changed_cols={"amount"},
        explicit_operation="UPDATE",
    )
    d4_sum, sum_cache, rebuilt4 = substrate.process_or_rebuild(
        sum_shape, sum_cache, ev_post_rebuild, apply_to_substrate=True
    )
    d4_avg, avg_cache, rebuilt4_avg = substrate.process_or_rebuild(
        avg_shape, avg_cache, ev_post_rebuild, apply_to_substrate=False
    )
    assert d4_sum.kind == DecisionKind.REPAIR
    assert d4_avg.kind == DecisionKind.REPAIR
    assert rebuilt4 is False
    assert rebuilt4_avg is False

    oracle_rows = substrate.fetch_table_rows("orders")
    oracle_sum = AggregateCache.from_rows(sum_shape, oracle_rows)
    oracle_avg = AggregateCache.from_rows(avg_shape, oracle_rows)
    assert sum_cache.values == oracle_sum.values
    assert avg_cache.values == oracle_avg.values
    substrate.close()


@pytest.mark.parametrize("backend", SUBSTRATE_BACKENDS)
def test_substrate_cold_rebuild_join_and_extremum(
    backend: Literal["sqlite", "duckdb"],
) -> None:
    substrate = ColdRebuildSubstrate(backend=backend)
    customers = [
        {"id": 10, "region": "us", "tier": "gold"},
        {"id": 20, "region": "eu", "tier": "silver"},
    ]
    orders = [
        {"id": 1, "customer_id": 10, "status": "paid", "amount": Decimal("40.00")},
        {"id": 2, "customer_id": 10, "status": "paid", "amount": Decimal("60.00")},
        {"id": 3, "customer_id": 20, "status": "paid", "amount": Decimal("75.00")},
    ]
    substrate.create_and_seed_table("customers", customers, pk_col="id")
    substrate.create_and_seed_table("orders", orders, pk_col="id")

    jshape = parse_join_sql(
        "SELECT c.region, SUM(o.amount) "
        "FROM orders o JOIN customers c ON o.customer_id = c.id "
        "WHERE o.status = 'paid' GROUP BY c.region"
    ).shape
    assert jshape is not None

    direct_join_cache = substrate.rebuild_aggregate_cache(jshape)
    oracle_join_cache = rebuild_join_cache(
        jshape,
        {
            "orders": substrate.fetch_table_rows("orders"),
            "customers": substrate.fetch_table_rows("customers"),
        },
    )
    assert direct_join_cache.values == oracle_join_cache.values

    mgr = JoinCacheManager(jshape, max_total_rows=20, eviction_policy="wtinylfu")
    rebuilt_mgr_cache = substrate.rebuild_join_manager(mgr)
    assert rebuilt_mgr_cache.values == oracle_join_cache.values

    max_shape = QueryShape(
        name="max_order_by_cust",
        relation="orders",
        predicate_cols={"status"},
        aggregate_cols={"amount"},
        group_cols=("customer_id",),
        agg_fn="max",
        agg_col="amount",
        predicate=Predicate.from_eq("status", "paid"),
    )
    ext_cache = SortedMultisetExtremumCache(max_shape, max_window_per_group=2)
    substrate.rebuild_extremum_cache(ext_cache)
    assert ext_cache.values == {10: Decimal("60.00"), 20: Decimal("75.00")}
    substrate.close()


@pytest.mark.parametrize("backend", SUBSTRATE_BACKENDS)
def test_substrate_missing_before_image_update_and_exact_decimal_sum(
    backend: Literal["sqlite", "duckdb"],
) -> None:
    """
    Regression test for:
    1. ColdRebuildSubstrate.apply_write_event applying an UPDATE when old=None
       (REPLICA IDENTITY NOTHING / missing before-image), so process_or_rebuild
       rebuilds the fresh post-update state rather than stale data.
    2. Exact Decimal SUM/AVG (0.10 + 0.20 == 0.30, zero IEEE-754 float drift)
       and Decimal GROUP BY keys across both SQLite and DuckDB.
    """
    substrate = ColdRebuildSubstrate(backend=backend)
    rows = [
        {"id": 1, "grp": "A", "rate": Decimal("0.10"), "amt": Decimal("0.10")},
        {"id": 2, "grp": "A", "rate": Decimal("0.10"), "amt": Decimal("0.20")},
    ]
    substrate.create_and_seed_table("ledger", rows, pk_col="id")

    shape = parse_sql(
        "SELECT grp, SUM(amt) FROM ledger GROUP BY grp", name="sum_ledger"
    ).shape
    assert shape is not None

    cache = substrate.rebuild_aggregate_cache(shape)
    oracle = AggregateCache.from_rows(shape, rows)
    assert cache.values == oracle.values == {"A": Decimal("0.30")}

    # Grouping by a Decimal column also works without float TypeError
    rate_shape = parse_sql(
        "SELECT rate, SUM(amt) FROM ledger GROUP BY rate", name="sum_by_rate"
    ).shape
    assert rate_shape is not None
    rate_cache = substrate.rebuild_aggregate_cache(rate_shape)
    assert rate_cache.values == {Decimal("0.10"): Decimal("0.30")}

    # UPDATE event with old=None (missing before-image) and apply_to_substrate=True
    ev_missing_old = WriteEvent(
        relation="ledger",
        explicit_operation="UPDATE",
        old=None,
        new={"id": 2, "grp": "A", "rate": Decimal("0.10"), "amt": Decimal("0.45")},
        event_id="upd_no_old",
    )
    dec, cache, rebuilt = substrate.process_or_rebuild(
        shape, cache, ev_missing_old, apply_to_substrate=True
    )
    assert dec.kind == DecisionKind.INVALIDATE
    assert rebuilt is True
    assert cache.values == {"A": Decimal("0.55")}
    substrate.close()


@pytest.mark.parametrize("backend", SUBSTRATE_BACKENDS)
def test_substrate_shared_join_aux_pool_wal_tx_selective_cold_rebuild(
    backend: Literal["sqlite", "duckdb"],
) -> None:
    """
    End-to-end integration test connecting `ColdRebuildSubstrate` (`sqlite` and `duckdb`)
    directly as the `oracle_tables_provider` for `SharedJoinAuxPool.ingest_wal`.
    Verifies that during a multi-statement WAL transaction:
    - an incomplete update on `regions` invalidates `q_3way` while `q_2way` repairs in place,
    - at `COMMIT`, `ColdRebuildSubstrate.oracle_tables_provider()` selectively rebuilds
      `q_3way` (`only_invalidated=True`) from the live SQL substrate without resetting `q_2way`,
    - a rolled-back WAL transaction discards uncommitted mutations cleanly, and
    - both queries match the SQL substrate ground truth at every committed boundary.
    """
    substrate = ColdRebuildSubstrate(backend=backend)
    regions = [
        {"id": 1, "region_name": "NA", "tax_zone": "us_east"},
        {"id": 2, "region_name": "EU", "tax_zone": "eu_west"},
    ]
    customers = [
        {"id": 10, "region_id": 1, "tier": "gold"},
        {"id": 20, "region_id": 2, "tier": "silver"},
    ]
    orders = [
        {"id": 100, "customer_id": 10, "status": "paid", "amount": Decimal("50.00")},
        {"id": 101, "customer_id": 20, "status": "paid", "amount": Decimal("80.00")},
    ]
    substrate.create_and_seed_table("regions", regions, pk_col="id")
    substrate.create_and_seed_table("customers", customers, pk_col="id")
    substrate.create_and_seed_table("orders", orders, pk_col="id")

    q_3way = parse_join_sql(
        "SELECT r.region_name, c.tier, SUM(o.amount) "
        "FROM orders o "
        "JOIN customers c ON o.customer_id = c.id "
        "JOIN regions r ON c.region_id = r.id "
        "WHERE o.status = 'paid' "
        "GROUP BY r.region_name, c.tier",
        name="q_3way",
    ).shape
    q_2way = parse_join_sql(
        "SELECT c.tier, SUM(o.amount) "
        "FROM orders o "
        "JOIN customers c ON o.customer_id = c.id "
        "WHERE o.status = 'paid' "
        "GROUP BY c.tier",
        name="q_2way",
    ).shape
    assert q_3way is not None
    assert q_2way is not None

    pool = SharedJoinAuxPool(
        [q_3way, q_2way],
        max_rows_per_table=10,
        eviction_policy="wtinylfu",
    )
    substrate.rebuild_shared_join_pool(pool)
    initial_rebuilds = substrate.cold_rebuild_count
    assert initial_rebuilds == 1

    provider = substrate.oracle_tables_provider(["orders", "customers", "regions"])

    # Transaction 1:
    # - Complete order INSERT (+30.00 for customer 10 -> gold / NA)
    # - Incomplete regions UPDATE (missing before-image on region 2: EU -> EMEA)
    ev_order_ins = WriteEvent(
        relation="orders",
        old=None,
        new={
            "id": 102,
            "customer_id": 10,
            "status": "paid",
            "amount": Decimal("30.00"),
        },
        explicit_operation="INSERT",
        event_id="tx1_ins",
    )
    ev_region_upd_db = WriteEvent(
        relation="regions",
        old={"id": 2, "region_name": "EU", "tax_zone": "eu_west"},
        new={"id": 2, "region_name": "EMEA", "tax_zone": "eu_west"},
        explicit_operation="UPDATE",
        event_id="tx1_reg_db",
    )
    substrate.apply_write_event(ev_order_ins)
    substrate.apply_write_event(ev_region_upd_db)

    pool.ingest_wal(
        {"status": "BEGIN", "id": "tx_sub_1", "lsn": "0/500"},
        on_invalidate=provider,
    )
    pool.ingest_wal(
        {
            "op": "c",
            "source": {"table": "orders", "txId": "tx_sub_1", "lsn": "0/501"},
            "before": None,
            "after": {
                "id": 102,
                "customer_id": 10,
                "status": "paid",
                "amount": Decimal("30.00"),
            },
        },
        on_invalidate=provider,
    )
    pool.ingest_wal(
        {
            "op": "u",
            "source": {"table": "regions", "txId": "tx_sub_1", "lsn": "0/502"},
            "before": None,
            "after": {"id": 2, "region_name": "EMEA", "tax_zone": "eu_west"},
        },
        on_invalidate=provider,
    )
    decs_tx1 = pool.ingest_wal(
        {"status": "COMMIT", "id": "tx_sub_1", "lsn": "0/505", "event_count": 2},
        on_invalidate=provider,
    )
    assert len(decs_tx1["q_3way"]) == 2
    assert len(decs_tx1["q_2way"]) == 2
    assert decs_tx1["q_3way"][1].kind == DecisionKind.INVALIDATE
    assert decs_tx1["q_2way"][1].kind == DecisionKind.PRESERVE
    # Provider was invoked exactly once at COMMIT to selectively rebuild q_3way
    assert substrate.cold_rebuild_count == initial_rebuilds + 1
    assert pool.invalidated_queries == set()

    # Transaction 2: Rolled-back order DELETE should not affect pool state
    pool.ingest_wal(
        {"status": "BEGIN", "id": "tx_sub_2", "lsn": "0/600"},
        on_invalidate=provider,
    )
    pool.ingest_wal(
        {
            "op": "d",
            "source": {"table": "orders", "txId": "tx_sub_2", "lsn": "0/601"},
            "before": {
                "id": 100,
                "customer_id": 10,
                "status": "paid",
                "amount": Decimal("50.00"),
            },
            "after": None,
        },
        on_invalidate=provider,
    )
    decs_tx2 = pool.ingest_wal(
        {"status": "ROLLBACK", "id": "tx_sub_2", "lsn": "0/602"},
        on_invalidate=provider,
    )
    assert decs_tx2["q_3way"][0].kind == DecisionKind.PRESERVE
    assert decs_tx2["q_3way"][0].reason == "transaction_rollback"
    assert substrate.cold_rebuild_count == initial_rebuilds + 1

    # Verify both queries in the shared pool match fresh ground-truth SQL rebuilds
    live_tables = {
        rel: substrate.fetch_table_rows(rel)
        for rel in ("orders", "customers", "regions")
    }
    oracle_3way = rebuild_join_cache(q_3way, live_tables)
    oracle_2way = rebuild_join_cache(q_2way, live_tables)
    assert (
        pool.caches["q_3way"].values
        == oracle_3way.values
        == {
            ("NA", "gold"): Decimal("80.00"),
            ("EMEA", "silver"): Decimal("80.00"),
        }
    )
    assert (
        pool.caches["q_2way"].values
        == oracle_2way.values
        == {
            "gold": Decimal("80.00"),
            "silver": Decimal("80.00"),
        }
    )
    substrate.close()


_POOL_SP_OP_STRATEGY = st.fixed_dictionaries(
    {
        "kind": st.sampled_from(
            [
                "insert_order",
                "update_order_amount",
                "delete_order",
                "update_customer_tier",
                "update_region_complete",
                "update_region_incomplete",
            ]
        ),
        "order_id": st.integers(min_value=1, max_value=8),
        "customer_id": st.sampled_from([10, 20]),
        "status": st.sampled_from(["paid", "pending"]),
        "amount_int": st.sampled_from([5, 10, 15, 20, 30, 50, 80, 120]),
        "tier": st.sampled_from(["gold", "silver", "platinum"]),
        "region_id": st.sampled_from([1, 2]),
        "region_name": st.sampled_from(["NA", "EU", "EMEA", "APAC"]),
    }
)

_POOL_SP_TX_STEP_STRATEGY = st.fixed_dictionaries(
    {
        "op_sp1": _POOL_SP_OP_STRATEGY,
        "op_sp2": _POOL_SP_OP_STRATEGY,
        "sp2_action": st.sampled_from(["rollback", "release", "keep"]),
        "sp1_action": st.sampled_from(["rollback", "release", "keep"]),
        "outer_commit": st.booleans(),
    }
)


@pytest.mark.parametrize("backend", SUBSTRATE_BACKENDS)
@settings(max_examples=25, deadline=None)
@given(tx_steps=st.lists(_POOL_SP_TX_STEP_STRATEGY, min_size=1, max_size=5))
def test_substrate_hypothesis_shared_join_pool_savepoints_and_extremum_window_exhaustion(
    backend: Literal["sqlite", "duckdb"],
    tx_steps: list[dict[str, Any]],
) -> None:
    """
    Parameterized DuckDB and SQLite `ColdRebuildSubstrate` fuzzing of
    `SharedJoinAuxPool.ingest_wal` under nested savepoint rollbacks combined
    with bounded `max_window_per_group` window exhaustion on
    `SortedMultisetExtremumCache`.

    Invariants verified across both `sqlite` and `duckdb`:
    1. Nested savepoint rollback isolation in `SharedJoinAuxPool.ingest_wal` and
       `WalStreamProcessor`: When a delete that would exhaust `max_window_per_group=2`
       on `SortedMultisetExtremumCache` (or an incomplete update / eviction-inducing
       write on `SharedJoinAuxPool`) occurs after `SAVEPOINT sp2` and is rolled back
       via `ROLLBACK_TO_SAVEPOINT sp2`, committing the outer transaction repairs in
       place without triggering `extremum_window_exhausted` or pool invalidation.
    2. Window exhaustion + selective pool rebuild on released savepoints: When a
       savepoint containing a window-exhausting delete and an incomplete `regions`
       update is released and committed, `SortedMultisetExtremumCache` latches to
       `DecisionKind.INVALIDATE` (`reason == "extremum_window_exhausted"`) and
       rebuilds its top-W window from `ColdRebuildSubstrate.rebuild_extremum_cache`,
       while `SharedJoinAuxPool.ingest_wal` selectively rebuilds only the invalidated
       3-table query (`only_invalidated=True`).
    3. Exact ground-truth parity: After every transaction (`COMMIT`, `ROLLBACK`,
       or savepoint boundary violation), all queries in `SharedJoinAuxPool` and
       both `MIN` and `MAX` `SortedMultisetExtremumCache` instances match fresh
       ground-truth evaluation against the `ColdRebuildSubstrate` (`sqlite` / `duckdb`).
    """
    substrate = ColdRebuildSubstrate(backend=backend)
    initial_regions: dict[int, dict[str, Any]] = {
        1: {"id": 1, "region_name": "NA", "tax_zone": "us_east"},
        2: {"id": 2, "region_name": "EU", "tax_zone": "eu_west"},
    }
    initial_customers: dict[int, dict[str, Any]] = {
        10: {"id": 10, "region_id": 1, "tier": "gold"},
        20: {"id": 20, "region_id": 2, "tier": "silver"},
    }
    # Customer 10 starts with 3 paid orders (10.00, 20.00, 50.00) so max_window_per_group=2
    # retains [10.00, 20.00] for MIN (truncation bound 50.00) and [20.00, 50.00] for MAX.
    initial_orders: dict[int, dict[str, Any]] = {
        1: {"id": 1, "customer_id": 10, "status": "paid", "amount": Decimal("10.00")},
        2: {"id": 2, "customer_id": 10, "status": "paid", "amount": Decimal("20.00")},
        3: {"id": 3, "customer_id": 10, "status": "paid", "amount": Decimal("50.00")},
        4: {"id": 4, "customer_id": 20, "status": "paid", "amount": Decimal("40.00")},
    }
    substrate.create_and_seed_table(
        "regions", list(initial_regions.values()), pk_col="id"
    )
    substrate.create_and_seed_table(
        "customers", list(initial_customers.values()), pk_col="id"
    )
    substrate.create_and_seed_table(
        "orders", list(initial_orders.values()), pk_col="id"
    )

    q_region_cnt = parse_join_sql(
        "SELECT r.region_name, COUNT(*) "
        "FROM orders o "
        "JOIN customers c ON o.customer_id = c.id "
        "JOIN regions r ON c.region_id = r.id "
        "WHERE o.status = 'paid' "
        "GROUP BY r.region_name",
        name="q_region_cnt",
    ).shape
    q_tier_sum = parse_join_sql(
        "SELECT c.tier, SUM(o.amount) "
        "FROM orders o "
        "JOIN customers c ON o.customer_id = c.id "
        "WHERE o.status = 'paid' "
        "GROUP BY c.tier",
        name="q_tier_sum",
    ).shape
    assert q_region_cnt is not None
    assert q_tier_sum is not None

    pool = SharedJoinAuxPool(
        [q_region_cnt, q_tier_sum],
        max_total_rows=10,
        max_tombstones=2,
        eviction_policy="wtinylfu",
    )
    substrate.rebuild_shared_join_pool(pool)

    min_shape = QueryShape(
        name="min_paid_by_cust",
        relation="orders",
        agg_fn="min",
        agg_col="amount",
        group_cols=("customer_id",),
        predicate=Predicate.from_eq("status", "paid"),
    )
    max_shape = QueryShape(
        name="max_paid_by_cust",
        relation="orders",
        agg_fn="max",
        agg_col="amount",
        group_cols=("customer_id",),
        predicate=Predicate.from_eq("status", "paid"),
    )
    min_cache = SortedMultisetExtremumCache(
        min_shape, agg_fn="min", max_window_per_group=2
    )
    max_cache = SortedMultisetExtremumCache(
        max_shape, agg_fn="max", max_window_per_group=2
    )
    substrate.rebuild_extremum_cache(min_cache)
    substrate.rebuild_extremum_cache(max_cache)

    assert min_cache.values == {10: Decimal("10.00"), 20: Decimal("40.00")}
    assert max_cache.values == {10: Decimal("50.00"), 20: Decimal("40.00")}
    assert 10 in min_cache._truncated_groups
    assert 10 in max_cache._truncated_groups

    provider = substrate.oracle_tables_provider(["orders", "customers", "regions"])
    min_proc = WalStreamProcessor(shape=min_shape)
    max_proc = WalStreamProcessor(shape=max_shape)

    def _rebuild_min() -> SortedMultisetExtremumCache:
        return substrate.rebuild_extremum_cache(min_cache)

    def _rebuild_max() -> SortedMultisetExtremumCache:
        return substrate.rebuild_extremum_cache(max_cache)

    def _ingest_wal_all(
        payload: dict[str, Any],
    ) -> tuple[dict[str, list[Any]], list[Any], list[Any]]:
        nonlocal min_cache, max_cache
        d_pool = pool.ingest_wal(payload, on_invalidate=provider)
        d_min, min_cache = min_proc.ingest(
            payload, min_cache, on_invalidate=_rebuild_min
        )
        d_max, max_cache = max_proc.ingest(
            payload, max_cache, on_invalidate=_rebuild_max
        )
        return d_pool, d_min, d_max

    def _assert_substrate_parity() -> None:
        live_tables = {
            rel: substrate.fetch_table_rows(rel)
            for rel in ("orders", "customers", "regions")
        }
        oracle_reg = rebuild_join_cache(q_region_cnt, live_tables)
        oracle_tier = rebuild_join_cache(q_tier_sum, live_tables)
        oracle_min = SortedMultisetExtremumCache.from_rows(
            min_shape, live_tables["orders"], agg_fn="min", max_window_per_group=None
        )
        oracle_max = SortedMultisetExtremumCache.from_rows(
            max_shape, live_tables["orders"], agg_fn="max", max_window_per_group=None
        )
        assert pool.invalidated_queries == set()
        assert min_cache.is_invalidated is False
        assert max_cache.is_invalidated is False
        assert pool.caches["q_region_cnt"].values == oracle_reg.values
        assert pool.caches["q_tier_sum"].values == oracle_tier.values
        assert min_cache.values == oracle_min.values
        assert max_cache.values == oracle_max.values

    # -----------------------------------------------------------------------
    # Deterministic Phase A: Nested savepoint rollback prevents window exhaustion
    # and prevents SharedJoinAuxPool invalidation
    # -----------------------------------------------------------------------
    _ingest_wal_all({"status": "BEGIN", "id": "tx_win_1", "lsn": "0/100"})
    _ingest_wal_all(
        {"status": "SAVEPOINT", "id": "tx_win_1", "savepoint": "sp1", "lsn": "0/101"}
    )
    # Delete order 1 (10.00): leaves [20.00] in min_cache's 2-element window
    del_ord_1 = {
        "op": "d",
        "source": {"table": "orders", "txId": "tx_win_1", "lsn": "0/102"},
        "before": dict(initial_orders[1]),
        "after": None,
    }
    _ingest_wal_all(del_ord_1)

    _ingest_wal_all(
        {"status": "SAVEPOINT", "id": "tx_win_1", "savepoint": "sp2", "lsn": "0/103"}
    )
    # Inside sp2 (to be rolled back): delete order 2 (20.00), which WOULD exhaust
    # min_cache's window for customer 10, plus an incomplete update on regions!
    _ingest_wal_all(
        {
            "op": "d",
            "source": {"table": "orders", "txId": "tx_win_1", "lsn": "0/104"},
            "before": dict(initial_orders[2]),
            "after": None,
        }
    )
    _ingest_wal_all(
        {
            "op": "u",
            "source": {"table": "regions", "txId": "tx_win_1", "lsn": "0/105"},
            "before": None,
            "after": {"id": 2, "region_name": "EMEA", "tax_zone": "eu_west"},
        }
    )

    # Rollback to sp2 and release sp2 + sp1
    d_rb_pool, d_rb_min, _ = _ingest_wal_all(
        {
            "status": "ROLLBACK_TO_SAVEPOINT",
            "id": "tx_win_1",
            "savepoint": "sp2",
            "lsn": "0/106",
        }
    )
    assert d_rb_pool["q_region_cnt"][0].reason == "savepoint_rollback"
    assert d_rb_min[0].reason == "savepoint_rollback"

    _ingest_wal_all(
        {
            "status": "RELEASE_SAVEPOINT",
            "id": "tx_win_1",
            "savepoint": "sp2",
            "lsn": "0/107",
        }
    )
    _ingest_wal_all(
        {
            "status": "RELEASE_SAVEPOINT",
            "id": "tx_win_1",
            "savepoint": "sp1",
            "lsn": "0/108",
        }
    )

    # Apply only the surviving delete of order 1 to the substrate before COMMIT
    substrate.apply_write_event(
        WriteEvent(
            relation="orders",
            old=dict(initial_orders[1]),
            new=None,
            explicit_operation="DELETE",
        )
    )
    initial_orders.pop(1)

    d_c1_pool, d_c1_min, d_c1_max = _ingest_wal_all(
        {"status": "COMMIT", "id": "tx_win_1", "lsn": "0/109", "event_count": 1}
    )
    assert [d.kind for d in d_c1_pool["q_region_cnt"]] == [DecisionKind.REPAIR]
    assert [d.kind for d in d_c1_pool["q_tier_sum"]] == [DecisionKind.REPAIR]
    assert [d.kind for d in d_c1_min] == [DecisionKind.REPAIR]
    assert [d.kind for d in d_c1_max] == [DecisionKind.REPAIR]
    assert min_cache.values[10] == Decimal("20.00")
    _assert_substrate_parity()

    # -----------------------------------------------------------------------
    # Deterministic Phase B: Released savepoint commits window-exhausting delete
    # + incomplete region update -> cold rebuild from SQLite / DuckDB substrate
    # -----------------------------------------------------------------------
    _ingest_wal_all({"status": "BEGIN", "id": "tx_win_2", "lsn": "0/200"})
    _ingest_wal_all(
        {"status": "SAVEPOINT", "id": "tx_win_2", "savepoint": "sp1", "lsn": "0/201"}
    )
    # Delete order 2 (20.00): exhausts min_cache's retained window while order 3 (50.00) remains
    _ingest_wal_all(
        {
            "op": "d",
            "source": {"table": "orders", "txId": "tx_win_2", "lsn": "0/202"},
            "before": dict(initial_orders[2]),
            "after": None,
        }
    )
    # Incomplete update on regions (invalidates q_region_cnt, preserves q_tier_sum)
    _ingest_wal_all(
        {
            "op": "u",
            "source": {"table": "regions", "txId": "tx_win_2", "lsn": "0/203"},
            "before": None,
            "after": {"id": 2, "region_name": "EMEA", "tax_zone": "eu_west"},
        }
    )
    _ingest_wal_all(
        {
            "status": "RELEASE_SAVEPOINT",
            "id": "tx_win_2",
            "savepoint": "sp1",
            "lsn": "0/204",
        }
    )

    substrate.apply_write_event(
        WriteEvent(
            relation="orders",
            old=dict(initial_orders[2]),
            new=None,
            explicit_operation="DELETE",
        )
    )
    initial_orders.pop(2)
    substrate.apply_write_event(
        WriteEvent(
            relation="regions",
            old=dict(initial_regions[2]),
            new={"id": 2, "region_name": "EMEA", "tax_zone": "eu_west"},
            explicit_operation="UPDATE",
        )
    )
    initial_regions[2] = {"id": 2, "region_name": "EMEA", "tax_zone": "eu_west"}

    d_c2_pool, d_c2_min, d_c2_max = _ingest_wal_all(
        {"status": "COMMIT", "id": "tx_win_2", "lsn": "0/205", "event_count": 2}
    )
    assert d_c2_min[0].kind == DecisionKind.INVALIDATE
    assert d_c2_min[0].reason == "extremum_window_exhausted"
    assert d_c2_pool["q_region_cnt"][1].kind == DecisionKind.INVALIDATE
    assert d_c2_pool["q_tier_sum"][0].kind == DecisionKind.REPAIR
    assert d_c2_pool["q_tier_sum"][1].kind == DecisionKind.PRESERVE
    assert min_cache.values[10] == Decimal("50.00")
    _assert_substrate_parity()

    # -----------------------------------------------------------------------
    # Deterministic Phase C: Destroyed savepoint boundary violation on SharedJoinAuxPool
    # -----------------------------------------------------------------------
    _ingest_wal_all({"status": "BEGIN", "id": "tx_win_viol", "lsn": "0/300"})
    _ingest_wal_all(
        {"status": "SAVEPOINT", "id": "tx_win_viol", "savepoint": "sp1", "lsn": "0/301"}
    )
    _ingest_wal_all(
        {"status": "SAVEPOINT", "id": "tx_win_viol", "savepoint": "sp2", "lsn": "0/302"}
    )
    _ingest_wal_all(
        {
            "status": "ROLLBACK_TO_SAVEPOINT",
            "id": "tx_win_viol",
            "savepoint": "sp1",
            "lsn": "0/303",
        }
    )
    # sp2 was destroyed by rolling back to sp1; referencing sp2 fails closed
    d_viol_pool, d_viol_min, _ = _ingest_wal_all(
        {
            "status": "RELEASE_SAVEPOINT",
            "id": "tx_win_viol",
            "savepoint": "sp2",
            "lsn": "0/304",
        }
    )
    assert d_viol_pool["q_region_cnt"][0].kind == DecisionKind.INVALIDATE
    assert d_viol_pool["q_region_cnt"][0].reason == "transaction_boundary_violation"
    assert d_viol_min[0].kind == DecisionKind.INVALIDATE
    assert d_viol_min[0].reason == "transaction_boundary_violation"
    _assert_substrate_parity()

    # -----------------------------------------------------------------------
    # Hypothesis Fuzz Phase: Interleaved nested savepoints + bounded extremum
    # window exhaustion + bounded SharedJoinAuxPool eviction across SQLite & DuckDB
    # -----------------------------------------------------------------------
    staged_orders = copy.deepcopy(initial_orders)
    staged_customers = copy.deepcopy(initial_customers)
    staged_regions = copy.deepcopy(initial_regions)

    def _build_op_event_and_payload(
        op: dict[str, Any],
        orders_map: dict[int, dict[str, Any]],
        customers_map: dict[int, dict[str, Any]],
        regions_map: dict[int, dict[str, Any]],
        tx_id: str,
        lsn_str: str,
    ) -> tuple[WriteEvent | None, dict[str, Any] | None]:
        kind = op["kind"]
        oid = int(op["order_id"])
        cid = int(op["customer_id"])
        amt = Decimal(f"{int(op['amount_int'])}.00")

        if kind == "insert_order":
            new_row = {
                "id": oid,
                "customer_id": cid,
                "status": str(op["status"]),
                "amount": amt,
            }
            if oid in orders_map:
                old_row = dict(orders_map[oid])
                orders_map[oid] = dict(new_row)
                db_evt = WriteEvent(
                    relation="orders",
                    old=old_row,
                    new=new_row,
                    explicit_operation="UPDATE",
                )
                wal_p = {
                    "op": "u",
                    "source": {"table": "orders", "txId": tx_id, "lsn": lsn_str},
                    "before": old_row,
                    "after": new_row,
                }
            else:
                orders_map[oid] = dict(new_row)
                db_evt = WriteEvent(
                    relation="orders",
                    old=None,
                    new=new_row,
                    explicit_operation="INSERT",
                )
                wal_p = {
                    "op": "c",
                    "source": {"table": "orders", "txId": tx_id, "lsn": lsn_str},
                    "before": None,
                    "after": new_row,
                }
            return db_evt, wal_p

        if kind == "update_order_amount":
            if oid not in orders_map:
                return None, None
            old_row = dict(orders_map[oid])
            new_row = dict(old_row)
            new_row["amount"] = amt
            new_row["status"] = str(op["status"])
            orders_map[oid] = dict(new_row)
            return (
                WriteEvent(
                    relation="orders",
                    old=old_row,
                    new=new_row,
                    explicit_operation="UPDATE",
                ),
                {
                    "op": "u",
                    "source": {"table": "orders", "txId": tx_id, "lsn": lsn_str},
                    "before": old_row,
                    "after": new_row,
                },
            )

        if kind == "delete_order":
            if oid not in orders_map:
                return None, None
            old_row = dict(orders_map.pop(oid))
            return (
                WriteEvent(
                    relation="orders",
                    old=old_row,
                    new=None,
                    explicit_operation="DELETE",
                ),
                {
                    "op": "d",
                    "source": {"table": "orders", "txId": tx_id, "lsn": lsn_str},
                    "before": old_row,
                    "after": None,
                },
            )

        if kind == "update_customer_tier":
            old_row = dict(customers_map[cid])
            new_row = dict(old_row)
            new_row["tier"] = str(op["tier"])
            customers_map[cid] = dict(new_row)
            return (
                WriteEvent(
                    relation="customers",
                    old=old_row,
                    new=new_row,
                    explicit_operation="UPDATE",
                ),
                {
                    "op": "u",
                    "source": {"table": "customers", "txId": tx_id, "lsn": lsn_str},
                    "before": old_row,
                    "after": new_row,
                },
            )

        rid = int(op["region_id"])
        old_row = dict(regions_map[rid])
        new_row = dict(old_row)
        new_row["region_name"] = str(op["region_name"])
        regions_map[rid] = dict(new_row)
        incomplete = kind == "update_region_incomplete"
        return (
            WriteEvent(
                relation="regions",
                old=old_row,
                new=new_row,
                explicit_operation="UPDATE",
            ),
            {
                "op": "u",
                "source": {"table": "regions", "txId": tx_id, "lsn": lsn_str},
                "before": None if incomplete else old_row,
                "after": new_row,
            },
        )

    lsn_seq = 1000
    for step_idx, step in enumerate(tx_steps):
        tx_id = f"sub_fuzz_tx_{step_idx}"
        lsn_seq += 1
        _ingest_wal_all({"status": "BEGIN", "id": tx_id, "lsn": f"0/{lsn_seq:06X}"})

        tx_orders = copy.deepcopy(staged_orders)
        tx_customers = copy.deepcopy(staged_customers)
        tx_regions = copy.deepcopy(staged_regions)
        tx_db_events: list[WriteEvent] = []

        # SAVEPOINT sp1
        lsn_seq += 1
        _ingest_wal_all(
            {
                "status": "SAVEPOINT",
                "id": tx_id,
                "savepoint": "sp1",
                "lsn": f"0/{lsn_seq:06X}",
            }
        )
        sp1_snap = (
            copy.deepcopy(tx_orders),
            copy.deepcopy(tx_customers),
            copy.deepcopy(tx_regions),
            len(tx_db_events),
        )

        lsn_seq += 1
        db_ev1, wal_p1 = _build_op_event_and_payload(
            step["op_sp1"],
            tx_orders,
            tx_customers,
            tx_regions,
            tx_id,
            f"0/{lsn_seq:06X}",
        )
        if db_ev1 is not None and wal_p1 is not None:
            tx_db_events.append(db_ev1)
            _ingest_wal_all(wal_p1)

        # SAVEPOINT sp2
        lsn_seq += 1
        _ingest_wal_all(
            {
                "status": "SAVEPOINT",
                "id": tx_id,
                "savepoint": "sp2",
                "lsn": f"0/{lsn_seq:06X}",
            }
        )
        sp2_snap = (
            copy.deepcopy(tx_orders),
            copy.deepcopy(tx_customers),
            copy.deepcopy(tx_regions),
            len(tx_db_events),
        )

        lsn_seq += 1
        db_ev2, wal_p2 = _build_op_event_and_payload(
            step["op_sp2"],
            tx_orders,
            tx_customers,
            tx_regions,
            tx_id,
            f"0/{lsn_seq:06X}",
        )
        if db_ev2 is not None and wal_p2 is not None:
            tx_db_events.append(db_ev2)
            _ingest_wal_all(wal_p2)

        # Resolve sp2
        if step["sp2_action"] == "rollback":
            tx_orders, tx_customers, tx_regions, ev_len2 = (
                copy.deepcopy(sp2_snap[0]),
                copy.deepcopy(sp2_snap[1]),
                copy.deepcopy(sp2_snap[2]),
                sp2_snap[3],
            )
            tx_db_events = tx_db_events[:ev_len2]
            lsn_seq += 1
            _ingest_wal_all(
                {
                    "status": "ROLLBACK_TO_SAVEPOINT",
                    "id": tx_id,
                    "savepoint": "sp2",
                    "lsn": f"0/{lsn_seq:06X}",
                }
            )
        elif step["sp2_action"] == "release":
            lsn_seq += 1
            _ingest_wal_all(
                {
                    "status": "RELEASE_SAVEPOINT",
                    "id": tx_id,
                    "savepoint": "sp2",
                    "lsn": f"0/{lsn_seq:06X}",
                }
            )

        # Resolve sp1
        if step["sp1_action"] == "rollback":
            tx_orders, tx_customers, tx_regions, ev_len1 = (
                copy.deepcopy(sp1_snap[0]),
                copy.deepcopy(sp1_snap[1]),
                copy.deepcopy(sp1_snap[2]),
                sp1_snap[3],
            )
            tx_db_events = tx_db_events[:ev_len1]
            lsn_seq += 1
            _ingest_wal_all(
                {
                    "status": "ROLLBACK_TO_SAVEPOINT",
                    "id": tx_id,
                    "savepoint": "sp1",
                    "lsn": f"0/{lsn_seq:06X}",
                }
            )
        elif step["sp1_action"] == "release":
            lsn_seq += 1
            _ingest_wal_all(
                {
                    "status": "RELEASE_SAVEPOINT",
                    "id": tx_id,
                    "savepoint": "sp1",
                    "lsn": f"0/{lsn_seq:06X}",
                }
            )

        lsn_seq += 1
        if step["outer_commit"]:
            for ev in tx_db_events:
                substrate.apply_write_event(ev)
            staged_orders = tx_orders
            staged_customers = tx_customers
            staged_regions = tx_regions
            _ingest_wal_all(
                {
                    "status": "COMMIT",
                    "id": tx_id,
                    "lsn": f"0/{lsn_seq:06X}",
                    "event_count": len(tx_db_events),
                }
            )
        else:
            _ingest_wal_all(
                {"status": "ROLLBACK", "id": tx_id, "lsn": f"0/{lsn_seq:06X}"}
            )

        _assert_substrate_parity()

    fin_decs = pool.finalize_wal(on_invalidate=provider)
    assert all(d_list == [] for d_list in fin_decs.values())
    substrate.close()


_PARITY_MEASURE_STRATEGY = st.one_of(
    st.none(),
    st.integers(min_value=-500, max_value=500),
    st.sampled_from(
        [
            Decimal("-0.0"),
            Decimal("-0.00"),
            Decimal("0.00"),
            Decimal("0.0001"),
            Decimal("-0.0001"),
            Decimal("0.10"),
            Decimal("0.20"),
            Decimal("-12.345"),
            Decimal("99.9999"),
            Decimal("100.00"),
            Decimal("-250.50"),
        ]
    ),
)

_PARITY_GROUP_STRATEGY = st.one_of(
    st.none(),
    st.sampled_from(["alpha", "beta", "gamma", ""]),
)

_PARITY_ROW_STRATEGY = st.fixed_dictionaries(
    {
        "grp": _PARITY_GROUP_STRATEGY,
        "cust_id": st.sampled_from([1, 2, None]),
        "status": st.sampled_from(["paid", "pending"]),
        "val": _PARITY_MEASURE_STRATEGY,
    }
)

_PARITY_MUTATION_STRATEGY = st.fixed_dictionaries(
    {
        "op": st.sampled_from(["insert", "update", "delete", "incomplete_update"]),
        "row_id": st.integers(min_value=1, max_value=8),
        "grp": _PARITY_GROUP_STRATEGY,
        "cust_id": st.sampled_from([1, 2, None]),
        "status": st.sampled_from(["paid", "pending"]),
        "val": _PARITY_MEASURE_STRATEGY,
    }
)


@settings(max_examples=50, deadline=None)
@given(
    seed_specs=st.lists(_PARITY_ROW_STRATEGY, min_size=1, max_size=6),
    mutations=st.lists(_PARITY_MUTATION_STRATEGY, min_size=1, max_size=6),
)
def test_hypothesis_decimal_float_and_null_collation_parity_across_backends(
    seed_specs: list[dict[str, Any]],
    mutations: list[dict[str, Any]],
) -> None:
    """
    Test 8: Property-based Hypothesis verification of `Decimal`, `float`, and `NULL`
    collation, group-key normalization (`NULL_GROUP_KEY`, `-0.0` normalization),
    multi-row column type inference, and dynamic column type promotion across
    Python (`AggregateCache`, `SortedMultisetExtremumCache`, `JoinCacheManager`),
    SQLite (`sqlite3`), and DuckDB (`duckdb`).
    """
    from smplcache.join import certify_join_event
    from smplcache.smplcache import NULL_GROUP_KEY, certify_event

    # 1. Deterministic edge-case checks:
    #    (a) Row 1 has int, Row 2 has fractional Decimal, Row 3 has Decimal("-0.00") and NULL group key
    #    (b) All-None seeded column followed by dynamic INSERT/UPDATE promotion to int then Decimal
    #    (c) Fail-closed rejection of float/bool in SUM/AVG measure columns
    det_customers = [
        {"id": 1, "tier": "gold"},
        {"id": 2, "tier": None},
    ]
    det_orders_all_null = [
        {"id": 1, "grp": None, "cust_id": 1, "status": "paid", "val": None},
        {"id": 2, "grp": "alpha", "cust_id": 2, "status": "paid", "val": None},
    ]
    sum_shape = QueryShape(
        name="det_sum",
        relation="orders",
        agg_fn="sum",
        agg_col="val",
        group_cols=("grp",),
        predicate=Predicate.from_eq("status", "paid"),
    )
    avg_shape = QueryShape(
        name="det_avg",
        relation="orders",
        agg_fn="avg",
        agg_col="val",
        group_cols=("grp",),
        predicate=Predicate.from_eq("status", "paid"),
    )
    cnt_col_shape = QueryShape(
        name="det_cnt_col",
        relation="orders",
        agg_fn="count",
        agg_col="val",
        group_cols=("grp",),
        predicate=Predicate.from_eq("status", "paid"),
    )
    cnt_star_shape = QueryShape(
        name="det_cnt_star",
        relation="orders",
        agg_fn="count_star",
        group_cols=("grp",),
        predicate=Predicate.from_eq("status", "paid"),
    )
    min_shape = QueryShape(
        name="det_min",
        relation="orders",
        agg_fn="min",
        agg_col="val",
        group_cols=("grp",),
        predicate=Predicate.from_eq("status", "paid"),
    )
    max_shape = QueryShape(
        name="det_max",
        relation="orders",
        agg_fn="max",
        agg_col="val",
        group_cols=("grp",),
        predicate=Predicate.from_eq("status", "paid"),
    )
    join_shape = parse_join_sql(
        "SELECT c.tier, SUM(o.val) "
        "FROM orders o LEFT JOIN customers c ON o.cust_id = c.id "
        "WHERE o.status = 'paid' GROUP BY c.tier",
        name="det_join_sum",
    ).shape
    assert join_shape is not None

    # Fail-closed check for float and bool in SUM/AVG
    for bad_val, bad_reason in (
        (12.34, "float_not_exact"),
        (True, "invalid_evidence_type"),
    ):
        bad_ev = WriteEvent(
            relation="orders",
            old=None,
            new={
                "id": 99,
                "grp": "alpha",
                "cust_id": 1,
                "status": "paid",
                "val": bad_val,
            },
            explicit_operation="INSERT",
        )
        assert certify_event(sum_shape, bad_ev).kind == DecisionKind.INVALIDATE
        assert certify_event(sum_shape, bad_ev).reason == bad_reason
        assert certify_event(avg_shape, bad_ev).kind == DecisionKind.INVALIDATE
        jm_tmp = JoinCacheManager(
            join_shape,
            tables={"orders": det_orders_all_null, "customers": det_customers},
        )
        j_dec = certify_join_event(join_shape, bad_ev, jm_tmp.aux_state)
        assert j_dec.kind == DecisionKind.INVALIDATE
        assert j_dec.reason == bad_reason

    for b_name in SUBSTRATE_BACKENDS:
        sub = ColdRebuildSubstrate(backend=b_name)
        # (a) Empty-seeded table followed by rebuild and dynamic INSERT
        sub.create_and_seed_table("customers", det_customers, pk_col="id")
        sub.create_and_seed_table("orders", [], pk_col="id")
        assert sub.rebuild_aggregate_cache(sum_shape).values == {}
        ext_empty = SortedMultisetExtremumCache(min_shape, agg_fn="min")
        assert sub.rebuild_extremum_cache(ext_empty).values == {}
        sub.apply_write_event(
            WriteEvent(
                relation="orders",
                old=None,
                new={
                    "id": 1,
                    "grp": None,
                    "cust_id": 1,
                    "status": "paid",
                    "val": Decimal("10.25"),
                },
                explicit_operation="INSERT",
            )
        )
        assert sub.rebuild_aggregate_cache(sum_shape).values == {
            NULL_GROUP_KEY: Decimal("10.25")
        }

        # (b) Mixed seed: Row 1 has int(10), Row 2 has Decimal("10.25"), Row 3 has None
        det_orders_mixed = [
            {"id": 1, "grp": "alpha", "cust_id": 1, "status": "paid", "val": 10},
            {
                "id": 2,
                "grp": "alpha",
                "cust_id": 1,
                "status": "paid",
                "val": Decimal("10.25"),
            },
            {"id": 3, "grp": None, "cust_id": 2, "status": "paid", "val": None},
        ]
        sub.create_and_seed_table("orders", det_orders_mixed, pk_col="id")
        assert sub.rebuild_aggregate_cache(sum_shape).values == {
            "alpha": Decimal("20.25"),
            NULL_GROUP_KEY: None,
        }
        sub.apply_write_event(
            WriteEvent(
                relation="orders",
                old=None,
                new={
                    "id": 4,
                    "grp": "alpha",
                    "cust_id": 1,
                    "status": "paid",
                    "val": Decimal("10.250"),
                },
                explicit_operation="INSERT",
            )
        )
        sub.apply_write_event(
            WriteEvent(
                relation="orders",
                old=det_orders_mixed[2],
                new={
                    "id": 3,
                    "grp": None,
                    "cust_id": 2,
                    "status": "paid",
                    "val": Decimal("-2.50"),
                },
                explicit_operation="UPDATE",
            )
        )
        assert sub.rebuild_aggregate_cache(sum_shape).values == {
            "alpha": Decimal("30.50"),
            NULL_GROUP_KEY: Decimal("-2.50"),
        }
        jm_det = JoinCacheManager(
            join_shape,
            tables={"orders": det_orders_mixed, "customers": det_customers},
        )
        assert sub.rebuild_join_manager(jm_det).values == {
            "gold": Decimal("30.50"),
            NULL_GROUP_KEY: Decimal("-2.50"),
        }

        # (c) Seed with all-None 'val' column first
        sub.create_and_seed_table("orders", det_orders_all_null, pk_col="id")
        c_sum_null = sub.rebuild_aggregate_cache(sum_shape)
        assert c_sum_null.values == {NULL_GROUP_KEY: None, "alpha": None}
        assert NULL_GROUP_KEY in sub.fetch_group_state(sum_shape)

        # Promote all-None 'val' column to int, then to Decimal via apply_write_event
        sub.apply_write_event(
            WriteEvent(
                relation="orders",
                old=det_orders_all_null[0],
                new={"id": 1, "grp": None, "cust_id": 1, "status": "paid", "val": 10},
                explicit_operation="UPDATE",
            )
        )
        sub.apply_write_event(
            WriteEvent(
                relation="orders",
                old=det_orders_all_null[1],
                new={
                    "id": 2,
                    "grp": "alpha",
                    "cust_id": 2,
                    "status": "paid",
                    "val": Decimal("0.25"),
                },
                explicit_operation="UPDATE",
            )
        )
        sub.apply_write_event(
            WriteEvent(
                relation="orders",
                old=None,
                new={
                    "id": 3,
                    "grp": "alpha",
                    "cust_id": 2,
                    "status": "paid",
                    "val": Decimal("-0.00"),
                },
                explicit_operation="INSERT",
            )
        )
        c_sum_prom = sub.rebuild_aggregate_cache(sum_shape)
        assert c_sum_prom.values == {
            NULL_GROUP_KEY: Decimal("10"),
            "alpha": Decimal("0.25"),
        }
        sub.close()

    # 2. Hypothesis 3-way lockstep fuzzing across Python, SQLite, and DuckDB
    orders_map: dict[int, dict[str, Any]] = {}
    for idx, spec in enumerate(seed_specs, start=1):
        orders_map[idx] = {
            "id": idx,
            "grp": spec["grp"],
            "cust_id": spec["cust_id"],
            "status": spec["status"],
            "val": spec["val"],
        }

    substrates: dict[str, ColdRebuildSubstrate] = {
        b: ColdRebuildSubstrate(backend=b) for b in SUBSTRATE_BACKENDS
    }
    try:
        initial_orders_list = list(orders_map.values())
        for sub in substrates.values():
            sub.create_and_seed_table("customers", det_customers, pk_col="id")
            sub.create_and_seed_table("orders", initial_orders_list, pk_col="id")

        py_sum = AggregateCache.from_rows(sum_shape, initial_orders_list)
        py_avg = AggregateCache.from_rows(avg_shape, initial_orders_list)
        py_cnt = AggregateCache.from_rows(cnt_col_shape, initial_orders_list)
        py_cnt_star = AggregateCache.from_rows(cnt_star_shape, initial_orders_list)
        py_min = SortedMultisetExtremumCache.from_rows(
            min_shape, initial_orders_list, agg_fn="min", max_window_per_group=2
        )
        py_max = SortedMultisetExtremumCache.from_rows(
            max_shape, initial_orders_list, agg_fn="max", max_window_per_group=2
        )
        py_join = JoinCacheManager(
            join_shape,
            tables={"orders": initial_orders_list, "customers": det_customers},
        )

        sub_caches: dict[str, dict[str, Any]] = {}
        for b_name, sub in substrates.items():
            ext_min = SortedMultisetExtremumCache(
                min_shape, agg_fn="min", max_window_per_group=2
            )
            ext_max = SortedMultisetExtremumCache(
                max_shape, agg_fn="max", max_window_per_group=2
            )
            sub_jm = JoinCacheManager(
                join_shape,
                tables={"orders": initial_orders_list, "customers": det_customers},
            )
            sub.rebuild_extremum_cache(ext_min)
            sub.rebuild_extremum_cache(ext_max)
            sub.rebuild_join_manager(sub_jm)
            sub_caches[b_name] = {
                "sum": sub.rebuild_aggregate_cache(sum_shape),
                "avg": sub.rebuild_aggregate_cache(avg_shape),
                "cnt": sub.rebuild_aggregate_cache(cnt_col_shape),
                "cnt_star": sub.rebuild_aggregate_cache(cnt_star_shape),
                "min": ext_min,
                "max": ext_max,
                "join": sub.rebuild_aggregate_cache(join_shape),
                "join_mgr": sub_jm,
            }

        def _assert_three_way_parity() -> None:
            curr_rows = list(orders_map.values())
            oracle_sum = AggregateCache.from_rows(sum_shape, curr_rows)
            oracle_avg = AggregateCache.from_rows(avg_shape, curr_rows)
            oracle_cnt = AggregateCache.from_rows(cnt_col_shape, curr_rows)
            oracle_cnt_star = AggregateCache.from_rows(cnt_star_shape, curr_rows)
            oracle_min = SortedMultisetExtremumCache.from_rows(
                min_shape, curr_rows, agg_fn="min"
            )
            oracle_max = SortedMultisetExtremumCache.from_rows(
                max_shape, curr_rows, agg_fn="max"
            )
            oracle_join = rebuild_join_cache(
                join_shape, {"orders": curr_rows, "customers": det_customers}
            )

            assert py_sum.values == oracle_sum.values
            assert py_avg.values == oracle_avg.values
            assert py_cnt.values == oracle_cnt.values
            assert py_cnt_star.values == oracle_cnt_star.values
            assert py_min.values == oracle_min.values
            assert py_max.values == oracle_max.values
            assert py_join.cache.values == oracle_join.values

            for b_name, sub in substrates.items():
                sc = sub_caches[b_name]
                fresh_join = sub.rebuild_aggregate_cache(join_shape)
                assert sc["sum"].values == oracle_sum.values
                assert sc["avg"].values == oracle_avg.values
                assert sc["cnt"].values == oracle_cnt.values
                assert sc["cnt_star"].values == oracle_cnt_star.values
                assert sc["min"].values == oracle_min.values
                assert sc["max"].values == oracle_max.values
                assert fresh_join.values == oracle_join.values
                assert sc["join_mgr"].cache.values == oracle_join.values

        _assert_three_way_parity()

        for mut in mutations:
            rid = int(mut["row_id"])
            op = mut["op"]
            new_row = {
                "id": rid,
                "grp": mut["grp"],
                "cust_id": mut["cust_id"],
                "status": mut["status"],
                "val": mut["val"],
            }

            if op == "insert":
                if rid in orders_map:
                    old_row = dict(orders_map[rid])
                    orders_map[rid] = dict(new_row)
                    db_ev = WriteEvent(
                        relation="orders",
                        old=old_row,
                        new=new_row,
                        explicit_operation="UPDATE",
                    )
                    cdc_ev = db_ev
                else:
                    orders_map[rid] = dict(new_row)
                    db_ev = WriteEvent(
                        relation="orders",
                        old=None,
                        new=new_row,
                        explicit_operation="INSERT",
                    )
                    cdc_ev = db_ev
            elif op == "update":
                if rid not in orders_map:
                    continue
                old_row = dict(orders_map[rid])
                orders_map[rid] = dict(new_row)
                db_ev = WriteEvent(
                    relation="orders",
                    old=old_row,
                    new=new_row,
                    explicit_operation="UPDATE",
                )
                cdc_ev = db_ev
            elif op == "incomplete_update":
                if rid not in orders_map:
                    continue
                old_row = dict(orders_map[rid])
                orders_map[rid] = dict(new_row)
                db_ev = WriteEvent(
                    relation="orders",
                    old=old_row,
                    new=new_row,
                    explicit_operation="UPDATE",
                )
                cdc_ev = WriteEvent(
                    relation="orders",
                    old=None,
                    new=new_row,
                    explicit_operation="UPDATE",
                )
            else:
                if rid not in orders_map:
                    continue
                old_row = dict(orders_map.pop(rid))
                db_ev = WriteEvent(
                    relation="orders",
                    old=old_row,
                    new=None,
                    explicit_operation="DELETE",
                )
                cdc_ev = db_ev

            curr_rows = list(orders_map.values())
            from smplcache.smplcache import process_event

            if process_event(sum_shape, py_sum, cdc_ev).kind == DecisionKind.INVALIDATE:
                py_sum = AggregateCache.from_rows(sum_shape, curr_rows)
            if process_event(avg_shape, py_avg, cdc_ev).kind == DecisionKind.INVALIDATE:
                py_avg = AggregateCache.from_rows(avg_shape, curr_rows)
            if (
                process_event(cnt_col_shape, py_cnt, cdc_ev).kind
                == DecisionKind.INVALIDATE
            ):
                py_cnt = AggregateCache.from_rows(cnt_col_shape, curr_rows)
            if (
                process_event(cnt_star_shape, py_cnt_star, cdc_ev).kind
                == DecisionKind.INVALIDATE
            ):
                py_cnt_star = AggregateCache.from_rows(cnt_star_shape, curr_rows)
            if py_min.process(cdc_ev).kind == DecisionKind.INVALIDATE:
                py_min.rebuild(curr_rows)
            if py_max.process(cdc_ev).kind == DecisionKind.INVALIDATE:
                py_max.rebuild(curr_rows)
            if py_join.process_event(cdc_ev).kind == DecisionKind.INVALIDATE:
                py_join.rebuild({"orders": curr_rows, "customers": det_customers})

            for b_name, sub in substrates.items():
                sub.apply_write_event(db_ev)
                sc = sub_caches[b_name]
                _, sc["sum"], _ = sub.process_or_rebuild(
                    sum_shape, sc["sum"], cdc_ev, apply_to_substrate=False
                )
                _, sc["avg"], _ = sub.process_or_rebuild(
                    avg_shape, sc["avg"], cdc_ev, apply_to_substrate=False
                )
                _, sc["cnt"], _ = sub.process_or_rebuild(
                    cnt_col_shape, sc["cnt"], cdc_ev, apply_to_substrate=False
                )
                _, sc["cnt_star"], _ = sub.process_or_rebuild(
                    cnt_star_shape, sc["cnt_star"], cdc_ev, apply_to_substrate=False
                )
                _, sc["min"], _ = sub.process_or_rebuild(
                    min_shape, sc["min"], cdc_ev, apply_to_substrate=False
                )
                _, sc["max"], _ = sub.process_or_rebuild(
                    max_shape, sc["max"], cdc_ev, apply_to_substrate=False
                )
                if sc["join_mgr"].process_event(cdc_ev).kind == DecisionKind.INVALIDATE:
                    sub.rebuild_join_manager(sc["join_mgr"])

            _assert_three_way_parity()
    finally:
        for sub in substrates.values():
            sub.close()
