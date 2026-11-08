# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
# SPDX-License-Identifier: LicenseRef-Anomalon-Proprietary

from __future__ import annotations

from decimal import Decimal
from typing import Literal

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
