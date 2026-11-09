# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
# SPDX-License-Identifier: LicenseRef-Anomalon-Proprietary

from __future__ import annotations

from decimal import Decimal
from typing import Any, Literal

import pytest

from smplcache import (
    ColdRebuildSubstrate,
    DecisionKind,
    JoinClause,
    MultiTableJoinShape,
    SharedJoinAuxPool,
    WriteEvent,
    parse_join_sql,
    rebuild_join_cache,
)
from smplcache.substrate import HAS_DUCKDB

SUBSTRATE_BACKENDS: list[Literal["sqlite", "duckdb"]] = (
    ["sqlite", "duckdb"] if HAS_DUCKDB else ["sqlite"]
)


@pytest.mark.parametrize("backend", SUBSTRATE_BACKENDS)
def test_shared_join_aux_pool_register_unregister_and_per_shape_rebuild(
    backend: Literal["sqlite", "duckdb"],
) -> None:
    """
    Test 7: Verify dynamic `register_shape`, `unregister_shape`, and targeted
    per-shape cold rebuilds (`pool.rebuild_shape`, `substrate.rebuild_pool_shape`,
    and `substrate.rebuild_shared_join_pool(..., only_invalidated=True)`) on
    `SharedJoinAuxPool`.
    """
    regions = [
        {"id": 1, "region_name": "NA", "tax_zone": "us_east"},
        {"id": 2, "region_name": "EU", "tax_zone": "eu_west"},
    ]
    customers = [
        {"id": 10, "region_id": 1, "tier": "gold", "country": "US"},
        {"id": 20, "region_id": 2, "tier": "silver", "country": "DE"},
    ]
    orders = [
        {"id": 100, "customer_id": 10, "status": "paid", "amount": Decimal("50.00")},
        {"id": 101, "customer_id": 10, "status": "paid", "amount": Decimal("30.00")},
        {"id": 102, "customer_id": 20, "status": "paid", "amount": Decimal("70.00")},
    ]

    shape_b = parse_join_sql(
        "SELECT c.tier, SUM(o.amount) "
        "FROM orders o JOIN customers c ON o.customer_id = c.id "
        "WHERE o.status = 'paid' GROUP BY c.tier",
        name="shape_b",
    ).shape
    assert shape_b is not None

    pool = SharedJoinAuxPool(
        [shape_b],
        tables={"orders": orders, "customers": customers},
        eviction_policy="wtinylfu",
    )
    assert set(pool.caches.keys()) == {"shape_b"}
    assert pool.caches["shape_b"].values == {
        "gold": Decimal("80.00"),
        "silver": Decimal("70.00"),
    }
    assert pool.aux_state.total_rows() == 5  # 3 orders + 2 customers
    mult_before = pool.cross_query_multiplicity("customers", 10)
    assert mult_before == 3  # 1 + 2 resident child orders for customer 10

    # 1. Cannot unregister the last remaining shape
    with pytest.raises(ValueError, match="last remaining shape"):
        pool.unregister_shape("shape_b")
    assert pool.unregister_shape("nonexistent_shape") is False

    # 2. Register a second 2-table shape seeded directly from resident aux_state (tables=None)
    shape_country = parse_join_sql(
        "SELECT c.country, COUNT(*) "
        "FROM orders o JOIN customers c ON o.customer_id = c.id "
        "WHERE o.status = 'paid' GROUP BY c.country",
        name="shape_country",
    ).shape
    assert shape_country is not None

    country_cache = pool.register_shape(shape_country)
    assert country_cache._from_rows is True
    assert "shape_country" not in pool.invalidated_queries
    assert country_cache.values == {"US": Decimal(2), "DE": Decimal(1)}
    assert pool.cross_query_multiplicity("customers", 10) == mult_before * 2

    # Duplicate registration without replace=True raises ValueError
    with pytest.raises(ValueError, match="already registered"):
        pool.register_shape(shape_country, replace=False)

    # Replacing an existing shape with replace=True updates in place
    shape_country_sum = parse_join_sql(
        "SELECT c.country, SUM(o.amount) "
        "FROM orders o JOIN customers c ON o.customer_id = c.id "
        "WHERE o.status = 'paid' GROUP BY c.country",
        name="shape_country",
    ).shape
    assert shape_country_sum is not None
    replaced_cache = pool.register_shape(shape_country_sum, replace=True)
    assert replaced_cache.values == {
        "US": Decimal("80.00"),
        "DE": Decimal("70.00"),
    }

    # Right join key validation on register_shape
    bad_rk_shape = MultiTableJoinShape(
        base_relation="orders",
        base_alias="o",
        joins=(
            JoinClause(
                left_qualifier="o",
                left_key="customer_id",
                right_relation="customers",
                right_alias="c",
                right_key="tier",  # not primary key 'id'
            ),
        ),
        agg_fn="count_star",
        name="bad_rk",
    )
    with pytest.raises(ValueError, match="Right join key must be the primary key"):
        pool.register_shape(bad_rk_shape)

    # 3. Register a 3-table shape introducing new relation 'regions' via tables={"regions": regions}
    # Verifies FK index (customers, region_id) is populated from resident customers rows!
    shape_a = parse_join_sql(
        "SELECT r.region_name, SUM(o.amount) "
        "FROM orders o "
        "JOIN customers c ON o.customer_id = c.id "
        "JOIN regions r ON c.region_id = r.id "
        "WHERE o.status = 'paid' GROUP BY r.region_name",
        name="shape_a",
    ).shape
    assert shape_a is not None

    cache_a = pool.register_shape(shape_a, tables={"regions": regions})
    assert cache_a._from_rows is True
    assert "shape_a" not in pool.invalidated_queries
    assert cache_a.values == {"NA": Decimal("80.00"), "EU": Decimal("70.00")}
    assert pool.aux_state.total_rows() == 7  # 3 orders + 2 customers + 2 regions
    assert ("customers", "region_id") in pool.aux_state.fk_index
    assert pool.aux_state.fk_index[("customers", "region_id")][1] == {10}
    assert pool.aux_state.fk_index[("customers", "region_id")][2] == {20}
    assert pool.cross_query_multiplicity("customers", 10) == mult_before * 3

    # 4. Register a shape when resident rows are missing required columns or have evicted PKs -> unseeded
    shape_missing_col = parse_join_sql(
        "SELECT c.missing_attr, SUM(o.amount) "
        "FROM orders o JOIN customers c ON o.customer_id = c.id "
        "WHERE o.status = 'paid' GROUP BY c.missing_attr",
        name="shape_missing_col",
    ).shape
    assert shape_missing_col is not None
    unseeded_cache = pool.register_shape(shape_missing_col)
    assert unseeded_cache._from_rows is False
    assert "shape_missing_col" in pool.invalidated_queries
    assert pool.unregister_shape("shape_missing_col") is True
    assert "shape_missing_col" not in pool.invalidated_queries

    # Also test unseeded registration when a relation has an evicted PK
    pool.aux_state.evict_row("regions", 2)
    assert 2 in pool.aux_state.evicted_pks["regions"]
    shape_evicted_reg = parse_join_sql(
        "SELECT r.tax_zone, COUNT(*) "
        "FROM orders o "
        "JOIN customers c ON o.customer_id = c.id "
        "JOIN regions r ON c.region_id = r.id "
        "WHERE o.status = 'paid' GROUP BY r.tax_zone",
        name="shape_evicted_reg",
    ).shape
    assert shape_evicted_reg is not None
    unseeded_ev = pool.register_shape(shape_evicted_reg)
    assert unseeded_ev._from_rows is False
    assert "shape_evicted_reg" in pool.invalidated_queries

    # Unregister both 3-table shapes with prune_unused_relations=True:
    # 'regions' and ('customers', 'region_id') FK index should be pruned!
    assert (
        pool.unregister_shape("shape_evicted_reg", prune_unused_relations=True) is True
    )
    assert pool.unregister_shape("shape_a", prune_unused_relations=True) is True
    assert "regions" not in pool.aux_state.table_rows
    assert ("customers", "region_id") not in pool.aux_state.fk_index
    assert pool.aux_state.total_rows() == 5
    assert pool.cross_query_multiplicity("customers", 10) == mult_before * 2

    # Unregister shape_country so only shape_b remains, then re-register shape_a cleanly
    assert pool.unregister_shape("shape_country", prune_unused_relations=True) is True
    assert pool.cross_query_multiplicity("customers", 10) == mult_before
    pool.register_shape(shape_a, tables={"regions": regions})
    assert pool.aux_state.total_rows() == 7
    assert pool.invalidated_queries == set()

    # 5. Partial invalidation and targeted per-shape rebuild (preserving shape_b identity)
    substrate = ColdRebuildSubstrate(backend=backend)
    substrate.create_and_seed_table("regions", regions, pk_col="id")
    substrate.create_and_seed_table("customers", customers, pk_col="id")
    substrate.create_and_seed_table("orders", orders, pk_col="id")

    shape_b_cache_ref = pool.caches["shape_b"]

    # Event 1: Order INSERT (repairs both shape_b and shape_a in place)
    ev_ord_ins = WriteEvent(
        relation="orders",
        old=None,
        new={
            "id": 103,
            "customer_id": 10,
            "status": "paid",
            "amount": Decimal("20.00"),
        },
        explicit_operation="INSERT",
        event_id="ev_ord_103",
    )
    substrate.apply_write_event(ev_ord_ins)
    decs_1 = pool.process_event(ev_ord_ins)
    assert decs_1["shape_b"].kind == DecisionKind.REPAIR
    assert decs_1["shape_a"].kind == DecisionKind.REPAIR
    assert pool.caches["shape_b"] is shape_b_cache_ref
    assert pool.caches["shape_b"].values == {
        "gold": Decimal("100.00"),
        "silver": Decimal("70.00"),
    }

    # Event 2: Incomplete update on 'regions' (missing before-image):
    # Invalidates shape_a while shape_b (which does not touch 'regions') preserves in place!
    ev_reg_db = WriteEvent(
        relation="regions",
        old={"id": 2, "region_name": "EU", "tax_zone": "eu_west"},
        new={"id": 2, "region_name": "EMEA", "tax_zone": "eu_west"},
        explicit_operation="UPDATE",
        event_id="ev_reg_db_1",
    )
    substrate.apply_write_event(ev_reg_db)
    ev_reg_incomplete = WriteEvent(
        relation="regions",
        old=None,
        new={"id": 2, "region_name": "EMEA", "tax_zone": "eu_west"},
        explicit_operation="UPDATE",
        event_id="ev_reg_inc_1",
    )
    decs_2 = pool.process_event(ev_reg_incomplete)
    assert decs_2["shape_a"].kind == DecisionKind.INVALIDATE
    assert decs_2["shape_b"].kind == DecisionKind.PRESERVE
    assert pool.invalidated_queries == {"shape_a"}
    assert pool.caches["shape_b"] is shape_b_cache_ref

    # Rebuild ONLY shape_a via pool.rebuild_shape("shape_a", ...) supplying only 'regions'
    rebuilt_a_1 = pool.rebuild_shape(
        "shape_a",
        {"regions": substrate.fetch_table_rows("regions")},
    )
    assert pool.invalidated_queries == set()
    assert rebuilt_a_1.values == {"NA": Decimal("100.00"), "EMEA": Decimal("70.00")}
    assert pool.caches["shape_b"] is shape_b_cache_ref
    assert pool.caches["shape_b"].values == {
        "gold": Decimal("100.00"),
        "silver": Decimal("70.00"),
    }

    # Event 3: Another incomplete update on 'regions' + order repair, rebuilt via substrate.rebuild_pool_shape
    ev_reg_db_2 = WriteEvent(
        relation="regions",
        old={"id": 1, "region_name": "NA", "tax_zone": "us_east"},
        new={"id": 1, "region_name": "AMER", "tax_zone": "us_east"},
        explicit_operation="UPDATE",
        event_id="ev_reg_db_2",
    )
    substrate.apply_write_event(ev_reg_db_2)
    decs_3 = pool.process_event(
        WriteEvent(
            relation="regions",
            old=None,
            new={"id": 1, "region_name": "AMER", "tax_zone": "us_east"},
            explicit_operation="UPDATE",
            event_id="ev_reg_inc_2",
        )
    )
    assert decs_3["shape_a"].kind == DecisionKind.INVALIDATE
    assert decs_3["shape_b"].kind == DecisionKind.PRESERVE
    assert pool.invalidated_queries == {"shape_a"}

    rebuilt_a_2 = substrate.rebuild_pool_shape(pool, "shape_a")
    assert pool.invalidated_queries == set()
    assert rebuilt_a_2.values == {"AMER": Decimal("100.00"), "EMEA": Decimal("70.00")}
    assert pool.caches["shape_b"] is shape_b_cache_ref

    # Event 4: Trigger invalidation of shape_a and rebuild via substrate.rebuild_shared_join_pool(pool, only_invalidated=True)
    substrate.apply_write_event(
        WriteEvent(
            relation="regions",
            old={"id": 2, "region_name": "EMEA", "tax_zone": "eu_west"},
            new={"id": 2, "region_name": "EU_CENTRAL", "tax_zone": "eu_west"},
            explicit_operation="UPDATE",
            event_id="ev_reg_db_3",
        )
    )
    pool.process_event(
        WriteEvent(
            relation="regions",
            old=None,
            new={"id": 2, "region_name": "EU_CENTRAL", "tax_zone": "eu_west"},
            explicit_operation="UPDATE",
            event_id="ev_reg_inc_3",
        )
    )
    assert pool.invalidated_queries == {"shape_a"}
    substrate.rebuild_shared_join_pool(pool, only_invalidated=True)
    assert pool.invalidated_queries == set()
    assert pool.caches["shape_b"] is shape_b_cache_ref

    live_tables = {
        rel: substrate.fetch_table_rows(rel)
        for rel in ("orders", "customers", "regions")
    }
    assert (
        pool.caches["shape_a"].values == rebuild_join_cache(shape_a, live_tables).values
    )
    assert (
        pool.caches["shape_b"].values == rebuild_join_cache(shape_b, live_tables).values
    )

    # Event 5: Verify single-pass generator for shape_names in substrate.rebuild_shared_join_pool
    substrate.apply_write_event(
        WriteEvent(
            relation="regions",
            old={"id": 1, "region_name": "AMER", "tax_zone": "us_east"},
            new={"id": 1, "region_name": "NORTH_AMER", "tax_zone": "us_east"},
            explicit_operation="UPDATE",
            event_id="ev_reg_db_4",
        )
    )
    pool.process_event(
        WriteEvent(
            relation="regions",
            old=None,
            new={"id": 1, "region_name": "NORTH_AMER", "tax_zone": "us_east"},
            explicit_operation="UPDATE",
            event_id="ev_reg_inc_4",
        )
    )
    assert pool.invalidated_queries == {"shape_a"}
    substrate.rebuild_shared_join_pool(
        pool,
        only_invalidated=False,
        shape_names=(n for n in ["shape_a"]),
    )
    assert pool.invalidated_queries == set()
    assert pool.caches["shape_a"].values == {
        "NORTH_AMER": Decimal("100.00"),
        "EU_CENTRAL": Decimal("70.00"),
    }
    assert pool.caches["shape_b"] is shape_b_cache_ref

    # 6. Regression: register_shape when l_rel already has an evicted PK must taint evicted_fk_buckets
    pool_ev_fk = SharedJoinAuxPool(
        [shape_b],
        tables={"orders": orders, "customers": customers},
    )
    pool_ev_fk.aux_state.evict_row("customers", 20)
    pool_ev_fk.register_shape(
        shape_a,
        tables={"orders": orders, "customers": customers, "regions": regions},
    )
    assert 2 in pool_ev_fk.aux_state.evicted_fk_buckets[("customers", "region_id")]
    decs_ev_fk = pool_ev_fk.process_event(
        WriteEvent(
            relation="regions",
            old={"id": 2, "region_name": "EU", "tax_zone": "eu_west"},
            new={"id": 2, "region_name": "EMEA", "tax_zone": "eu_west"},
            explicit_operation="UPDATE",
            event_id="ev_reg_ev_fk",
        )
    )
    assert decs_ev_fk["shape_a"].kind == DecisionKind.INVALIDATE
    assert decs_ev_fk["shape_a"].reason == "evicted_join_auxiliary_key"

    # 7. Regression: partial rebuild must not clear tombstone_overflowed while another relation remains overflowed
    pool_ovf = SharedJoinAuxPool(
        [shape_b, shape_a],
        tables={"orders": orders, "customers": customers, "regions": regions},
        max_tombstones=1,
    )
    pool_ovf.aux_state.evict_row("regions", 2)
    pool_ovf.aux_state.evict_row("orders", 102)
    assert pool_ovf.aux_state.tombstone_overflowed is True
    pool_ovf.rebuild_shape("shape_a", {"regions": regions})
    assert pool_ovf.aux_state.tombstone_overflowed is True
    pool_ovf.rebuild_shape("shape_b", {"orders": orders, "customers": customers})
    assert pool_ovf.aux_state.tombstone_overflowed is False

    # 8. Register / unregister across an open WAL transaction
    pool.ingest_wal({"status": "BEGIN", "id": "tx_reg_1"})
    pool.ingest_wal(
        {
            "op": "c",
            "source": {"table": "orders", "txId": "tx_reg_1"},
            "after": {
                "id": 104,
                "customer_id": 20,
                "status": "paid",
                "amount": Decimal("10.00"),
            },
        }
    )
    pool.register_shape(shape_country_sum)
    pool.ingest_wal({"status": "COMMIT", "id": "tx_reg_1"})
    assert pool.caches["shape_b"].values == {
        "gold": Decimal("100.00"),
        "silver": Decimal("80.00"),
    }
    assert pool.caches["shape_country"].values == {
        "US": Decimal("100.00"),
        "DE": Decimal("80.00"),
    }

    substrate.close()
