# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""
Adversarial challenge test suite for Milestone M2.
Stress-tests Feature F5 (Bounded Tombstone Tracking), Feature F4 (CLI Stream Invalidation Withholding),
and Feature F3 (Checkpoint Recovery Contracts).
"""

from __future__ import annotations

from decimal import Decimal
import contextlib
import io
import json
import sqlite3
import tempfile
from pathlib import Path
from typing import Any
from unittest.mock import patch
from argparse import Namespace

import pytest

from smplcache import (
    AggregateCache,
    JoinAuxState,
    JoinClause,
    JoinCacheManager,
    MultiTableJoinShape,
    parse_join_sql,
    parse_sql,
    rebuild_join_cache,
)
from smplcache.cli import run_stream
from smplcache.debezium import WalStreamProcessor
from smplcache.normal_forms import SortedMultisetExtremumCache
from smplcache.substrate import ColdRebuildSubstrate

# =====================================================================
# 1. Feature F5: Bounded Tombstone Tracking Adversarial Probes
# =====================================================================


def test_adversarial_fk_bucket_eviction_leaks_unbounded_memory() -> None:
    """
    Adversarial Challenge: Verify whether FK bucket evictions respect max_tombstones.
    Contract: Feature F5 budgets COMBINED PK and FK tombstones in JoinAuxState;
    upon overflow, per-key sets are released and tombstone_overflowed is latched.
    """
    shape = MultiTableJoinShape(
        base_relation="orders",
        joins=(
            JoinClause(
                right_relation="customers",
                left_qualifier="orders",
                left_key="customer_id",
                right_key="id",
            ),
        ),
    )
    state = JoinAuxState(shape=shape, max_tombstones=10)

    # Evict 200 distinct foreign key buckets
    for i in range(200):
        state.evict_fk_bucket("orders", "customer_id", i)

    # Under Feature F5, total tombstones should be budgeted and memory bounded
    fk_bucket_count = len(
        state.evicted_fk_buckets.get(("orders", "customer_id"), set())
    )
    assert state.tombstone_overflowed is True, (
        f"Expected tombstone_overflowed to be True after 200 FK bucket evictions with cap=10, "
        f"but got False. total_tombstones={state.total_tombstones()} ignores FK buckets."
    )
    assert (
        fk_bucket_count == 0
    ), f"Expected evicted_fk_buckets to be cleared on overflow, but retained {fk_bucket_count} entries."


def test_adversarial_max_fk_fanout_eviction_churn_unbounded() -> None:
    """
    Adversarial Challenge: Trigger sustained FK bucket evictions via max_fk_fanout.
    Contract: FK bucket evictions must count toward the combined tombstone cap.
    """
    shape = MultiTableJoinShape(
        base_relation="orders",
        joins=(
            JoinClause(
                right_relation="customers",
                left_qualifier="orders",
                left_key="customer_id",
                right_key="id",
            ),
        ),
    )
    # Budget tombstone cap at 5, fanout limit at 1
    state = JoinAuxState.from_tables(
        shape,
        {"customers": [{"id": 1, "name": "Alice"}], "orders": []},
        max_fk_fanout=1,
        max_tombstones=5,
    )

    # Insert 50 pairs of orders with distinct customer_ids exceeding fanout limit 1
    for i in range(50):
        state.apply_row_mutation(
            "orders", "INSERT", {}, {"id": i * 2, "customer_id": i}
        )
        state.apply_row_mutation(
            "orders", "INSERT", {}, {"id": i * 2 + 1, "customer_id": i}
        )

    fk_bucket_count = len(
        state.evicted_fk_buckets.get(("orders", "customer_id"), set())
    )
    assert state.tombstone_overflowed is True, (
        f"Expected tombstone_overflowed to latch after 50 fanout-triggered FK evictions with cap=5, "
        f"but got False. Evicted FK buckets grew unbounded to {fk_bucket_count}."
    )


def test_adversarial_combined_pk_and_fk_tombstone_accounting() -> None:
    """
    Adversarial Challenge: Verify that PK tombstones + FK tombstones share the single max_tombstones budget.
    """
    shape = MultiTableJoinShape(
        base_relation="orders",
        joins=(
            JoinClause(
                right_relation="customers",
                left_qualifier="orders",
                left_key="customer_id",
                right_key="id",
            ),
        ),
    )
    tables: dict[str, list[dict[str, Any]]] = {
        "customers": [{"id": 1, "name": "Alice"}],
        "orders": [{"id": i, "customer_id": 1, "amount": 10} for i in range(10)],
    }
    state = JoinAuxState.from_tables(shape, tables, max_tombstones=4)

    # Evict 2 PK rows
    state.evict_row("orders", 0)
    state.evict_row("orders", 1)
    # Evict 3 FK buckets
    state.evict_fk_bucket("orders", "customer_id", 101)
    state.evict_fk_bucket("orders", "customer_id", 102)
    state.evict_fk_bucket("orders", "customer_id", 103)

    # 2 PKs + 3 FKs = 5 > max_tombstones(4)
    assert (
        state.tombstone_overflowed is True
    ), "Combined PK and FK tombstones (2 + 3 = 5) must exceed max_tombstones=4 and latch overflow."


# =====================================================================
# 2. Feature F3: Checkpoint & Recovery Adversarial Probes
# =====================================================================


def test_adversarial_checkpoint_state_extremum_cache_serialization_crash() -> None:
    """
    Adversarial Challenge: Verify that WalStreamProcessor.checkpoint_state serializes
    SortedMultisetExtremumCache without crashing.
    Bug: _serialize_extremum_cache accesses item[0] and item[1], but _windows holds scalar Decimals.
    """
    shape = parse_sql("SELECT region, MIN(amount) FROM orders GROUP BY region").shape
    assert shape is not None
    cache = SortedMultisetExtremumCache.from_rows(
        shape, [{"region": "us", "amount": 10}, {"region": "us", "amount": 20}]
    )
    proc = WalStreamProcessor(shape=shape)

    # This call must succeed and produce a serializable dictionary
    chk = proc.checkpoint_state(cache)
    assert chk["cache_state"] is not None
    assert chk["cache_state"]["type"] == "SortedMultisetExtremumCache"


def test_adversarial_checkpoint_restore_extremum_cache_roundtrip() -> None:
    """
    Adversarial Challenge: Verify that restoring SortedMultisetExtremumCache from checkpoint
    maintains scalar elements in _windows (not tuples) and allows subsequent incremental writes.
    """
    shape = parse_sql("SELECT region, MIN(amount) FROM orders GROUP BY region").shape
    assert shape is not None
    cache = SortedMultisetExtremumCache.from_rows(
        shape, [{"region": "us", "amount": 10}, {"region": "us", "amount": 20}]
    )
    proc = WalStreamProcessor(shape=shape)

    chk = proc.checkpoint_state(cache)

    restored_cache = SortedMultisetExtremumCache.from_rows(shape, [])
    proc.restore_checkpoint(chk, restored_cache)

    # Restored window elements must be comparable Decimals, not tuples
    win = restored_cache._windows.get("us", [])
    assert len(win) == 2
    assert isinstance(win[0], Decimal)


def test_adversarial_checkpoint_watermark_divergence_on_none_snap_wm() -> None:
    """
    Adversarial Challenge: When authoritative watermark store has advanced (e.g. 0/200),
    restoring a checkpoint with watermark_lsn: None must refuse state revival (fail-closed).
    Bug: restore_checkpoint checks 'snap_wm is not None', allowing None watermark to bypass divergence check.
    """
    shape = parse_sql(
        "SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id"
    ).shape
    assert shape is not None
    sub = ColdRebuildSubstrate()
    sub.set_watermark("0/200", "stream_adv")

    proc = WalStreamProcessor(shape=shape, watermark_store=sub, stream_id="stream_adv")
    target_cache = AggregateCache.from_rows(shape, [{"customer_id": 1, "amount": 500}])

    unwatermarked_checkpoint = {
        "stream_id": "stream_adv",
        "watermark_lsn": None,
        "cache_state": {
            "type": "AggregateCache",
            "values": [{"k": {"t": "int", "v": 1}, "v": {"t": "int", "v": 999}}],
            "_group_state": [],
            "_from_rows": True,
        },
    }

    proc.restore_checkpoint(unwatermarked_checkpoint, target_cache)
    assert (
        proc.is_invalidated is True
    ), "Restoring unwatermarked checkpoint against advanced store (0/200) must refuse revival and mark invalid."
    assert (
        target_cache.values == {}
    ), "Restoring unwatermarked checkpoint against advanced store must clear target cache values."


# =====================================================================
# 3. Feature F4: CLI Stream Invalidation Withholding Probes
# =====================================================================


def test_cli_stream_invalidation_withholding_all_shapes_return_null() -> None:
    """
    Verify CLI stream processor withholds cache values (final_cache_values: null)
    on invalidation across Aggregate, Extremum, and Join shapes.
    """
    # 1. Aggregate
    bad_rec = [
        {
            "op": "u",
            "before": {"id": 1},
            "after": {"id": 1, "amount": 200},
            "source": {"table": "orders", "lsn": "0/10"},
            "old_image_complete": False,
        }
    ]
    args_agg = Namespace(
        stream_file="test",
        sql="SELECT SUM(amount) FROM orders",
        complete_relations="orders",
        strict_transactions=False,
        format="json",
        benchmark=False,
    )
    out_agg = io.StringIO()
    with (
        patch(
            "smplcache.cli._load_wal_records_from_path",
            return_value=(bad_rec, {"orders": [{"id": 1, "amount": 100}]}, None),
        ),
        contextlib.redirect_stdout(out_agg),
    ):
        run_stream(args_agg)
    res_agg = json.loads(out_agg.getvalue())
    assert res_agg["final_cache_values"] is None
    assert res_agg["invalidate_count"] > 0

    # 2. Extremum
    args_ext = Namespace(
        stream_file="test",
        sql="SELECT MIN(amount) FROM orders",
        complete_relations="orders",
        strict_transactions=False,
        format="json",
        benchmark=False,
    )
    out_ext = io.StringIO()
    with (
        patch(
            "smplcache.cli._load_wal_records_from_path",
            return_value=(bad_rec, {"orders": [{"id": 1, "amount": 100}]}, None),
        ),
        contextlib.redirect_stdout(out_ext),
    ):
        run_stream(args_ext)
    res_ext = json.loads(out_ext.getvalue())
    assert res_ext["final_cache_values"] is None
    assert res_ext["invalidate_count"] > 0

    # 3. Join
    args_join = Namespace(
        stream_file="test",
        sql="SELECT c.region, SUM(o.amount) FROM orders o JOIN customers c ON o.customer_id = c.id GROUP BY c.region",
        complete_relations="orders,customers",
        strict_transactions=False,
        format="json",
        benchmark=False,
    )
    out_join = io.StringIO()
    with (
        patch(
            "smplcache.cli._load_wal_records_from_path",
            return_value=(
                bad_rec,
                {
                    "orders": [{"id": 1, "customer_id": 1, "amount": 100}],
                    "customers": [{"id": 1, "region": "us"}],
                },
                None,
            ),
        ),
        contextlib.redirect_stdout(out_join),
    ):
        run_stream(args_join)
    res_join = json.loads(out_join.getvalue())
    assert res_join["final_cache_values"] is None
    assert res_join["invalidate_count"] > 0


# =====================================================================
# 4. Feature F3: Cold Rebuild Substrate Snapshot Isolation
# =====================================================================


def test_cold_rebuild_substrate_consistent_snapshot_locks_concurrent_mutation() -> None:
    """
    Verify that consistent_snapshot() maintains read isolation during multi-table rebuilds
    by acquiring a shared lock preventing concurrent external table modifications.
    """
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as f:
        db_path = f.name

    try:
        sub = ColdRebuildSubstrate(backend="sqlite", database=db_path)
        sub.create_and_seed_table(
            "orders", [{"id": 1, "customer_id": 10, "amount": 50}]
        )
        sub.create_and_seed_table("customers", [{"id": 10, "region": "us"}])

        external_conn = sqlite3.connect(db_path, timeout=0.1)

        with sub.consistent_snapshot():
            _ = sub.fetch_table_rows("orders")
            # An external process attempting to modify customers during the snapshot should fail/lock
            concurrent_write_blocked = False
            try:
                external_conn.execute(
                    "UPDATE customers SET region = 'eu' WHERE id = 10"
                )
                external_conn.commit()
            except sqlite3.OperationalError:
                concurrent_write_blocked = True

            customers_snapshot = sub.fetch_table_rows("customers")

        external_conn.close()
        sub.close()

        assert (
            concurrent_write_blocked is True
        ), "Consistent snapshot transaction must lock database against concurrent writes during rebuild."
        assert customers_snapshot[0]["region"] == "us"
    finally:
        try:
            Path(db_path).unlink()
        except Exception:
            pass
