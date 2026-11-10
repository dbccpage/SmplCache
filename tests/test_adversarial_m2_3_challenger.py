# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""
Adversarial Challenge Verification Suite — Milestone M2 Iteration 2
Authored by Challenger M2-3 (critic / specialist)

Adversarial Stress Scenarios & Empirical Attack Vectors:
1. JoinAuxState:
   - Sustained FK-only evictions (memory bounds, latching, zero residual allocation).
   - Interleaved PK and FK evictions (shared tombstone envelope bounding).
   - Fanout limit churn (sustained max_fk_fanout violations under tombstone bounds).
   - Memory bounds after tombstone_overflowed is latched (1000s of churn events).
   - Fail-closed certification and lookup behavior under latched overflow.

2. SortedMultisetExtremumCache:
   - Multi-cycle checkpoint/restore roundtrips (10+ cycles, MIN and MAX, structure invariance).
   - Subsequent incremental CDC updates (bisect.insort, truncation boundary preservation, deletes).
   - Empty vs populated windows (empty dictionary, empty group window, mixed groups).
   - Negative and fractional Decimals (high-precision fractions, negative values, signed zeros).

3. WalStreamProcessor.restore_checkpoint:
   - Unwatermarked snapshots against unseeded vs advanced authoritative stores.
   - Divergent watermarks: deep cache clearing across all 4 cache types (JoinCacheManager,
     SortedMultisetExtremumCache, AggregateCache, JoinAuxState).
   - Corrupted and malformed checkpoint payloads (malformed wire tags, broken types, fail-closed).
"""

from __future__ import annotations

from decimal import Decimal
import json
from typing import Any
import pytest

from smplcache import (
    AggregateCache,
    Certificate,
    Decision,
    DecisionKind,
    JoinAuxState,
    JoinCacheManager,
    JoinClause,
    MultiTableJoinShape,
    QueryShape,
    WriteEvent,
    parse_join_sql,
    parse_sql,
    rebuild_join_cache,
)
from smplcache.debezium import WalStreamProcessor
from smplcache.join import _EvictedJoinKeyError, certify_join_event
from smplcache.normal_forms import SortedMultisetExtremumCache
from smplcache.store_adapter import InMemoryStoreAdapter
from smplcache.substrate import ColdRebuildSubstrate

# =============================================================================
# 1. JoinAuxState Adversarial Stress Suite
# =============================================================================


class TestJoinAuxStateAdversarialStress:
    """Stress tests covering FK evictions, interleaved churn, fanout, and memory caps."""

    def test_sustained_fk_only_evictions_memory_bound(self) -> None:
        """
        Adversarial Vector: Sustained foreign-key bucket evictions without primary key evictions.
        Verifies:
        - Tombstone overflow latches when FK-only evictions reach max_tombstones.
        - Memory sets are completely released upon latching.
        - Evicting hundreds of subsequent FK buckets consumes zero additional memory.
        - Lookup and join certification fail-close deterministically.
        """
        shape = MultiTableJoinShape(
            base_relation="orders",
            agg_fn="sum",
            agg_col=("orders", "amount"),
            joins=(
                JoinClause(
                    right_relation="customers",
                    left_qualifier="orders",
                    left_key="customer_id",
                    right_key="id",
                ),
            ),
        )
        cap = 15
        state = JoinAuxState(shape=shape, max_tombstones=cap)

        # Evict up to cap FK buckets (fills capacity)
        for i in range(cap):
            state.evict_fk_bucket("orders", "customer_id", i)
            assert state.tombstone_overflowed is False
            assert state.total_tombstones() == i + 1

        # Evicting the (cap + 1)-th FK bucket must breach cap and trigger overflow latch
        state.evict_fk_bucket("orders", "customer_id", cap)
        assert state.tombstone_overflowed is True
        assert state.total_tombstones() == cap

        # All per-key sets must be cleared upon overflow to bound memory
        fk_set = state.evicted_fk_buckets.get(("orders", "customer_id"), set())
        assert (
            len(fk_set) == 0
        ), f"Expected empty evicted_fk_buckets set, got {len(fk_set)}"

        # Churn 500 subsequent FK evictions under latched state
        for i in range(cap, cap + 500):
            state.evict_fk_bucket("orders", "customer_id", i)
            assert state.tombstone_overflowed is True
            assert state.total_tombstones() == cap

        # Memory remains strictly zero for evicted collections
        assert len(state.evicted_fk_buckets.get(("orders", "customer_id"), set())) == 0
        assert sum(len(pks) for pks in state.evicted_pks.values()) == 0

        # Certification must fail closed
        evt = WriteEvent(
            relation="orders",
            operation="INSERT",
            new={"id": 999, "customer_id": 10, "amount": 100},
            event_id="evt_post_overflow",
            old_image_complete=True,
            new_image_complete=True,
            changed_cols_complete=True,
        )
        dec = certify_join_event(shape, evt, state)
        assert dec.kind == DecisionKind.INVALIDATE
        assert dec.reason == "evicted_join_auxiliary_key"

    def test_interleaved_pk_and_fk_evictions_shared_envelope(self) -> None:
        """
        Adversarial Vector: Interleaving primary key row evictions and foreign key bucket evictions.
        Verifies that PK and FK evictions decrement from the exact same shared tombstone budget.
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
        cap = 10
        tables = {
            "customers": [{"id": i, "name": f"Cust_{i}"} for i in range(20)],
            "orders": [{"id": i, "customer_id": i, "amount": 100} for i in range(20)],
        }
        state = JoinAuxState.from_tables(shape, tables, max_tombstones=cap)

        # Evict from customers (dimension relation without outgoing FKs: 1 PK tombstone per row)
        state.evict_row("customers", 0)  # PK: 1
        assert state.total_tombstones() == 1

        state.evict_fk_bucket("orders", "customer_id", 101)  # FK: 1 -> total: 2
        assert state.total_tombstones() == 2

        state.evict_row("customers", 1)  # PK: 2 -> total: 3
        assert state.total_tombstones() == 3

        state.evict_fk_bucket("orders", "customer_id", 102)  # FK: 2 -> total: 4
        state.evict_fk_bucket("orders", "customer_id", 103)  # FK: 3 -> total: 5
        assert state.total_tombstones() == 5

        state.evict_row("customers", 2)  # PK: 3 -> total: 6
        state.evict_row("customers", 3)  # PK: 4 -> total: 7
        state.evict_fk_bucket("orders", "customer_id", 104)  # FK: 4 -> total: 8
        state.evict_fk_bucket("orders", "customer_id", 105)  # FK: 5 -> total: 9
        assert state.total_tombstones() == 9
        assert state.tombstone_overflowed is False

        # 10th eviction reaches cap exactly
        state.evict_row("customers", 4)  # PK: 5 -> total: 10
        assert state.total_tombstones() == 10
        assert state.tombstone_overflowed is False

        # 11th eviction (FK bucket) breaches cap
        state.evict_fk_bucket("orders", "customer_id", 106)
        assert state.tombstone_overflowed is True
        assert state.total_tombstones() == cap

        # Ensure all sets are cleared
        assert sum(len(pks) for pks in state.evicted_pks.values()) == 0
        assert sum(len(bks) for bks in state.evicted_fk_buckets.values()) == 0

    def test_fanout_limit_churn_saturation(self) -> None:
        """
        Adversarial Vector: Rapidly saturate max_fk_fanout with many distinct FK keys.
        Verifies that fanout-induced FK bucket evictions properly count toward max_tombstones,
        latch overflow, and protect memory bounds.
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
        cap = 8
        # max_fk_fanout=2: 3rd order for same customer evicts FK bucket
        state = JoinAuxState.from_tables(
            shape,
            {
                "customers": [{"id": i, "name": f"Cust_{i}"} for i in range(100)],
                "orders": [],
            },
            max_fk_fanout=2,
            max_tombstones=cap,
        )

        # Cause fanout-triggered evictions across 20 different customers
        for cust_id in range(20):
            # Insert 3 orders for cust_id
            for ord_idx in range(3):
                state.apply_row_mutation(
                    "orders",
                    "INSERT",
                    {},
                    {
                        "id": cust_id * 10 + ord_idx,
                        "customer_id": cust_id,
                        "amount": 10,
                    },
                )
            if cust_id >= cap:
                assert state.tombstone_overflowed is True
                assert state.total_tombstones() == cap

        assert state.tombstone_overflowed is True
        # Total tracked evicted FKs must be 0 after latching
        total_evicted_fk_items = sum(len(b) for b in state.evicted_fk_buckets.values())
        assert total_evicted_fk_items == 0

    def test_memory_bounds_after_tombstone_overflowed_churn(self) -> None:
        """
        Adversarial Vector: With tombstone_overflowed latched, execute thousands of
        INSERT, UPDATE, DELETE, evict_row, and evict_fk_bucket calls.
        Verifies memory stays strictly O(1) and no phantom keys are retained.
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
        state = JoinAuxState(shape=shape, max_tombstones=5)
        # Force latch
        state._latch_overflow("orders")
        assert state.tombstone_overflowed is True

        # Heavy churn
        for i in range(2000):
            state.evict_row("orders", i)
            state.evict_fk_bucket("orders", "customer_id", i)
            state.apply_row_mutation(
                "orders",
                "INSERT",
                {},
                {"id": i, "customer_id": i % 10, "amount": 50},
            )
            state.apply_row_mutation(
                "orders",
                "UPDATE",
                {"id": i, "customer_id": i % 10, "amount": 50},
                {"id": i, "customer_id": i % 10, "amount": 99},
            )
            state.apply_row_mutation(
                "orders",
                "DELETE",
                {"id": i, "customer_id": i % 10, "amount": 99},
                {},
            )

        # Assert no tombstone sets grew
        assert sum(len(pks) for pks in state.evicted_pks.values()) == 0
        assert sum(len(bks) for bks in state.evicted_fk_buckets.values()) == 0
        assert state.total_tombstones() == 5

    def test_join_aux_overflow_fail_closed_rebuild_rejection(self) -> None:
        """
        Adversarial Vector: Materializing from resident JoinAuxState when tombstone_overflowed
        is latched must be rejected, producing an unseeded AggregateCache marked invalidated.
        """
        from smplcache.join import SharedJoinAuxPool

        shape = MultiTableJoinShape(
            base_relation="orders",
            name="test_shape",
            joins=(
                JoinClause(
                    right_relation="customers",
                    left_qualifier="orders",
                    left_key="customer_id",
                    right_key="id",
                ),
            ),
        )
        tables = {
            "customers": [{"id": 1, "name": "Alice"}],
            "orders": [{"id": 10, "customer_id": 1, "amount": 100}],
        }
        pool = SharedJoinAuxPool(
            shapes=(shape,), initial_tables=tables, max_tombstones=2
        )
        pool.aux_state._latch_overflow()
        assert pool.aux_state.tombstone_overflowed is True

        # Register shape or attempt materialization without explicit tables
        rebuilt = pool.register_shape(shape, tables=None, replace=True)
        assert rebuilt.values == {}
        assert rebuilt._from_rows is False
        assert "test_shape" in pool.invalidated_queries

    def test_multi_foreign_key_join_tombstone_accounting(self) -> None:
        """
        Adversarial Vector: Child relation with multiple distinct foreign key references.
        3-table join: orders -> customers (customer_id) and orders -> shippers (shipper_id).
        Evicting an order consumes 1 PK + 2 FK bucket tombstones = 3 tombstones from cap.
        """
        shape = MultiTableJoinShape(
            base_relation="orders",
            agg_fn="count_star",
            joins=(
                JoinClause(
                    right_relation="customers",
                    left_qualifier="orders",
                    left_key="customer_id",
                    right_key="id",
                ),
                JoinClause(
                    right_relation="shippers",
                    left_qualifier="orders",
                    left_key="shipper_id",
                    right_key="id",
                ),
            ),
        )
        tables = {
            "customers": [{"id": 1, "name": "Customer 1"}],
            "shippers": [{"id": 10, "name": "Shipper 10"}],
            "orders": [
                {"id": 100, "customer_id": 1, "shipper_id": 10},
                {"id": 101, "customer_id": 1, "shipper_id": 10},
            ],
        }
        # max_tombstones = 5
        state = JoinAuxState.from_tables(shape, tables, max_tombstones=5)
        assert state.total_tombstones() == 0

        # Evict row 100: records 1 PK tombstone (100) + 1 FK tombstone (customer_id=1) + 1 FK tombstone (shipper_id=10)
        # Total = 3
        state.evict_row("orders", 100)
        assert state.total_tombstones() == 3
        assert state.tombstone_overflowed is False

        # Evict row 101: records 1 PK tombstone (101).
        # Notice FK customer_id=1 and shipper_id=10 are already recorded in evicted_fk_buckets!
        # So adding existing FK tombstones does not duplicate them: total = 3 + 1 = 4 <= 5
        state.evict_row("orders", 101)
        assert state.total_tombstones() == 4
        assert state.tombstone_overflowed is False

        # Now evict 1 new FK bucket (customer_id=99) -> total = 5 <= 5
        state.evict_fk_bucket("orders", "customer_id", 99)
        assert state.total_tombstones() == 5
        assert state.tombstone_overflowed is False

        # Next eviction (shipper_id=99) breaches cap 5 -> overflow latches
        state.evict_fk_bucket("orders", "shipper_id", 99)
        assert state.tombstone_overflowed is True
        assert state.total_tombstones() == 5

    def test_randomized_pk_fk_churn_invariant_preservation(self) -> None:
        """
        Adversarial Vector: Property-based pseudo-randomized sequence of PK/FK churn.
        Invariant: total_tombstones() <= max_tombstones ALWAYS holds.
        Once tombstone_overflowed is True, it remains latched without memory leaks.
        """
        import random

        rng = random.Random(42)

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
        cap = 25
        tables = {
            "customers": [{"id": i, "name": f"Cust_{i}"} for i in range(50)],
            "orders": [
                {"id": i, "customer_id": i % 10, "amount": 10} for i in range(50)
            ],
        }
        state = JoinAuxState.from_tables(shape, tables, max_tombstones=cap)

        was_overflowed = False
        for step in range(300):
            action = rng.choice(["evict_row", "evict_fk", "insert"])
            if action == "evict_row":
                rel = rng.choice(["orders", "customers"])
                pk = rng.randint(0, 75)
                state.evict_row(rel, pk)
            elif action == "evict_fk":
                fk = rng.randint(0, 75)
                state.evict_fk_bucket("orders", "customer_id", fk)
            else:
                oid = rng.randint(100, 500)
                cid = rng.randint(0, 50)
                state.apply_row_mutation(
                    "orders", "INSERT", {}, {"id": oid, "customer_id": cid, "amount": 5}
                )

            # Invariant checks
            assert (
                state.total_tombstones() <= cap
            ), f"Step {step}: total_tombstones {state.total_tombstones()} > {cap}"
            if was_overflowed:
                assert (
                    state.tombstone_overflowed is True
                ), f"Step {step}: overflow unlatched!"
                assert sum(len(pks) for pks in state.evicted_pks.values()) == 0
                assert sum(len(bks) for bks in state.evicted_fk_buckets.values()) == 0
            if state.tombstone_overflowed:
                was_overflowed = True


# =============================================================================
# 2. SortedMultisetExtremumCache Adversarial Stress Suite
# =============================================================================


class TestSortedMultisetExtremumCacheAdversarialStress:
    """Stress tests covering checkpoint/restore roundtrips, CDC maintenance, and Decimals."""

    def test_multi_cycle_checkpoint_restore_roundtrip_invariance(self) -> None:
        """
        Adversarial Vector: Multi-cycle checkpoint -> restore -> checkpoint -> restore.
        Verifies that 10 consecutive restore cycles preserve exact data fidelity,
        proper scalar types (Decimal), and internal state fields for MIN and MAX.
        """
        min_shape = parse_sql(
            "SELECT region, MIN(amount) FROM orders GROUP BY region"
        ).shape
        assert min_shape is not None

        seed_rows = [
            {"region": "us-east", "amount": Decimal("10.50")},
            {"region": "us-east", "amount": Decimal("20.75")},
            {"region": "us-east", "amount": Decimal("5.25")},
            {"region": "eu-west", "amount": Decimal("-100.00")},
            {"region": "eu-west", "amount": Decimal("-50.25")},
            {"region": "ap-south", "amount": Decimal("0.00")},
        ]
        cache = SortedMultisetExtremumCache.from_rows(
            min_shape, seed_rows, max_window_per_group=3
        )
        proc = WalStreamProcessor(shape=min_shape)

        current_cache = cache
        for cycle in range(10):
            # Checkpoint
            chk = proc.checkpoint_state(current_cache)
            assert chk["cache_state"] is not None
            assert chk["cache_state"]["type"] == "SortedMultisetExtremumCache"

            # Fresh target cache
            restored = SortedMultisetExtremumCache.from_rows(
                min_shape, [], max_window_per_group=3
            )
            proc.restore_checkpoint(chk, restored)

            # Invariance assertions across cycles
            assert restored.values == {
                "us-east": Decimal("5.25"),
                "eu-west": Decimal("-100.00"),
                "ap-south": Decimal("0.00"),
            }
            # Windows must contain scalar Decimals
            for g_key, win in restored._windows.items():
                for item in win:
                    assert isinstance(
                        item, Decimal
                    ), f"Cycle {cycle}: window item {item!r} is not a Decimal ({type(item)})"

            assert restored._windows["us-east"] == [
                Decimal("5.25"),
                Decimal("10.50"),
                Decimal("20.75"),
            ]
            assert restored._windows["eu-west"] == [
                Decimal("-100.00"),
                Decimal("-50.25"),
            ]
            assert restored._windows["ap-south"] == [Decimal("0.00")]

            current_cache = restored

    def test_post_restore_incremental_cdc_updates_and_bisect_insort(self) -> None:
        """
        Adversarial Vector: Incremental CDC updates (INSERT, UPDATE, DELETE) immediately
        after restoring from checkpoint.
        Verifies that bisect.insort operates on scalar Decimals without TypeError,
        and accurately maintains truncation bounds and extremum values.
        """
        shape = parse_sql("SELECT dept, MIN(salary) FROM emp GROUP BY dept").shape
        assert shape is not None

        seed_rows = [
            {"dept": "eng", "salary": Decimal("100")},
            {"dept": "eng", "salary": Decimal("200")},
            {"dept": "eng", "salary": Decimal("300")},
        ]
        # max_window_per_group=3
        cache = SortedMultisetExtremumCache.from_rows(
            shape, seed_rows, max_window_per_group=3
        )
        proc = WalStreamProcessor(shape=shape)

        chk = proc.checkpoint_state(cache)

        restored = SortedMultisetExtremumCache.from_rows(
            shape, [], max_window_per_group=3
        )
        proc.restore_checkpoint(chk, restored)

        # 1. Incremental INSERT of a smaller value (new minimum)
        restored._insert_into_group("eng", Decimal("50"))
        restored._refresh_all_values()
        assert restored.values["eng"] == Decimal("50")
        assert len(restored._windows["eng"]) == 3  # 300 dropped, 50, 100, 200 kept
        assert restored._windows["eng"] == [
            Decimal("50"),
            Decimal("100"),
            Decimal("200"),
        ]
        assert "eng" in restored._truncated_groups
        assert restored._truncation_bound["eng"] == Decimal("300")

        # 2. Incremental INSERT of an element worse than truncation bound (400 >= 300)
        # Should NOT enter retained window
        restored._insert_into_group("eng", Decimal("400"))
        restored._refresh_all_values()
        assert restored.values["eng"] == Decimal("50")
        assert restored._windows["eng"] == [
            Decimal("50"),
            Decimal("100"),
            Decimal("200"),
        ]
        assert restored._group_counts["eng"] == 5

        # 3. Incremental DELETE of retained middle element (100)
        removed = restored._remove_from_group("eng", Decimal("100"))
        assert removed is True
        restored._refresh_all_values()
        assert restored.values["eng"] == Decimal("50")
        assert restored._windows["eng"] == [Decimal("50"), Decimal("200")]

        # 4. Incremental DELETE of element outside retained window (400 >= 300)
        removed = restored._remove_from_group("eng", Decimal("400"))
        assert removed is True
        assert restored._group_counts["eng"] == 3

    def test_empty_and_zero_populated_extremum_windows(self) -> None:
        """
        Adversarial Vector: Checkpointing and restoring empty, cleared, or mixed windows.
        Verifies:
        - Checkpoint handles completely empty cache without KeyError.
        - Restored cache handles subsequent writes into empty windows cleanly.
        - Deleting all entries from a group cleans up windows and counts.
        """
        shape = parse_sql("SELECT cat, MAX(score) FROM items GROUP BY cat").shape
        assert shape is not None

        empty_cache = SortedMultisetExtremumCache.from_rows(
            shape, [], max_window_per_group=5
        )
        proc = WalStreamProcessor(shape=shape)

        chk = proc.checkpoint_state(empty_cache)
        assert chk["cache_state"]["_windows"] == []
        assert chk["cache_state"]["_group_counts"] == []

        restored = SortedMultisetExtremumCache.from_rows(
            shape, [], max_window_per_group=5
        )
        proc.restore_checkpoint(chk, restored)
        assert restored._windows == {}
        assert restored.values == {}

        # Insert into restored empty cache
        restored._insert_into_group("electronics", Decimal("99.95"))
        restored._refresh_all_values()
        assert restored.values["electronics"] == Decimal("99.95")
        assert restored._windows["electronics"] == [Decimal("99.95")]

        # Remove the only item
        removed = restored._remove_from_group("electronics", Decimal("99.95"))
        assert removed is True
        restored._refresh_all_values()
        assert "electronics" not in restored.values
        assert "electronics" not in restored._windows

    def test_negative_and_fractional_decimals_extremum_precision(self) -> None:
        """
        Adversarial Vector: Extremum cache with negative, extreme fractional, and signed zero Decimals.
        Verifies:
        - Exact scale preservation (no IEEE 754 float rounding).
        - Correct ordering: negative values and fractional differences are strictly maintained.
        - Checkpoint serialization and restoration roundtrip preserves all precision.
        """
        shape = parse_sql("SELECT k, MIN(v) FROM t GROUP BY k").shape
        assert shape is not None

        d_neg_huge = Decimal("-999999999999999999999999999999.99999999999999999999")
        d_neg_small = Decimal("-0.00000000000000000000000000000000000000000001")
        d_frac_1 = Decimal("0.123456789012345678901234567890")
        d_frac_2 = Decimal("0.123456789012345678901234567891")  # differs by 1 ulp

        seed_rows = [
            {"k": "extreme", "v": d_frac_2},
            {"k": "extreme", "v": d_frac_1},
            {"k": "extreme", "v": d_neg_small},
            {"k": "extreme", "v": d_neg_huge},
        ]
        cache = SortedMultisetExtremumCache.from_rows(
            shape, seed_rows, max_window_per_group=10
        )
        assert cache.values["extreme"] == d_neg_huge

        proc = WalStreamProcessor(shape=shape)
        chk = proc.checkpoint_state(cache)

        restored = SortedMultisetExtremumCache.from_rows(
            shape, [], max_window_per_group=10
        )
        proc.restore_checkpoint(chk, restored)

        assert restored.values["extreme"] == d_neg_huge
        win = restored._windows["extreme"]
        assert win[0] == d_neg_huge
        assert win[1] == d_neg_small
        assert win[2] == d_frac_1
        assert win[3] == d_frac_2

        # Verify exact string representations (no float exponent or truncation)
        assert str(win[2]) == "0.123456789012345678901234567890"
        assert str(win[3]) == "0.123456789012345678901234567891"

    def test_max_agg_fn_multi_cycle_roundtrip_with_duplicates_and_truncation(
        self,
    ) -> None:
        """
        Adversarial Vector: Multi-cycle checkpoint/restore for MAX extremum cache
        with duplicate values, negative numbers, and boundary truncation.
        Verifies:
        - Window maintains largest W values in ascending sorted order.
        - Dropping elements drops smallest (win.pop(0)).
        - Checkpoint and restore roundtrip preserves MAX state faithfully across cycles.
        """
        shape = parse_sql("SELECT symbol, MAX(price) FROM trades GROUP BY symbol").shape
        assert shape is not None

        # max_window_per_group=3
        seed_rows = [
            {"symbol": "TICK1", "price": Decimal("10.00")},
            {"symbol": "TICK1", "price": Decimal("30.00")},
            {"symbol": "TICK1", "price": Decimal("20.00")},
            {"symbol": "TICK1", "price": Decimal("30.00")},  # duplicate max
            {
                "symbol": "TICK1",
                "price": Decimal("-5.00"),
            },  # smaller, should be truncated
        ]
        cache = SortedMultisetExtremumCache.from_rows(
            shape, seed_rows, max_window_per_group=3
        )
        assert cache.values["TICK1"] == Decimal("30.00")
        assert cache._windows["TICK1"] == [
            Decimal("20.00"),
            Decimal("30.00"),
            Decimal("30.00"),
        ]
        assert "TICK1" in cache._truncated_groups
        assert cache._truncation_bound["TICK1"] == Decimal("10.00")

        proc = WalStreamProcessor(shape=shape)
        curr = cache
        for _ in range(5):
            chk = proc.checkpoint_state(curr)
            restored = SortedMultisetExtremumCache.from_rows(
                shape, [], max_window_per_group=3
            )
            proc.restore_checkpoint(chk, restored)

            assert restored.values["TICK1"] == Decimal("30.00")
            assert restored._windows["TICK1"] == [
                Decimal("20.00"),
                Decimal("30.00"),
                Decimal("30.00"),
            ]
            assert restored._truncation_bound["TICK1"] == Decimal("10.00")
            assert restored._group_counts["TICK1"] == 5
            curr = restored

        # Subsequent delete of one of the duplicate 30.00 values
        removed = curr._remove_from_group("TICK1", Decimal("30.00"))
        assert removed is True
        curr._refresh_all_values()
        assert curr.values["TICK1"] == Decimal("30.00")  # other 30.00 still present
        assert curr._windows["TICK1"] == [Decimal("20.00"), Decimal("30.00")]
        assert curr._group_counts["TICK1"] == 4


# =============================================================================
# 3. WalStreamProcessor.restore_checkpoint Adversarial Stress Suite
# =============================================================================


class TestRestoreCheckpointAdversarialStress:
    """Stress tests covering unwatermarked checkpoints, divergence detection, and deep cache clearing."""

    def test_unwatermarked_checkpoint_divergence_against_advanced_store(self) -> None:
        """
        Adversarial Vector: Restoring an unwatermarked snapshot (watermark_lsn: None)
        against an authoritative watermark store that has advanced (e.g. '0/500').
        Verifies:
        - Divergence is detected immediately (fail-closed).
        - Processor marks is_invalidated = True.
        - Target cache values and group states are deeply cleared.
        """
        shape = parse_sql("SELECT cat, SUM(val) FROM sales GROUP BY cat").shape
        assert shape is not None

        substrate = ColdRebuildSubstrate()
        substrate.set_watermark("0/500", "stream_prod")

        proc = WalStreamProcessor(
            shape=shape, watermark_store=substrate, stream_id="stream_prod"
        )
        target_cache = AggregateCache.from_rows(
            shape, [{"cat": "books", "val": Decimal("150.00")}]
        )
        assert len(target_cache.values) == 1

        unwatermarked_chk = {
            "stream_id": "stream_prod",
            "watermark_lsn": None,
            "cache_state": {
                "type": "AggregateCache",
                "values": [
                    {
                        "k": {"t": "str", "v": "books"},
                        "v": {"t": "decimal", "v": "150.00"},
                    }
                ],
                "_group_state": [],
                "_from_rows": True,
            },
        }

        proc.restore_checkpoint(unwatermarked_chk, target_cache)
        assert proc.is_invalidated is True
        assert target_cache.values == {}
        assert target_cache._group_state == {}
        assert target_cache._from_rows is False

    def test_unwatermarked_checkpoint_accepted_on_unseeded_stream(self) -> None:
        """
        Adversarial Vector: Restoring an unwatermarked snapshot on a clean stream
        where authoritative store is also unseeded (watermark_lsn: None).
        Verifies that state revival is permitted for unseeded initialization.
        """
        shape = parse_sql("SELECT cat, SUM(val) FROM sales GROUP BY cat").shape
        assert shape is not None

        substrate = ColdRebuildSubstrate()  # No watermark recorded
        proc = WalStreamProcessor(
            shape=shape, watermark_store=substrate, stream_id="stream_fresh"
        )
        target_cache = AggregateCache()

        valid_unwatermarked_chk = {
            "stream_id": "stream_fresh",
            "watermark_lsn": None,
            "cache_state": {
                "type": "AggregateCache",
                "values": {
                    "__v": 1,
                    "entries": [
                        {
                            "k": {"t": "str", "v": "books"},
                            "v": {"t": "decimal", "v": "150.00"},
                        }
                    ],
                },
                "_group_state": [
                    {
                        "k": {"t": "str", "v": "books"},
                        "s": "150.00",
                        "nnc": 1,
                        "rc": 1,
                    }
                ],
                "_from_rows": True,
            },
        }

        proc.restore_checkpoint(valid_unwatermarked_chk, target_cache)
        assert proc.is_invalidated is False
        assert target_cache.values == {"books": Decimal("150.00")}

    def test_divergent_watermarks_deep_cache_clearing_all_cache_types(self) -> None:
        """
        Adversarial Vector: Restoring with divergent watermarks (snapshot '0/100' vs store '0/200')
        across all 4 cache types:
        1. JoinCacheManager
        2. SortedMultisetExtremumCache
        3. AggregateCache
        4. JoinAuxState
        Verifies that every cache type undergoes deep, leak-free collection clearing.
        """
        sub = ColdRebuildSubstrate()
        sub.set_watermark("0/200", "audit_stream")

        # 1. JoinCacheManager Deep Clearing
        parsed = parse_join_sql(
            "SELECT customers.id, SUM(orders.amount) FROM orders JOIN customers ON orders.customer_id = customers.id GROUP BY customers.id"
        )
        assert parsed.shape is not None
        join_shape = parsed.shape
        j_tables = {
            "customers": [{"id": 1, "name": "Alice"}],
            "orders": [{"id": 10, "customer_id": 1, "amount": 100}],
        }
        join_mgr = JoinCacheManager(shape=join_shape, initial_tables=j_tables)
        assert len(join_mgr.cache.values) > 0
        assert len(join_mgr.aux_state.table_rows) > 0

        proc1 = WalStreamProcessor(
            shape=join_shape, watermark_store=sub, stream_id="audit_stream"
        )
        proc1.restore_checkpoint({"watermark_lsn": "0/100"}, join_mgr)
        assert proc1.is_invalidated is True
        assert join_mgr.cache.values == {}
        assert join_mgr.cache._group_state == {}
        assert join_mgr.cache._from_rows is False
        assert join_mgr.aux_state.is_invalidated is True
        assert join_mgr.aux_state.table_rows == {}
        assert join_mgr.aux_state.fk_index == {}

        # 2. SortedMultisetExtremumCache Deep Clearing
        ext_shape = parse_sql("SELECT dept, MIN(salary) FROM emp GROUP BY dept").shape
        assert ext_shape is not None
        ext_cache = SortedMultisetExtremumCache.from_rows(
            ext_shape, [{"dept": "hr", "salary": 50000}]
        )
        proc2 = WalStreamProcessor(
            shape=ext_shape, watermark_store=sub, stream_id="audit_stream"
        )
        proc2.restore_checkpoint({"watermark_lsn": "0/100"}, ext_cache)
        assert proc2.is_invalidated is True
        assert ext_cache.values == {}
        assert ext_cache._windows == {}
        assert ext_cache._group_counts == {}
        assert ext_cache.is_invalidated is True
        assert ext_cache._from_rows is False

        # 3. AggregateCache Deep Clearing
        agg_shape = parse_sql("SELECT dept, SUM(salary) FROM emp GROUP BY dept").shape
        assert agg_shape is not None
        agg_cache = AggregateCache.from_rows(
            agg_shape, [{"dept": "hr", "salary": 50000}]
        )
        proc3 = WalStreamProcessor(
            shape=agg_shape, watermark_store=sub, stream_id="audit_stream"
        )
        proc3.restore_checkpoint({"watermark_lsn": "0/100"}, agg_cache)
        assert proc3.is_invalidated is True
        assert agg_cache.values == {}
        assert agg_cache._group_state == {}
        assert agg_cache._from_rows is False

        # 4. JoinAuxState Deep Clearing
        aux_state = JoinAuxState.from_tables(join_shape, j_tables)
        proc4 = WalStreamProcessor(
            shape=join_shape, watermark_store=sub, stream_id="audit_stream"
        )
        proc4.restore_checkpoint({"watermark_lsn": "0/100"}, aux_state)
        assert proc4.is_invalidated is True
        assert aux_state.is_invalidated is True
        assert aux_state.table_rows == {}
        assert aux_state.fk_index == {}

    def test_corrupted_checkpoint_payload_handling(self) -> None:
        """
        Adversarial Vector: Feed deliberately corrupted and structurally malformed
        checkpoint dictionaries to restore_checkpoint.
        Verifies:
        - Handled cleanly without leaving unhandled zombie state.
        - Robust against non-dict cache_state, missing fields, or empty structures.
        """
        shape = parse_sql("SELECT id, COUNT(*) FROM orders GROUP BY id").shape
        assert shape is not None
        proc = WalStreamProcessor(shape=shape)
        cache = AggregateCache()

        # A. cache_state is not a Mapping (e.g. int, list, str)
        for bad_cache_state in [42, "corrupted", [1, 2, 3], None]:
            proc.restore_checkpoint(
                {"watermark_lsn": "0/1", "cache_state": bad_cache_state}, cache
            )
            # Must not crash, leaves cache untouched or default
            assert isinstance(cache.values, dict)

        # B. Completely empty checkpoint dictionary on fresh processor
        proc_empty = WalStreamProcessor(shape=shape)
        proc_empty.restore_checkpoint({}, cache)
        assert proc_empty.watermark_lsn is None

        # B2. Restoring empty checkpoint against processor with established watermark diverges
        proc_adv = WalStreamProcessor(shape=shape, watermark_lsn="0/100")
        proc_adv.restore_checkpoint({}, cache)
        assert proc_adv.is_invalidated is True

        # C. Whitespace-only watermark_lsn against set store
        sub = ColdRebuildSubstrate()
        sub.set_watermark("0/50", "ws_stream")
        proc_ws = WalStreamProcessor(
            shape=shape, watermark_store=sub, stream_id="ws_stream"
        )
        proc_ws.restore_checkpoint({"watermark_lsn": "   \t \n  "}, cache)
        # Whitespace watermark treated as None -> diverges from 0/50 -> invalidates
        assert proc_ws.is_invalidated is True

    def test_in_flight_uncommitted_tx_and_savepoints_discarded_on_restore(self) -> None:
        """
        Adversarial Vector: Processor has dirty in-flight uncommitted transactions and savepoints.
        Restoring from a checkpoint must purge all uncommitted buffers to prevent ghost replays.
        """
        from smplcache.debezium import WalParsedRecord

        shape = parse_sql("SELECT id, COUNT(*) FROM orders GROUP BY id").shape
        assert shape is not None
        proc = WalStreamProcessor(shape=shape)

        # Simulate uncommitted transaction in flight
        proc._active_tx_id = "tx_9999"
        proc._tx_buffer.append(
            WalParsedRecord(record_kind="DATA", tx_id="tx_9999", relation="orders")
        )
        proc._savepoints.append(("sp_1", 0))

        assert proc._active_tx_id == "tx_9999"
        assert len(proc._tx_buffer) == 1
        assert len(proc._savepoints) == 1

        clean_chk = {
            "stream_id": "default",
            "watermark_lsn": "0/100",
            "last_boundary_clock": "0/100",
            "cache_state": {
                "type": "AggregateCache",
                "values": {"__v": 1, "entries": []},
                "_group_state": [],
                "_from_rows": True,
            },
        }
        cache = AggregateCache()
        proc.restore_checkpoint(clean_chk, cache)

        # In-flight transaction state must be wiped clean
        assert proc._active_tx_id is None
        assert proc._tx_buffer == []
        assert proc._savepoints == []
        assert proc.watermark_lsn == "0/100"

    def test_restore_checkpoint_idempotent_reapplication(self) -> None:
        """
        Adversarial Vector: Re-applying the same checkpoint consecutively.
        State must remain identical without side-effects or drift.
        """
        shape = parse_sql("SELECT k, SUM(v) FROM items GROUP BY k").shape
        assert shape is not None
        proc = WalStreamProcessor(shape=shape)
        cache = AggregateCache()

        chk = {
            "stream_id": "default",
            "watermark_lsn": "0/300",
            "committed_tx_ids": ["tx_1", "tx_2"],
            "committed_event_ids": ["evt_1", "evt_2"],
            "cache_state": {
                "type": "AggregateCache",
                "values": {
                    "__v": 1,
                    "entries": [
                        {"k": {"t": "str", "v": "A"}, "v": {"t": "decimal", "v": "50"}}
                    ],
                },
                "_group_state": [
                    {"k": {"t": "str", "v": "A"}, "s": "50", "nnc": 1, "rc": 1}
                ],
                "_from_rows": True,
            },
        }

        # Apply once
        proc.restore_checkpoint(chk, cache)
        assert proc.watermark_lsn == "0/300"
        assert cache.values == {"A": Decimal("50")}
        assert proc._committed_tx_ids == {"tx_1", "tx_2"}

        # Apply twice
        proc.restore_checkpoint(chk, cache)
        assert proc.watermark_lsn == "0/300"
        assert cache.values == {"A": Decimal("50")}
        assert proc._committed_tx_ids == {"tx_1", "tx_2"}
        assert proc.is_invalidated is False
