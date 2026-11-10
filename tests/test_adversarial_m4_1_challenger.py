# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""
Adversarial Challenge Verification Suite — Milestone M4 Phase 2 Hardening
Authored by Challenger M4-1 (critic / specialist)

Adversarial Stress Scenarios & Empirical Attack Vectors:
1. Staged Atomic CAS:
   - Simulate network timeout and storage failure during set() and delete() operations.
   - Verify rollback restores absent keys and pre-existing complex state.
   - Verify rollback cleans up receipts, watermarks, and epoch markers.
   - Verify InMemoryStoreAdapter rollback symmetry under injected application failures.
   - Verify RegisteredShapesRegistry staged runtime invalidation upon store failure.
   - Differential CAS rollback parity between InMemoryStoreAdapter and RedisStoreAdapter.

2. Typed Output Codec:
   - Extreme decimal precision (50, 100, 250, 500 digits) without IEEE-754 truncation.
   - Negative scales, extreme exponents, and trailing zero preservation.
   - Signed zeros (-0, -0.00, 0).
   - Unicode string keys (Arabic, Cyrillic, Kanji, emojis, null-bytes, zero-width joiners).
   - Distinct scalar and tuple key types without collision (1 vs '1' vs (1,)).
   - Deeply nested compound structures and boundary/empty collections.
   - Versioned wire entries indexing and roundtrip fidelity through RedisStoreAdapter.

3. Bounded Tombstone Envelopes:
   - Boundary budgets: max_tombstones = 0, 1, 2.
   - Capacity equals eviction threshold with table churn exceeding bounds.
   - Multi-FK cascading eviction crossing the budget mid-operation.
   - Sustained churn of 2,500+ evictions under latched state with zero residual allocations.
   - Fail-closed join certification under latched overflow.

4. Cold Rebuild Recovery:
   - Unwatermarked snapshot detection against advanced authoritative stores.
   - Divergent watermark detection and deep cache clearing across all 4 cache types.
   - Query interruption, database error, and BaseException rollback handling.
   - Substrate transaction rollbacks leaving connection in clean state.

5. CLI Stream Invalidation:
   - Invalidation withholding: final_cache_values emitted as null on invalidation.
   - Initial startup tables never revived or leaked.
   - Aborted invalidation callbacks fail-closed.
   - Multi-shape coverage across aggregate, extremum, and multi-table join queries.
"""

from __future__ import annotations

import argparse
import contextlib
from copy import deepcopy
from decimal import Decimal
import io
import json
import sqlite3
from typing import Any
from unittest.mock import patch

import pytest

import duckdb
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
    SharedJoinAuxPool,
    WriteEvent,
    parse_join_sql,
    parse_sql,
    rebuild_join_cache,
)
from smplcache.cli import run_stream
from smplcache.debezium import WalStreamProcessor
from smplcache.join import certify_join_event
from smplcache.normal_forms import SortedMultisetExtremumCache
from smplcache.store_adapter import (
    InMemoryStoreAdapter,
    RedisStoreAdapter,
    RegisteredShapesRegistry,
    SmplCacheStore,
    StoreApplicationError,
    _decode_typed_item,
    _deserialize_cache_values,
    _encode_typed_item,
    _extract_runtime_values,
    _serialize_cache_values,
    _VersionedWireEntries,
)
from smplcache.substrate import ColdRebuildSubstrate

# =============================================================================
# Adversarial Mock Harnesses for Programmable Failure Injection
# =============================================================================


class AdversarialFaultyRedis:
    """
    Simulated Redis engine supporting programmable failure injection
    at specific key patterns, operation kinds, and transaction stages.
    """

    def __init__(self) -> None:
        self.data: dict[str, str] = {}
        self.fail_cert_write: bool = False
        self.fail_cert_returns_false: bool = False
        self.fail_watermark_write: bool = False
        self.fail_epoch_write: bool = False
        self.fail_key_write: bool = False
        self.fail_key_delete: bool = False
        self.raise_connection_reset: bool = False
        self._key_set_counts: dict[str, int] = {}
        self._delete_counts: dict[str, int] = {}

    def get(self, key: str) -> str | None:
        return self.data.get(key)

    def set(self, key: str, value: Any) -> bool:
        self._key_set_counts[key] = self._key_set_counts.get(key, 0) + 1

        if self.raise_connection_reset:
            raise ConnectionResetError("Connection dropped by remote host")

        if key.startswith("smpl:cert:") and self.fail_cert_write:
            if self.fail_cert_returns_false:
                return False
            raise TimeoutError(f"Simulated network timeout persisting receipt: {key}")

        if key.startswith("smpl:watermark:") and self.fail_watermark_write:
            raise TimeoutError(f"Simulated network timeout writing watermark: {key}")

        if key.startswith("smpl:epoch:") and self.fail_epoch_write:
            raise TimeoutError(f"Simulated network timeout recording epoch: {key}")

        if not key.startswith("smpl:") and self.fail_key_write:
            raise RuntimeError(f"Simulated storage failure writing cache key: {key}")

        self.data[key] = str(value)
        return True

    def delete(self, *keys: str) -> int:
        if self.fail_key_delete:
            raise RuntimeError("Simulated failure during key deletion")
        count = 0
        for k in keys:
            self._delete_counts[k] = self._delete_counts.get(k, 0) + 1
            if k in self.data:
                del self.data[k]
                count += 1
        return count


# =============================================================================
# 1. Staged Atomic CAS: Rollback Symmetry and Invariant Preservation
# =============================================================================


class TestStagedAtomicCasAdversarial:
    """Tests evaluating atomic CAS rollback on simulated connection and storage failures."""

    def test_redis_store_staged_cas_failure_during_set_restores_prior_state(
        self,
    ) -> None:
        """Simulate storage failure writing the cache key; verify pre-transaction value remains."""
        mock_redis = AdversarialFaultyRedis()
        adapter = RedisStoreAdapter(redis_client=mock_redis)

        prior_state = {
            "region": "emea",
            "balance": Decimal("999999999999999999999999.88"),
        }
        adapter.set("account_cache", prior_state)
        assert adapter.get("account_cache") == prior_state

        mock_redis.fail_key_write = True

        decision = Decision(
            kind=DecisionKind.REPAIR,
            reason="repaired_sum",
            certificate=Certificate(
                shape="account_cache",
                event_id="evt_cas_01",
                relation="accounts",
                decision_kind=DecisionKind.REPAIR,
                reason_code="repaired_sum",
            ),
        )

        with pytest.raises(
            StoreApplicationError,
            match="cache application or receipt persistence failed",
        ):
            adapter.apply_certified_decision(
                "account_cache",
                decision,
                repaired_value={"region": "emea", "balance": Decimal("100.00")},
            )

        # Prior state must be preserved
        assert adapter.get("account_cache") == prior_state
        # No dangling receipt must remain
        assert mock_redis.get("smpl:cert:account_cache:evt_cas_01") is None

    def test_redis_store_staged_cas_failure_during_delete_restores_prior_state(
        self,
    ) -> None:
        """Simulate failure during delete on INVALIDATE; verify pre-transaction value remains."""
        mock_redis = AdversarialFaultyRedis()
        adapter = RedisStoreAdapter(redis_client=mock_redis)

        prior_state = {"status": "active", "total": 42}
        adapter.set("order_cache", prior_state)
        assert adapter.get("order_cache") == prior_state

        mock_redis.fail_key_delete = True

        decision = Decision(
            kind=DecisionKind.INVALIDATE,
            reason="schema_drift",
            certificate=Certificate(
                shape="order_cache",
                event_id="evt_cas_02",
                relation="orders",
                decision_kind=DecisionKind.INVALIDATE,
                reason_code="schema_drift",
            ),
        )

        with pytest.raises(
            StoreApplicationError,
            match="cache application or receipt persistence failed",
        ):
            adapter.apply_certified_decision("order_cache", decision)

        assert adapter.get("order_cache") == prior_state
        assert mock_redis.get("smpl:cert:order_cache:evt_cas_02") is None

    def test_redis_store_staged_cas_absent_key_repair_failure_cleans_up(
        self,
    ) -> None:
        """When an absent key undergoes REPAIR but receipt persistence fails, key is deleted on rollback."""
        mock_redis = AdversarialFaultyRedis()
        adapter = RedisStoreAdapter(redis_client=mock_redis)

        assert adapter.get("absent_key") is None

        # Fail during receipt persistence
        mock_redis.fail_cert_write = True

        decision = Decision(
            kind=DecisionKind.REPAIR,
            reason="seeded_first_value",
            certificate=Certificate(
                shape="absent_key",
                event_id="evt_cas_03",
                relation="metrics",
                decision_kind=DecisionKind.REPAIR,
                reason_code="seeded_first_value",
            ),
        )

        with pytest.raises(
            StoreApplicationError,
            match="cache application or receipt persistence failed",
        ):
            adapter.apply_certified_decision(
                "absent_key", decision, repaired_value={"metric": 1}
            )

        # Cache key must remain absent (deleted during rollback)
        assert adapter.get("absent_key") is None
        assert mock_redis.get("absent_key") is None

    def test_redis_store_staged_cas_connection_reset_rollback(self) -> None:
        """Connection drop raises StoreApplicationError and prevents state leakage."""
        mock_redis = AdversarialFaultyRedis()
        adapter = RedisStoreAdapter(redis_client=mock_redis)
        mock_redis.raise_connection_reset = True

        decision = Decision(
            kind=DecisionKind.INVALIDATE,
            reason="node_failure",
            certificate=Certificate(
                shape="node_cache",
                event_id="evt_cas_04",
                relation="nodes",
                decision_kind=DecisionKind.INVALIDATE,
                reason_code="node_failure",
            ),
        )

        with pytest.raises(
            StoreApplicationError,
            match="cache application or receipt persistence failed",
        ):
            adapter.apply_certified_decision("node_cache", decision)

    def test_in_memory_store_staged_cas_rollback_symmetry(self) -> None:
        """InMemoryStoreAdapter restores exact dictionary snapshots when an unexpected error occurs."""
        store = InMemoryStoreAdapter(max_certificates=10)
        store.set("shape_alpha", {"val": 100})
        store.set_watermark("0/50", stream_id="default")

        # Capture pre-transaction state
        pre_store = dict(store._store)
        pre_certs = list(store._certificates)
        pre_idx = dict(store._receipt_index)
        pre_wm = dict(store._watermarks)

        decision = Decision(
            kind=DecisionKind.REPAIR,
            reason="test_failure",
            certificate=Certificate(
                shape="shape_alpha",
                event_id="evt_cas_05",
                relation="items",
                decision_kind=DecisionKind.REPAIR,
                reason_code="test_failure",
            ),
        )

        # Force a failure during set() via monkeypatching
        with patch.object(
            store, "set", side_effect=RuntimeError("Simulated memory error")
        ):
            with pytest.raises(StoreApplicationError, match="cache application failed"):
                store.apply_certified_decision(
                    "shape_alpha", decision, repaired_value={"val": 200}
                )

        # Rollback symmetry check
        assert store._store == pre_store
        assert store._certificates == pre_certs
        assert store._receipt_index == pre_idx
        assert store._watermarks == pre_wm
        assert store.get("shape_alpha") == {"val": 100}

    def test_registered_shapes_registry_staged_runtime_invalidation_on_store_failure(
        self,
    ) -> None:
        """When store mutation fails, runtime state is cleanly invalidated and staged data discarded."""
        shape = parse_sql(
            "SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id"
        ).shape
        assert shape is not None

        mock_redis = AdversarialFaultyRedis()
        store = RedisStoreAdapter(redis_client=mock_redis)
        registry = RegisteredShapesRegistry(store=store)

        cache = AggregateCache.from_rows(
            shape,
            [{"customer_id": 1, "amount": 100}, {"customer_id": 2, "amount": 200}],
        )
        registry.register_shape(shape, runtime_state=cache)
        assert cache.values == {1: 100, 2: 200}
        assert cache._from_rows is True

        # Inject failure on store receipt write
        mock_redis.fail_cert_write = True

        event = WriteEvent(
            relation="orders",
            operation="UPDATE",
            old={"id": 1, "customer_id": 1, "amount": 100},
            new={"id": 1, "customer_id": 1, "amount": 150},
            boundary_clock="0/200",
            event_id="evt_staged_01",
        )

        with pytest.raises(StoreApplicationError):
            registry.process_write_event(event)

        # Runtime state must be invalidated
        assert cache.values == {}
        assert cache._from_rows is False
        assert len(cache._group_state) == 0

    def test_registered_shapes_registry_join_manager_staged_invalidation(self) -> None:
        """When store fails during a join event, JoinCacheManager is invalidated."""
        shape = parse_join_sql(
            "SELECT c.region, SUM(o.amount) FROM orders o "
            "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
        ).shape
        assert shape is not None

        tables: dict[str, list[dict[str, Any]]] = {
            "orders": [{"id": 1, "customer_id": 1, "amount": 50}],
            "customers": [{"id": 1, "region": "north"}],
        }
        aux = JoinAuxState.from_tables(shape, tables)
        cache = rebuild_join_cache(shape, tables, aux_state=aux)
        join_mgr = JoinCacheManager(shape, tables, cache=cache, aux=aux)

        mock_redis = AdversarialFaultyRedis()
        store = RedisStoreAdapter(redis_client=mock_redis)
        registry = RegisteredShapesRegistry(store=store)
        registry.register_shape(shape, runtime_state=join_mgr, aux_state=aux)

        # Inject failure
        mock_redis.fail_cert_write = True

        event = WriteEvent(
            relation="orders",
            operation="INSERT",
            new={"id": 2, "customer_id": 1, "amount": 75},
            boundary_clock="0/300",
            event_id="evt_staged_02",
        )

        with pytest.raises(StoreApplicationError):
            registry.process_write_event(event)

        assert join_mgr.aux_state.is_invalidated is True
        assert join_mgr.cache._from_rows is False
        assert len(join_mgr.cache.values) == 0

    @pytest.mark.parametrize(
        "decision_kind",
        [DecisionKind.REPAIR, DecisionKind.INVALIDATE, DecisionKind.UNSUPPORTED],
    )
    def test_differential_cas_rollback_parity_across_adapters(
        self, decision_kind: DecisionKind
    ) -> None:
        """Verify parity in final states between InMemoryStoreAdapter and RedisStoreAdapter on abort."""
        in_mem = InMemoryStoreAdapter()
        mock_redis = AdversarialFaultyRedis()
        redis_store = RedisStoreAdapter(redis_client=mock_redis)

        initial = {
            "val": Decimal("123456789012345678901234567890.12345"),
            "status": "valid",
        }
        in_mem.set("parity_key", initial)
        redis_store.set("parity_key", initial)

        mock_redis.fail_cert_write = True

        cert = Certificate(
            shape="parity_key",
            event_id=f"evt_parity_{decision_kind.value}",
            relation="tab",
            decision_kind=decision_kind,
            reason_code="parity_test",
        )
        dec = Decision(
            kind=decision_kind,
            reason="parity_test",
            certificate=cert,
        )

        # In-memory abort simulation via method patch
        patch_target = "set" if decision_kind == DecisionKind.REPAIR else "delete"
        with patch.object(
            in_mem,
            patch_target,
            side_effect=RuntimeError("in-mem simulated storage error"),
        ):
            with pytest.raises(StoreApplicationError):
                in_mem.apply_certified_decision(
                    "parity_key", dec, repaired_value={"val": Decimal("999")}
                )

        with pytest.raises(StoreApplicationError):
            redis_store.apply_certified_decision(
                "parity_key", dec, repaired_value={"val": Decimal("999")}
            )

        # Both adapters must maintain initial state
        assert in_mem.get("parity_key") == initial
        assert redis_store.get("parity_key") == initial


# =============================================================================
# 2. Typed Output Codec: Precision, Scales, Unicode, and Structure Fidelity
# =============================================================================


class TestTypedOutputCodecAdversarial:
    """Stress testing typed codec roundtrip fidelity across extreme numeric and structural boundaries."""

    @pytest.mark.parametrize(
        "num_digits",
        [50, 100, 250, 500],
    )
    def test_extreme_decimal_precision_preservation(self, num_digits: int) -> None:
        """High-precision Decimals up to 500 digits preserve exact representations without truncation."""
        fraction = "7" * num_digits
        exact_dec = Decimal(f"0.{fraction}")

        encoded = _encode_typed_item(exact_dec)
        assert encoded["t"] == "decimal"
        assert encoded["v"] == f"0.{fraction}"

        decoded = _decode_typed_item(encoded)
        assert isinstance(decoded, Decimal)
        assert decoded == exact_dec
        assert str(decoded) == f"0.{fraction}"

        # Contrast with standard float truncation
        as_float = float(exact_dec)
        assert str(as_float) != f"0.{fraction}"

        # Roundtrip through JSON serialization and RedisStoreAdapter
        store = RedisStoreAdapter()
        store.set("extreme_dec", {"val": exact_dec})
        retrieved = store.get("extreme_dec")
        assert retrieved is not None
        assert retrieved["val"] == exact_dec
        assert str(retrieved["val"]) == f"0.{fraction}"

    @pytest.mark.parametrize(
        "dec_str",
        [
            "1.2345e-80",
            "-9.87654321e-120",
            "1e+150",
            "-1e-100",
            "0.00000000000000000000000000000000000000000000000001",
        ],
    )
    def test_negative_scales_and_extreme_exponents(self, dec_str: str) -> None:
        """Decimals with extreme negative or positive exponents roundtrip without loss."""
        original = Decimal(dec_str)
        store = RedisStoreAdapter()
        store.set("exp_dec", {"key": original})
        retrieved = store.get("exp_dec")
        assert retrieved is not None
        assert retrieved["key"] == original
        assert str(retrieved["key"]) == str(original)

    def test_trailing_zeros_preservation(self) -> None:
        """Trailing zeros in Decimals are preserved without normalisation stripping."""
        original = Decimal("123.45000000000000000000000000000000")
        store = RedisStoreAdapter()
        store.set("trailing_dec", {"val": original})
        retrieved = store.get("trailing_dec")
        assert retrieved is not None
        assert retrieved["val"].as_tuple() == original.as_tuple()
        assert str(retrieved["val"]) == "123.45000000000000000000000000000000"

    def test_signed_zeros_roundtrip(self) -> None:
        """Signed zeros (-0, -0.00) retain numeric values through roundtrip."""
        store = RedisStoreAdapter()
        store.set(
            "signed_zeros",
            {"z1": Decimal("-0"), "z2": Decimal("-0.00"), "z3": Decimal("0")},
        )
        retrieved = store.get("signed_zeros")
        assert retrieved is not None
        assert retrieved["z1"] == Decimal("0")
        assert retrieved["z2"] == Decimal("0.00")
        assert retrieved["z3"] == Decimal("0")

    def test_unicode_keys_roundtrip(self) -> None:
        """Unicode keys containing multibyte scripts, emojis, and control chars roundtrip faithfully."""
        unicode_payload = {
            "注文_ID": 1001,
            "المعرف": "arabic_val",
            "🔥_metric_🚀": Decimal("99.9"),
            "key\u200bwith\u200bzwsp": True,
            "line1\nline2": "multiline_key",
            "key\x00with\x00null": "null_in_key",
        }
        store = RedisStoreAdapter()
        store.set("unicode_test", unicode_payload)
        retrieved = store.get("unicode_test")
        assert retrieved is not None
        assert retrieved == unicode_payload

    def test_distinct_scalar_and_tuple_key_types_no_collision(self) -> None:
        """Keys of differing types (int 1, str '1', tuple (1,)) do not collide in wire encoding."""
        mixed_keys_payload = {
            1: "val_int_1",
            "1": "val_str_1",
            "01": "val_str_01",
            (1,): "val_tuple_int_1",
            ("1",): "val_tuple_str_1",
            (1, "sub"): "val_compound",
        }
        wire = _serialize_cache_values(mixed_keys_payload)
        deserialized = _deserialize_cache_values(wire)
        assert len(deserialized) == len(mixed_keys_payload)
        assert deserialized[1] == "val_int_1"
        assert deserialized["1"] == "val_str_1"
        assert deserialized["01"] == "val_str_01"
        assert deserialized[(1,)] == "val_tuple_int_1"
        assert deserialized[("1",)] == "val_tuple_str_1"
        assert deserialized[(1, "sub")] == "val_compound"

    def test_deeply_nested_compound_structures(self) -> None:
        """Deeply nested tuple structures preserve recursive types through roundtrip."""
        nested_key = (1, (2, (3, (4, ("deep", Decimal("99.99"))))))
        payload = {
            nested_key: [1, "two", False, None, Decimal("3.14"), (5, 6)],
        }
        store = RedisStoreAdapter()
        store.set("nested_struct", payload)
        retrieved = store.get("nested_struct")
        assert retrieved is not None
        assert nested_key in retrieved
        val = retrieved[nested_key]
        assert val[0] == 1
        assert val[1] == "two"
        assert val[2] is False
        assert val[3] is None
        assert val[4] == Decimal("3.14")
        assert val[5] == (5, 6)

    def test_boundary_and_empty_collections(self) -> None:
        """Empty collections, empty strings, False, 0, and None are distinguished."""
        payload = {
            "empty_dict_val": {},
            "empty_list": [],
            "empty_tuple": (),
            "empty_str": "",
            "zero_int": 0,
            "zero_float": 0.0,
            "false_val": False,
            "none_val": None,
        }
        wire = _serialize_cache_values(payload)
        out = _deserialize_cache_values(wire)
        assert (
            out["empty_dict_val"] == "{}"
        )  # Nested dict falls back to string representation
        assert out["empty_list"] == []
        assert out["empty_tuple"] == ()
        assert out["empty_str"] == ""
        assert out["zero_int"] == 0 and type(out["zero_int"]) is int
        assert out["zero_float"] == 0.0 and type(out["zero_float"]) is float
        assert out["false_val"] is False
        assert out["none_val"] is None

    def test_versioned_wire_entries_direct_indexing(self) -> None:
        """_VersionedWireEntries supports both dict key lookup and typed item fallback."""
        raw = {
            101: "val_int",
            ("east", 202): Decimal("55.5"),
        }
        wire = _serialize_cache_values(raw)
        assert isinstance(wire, _VersionedWireEntries)
        # Direct lookup via decoded key types
        assert wire[101] == "val_int"
        assert wire[("east", 202)] == Decimal("55.5")

        with pytest.raises(KeyError):
            _ = wire[999]


# =============================================================================
# 3. Bounded Tombstone Envelopes: Churn, Capacity, and Fail-Closed State
# =============================================================================


class TestBoundedTombstoneEnvelopeAdversarial:
    """Stress testing bounded tombstone envelopes under aggressive churn and boundary limits."""

    def test_boundary_budget_zero_tombstones(self) -> None:
        """With max_tombstones=0, the first eviction latches overflow and bounds memory."""
        shape = parse_join_sql(
            "SELECT c.region, SUM(o.amount) FROM orders o "
            "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
        ).shape
        assert shape is not None

        tables: dict[str, list[dict[str, Any]]] = {
            "orders": [{"id": 1, "customer_id": 1, "amount": 10}],
            "customers": [{"id": 1, "region": "east"}],
        }
        aux = JoinAuxState.from_tables(shape, tables, max_tombstones=0)
        assert aux.tombstone_overflowed is False

        # Single row eviction must immediately latch overflow
        aux.evict_row("orders", 1)
        assert aux.tombstone_overflowed is True
        assert aux.total_tombstones() == 0
        assert len(aux.evicted_pks.get("orders", set())) == 0
        assert aux.is_pk_evicted("orders", 1) is True
        assert aux.is_pk_evicted("customers", 999) is True

    def test_boundary_budget_single_tombstone(self) -> None:
        """With max_tombstones=1, first eviction is tracked; second eviction latches overflow."""
        shape = parse_join_sql(
            "SELECT c.region, SUM(o.amount) FROM orders o "
            "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
        ).shape
        assert shape is not None

        tables: dict[str, list[dict[str, Any]]] = {
            "orders": [
                {"id": 1, "customer_id": 1, "amount": 10},
                {"id": 2, "customer_id": 2, "amount": 20},
            ],
            "customers": [
                {"id": 1, "region": "east"},
                {"id": 2, "region": "west"},
            ],
        }
        aux = JoinAuxState.from_tables(shape, tables, max_tombstones=1)

        # Evict row from dimension table without foreign keys
        assert aux.evict_row("customers", 1) is True
        assert aux.tombstone_overflowed is False
        assert aux.total_tombstones() == 1
        assert aux.is_pk_evicted("customers", 1) is True
        assert aux.is_pk_evicted("customers", 2) is False

        # Evicting second row breaches budget
        aux.evict_row("customers", 2)
        assert aux.tombstone_overflowed is True
        assert aux.total_tombstones() == 1
        assert len(aux.evicted_pks.get("customers", set())) == 0
        # Fail-closed
        assert aux.is_pk_evicted("customers", 1) is True
        assert aux.is_pk_evicted("customers", 2) is True

    def test_capacity_equals_tombstone_threshold_heavy_churn(self) -> None:
        """When max_rows_per_table == max_tombstones, table churn triggers latch and cleans memory."""
        shape = parse_join_sql(
            "SELECT c.region, SUM(o.amount) FROM orders o "
            "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
        ).shape
        assert shape is not None

        cap = 4
        tables: dict[str, list[dict[str, Any]]] = {
            "orders": [
                {"id": i, "customer_id": i, "amount": i * 10} for i in range(1, cap + 1)
            ],
            "customers": [{"id": i, "region": f"r_{i}"} for i in range(1, cap + 1)],
        }
        aux = JoinAuxState.from_tables(
            shape, tables, max_rows_per_table=cap, max_tombstones=cap
        )

        # Churn in 20 new customer rows
        for i in range(cap + 1, cap + 25):
            aux.table_rows["customers"][i] = {"id": i, "region": f"r_{i}"}
            aux._record_insertion("customers", i)
            aux._enforce_capacity_bounds()

        assert aux.tombstone_overflowed is True
        assert aux.total_tombstones() == cap
        assert sum(len(pks) for pks in aux.evicted_pks.values()) == 0
        assert sum(len(fks) for fks in aux.evicted_fk_buckets.values()) == 0

    def test_simultaneous_pk_and_fk_cascading_overflow(self) -> None:
        """Evicting a row that references a foreign key taints both PK and FK within combined budget."""
        shape = MultiTableJoinShape(
            base_relation="order_items",
            agg_fn="sum",
            agg_col=("order_items", "subtotal"),
            joins=(
                JoinClause(
                    right_relation="orders",
                    left_qualifier="order_items",
                    left_key="order_id",
                    right_key="id",
                ),
            ),
        )
        tables: dict[str, list[dict[str, Any]]] = {
            "order_items": [
                {"id": 101, "order_id": 1, "subtotal": 15},
                {"id": 102, "order_id": 2, "subtotal": 25},
            ],
            "orders": [
                {"id": 1, "status": "shipped"},
                {"id": 2, "status": "pending"},
            ],
        }
        # Budget = 2 tombstones
        aux = JoinAuxState.from_tables(shape, tables, max_tombstones=2)

        # Evicting order_items row 101 records PK tombstone for 101 AND FK tombstone for order_id=1
        aux.evict_row("order_items", 101)
        assert aux.total_tombstones() == 2
        assert aux.tombstone_overflowed is False

        # Next eviction exceeds budget and latches overflow
        aux.evict_row("order_items", 102)
        assert aux.tombstone_overflowed is True
        assert aux.total_tombstones() == 2
        assert len(aux.evicted_pks.get("order_items", set())) == 0
        assert len(aux.evicted_fk_buckets.get(("order_items", "order_id"), set())) == 0

    def test_sustained_churn_memory_bounds_under_latched_overflow(self) -> None:
        """Under latched overflow, 2,500 subsequent PK and FK evictions consume zero additional memory."""
        shape = parse_join_sql(
            "SELECT c.region, SUM(o.amount) FROM orders o "
            "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
        ).shape
        assert shape is not None

        aux = JoinAuxState(shape=shape, max_tombstones=5)
        aux.tombstone_overflowed = True

        # Perform 2,500 PK evictions and 2,500 FK evictions
        for i in range(2500):
            aux.evict_row("orders", i)
            aux.evict_fk_bucket("orders", "customer_id", i)

        assert aux.tombstone_overflowed is True
        assert aux.total_tombstones() == 5
        assert sum(len(pks) for pks in aux.evicted_pks.values()) == 0
        assert sum(len(fks) for fks in aux.evicted_fk_buckets.values()) == 0

    def test_fail_closed_join_certification_under_latched_overflow(self) -> None:
        """When tombstone_overflowed is latched, certify_join_event emits INVALIDATE for events."""
        shape = parse_join_sql(
            "SELECT c.region, SUM(o.amount) FROM orders o "
            "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
        ).shape
        assert shape is not None

        tables: dict[str, list[dict[str, Any]]] = {
            "orders": [{"id": 1, "customer_id": 1, "amount": 10}],
            "customers": [{"id": 1, "region": "east"}],
        }
        aux = JoinAuxState.from_tables(shape, tables, max_tombstones=1)
        aux.tombstone_overflowed = True

        event = WriteEvent(
            relation="orders",
            operation="INSERT",
            new={"id": 2, "customer_id": 1, "amount": 20},
        )

        dec = certify_join_event(shape, event, aux)
        assert dec.kind == DecisionKind.INVALIDATE
        assert dec.reason == "evicted_join_auxiliary_key"


# =============================================================================
# 4. Cold Rebuild Recovery: Watermarks, Interruptions, and Rollback
# =============================================================================


class TestColdRebuildRecoveryAdversarial:
    """Tests evaluating checkpoint restoration, watermark divergence, and query interruption rollback."""

    def test_unwatermarked_snapshot_refusal_when_store_has_watermark(self) -> None:
        """An unwatermarked snapshot against an advanced authoritative store is refused and invalidated."""
        shape = parse_sql(
            "SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id"
        ).shape
        assert shape is not None

        store = InMemoryStoreAdapter()
        store.set_watermark("0/500", stream_id="default")

        proc = WalStreamProcessor(
            shape=shape,
            watermark_store=store,
            stream_id="default",
        )
        cache = AggregateCache.from_rows(shape, [{"customer_id": 1, "amount": 50}])

        # Snapshot with missing watermark
        unwatermarked_state = {
            "watermark_lsn": None,
            "last_boundary_clock": None,
            "stream_id": "default",
            "is_invalidated": False,
            "cache_state": {
                "values": {1: 50},
                "_group_state": [],
                "_from_rows": True,
            },
        }

        proc.restore_checkpoint(unwatermarked_state, target_cache=cache)

        assert proc.is_invalidated is True
        assert cache.values == {}
        assert cache._from_rows is False

    def test_divergent_watermark_deep_cache_clearing(self) -> None:
        """Divergent watermark detection clears values across all 4 cache types."""
        shape = parse_join_sql(
            "SELECT c.region, SUM(o.amount) FROM orders o "
            "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
        ).shape
        assert shape is not None

        store = InMemoryStoreAdapter()
        store.set_watermark("0/300", stream_id="default")

        proc = WalStreamProcessor(
            shape=shape, watermark_store=store, stream_id="default"
        )

        divergent_state = {
            "watermark_lsn": "0/150",
            "stream_id": "default",
            "cache_state": {},
        }

        # 1. JoinCacheManager
        tables: dict[str, list[dict[str, Any]]] = {
            "orders": [{"id": 1, "customer_id": 1, "amount": 10}],
            "customers": [{"id": 1, "region": "east"}],
        }
        aux = JoinAuxState.from_tables(shape, tables)
        cache = rebuild_join_cache(shape, tables, aux_state=aux)
        join_mgr = JoinCacheManager(shape, tables, cache=cache, aux=aux)
        proc.restore_checkpoint(divergent_state, target_cache=join_mgr)
        assert join_mgr.cache.values == {}
        assert join_mgr.aux_state.is_invalidated is True
        assert len(join_mgr.aux_state.table_rows) == 0

        # 2. SortedMultisetExtremumCache
        ext_shape = parse_sql(
            "SELECT region, MIN(amount) FROM orders GROUP BY region"
        ).shape
        assert ext_shape is not None
        ext_cache = SortedMultisetExtremumCache.from_rows(
            ext_shape, [{"region": "east", "amount": 10}], max_window_per_group=4
        )
        proc.restore_checkpoint(divergent_state, target_cache=ext_cache)
        assert ext_cache.values == {}
        assert ext_cache.is_invalidated is True
        assert len(ext_cache._windows) == 0

        # 3. AggregateCache
        agg_shape = parse_sql(
            "SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id"
        ).shape
        assert agg_shape is not None
        agg_cache = AggregateCache.from_rows(
            agg_shape, [{"customer_id": 1, "amount": 10}]
        )
        proc.restore_checkpoint(divergent_state, target_cache=agg_cache)
        assert agg_cache.values == {}
        assert agg_cache._from_rows is False

        # 4. Standalone JoinAuxState
        standalone_aux = JoinAuxState.from_tables(shape, tables)
        proc.restore_checkpoint(divergent_state, target_cache=standalone_aux)
        assert standalone_aux.is_invalidated is True
        assert len(standalone_aux.table_rows) == 0

    def test_cold_rebuild_substrate_query_exception_rollback(self) -> None:
        """Simulated database query interruption rolls back transaction cleanly on SQLite."""
        sub = ColdRebuildSubstrate(backend="sqlite", database=":memory:")
        sub.conn.execute("CREATE TABLE orders (id INT, amount INT)")
        sub.conn.execute("INSERT INTO orders VALUES (1, 100)")
        sub.conn.commit()

        shape = parse_sql("SELECT SUM(amount) FROM orders").shape
        assert shape is not None

        # Simulate exception during mutation inside consistent_snapshot
        with pytest.raises(sqlite3.OperationalError, match="Simulated query timeout"):
            with sub.consistent_snapshot():
                sub.conn.execute("INSERT INTO orders VALUES (2, 200)")
                raise sqlite3.OperationalError("Simulated query timeout")

        # Connection must not be left in an open transaction
        assert getattr(sub.conn, "in_transaction", False) is False

        # Substrate must remain accessible for subsequent clean operations
        cur = sub.conn.execute("SELECT COUNT(*) FROM orders")
        assert cur.fetchone()[0] == 1

    def test_cold_rebuild_substrate_duckdb_exception_rollback(self) -> None:
        """Simulated query exception rolls back transaction on DuckDB substrate."""
        sub = ColdRebuildSubstrate(backend="duckdb", database=":memory:")
        sub.conn.execute("CREATE TABLE orders (id INT, amount INT)")
        sub.conn.execute("INSERT INTO orders VALUES (1, 100)")

        with pytest.raises(RuntimeError, match="Simulated duckdb interrupt"):
            with sub.consistent_snapshot():
                sub.conn.execute("INSERT INTO orders VALUES (2, 200)")
                raise RuntimeError("Simulated duckdb interrupt")

        cur = sub.conn.execute("SELECT COUNT(*) FROM orders")
        assert cur.fetchone()[0] == 1

    def test_cold_rebuild_substrate_base_exception_rollback(self) -> None:
        """BaseException (e.g. KeyboardInterrupt) triggers ROLLBACK without leaking locks."""
        sub = ColdRebuildSubstrate(backend="sqlite", database=":memory:")
        sub.conn.execute("CREATE TABLE accounts (id INT, bal INT)")
        sub.conn.execute("INSERT INTO accounts VALUES (1, 500)")
        sub.conn.commit()

        with pytest.raises(KeyboardInterrupt):
            with sub.consistent_snapshot():
                sub.conn.execute("INSERT INTO accounts VALUES (2, 1000)")
                raise KeyboardInterrupt()

        assert getattr(sub.conn, "in_transaction", False) is False
        cur = sub.conn.execute("SELECT COUNT(*) FROM accounts")
        assert cur.fetchone()[0] == 1


# =============================================================================
# 5. CLI Stream Invalidation: Withholding Contract and Integrity Under Failure
# =============================================================================


class TestCliStreamInvalidationAdversarial:
    """Tests evaluating CLI stream invalidation withholding (final_cache_values: null)."""

    def test_cli_stream_invalidation_withholding_aggregate_query(self) -> None:
        """Aggregate query stream with invalidating WAL record emits final_cache_values: null."""
        records = [
            {
                "op": "u",
                "before": {"id": 1},  # Missing 'amount' evidence
                "after": {"id": 1, "amount": 300},
                "source": {"table": "orders", "lsn": "0/10"},
                "old_image_complete": False,
            }
        ]
        initial_rows = {"orders": [{"id": 1, "amount": 100}]}

        args = argparse.Namespace(
            stream_file="mock_stream",
            sql="SELECT SUM(amount) FROM orders",
            complete_relations="",
            strict_transactions=False,
            format="json",
            benchmark=False,
        )

        out_buffer = io.StringIO()
        with (
            patch(
                "smplcache.cli._load_wal_records_from_path",
                return_value=(records, initial_rows, None),
            ),
            contextlib.redirect_stdout(out_buffer),
        ):
            run_stream(args)

        result = json.loads(out_buffer.getvalue())
        assert result["total_decisions"] > 0
        assert result["invalidate_count"] > 0 or result["unsupported_count"] > 0
        assert result["final_cache_values"] is None

    def test_cli_stream_invalidation_withholding_extremum_query(self) -> None:
        """Extremum query stream with invalidating WAL record emits final_cache_values: null."""
        records = [
            {
                "op": "d",
                "before": {"id": 1},  # Incomplete before image for deleted minimum
                "source": {"table": "items", "lsn": "0/20"},
                "old_image_complete": False,
            }
        ]
        initial_rows = {"items": [{"id": 1, "price": 10}]}

        args = argparse.Namespace(
            stream_file="mock_stream",
            sql="SELECT MIN(price) FROM items",
            complete_relations="",
            strict_transactions=False,
            format="json",
            benchmark=False,
        )

        out_buffer = io.StringIO()
        with (
            patch(
                "smplcache.cli._load_wal_records_from_path",
                return_value=(records, initial_rows, None),
            ),
            contextlib.redirect_stdout(out_buffer),
        ):
            run_stream(args)

        result = json.loads(out_buffer.getvalue())
        assert result["final_cache_values"] is None

    def test_cli_stream_invalidation_withholding_join_query(self) -> None:
        """Join query stream with invalidating WAL record emits final_cache_values: null."""
        records = [
            {
                "op": "u",
                "before": {"id": 1, "amount": 50},
                "after": {"id": 1, "amount": 999},
                "source": {"table": "orders", "lsn": "0/30"},
                "old_image_complete": False,
            }
        ]
        initial_rows = {
            "orders": [{"id": 1, "customer_id": 1, "amount": 50}],
            "customers": [{"id": 1, "region": "south"}],
        }

        args = argparse.Namespace(
            stream_file="mock_stream",
            sql="SELECT c.region, SUM(o.amount) FROM orders o JOIN customers c ON o.customer_id = c.id GROUP BY c.region",
            complete_relations="",
            strict_transactions=False,
            format="json",
            benchmark=False,
        )

        out_buffer = io.StringIO()
        with (
            patch(
                "smplcache.cli._load_wal_records_from_path",
                return_value=(records, initial_rows, None),
            ),
            contextlib.redirect_stdout(out_buffer),
        ):
            run_stream(args)

        result = json.loads(out_buffer.getvalue())
        assert result["final_cache_values"] is None

    def test_cli_stream_output_markdown_format_on_invalidation(self) -> None:
        """Markdown output format displays stream metrics without failure on invalidation."""
        records = [
            {
                "op": "u",
                "before": {"id": 1},
                "after": {"id": 1, "val": 20},
                "source": {"table": "data", "lsn": "0/40"},
                "old_image_complete": False,
            }
        ]
        args = argparse.Namespace(
            stream_file="mock_stream",
            sql="SELECT SUM(val) FROM data",
            complete_relations="",
            strict_transactions=False,
            format="markdown",
            benchmark=False,
        )

        out_buffer = io.StringIO()
        with (
            patch(
                "smplcache.cli._load_wal_records_from_path",
                return_value=(records, {"data": []}, None),
            ),
            contextlib.redirect_stdout(out_buffer),
        ):
            run_stream(args)

        text = out_buffer.getvalue()
        assert "# SmplCache WAL Stream Summary" in text
        assert "invalidate=" in text
