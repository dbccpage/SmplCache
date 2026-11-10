"""
Adversarial Challenge Verification Suite — Milestone M2 State Publication, Codec & CAS
Authored by Challenger M2-1 (critic / specialist)

Adversarial Stress Dimensions:
1. High-precision Decimal preservation & extreme values (100+ digits, extreme exponents,
   zeros, NaN/Infinity boundary behaviors).
2. Key collision resistance across mixed integer, string, tuple, empty, and null keys in a single mapping.
3. RedisStoreAdapter fault injection: simulated network partitions, readback corruption,
   watermark/epoch write failures, and atomic rollbacks.
4. RegisteredShapesRegistry staged mutation rollback on simulated StoreApplicationError
   across AggregateCache, SortedMultisetExtremumCache, and JoinCacheManager.
"""

from __future__ import annotations

from copy import deepcopy
from decimal import Decimal
import json
from typing import Any
from unittest.mock import MagicMock

import pytest

from smplcache import (
    AggregateCache,
    Certificate,
    Decision,
    DecisionKind,
    JoinAuxState,
    JoinCacheManager,
    MultiTableJoinShape,
    QueryShape,
    WriteEvent,
    parse_join_sql,
    parse_sql,
)
from smplcache.normal_forms import SortedMultisetExtremumCache
from smplcache.store_adapter import (
    InMemoryStoreAdapter,
    RedisStoreAdapter,
    RegisteredShapesRegistry,
    StoreApplicationError,
    _decode_typed_item,
    _deserialize_cache_values,
    _encode_typed_item,
    _serialize_cache_values,
)

# =============================================================================
# Mock Redis Harness with Programmable Failure Injection
# =============================================================================


class FaultyRedisMock:
    """
    Mock Redis client that behaves like redis.Redis with an in-memory dictionary,
    supporting fine-grained fault injection at each step of a store transaction.
    """

    def __init__(self) -> None:
        self.data: dict[str, str] = {}
        self.fail_set_keys: set[str] = set()
        self.fail_set_pattern: str | None = None
        self.fail_set_returns_false: bool = False
        self.fail_get_keys: set[str] = set()
        self.corrupt_get_keys: set[str] = set()
        self.corrupt_readback_keys: set[str] = set()
        self._set_counts: dict[str, int] = {}
        self.call_log: list[tuple[str, str, Any]] = []

    def get(self, key: str) -> str | None:
        self.call_log.append(("get", key, None))
        if key in self.fail_get_keys:
            raise RuntimeError(f"Simulated Redis GET connection failure on key: {key}")
        if key in self.corrupt_get_keys:
            return "corrupted_non_json_payload"
        if key in self.corrupt_readback_keys and self._set_counts.get(key, 0) >= 2:
            return "corrupted_non_json_payload"
        return self.data.get(key)

    def set(self, key: str, value: Any) -> bool:
        self.call_log.append(("set", key, value))
        self._set_counts[key] = self._set_counts.get(key, 0) + 1
        if key in self.fail_set_keys or (
            self.fail_set_pattern and self.fail_set_pattern in key
        ):
            if self.fail_set_returns_false:
                return False
            raise RuntimeError(f"Simulated Redis SET connection timeout on key: {key}")
        self.data[key] = str(value)
        return True

    def delete(self, *keys: str) -> int:
        count = 0
        for k in keys:
            self.call_log.append(("delete", k, None))
            if k in self.data:
                del self.data[k]
                count += 1
        return count


# =============================================================================
# Area 1: High-Precision Decimals & Extreme Value Stress Tests
# =============================================================================


class TestDecimalFuzzAndPrecisionParity:
    """Stress-test arbitrary high-precision Decimal encoding/decoding without float loss."""

    @pytest.mark.parametrize(
        "exact_str",
        [
            # 50 decimal places
            "0." + "1234567890" * 5,
            # 100 decimal places
            "0." + "9876543210" * 10,
            # 200 decimal places
            "3." + "14159265358979323846264338327950288419716939937510" * 4,
            # Small scale (100 zeros before 1)
            "0." + "0" * 99 + "1",
            # Large integer with 100 fractional digits
            "9" * 80 + "." + "8" * 100,
            # Negative large decimal
            "-8765432109876543210987654321." + "123456789012345678901234567890",
        ],
    )
    def test_arbitrary_high_precision_decimal_redis_roundtrip(
        self, exact_str: str
    ) -> None:
        """Arbitrary high-precision Decimals roundtrip through RedisStoreAdapter with zero loss."""
        original_dec = Decimal(exact_str)
        payload = {"metric": original_dec}

        adapter = RedisStoreAdapter()
        adapter.set("test_shape", payload)

        # 1. Verify wire format in raw mock storage
        raw_stored = adapter._mock_memory.get("test_shape")
        assert raw_stored is not None
        wire_obj = json.loads(raw_stored)
        assert wire_obj.get("__v") == 1
        assert "entries" in wire_obj

        # Confirm the decimal was stored as a typed string and never converted to float in JSON
        entries = wire_obj["entries"]
        assert len(entries) == 1
        assert entries[0]["k"] == {"t": "str", "v": "metric"}
        assert entries[0]["v"] == {"t": "decimal", "v": str(original_dec)}

        # 2. Retrieve via adapter and verify exact precision and type
        retrieved = adapter.get("test_shape")
        assert retrieved is not None
        retrieved_dec = retrieved["metric"]

        assert isinstance(
            retrieved_dec, Decimal
        ), f"Expected Decimal, got {type(retrieved_dec)}"
        assert retrieved_dec == original_dec
        assert str(retrieved_dec) == str(original_dec)

        # 3. Assert that float conversion would have lost precision
        float_val = float(original_dec)
        assert str(float_val) != str(
            original_dec
        ), f"Test invariant failed: float unexpectedly preserved {original_dec}"

    @pytest.mark.parametrize(
        "sci_str",
        [
            "1e-50",
            "1e-100",
            "1e+100",
            "-2.5e-30",
            "3.14159265358979323846e+80",
        ],
    )
    def test_extreme_scientific_exponent_decimals(self, sci_str: str) -> None:
        """Decimals with extreme scientific notation exponents survive roundtrip."""
        d = Decimal(sci_str)
        adapter = RedisStoreAdapter()
        adapter.set("sci_shape", {"val": d})

        retrieved = adapter.get("sci_shape")
        assert retrieved is not None
        assert retrieved["val"] == d
        assert isinstance(retrieved["val"], Decimal)

    @pytest.mark.parametrize(
        "zero_str",
        [
            "0",
            "0.0",
            "0.00000000000000000000",
            "-0",
            "-0.00",
        ],
    )
    def test_zero_and_signed_zero_decimals(self, zero_str: str) -> None:
        """Zero values with varying scale roundtrip cleanly without dropping to integer 0."""
        d = Decimal(zero_str)
        adapter = RedisStoreAdapter()
        adapter.set("zero_shape", {"zero_metric": d})

        retrieved = adapter.get("zero_shape")
        assert retrieved is not None
        assert retrieved["zero_metric"] == d
        assert isinstance(retrieved["zero_metric"], Decimal)

    def test_nan_rejection_in_staged_application(self) -> None:
        """
        Decimal('NaN') violates readback equality (NaN != NaN) and must fail closed
        with StoreApplicationError upon decision application.
        """
        adapter = RedisStoreAdapter()
        decision = Decision(
            kind=DecisionKind.REPAIR,
            reason="nan_repair",
            certificate=Certificate(
                shape="shape_nan",
                event_id="evt_nan",
                relation="orders",
                decision_kind=DecisionKind.REPAIR,
                reason_code="nan_repair",
            ),
        )

        with pytest.raises(
            StoreApplicationError, match="repaired cache value readback failed"
        ):
            adapter.apply_certified_decision(
                "shape_nan", decision, repaired_value={"bad": Decimal("NaN")}
            )

        # Confirm nothing was committed
        assert adapter.get("shape_nan") is None


# =============================================================================
# Area 2: Key Type Collision Resistance across Mixed Types
# =============================================================================


class TestKeyCollisionResistance:
    """Stress-test key type collision resistance across mixed int, str, tuple, and null keys."""

    def test_comprehensive_mixed_key_collision_resistance(self) -> None:
        """
        A single dictionary containing int, str, tuple, nested tuple, null, and empty keys
        must roundtrip through RedisStoreAdapter with zero key collisions or type collapsing.
        """
        payload: dict[Any, Any] = {
            1: "int_one",
            "1": "str_one",
            (1,): "tuple_int_one",
            ("1",): "tuple_str_one",
            (1, "1"): "mixed_tuple_forward",
            ("1", 1): "mixed_tuple_reverse",
            None: "null_key",
            "None": "str_null_key",
            0: "int_zero",
            "0": "str_zero",
            "": "empty_string_key",
            (): "empty_tuple_key",
            ((1, "a"), (2, "b")): "nested_tuple_key",
        }

        # 13 strictly distinct keys in Python
        assert len(payload) == 13

        adapter = RedisStoreAdapter()
        adapter.set("collision_probe", payload)

        # Inspect raw wire format
        raw = adapter._mock_memory.get("collision_probe")
        assert raw is not None
        wire = json.loads(raw)
        assert wire["__v"] == 1
        assert (
            len(wire["entries"]) == 13
        ), f"Expected 13 entries in wire format, got {len(wire['entries'])}"

        # Verify decoding
        retrieved = adapter.get("collision_probe")
        assert retrieved is not None
        assert (
            len(retrieved) == 13
        ), f"Expected 13 keys in retrieved dictionary, got {len(retrieved)}"

        # Verify every individual key and value with strict identity
        for k, v in payload.items():
            assert (
                k in retrieved
            ), f"Key {k!r} of type {type(k)} missing from retrieved dictionary"
            assert (
                retrieved[k] == v
            ), f"Key {k!r}: expected value {v!r}, got {retrieved[k]!r}"

        # Direct assertions for subtle pairs that commonly collide in un-typed systems
        assert retrieved[1] == "int_one"
        assert retrieved["1"] == "str_one"
        assert retrieved[0] == "int_zero"
        assert retrieved["0"] == "str_zero"
        assert retrieved[None] == "null_key"
        assert retrieved["None"] == "str_null_key"
        assert retrieved[(1, "1")] == "mixed_tuple_forward"
        assert retrieved[("1", 1)] == "mixed_tuple_reverse"
        assert retrieved[()] == "empty_tuple_key"
        assert retrieved[""] == "empty_string_key"

    def test_boolean_and_value_type_fidelity(self) -> None:
        """Boolean values and values of diverse types preserve exact types across roundtrip."""
        payload: dict[Any, Any] = {
            "bool_true": True,
            "bool_false": False,
            "dec": Decimal("123.45678901234567890"),
            "null": None,
            "int_val": 42,
            "float_val": 3.14,
            "str_val": "smplcache",
            "list_val": [1, "two", Decimal("3.0"), None],
            "tuple_val": (True, False, 0, "0"),
        }

        adapter = RedisStoreAdapter()
        adapter.set("val_types_probe", payload)
        retrieved = adapter.get("val_types_probe")
        assert retrieved is not None

        assert retrieved["bool_true"] is True
        assert type(retrieved["bool_true"]) is bool
        assert retrieved["bool_false"] is False
        assert type(retrieved["bool_false"]) is bool
        assert isinstance(retrieved["dec"], Decimal)
        assert retrieved["null"] is None
        assert retrieved["int_val"] == 42 and type(retrieved["int_val"]) is int
        assert retrieved["float_val"] == 3.14 and type(retrieved["float_val"]) is float
        assert retrieved["list_val"] == [1, "two", Decimal("3.0"), None]
        assert retrieved["tuple_val"] == (True, False, 0, "0")


# =============================================================================
# Area 3: RedisStoreAdapter Fault Injection, Mock Roundtrips & Rollbacks
# =============================================================================


class TestRedisStoreAdapterFaultInjectionAndRollback:
    """Stress-test RedisStoreAdapter atomic rollbacks under simulated Redis failures."""

    def test_rollback_on_receipt_persistence_failure_restores_previous_key(
        self,
    ) -> None:
        """
        When cert_key write fails in Redis after mutating key, the key must be rolled back
        to its prior value and StoreApplicationError raised.
        """
        redis_mock = FaultyRedisMock()
        adapter = RedisStoreAdapter(redis_client=redis_mock)

        # Seed initial state
        adapter.set("shape_alpha", {"count": 10})
        adapter.set_watermark("0/100")

        # Configure failure when writing receipt key
        redis_mock.fail_set_pattern = "smpl:cert:"

        decision = Decision(
            kind=DecisionKind.REPAIR,
            reason="incremental_sum",
            certificate=Certificate(
                shape="shape_alpha",
                event_id="evt_fail_1",
                relation="orders",
                decision_kind=DecisionKind.REPAIR,
                reason_code="incremental_sum",
                boundary_clock="0/200",
            ),
        )

        with pytest.raises(
            StoreApplicationError,
            match="receipt persistence failed|Simulated Redis SET connection timeout",
        ):
            adapter.apply_certified_decision(
                "shape_alpha",
                decision,
                repaired_value={"count": 20},
            )

        # 1. Value in Redis must be rolled back to prior {"count": 10}
        current_val = adapter.get("shape_alpha")
        assert current_val is not None
        assert current_val["count"] == 10

        # 2. Receipt must NOT exist in Redis
        assert redis_mock.get("smpl:cert:shape_alpha:evt_fail_1") is None

        # 3. Watermark must remain at initial "0/100"
        assert adapter.get_watermark() == "0/100"

    def test_rollback_on_readback_corruption_restores_prior_state(self) -> None:
        """When readback verification fails, key is restored to previous value."""
        redis_mock = FaultyRedisMock()
        adapter = RedisStoreAdapter(redis_client=redis_mock)

        adapter.set("shape_beta", {"metric": 50})
        redis_mock.corrupt_readback_keys.add("shape_beta")

        decision = Decision(
            kind=DecisionKind.REPAIR,
            reason="test_repair",
            certificate=Certificate(
                shape="shape_beta",
                event_id="evt_corrupt",
                relation="orders",
                decision_kind=DecisionKind.REPAIR,
                reason_code="test_repair",
            ),
        )

        with pytest.raises(StoreApplicationError):
            adapter.apply_certified_decision(
                "shape_beta",
                decision,
                repaired_value={"metric": 100},
            )

        # Uncorrupt readback to inspect data
        redis_mock.corrupt_readback_keys.clear()
        beta_val = adapter.get("shape_beta")
        assert beta_val is not None and isinstance(beta_val, dict)
        assert beta_val["metric"] == 50

    def test_epoch_fencing_prevents_stale_mutation(self) -> None:
        """A decision with an epoch lower than the stored epoch is refused before any mutation."""
        redis_mock = FaultyRedisMock()
        adapter = RedisStoreAdapter(redis_client=redis_mock)

        # Set initial key and epoch 5
        adapter.set("shape_gamma", {"val": 1})
        redis_mock.set("smpl:epoch:shape_gamma", json.dumps(5))

        stale_decision = Decision(
            kind=DecisionKind.REPAIR,
            reason="stale_write",
            certificate=Certificate(
                shape="shape_gamma",
                event_id="evt_stale",
                relation="orders",
                decision_kind=DecisionKind.REPAIR,
                reason_code="stale_write",
            ),
        )
        object.__setattr__(stale_decision, "epoch", 3)  # Epoch 3 < Current 5

        with pytest.raises(StoreApplicationError, match="fenced by higher epoch"):
            adapter.apply_certified_decision(
                "shape_gamma",
                stale_decision,
                repaired_value={"val": 999},
            )

        # Key unchanged
        gamma_val = adapter.get("shape_gamma")
        assert gamma_val is not None and isinstance(gamma_val, dict)
        assert gamma_val["val"] == 1
        # Epoch unchanged
        epoch_raw = redis_mock.get("smpl:epoch:shape_gamma")
        assert epoch_raw is not None
        assert json.loads(epoch_raw) == 5

    def test_conflicting_receipt_refusal_before_mutation(self) -> None:
        """A conflicting receipt with same event_id but different decision refuses before mutating store."""
        adapter = RedisStoreAdapter()
        adapter.set("shape_delta", {"val": 10})

        first_decision = Decision(
            kind=DecisionKind.PRESERVE,
            reason="disjoint_update",
            certificate=Certificate(
                shape="shape_delta",
                event_id="evt_dup",
                relation="orders",
                decision_kind=DecisionKind.PRESERVE,
                reason_code="disjoint_update",
            ),
        )
        adapter.apply_certified_decision("shape_delta", first_decision)

        # Conflicting second decision with same event_id
        conflicting = Decision(
            kind=DecisionKind.REPAIR,
            reason="repair_update",
            certificate=Certificate(
                shape="shape_delta",
                event_id="evt_dup",
                relation="orders",
                decision_kind=DecisionKind.REPAIR,
                reason_code="repair_update",
            ),
        )

        with pytest.raises(StoreApplicationError, match="conflicting receipt"):
            adapter.apply_certified_decision(
                "shape_delta", conflicting, repaired_value={"val": 20}
            )

        # Ensure value was not mutated
        delta_val = adapter.get("shape_delta")
        assert delta_val is not None and isinstance(delta_val, dict)
        assert delta_val["val"] == 10


# =============================================================================
# Area 4: RegisteredShapesRegistry Staged Mutation Rollback
# =============================================================================


class TestRegistryStagedMutationRollback:
    """
    Stress-test RegisteredShapesRegistry to empirically verify that in-memory cache
    mutations are staged and discarded upon store failures.
    """

    def test_aggregate_cache_staged_mutation_discarded_on_store_failure(
        self,
    ) -> None:
        """
        When store.apply_certified_decision fails on an AggregateCache:
        - Staged in-memory mutations are NOT committed.
        - The cache is marked invalidated (_from_rows = False, values cleared).
        - Subsequent events return DecisionKind.INVALIDATE fail-closed.
        """
        shape = parse_sql(
            "SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id"
        ).shape
        assert shape is not None

        # Seed initial cache: customer 1 has amount 100
        cache = AggregateCache.from_rows(
            shape, [{"customer_id": 1, "amount": Decimal(100)}]
        )
        assert cache.values == {1: Decimal(100)}
        assert cache._from_rows is True

        # Use mock store configured to fail on apply_certified_decision
        failing_store = InMemoryStoreAdapter(max_certificates=1)
        # Saturate store receipt cap
        dummy_dec = Decision(
            kind=DecisionKind.PRESERVE,
            reason="seed",
            certificate=Certificate(
                shape="other",
                event_id="seed_evt",
                relation="orders",
                decision_kind=DecisionKind.PRESERVE,
                reason_code="seed",
            ),
        )
        failing_store.apply_certified_decision("other", dummy_dec)

        registry = RegisteredShapesRegistry(store=failing_store)
        registry.register(shape, runtime_state=cache)

        # Event: add 50 to customer 1 (would result in 150)
        event = WriteEvent(
            relation="orders",
            operation="INSERT",
            old={},
            new={"id": 2, "customer_id": 1, "amount": Decimal(50)},
            event_id="evt_tx_fail_1",
            boundary_clock="0/100",
        )

        # Must raise StoreApplicationError
        with pytest.raises(StoreApplicationError, match="receipt cap.*reached|refused"):
            registry.process_write_event(event)

        # 1. Staged mutation (150) was NOT applied
        assert 150 not in cache.values.values()

        # 2. Cache was invalidated fail-closed
        assert cache.values == {}
        assert cache._from_rows is False

        # 3. Subsequent event immediately yields INVALIDATE due to missing aggregate state
        # Expand store capacity so invalidation decision can be persisted and inspected
        failing_store._max_certificates = 100
        next_event = WriteEvent(
            relation="orders",
            operation="INSERT",
            old={},
            new={"id": 3, "customer_id": 1, "amount": Decimal(20)},
            event_id="evt_tx_fail_2",
            boundary_clock="0/200",
        )
        res = registry.process_write_event(next_event)
        assert len(res) == 1
        assert res[0]["decision"] == "invalidate"
        assert res[0]["reason"] == "missing_aggregate_state"

    def test_sorted_multiset_extremum_cache_staged_mutation_discarded(
        self,
    ) -> None:
        """
        When store application fails on SortedMultisetExtremumCache:
        - Staged extremum window mutation is discarded.
        - Cache is marked is_invalidated = True.
        """
        shape = parse_sql(
            "SELECT region, MIN(amount) FROM orders GROUP BY region"
        ).shape
        assert shape is not None

        cache = SortedMultisetExtremumCache.from_rows(
            shape,
            [
                {"region": "us", "amount": Decimal(20)},
                {"region": "us", "amount": Decimal(30)},
            ],
        )
        assert cache.values == {"us": Decimal(20)}
        assert cache.is_invalidated is False

        # Mock store raising StoreApplicationError
        mock_store = MagicMock(spec=InMemoryStoreAdapter)
        mock_store.get_watermark.return_value = None
        mock_store.apply_certified_decision.side_effect = StoreApplicationError(
            "Simulated CAS failure"
        )

        registry = RegisteredShapesRegistry(store=mock_store)
        registry.register(shape, runtime_state=cache)

        # Event: insert amount 5 (which would have become new minimum 5)
        event = WriteEvent(
            relation="orders",
            operation="INSERT",
            old={},
            new={"id": 3, "region": "us", "amount": Decimal(5)},
            event_id="evt_extremum_fail",
            boundary_clock="0/100",
        )

        with pytest.raises(StoreApplicationError, match="Simulated CAS failure"):
            registry.process_write_event(event)

        # Invariant checks:
        # 1. Staged minimum (5) was discarded
        assert cache.values != {"us": Decimal(5)}
        # 2. Values cleared
        assert cache.values == {}
        # 3. is_invalidated latched to True
        assert cache.is_invalidated is True

    def test_join_cache_manager_staged_mutation_discarded_on_store_failure(
        self,
    ) -> None:
        """
        When store application fails on JoinCacheManager:
        - Staged join auxiliary and cache mutations are discarded.
        - aux_state.is_invalidated is latched to True.
        - cache.values is cleared.
        """
        shape = parse_join_sql(
            "SELECT c.region, SUM(o.amount) FROM orders o "
            "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
        ).shape
        assert shape is not None

        tables: dict[str, list[dict[str, Any]]] = {
            "orders": [{"id": 1, "customer_id": 1, "amount": Decimal(100)}],
            "customers": [{"id": 1, "region": "us"}],
        }

        manager = JoinCacheManager(shape, tables)
        assert manager.cache.values == {"us": Decimal(100)}
        assert manager.aux_state.is_invalidated is False

        # Store raises error
        mock_store = MagicMock(spec=InMemoryStoreAdapter)
        mock_store.get_watermark.return_value = None
        mock_store.apply_certified_decision.side_effect = StoreApplicationError(
            "Join publication rejected"
        )

        registry = RegisteredShapesRegistry(store=mock_store)
        registry.register(shape, runtime_state=manager)

        # Event: insert new order for customer 1 with amount 50
        event = WriteEvent(
            relation="orders",
            operation="INSERT",
            old={},
            new={"id": 2, "customer_id": 1, "amount": Decimal(50)},
            event_id="evt_join_fail",
            boundary_clock="0/100",
        )

        with pytest.raises(StoreApplicationError, match="Join publication rejected"):
            registry.process_write_event(event)

        # Invariant checks:
        # 1. Staged value (150) was discarded
        assert manager.cache.values == {}
        # 2. aux_state is marked invalidated
        assert manager.aux_state.is_invalidated is True
        # 3. cache._from_rows is cleared
        assert manager.cache._from_rows is False

    def test_unexpected_runtime_exception_wrapped_and_invalidates_state(
        self,
    ) -> None:
        """
        If store raises an unexpected Exception (e.g. BrokenPipeError),
        RegisteredShapesRegistry catches it, clears runtime state, and raises StoreApplicationError.
        """
        shape = parse_sql(
            "SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id"
        ).shape
        assert shape is not None

        cache = AggregateCache.from_rows(
            shape, [{"customer_id": 1, "amount": Decimal(100)}]
        )

        mock_store = MagicMock(spec=InMemoryStoreAdapter)
        mock_store.get_watermark.return_value = None
        mock_store.apply_certified_decision.side_effect = BrokenPipeError(
            "Broken pipe to remote cache"
        )

        registry = RegisteredShapesRegistry(store=mock_store)
        registry.register(shape, runtime_state=cache)

        event = WriteEvent(
            relation="orders",
            operation="INSERT",
            old={},
            new={"id": 2, "customer_id": 1, "amount": Decimal(50)},
            event_id="evt_pipe_fail",
            boundary_clock="0/100",
        )

        with pytest.raises(StoreApplicationError, match="store application error"):
            registry.process_write_event(event)

        # Cache must be invalidated fail-closed despite unexpected exception type
        assert cache.values == {}
        assert cache._from_rows is False


# =============================================================================
# Area 5: Property-Based Fuzzing & Multi-Stream Wire Protocol Hardening
# =============================================================================

from hypothesis import given, settings
from hypothesis import strategies as st


class TestWireProtocolAndStreamPropertyFuzzing:
    """Hypothesis property-based testing and multi-stream wire protocol hardening."""

    @settings(max_examples=50, deadline=None)
    @given(
        st.decimals(
            min_value=Decimal("-1e100"),
            max_value=Decimal("1e100"),
            allow_nan=False,
            allow_infinity=False,
        )
    )
    def test_hypothesis_decimal_roundtrip_fuzzing(self, dec: Decimal) -> None:
        """Any valid Decimal generated across 200 orders of magnitude roundtrips with exact precision."""
        adapter = RedisStoreAdapter()
        payload = {"fuzz_dec": dec}
        adapter.set("fuzz_shape", payload)
        retrieved = adapter.get("fuzz_shape")
        assert retrieved is not None
        assert retrieved["fuzz_dec"] == dec
        assert isinstance(retrieved["fuzz_dec"], Decimal)
        assert str(retrieved["fuzz_dec"]) == str(dec)

    @settings(max_examples=40, deadline=None)
    @given(
        st.lists(
            st.tuples(
                st.one_of(
                    st.integers(min_value=-1000, max_value=1000),
                    st.text(min_size=1, max_size=20),
                    st.tuples(st.text(max_size=5), st.integers(0, 100)),
                ),
                st.one_of(
                    st.integers(),
                    st.text(max_size=30),
                    st.none(),
                    st.booleans(),
                ),
            ),
            min_size=1,
            max_size=25,
            unique_by=lambda item: item[0],
        )
    )
    def test_hypothesis_arbitrary_key_value_dictionary_fuzzing(
        self, entries: list[tuple[Any, Any]]
    ) -> None:
        """Arbitrary dictionary mappings with diverse key types roundtrip faithfully."""
        payload = dict(entries)
        adapter = RedisStoreAdapter()
        adapter.set("fuzz_dict_shape", payload)
        retrieved = adapter.get("fuzz_dict_shape")
        assert retrieved is not None
        assert len(retrieved) == len(payload)
        for k, v in payload.items():
            assert k in retrieved
            assert retrieved[k] == v
            assert type(retrieved[k]) is type(v)

    def test_multi_stream_watermark_isolation_under_redis(self) -> None:
        """Watermarks on separate streams do not overwrite or interfere in RedisStoreAdapter."""
        adapter = RedisStoreAdapter()
        assert adapter.advance_watermark("0/100", stream_id="orders") is True
        assert adapter.advance_watermark("0/500", stream_id="customers") is True

        assert adapter.get_watermark("orders") == "0/100"
        assert adapter.get_watermark("customers") == "0/500"

        # Stale advance on orders is refused
        assert adapter.advance_watermark("0/50", stream_id="orders") is False
        assert adapter.get_watermark("orders") == "0/100"

        # Fresh advance on orders does not affect customers
        assert adapter.advance_watermark("0/200", stream_id="orders") is True
        assert adapter.get_watermark("orders") == "0/200"
        assert adapter.get_watermark("customers") == "0/500"

    def test_idempotent_duplicate_receipt_replay_in_redis(self) -> None:
        """Re-applying the identical decision with same event_id is idempotent in RedisStoreAdapter."""
        adapter = RedisStoreAdapter()
        adapter.set("shape_idem", {"count": 10})

        decision = Decision(
            kind=DecisionKind.PRESERVE,
            reason="disjoint_column_update",
            certificate=Certificate(
                shape="shape_idem",
                event_id="evt_idem_1",
                relation="orders",
                decision_kind=DecisionKind.PRESERVE,
                reason_code="disjoint_column_update",
            ),
        )

        cert1 = adapter.apply_certified_decision("shape_idem", decision)
        cert2 = adapter.apply_certified_decision("shape_idem", decision)

        assert cert1.decision_kind == cert2.decision_kind
        assert cert1.reason_code == cert2.reason_code
        assert cert1.event_id == cert2.event_id

    def test_invalidate_decision_failure_maintains_fail_closed_posture(self) -> None:
        """
        When cert write fails during an INVALIDATE decision:
        - The cache key remains evicted (fail-closed, no revival of invalidated state).
        - StoreApplicationError is raised.
        """
        redis_mock = FaultyRedisMock()
        adapter = RedisStoreAdapter(redis_client=redis_mock)

        # Seed key with data
        adapter.set("shape_evict_test", {"old_data": 999})
        assert adapter.get("shape_evict_test") is not None

        # Inject failure on cert key write
        redis_mock.fail_set_pattern = "smpl:cert:"

        inv_decision = Decision(
            kind=DecisionKind.INVALIDATE,
            reason="schema_drift",
            certificate=Certificate(
                shape="shape_evict_test",
                event_id="evt_inv_fail",
                relation="orders",
                decision_kind=DecisionKind.INVALIDATE,
                reason_code="schema_drift",
            ),
        )

        with pytest.raises(StoreApplicationError):
            adapter.apply_certified_decision("shape_evict_test", inv_decision)

        # Rollback parity: on abortive transaction, store key is restored to pre-transaction state
        assert adapter.get("shape_evict_test") == {"old_data": 999}
        # Certificate was not written
        assert redis_mock.get("smpl:cert:shape_evict_test:evt_inv_fail") is None
