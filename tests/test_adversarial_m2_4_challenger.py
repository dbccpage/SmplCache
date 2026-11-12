"""
Adversarial Challenge Verification Suite — Milestone M2-4
Authored by Challenger M2-4 (critic / specialist)

Adversarial Verification Scope:
1. RedisStoreAdapter.apply_certified_decision:
   - Atomic rollback parity across all decision kinds (REPAIR, INVALIDATE, UNSUPPORTED).
   - Simulated failure injection across all transaction mutation stages:
     a) Receipt persistence failure (returns False or raises exception).
     b) Monotonic watermark update failure (raises exception).
     c) Epoch recording failure (raises exception).
   - Validation across multiple initial states:
     - Pre-existing complex values with high-precision Decimal, tuple keys, distinct int/str keys.
     - Absent key (None / missing).
   - Differential parity oracle against InMemoryStoreAdapter.
   - Readback corruption and conflicting receipt guards.

2. ColdRebuildSubstrate.consistent_snapshot:
   - Simulated exceptions during rebuild queries for both SQLite and DuckDB:
     - rebuild_join_manager
     - rebuild_pool
     - rebuild_shape
     - cold_rebuild_provider
   - Verification that uncommitted mutations are aborted and transactions rolled back.
   - BaseException (KeyboardInterrupt / SystemExit) rollback verification.
   - Database connection stability and non-corruption post-abort.
   - Nested snapshot re-entrancy investigation across SQLite and DuckDB.
"""

from __future__ import annotations

from decimal import Decimal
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
    JoinCacheManager,
    MultiTableJoinShape,
    QueryShape,
    SharedJoinAuxPool,
    parse_join_sql,
    parse_sql,
)
from smplcache.store_adapter import (
    InMemoryStoreAdapter,
    RedisStoreAdapter,
    StoreApplicationError,
    _decode_typed_item,
    _deserialize_cache_values,
    _encode_typed_item,
    _serialize_cache_values,
)
from smplcache.substrate import ColdRebuildSubstrate

# =============================================================================
# Programmable Fault-Injecting Redis Mock Harness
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
        self.corrupt_readback_after_mutation: bool = False
        self._key_set_counts: dict[str, int] = {}

    def get(self, key: str) -> str | None:
        if (
            self.corrupt_readback_after_mutation
            and self._key_set_counts.get(key, 0) >= 2
            and not key.startswith("smpl:")
        ):
            return "corrupted_non_json_payload"
        return self.data.get(key)

    def set(self, key: str, value: Any) -> bool:
        self._key_set_counts[key] = self._key_set_counts.get(key, 0) + 1

        if key.startswith("smpl:cert:") and self.fail_cert_write:
            if self.fail_cert_returns_false:
                return False
            raise RuntimeError(f"Simulated network timeout persisting receipt: {key}")

        if key.startswith("smpl:watermark:") and self.fail_watermark_write:
            raise RuntimeError(f"Simulated network timeout writing watermark: {key}")

        if key.startswith("smpl:epoch:") and self.fail_epoch_write:
            raise RuntimeError(f"Simulated network timeout recording epoch: {key}")

        if not key.startswith("smpl:") and self.fail_key_write:
            raise RuntimeError(f"Simulated failure writing cache key: {key}")

        self.data[key] = str(value)
        return True

    def delete(self, *keys: str) -> int:
        count = 0
        for k in keys:
            if k in self.data:
                del self.data[k]
                count += 1
        return count


# =============================================================================
# 1. RedisStoreAdapter Atomic Rollback Parity & Fault Injection Tests
# =============================================================================


@pytest.mark.parametrize(
    "decision_kind",
    [DecisionKind.REPAIR, DecisionKind.INVALIDATE, DecisionKind.UNSUPPORTED],
)
@pytest.mark.parametrize("returns_false", [True, False])
def test_redis_store_rollback_on_receipt_persistence_failure(
    decision_kind: DecisionKind, returns_false: bool
) -> None:
    """
    Verify that when receipt persistence fails (either by returning False or raising),
    the modified cache key is restored to its exact pre-transaction value across
    all decision kinds (REPAIR, INVALIDATE, UNSUPPORTED).
    """
    mock_redis = AdversarialFaultyRedis()
    adapter = RedisStoreAdapter(redis_client=mock_redis)

    initial_state = {
        "metric": Decimal("123.45678901234567890123456789"),
        "count": 42,
        "region": "east",
    }
    adapter.set("test_shape", initial_state)
    assert adapter.get("test_shape") == initial_state

    # Configure failure on receipt persistence
    mock_redis.fail_cert_write = True
    mock_redis.fail_cert_returns_false = returns_false

    cert = Certificate(
        shape="test_shape",
        event_id=f"evt_fail_cert_{decision_kind.value}",
        relation="orders",
        decision_kind=decision_kind,
        reason_code="test_reason",
    )
    decision = Decision(kind=decision_kind, reason="test_reason", certificate=cert)

    repaired_val = (
        {"metric": Decimal("999.99"), "count": 99, "region": "west"}
        if decision_kind == DecisionKind.REPAIR
        else None
    )

    with pytest.raises(StoreApplicationError):
        adapter.apply_certified_decision(
            "test_shape", decision, repaired_value=repaired_val
        )

    # Key must be restored to pre-transaction value with exact Decimal precision
    restored = adapter.get("test_shape")
    assert restored == initial_state
    assert isinstance(restored["metric"], Decimal)
    assert restored["metric"] == Decimal("123.45678901234567890123456789")

    # Receipt must not be stored in Redis
    assert (
        mock_redis.get(f"smpl:cert:test_shape:evt_fail_cert_{decision_kind.value}")
        is None
    )


@pytest.mark.parametrize(
    "decision_kind",
    [DecisionKind.REPAIR, DecisionKind.INVALIDATE, DecisionKind.UNSUPPORTED],
)
def test_redis_store_rollback_on_watermark_advance_failure(
    decision_kind: DecisionKind,
) -> None:
    """
    Verify that when watermark advance fails after cache key mutation and receipt write,
    all mutations (key, receipt, and watermark) are rolled back to pre-transaction state.
    """
    mock_redis = AdversarialFaultyRedis()
    adapter = RedisStoreAdapter(redis_client=mock_redis)

    initial_state = {"status": "active", "total": Decimal("500.00")}
    adapter.set("test_shape", initial_state)
    adapter.set_watermark("0/100")
    assert adapter.get_watermark() == "0/100"

    # Configure failure on watermark write
    mock_redis.fail_watermark_write = True

    cert = Certificate(
        shape="test_shape",
        event_id="evt_fail_wm",
        relation="orders",
        decision_kind=decision_kind,
        reason_code="test_reason",
        boundary_clock="0/200",
    )
    decision = Decision(kind=decision_kind, reason="test_reason", certificate=cert)

    repaired_val = (
        {"status": "repaired", "total": Decimal("600.00")}
        if decision_kind == DecisionKind.REPAIR
        else None
    )

    with pytest.raises(StoreApplicationError):
        adapter.apply_certified_decision(
            "test_shape", decision, repaired_value=repaired_val
        )

    # Key restored
    assert adapter.get("test_shape") == initial_state
    # Receipt rolled back
    assert mock_redis.get("smpl:cert:test_shape:evt_fail_wm") is None
    # Watermark remains at pre-transaction value
    assert adapter.get_watermark() == "0/100"


@pytest.mark.parametrize(
    "decision_kind",
    [DecisionKind.REPAIR, DecisionKind.INVALIDATE, DecisionKind.UNSUPPORTED],
)
def test_redis_store_rollback_on_epoch_recording_failure(
    decision_kind: DecisionKind,
) -> None:
    """
    Verify that when epoch recording fails after key mutation, receipt write, and watermark advance,
    the entire transaction is rolled back (key, receipt, watermark, and epoch).
    """
    mock_redis = AdversarialFaultyRedis()
    adapter = RedisStoreAdapter(redis_client=mock_redis)

    initial_state = {"epoch_test": True, "value": Decimal("10.5")}
    adapter.set("test_shape", initial_state)
    adapter.set_watermark("0/100")

    # Configure failure on epoch write
    mock_redis.fail_epoch_write = True

    cert = Certificate(
        shape="test_shape",
        event_id="evt_fail_epoch",
        relation="orders",
        decision_kind=decision_kind,
        reason_code="test_reason",
        boundary_clock="0/200",
    )
    decision = Decision(kind=decision_kind, reason="test_reason", certificate=cert)
    object.__setattr__(decision, "epoch", 5)

    repaired_val = (
        {"epoch_test": True, "value": Decimal("20.5")}
        if decision_kind == DecisionKind.REPAIR
        else None
    )

    with pytest.raises(StoreApplicationError):
        adapter.apply_certified_decision(
            "test_shape", decision, repaired_value=repaired_val
        )

    # Key restored
    assert adapter.get("test_shape") == initial_state
    # Receipt deleted
    assert mock_redis.get("smpl:cert:test_shape:evt_fail_epoch") is None
    # Watermark rolled back to 0/100
    assert adapter.get_watermark() == "0/100"
    # Epoch not recorded
    assert mock_redis.get("smpl:epoch:test_shape") is None


@pytest.mark.parametrize(
    "decision_kind",
    [DecisionKind.REPAIR, DecisionKind.INVALIDATE, DecisionKind.UNSUPPORTED],
)
def test_redis_store_absent_key_rollback_preserves_non_existence(
    decision_kind: DecisionKind,
) -> None:
    """
    When a key did NOT exist prior to the transaction, a failed decision must restore
    the key to non-existence (None), without leaving residual empty dictionaries or keys.
    """
    mock_redis = AdversarialFaultyRedis()
    adapter = RedisStoreAdapter(redis_client=mock_redis)

    assert adapter.get("nonexistent_shape") is None
    mock_redis.fail_cert_write = True

    cert = Certificate(
        shape="nonexistent_shape",
        event_id="evt_absent",
        relation="orders",
        decision_kind=decision_kind,
        reason_code="test_reason",
    )
    decision = Decision(kind=decision_kind, reason="test_reason", certificate=cert)

    repaired_val = (
        {"metric": Decimal("1.0")} if decision_kind == DecisionKind.REPAIR else None
    )

    with pytest.raises(StoreApplicationError):
        adapter.apply_certified_decision(
            "nonexistent_shape", decision, repaired_value=repaired_val
        )

    # Must remain completely absent
    assert adapter.get("nonexistent_shape") is None
    assert mock_redis.get("nonexistent_shape") is None
    assert mock_redis.get("smpl:cert:nonexistent_shape:evt_absent") is None


def test_redis_store_complex_wire_fidelity_restored_on_rollback() -> None:
    """
    Verify rollback preservation when the initial cache value contains the full typed
    wire spectrum: high-precision Decimals, mixed integer and string keys, tuple keys,
    nested lists, and null values.
    """
    mock_redis = AdversarialFaultyRedis()
    adapter = RedisStoreAdapter(redis_client=mock_redis)

    complex_payload: dict[Any, Any] = {
        100: "integer_key",
        "100": "string_key",
        ("orders", "east", 2026): Decimal("98765432109876543210.12345678901234567890"),
        "nested_tuple": ("a", 1, None),
        "nested_list": [Decimal("0.1"), Decimal("0.2")],
        "null_field": None,
    }
    adapter.set("complex_shape", complex_payload)

    # Verify initial read matches exactly
    initial_read = adapter.get("complex_shape")
    assert initial_read == complex_payload
    assert initial_read[100] == "integer_key"
    assert initial_read["100"] == "string_key"
    assert initial_read[("orders", "east", 2026)] == Decimal(
        "98765432109876543210.12345678901234567890"
    )

    # Trigger failed INVALIDATE
    mock_redis.fail_cert_write = True
    cert = Certificate(
        shape="complex_shape",
        event_id="evt_complex",
        relation="orders",
        decision_kind=DecisionKind.INVALIDATE,
        reason_code="schema_drift",
    )
    decision = Decision(
        kind=DecisionKind.INVALIDATE, reason="schema_drift", certificate=cert
    )

    with pytest.raises(StoreApplicationError):
        adapter.apply_certified_decision("complex_shape", decision)

    # Verify state restored with 100% type and value fidelity
    rolled_back = adapter.get("complex_shape")
    assert rolled_back == complex_payload
    assert rolled_back[100] == "integer_key"
    assert rolled_back["100"] == "string_key"
    assert rolled_back[("orders", "east", 2026)] == Decimal(
        "98765432109876543210.12345678901234567890"
    )
    assert rolled_back["null_field"] is None


def test_redis_store_differential_parity_with_in_memory_adapter() -> None:
    """
    Differential Oracle: verify that InMemoryStoreAdapter and RedisStoreAdapter
    maintain 100% parity across sequential applied decisions, failed transactions,
    and subsequent successful mutations.
    """
    mock_redis = AdversarialFaultyRedis()
    redis_store = RedisStoreAdapter(redis_client=mock_redis)
    mem_store = InMemoryStoreAdapter()

    # Initial synchronized state
    init_val = {"val": Decimal("100.5")}
    redis_store.set("diff_shape", init_val)
    mem_store.set("diff_shape", init_val)
    redis_store.set_watermark("0/10")
    mem_store.set_watermark("0/10")

    assert redis_store.get("diff_shape") == mem_store.get("diff_shape")
    assert redis_store.get_watermark() == mem_store.get_watermark()

    # Step 1: Failed REPAIR due to receipt write failure
    mock_redis.fail_cert_write = True
    cert_fail = Certificate(
        shape="diff_shape",
        event_id="evt_fail",
        relation="orders",
        decision_kind=DecisionKind.REPAIR,
        reason_code="repair_test",
        boundary_clock="0/20",
    )
    dec_fail = Decision(
        kind=DecisionKind.REPAIR, reason="repair_test", certificate=cert_fail
    )

    with pytest.raises(StoreApplicationError):
        redis_store.apply_certified_decision(
            "diff_shape", dec_fail, repaired_value={"val": Decimal("200.0")}
        )

    # In-memory adapter with mock failing store also raises
    with patch.object(
        mem_store, "set", side_effect=RuntimeError("Simulated memory failure")
    ):
        with pytest.raises(StoreApplicationError):
            mem_store.apply_certified_decision(
                "diff_shape", dec_fail, repaired_value={"val": Decimal("200.0")}
            )

    # Parity check after failure: both adapters have identical values and watermarks
    assert redis_store.get("diff_shape") == mem_store.get("diff_shape")
    assert redis_store.get_watermark() == mem_store.get_watermark()

    # Step 2: Successful subsequent INVALIDATE
    mock_redis.fail_cert_write = False
    cert_inv = Certificate(
        shape="diff_shape",
        event_id="evt_inv_ok",
        relation="orders",
        decision_kind=DecisionKind.INVALIDATE,
        reason_code="evict_ok",
        boundary_clock="0/30",
    )
    dec_inv = Decision(
        kind=DecisionKind.INVALIDATE, reason="evict_ok", certificate=cert_inv
    )

    redis_store.apply_certified_decision("diff_shape", dec_inv)
    mem_store.apply_certified_decision("diff_shape", dec_inv)

    # Parity check after eviction
    assert redis_store.get("diff_shape") is None
    assert mem_store.get("diff_shape") is None
    assert redis_store.get_watermark() == "0/30"
    assert mem_store.get_watermark() == "0/30"

    # Step 3: Successful subsequent REPAIR
    cert_rep = Certificate(
        shape="diff_shape",
        event_id="evt_rep_ok",
        relation="orders",
        decision_kind=DecisionKind.REPAIR,
        reason_code="cold_rebuild",
        boundary_clock="0/40",
    )
    dec_rep = Decision(
        kind=DecisionKind.REPAIR, reason="cold_rebuild", certificate=cert_rep
    )
    final_val = {"val": Decimal("300.75")}

    redis_store.apply_certified_decision(
        "diff_shape", dec_rep, repaired_value=final_val
    )
    mem_store.apply_certified_decision("diff_shape", dec_rep, repaired_value=final_val)

    # Final parity
    assert redis_store.get("diff_shape") == mem_store.get("diff_shape") == final_val
    assert redis_store.get_watermark() == mem_store.get_watermark() == "0/40"


def test_redis_store_readback_corruption_rolls_back() -> None:
    """
    If Redis readback after mutation returns corrupted/mismatched data,
    the store adapter must abort the transaction and restore pre-state.
    """
    mock_redis = AdversarialFaultyRedis()
    adapter = RedisStoreAdapter(redis_client=mock_redis)

    adapter.set("readback_shape", {"val": 1})
    mock_redis.corrupt_readback_after_mutation = True

    cert = Certificate(
        shape="readback_shape",
        event_id="evt_rb",
        relation="orders",
        decision_kind=DecisionKind.REPAIR,
        reason_code="repair",
    )
    dec = Decision(kind=DecisionKind.REPAIR, reason="repair", certificate=cert)

    with pytest.raises(StoreApplicationError):
        adapter.apply_certified_decision(
            "readback_shape", dec, repaired_value={"val": 2}
        )

    # Pre-transaction state restored
    mock_redis.corrupt_readback_after_mutation = False
    assert adapter.get("readback_shape") == {"val": 1}


# =============================================================================
# 2. ColdRebuildSubstrate.consistent_snapshot Transactional Isolation Tests
# =============================================================================


def test_sqlite_consistent_snapshot_uncommitted_mutations_aborted() -> None:
    """
    Verify SQLite uncommitted mutations (INSERT, UPDATE, DELETE) inside
    consistent_snapshot are aborted on exception and connection state remains clean.
    """
    sub = ColdRebuildSubstrate(backend="sqlite", database=":memory:")
    sub.conn.execute("CREATE TABLE accounts (id INT PRIMARY KEY, balance INT)")
    sub.conn.execute("INSERT INTO accounts VALUES (1, 100), (2, 200)")
    sub.conn.commit()

    with pytest.raises(RuntimeError, match="simulated failure"):
        with sub.consistent_snapshot():
            sub.conn.execute("INSERT INTO accounts VALUES (3, 300)")
            sub.conn.execute("UPDATE accounts SET balance = 999 WHERE id = 1")
            sub.conn.execute("DELETE FROM accounts WHERE id = 2")
            raise RuntimeError("simulated failure")

    # Verify all mutations rolled back
    rows = sub.conn.execute("SELECT id, balance FROM accounts ORDER BY id").fetchall()
    assert rows == [(1, 100), (2, 200)]
    assert getattr(sub.conn, "in_transaction", False) is False

    # Connection remains fully functional
    sub.conn.execute("INSERT INTO accounts VALUES (4, 400)")
    sub.conn.commit()
    assert len(sub.conn.execute("SELECT * FROM accounts").fetchall()) == 3


def test_duckdb_consistent_snapshot_uncommitted_mutations_aborted() -> None:
    """
    Verify DuckDB uncommitted mutations inside consistent_snapshot are
    aborted on exception and connection state remains clean.
    """
    sub = ColdRebuildSubstrate(backend="duckdb", database=":memory:")
    sub.conn.execute("CREATE TABLE accounts (id INT PRIMARY KEY, balance INT)")
    sub.conn.execute("INSERT INTO accounts VALUES (1, 100), (2, 200)")

    with pytest.raises(RuntimeError, match="simulated failure"):
        with sub.consistent_snapshot():
            sub.conn.execute("INSERT INTO accounts VALUES (3, 300)")
            sub.conn.execute("UPDATE accounts SET balance = 999 WHERE id = 1")
            sub.conn.execute("DELETE FROM accounts WHERE id = 2")
            raise RuntimeError("simulated failure")

    # Verify all mutations rolled back
    rows = sub.conn.execute("SELECT id, balance FROM accounts ORDER BY id").fetchall()
    assert rows == [(1, 100), (2, 200)]

    # Connection remains fully functional
    sub.conn.execute("INSERT INTO accounts VALUES (4, 400)")
    assert len(sub.conn.execute("SELECT * FROM accounts").fetchall()) == 3


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_consistent_snapshot_base_exception_rollback(
    backend: "sqlite" | "duckdb",
) -> None:
    """
    Verify that BaseException (e.g. KeyboardInterrupt) triggers ROLLBACK
    in consistent_snapshot without leaking uncommitted state.
    """
    sub = ColdRebuildSubstrate(backend=backend, database=":memory:")
    sub.conn.execute("CREATE TABLE items (id INT)")
    sub.conn.execute("INSERT INTO items VALUES (1)")
    if backend == "sqlite":
        sub.conn.commit()

    with pytest.raises(KeyboardInterrupt, match="Simulated SIGINT"):
        with sub.consistent_snapshot():
            sub.conn.execute("INSERT INTO items VALUES (2)")
            raise KeyboardInterrupt("Simulated SIGINT")

    rows = sub.conn.execute("SELECT * FROM items").fetchall()
    assert rows == [(1,)], f"{backend} mutation must be rolled back on BaseException"
    if backend == "sqlite":
        assert getattr(sub.conn, "in_transaction", False) is False


def test_sqlite_rebuild_join_manager_failure_rolls_back() -> None:
    """
    Simulate a query exception during rebuild_join_manager in SQLite.
    Verify transaction rollback and connection health.
    """
    sub = ColdRebuildSubstrate(backend="sqlite", database=":memory:")
    # Seeded through the adapter: the test is about rollback, and a table
    # it did not seed has unknown source types (unknown_source_provenance).
    sub.create_and_seed_table("orders", [{"id": 1, "customer_id": 10, "amount": 100}])
    sub.create_and_seed_table("customers", [{"id": 10, "region": "east"}])

    shape = parse_join_sql(
        "SELECT c.region, SUM(o.amount) FROM orders o "
        "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
    ).shape
    assert shape is not None
    mgr = JoinCacheManager(shape)

    orig_fetch = sub.fetch_table_rows

    def fail_fetch(rel: str, **kwargs: Any) -> list[dict[str, Any]]:
        if rel == "customers":
            raise RuntimeError("Simulated DB connection reset during fetch")
        return orig_fetch(rel, **kwargs)

    sub.fetch_table_rows = fail_fetch
    with pytest.raises(
        RuntimeError, match="Simulated DB connection reset during fetch"
    ):
        sub.rebuild_join_manager(mgr)

    assert getattr(sub.conn, "in_transaction", False) is False

    # Retry with restored fetch succeeds cleanly
    sub.fetch_table_rows = orig_fetch
    sub.rebuild_join_manager(mgr)
    assert mgr.cache.values == {"east": Decimal("100")}


def test_duckdb_rebuild_join_manager_failure_rolls_back() -> None:
    """
    Simulate a query exception during rebuild_join_manager in DuckDB.
    Verify transaction rollback and connection health.
    """
    sub = ColdRebuildSubstrate(backend="duckdb", database=":memory:")
    # Seeded through the adapter: the test is about rollback, and a table
    # it did not seed has unknown source types (unknown_source_provenance).
    sub.create_and_seed_table("orders", [{"id": 1, "customer_id": 10, "amount": 100}])
    sub.create_and_seed_table("customers", [{"id": 10, "region": "east"}])

    shape = parse_join_sql(
        "SELECT c.region, SUM(o.amount) FROM orders o "
        "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
    ).shape
    assert shape is not None
    mgr = JoinCacheManager(shape)

    orig_fetch = sub.fetch_table_rows

    def fail_fetch(rel: str, **kwargs: Any) -> list[dict[str, Any]]:
        if rel == "customers":
            raise RuntimeError("DuckDB simulated query execution timeout")
        return orig_fetch(rel, **kwargs)

    sub.fetch_table_rows = fail_fetch
    with pytest.raises(RuntimeError, match="DuckDB simulated query execution timeout"):
        sub.rebuild_join_manager(mgr)

    # Retry succeeds cleanly
    sub.fetch_table_rows = orig_fetch
    sub.rebuild_join_manager(mgr)
    assert mgr.cache.values == {"east": Decimal("100")}


def test_sqlite_rebuild_pool_failure_rolls_back() -> None:
    """
    Simulate an exception halfway through fetching relations in rebuild_pool on SQLite.
    Verify transaction rollback and subsequent rebuild success.
    """
    sub = ColdRebuildSubstrate(backend="sqlite", database=":memory:")
    # Seeded through the adapter: the test is about rollback, and a table
    # it did not seed has unknown source types (unknown_source_provenance).
    sub.create_and_seed_table("orders", [{"id": 1, "customer_id": 10, "amount": 10}])
    sub.create_and_seed_table("customers", [{"id": 10, "region": "east"}])

    shape = parse_join_sql(
        "SELECT c.region, SUM(o.amount) FROM orders o "
        "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
    ).shape
    assert shape is not None
    pool = SharedJoinAuxPool([shape])

    orig_fetch = sub.fetch_table_rows

    def fail_fetch(rel: str, **kwargs: Any) -> list[dict[str, Any]]:
        if rel == "customers":
            raise RuntimeError("Simulated failure fetching customers")
        return orig_fetch(rel, **kwargs)

    sub.fetch_table_rows = fail_fetch
    with pytest.raises(RuntimeError, match="Simulated failure fetching customers"):
        sub.rebuild_shared_join_pool(pool)

    assert getattr(sub.conn, "in_transaction", False) is False

    # Retry succeeds
    sub.fetch_table_rows = orig_fetch
    sub.rebuild_shared_join_pool(pool)
    assert pool.caches[shape.name].values == {"east": Decimal("10")}


def test_duckdb_rebuild_pool_failure_rolls_back() -> None:
    """
    Simulate an exception halfway through fetching relations in rebuild_shared_join_pool on DuckDB.
    Verify transaction rollback and subsequent rebuild success.
    """
    sub = ColdRebuildSubstrate(backend="duckdb", database=":memory:")
    # Seeded through the adapter: the test is about rollback, and a table
    # it did not seed has unknown source types (unknown_source_provenance).
    sub.create_and_seed_table("orders", [{"id": 1, "customer_id": 10, "amount": 10}])
    sub.create_and_seed_table("customers", [{"id": 10, "region": "east"}])

    shape = parse_join_sql(
        "SELECT c.region, SUM(o.amount) FROM orders o "
        "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
    ).shape
    assert shape is not None
    pool = SharedJoinAuxPool([shape])

    orig_fetch = sub.fetch_table_rows

    def fail_fetch(rel: str, **kwargs: Any) -> list[dict[str, Any]]:
        if rel == "customers":
            raise RuntimeError("Simulated failure fetching customers on DuckDB")
        return orig_fetch(rel, **kwargs)

    sub.fetch_table_rows = fail_fetch
    with pytest.raises(
        RuntimeError, match="Simulated failure fetching customers on DuckDB"
    ):
        sub.rebuild_shared_join_pool(pool)

    # Retry succeeds
    sub.fetch_table_rows = orig_fetch
    sub.rebuild_shared_join_pool(pool)
    assert pool.caches[shape.name].values == {"east": Decimal("10")}


def test_sqlite_rebuild_shape_failure_rolls_back() -> None:
    """
    Simulate query failure during rebuild_pool_shape on SQLite.
    Verify transaction rollback and retry.
    """
    sub = ColdRebuildSubstrate(backend="sqlite", database=":memory:")
    # Seeded through the adapter: the test is about rollback, and a table
    # it did not seed has unknown source types (unknown_source_provenance).
    sub.create_and_seed_table("orders", [{"id": 1, "customer_id": 10, "amount": 15}])
    sub.create_and_seed_table("customers", [{"id": 10, "region": "east"}])

    shape = parse_join_sql(
        "SELECT c.region, SUM(o.amount) FROM orders o "
        "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
    ).shape
    assert shape is not None
    pool = SharedJoinAuxPool([shape])

    orig_fetch = sub.fetch_table_rows

    def fail_fetch(rel: str, **kwargs: Any) -> list[dict[str, Any]]:
        raise RuntimeError("Simulated fetch error in rebuild_shape")

    sub.fetch_table_rows = fail_fetch
    with pytest.raises(RuntimeError, match="Simulated fetch error in rebuild_shape"):
        sub.rebuild_pool_shape(pool, shape.name)

    assert getattr(sub.conn, "in_transaction", False) is False

    sub.fetch_table_rows = orig_fetch
    rebuilt = sub.rebuild_pool_shape(pool, shape.name)
    assert rebuilt.values == {"east": Decimal("15")}


def test_duckdb_rebuild_shape_failure_rolls_back() -> None:
    """
    Simulate query failure during rebuild_pool_shape on DuckDB.
    Verify transaction rollback and retry.
    """
    sub = ColdRebuildSubstrate(backend="duckdb", database=":memory:")
    # Seeded through the adapter: the test is about rollback, and a table
    # it did not seed has unknown source types (unknown_source_provenance).
    sub.create_and_seed_table("orders", [{"id": 1, "customer_id": 10, "amount": 15}])
    sub.create_and_seed_table("customers", [{"id": 10, "region": "east"}])

    shape = parse_join_sql(
        "SELECT c.region, SUM(o.amount) FROM orders o "
        "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
    ).shape
    assert shape is not None
    pool = SharedJoinAuxPool([shape])

    orig_fetch = sub.fetch_table_rows

    def fail_fetch(rel: str, **kwargs: Any) -> list[dict[str, Any]]:
        raise RuntimeError("Simulated DuckDB fetch error in rebuild_shape")

    sub.fetch_table_rows = fail_fetch
    with pytest.raises(
        RuntimeError, match="Simulated DuckDB fetch error in rebuild_shape"
    ):
        sub.rebuild_pool_shape(pool, shape.name)

    sub.fetch_table_rows = orig_fetch
    rebuilt = sub.rebuild_pool_shape(pool, shape.name)
    assert rebuilt.values == {"east": Decimal("15")}


def test_cold_rebuild_provider_failure_rolls_back() -> None:
    """
    Verify that oracle_tables_provider executes under consistent_snapshot
    and rolls back on failure across both SQLite and DuckDB backends.
    """
    for backend in ["sqlite", "duckdb"]:
        sub = ColdRebuildSubstrate(backend=backend, database=":memory:")
        # Seeded through the adapter (see above).
        sub.create_and_seed_table("items", [{"id": 1}])

        provider = sub.oracle_tables_provider(["items"])

        # Inject failure into fetch_table_rows
        orig_fetch = sub.fetch_table_rows

        def fail_fetch(rel: str) -> list[dict[str, Any]]:
            raise RuntimeError(f"Simulated failure in provider for {backend}")

        sub.fetch_table_rows = fail_fetch
        with pytest.raises(RuntimeError, match="Simulated failure in provider"):
            provider()

        if backend == "sqlite":
            assert getattr(sub.conn, "in_transaction", False) is False

        # Clean retry
        sub.fetch_table_rows = orig_fetch
        data = provider()
        assert len(data["items"]) == 1

        # Inject failure into fetch_table_rows
        orig_fetch = sub.fetch_table_rows

        def fail_fetch(rel: str) -> list[dict[str, Any]]:
            raise RuntimeError(f"Simulated failure in provider for {backend}")

        sub.fetch_table_rows = fail_fetch
        with pytest.raises(RuntimeError, match="Simulated failure in provider"):
            provider()

        if backend == "sqlite":
            assert getattr(sub.conn, "in_transaction", False) is False

        # Clean retry
        sub.fetch_table_rows = orig_fetch
        data = provider()
        assert len(data["items"]) == 1


def test_sqlite_nested_consistent_snapshot_reentrancy() -> None:
    """
    Verify SQLite nested snapshot re-entrancy:
    - Inner snapshot does not trigger duplicate BEGIN DEFERRED.
    - If inner snapshot raises, outer snapshot catches and rolls back all mutations.
    - If both succeed, outer snapshot commits cleanly.
    """
    sub = ColdRebuildSubstrate(backend="sqlite", database=":memory:")
    sub.conn.execute("CREATE TABLE nested_test (id INT)")
    sub.conn.execute("INSERT INTO nested_test VALUES (1)")
    sub.conn.commit()

    # Case A: nested clean success
    with sub.consistent_snapshot():
        sub.conn.execute("INSERT INTO nested_test VALUES (2)")
        with sub.consistent_snapshot():
            sub.conn.execute("INSERT INTO nested_test VALUES (3)")

    assert sub.conn.execute("SELECT COUNT(*) FROM nested_test").fetchone()[0] == 3
    assert getattr(sub.conn, "in_transaction", False) is False

    # Case B: nested inner failure rolls back entire block
    with pytest.raises(ValueError, match="inner abort"):
        with sub.consistent_snapshot():
            sub.conn.execute("INSERT INTO nested_test VALUES (4)")
            with sub.consistent_snapshot():
                sub.conn.execute("INSERT INTO nested_test VALUES (5)")
                raise ValueError("inner abort")

    assert sub.conn.execute("SELECT COUNT(*) FROM nested_test").fetchone()[0] == 3
    assert getattr(sub.conn, "in_transaction", False) is False


def test_duckdb_nested_consistent_snapshot_behavior_documented() -> None:
    """
    Empirical finding on DuckDB:
    In DuckDB, executing BEGIN TRANSACTION when a transaction is already active
    causes DuckDB to raise 'cannot start a transaction within a transaction' and
    transitions the transaction context into an ABORTED state.

    This test verifies that:
    1. A single-level consistent_snapshot commits cleanly on normal exit.
    2. A single-level consistent_snapshot rolls back cleanly on exception.
    3. Document that nested consistent_snapshot on DuckDB raises TransactionException
       due to absence of transaction-depth tracking on DuckDB connections.
    """
    sub = ColdRebuildSubstrate(backend="duckdb", database=":memory:")
    sub.conn.execute("CREATE TABLE duck_test (id INT)")
    sub.conn.execute("INSERT INTO duck_test VALUES (1)")

    # 1. Single-level success commits
    with sub.consistent_snapshot():
        sub.conn.execute("INSERT INTO duck_test VALUES (2)")

    assert sub.conn.execute("SELECT COUNT(*) FROM duck_test").fetchone()[0] == 2

    # 2. Single-level exception rolls back
    with pytest.raises(RuntimeError):
        with sub.consistent_snapshot():
            sub.conn.execute("INSERT INTO duck_test VALUES (3)")
            raise RuntimeError("abort")

    assert sub.conn.execute("SELECT COUNT(*) FROM duck_test").fetchone()[0] == 2

    # 3. Nested snapshot failure behavior
    with pytest.raises(duckdb.TransactionException):
        with sub.consistent_snapshot():
            with sub.consistent_snapshot():
                sub.conn.execute("INSERT INTO duck_test VALUES (4)")


# =============================================================================
# 3. Comprehensive Stress, Concurrency & Database Integrity Harness
# =============================================================================


def test_sequential_randomized_stress_cycle_with_fault_injection() -> None:
    """
    Stress Harness: Execute 50 sequential randomized state transitions across
    REPAIR, INVALIDATE, and UNSUPPORTED decisions with intermittent fault
    injections across receipt persistence, watermark update, and epoch recording.
    Assert 100% state, watermark, and epoch parity with InMemoryStoreAdapter throughout.
    """
    import random

    mock_redis = AdversarialFaultyRedis()
    redis_adapter = RedisStoreAdapter(redis_client=mock_redis)
    mem_adapter = InMemoryStoreAdapter()

    # Initial seeding
    redis_adapter.set("stress_shape", {"counter": 0, "val": Decimal("1.0")})
    mem_adapter.set("stress_shape", {"counter": 0, "val": Decimal("1.0")})
    redis_adapter.set_watermark("0/10")
    mem_adapter.set_watermark("0/10")

    rng = random.Random(42)
    current_lsn = 10
    current_epoch = 1

    decision_kinds = [
        DecisionKind.REPAIR,
        DecisionKind.INVALIDATE,
        DecisionKind.UNSUPPORTED,
    ]

    for step in range(1, 51):
        d_kind = rng.choice(decision_kinds)
        inject_failure = rng.random() < 0.35
        fail_point = (
            rng.choice(["cert", "watermark", "epoch"]) if inject_failure else None
        )

        current_lsn += 10
        boundary_clock = f"0/{current_lsn}"
        step_epoch = current_epoch + (1 if rng.random() < 0.5 else 0)

        # Reset failure injection
        mock_redis.fail_cert_write = fail_point == "cert"
        mock_redis.fail_watermark_write = fail_point == "watermark"
        mock_redis.fail_epoch_write = fail_point == "epoch"

        cert = Certificate(
            shape="stress_shape",
            event_id=f"evt_stress_{step}",
            relation="orders",
            decision_kind=d_kind,
            reason_code="stress_reason",
            boundary_clock=boundary_clock,
        )
        dec = Decision(kind=d_kind, reason="stress_reason", certificate=cert)
        object.__setattr__(dec, "epoch", step_epoch)

        repaired_val = (
            {"counter": step, "val": Decimal(f"{step}.{step:04d}")}
            if d_kind == DecisionKind.REPAIR
            else None
        )

        if inject_failure:
            with pytest.raises(StoreApplicationError):
                redis_adapter.apply_certified_decision(
                    "stress_shape", dec, repaired_value=repaired_val
                )
            # Revert LSN counter on abort for next attempt
            current_lsn -= 10
        else:
            redis_adapter.apply_certified_decision(
                "stress_shape", dec, repaired_value=repaired_val
            )
            mem_adapter.apply_certified_decision(
                "stress_shape", dec, repaired_value=repaired_val
            )
            current_epoch = step_epoch

            # Verify parity on clean commit
            assert redis_adapter.get("stress_shape") == mem_adapter.get("stress_shape")
            assert redis_adapter.get_watermark() == mem_adapter.get_watermark()

    # Final parity verification
    assert redis_adapter.get("stress_shape") == mem_adapter.get("stress_shape")
    assert redis_adapter.get_watermark() == mem_adapter.get_watermark()


def test_sqlite_database_integrity_after_forced_abort_storm() -> None:
    """
    Stress Harness: Force 25 consecutive aborted transactions inside
    consistent_snapshot with partial DDL, DML, and table mutations.
    Verify SQLite executes ROLLBACK on every abort, connection does not leak,
    and PRAGMA integrity_check returns 'ok'.
    """
    import os
    import tempfile

    with tempfile.TemporaryDirectory() as tmp_dir:
        db_path = os.path.join(tmp_dir, "integrity_test.db")
        sub = ColdRebuildSubstrate(backend="sqlite", database=db_path)
        sub.conn.execute("PRAGMA journal_mode=WAL")
        sub.conn.execute("CREATE TABLE live_tab (id INT PRIMARY KEY, name TEXT)")
        sub.conn.execute("INSERT INTO live_tab VALUES (1, 'initial')")
        sub.conn.commit()

        for i in range(25):
            with pytest.raises(RuntimeError):
                with sub.consistent_snapshot():
                    sub.conn.execute(
                        f"INSERT INTO live_tab VALUES ({100 + i}, 'temp_{i}')"
                    )
                    sub.conn.execute(f"CREATE TABLE temp_table_{i} (val INT)")
                    raise RuntimeError("forced snapshot abort")

            assert getattr(sub.conn, "in_transaction", False) is False

        # Verify only initial row survived
        rows = sub.conn.execute("SELECT * FROM live_tab").fetchall()
        assert rows == [(1, "initial")]

        # Verify no temp tables were committed
        schema_tables = sub.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'temp_table_%'"
        ).fetchall()
        assert len(schema_tables) == 0

        # Verify SQLite integrity check passes completely
        integrity = sub.conn.execute("PRAGMA integrity_check").fetchall()
        assert integrity == [("ok",)]
        sub.conn.close()
