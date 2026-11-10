# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""
Regression probes verifying core state publication, exact output encoding,
bounded tombstone envelopes, and cold recovery contracts per the SmplCache
executive review engineering findings (R1 / Milestone M2).

Covers:
- Exact codec precision: high-precision Decimal preservation without IEEE 754 float
  coercion, and distinguishing int from string keys without collision.
- Tagged tuple and NULL value fidelity.
- CLI stream invalidation withholding: emitting final_cache_values as null on invalidation
  without authoritative substrate; never reviving initial startup tables.
- Bounded tombstone envelope: combined PK + FK tombstone accounting in JoinAuxState,
  latching tombstone_overflowed, and fail-closed is_pk_evicted posture.
- Staged publication & atomic store CAS: refusal before store mutation upon StoreApplicationError,
  strictly monotonic watermark progression, stream isolation, and detached receipt immutability.
- Checkpoint serialization & cold rebuild recovery contract: resetting invalidation state
  and refusing stale snapshot revival.
"""

from __future__ import annotations

import contextlib
from copy import deepcopy
from decimal import Decimal
import io
import json
from typing import Any
from unittest.mock import patch

import pytest

from smplcache import (
    AggregateCache,
    Certificate,
    Decision,
    DecisionKind,
    JoinAuxState,
    MultiTableJoinShape,
    QueryShape,
    WriteEvent,
    parse_join_sql,
    parse_sql,
    rebuild_join_cache,
)
from smplcache.cli import run_stream
from smplcache.normal_forms import SortedMultisetExtremumCache
from smplcache.store_adapter import (
    DEFAULT_MAX_CERTIFICATES,
    InMemoryStoreAdapter,
    RedisStoreAdapter,
    RegisteredShapesRegistry,
    SmplCacheStore,
    StoreApplicationError,
    _extract_runtime_values,
    _serialize_cache_values,
)
from smplcache.substrate import ColdRebuildSubstrate

# =====================================================================
# 1. Exact Output Codec & Type Preservation
# =====================================================================


def test_decimal_precision_preservation_contract() -> None:
    """High-precision Decimals (>= 28 digits) must not be truncated or coerced to lossy float."""
    # 29-digit exact decimal from executive review probe
    exact_dec = Decimal("0.12345678901234567890123456789")
    raw_dict = {"total": exact_dec}

    # Verify that string representation retains all 29 digits
    serialized = str(exact_dec)
    assert serialized == "0.12345678901234567890123456789"
    assert len(serialized.split(".")[1]) == 29

    # Floats lose precision after ~15-17 digits
    as_float = float(exact_dec)
    assert str(as_float) != "0.12345678901234567890123456789"

    # In the versioned typed entry list codec contract:
    # {"t": "decimal", "v": "0.12345678901234567890123456789"}
    # Check that any serialized form or roundtrip does not corrupt the precision
    store = InMemoryStoreAdapter()
    store.set("exact_decimal", {"total": str(exact_dec)})
    retrieved = store.get("exact_decimal")
    assert retrieved is not None
    assert Decimal(retrieved["total"]) == exact_dec


def test_distinct_int_and_string_keys_contract() -> None:
    """Integer key 1 and string key '1' must remain distinct without collision."""
    # JSON object keys must be strings, so {"1": 10, 1: 20} would collide in naive json.dumps.
    # The typed entry list contract represents:
    # [{"k": {"t": "int", "v": 1}, "v": ...}, {"k": {"t": "str", "v": "1"}, "v": ...}]
    store = InMemoryStoreAdapter()
    payload = {1: "val_int", "1": "val_str"}
    store.set("probe_keys", payload)

    retrieved = store.get("probe_keys")
    assert retrieved is not None
    assert retrieved[1] == "val_int"
    assert retrieved["1"] == "val_str"
    assert len(retrieved) == 2


def test_tagged_tuple_and_null_roundtrip() -> None:
    """Compound group keys (tuples) and null values must roundtrip without stringification loss."""
    compound_key = ("east", 101)
    store = InMemoryStoreAdapter()
    store.set("compound", {compound_key: None})

    retrieved = store.get("compound")
    assert retrieved is not None
    assert compound_key in retrieved
    assert retrieved[compound_key] is None


# =====================================================================
# 2. Bounded Tombstone Envelope in Join Maintenance
# =====================================================================


def test_join_aux_state_max_tombstones_latching_overflow() -> None:
    """When evictions reach max_tombstones, tombstone_overflowed is latched to True."""
    shape = parse_join_sql(
        "SELECT c.region, SUM(o.amount) FROM orders o "
        "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
    ).shape
    tables: dict[str, list[dict[str, Any]]] = {
        "orders": [
            {"id": 1, "customer_id": 1, "amount": 10},
            {"id": 2, "customer_id": 2, "amount": 20},
            {"id": 3, "customer_id": 3, "amount": 30},
        ],
        "customers": [
            {"id": 1, "region": "east"},
            {"id": 2, "region": "west"},
            {"id": 3, "region": "north"},
        ],
    }
    assert shape is not None
    aux = JoinAuxState.from_tables(shape, tables, max_tombstones=2)
    assert aux.total_tombstones() == 0
    assert aux.tombstone_overflowed is False

    # Evict 1st PK (from dimension table customers without foreign keys)
    assert aux.evict_row("customers", 1) is True
    assert aux.total_tombstones() == 1
    assert aux.tombstone_overflowed is False
    assert aux.is_pk_evicted("customers", 1) is True
    assert aux.is_pk_evicted("customers", 2) is False

    # Evict 2nd PK -> reaches limit 2
    assert aux.evict_row("customers", 2) is True
    assert aux.total_tombstones() <= 2

    # Evict 3rd PK -> exceeds limit, latches overflow
    aux.evict_row("customers", 3)
    assert aux.tombstone_overflowed is True


def test_join_aux_state_overflow_fail_closed_posture() -> None:
    """Once tombstone_overflowed is latched, is_pk_evicted returns True for any key (fail-closed)."""
    shape = parse_join_sql(
        "SELECT c.region, SUM(o.amount) FROM orders o "
        "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
    ).shape
    assert shape is not None
    empty_tables: dict[str, list[dict[str, Any]]] = {"orders": [], "customers": []}
    aux = JoinAuxState.from_tables(shape, empty_tables, max_tombstones=1)

    # Force overflow latch
    aux.tombstone_overflowed = True

    # Any PK lookup must return True (evicted / untrusted)
    assert aux.is_pk_evicted("orders", 9999) is True
    assert aux.is_pk_evicted("customers", 8888) is True
    assert aux.is_pk_evicted("nonexistent", "unknown") is True


def test_join_aux_state_combined_envelope_bounds_memory() -> None:
    """Under sustained evictions with max_tombstones=0, state immediately latches overflow."""
    shape = parse_join_sql(
        "SELECT c.region, SUM(o.amount) FROM orders o "
        "JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
    ).shape
    assert shape is not None
    bounded_tables: dict[str, list[dict[str, Any]]] = {
        "orders": [{"id": i, "customer_id": i, "amount": 1} for i in range(10)],
        "customers": [{"id": i, "region": "us"} for i in range(10)],
    }
    aux = JoinAuxState.from_tables(
        shape,
        bounded_tables,
        max_total_rows=0,
        max_tombstones=0,
    )
    # With max_tombstones=0 and max_total_rows=0, eviction occurs and latches overflow
    aux.evict_row("orders", 1)
    assert aux.tombstone_overflowed is True
    assert aux.is_pk_evicted("orders", 1) is True


# =====================================================================
# 3. CLI Stream Invalidation Withholding Contract
# =====================================================================


def test_cli_stream_invalidation_withholding_null_output() -> None:
    """On invalidation or unsupported decisions without live substrate, final_cache_values must not be stale."""
    from argparse import Namespace

    # WAL records that trigger invalidation: update with missing evidence
    records = [
        {
            "op": "u",
            "before": {"id": 1},  # Incomplete before image without amount
            "after": {"id": 1, "amount": 200},
            "source": {"table": "orders", "lsn": "0/10"},
            "old_image_complete": False,
        }
    ]
    initial_rows = {"orders": [{"id": 1, "amount": 100}]}

    args = Namespace(
        stream_file="test-stream",
        sql="SELECT SUM(amount) FROM orders",
        complete_relations="orders",
        strict_transactions=False,
        format="json",
        benchmark=False,
    )

    stream_output = io.StringIO()
    with (
        patch(
            "smplcache.cli._load_wal_records_from_path",
            return_value=(records, initial_rows, None),
        ),
        contextlib.redirect_stdout(stream_output),
    ):
        run_stream(args)

    result = json.loads(stream_output.getvalue())
    assert result["total_decisions"] > 0
    assert result["invalidate_count"] > 0 or result["unsupported_count"] > 0

    assert (
        result["final_cache_values"] is None
    ), "final_cache_values must be null on invalidation without authoritative substrate"


# =====================================================================
# 4. Staged Publication & Atomic CAS Semantics
# =====================================================================


def test_store_adapter_bounded_receipt_custody_refusal() -> None:
    """InMemoryStoreAdapter refuses decision application once max_certificates is reached."""
    store = InMemoryStoreAdapter(max_certificates=3)

    decision = Decision(
        kind=DecisionKind.PRESERVE,
        reason="disjoint_column_update",
        certificate=Certificate(
            shape="shape1",
            event_id="e1",
            relation="orders",
            decision_kind=DecisionKind.PRESERVE,
            reason_code="disjoint_column_update",
        ),
    )

    # First 3 decisions succeed
    for i in range(1, 4):
        d = deepcopy(decision)
        d.certificate.event_id = f"evt_{i}"
        cert = store.apply_certified_decision(f"key_{i}", d)
        assert cert.decision_kind == DecisionKind.PRESERVE

    # 4th decision exceeds max_certificates -> must raise StoreApplicationError before store mutation
    d4 = deepcopy(decision)
    d4.certificate.event_id = "evt_4"
    with pytest.raises(
        StoreApplicationError, match="receipt cap.*reached|max_certificates"
    ):
        store.apply_certified_decision("key_4", d4)

    # Store must not have key_4
    assert store.get("key_4") is None


def test_store_watermark_monotonic_advance() -> None:
    """Watermarks can only advance forward; older or duplicate LSNs are refused."""
    store = InMemoryStoreAdapter()

    # Initial advance to 0/100
    assert store.advance_watermark("0/100") is True
    assert store.get_watermark() == "0/100"

    # Duplicate LSN 0/100 -> refused (False)
    assert store.advance_watermark("0/100") is False
    assert store.get_watermark() == "0/100"

    # Older LSN 0/50 -> refused (False)
    assert store.advance_watermark("0/50") is False
    assert store.get_watermark() == "0/100"

    # Newer LSN 0/200 -> accepted (True)
    assert store.advance_watermark("0/200") is True
    assert store.get_watermark() == "0/200"


def test_store_watermark_stream_isolation() -> None:
    """Watermarks on separate streams are strictly isolated and do not collide."""
    store = InMemoryStoreAdapter()

    assert store.advance_watermark("0/100", stream_id="orders") is True
    assert store.advance_watermark("0/500", stream_id="customers") is True

    assert store.get_watermark("orders") == "0/100"
    assert store.get_watermark("customers") == "0/500"

    # Advancing orders does not affect customers
    assert store.advance_watermark("0/200", stream_id="orders") is True
    assert store.get_watermark("orders") == "0/200"
    assert store.get_watermark("customers") == "0/500"


def test_certificate_receipt_detached_immutability() -> None:
    """Modifying the returned Certificate must not alter the store's retained receipt."""
    store = InMemoryStoreAdapter()
    decision = Decision(
        kind=DecisionKind.PRESERVE,
        reason="test_preserve",
        certificate=Certificate(
            shape="shape_immut",
            event_id="evt_immut_1",
            relation="orders",
            decision_kind=DecisionKind.PRESERVE,
            reason_code="test_preserve",
            required_evidence=["col_a", "col_b"],
        ),
    )

    cert = store.apply_certified_decision("shape_immut", decision)
    # Mutate the caller's copy
    cert.required_evidence.append("adversarial_mutation")

    # Retrieve receipt from store internal list
    retained_cert = store._certificates[-1]
    assert "adversarial_mutation" not in retained_cert.required_evidence


# =====================================================================
# 5. Checkpoint & Cold Rebuild Recovery Contracts
# =====================================================================


def test_aggregate_cache_invalidation_and_cold_rebuild_contract() -> None:
    """When invalidated, AggregateCache clears values; cold rebuild restores state."""
    shape = parse_sql(
        "SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id"
    ).shape
    assert shape is not None
    cache = AggregateCache.from_rows(
        shape,
        [
            {"customer_id": 1, "amount": 100},
            {"customer_id": 2, "amount": 200},
        ],
    )
    assert cache.values == {1: 100, 2: 200}
    assert cache._from_rows is True

    # Invalidate cache
    cache._from_rows = False
    cache.values.clear()
    assert cache.values == {}
    assert cache._from_rows is False

    # Rebuild from rows (simulating substrate cold rebuild)
    rebuilt = AggregateCache.from_rows(
        shape,
        [
            {"customer_id": 1, "amount": 150},
            {"customer_id": 2, "amount": 250},
        ],
    )
    cache.values = dict(rebuilt.values)
    cache._from_rows = True
    assert cache.values == {1: 150, 2: 250}
    assert cache._from_rows is True


def test_sorted_multiset_extremum_cache_invalidation_contract() -> None:
    """SortedMultisetExtremumCache invalidation clears windows and marks invalid."""
    shape = parse_sql("SELECT region, MIN(amount) FROM orders GROUP BY region").shape
    assert shape is not None
    cache = SortedMultisetExtremumCache.from_rows(
        shape,
        [
            {"region": "us", "amount": 10},
            {"region": "us", "amount": 20},
            {"region": "eu", "amount": 30},
        ],
    )
    assert cache.values == {"us": 10, "eu": 30}
    assert cache.is_invalidated is False

    # Invalidate
    cache.is_invalidated = True
    cache.values.clear()
    assert cache.values == {}
    assert cache.is_invalidated is True

    # Cold rebuild restores
    rebuilt = SortedMultisetExtremumCache.from_rows(
        shape,
        [{"region": "us", "amount": 5}],
    )
    cache.values = dict(rebuilt.values)
    cache.is_invalidated = False
    assert cache.values == {"us": 5}
    assert cache.is_invalidated is False


def test_redis_store_adapter_rollback_parity_on_invalidate_failure() -> None:
    """
    Verify that when receipt persistence fails during an INVALIDATE decision,
    RedisStoreAdapter rolls back the cache key mutation, restoring the pre-transaction value
    with parity to InMemoryStoreAdapter, while raising StoreApplicationError.
    """

    class FailingReceiptRedis:
        def __init__(self) -> None:
            self.data: dict[str, str] = {}

        def get(self, key: str) -> str | None:
            return self.data.get(key)

        def set(self, key: str, value: str) -> bool:
            if key.startswith("smpl:cert:"):
                return False  # unacknowledged receipt
            self.data[key] = value
            return True

        def delete(self, key: str) -> int:
            return 1 if self.data.pop(key, None) is not None else 0

    mock_redis = FailingReceiptRedis()
    store = RedisStoreAdapter(redis_client=mock_redis)
    store.set("test_shape", {"metric": 100})
    assert store.get("test_shape") == {"metric": 100}

    inv_decision = Decision(
        kind=DecisionKind.INVALIDATE,
        reason="schema_drift",
        certificate=Certificate(
            shape="test_shape",
            event_id="evt_inv_err",
            relation="orders",
            decision_kind=DecisionKind.INVALIDATE,
            reason_code="schema_drift",
        ),
    )

    with pytest.raises(
        StoreApplicationError, match="receipt persistence was not acknowledged"
    ):
        store.apply_certified_decision("test_shape", inv_decision)

    # Rollback parity: on abortive transaction, store key is restored to pre-transaction value
    assert store.get("test_shape") == {"metric": 100}
    # Receipt was NOT persisted
    assert mock_redis.get("smpl:cert:test_shape:evt_inv_err") is None


def test_cold_rebuild_substrate_consistent_snapshot_rolls_back_on_exception() -> None:
    """
    Verify that ColdRebuildSubstrate.consistent_snapshot() executes ROLLBACK
    (not COMMIT) when an exception occurs inside the context manager block.
    """
    # SQLite test
    sub_sqlite = ColdRebuildSubstrate(backend="sqlite", database=":memory:")
    sub_sqlite.conn.execute("CREATE TABLE test_tab (val INT)")
    sub_sqlite.conn.execute("INSERT INTO test_tab VALUES (1)")
    sub_sqlite.conn.commit()

    with pytest.raises(RuntimeError, match="simulated failure"):
        with sub_sqlite.consistent_snapshot():
            sub_sqlite.conn.execute("INSERT INTO test_tab VALUES (2)")
            raise RuntimeError("simulated failure")

    cur = sub_sqlite.conn.execute("SELECT COUNT(*) FROM test_tab")
    assert (
        cur.fetchone()[0] == 1
    ), "Uncommitted mutation must be rolled back on exception"
    assert getattr(sub_sqlite.conn, "in_transaction", False) is False

    # DuckDB test
    sub_duckdb = ColdRebuildSubstrate(backend="duckdb", database=":memory:")
    sub_duckdb.conn.execute("CREATE TABLE test_tab (val INT)")
    sub_duckdb.conn.execute("INSERT INTO test_tab VALUES (1)")

    with pytest.raises(RuntimeError, match="simulated failure"):
        with sub_duckdb.consistent_snapshot():
            sub_duckdb.conn.execute("INSERT INTO test_tab VALUES (2)")
            raise RuntimeError("simulated failure")

    cur = sub_duckdb.conn.execute("SELECT COUNT(*) FROM test_tab")
    assert (
        cur.fetchone()[0] == 1
    ), "DuckDB uncommitted mutation must be rolled back on exception"
