# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Owner, store, transaction and recovery integration for relational profiles."""

import json
import pytest

from smplcache import (
    DecisionKind,
    JoinCacheManager,
    SetCache,
    RegisteredShapesRegistry,
    WalStreamProcessor,
    WriteEvent,
    parse_join_sql,
    parse_set_sql,
)


def runtime(kind):
    if kind == "set":
        shape = parse_set_sql(
            "SELECT k FROM orders EXCEPT SELECT k FROM witnesses", name=kind
        ).shape
        cache = SetCache.from_tables(
            shape, {"orders": [{"id": 1, "k": 2}], "witnesses": []}
        )
    else:
        shape = parse_join_sql(
            "SELECT COUNT(*) FROM orders o WHERE NOT EXISTS (SELECT 1 FROM witnesses w WHERE w.k=o.k)",
            name=kind,
        ).shape
        cache = JoinCacheManager(
            shape, {"orders": [{"id": 1, "k": 2}], "witnesses": []}
        )
    return shape, cache


def values(cache):
    return cache.cache.values if isinstance(cache, JoinCacheManager) else cache.values


@pytest.mark.parametrize("kind", ["set", "membership"])
def test_relational_wal_rollback_commit_recovery_and_duplicate(kind):
    shape, cache = runtime(kind)
    processor = WalStreamProcessor(shape)
    initial = dict(values(cache))
    for tx, start, terminal in (("tx1", 16, "ROLLBACK"), ("tx2", 32, "COMMIT")):
        _, cache = processor.ingest(
            {"status": "BEGIN", "id": tx, "lsn": f"0/{start:X}"}, cache
        )
        _, cache = processor.ingest(
            {
                "op": "c",
                "tx_id": tx,
                "lsn": f"0/{start+1:X}",
                "source": {"table": "witnesses", "txId": tx, "lsn": f"0/{start+1:X}"},
                "before": None,
                "after": {"id": 5, "k": 2},
            },
            cache,
        )
        assert values(cache) == initial
        decisions, cache = processor.ingest(
            {"status": terminal, "id": tx, "lsn": f"0/{start+2:X}", "event_count": 1},
            cache,
        )
        if terminal == "ROLLBACK":
            assert values(cache) == initial
        else:
            assert decisions and all(
                d.kind in (DecisionKind.PRESERVE, DecisionKind.REPAIR)
                for d in decisions
            )
    assert values(cache) == ({} if kind == "set" else {(): 0})
    _, target = runtime(kind)
    recovered = WalStreamProcessor(shape)
    recovered.restore_checkpoint(
        json.loads(json.dumps(processor.checkpoint_state(cache))), target
    )
    assert values(target) == values(cache)
    assert recovered.watermark_lsn == processor.watermark_lsn
    payload = {
        "op": "d",
        "lsn": "0/40",
        "source": {"table": "witnesses", "lsn": "0/40"},
        "before": {"id": 5, "k": 2},
        "after": None,
    }
    decisions, target = recovered.ingest(payload, target)
    assert values(target) == initial
    decisions, target = recovered.ingest(payload, target)
    assert all(d.kind == DecisionKind.PRESERVE for d in decisions)
    assert values(target) == initial


@pytest.mark.parametrize("kind", ["set", "membership"])
def test_relational_registry_receipts_and_publication(kind):
    shape, cache = runtime(kind)
    registry = RegisteredShapesRegistry()
    registry.register(shape, runtime_state=cache)
    event = WriteEvent(
        "witnesses", new={"id": 5, "k": 2}, event_id="witness-1", boundary_clock="0/10"
    )
    result = registry.process_write_event(event)
    assert result[0]["decision"] == "repair"
    expected = {} if kind == "set" else {(): 0}
    assert registry.store.get(shape.name) == expected
    repeated = registry.process_write_event(event)
    assert repeated[0]["decision"] == "preserve"
    assert registry.store.get(shape.name) == expected


@pytest.mark.parametrize("kind", ["set", "membership"])
def test_relational_registry_global_schema_event_invalidates(kind):
    shape, cache = runtime(kind)
    registry = RegisteredShapesRegistry()
    registry.register(shape, runtime_state=cache)
    decisions = registry.process_write_event(
        WriteEvent(
            "*", schema_change=True, explicit_operation="DDL", event_id="schema-global"
        )
    )
    assert decisions and decisions[0]["decision"] == "invalidate"
    assert registry.store.get(shape.name) is None


@pytest.mark.parametrize("kind", ["set", "membership"])
def test_relational_owner_refuses_foreign_shape(kind):
    from dataclasses import replace

    shape, cache = runtime(kind)
    other = replace(shape, name="foreign")
    registry = RegisteredShapesRegistry()
    with pytest.raises(ValueError, match="matching_runtime"):
        registry.register(other, runtime_state=cache)
    assert not registry.shapes
    with pytest.raises(ValueError, match="shape_mismatch"):
        WalStreamProcessor(other)._process_only(
            cache, WriteEvent("witnesses", new={"id": 5, "k": 2})
        )


@pytest.mark.parametrize("kind", ["set", "membership"])
def test_relational_registry_refuses_invalid_seed_before_publication(kind):
    shape, cache = runtime(kind)
    if kind == "set":
        cache = SetCache(shape)
    else:
        cache.aux_state.is_invalidated = True
    registry = RegisteredShapesRegistry()
    with pytest.raises(ValueError, match="runtime_requires_snapshot"):
        registry.register(shape, runtime_state=cache)
    assert not registry.shapes and registry.store.get(shape.name) is None


@pytest.mark.parametrize("operator", ["UNION ALL", "UNION", "INTERSECT", "EXCEPT"])
def test_set_duplicate_thresholds_and_null_cancellation(operator):
    shape = parse_set_sql(
        f"SELECT k FROM orders {operator} SELECT k FROM witnesses"
    ).shape
    cache = SetCache.from_tables(
        shape,
        {
            "orders": [{"id": 1, "k": None}, {"id": 2, "k": None}],
            "witnesses": [{"id": 3, "k": None}],
        },
    )
    assert cache.values == (
        {(None,): 3}
        if operator == "UNION ALL"
        else {} if operator == "EXCEPT" else {(None,): 1}
    )
    cache.process(WriteEvent("witnesses", old={"id": 3, "k": None}))
    assert cache.values == (
        {(None,): 2}
        if operator == "UNION ALL"
        else {} if operator == "INTERSECT" else {(None,): 1}
    )
    for pk in (1, 2):
        cache.process(WriteEvent("orders", old={"id": pk, "k": None}))
    assert cache.values == {} and cache.counts == ({}, {})
