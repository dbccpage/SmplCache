"""Independent regression oracles for PR 27's publication/recovery boundaries."""

from copy import deepcopy
from decimal import Decimal
import json
from unittest.mock import patch

import fakeredis
import pytest

from smplcache import AggregateCache, Certificate, Decision, DecisionKind, parse_sql
from smplcache.debezium import WalStreamProcessor
from smplcache.store_adapter import (
    InMemoryStoreAdapter,
    RedisStoreAdapter,
    StoreApplicationError,
    _encode_typed_item,
    _decode_typed_item,
)
from smplcache.substrate import ColdRebuildSubstrate
from smplcache.smplcache import NULL_GROUP_KEY


def repair(event="event-1", lsn="0/10"):
    cert = Certificate(
        "shape", event, "orders", DecisionKind.REPAIR, "review", boundary_clock=lsn
    )
    return Decision(DecisionKind.REPAIR, "review", cert)


def test_real_pipeline_publishes_value_receipt_and_watermark():
    client = fakeredis.FakeRedis()
    adapter = RedisStoreAdapter(client)
    value = {(1, "east"): Decimal("123456789.123456789123456789")}
    adapter.apply_certified_decision("shape", repair(), repaired_value=value)
    assert adapter.get("shape") == value
    assert adapter.get_watermark() == "0/10"
    assert json.loads(client.get("smpl:cert:shape:event-1"))["decision"] == "repair"


@pytest.mark.parametrize(
    "raced_key", ["shape", "smpl:watermark:default", "smpl:epoch:shape"]
)
def test_concurrent_writer_is_not_overwritten_or_compensated(raced_key):
    server = fakeredis.FakeServer()
    client = fakeredis.FakeRedis(server=server)
    other = fakeredis.FakeRedis(server=server)
    adapter = RedisStoreAdapter(client)
    adapter.set("shape", {"sum": 1})
    original_pipeline = client.pipeline

    def racing_pipeline(*args, **kwargs):
        pipe = original_pipeline(*args, **kwargs)
        original_execute = pipe.execute

        def execute(*args, **kwargs):
            other.set(raced_key, json.dumps("concurrent-generation"))
            return original_execute(*args, **kwargs)

        pipe.execute = execute
        return pipe

    with patch.object(client, "pipeline", side_effect=racing_pipeline):
        with pytest.raises(StoreApplicationError):
            adapter.apply_certified_decision(
                "shape", repair(), repaired_value={"sum": 2}
            )
    assert json.loads(other.get(raced_key)) == "concurrent-generation"
    assert other.get("smpl:cert:shape:event-1") is None
    if raced_key != "shape":
        assert adapter.get("shape") == {"sum": 1}


def test_transaction_preflight_failure_never_changes_cache():
    client = fakeredis.FakeRedis()
    adapter = RedisStoreAdapter(client)
    adapter.set("shape", {"sum": 1})
    client.set(
        "smpl:cert:shape:event-1",
        json.dumps({"decision": "invalidate", "reason": "other"}),
    )
    before = {key: client.get(key) for key in client.keys()}
    with pytest.raises(StoreApplicationError):
        adapter.apply_certified_decision("shape", repair(), repaired_value={"sum": 2})
    assert {key: client.get(key) for key in client.keys()} == before


def test_metadata_namespace_cannot_be_used_as_cache_key():
    client = fakeredis.FakeRedis()
    with pytest.raises(StoreApplicationError, match="reserved metadata"):
        RedisStoreAdapter(client).apply_certified_decision(
            "smpl:watermark:default", repair(), repaired_value={"sum": 2}
        )
    assert client.keys() == []


@pytest.mark.parametrize("corrupt", ["corrupt", 1.5, True, None, -1, {}, []])
def test_corrupt_epoch_metadata_refuses_publication(corrupt):
    client = fakeredis.FakeRedis()
    adapter = RedisStoreAdapter(client)
    adapter.set("shape", {"sum": 1})
    client.set("smpl:epoch:shape", json.dumps(corrupt))
    decision = repair()
    object.__setattr__(decision, "epoch", 2)
    with pytest.raises(StoreApplicationError, match="invalid stored epoch"):
        adapter.apply_certified_decision("shape", decision, repaired_value={"sum": 2})
    assert adapter.get("shape") == {"sum": 1}
    assert client.get("smpl:cert:shape:event-1") is None


@pytest.mark.parametrize("epoch", [-1, 1.5, True, "2"])
@pytest.mark.parametrize(
    "factory",
    [
        InMemoryStoreAdapter,
        RedisStoreAdapter,
        lambda: RedisStoreAdapter(fakeredis.FakeRedis()),
    ],
)
def test_invalid_requested_epoch_cannot_publish(factory, epoch):
    adapter = factory()
    adapter.set("shape", {"sum": 1})
    decision = repair()
    object.__setattr__(decision, "epoch", epoch)
    with pytest.raises(StoreApplicationError, match="nonnegative integer"):
        adapter.apply_certified_decision("shape", decision, repaired_value={"sum": 2})
    assert adapter.get("shape") == {"sum": 1}


@pytest.mark.parametrize(
    "factory",
    [
        InMemoryStoreAdapter,
        RedisStoreAdapter,
        lambda: RedisStoreAdapter(fakeredis.FakeRedis()),
    ],
)
def test_old_receipt_replay_cannot_revive_an_old_generation(factory):
    adapter = factory()
    first = repair("first", "0/10")
    adapter.apply_certified_decision("shape", first, repaired_value={"sum": 1})
    adapter.apply_certified_decision(
        "shape", repair("second", "0/20"), repaired_value={"sum": 2}
    )
    adapter.apply_certified_decision("shape", first, repaired_value={"sum": 1})
    assert adapter.get("shape") == {"sum": 2}
    assert adapter.get_watermark() == "0/20"


def test_concurrent_watermark_advance_cannot_regress():
    server = fakeredis.FakeServer()
    client = fakeredis.FakeRedis(server=server)
    other = fakeredis.FakeRedis(server=server)
    original = client.pipeline

    def racing_pipeline():
        pipe = original()
        execute = pipe.execute

        def raced_execute():
            other.set("smpl:watermark:orders", json.dumps("0/30"))
            return execute()

        pipe.execute = raced_execute
        return pipe

    with patch.object(client, "pipeline", side_effect=racing_pipeline):
        with pytest.raises(StoreApplicationError):
            RedisStoreAdapter(client).set_watermark("0/20", "orders")
    assert RedisStoreAdapter(other).get_watermark("orders") == "0/30"


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
@pytest.mark.parametrize("failure", ["BEGIN", "COMMIT"])
def test_failed_snapshot_boundary_is_not_suppressed(backend, failure):
    class Connection:
        in_transaction = False

        def execute(self, sql):
            if sql.startswith(failure):
                raise RuntimeError("injected boundary failure")

    substrate = ColdRebuildSubstrate(connection=Connection(), backend=backend)
    with pytest.raises(RuntimeError, match="injected boundary"):
        with substrate.consistent_snapshot():
            pass


def test_foreign_stream_checkpoint_cannot_change_identity():
    shape = parse_sql("SELECT SUM(amount) FROM orders").shape
    proc = WalStreamProcessor(shape=shape, stream_id="tenant-a")
    with pytest.raises(ValueError, match="stream identity"):
        proc.restore_checkpoint({"stream_id": "tenant-b", "watermark_lsn": "0/10"})
    assert proc.stream_id == "tenant-a"
    assert proc.watermark_lsn is None


def test_wrong_cache_type_checkpoint_is_refused():
    proc = WalStreamProcessor(shape=parse_sql("SELECT SUM(amount) FROM orders").shape)
    target = AggregateCache()
    with pytest.raises(ValueError, match="cache type"):
        proc.restore_checkpoint({"cache_state": {"type": "JoinAuxState"}}, target)
    assert target.values == {}


def test_malformed_checkpoint_never_partially_publishes():
    shape = parse_sql("SELECT SUM(amount) FROM orders").shape
    proc = WalStreamProcessor(shape=shape)
    target = AggregateCache(values={None: Decimal(7)})
    before = deepcopy(target.__dict__)
    state = proc.checkpoint_state(target)
    state["watermark_lsn"] = "0/10"
    state["cache_state"]["_group_state"] = [
        {"k": {"t": "null", "v": None}, "s": "broken", "nnc": 1, "rc": 1}
    ]
    with pytest.raises(Exception):
        proc.restore_checkpoint(state, target)
    assert target.__dict__ == before
    assert proc.watermark_lsn is None


def test_nested_codec_uses_typed_keys_and_values():
    value = {1: {"amount": Decimal("1.0000000000000000001")}, "1": [None, (2, "x")]}
    assert (
        _decode_typed_item(json.loads(json.dumps(_encode_typed_item(value)))) == value
    )


def test_unknown_wire_type_is_refused_not_stringified():
    with pytest.raises(TypeError, match="Unsupported cache wire type"):
        _encode_typed_item(object())


def test_null_group_checkpoint_roundtrip_keeps_distinct_keys():
    shape = parse_sql("SELECT region, SUM(amount) FROM orders GROUP BY region").shape
    proc = WalStreamProcessor(shape=shape)
    source = AggregateCache(values={None: Decimal(7), "NULL": Decimal(9)})
    state = json.loads(json.dumps(proc.checkpoint_state(source)))
    target = AggregateCache()
    proc.restore_checkpoint(state, target)
    assert target.values == {NULL_GROUP_KEY: Decimal(7), "NULL": Decimal(9)}
    assert next(k for k in target.values if k != "NULL") is NULL_GROUP_KEY
