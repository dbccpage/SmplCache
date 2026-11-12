# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Float and affinity refusals are named outcomes, never uncaught exceptions.

- Float TopK and float COUNT(DISTINCT) rebuilds reach UNSUPPORTED with an
  ``uncacheable_reason`` instead of raising ``TypeError`` out of
  ``process_or_rebuild`` and ``RegisteredShapesRegistry.process_write_event``.
- An external SQLite ``TEXT`` amount, or an all-NULL ``REAL`` amount, is
  refused as source evidence rather than crashing or certifying a sum.
- ``FloatKey`` has an exact wire form (``float.hex``); non-finite and
  non-canonical forms are refused.
- ``SortedMultisetExtremumCache.uncacheable_reason`` survives unrelated
  events and checkpoints, and a clean rebuild clears it.
"""

import sqlite3
from decimal import Decimal

import pytest

from smplcache import (
    AggregateCache,
    DecisionKind,
    FloatKey,
    FloatNotExact,
    InMemoryStoreAdapter,
    QueryShape,
    RegisteredShapesRegistry,
    SortedMultisetExtremumCache,
    SourceTypeRefused,
    TopKCache,
    WalStreamProcessor,
    WriteEvent,
    parse_sql,
)
from smplcache.production import ProductionError, decode, encode
from smplcache.substrate import ColdRebuildSubstrate

TOPK_SQL = "SELECT id, score FROM scores ORDER BY score DESC, id ASC LIMIT 2"
DISTINCT_SQL = "SELECT COUNT(DISTINCT score) FROM scores"
SUM = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")


def _scores_substrate(values):
    conn = sqlite3.connect(":memory:")
    # Untyped: a typed column of an unseeded table is PR #55's
    # unknown_source_provenance; the stored floats are the refusal here.
    conn.execute("CREATE TABLE scores(id, score)")
    conn.executemany(
        "INSERT INTO scores VALUES (?, ?)", [(i + 1, v) for i, v in enumerate(values)]
    )
    conn.commit()
    return ColdRebuildSubstrate(connection=conn)


def _shape(sql):
    parsed = parse_sql(sql, unique_key=("id",), topk_buffer=2)
    assert parsed.is_supported, parsed.reason
    return parsed.shape


def _empty_cache(shape):
    return TopKCache(shape) if shape.topk is not None else AggregateCache(shape)


def _event():
    return WriteEvent("scores", new={"id": 9, "score": Decimal("1")}, event_id="e1")


@pytest.mark.parametrize("sql", [TOPK_SQL, DISTINCT_SQL])
def test_float_topk_and_distinct_are_unsupported_not_a_crash(sql):
    sub = _scores_substrate([0.5, 1.5, 2.5])
    shape = _shape(sql)
    cache = _empty_cache(shape)
    decision, cache, rebuilt = sub.process_or_rebuild(
        shape, cache, _event(), pk_col="id"
    )
    assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
    assert decision.reason == "uncacheable_float_aggregate"
    if isinstance(cache, AggregateCache):
        assert cache.uncacheable_reason == "float_not_exact"
    else:
        assert cache.is_invalidated


@pytest.mark.parametrize("sql", [TOPK_SQL, DISTINCT_SQL])
def test_float_topk_and_distinct_registry_does_not_raise(sql):
    sub = _scores_substrate([0.5, 1.5, 2.5])
    shape = _shape(sql)
    store = InMemoryStoreAdapter()
    registry = RegisteredShapesRegistry(store)
    registry.register_shape(shape, runtime_state=_empty_cache(shape), substrate=sub)
    results = registry.process_write_event(_event())
    assert len(results) == 1
    assert results[0]["decision"] in ("invalidate", "unsupported")


def _external_amounts(declared, rows):
    conn = sqlite3.connect(":memory:")
    conn.execute(f"CREATE TABLE amounts(id INT, amount {declared})")
    conn.executemany("INSERT INTO amounts VALUES (?, ?)", rows)
    conn.commit()
    return ColdRebuildSubstrate(connection=conn)


@pytest.mark.parametrize(
    "text, reason",
    [
        ("abc", "invalid_evidence_type"),
        # PR #62: numeric-looking text in an unseeded TEXT column may have
        # been written as a number, so its provenance is unknown.
        ("0.1", "unknown_source_provenance"),
    ],
)
def test_external_text_amount_is_source_type_refused_not_plain_type_error(text, reason):
    sub = _external_amounts("TEXT", [(1, text)])
    with pytest.raises(SourceTypeRefused) as info:
        sub.query_group_state(SUM)
    assert info.value.reason == reason
    cache = AggregateCache(SUM)
    event = WriteEvent("amounts", new={"id": 9, "amount": Decimal(1)}, event_id="e1")
    decision, cache, rebuilt = sub.process_or_rebuild(SUM, cache, event, pk_col="id")
    assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
    assert cache.uncacheable_reason == reason


def test_external_all_null_real_amount_refuses_real_affinity():
    sub = _external_amounts("REAL", [(1, None), (2, None)])
    # A typed column of an unseeded table: PR #55's reason wins.
    with pytest.raises(SourceTypeRefused) as info:
        sub.query_group_state(SUM)
    assert info.value.reason == "unknown_source_provenance"
    cache = AggregateCache(SUM)
    event = WriteEvent("amounts", new={"id": 9, "amount": Decimal(1)}, event_id="e1")
    decision, cache, rebuilt = sub.process_or_rebuild(SUM, cache, event, pk_col="id")
    assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
    assert cache.uncacheable_reason == "unknown_source_provenance"


def test_integer_and_numeric_external_columns_still_sum_exactly():
    # Adapter-seeded, the same data: an unseeded INTEGER column is PR #55's
    # unknown_source_provenance.
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "amounts", [{"id": 1, "amount": None}, {"id": 2, "amount": 5}]
    )
    assert sub.query_group_state(SUM) == {(): (Decimal(5), 1, 2)}
    with pytest.raises(SourceTypeRefused) as info:
        _external_amounts("INTEGER", [(1, None), (2, 5)]).query_group_state(SUM)
    assert info.value.reason == "unknown_source_provenance"


@pytest.mark.parametrize(
    "value",
    [0.5, 0.1, 0.0, -0.0, 5e-324, 1.7976931348623157e308, -2.5],
)
def test_float_key_wire_round_trips_exactly(value):
    blob = encode({FloatKey(value): Decimal(1)})
    ((key, amount),) = decode(blob).items()
    assert isinstance(key, FloatKey) and amount == Decimal(1)
    assert key == FloatKey(value)
    # Bit-exact, except that the one key 0.0 == -0.0 has one spelling.
    assert key.value.hex() == (value.hex() if value else "0x0.0p+0")
    assert encode(decode(blob)) == blob


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_float_key_wire_refuses_non_finite(value):
    with pytest.raises(ProductionError, match="nonfinite_float_key"):
        encode({FloatKey(value): Decimal(1)})


@pytest.mark.parametrize(
    "payload",
    ['"1.0"', '"0x1.0p+0"', '"nan"', '"inf"', "0.5", '"0x1.8p-1 "', '"0X1.0P+0"'],
)
def test_float_key_wire_decode_refuses_non_canonical(payload):
    blob = '["dict",[[["float_key",%s],["decimal","1"]]]]' % payload
    with pytest.raises(ProductionError):
        decode(blob)


def _refused_extremum():
    shape = QueryShape(relation="amounts", agg_fn="max", agg_col="amount")
    cache = SortedMultisetExtremumCache(shape)
    cache.uncacheable_reason = "float_not_exact"
    cache.is_invalidated = True
    return shape, cache


def test_refused_extremum_never_preserves_an_unrelated_event():
    _, cache = _refused_extremum()
    decision = cache.process(WriteEvent("other", new={"id": 1}, event_id="e1"))
    assert decision.kind == DecisionKind.INVALIDATE
    assert decision.reason == "float_not_exact"
    assert cache.values == {}


def test_refused_extremum_reason_survives_checkpoint_round_trip():
    shape, cache = _refused_extremum()
    processor = WalStreamProcessor(shape)
    state = processor.checkpoint_state(cache)
    assert state["cache_state"]["uncacheable_reason"] == "float_not_exact"
    target = SortedMultisetExtremumCache(shape)
    processor.restore_checkpoint(state, target)
    assert target.uncacheable_reason == "float_not_exact"
    clean = SortedMultisetExtremumCache.from_rows(shape, [{"id": 1, "amount": 7}])
    restored = SortedMultisetExtremumCache(shape)
    processor.restore_checkpoint(processor.checkpoint_state(clean), restored)
    assert restored.uncacheable_reason is None


def test_clean_extremum_rebuild_clears_the_reason():
    shape, cache = _refused_extremum()
    cache.rebuild([{"id": 1, "amount": 7}])
    assert cache.uncacheable_reason is None
    assert cache.values == {"extremum": 7}
