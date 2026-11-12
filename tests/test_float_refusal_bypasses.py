# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Refusal bypasses found in review of the float/affinity refusals.

- A REAL-affinity SUM/AVG column is refused whatever it holds: all NULL under
  the shape's predicate, no matching rows, or after an adapter Decimal write.
- SQLite's affinity rules apply in order, so FLOATINT / CHARREAL / BLOBDOUBLE
  are not REAL columns.
- Predicate type mismatches and BLOB extremum values are named refusals from
  ``process_or_rebuild`` and the registry, not plain ``TypeError`` crashes.
- A float stateful key keeps a reason *code* on top-k and set decisions.
- A checkpoint cannot restore an empty refusal reason.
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
    SetCache,
    SortedMultisetExtremumCache,
    SourceTypeRefused,
    TopKCache,
    WalStreamProcessor,
    WriteEvent,
    parse_set_sql,
    parse_sql,
)
from smplcache.production import ProductionError, encode
from smplcache.substrate import ColdRebuildSubstrate

SUM = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
MAX = QueryShape(relation="amounts", agg_fn="max", agg_col="amount")


def _amounts(declared, rows):
    conn = sqlite3.connect(":memory:")
    conn.execute(f"CREATE TABLE amounts(id INT, region INT, amount {declared})")
    conn.executemany("INSERT INTO amounts VALUES (?, ?, ?)", rows)
    conn.commit()
    return ColdRebuildSubstrate(connection=conn)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT SUM(amount) FROM amounts WHERE region = 1",
        "SELECT AVG(amount) FROM amounts WHERE region = 1",
        "SELECT SUM(amount) FROM amounts WHERE id > 5",
        "SELECT region, SUM(amount) FROM amounts GROUP BY region",
    ],
)
def test_real_sum_is_refused_when_the_predicate_rows_hold_no_float(sql):
    sub = _amounts("REAL", [(1, 1, None), (2, 2, 0.5)])
    shape = parse_sql(sql).shape
    # A typed column of an unseeded table: PR #55's reason wins.
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(shape)
    assert raised.value.reason == "unknown_source_provenance"
    decision, cache, rebuilt = sub.process_or_rebuild(
        shape,
        AggregateCache(shape),
        WriteEvent("amounts", new={"id": 3, "region": 1, "amount": None}),
    )
    assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
    assert decision.reason == "uncacheable_source_type"
    assert cache.values == {}
    assert cache.uncacheable_reason == "unknown_source_provenance"


def test_real_column_is_never_a_verified_decimal_column():
    sub = _amounts("REAL", [(1, 1, 0.1), (2, 1, 0.2)])
    # An adapter Decimal write does not make the pre-existing floats exact.
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 3, "region": 1, "amount": Decimal("0.5")}),
        pk_col="id",
    )
    # A typed column of an unseeded table: PR #55's reason wins.
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    assert raised.value.reason == "unknown_source_provenance"
    # Nor does emptying the column of values afterwards.
    sub.conn.execute("UPDATE amounts SET amount = NULL")
    sub.conn.commit()
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    assert raised.value.reason == "unknown_source_provenance"


@pytest.mark.parametrize("declared", ["CHARREAL", "BLOBDOUBLE"])
def test_sqlite_affinity_order_is_applied_before_real(declared):
    sub = _amounts(declared, [(1, 1, None)])
    assert sub.query_group_state(SUM) == {(): (Decimal(0), 0, 1)}


@pytest.mark.parametrize("declared", ["FLOATINT", "INT REAL"])
def test_sqlite_integer_affinity_before_real_is_refused_as_unknown(declared):
    # INTEGER affinity, not REAL: an unseeded INTEGER column is PR #55's
    # unknown_source_provenance, never a REAL column's float refusal.
    sub = _amounts(declared, [(1, 1, None)])
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    assert raised.value.reason == "unknown_source_provenance"


def _text_substrate():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t(id INT, v TEXT)")
    conn.execute("INSERT INTO t VALUES (1, 'abc')")
    conn.commit()
    return ColdRebuildSubstrate(connection=conn)


def test_predicate_type_mismatch_is_unsupported_not_a_type_error():
    sub = _text_substrate()
    shape = parse_sql("SELECT COUNT(*) FROM t WHERE v = 1").shape
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(shape)
    assert raised.value.reason == "incompatible_source_types"
    cache = AggregateCache(shape)
    decision, cache, rebuilt = sub.process_or_rebuild(
        shape, cache, WriteEvent("t", new={"id": 2, "v": "x"}, event_id="e1")
    )
    assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
    assert decision.reason == "uncacheable_source_type"
    assert cache.values == {}
    assert cache.uncacheable_reason == "incompatible_source_types"


def test_registry_refuses_a_predicate_type_mismatch_without_raising():
    sub = _text_substrate()
    shape = parse_sql("SELECT COUNT(*) FROM t WHERE v = 1").shape
    cache = AggregateCache(shape)
    registry = RegisteredShapesRegistry(InMemoryStoreAdapter())
    registry.register_shape(shape, runtime_state=cache, substrate=sub)
    registry.process_write_event(
        WriteEvent("t", new={"id": 2, "v": "x"}, event_id="e1")
    )
    assert cache.values == {}
    assert cache.uncacheable_reason == "incompatible_source_types"


def test_blob_extremum_value_is_unsupported_not_a_type_error():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE amounts(id INT, amount BLOB)")
    conn.execute("INSERT INTO amounts VALUES (1, x'01')")
    conn.commit()
    sub = ColdRebuildSubstrate(connection=conn)
    cache = SortedMultisetExtremumCache(MAX)
    decision, cache, rebuilt = sub.process_or_rebuild(
        MAX, cache, WriteEvent("amounts", new={"id": 2, "amount": 3}, event_id="e1")
    )
    assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
    assert decision.reason == "uncacheable_source_type"
    assert cache.values == {} and cache.is_invalidated
    assert cache.uncacheable_reason == "invalid_evidence_type"


def test_float_event_keeps_a_reason_code_on_topk_and_set_decisions():
    parsed = parse_sql(
        "SELECT id, score FROM scores ORDER BY score DESC, id ASC LIMIT 2",
        unique_key=("id",),
        topk_buffer=2,
    )
    topk = TopKCache.from_rows(
        parsed.shape, [{"id": i, "score": Decimal(i)} for i in (1, 2, 3)]
    )
    decision = topk.process(
        WriteEvent("scores", new={"id": 4, "score": 0.5}, event_id="e1")
    )
    assert decision.kind == DecisionKind.INVALIDATE
    assert decision.reason == "float_not_exact"

    setop = parse_set_sql("SELECT k FROM orders EXCEPT SELECT k FROM witnesses")
    cache = SetCache.from_tables(
        setop.shape, {"orders": [{"id": 1, "k": 2}], "witnesses": [{"id": 2, "k": 2}]}
    )
    decision = cache.process(
        WriteEvent("orders", new={"id": 3, "k": 0.5}, event_id="e2")
    )
    assert decision.kind == DecisionKind.INVALIDATE
    assert decision.reason == "float_not_exact"


def test_checkpoint_refuses_an_empty_uncacheable_reason():
    processor = WalStreamProcessor(MAX)
    clean = SortedMultisetExtremumCache.from_rows(MAX, [{"id": 1, "amount": 7}])
    state = processor.checkpoint_state(clean)
    state = {**state, "cache_state": {**state["cache_state"], "uncacheable_reason": ""}}
    with pytest.raises(ValueError, match="uncacheable reason"):
        processor.restore_checkpoint(state, SortedMultisetExtremumCache(MAX))


def test_non_float_float_key_is_invalid_not_nonfinite():
    with pytest.raises(ProductionError, match="^invalid_float_key$"):
        encode({FloatKey(1): Decimal(1)})
    with pytest.raises(ProductionError, match="^nonfinite_float_key$"):
        encode({FloatKey(float("inf")): Decimal(1)})


def test_blob_predicate_evidence_is_unsupported_not_a_type_error():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t(id INT, v BLOB)")
    conn.execute("INSERT INTO t VALUES (1, x'01')")
    conn.commit()
    sub = ColdRebuildSubstrate(connection=conn)
    shape = parse_sql("SELECT COUNT(*) FROM t WHERE v = 'x'").shape
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(shape)
    assert raised.value.reason == "invalid_evidence_type"
    cache = AggregateCache(shape)
    decision, cache, rebuilt = sub.process_or_rebuild(
        shape, cache, WriteEvent("t", new={"id": 2, "v": "y"}, event_id="e1")
    )
    assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
    assert decision.reason == "uncacheable_source_type"
    assert cache.uncacheable_reason == "invalid_evidence_type"
