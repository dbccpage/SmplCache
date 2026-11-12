# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Edges of the float/affinity refusals and the refused-extremum lifecycle.

- Every SQLite REAL-affinity spelling (REAL, FLOAT, DOUBLE PRECISION, any
  letter case) is refused for an all-NULL external SUM column.
- A non-float value the stateful key profile cannot verify (a BLOB) is a
  named UNSUPPORTED outcome from ``process_or_rebuild``, not a plain crash.
- A refused extremum cache never REPAIRs either, the registry marks a refused
  extremum cache, and restoring a clean checkpoint clears an earlier mark.
"""

import sqlite3
from decimal import Decimal

import pytest

from smplcache import (
    DecisionKind,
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
from smplcache.substrate import ColdRebuildSubstrate

SUM = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
MAX = QueryShape(relation="amounts", agg_fn="max", agg_col="amount")


def _external(declared, rows):
    conn = sqlite3.connect(":memory:")
    conn.execute(f"CREATE TABLE amounts(id INT, amount {declared})")
    conn.executemany("INSERT INTO amounts VALUES (?, ?)", rows)
    conn.commit()
    return ColdRebuildSubstrate(connection=conn)


@pytest.mark.parametrize(
    "declared", ["REAL", "FLOAT", "DOUBLE", "DOUBLE PRECISION", "real", "Float8"]
)
def test_every_real_affinity_spelling_refuses_an_all_null_sum(declared):
    sub = _external(declared, [(1, None)])
    # A typed column of an unseeded table: PR #55's reason wins.
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    assert raised.value.reason == "unknown_source_provenance"


@pytest.mark.parametrize("declared", ["TEXT"])
def test_non_real_affinity_all_null_sum_is_still_certified(declared):
    sub = _external(declared, [(1, None)])
    assert sub.query_group_state(SUM) == {(): (Decimal(0), 0, 1)}


@pytest.mark.parametrize("declared", ["INTEGER", "NUMERIC", "POINT"])
def test_converting_affinity_all_null_sum_is_of_unknown_provenance(declared):
    # Certified before the merge. PR #55: INTEGER and NUMERIC affinity (POINT
    # is NUMERIC) convert what is written, so an unseeded one is refused.
    sub = _external(declared, [(1, None)])
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    assert raised.value.reason == "unknown_source_provenance"


def test_blob_topk_order_value_is_unsupported_source_type():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE scores(id INT, score BLOB)")
    conn.executemany(
        "INSERT INTO scores VALUES (?, ?)", [(1, b"\x01"), (2, b"\x02"), (3, b"\x03")]
    )
    conn.commit()
    sub = ColdRebuildSubstrate(connection=conn)
    parsed = parse_sql(
        "SELECT id, score FROM scores ORDER BY score DESC, id ASC LIMIT 2",
        unique_key=("id",),
        topk_buffer=2,
    )
    shape = parsed.shape
    event = WriteEvent("scores", new={"id": 9, "score": Decimal(1)}, event_id="e1")
    decision, cache, rebuilt = sub.process_or_rebuild(
        shape, TopKCache(shape), event, pk_col="id"
    )
    assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
    assert decision.reason == "uncacheable_source_type"
    assert cache.is_invalidated


def test_refused_extremum_never_repairs_a_same_relation_insert():
    cache = SortedMultisetExtremumCache.from_rows(MAX, [{"id": 1, "amount": 7}])
    cache.uncacheable_reason = "float_not_exact"
    decision = cache.process(
        WriteEvent("amounts", new={"id": 2, "amount": Decimal(3)}, event_id="e1")
    )
    assert decision.kind == DecisionKind.INVALIDATE
    assert decision.reason == "float_not_exact"
    assert cache.values == {} and cache.is_invalidated


def test_registry_marks_a_refused_extremum_cache():
    # Untyped, the same data: an unseeded REAL column is PR #55's
    # unknown_source_provenance; the stored float is the refusal here.
    sub = _external("", [(1, 0.5)])
    cache = SortedMultisetExtremumCache(MAX)
    registry = RegisteredShapesRegistry(InMemoryStoreAdapter())
    registry.register_shape(MAX, runtime_state=cache, substrate=sub)
    registry.process_write_event(
        WriteEvent("amounts", new={"id": 9, "amount": Decimal(1)}, event_id="e1")
    )
    assert cache.uncacheable_reason == "float_not_exact"
    assert cache.values == {} and cache.is_invalidated


def test_restoring_a_clean_checkpoint_clears_an_earlier_refusal():
    processor = WalStreamProcessor(MAX)
    clean = SortedMultisetExtremumCache.from_rows(MAX, [{"id": 1, "amount": 7}])
    target = SortedMultisetExtremumCache(MAX)
    target.uncacheable_reason = "float_not_exact"
    processor.restore_checkpoint(processor.checkpoint_state(clean), target)
    assert target.uncacheable_reason is None


def test_blob_stateful_key_is_a_named_refusal():
    from smplcache.stateful_spec import exact_value_key

    with pytest.raises(SourceTypeRefused) as info:
        exact_value_key(b"\x01")
    assert not isinstance(info.value, FloatNotExact)
    assert info.value.reason == "stateful_value_type_or_collation_unverified"
