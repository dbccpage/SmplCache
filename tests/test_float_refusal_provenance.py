# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Refusals hold against replaced relations, failed rebuilds and replays.

- What the adapter remembers about a seeded table (decimal columns read
  through SMPL_DEC_SUM, the blank-type exemption) holds only while the name
  still resolves to the table the adapter made: a view or table put in its
  place behind the adapter is refused, on every rebuild path.
- A SUM/AVG column missing from an external relation is refused by name.
- A failed extremum ``rebuild(rows)`` leaves no partial window to repair.
- No wire writes or reads a non-finite ``FloatKey``.
- A duplicate replay still reports that a refused shape cannot serve.
"""

import json
import sqlite3
from decimal import Decimal

import pytest

from smplcache import (
    AggregateCache,
    FloatKey,
    InMemoryStoreAdapter,
    QueryShape,
    RegisteredShapesRegistry,
    SortedMultisetExtremumCache,
    SourceTypeRefused,
    TopKCache,
    WriteEvent,
    parse_sql,
)
from smplcache.production import ProductionError, decode, encode
from smplcache.smplcache import DecisionKind
from smplcache.store_adapter import (
    RedisStoreAdapter,
    _decode_typed_item,
    _encode_typed_item,
)
from smplcache.substrate import HAS_DUCKDB, ColdRebuildSubstrate

SUM = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
MAX = QueryShape(relation="amounts", agg_fn="max", agg_col="amount")
duckdb_only = pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")


def _event(event_id, amount=Decimal(1), row_id=9, lsn=None):
    return WriteEvent(
        "amounts",
        new={"id": row_id, "amount": amount},
        event_id=event_id,
        boundary_clock=lsn,
    )


# --- 1. a seeded relation replaced behind the adapter ---------------------


def _seeded_then_replaced(*replacement, backend="sqlite"):
    sub = ColdRebuildSubstrate(backend=backend)
    # The REAL base exists before the seed, so the replacement below is pure
    # DDL: no row changes for the write audit to notice.
    sub.conn.execute("CREATE TABLE base(a DOUBLE)")
    sub.conn.execute("INSERT INTO base VALUES (0.1)")
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    assert sub.query_group_state(SUM) == {(): (Decimal("0.5"), 1, 1)}
    for statement in replacement:
        sub.conn.execute(statement)
    return sub


_VIEW = "CREATE VIEW amounts AS SELECT 1 AS id, a + 0 AS amount FROM base"


# PR #55's write audit revokes a replaced seeded table first, and its
# decimal columns then count as float evidence: float_not_exact for every
# replacement (before the merge: unverified_column_type for the exact-looking
# ones).
@pytest.mark.parametrize(
    "replacement, reason",
    [
        # The owner's reproduction: a computed float view, blank declared type.
        (("DROP TABLE amounts", _VIEW), "float_not_exact"),
        # An exact-looking view: nothing verifies it either.
        (
            (
                "DROP TABLE amounts",
                "CREATE VIEW amounts AS SELECT 1 AS id, 7 AS amount",
            ),
            "float_not_exact",
        ),
        # A temp view shadows the seeded table without touching it.
        (
            ("CREATE TEMP VIEW amounts AS SELECT 1 AS id, 7 AS amount",),
            "float_not_exact",
        ),
        # The same columns re-created by other DDL. (Identical DDL text with no
        # row write is an empty table of the adapter's types; on SQLite a row
        # write is caught by the write audit. DuckDB has no write audit.)
        (
            (
                "DROP TABLE amounts",
                "CREATE TABLE amounts(id INTEGER, amount NUMERIC)",
            ),
            "float_not_exact",
        ),
    ],
)
def test_seeded_table_replaced_behind_the_adapter_is_refused(replacement, reason):
    sub = _seeded_then_replaced(*replacement)
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    assert raised.value.reason == reason

    cache = AggregateCache(SUM)
    decision, cache, rebuilt = sub.process_or_rebuild(SUM, cache, _event("e1"))
    assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
    assert cache.uncacheable_reason == reason and cache.values == {}

    ext = SortedMultisetExtremumCache(MAX)
    with pytest.raises(SourceTypeRefused):
        sub.rebuild_extremum_cache(ext)
    assert ext.values == {} and ext.is_invalidated

    store = InMemoryStoreAdapter()
    registry = RegisteredShapesRegistry(store)
    registry.register_shape(SUM, runtime_state=AggregateCache(SUM), substrate=sub)
    (result,) = registry.process_write_event(_event("e2"))
    assert result["rebuild_decision"] == "unsupported"
    assert result["uncacheable_reason"] == reason
    assert store.get(SUM.name) is None


def test_adapter_ddl_on_a_replaced_table_does_not_make_it_the_adapters():
    sub = _seeded_then_replaced(
        "DROP TABLE amounts",
        "CREATE TABLE amounts(id INTEGER, amount NUMERIC)",
    )
    # The adapter's own ALTER (a new column) runs on the foreign table.
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "amount": Decimal(1), "note": "x"}),
        pk_col="id",
    )
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    assert raised.value.reason == "float_not_exact"


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_adapter_promotions_keep_the_table_the_adapters(backend):
    if backend == "duckdb" and not HAS_DUCKDB:
        pytest.skip("duckdb not installed")
    sub = ColdRebuildSubstrate(backend=backend)
    try:
        sub.create_and_seed_table("amounts", [{"id": 1, "amount": None}])
        # A NULL placeholder given a type, then a new column: adapter DDL.
        sub.apply_write_event(
            WriteEvent("amounts", new={"id": 2, "amount": Decimal("0.5")}), pk_col="id"
        )
        sub.apply_write_event(
            WriteEvent("amounts", new={"id": 3, "amount": Decimal(1), "note": "n"}),
            pk_col="id",
        )
        assert sub.query_group_state(SUM) == {(): (Decimal("1.5"), 2, 3)}
    finally:
        sub.close()


@duckdb_only
def test_duckdb_seeded_table_replaced_by_a_view_is_refused():
    sub = _seeded_then_replaced(
        "DROP TABLE amounts",
        "CREATE VIEW amounts AS SELECT 1 AS id, CAST(7 AS DECIMAL(38, 10)) AS amount",
        backend="duckdb",
    )
    try:
        with pytest.raises(SourceTypeRefused) as raised:
            sub.query_group_state(SUM)
        assert raised.value.reason == "float_not_exact"
    finally:
        sub.close()


# --- 3. a missing SUM/AVG column -----------------------------------------


@pytest.mark.parametrize(
    "rows", [(), ("INSERT INTO amounts VALUES (1)",)], ids=["empty", "rows"]
)
def test_sum_over_a_column_missing_from_an_external_relation_is_refused(rows):
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE amounts(id INTEGER)")
    for statement in rows:
        conn.execute(statement)
    conn.commit()
    sub = ColdRebuildSubstrate(connection=conn)
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    assert raised.value.reason == "unverified_column_type"
    cache = AggregateCache(SUM)
    decision, cache, rebuilt = sub.process_or_rebuild(SUM, cache, _event("e1"))
    assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
    assert cache.uncacheable_reason == "unverified_column_type"


def test_sum_over_a_column_the_adapter_has_not_seen_yet_is_still_empty():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1}])
    assert sub.query_group_state(SUM) == {(): (Decimal(0), 0, 1)}


# --- 2. a failed extremum rebuild is all or nothing -----------------------


@pytest.mark.parametrize(
    "bad, reason",
    [(1.5, "float_not_exact"), (b"\x01", "invalid_evidence_type")],
    ids=["float", "blob"],
)
@pytest.mark.parametrize("seeded", [False, True], ids=["fresh", "seeded"])
def test_failed_extremum_rebuild_leaves_nothing_to_repair(bad, reason, seeded):
    cache = SortedMultisetExtremumCache(MAX)
    if seeded:
        cache.rebuild([{"id": 1, "amount": 3}])
        assert cache.values == {"extremum": Decimal(3)}
    with pytest.raises(SourceTypeRefused) as raised:
        cache.rebuild([{"id": 1, "amount": 5}, {"id": 2, "amount": bad}])
    assert raised.value.reason == reason
    assert cache.values == {} and cache._windows == {} and cache._group_counts == {}
    assert cache.is_invalidated and not cache._from_rows
    assert cache.uncacheable_reason == reason

    for n, amount in enumerate((7, 2), start=3):
        decision = cache.process(_event(f"e{n}", amount, row_id=n))
        assert decision.kind not in (DecisionKind.PRESERVE, DecisionKind.REPAIR)
        assert cache.values == {}

    cache.rebuild([{"id": 1, "amount": 5}])
    assert cache.uncacheable_reason is None and not cache.is_invalidated
    assert cache.process(_event("e9", 7)).kind == DecisionKind.REPAIR
    assert cache.values == {"extremum": Decimal(7)}


# --- 4. non-finite float keys on the store wire ---------------------------


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_store_wire_refuses_a_nonfinite_float_key(value):
    with pytest.raises(ValueError, match="nonfinite_float_key"):
        _encode_typed_item(FloatKey(value))
    with pytest.raises(ValueError):
        _decode_typed_item({"t": "float_key", "v": value})
    with pytest.raises(ProductionError, match="nonfinite_float_key"):
        encode({(FloatKey(value),): 1})

    store = RedisStoreAdapter()
    with pytest.raises(ValueError):
        store.set("k", {(FloatKey(value),): Decimal(1)})
    assert store._mock_memory.get("k") is None
    # A non-finite key already persisted is refused when it is read.
    store._mock_memory["k"] = json.dumps(
        {"__v": 1, "entries": [{"k": {"t": "float_key", "v": value}, "v": 1}]}
    )
    with pytest.raises(ValueError):
        store.get("k")


def test_store_wire_still_round_trips_finite_values():
    store = RedisStoreAdapter()
    values = {
        (FloatKey(-0.0),): Decimal("0.10"),
        (FloatKey(1.5), "a"): 2,
        "plain": [1, "x", None],
    }
    store.set("k", values)
    assert store.get("k") == {
        (FloatKey(0.0),): Decimal("0.10"),
        (FloatKey(1.5), "a"): 2,
        "plain": [1, "x", None],
    }
    assert "NaN" not in store._mock_memory["k"]
    assert decode(encode({(FloatKey(2.5),): 1})) == {(FloatKey(2.5),): 1}
    with pytest.raises(ValueError):
        _decode_typed_item({"t": "float_key", "v": "1.5"})


# --- 5. a duplicate replay reports the shape's eligibility ----------------


def _refused_sum_registry():
    conn = sqlite3.connect(":memory:")
    # Untyped: a typed column of an unseeded table is PR #55's
    # unknown_source_provenance; the stored float is the refusal here.
    conn.execute("CREATE TABLE amounts(id, amount)")
    conn.execute("INSERT INTO amounts VALUES (1, 0.5)")
    conn.commit()
    sub = ColdRebuildSubstrate(connection=conn)
    cache = AggregateCache(SUM)
    store = InMemoryStoreAdapter()
    registry = RegisteredShapesRegistry(store)
    registry.register_shape(SUM, runtime_state=cache, substrate=sub)
    return registry, sub, cache, store


_REFUSED = {
    "rebuild_decision": "unsupported",
    "rebuild_reason": "uncacheable_float_aggregate",
    "uncacheable_reason": "float_not_exact",
}


def _refusal(result):
    return {k: result[k] for k in _REFUSED if k in result}


@pytest.mark.parametrize("by", ["lsn", "event_id"])
def test_duplicate_replay_of_a_refused_rebuild_reports_the_refusal(by):
    registry, sub, cache, store = _refused_sum_registry()
    lsn = "0/16B3748" if by == "lsn" else None
    event = _event("wal_0/16B3748_0" if by == "lsn" else "e1", lsn=lsn)
    (first,) = registry.process_write_event(event)
    assert _refusal(first) == _REFUSED
    counts = dict(registry.decision_counts)

    (replay,) = registry.process_write_event(event)
    assert replay["reason"] == "duplicate_lsn_skipped"
    assert _refusal(replay) == _REFUSED
    assert registry.decision_counts == counts and store.get(SUM.name) is None

    # Once a clean rebuild makes the shape cacheable, a replay says so too.
    sub.conn.execute("DROP TABLE amounts")
    sub.conn.execute("CREATE TABLE amounts(id, amount)")
    sub.conn.execute("INSERT INTO amounts VALUES (1, 2)")
    sub.conn.commit()
    later = _event(
        "wal_0/16B3750_0" if by == "lsn" else "e2",
        row_id=10,
        lsn="0/16B3750" if by == "lsn" else None,
    )
    (clean,) = registry.process_write_event(later)
    assert _refusal(clean) == {} and cache.uncacheable_reason is None
    (replay,) = registry.process_write_event(later)
    assert replay["reason"] == "duplicate_lsn_skipped"
    assert _refusal(replay) == {}


def test_duplicate_replay_of_a_refused_topk_rebuild_reports_the_refusal():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE scores(id, score)")
    conn.execute("INSERT INTO scores VALUES (1, 0.5)")
    conn.commit()
    sub = ColdRebuildSubstrate(connection=conn)
    shape = parse_sql(
        "SELECT id, score FROM scores ORDER BY score DESC, id ASC LIMIT 2",
        unique_key=("id",),
        topk_buffer=2,
    ).shape
    registry = RegisteredShapesRegistry(InMemoryStoreAdapter())
    registry.register_shape(shape, runtime_state=TopKCache(shape), substrate=sub)
    event = WriteEvent("scores", new={"id": 9, "score": Decimal(1)}, event_id="e1")
    (first,) = registry.process_write_event(event)
    (replay,) = registry.process_write_event(event)
    assert replay["reason"] == "duplicate_lsn_skipped"
    assert _refusal(replay) == _refusal(first) == _REFUSED


def test_duplicate_replay_of_a_cacheable_shape_carries_no_refusal():
    registry = RegisteredShapesRegistry(InMemoryStoreAdapter())
    registry.register_shape(SUM, runtime_state=AggregateCache.from_rows(SUM, []))
    event = _event("e1")
    (first,) = registry.process_write_event(event)
    (replay,) = registry.process_write_event(event)
    assert first["decision"] == "repair"
    assert replay["reason"] == "duplicate_lsn_skipped"
    assert _refusal(first) == _refusal(replay) == {}
