# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Bounded top-k maintenance versus independent SQL on every stream step."""

from copy import deepcopy
from decimal import Decimal
from functools import lru_cache
import json

from hypothesis import given, settings, strategies as st
import pytest

from smplcache import (
    AggregateCache,
    DecisionKind,
    InMemoryStoreAdapter,
    RegisteredShapesRegistry,
    TopKCache,
    WalStreamProcessor,
    WriteEvent,
    parse_sql,
    certify_event,
)
from tests.oracle import execute_native_sqlite_oracle

ORDER_CASES = {
    "pg_asc": ("postgres", "score ASC, id ASC", "score ASC NULLS LAST, id ASC"),
    "pg_desc": ("postgres", "score DESC, id ASC", "score DESC NULLS FIRST, id ASC"),
    "pg_first": (
        "postgres",
        "score ASC NULLS FIRST, id DESC",
        "score ASC NULLS FIRST, id DESC",
    ),
    "pg_last": (
        "postgres",
        "score DESC NULLS LAST, id DESC",
        "score DESC NULLS LAST, id DESC",
    ),
    "tsql_asc": ("tsql", "score ASC, id ASC", "score ASC NULLS FIRST, id ASC"),
    "tsql_desc": ("tsql", "score DESC, id DESC", "score DESC NULLS LAST, id DESC"),
    "pg_text": (
        "postgres",
        "txt ASC, score DESC, id ASC",
        "txt ASC NULLS LAST, score DESC NULLS FIRST, id ASC",
    ),
    "tsql_text": (
        "tsql",
        "txt DESC, score ASC, id ASC",
        "txt DESC NULLS LAST, score ASC NULLS FIRST, id ASC",
    ),
}
COLS = {
    "id": "INTEGER PRIMARY KEY",
    "score": "INTEGER",
    "txt": "TEXT COLLATE BINARY",
    "active": "INTEGER",
}
ROW = st.fixed_dictionaries(
    {
        "score": st.one_of(st.none(), st.integers(-4, 4)),
        "txt": st.sampled_from([None, "", "A", "a", "b"]),
        "active": st.sampled_from([None, 0, 1]),
    }
)


@lru_cache(maxsize=None)
def top_shape(case="pg_asc", k=2, buffer=2):
    dialect, order, sqlite_order = ORDER_CASES[case]
    projection = "id, score, txt"
    where = "active = 1 OR active IS NULL"
    sql = f"SELECT {'TOP(' + str(k) + ') ' if dialect == 'tsql' else ''}{projection} FROM orders WHERE {where} ORDER BY {order}"
    if dialect != "tsql":
        sql += f" LIMIT {k}"
    parsed = parse_sql(
        sql,
        dialect=dialect,
        unique_key=("id",),
        topk_buffer=buffer,
        text_profile="ascii_binary",
        name="top_orders",
    )
    assert parsed.is_supported, (sql, parsed.reason)
    return (
        parsed.shape,
        f"SELECT {projection} FROM orders WHERE {where} ORDER BY {sqlite_order} LIMIT {k}",
    )


def top_oracle(rows, sql):
    return dict(enumerate(execute_native_sqlite_oracle(list(rows), sql, COLS)))


@pytest.mark.parametrize("case", ORDER_CASES)
def test_topk_native_null_order_and_tie_breaker(case):
    shape, sql = top_shape(case, k=4, buffer=1)
    rows = [
        dict(id=0, score=None, txt="a", active=1),
        dict(id=1, score=1, txt=None, active=1),
        dict(id=2, score=1, txt="A", active=1),
        dict(id=3, score=-1, txt="b", active=1),
        dict(id=4, score=None, txt="A", active=1),
    ]
    assert TopKCache.from_rows(shape, rows).values == top_oracle(rows, sql)


@pytest.mark.parametrize("case", ORDER_CASES)
@settings(max_examples=1000, deadline=None)
@given(
    initial=st.lists(ROW, max_size=9),
    stream=st.lists(
        st.tuples(st.sampled_from(["put", "delete"]), st.integers(0, 10), ROW),
        min_size=1,
        max_size=16,
    ),
    k=st.integers(1, 4),
    buffer=st.integers(0, 4),
    checkpoint=st.booleans(),
)
def test_topk_stream_oracle(case, initial, stream, k, buffer, checkpoint):
    shape, sql = top_shape(case, k, buffer)
    rows = {i: dict(r, id=i) for i, r in enumerate(initial)}
    cache = TopKCache.from_rows(shape, list(rows.values()))
    assert cache.values == top_oracle(rows.values(), sql)
    for index, (kind, pk, row) in enumerate(stream):
        old = rows.get(pk, {})
        if kind == "delete":
            if not old:
                continue
            new = {}
            del rows[pk]
        else:
            new = dict(row, id=pk)
            rows[pk] = new
        decision = cache.process(
            WriteEvent("orders", old=old, new=new, event_id=f"e{index}")
        )
        if decision.kind == DecisionKind.INVALIDATE:
            assert decision.reason == "topk_buffer_exhausted"
            assert cache.is_invalidated and not cache.values
            cache.rebuild(list(rows.values()))
        else:
            assert decision.kind in (DecisionKind.PRESERVE, DecisionKind.REPAIR)
        assert cache.values == top_oracle(rows.values(), sql)
        assert len(cache._rows) <= k + buffer
        if checkpoint and index % 3 == 0:
            processor = WalStreamProcessor(shape)
            state = json.loads(json.dumps(processor.checkpoint_state(cache)))
            fresh = TopKCache(shape)
            processor.restore_checkpoint(state, fresh)
            assert fresh.values == cache.values
            cache = fresh


def row(pk, score=None, txt="a", active=1):
    return dict(id=pk, score=pk if score is None else score, txt=txt, active=active)


def test_topk_frontier_cannot_be_refilled_from_below():
    shape, _ = top_shape(k=2, buffer=1)
    cache = TopKCache.from_rows(shape, [row(i) for i in range(1, 7)])
    assert cache.process(WriteEvent("orders", old=row(1))).kind == DecisionKind.REPAIR
    assert cache.process(WriteEvent("orders", new=row(9))).kind == DecisionKind.REPAIR
    decision = cache.process(WriteEvent("orders", old=row(2)))
    assert decision.kind == DecisionKind.INVALIDATE
    assert decision.reason == "topk_buffer_exhausted"
    assert (
        cache.process(WriteEvent("orders", new=row(0))).reason
        == "topk_state_invalidated"
    )


def test_topk_worse_update_cannot_reenter_gap_and_better_update_can():
    shape, _ = top_shape(k=2, buffer=0)
    cache = TopKCache.from_rows(shape, [row(i) for i in range(1, 5)])
    d = cache.process(WriteEvent("orders", old=row(1), new=row(1, score=9)))
    assert d.reason == "topk_buffer_exhausted"
    cache.rebuild([row(i) for i in range(1, 5)])
    d = cache.process(WriteEvent("orders", old=row(1), new=row(1, score=-1)))
    assert d.kind == DecisionKind.REPAIR and cache.values[0][1] == -1


def test_topk_projects_payload_changes_and_checks_old_images():
    shape, _ = top_shape()
    cache = TopKCache.from_rows(shape, [row(1)])
    assert (
        cache.process(WriteEvent("orders", old=row(1), new=row(1, txt="b"))).kind
        == DecisionKind.REPAIR
    )
    assert cache.values[0] == (1, 1, "b")
    d = cache.process(WriteEvent("orders", old=row(1), new=row(1, txt="c")))
    assert d.kind == DecisionKind.INVALIDATE and d.reason == "topk_old_image_disagrees"


def test_topk_order_alias_shadowing_refused_and_duplicate_projection_kept():
    for dialect, sql in (
        ("postgres", "SELECT score AS id FROM orders ORDER BY id LIMIT 2"),
        ("tsql", "SELECT TOP(2) score AS id FROM orders ORDER BY id"),
    ):
        result = parse_sql(sql, dialect=dialect, unique_key=("id",))
        assert (
            not result.is_supported
            and result.reason == "topk_projection_alias_not_admitted"
        )
    shape = parse_sql(
        "SELECT id, id FROM orders ORDER BY id LIMIT 2", unique_key=("id",)
    ).shape
    assert TopKCache.from_rows(shape, [{"id": 1}]).values == {0: (1, 1)}


def test_failed_topk_rebuild_drops_old_results():
    shape, _ = top_shape()
    cache = TopKCache.from_rows(shape, [row(1)])
    with pytest.raises(ValueError):
        cache.rebuild([row(1), row(1)])
    assert cache.is_invalidated and cache.values == {}


@pytest.mark.parametrize(
    "sql,kwargs",
    [
        ("SELECT id FROM orders ORDER BY score LIMIT 2", {}),
        ("SELECT id FROM orders ORDER BY score LIMIT 2", {"unique_key": ("id",)}),
        ("SELECT id FROM orders ORDER BY id LIMIT 0", {"unique_key": ("id",)}),
        ("SELECT id FROM orders ORDER BY id LIMIT 2 OFFSET 1", {"unique_key": ("id",)}),
        ("SELECT id FROM orders ORDER BY id + 1 LIMIT 2", {"unique_key": ("id",)}),
        ("SELECT id FROM orders ORDER BY id, id DESC LIMIT 2", {"unique_key": ("id",)}),
        ("SELECT COUNT(*) FROM orders ORDER BY id LIMIT 2", {"unique_key": ("id",)}),
        (
            "SELECT TOP(2) WITH TIES id FROM orders ORDER BY id",
            {"dialect": "tsql", "unique_key": ("id",)},
        ),
        (
            "SELECT TOP(2) PERCENT id FROM orders ORDER BY id",
            {"dialect": "tsql", "unique_key": ("id",)},
        ),
        (
            "SELECT TOP(2) id FROM orders ORDER BY id NULLS FIRST",
            {"dialect": "tsql", "unique_key": ("id",)},
        ),
        (
            "SELECT id FROM orders ORDER BY id LIMIT 2",
            {"dialect": "tsql", "unique_key": ("id",)},
        ),
    ],
)
def test_topk_rejected_neighbors(sql, kwargs):
    result = parse_sql(sql, **kwargs)
    assert not result.is_supported and result.reason


@pytest.mark.parametrize(
    "value", [True, 1.0, Decimal("NaN"), Decimal("Infinity"), "a ", "é"]
)
def test_topk_invalid_types_refuse_seed_and_invalidate_delta(value):
    shape, _ = top_shape()
    with pytest.raises((TypeError, ValueError)):
        TopKCache.from_rows(shape, [row(1, value)])
    cache = TopKCache.from_rows(shape, [])
    assert (
        cache.process(WriteEvent("orders", new=row(1, value))).kind
        == DecisionKind.INVALIDATE
    )
    assert not cache.values


def test_topk_unique_key_and_complete_evidence_required():
    shape, _ = top_shape()
    for rows in ([row(1), row(1)], [dict(row(1), id=None)], [{"id": 1}]):
        with pytest.raises(ValueError):
            TopKCache.from_rows(shape, rows)
    cache = TopKCache.from_rows(shape, [row(1)])
    assert (
        cache.process(WriteEvent("orders", old={"id": 1}, new=row(1, 3))).kind
        == DecisionKind.INVALIDATE
    )
    with pytest.raises(ValueError, match="topk_requires_auxiliary_state"):
        AggregateCache.from_rows(shape, [])
    assert (
        certify_event(shape, WriteEvent("orders", new=row(1))).kind
        == DecisionKind.UNSUPPORTED
    )


@pytest.mark.parametrize(
    "damage",
    ["missing", "identity", "negative", "frontier", "reverse", "total", "invalid"],
)
def test_topk_checkpoint_refuses_corruption_without_partial_restore(damage):
    shape, _ = top_shape(k=2, buffer=1)
    source = TopKCache.from_rows(shape, [row(i) for i in range(6)])
    processor = WalStreamProcessor(shape)
    state = processor.checkpoint_state(source)
    payload = state["cache_state"]
    if damage == "missing":
        state["cache_state"] = None
    elif damage == "identity":
        payload["identity"] = "foreign"
    elif damage == "negative":
        payload["total"] = -1
    elif damage == "frontier":
        from smplcache.store_adapter import _encode_typed_item

        payload["frontier"] = _encode_typed_item(None)
    elif damage == "reverse":
        from smplcache.store_adapter import _decode_typed_item, _encode_typed_item

        payload["rows"] = _encode_typed_item(
            list(reversed(_decode_typed_item(payload["rows"])))
        )
    elif damage == "total":
        payload["total"] = True
    else:
        payload["is_invalidated"] = True
    target = TopKCache.from_rows(shape, [row(99)])
    before = deepcopy(target.checkpoint_state())
    with pytest.raises((ValueError, TypeError, KeyError)):
        processor.restore_checkpoint(state, target)
    assert target.checkpoint_state() == before


def test_topk_registry_receipt_and_duplicate_delivery():
    shape, _ = top_shape()
    store = InMemoryStoreAdapter()
    registry = RegisteredShapesRegistry(store)
    cache = TopKCache.from_rows(shape, [row(1), row(2)])
    registry.register_shape(shape, runtime_state=cache)
    event = WriteEvent("orders", new=row(0), event_id="top_insert")
    registry.process_write_event(event)
    expected = {0: (0, 0, "a"), 1: (1, 1, "a")}
    assert store.get(shape.name) == expected
    registry.process_write_event(event)
    assert store.get(shape.name) == expected


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_topk_substrate_exhaustion_rebuild_and_next_delta(backend):
    from smplcache import ColdRebuildSubstrate

    shape, sql = top_shape(k=2, buffer=0)
    rows = [row(i) for i in range(4)]
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table("orders", rows, pk_col="id")
        cache = substrate.rebuild_topk_cache(TopKCache(shape))
        d, cache, rebuilt = substrate.process_or_rebuild(
            shape,
            cache,
            WriteEvent("orders", old=rows[0], event_id="delete"),
            apply_to_substrate=True,
            pk_col="id",
        )
        assert d.reason == "topk_buffer_exhausted" and rebuilt
        assert cache.values == top_oracle(rows[1:], sql)
        d, cache, rebuilt = substrate.process_or_rebuild(
            shape,
            cache,
            WriteEvent("orders", new=row(-1), event_id="insert"),
            apply_to_substrate=True,
            pk_col="id",
        )
        assert d.kind == DecisionKind.REPAIR and not rebuilt
        assert cache.values == top_oracle([*rows[1:], row(-1)], sql)
    finally:
        substrate.close()


def test_topk_wal_transaction_rollback_commit_and_recovery():
    shape, _ = top_shape()
    cache = TopKCache.from_rows(shape, [row(2)])
    processor = WalStreamProcessor(shape)
    for tx, start, terminal in (("tx1", 16, "ROLLBACK"), ("tx2", 32, "COMMIT")):
        _, cache = processor.ingest(
            {"status": "BEGIN", "id": tx, "lsn": f"0/{start:X}"}, cache
        )
        _, cache = processor.ingest(
            {
                "op": "c",
                "tx_id": tx,
                "lsn": f"0/{start+1:X}",
                "source": {"table": "orders", "txId": tx, "lsn": f"0/{start+1:X}"},
                "before": None,
                "after": row(1),
            },
            cache,
        )
        assert cache.values == {0: (2, 2, "a")}
        decisions, cache = processor.ingest(
            {"status": terminal, "id": tx, "lsn": f"0/{start+2:X}", "event_count": 1},
            cache,
        )
        if terminal == "ROLLBACK":
            assert cache.values == {0: (2, 2, "a")}
        else:
            assert decisions and all(
                d.kind in (DecisionKind.REPAIR, DecisionKind.PRESERVE)
                for d in decisions
            )
    assert cache.values == {0: (1, 1, "a"), 1: (2, 2, "a")}
    fresh = TopKCache(shape)
    recovered = WalStreamProcessor(shape)
    recovered.restore_checkpoint(
        json.loads(json.dumps(processor.checkpoint_state(cache))), fresh
    )
    assert (
        fresh.values == cache.values
        and recovered.watermark_lsn == processor.watermark_lsn
    )
