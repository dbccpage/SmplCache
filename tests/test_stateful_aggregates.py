# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Stateful aggregate streams versus independent native SQLite SQL."""

from copy import deepcopy
from decimal import Decimal
from functools import lru_cache
import json
import sqlite3

from hypothesis import given, settings, strategies as st
import pytest
from tests.oracle import execute_native_sqlite_oracle

from smplcache import (
    AggregateCache,
    ColdRebuildSubstrate,
    ContextPartitionedCache,
    DecisionKind,
    NULL_GROUP_KEY,
    ReadContext,
    WalStreamProcessor,
    WriteEvent,
    parse_sql,
    process_event,
)

CASES = {
    "having_sum": ("SUM(amount)", "SUM(amount) > 1"),
    "having_sum_null_or_range": (
        "SUM(amount)",
        "SUM(amount) BETWEEN -5 AND 5 OR SUM(amount) IS NULL",
    ),
    "having_count": ("COUNT(amount)", "COUNT(amount) >= 2"),
    "having_count_star": ("COUNT(*)", "COUNT(*) >= 2"),
    "distinct_number": ("COUNT(DISTINCT x)", None),
    "distinct_text": ("COUNT(DISTINCT txt)", None),
    "distinct_having": ("COUNT(DISTINCT x)", "COUNT(DISTINCT x) > 1"),
    "distinct_filter": ("COUNT(DISTINCT x) FILTER (WHERE active = 1)", None),
    "having_case": (
        "SUM(CASE WHEN active = 1 THEN amount ELSE 0 END)",
        "SUM(CASE WHEN active = 1 THEN amount ELSE 0 END) > 1",
    ),
    "having_filter": (
        "COUNT(*) FILTER (WHERE active = 1)",
        "COUNT(*) FILTER (WHERE active = 1) >= 2",
    ),
}


@lru_cache(maxsize=None)
def stateful_shape(case, grouped=True, dialect="postgres"):
    aggregate, having = CASES[case]
    sql = (
        "SELECT "
        + ("g, " if grouped else "")
        + aggregate
        + " FROM orders WHERE x >= -1 OR x IS NULL"
    )
    if grouped:
        sql += " GROUP BY g"
    if having:
        sql += " HAVING " + having
    result = parse_sql(sql, dialect=dialect, text_profile="ascii_binary", name=case)
    assert result.is_supported, (sql, result.reason)
    return result.shape, sql


ROW = st.fixed_dictionaries(
    {
        "g": st.sampled_from([None, 1, 2]),
        "x": st.one_of(st.none(), st.integers(-2, 3)),
        "txt": st.sampled_from([None, "", "a", "b", "A"]),
        "amount": st.one_of(st.none(), st.integers(-10, 10)),
        "active": st.sampled_from([None, 0, 1]),
    }
)
STREAM = st.lists(
    st.tuples(st.sampled_from(["put", "delete"]), st.integers(0, 4), ROW),
    min_size=1,
    max_size=10,
)


def oracle(rows, sql, grouped):
    return {
        (NULL_GROUP_KEY if row[0] is None else row[0]) if grouped else (): row[-1]
        for row in execute_native_sqlite_oracle(
            rows,
            sql,
            {
                "id": "INTEGER PRIMARY KEY",
                "g": "INTEGER",
                "x": "INTEGER",
                "txt": "TEXT COLLATE BINARY",
                "amount": "INTEGER",
                "active": "INTEGER",
            },
        )
    }


@pytest.mark.parametrize("case", CASES)
@settings(max_examples=1000, deadline=None)
@given(
    initial=st.lists(ROW, max_size=4),
    stream=STREAM,
    grouped=st.booleans(),
    checkpoint=st.booleans(),
)
def test_stateful_aggregate_stream_oracle(case, initial, stream, grouped, checkpoint):
    shape, sql = stateful_shape(case, grouped)
    rows = {i: dict(row, id=i) for i, row in enumerate(initial)}
    cache = AggregateCache.from_rows(shape, list(rows.values()))
    assert cache.values == oracle(list(rows.values()), sql, grouped)
    for index, (kind, pk, row) in enumerate(stream):
        old = rows.get(pk, {})
        if kind == "delete":
            if not old:
                continue
            new = {}
            rows.pop(pk)
        else:
            new = dict(row, id=pk)
            rows[pk] = new
        decision = process_event(
            shape, cache, WriteEvent("orders", old=old, new=new, event_id=f"e{index}")
        )
        assert decision.kind in (
            DecisionKind.PRESERVE,
            DecisionKind.REPAIR,
        ), decision.reason
        expected = oracle(list(rows.values()), sql, grouped)
        assert cache.values == expected
        if checkpoint and index % 3 == 0:
            processor = WalStreamProcessor(shape)
            state = json.loads(json.dumps(processor.checkpoint_state(cache)))
            restored = AggregateCache.from_rows(shape, [])
            processor.restore_checkpoint(state, restored)
            assert restored.values == expected
            cache = restored


@pytest.mark.parametrize("case", CASES)
@pytest.mark.parametrize("dialect", ["postgres", "tsql"])
def test_stateful_dialect_admission(case, dialect):
    if dialect == "tsql" and "filter" in case:
        _, sql = stateful_shape(case)
        assert not parse_sql(sql, dialect=dialect).is_supported
    else:
        shape, _ = stateful_shape(case, dialect=dialect)
        assert shape.is_supported


def test_having_keeps_invisible_group_state_and_all_null_groups():
    shape, _ = stateful_shape("having_sum")
    cache = AggregateCache.from_rows(shape, [{"g": 1, "x": 1, "amount": 1}])
    assert cache.values == {} and cache._group_state[1][2] == 1
    process_event(
        shape,
        cache,
        WriteEvent("orders", new={"g": 1, "x": 1, "amount": 1}, event_id="enter"),
    )
    assert cache.values == {1: 2}
    process_event(
        shape,
        cache,
        WriteEvent("orders", old={"g": 1, "x": 1, "amount": 1}, event_id="leave"),
    )
    assert cache.values == {} and cache._group_state[1][2] == 1
    null_shape, _ = stateful_shape("having_sum_null_or_range")
    assert AggregateCache.from_rows(
        null_shape, [{"g": 1, "x": None, "amount": None}]
    ).values == {1: None}


def test_distinct_refcounts_cancellation_and_exact_decimal_keys():
    shape, _ = stateful_shape("distinct_number", grouped=False)
    rows = [{"x": Decimal("1.0")}, {"x": 1}, {"x": Decimal("1.00")}, {"x": None}]
    cache = AggregateCache.from_rows(shape, rows)
    assert cache.values == {(): 1}
    for i, row in enumerate(rows):
        decision = process_event(
            shape, cache, WriteEvent("orders", old=row, event_id=str(i))
        )
        assert decision.kind == DecisionKind.REPAIR
        assert cache.values == {(): 1 if i < 2 else 0}


@pytest.mark.parametrize(
    "value", [True, 1.0, float("nan"), Decimal("NaN"), "a ", "é", "\x00"]
)
def test_distinct_unverified_values_refused(value):
    result = parse_sql(
        "SELECT COUNT(DISTINCT x) FROM orders", text_profile="ascii_binary"
    )
    with pytest.raises((TypeError, ValueError)):
        AggregateCache.from_rows(result.shape, [{"x": value}])


@pytest.mark.parametrize(
    "sql,reason",
    [
        (
            "SELECT SUM(x) FROM orders HAVING COUNT(*) > 1",
            "having_aggregate_not_maintained",
        ),
        (
            "SELECT g, SUM(x) FROM orders GROUP BY g HAVING g > 1",
            "having_aggregate_not_maintained",
        ),
        ("SELECT x FROM orders HAVING x > 1", "having_requires_aggregate"),
        (
            "SELECT AVG(x) FROM orders HAVING AVG(x) > 1",
            "having_avg_rounding_profile_unverified",
        ),
        ("SELECT MIN(x) FROM orders HAVING MIN(x) > 1", "having_extremum_not_admitted"),
        ("SELECT SUM(DISTINCT x) FROM orders", "distinct_aggregate_not_admitted"),
        ("SELECT COUNT(DISTINCT x, g) FROM orders", "distinct_aggregate_not_admitted"),
        (
            "SELECT COUNT(DISTINCT CASE WHEN x=1 THEN g END) FROM orders",
            "distinct_aggregate_not_admitted",
        ),
    ],
)
def test_stateful_admission_boundaries(sql, reason):
    result = parse_sql(sql)
    assert not result.is_supported and result.reason == reason


def test_having_context_parameters_cannot_alias_different_aggregates():
    result = parse_sql(
        "SELECT SUM(CASE WHEN owner=current_user THEN amount ELSE 0 END) FROM orders HAVING SUM(CASE WHEN owner=session_user THEN amount ELSE 0 END)>0"
    )
    assert (
        not result.is_supported and result.reason == "having_aggregate_not_maintained"
    )


def test_distinct_context_partition_and_having_bindings():
    result = parse_sql(
        "SELECT COUNT(DISTINCT x) FROM orders WHERE tenant=current_setting('tenant')::int HAVING COUNT(DISTINCT x)>current_setting('threshold')::int"
    )
    shape = result.shape
    assert result.is_supported
    engine = ContextPartitionedCache()
    a = ReadContext({"tenant": 7, "threshold": 1})
    b = ReadContext({"tenant": 8, "threshold": 0})
    rows = [{"tenant": 7, "x": 1}, {"tenant": 8, "x": 1}]
    engine.register(shape, a, rows)
    engine.register(shape, b, rows)
    assert engine.get(shape, a) == {}
    assert engine.get(shape, b) == {(): 1}
    engine.apply(WriteEvent("orders", new={"tenant": 7, "x": 2}, event_id="e"))
    assert engine.get(shape, a) == {(): 2}
    assert engine.get(shape, b) == {(): 1}


@pytest.mark.parametrize(
    "damage",
    ["missing", "negative", "bool", "wrong_total", "wrong_visible", "wrong_shape"],
)
def test_stateful_checkpoint_damage_refused_without_partial_restore(damage):
    shape, _ = stateful_shape("distinct_having")
    source = AggregateCache.from_rows(shape, [{"g": 1, "x": 1}, {"g": 1, "x": 2}])
    processor = WalStreamProcessor(shape)
    state = processor.checkpoint_state(source)
    payload = state["cache_state"]
    if damage == "missing":
        del payload["distinct_refcounts"]
    elif damage in ("negative", "bool"):
        payload["distinct_refcounts"][0]["counts"][0]["n"] = (
            -1 if damage == "negative" else True
        )
    elif damage == "wrong_total":
        payload["_group_state"][0]["nnc"] += 1
    elif damage == "wrong_visible":
        payload["values"]["entries"] = []
    else:
        payload["feature_identity"] = "foreign"
    target = AggregateCache.from_rows(shape, [{"g": 2, "x": 1}])
    before = deepcopy(target)
    with pytest.raises((ValueError, TypeError)):
        processor.restore_checkpoint(state, target)
    assert target == before
    assert target._distinct_counts == before._distinct_counts


def test_distinct_cannot_seed_from_aggregate_totals_or_reuse_another_shape():
    shape, _ = stateful_shape("distinct_number")
    with pytest.raises(ValueError, match="distinct_refcounts_required"):
        AggregateCache.from_group_state(shape, {1: (0, 2, 2)})
    other, _ = stateful_shape("distinct_having")
    cache = AggregateCache.from_rows(shape, [{"g": 1, "x": 1}])
    decision = process_event(other, cache, WriteEvent("unrelated", new={"x": 1}))
    assert (
        decision.kind == DecisionKind.INVALIDATE
        and decision.reason == "stateful_shape_mismatch"
    )


def test_distinct_nonnull_value_update_changes_refcounts_even_when_count_unchanged():
    shape, _ = stateful_shape("distinct_number", False)
    cache = AggregateCache.from_rows(shape, [{"x": 0}, {"x": 0}])
    d = process_event(shape, cache, WriteEvent("orders", old={"x": 0}, new={"x": 1}))
    assert d.kind == DecisionKind.REPAIR and cache.values == {(): 2}
    assert d.certificate.repair_program == "count_distinct_by_group"
    process_event(shape, cache, WriteEvent("orders", old={"x": 1}, new={"x": None}))
    assert cache.values == {(): 1}
    process_event(shape, cache, WriteEvent("orders", old={"x": 0}))
    assert cache.values == {(): 0} and cache._distinct_counts == {}


def test_phase3_former_rejections_are_positive_evidence():
    from pathlib import Path

    corpus = Path(__file__).parent / "corpus" / "phase3_now_accepted.sql"
    for sql in corpus.read_text(encoding="utf-8").splitlines():
        for dialect in ("postgres", "tsql"):
            assert parse_sql(sql, dialect=dialect).is_supported, sql


def test_stateful_invalidation_requires_reseed_even_for_preserve():
    shape, _ = stateful_shape("distinct_number", False)
    cache = AggregateCache.from_rows(shape, [{"x": 1}])
    d = process_event(shape, cache, WriteEvent("orders", operation="TRUNCATE"))
    assert (
        d.kind == DecisionKind.INVALIDATE
        and cache.values == {}
        and not cache._from_rows
    )
    assert (
        process_event(shape, cache, WriteEvent("other", new={"x": 1})).kind
        == DecisionKind.INVALIDATE
    )
    processor = WalStreamProcessor(shape)
    restored = AggregateCache.from_rows(shape, [])
    processor.restore_checkpoint(processor.checkpoint_state(cache), restored)
    assert restored.values == {} and not restored._from_rows


def test_shared_oracle_uses_numeric_having_and_preserves_text_affinity():
    from tests.oracle import query_oracle

    shape = parse_sql("SELECT SUM(amount) FROM orders HAVING SUM(amount)>10").shape
    assert query_oracle(shape, [{"amount": 1}]) == {}
    assert query_oracle(shape, [{"amount": 11}]) == {(): 11}
    like_shape = parse_sql(
        "SELECT SUM(amount) FROM orders WHERE txt LIKE 'a%' HAVING SUM(amount)>0",
        text_profile="ascii_binary",
    ).shape
    assert query_oracle(
        like_shape, [{"txt": "a", "amount": 1}, {"txt": "A", "amount": 20}]
    ) == {(): 1}
    distinct = parse_sql(
        "SELECT COUNT(DISTINCT txt) FROM orders", text_profile="ascii_binary"
    ).shape
    rows = [{"txt": "01"}, {"txt": "1"}]
    assert (
        query_oracle(distinct, rows)
        == AggregateCache.from_rows(distinct, rows).values
        == {(): 2}
    )
    with pytest.raises(ValueError, match="native decimal engine"):
        query_oracle(shape, [{"amount": Decimal("1.125")}])


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
@pytest.mark.parametrize("case", ["having_sum", "distinct_having"])
def test_stateful_substrate_rebuild_retains_invisible_groups_and_refs(backend, case):
    shape, sql = stateful_shape(case)
    rows = [
        dict(id=0, g=1, x=0, txt="a", amount=1, active=1),
        dict(id=1, g=1, x=0, txt="b", amount=0, active=1),
    ]
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table("orders", rows, pk_col="id")
        cache = substrate.rebuild_aggregate_cache(shape)
        assert cache.values == {} and cache._group_state
        old, new = rows[1], dict(rows[1], x=1, amount=3)
        d, cache, rebuilt = substrate.process_or_rebuild(
            shape,
            cache,
            WriteEvent("orders", old=old, new=new, event_id="update"),
            apply_to_substrate=True,
            pk_col="id",
        )
        assert d.kind == DecisionKind.REPAIR and not rebuilt
        assert cache.values == oracle([rows[0], new], sql, True)
        d, cache, rebuilt = substrate.process_or_rebuild(
            shape, cache, WriteEvent("orders", operation="TRUNCATE", event_id="reread")
        )
        assert d.kind == DecisionKind.INVALIDATE and rebuilt
        assert cache.values == oracle([rows[0], new], sql, True)
        d = process_event(shape, cache, WriteEvent("orders", old=new))
        assert d.kind == DecisionKind.REPAIR and cache.values == {}
    finally:
        substrate.close()


@pytest.mark.parametrize("case", CASES)
def test_stateful_renderers_preserve_native_sql_semantics(case):
    from tests.oracle import shape_to_sql
    from smplcache.tuning.replay import shape_sql

    shape, sql = stateful_shape(case)
    rows = [dict(id=i, g=1, x=i, txt="a", amount=i, active=1) for i in range(3)]
    assert oracle(rows, shape_to_sql(shape), True) == oracle(rows, sql, True)
    assert oracle(rows, shape_sql(shape), True) == oracle(rows, sql, True)
