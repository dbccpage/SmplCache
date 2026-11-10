# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Independent SQLite SQL oracles, 1,000 streams for each admitted operator."""

from decimal import Decimal
from functools import lru_cache
from pathlib import Path
import sqlite3

from hypothesis import given, settings, strategies as st
import pytest

from smplcache import (
    AggregateCache,
    ColdRebuildSubstrate,
    DecisionKind,
    Predicate,
    WriteEvent,
    parse_sql,
    process_event,
)
from smplcache.predicates import (
    And,
    Or,
    Not,
    Constant,
    Cmp,
    In,
    NotIn,
    Between,
    IsNull,
    IsNotNull,
    Like,
    ILike,
    predicate_sql,
)
from tests.oracle import query_oracle, shape_to_sql

FILTERS = {
    "and": "x >= 0 AND y < 2",
    "or": "x = 1 OR y = 2",
    "not": "NOT (x = 1 OR y = 2)",
    "cmp": "x <> 2",
    "in": "x IN (1, 2, NULL)",
    "not_in": "x NOT IN (1, NULL)",
    "not_in_without_null": "x NOT IN (1, 2)",
    "between": "x BETWEEN -1 AND 2",
    "not_between": "x NOT BETWEEN -1 AND 2",
    "like": "txt LIKE 'a!_%' ESCAPE '!'",
    "not_like": "txt NOT LIKE 'a%' ESCAPE '!'",
    "ilike": "txt ILIKE 'A%_' ESCAPE '!'",
    "is_null": "x IS NULL",
    "is_not_null": "x IS NOT NULL",
    "boolean": "TRUE OR x = 1",
    "unknown": "NOT NULL OR x = 1",
    "cast": "x = CAST(1 AS BIGINT)",
}
AGGREGATES = {
    "sum_case_col": "SUM(CASE WHEN x = 1 OR y IS NULL THEN amount ELSE 0 END)",
    "sum_case_literal": "SUM(CASE WHEN x IN (1, NULL) THEN 3 ELSE 0 END)",
    "count_case": "COUNT(CASE WHEN NOT (x = 1) THEN 1 END)",
    "sum_filter": "SUM(amount) FILTER (WHERE x BETWEEN -1 AND 2)",
    "count_filter": "COUNT(amount) FILTER (WHERE x IS NULL)",
    "count_star_filter": "COUNT(*) FILTER (WHERE x = 1 OR y = 2)",
    "avg_filter": "AVG(amount) FILTER (WHERE x IS NOT NULL)",
}
OPERATORS = tuple(FILTERS) + tuple(AGGREGATES)


@lru_cache(maxsize=None)
def operator_shape(operator, grouped=True):
    prefix = "g, " if grouped else ""
    sql = f"SELECT {prefix}{AGGREGATES.get(operator, 'SUM(amount)')} FROM orders"
    sql += " WHERE " + FILTERS.get(operator, "x IS NULL OR x >= -1")
    if grouped:
        sql += " GROUP BY g"
    parsed = parse_sql(sql, text_profile="ascii_binary", name=operator)
    assert parsed.is_supported, parsed.reason
    assert parsed.shape is not None
    # Native SQLite equivalents, independent from the production AST renderer.
    oracle_sql = sql.replace("txt ILIKE 'A%_'", "LOWER(txt) LIKE 'a%_'")
    return parsed.shape, oracle_sql


ROW = st.fixed_dictionaries(
    {
        "g": st.sampled_from([None, "east", "west"]),
        "x": st.one_of(st.none(), st.integers(-3, 3)),
        "y": st.one_of(st.none(), st.integers(-3, 3)),
        "txt": st.sampled_from(
            [None, "", "abc", "ABC", "a_", "a_b", "a!_", "a\n", "a%", "*"]
        ),
        "amount": st.one_of(st.none(), st.integers(-50, 50)),
    }
)
STREAM = st.lists(
    st.tuples(st.sampled_from(["put", "delete"]), st.integers(0, 4), ROW),
    min_size=1,
    max_size=10,
)


@pytest.mark.parametrize("operator", OPERATORS)
@settings(max_examples=1000, deadline=None)
@given(initial=st.lists(ROW, max_size=4), stream=STREAM, grouped=st.booleans())
def test_operator_stream_oracle(operator, initial, stream, grouped):
    shape, sql = operator_shape(operator, grouped)
    rows = {i: dict(row, id=i) for i, row in enumerate(initial)}
    cache = AggregateCache.from_rows(shape, list(rows.values()))
    assert cache.values == query_oracle(shape, list(rows.values()), sql=sql)
    for number, (kind, key, row) in enumerate(stream):
        before = rows.get(key, {})
        if kind == "delete":
            if not before:
                continue
            after = {}
            rows.pop(key)
        else:
            after = dict(row, id=key)
            rows[key] = after
        event = WriteEvent(
            "orders",
            old=before,
            new=after,
            event_id=f"e{number}",
            operation=(
                "UPDATE" if before and after else "DELETE" if before else "INSERT"
            ),
        )
        decision = process_event(shape, cache, event)
        assert decision.kind in (
            DecisionKind.PRESERVE,
            DecisionKind.REPAIR,
        ), decision.reason
        oracle = query_oracle(shape, list(rows.values()), sql=sql)
        assert cache.values == oracle
        assert query_oracle(shape, list(rows.values())) == oracle


@pytest.mark.parametrize("operator", OPERATORS)
@pytest.mark.parametrize("dialect", ["postgres", "tsql"])
def test_dialect_admission_and_native_boundaries(operator, dialect):
    shape, _ = operator_shape(operator)
    # SQL Server expresses ILIKE via a declared CI LIKE profile, and FILTER via CASE.
    sql = f"SELECT g, {AGGREGATES.get(operator, 'SUM(amount)')} FROM orders WHERE {FILTERS.get(operator, 'x IS NULL OR x >= -1')} GROUP BY g"
    native_only = dialect == "tsql" and (
        operator == "ilike" or operator.endswith("filter")
    )
    result = parse_sql(sql, dialect=dialect, text_profile="ascii_binary")
    if native_only:
        assert not result.is_supported
        if operator == "ilike":
            translated = parse_sql(
                sql.replace("ILIKE", "LIKE"), dialect="tsql", text_profile="ascii_ci"
            )
        else:
            translated = parse_sql(
                shape_to_sql(shape), dialect="tsql", text_profile="ascii_binary"
            )
            # Arbitrary AVG CASE remains outside the admitted CASE fragment.
            if operator == "avg_filter":
                assert not translated.is_supported
                return
        # FILTER SUM lowers with ELSE NULL, which deliberately remains outside
        # SUM CASE ELSE 0 admission. The two constructs are not interchangeable.
        if operator == "sum_filter":
            assert not translated.is_supported
        else:
            # The canonical oracle quotes identifiers; this parser still refuses them.
            assert (
                translated.is_supported
                if operator == "ilike"
                else not translated.is_supported
            )
    else:
        assert result.is_supported, result.reason
        assert result.shape is not None
        assert result.shape.predicate_cols == shape.predicate_cols


@pytest.mark.parametrize("left", [True, False, None])
@pytest.mark.parametrize("right", [True, False, None])
def test_three_valued_truth_tables(left, right):
    con = sqlite3.connect(":memory:")
    try:
        expected = con.execute(
            "SELECT ? AND ?, ? OR ?, NOT ?", (left, right, left, right, left)
        ).fetchone()
        actual = (
            And(Constant(left), Constant(right)).evaluate({}),
            Or(Constant(left), Constant(right)).evaluate({}),
            Not(Constant(left)).evaluate({}),
        )
        assert actual == tuple(None if x is None else bool(x) for x in expected)
    finally:
        con.close()


def test_legacy_construction_columns_and_non_lossy_terms():
    legacy = Predicate(terms=(("X", "=", 1), ("Y", "!=", 2)))
    assert legacy.terms == (("x", "=", 1), ("y", "!=", 2))
    assert Predicate.from_eq("X", 1).matches({"x": 1})
    tree = Or(Cmp("x", "=", 1), Not(Between("y", 0, 2)))
    predicate = Predicate(expression=tree)
    assert predicate.columns == frozenset({"x", "y"})
    with pytest.raises(ValueError):
        _ = predicate.terms
    with pytest.raises(TypeError):
        predicate.matches({"x": 1, "y": 1.5})
    assert NotIn("x", (1, None)).evaluate({"x": 2}) is None
    assert NotIn("x", (1, None)).evaluate({"x": 1}) is False


@pytest.mark.parametrize("operator", OPERATORS)
@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_cold_rebuild_and_replay_sql(operator, backend):
    shape, sql = operator_shape(operator)
    rows = [
        dict(id=1, g="east", x=1, y=None, txt="a_b", amount=4),
        dict(id=2, g="west", x=None, y=3, txt=None, amount=None),
        dict(id=3, g="east", x=0, y=2, txt="ABC", amount=-2),
    ]
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table("orders", rows, pk_col="id")
        assert substrate.rebuild_aggregate_cache(shape).values == query_oracle(
            shape, rows, sql=sql
        )
        from smplcache.tuning.replay import shape_sql

        assert query_oracle(shape, rows, sql=shape_sql(shape)) == query_oracle(
            shape, rows, sql=sql
        )
    finally:
        substrate.close()


@pytest.mark.parametrize(
    "operator", ["sum_case_col", "count_case", "sum_filter", "count_star_filter"]
)
def test_aggregate_local_filter_keeps_group_until_last_row_deleted(operator):
    shape, sql = operator_shape(operator)
    rows = [dict(id=1, g="east", x=3, y=3, amount=9)]
    cache = AggregateCache.from_rows(shape, rows)
    assert "east" in cache.values
    assert cache.values == query_oracle(shape, rows, sql=sql)
    decision = process_event(
        shape, cache, WriteEvent("orders", old=rows[0], new={}, operation="DELETE")
    )
    assert decision.kind == DecisionKind.REPAIR
    assert cache.values == {}


@pytest.mark.parametrize("text", ["Å", "\0", 1, 1.0])
def test_like_refuses_evidence_outside_declared_profile(text):
    with pytest.raises((TypeError, ValueError)):
        Like("txt", "%").evaluate({"txt": text})


@pytest.mark.parametrize("escape", ["\0", "ab", "Å"])
def test_like_refuses_escape_outside_declared_profile(escape):
    with pytest.raises(ValueError):
        Like("txt", "%", escape)


@pytest.mark.parametrize(
    "pattern,escape,text,expected",
    [
        ("A_A%", "A", "_%", True),
        ("%_", "", "\n", True),
        ("!%_", "!", "%x", True),
        ("[", "", "[", True),
    ],
)
def test_like_escape_and_renderer_parity(pattern, escape, text, expected):
    expr = ILike("txt", pattern, escape)
    assert expr.evaluate({"txt": text}) is expected
    con = sqlite3.connect(":memory:")
    try:
        actual = con.execute(
            f"SELECT {predicate_sql(expr)} FROM (SELECT ? AS txt)", (text,)
        ).fetchone()[0]
        assert bool(actual) is expected
    finally:
        con.close()


@pytest.mark.parametrize(
    "where",
    [
        "x IN (SELECT x FROM other)",
        "x BETWEEN y AND 2",
        "x IS TRUE",
        "x=CAST(1 AS VARCHAR)",
        "x=CAST(2147483648 AS INT)",
        "CAST(x AS INT)=1",
        "NOT random()=1",
        "x=1 OR random()=2",
        "txt LIKE txt",
        "x=1 AND COALESCE(y,0)=2",
    ],
)
@pytest.mark.parametrize("dialect", ["postgres", "tsql"])
def test_predicate_reject_neighbors(where, dialect):
    assert not parse_sql(
        "SELECT SUM(amount) FROM orders WHERE " + where,
        dialect=dialect,
        text_profile="ascii_binary",
    ).is_supported


def test_missing_predicate_image_and_profile_fail_closed():
    shape, _ = operator_shape("or")
    cache = AggregateCache.from_rows(shape, [])
    result = process_event(
        shape,
        cache,
        WriteEvent(
            "orders",
            old={"amount": 1, "g": "east"},
            new={"amount": 2, "g": "east", "x": 1, "y": 2},
            operation="UPDATE",
        ),
    )
    assert result.kind == DecisionKind.INVALIDATE
    assert result.reason == "old_image_incomplete"
    assert cache.values == {}
    assert not parse_sql(
        "SELECT SUM(amount) FROM orders WHERE txt LIKE 'a%'"
    ).is_supported
    assert not parse_sql(
        "SELECT SUM(CASE WHEN x=1 THEN amount ELSE 2 END) FROM orders"
    ).is_supported
    assert not parse_sql(
        "SELECT COUNT(CASE WHEN x=1 THEN 2 END) FROM orders"
    ).is_supported
    assert not parse_sql(
        "SELECT SUM(CASE WHEN x=1 THEN amount WHEN x=2 THEN 0 ELSE 0 END) FROM orders"
    ).is_supported


@pytest.mark.parametrize("dialect", ["postgres", "tsql"])
def test_previous_rejections_now_have_positive_admission_evidence(dialect):
    queries = (
        (Path(__file__).parent / "corpus" / "must_accept_phase1.sql")
        .read_text(encoding="utf-8")
        .splitlines()
    )
    assert len(queries) == 6
    for sql in queries:
        result = parse_sql(sql, dialect=dialect)
        assert result.is_supported, (sql, result.reason)


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_cold_rebuild_refuses_out_of_profile_text(backend):
    shape, _ = operator_shape("like")
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table(
            "orders", [dict(id=1, g="east", txt="a_Å", amount=2)], pk_col="id"
        )
        with pytest.raises(TypeError):
            substrate.rebuild_aggregate_cache(shape)
    finally:
        substrate.close()


def test_case_with_exact_decimal_preserves_small_contribution_under_deletion():
    shape = parse_sql(
        "SELECT SUM(CASE WHEN x=1 THEN amount ELSE 0 END) FROM orders"
    ).shape
    assert shape is not None
    large = {"x": 1, "amount": Decimal("1e100")}
    small = {"x": 1, "amount": Decimal("0.00000001")}
    cache = AggregateCache.from_rows(shape, [large, small])
    result = process_event(
        shape, cache, WriteEvent("orders", old=large, operation="DELETE")
    )
    assert result.kind == DecisionKind.REPAIR
    assert cache.values == {(): Decimal("0.00000001")}
