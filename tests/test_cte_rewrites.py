# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Original CTE SQL, not the flattened production SQL, is the stream oracle."""

from functools import lru_cache

from hypothesis import given, settings, strategies as st
import pytest

from smplcache import (
    AggregateCache,
    DecisionKind,
    NULL_GROUP_KEY,
    WriteEvent,
    parse_sql,
    process_event,
)
from tests.oracle import execute_native_sqlite_oracle

CTES = {
    "filter": "WITH paid AS (SELECT g, amount FROM orders WHERE active=1) SELECT g, SUM(amount) FROM paid GROUP BY g",
    "renamed_pipeline": "WITH a AS (SELECT g AS tenant, amount AS value FROM orders WHERE active=1 OR active IS NULL), b AS (SELECT tenant AS customer, value FROM a WHERE value BETWEEN -5 AND 5 OR value IS NULL) SELECT customer, SUM(value) FROM b GROUP BY customer HAVING SUM(value)>1",
    "count": "WITH a AS (SELECT g, amount FROM orders WHERE amount IS NULL OR amount IN (1,2,3)) SELECT g, COUNT(*) FROM a GROUP BY g",
}
COLS = {
    "id": "INTEGER PRIMARY KEY",
    "g": "INTEGER",
    "amount": "INTEGER",
    "active": "INTEGER",
}


@pytest.mark.parametrize("dialect", ["postgres", "tsql"])
def test_cte_former_rejection_is_preserved_verbatim(dialect):
    from pathlib import Path

    sql = (
        (Path(__file__).parent / "corpus" / "phase4_now_accepted.sql")
        .read_text()
        .strip()
    )
    result = parse_sql(sql, dialect=dialect)
    assert result.is_supported, result.reason
    assert AggregateCache.from_rows(
        result.shape, [{"customer_id": 1, "amount": 7}]
    ).values == {1: 7}


def test_cte_hidden_filter_still_excludes_rows():
    shape = cte_shape("filter")
    cache = AggregateCache.from_rows(
        shape, [{"g": 1, "amount": 5, "active": 1}, {"g": 1, "amount": 9, "active": 0}]
    )
    assert cache.values == {1: 5}


ROW = st.fixed_dictionaries(
    {
        "g": st.sampled_from([None, 1, 2]),
        "amount": st.one_of(st.none(), st.integers(-8, 8)),
        "active": st.sampled_from([None, 0, 1]),
    }
)


@lru_cache(maxsize=None)
def cte_shape(case, dialect="postgres"):
    result = parse_sql(CTES[case], dialect=dialect, name=case)
    assert result.is_supported, result.reason
    assert result.shape.relation == "orders"
    return result.shape


def oracle(rows, case):
    return {
        (NULL_GROUP_KEY if group is None else group): value
        for group, value in execute_native_sqlite_oracle(list(rows), CTES[case], COLS)
    }


@pytest.mark.parametrize("case", CTES)
@settings(max_examples=1000, deadline=None)
@given(
    initial=st.lists(ROW, max_size=5),
    stream=st.lists(
        st.tuples(st.sampled_from(["put", "delete"]), st.integers(0, 5), ROW),
        min_size=1,
        max_size=12,
    ),
)
def test_cte_stream_oracle(case, initial, stream):
    shape = cte_shape(case)
    rows = {i: dict(row, id=i) for i, row in enumerate(initial)}
    cache = AggregateCache.from_rows(shape, list(rows.values()))
    assert cache.values == oracle(rows.values(), case)
    for kind, pk, row in stream:
        old = rows.get(pk, {})
        if kind == "delete":
            if not old:
                continue
            new = {}
            del rows[pk]
        else:
            new = dict(row, id=pk)
            rows[pk] = new
        decision = process_event(shape, cache, WriteEvent("orders", old=old, new=new))
        assert decision.kind in (
            DecisionKind.PRESERVE,
            DecisionKind.REPAIR,
        ), decision.reason
        assert cache.values == oracle(rows.values(), case)


@pytest.mark.parametrize("dialect", ["postgres", "tsql"])
@pytest.mark.parametrize("case", CTES)
def test_cte_native_dialect_admission(case, dialect):
    assert cte_shape(case, dialect).is_supported


@pytest.mark.parametrize(
    "sql",
    [
        "WITH a AS (SELECT id FROM orders) SELECT x.id FROM a x JOIN a y ON x.id=y.id",
        "WITH a AS (SELECT SUM(amount) AS total FROM orders) SELECT SUM(total) FROM a",
        "WITH a AS (SELECT id FROM orders ORDER BY id LIMIT 1) SELECT id FROM a",
        "WITH a AS (SELECT DISTINCT id FROM orders) SELECT id FROM a",
        "WITH a AS (SELECT random() AS x FROM orders) SELECT COUNT(*) FROM a",
        "WITH a AS MATERIALIZED (SELECT id FROM orders) SELECT id FROM a",
        "WITH a AS NOT MATERIALIZED (SELECT id FROM orders) SELECT id FROM a",
        "WITH a(x) AS (SELECT id FROM orders) SELECT x FROM a",
        "WITH a AS (SELECT id FROM orders) SELECT amount FROM a",
        "WITH a AS (SELECT id FROM orders) SELECT other.id FROM a",
        "WITH a AS (SELECT id FROM orders) SELECT id FROM orders",
        "WITH a AS (SELECT id FROM b), b AS (SELECT id FROM orders) SELECT id FROM a",
        "WITH RECURSIVE a AS (SELECT id FROM orders UNION ALL SELECT id FROM a) SELECT id FROM a",
        "WITH a AS (SELECT id AS x, id AS y FROM orders) SELECT x,y,COUNT(*) FROM a GROUP BY x,y",
        "WITH a AS (SELECT id FROM orders WHERE random()>0) SELECT COUNT(*) FROM a",
        "WITH a AS (SELECT id FROM orders WHERE id IN (SELECT id FROM other)) SELECT COUNT(*) FROM a",
    ],
)
def test_cte_unsafe_neighbors_are_refused(sql):
    result = parse_sql(sql)
    assert not result.is_supported and result.reason


def test_cte_keeps_hidden_filter_dependencies_and_context_parameters():
    from smplcache import ReadContext, bind_context

    sql = "WITH a AS (SELECT g, amount FROM orders WHERE tenant=current_setting('tenant')::int) SELECT g,SUM(amount) FROM a GROUP BY g"
    shape = parse_sql(sql).shape
    assert (
        shape.context_keys == frozenset({"tenant"})
        and "tenant" in shape.required_evidence()
    )
    bound = bind_context(shape, ReadContext({"tenant": 7}))
    assert AggregateCache.from_rows(
        bound,
        [{"g": 1, "amount": 2, "tenant": 7}, {"g": 1, "amount": 100, "tenant": 8}],
    ).values == {1: 2}


def test_cte_qualified_aliases_and_star_expand_only_declared_outputs():
    sql = "WITH a AS (SELECT o.id AS k,o.amount FROM orders o WHERE o.active=1) SELECT c.* FROM a c"
    # Qualified star remains outside the bounded rewrite, rather than losing output scope.
    assert not parse_sql(sql).is_supported
    parsed = parse_sql(sql.replace("c.*", "*"))
    assert parsed.is_supported and parsed.shape.projection_cols == frozenset(
        {"id", "amount"}
    )
