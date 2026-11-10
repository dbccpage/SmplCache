# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Signed multiplicity maintenance against unmodified native SQL."""

from collections import Counter
from copy import deepcopy
from functools import lru_cache
import json

from hypothesis import given, settings, strategies as st
import pytest

from smplcache import SetCache, DecisionKind, WriteEvent, parse_set_sql
from tests.oracle import execute_native_relational_oracle

OPERATORS = ("UNION ALL", "UNION", "INTERSECT", "EXCEPT")
SCHEMA = {
    "id": "INTEGER PRIMARY KEY",
    "x": "INTEGER",
    "y": "INTEGER",
    "active": "INTEGER",
}
ROW = st.fixed_dictionaries(
    {
        "x": st.sampled_from([None, -1, 0, 1]),
        "y": st.sampled_from([None, 0, 1]),
        "active": st.sampled_from([None, 0, 1]),
    }
)


def sql_for(operator, same=False):
    return f"SELECT x,y FROM a WHERE active=1 OR active IS NULL {operator} SELECT y,x FROM {'a' if same else 'b'} WHERE active=0 OR x IS NULL"


@lru_cache(maxsize=None)
def shape_for(operator, same=False, dialect="postgres"):
    parsed = parse_set_sql(sql_for(operator, same), dialect=dialect)
    assert parsed.is_supported, parsed.reason
    return parsed.shape


def oracle(sql, tables):
    return dict(
        Counter(
            execute_native_relational_oracle(
                tables, sql, {rel: SCHEMA for rel in tables}
            )
        )
    )


@pytest.mark.parametrize("operator", OPERATORS)
@pytest.mark.parametrize("same", [False, True])
@settings(max_examples=1000, deadline=None)
@given(
    initial=st.lists(ROW, max_size=5),
    stream=st.lists(
        st.tuples(
            st.booleans(), st.sampled_from(["put", "delete"]), st.integers(0, 5), ROW
        ),
        min_size=1,
        max_size=15,
    ),
    checkpoint=st.booleans(),
)
def test_setop_stream_oracle(operator, same, initial, stream, checkpoint):
    shape = shape_for(operator, same)
    rows = {
        rel: {i: dict(row, id=i) for i, row in enumerate(initial)}
        for rel in shape.relations()
    }
    snapshot = lambda: {rel: list(table.values()) for rel, table in rows.items()}
    cache = SetCache.from_tables(shape, snapshot())
    assert cache.values == oracle(sql_for(operator, same), snapshot())
    for index, (side, kind, pk, row) in enumerate(stream):
        rel = "a" if same or side else "b"
        old = rows[rel].get(pk, {})
        if kind == "delete":
            if not old:
                continue
            new = {}
            del rows[rel][pk]
        else:
            new = dict(row, id=pk)
            rows[rel][pk] = new
        decision = cache.process(WriteEvent(rel, old=old, new=new))
        assert decision.kind in (
            DecisionKind.REPAIR,
            DecisionKind.PRESERVE,
        ), decision.reason
        assert cache.values == oracle(sql_for(operator, same), snapshot())
        assert all(
            type(n) is int and n > 0 for counts in cache.counts for n in counts.values()
        )
        if checkpoint and index % 3 == 0:
            target = SetCache(shape)
            target.restore_checkpoint(json.loads(json.dumps(cache.checkpoint_state())))
            assert target.counts == cache.counts
            cache = target


@pytest.mark.parametrize("operator", OPERATORS)
@settings(max_examples=1000, deadline=None)
@given(
    left=st.integers(1, 15),
    right=st.integers(1, 15),
    value=st.sampled_from([None, -1, 0, 1]),
    reverse=st.booleans(),
)
def test_setop_near_cancellation_oracle(operator, left, right, value, reverse):
    sql = f"SELECT x,y FROM a {operator} SELECT x,y FROM b"
    shape = parse_set_sql(sql).shape
    rows = {"a": {}, "b": {}}
    cache = SetCache.from_tables(shape, {"a": [], "b": []})
    events = [
        (rel, dict(id=i, x=value, y=value, active=1))
        for rel, count in (("a", left), ("b", right))
        for i in range(count)
    ]
    if reverse:
        events.reverse()
    for rel, row in events:
        rows[rel][row["id"]] = row
        cache.process(WriteEvent(rel, new=row))
    for rel, row in reversed(events[:-1]):
        del rows[rel][row["id"]]
        decision = cache.process(WriteEvent(rel, old=row))
        assert decision.kind in (DecisionKind.REPAIR, DecisionKind.PRESERVE)
        assert cache.values == oracle(
            sql, {r: list(t.values()) for r, t in rows.items()}
        )
    assert sum(map(len, rows.values())) == 1


@pytest.mark.parametrize("dialect", ["postgres", "tsql"])
@pytest.mark.parametrize("operator", OPERATORS)
def test_setop_native_dialect_admission(dialect, operator):
    assert shape_for(operator, dialect=dialect).operator == operator


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT x FROM a UNION SELECT x,y FROM b",
        "SELECT x FROM a UNION SELECT x FROM b ORDER BY x",
        "SELECT SUM(x) FROM a UNION SELECT SUM(x) FROM b",
        "SELECT DISTINCT x FROM a UNION SELECT x FROM b",
        "SELECT random() FROM a UNION SELECT x FROM b",
        "SELECT x FROM a UNION SELECT x FROM b UNION SELECT x FROM c",
        "SELECT * FROM a UNION SELECT * FROM b",
        "SELECT x FROM a INTERSECT ALL SELECT x FROM b",
        "SELECT x FROM a EXCEPT ALL SELECT x FROM b",
        "SELECT x FROM a WHERE x=current_setting('tenant')::int UNION SELECT x FROM b",
        "SELECT x FROM a UNION BY NAME SELECT x FROM b",
    ],
)
def test_setop_unsafe_neighbors(sql):
    assert not parse_set_sql(sql).is_supported


@pytest.mark.parametrize(
    "damage",
    ["identity", "counts", "missing_relation", "duplicate", "invalid", "missing_rows"],
)
def test_setop_checkpoint_damage_is_atomic(damage):
    from smplcache.store_adapter import _encode_typed_item

    shape = shape_for("UNION ALL")
    row = dict(id=1, x=1, y=2, active=1)
    source = SetCache.from_tables(shape, {"a": [row], "b": []})
    target = SetCache.from_tables(shape, {"a": [], "b": []})
    before = deepcopy(target.checkpoint_state())
    state = source.checkpoint_state()
    if damage == "identity":
        state["identity"] = "other"
    elif damage == "counts":
        state["values"] = _encode_typed_item({(1, 2): 9})
    elif damage == "missing_relation":
        state["rows"] = _encode_typed_item({"a": [row]})
    elif damage == "duplicate":
        state["rows"] = _encode_typed_item({"a": [row, row], "b": []})
    elif damage == "invalid":
        state["is_invalidated"] = True
    else:
        del state["rows"]
    with pytest.raises((ValueError, TypeError, KeyError)):
        target.restore_checkpoint(state)
    assert target.checkpoint_state() == before


def test_setop_text_profile_preserves_numeric_looking_strings():
    sql = "SELECT x FROM a UNION SELECT x FROM b"
    shape = parse_set_sql(sql, text_positions=(0,)).shape
    cache = SetCache.from_tables(
        shape, {"a": [{"id": 1, "x": "01"}], "b": [{"id": 2, "x": "1"}]}
    )
    assert cache.values == {("01",): 1, ("1",): 1}
    decision = cache.process(WriteEvent("a", new={"id": 3, "x": 1}))
    assert decision.kind == DecisionKind.INVALIDATE
    assert not cache.values


@pytest.mark.parametrize(
    "damage",
    ["missing", "stale", "duplicate", "null_pk", "float", "schema", "truncate"],
)
def test_setop_bad_evidence_never_repairs(damage):
    shape = shape_for("UNION ALL")
    row = dict(id=1, x=1, y=2, active=1)
    cache = SetCache.from_tables(shape, {"a": [row], "b": []})
    old, new = dict(row), dict(row, x=3)
    kwargs = {}
    if damage == "missing":
        del old["x"]
    elif damage == "stale":
        old["x"] = 7
    elif damage == "duplicate":
        old = {}
    elif damage == "null_pk":
        new["id"] = None
    elif damage == "float":
        new["x"] = 3.0
    elif damage == "schema":
        kwargs["schema_change"] = True
    else:
        kwargs["explicit_operation"] = "TRUNCATE"
    decision = cache.process(WriteEvent("a", old=old, new=new, **kwargs))
    assert decision.kind == DecisionKind.INVALIDATE, decision.reason
    assert cache.is_invalidated and not cache.values
