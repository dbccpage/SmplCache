"""Original-SQL preservation oracles and reread/publication boundary tests."""

from collections import Counter
from dataclasses import replace
from decimal import Decimal, localcontext
from pathlib import Path

import fakeredis
import pytest
from hypothesis import given, settings, strategies as st

from smplcache import (
    DecisionKind,
    WriteEvent,
    InMemoryStoreAdapter,
    RedisStoreAdapter,
    WindowPartitionedCache,
    parse_window_sql,
    parse_recursive_sql,
    window_affected_partitions,
    parse_sql,
)
from tests.oracle import execute_native_sqlite_oracle

WINDOWS = {
    "sum": "SUM(x) OVER (PARTITION BY g)",
    "count": "COUNT(x) OVER (PARTITION BY g)",
    "count_star": "COUNT(*) OVER (PARTITION BY g)",
    "min": "MIN(x) OVER (PARTITION BY g)",
    "max": "MAX(x) OVER (PARTITION BY g)",
    "row_number": "ROW_NUMBER() OVER (PARTITION BY g ORDER BY id)",
    "rank": "RANK() OVER (PARTITION BY g ORDER BY x)",
    "dense_rank": "DENSE_RANK() OVER (PARTITION BY g ORDER BY x)",
    "frame": "SUM(x) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
}
COLS = {
    "id": "INTEGER PRIMARY KEY",
    "g": "INTEGER",
    "x": "INTEGER",
    "active": "INTEGER",
}
ROW = st.fixed_dictionaries(
    {
        "g": st.one_of(st.none(), st.integers(0, 2)),
        "x": st.one_of(st.none(), st.integers(-8, 8)),
        "active": st.integers(0, 1),
    }
)


def sql_for(case):
    return f"SELECT g, id, {WINDOWS[case]} AS value FROM orders WHERE active=1"


def shape_for(case="sum", dialect="postgres", **kwargs):
    result = parse_window_sql(
        sql_for(case), dialect=dialect, unique_key=["id"], **kwargs
    )
    assert result.is_supported, result.reason
    return result.shape


def load(owner, partition, rows):
    owner.finish_load(owner.begin_load((partition,)), rows)


@pytest.mark.parametrize("case", WINDOWS)
@pytest.mark.parametrize("dialect", ["postgres", "tsql", "sqlite"])
def test_window_dialect_admission(case, dialect):
    shape = shape_for(case, dialect)
    assert shape.partition_cols == ("g",)
    assert {"g", "id", "active"} <= shape.source.fingerprint()


@pytest.mark.parametrize("case", WINDOWS)
@settings(max_examples=1000, deadline=None)
@given(
    initial=st.lists(ROW, max_size=5),
    stream=st.lists(
        st.tuples(st.sampled_from(["put", "delete"]), st.integers(0, 5), ROW),
        min_size=1,
        max_size=10,
    ),
)
def test_window_partition_stream_oracle(case, initial, stream):
    owner = WindowPartitionedCache(shape_for(case))
    rows = {i: dict(row, id=i) for i, row in enumerate(initial)}
    partitions = [None, 0, 1, 2]

    def oracle():
        result = execute_native_sqlite_oracle(list(rows.values()), sql_for(case), COLS)
        return {g: [r for r in result if r[0] == g] for g in partitions}

    initial_results = oracle()
    for group in partitions:
        load(owner, group, initial_results[group])
    for index, (kind, pk, row) in enumerate(stream):
        old = rows.pop(pk, {})
        if kind == "delete" and not old:
            continue
        new = {} if kind == "delete" else dict(row, id=pk)
        if new:
            rows[pk] = new
        event = WriteEvent("orders", old=old, new=new, event_id=f"write-{index}")
        affected = {r["g"] for r in (old, new) if r}
        decisions = owner.apply(event)
        assert len(decisions) == len(partitions)
        assert all(d.kind != DecisionKind.REPAIR for d in decisions.values())
        expected = oracle()
        for group in partitions:
            current = owner.get((group,))
            if group in affected:
                assert current is None
                load(owner, group, expected[group])
            else:
                assert current is not None
                assert Counter(current) == Counter(expected[group])
            assert Counter(owner.get((group,))) == Counter(expected[group])


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT g, SUM(x) OVER (PARTITION BY g ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM orders",
        "SELECT g, SUM(x) OVER () FROM orders",
        "SELECT g, SUM(x) OVER (PARTITION BY g+1) FROM orders",
        "SELECT g, AVG(x) OVER (PARTITION BY g) FROM orders",
        "SELECT g, SUM(random()) OVER (PARTITION BY g) FROM orders",
        "SELECT g, SUM(DISTINCT x) OVER (PARTITION BY g) FROM orders",
        "SELECT g, SUM(x) OVER (PARTITION BY g), SUM(x) OVER (PARTITION BY id) FROM orders",
        "SELECT g, ROW_NUMBER() OVER (PARTITION BY g) FROM orders",
        "SELECT g, RANK() OVER (PARTITION BY g) FROM orders",
        "SELECT g, DENSE_RANK() OVER (PARTITION BY g) FROM orders",
        "SELECT g, SUM(x) OVER (PARTITION BY g ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM orders",
        "SELECT g, SUM(x) OVER (PARTITION BY g ROWS BETWEEN x PRECEDING AND CURRENT ROW) FROM orders",
        "SELECT g, SUM(x) OVER (PARTITION BY g) FROM orders LIMIT 1",
        "SELECT g, SUM(x) OVER (PARTITION BY g) FROM orders ORDER BY g",
        "SELECT g, SUM(x) OVER (PARTITION BY g) FROM orders WHERE random()>0",
        "SELECT g, SUM(x) OVER (PARTITION BY g) FROM orders WHERE tenant=current_user",
        "SELECT g, SUM(x) OVER (PARTITION BY g) FROM orders JOIN other ON orders.id=other.id",
        "SELECT id, SUM(x) OVER (PARTITION BY g) FROM orders",
        "SELECT o.g, SUM(orders.x) OVER (PARTITION BY o.g) FROM orders o",
        "SELECT g, SUM(x) OVER (PARTITION BY g) FROM orders; DELETE FROM orders",
        'SELECT g, SUM(x) OVER (PARTITION BY g) FROM "orders"',
    ],
)
@pytest.mark.parametrize("dialect", ["postgres", "tsql"])
def test_window_unsupported_neighbors(sql, dialect):
    assert not parse_window_sql(sql, dialect=dialect, unique_key=["id"]).is_supported


def test_window_total_order_and_composite_partition():
    assert not parse_window_sql(sql_for("row_number")).is_supported
    sql = "SELECT g, active, id, RANK() OVER (PARTITION BY g,active ORDER BY x) FROM orders"
    shape = parse_window_sql(sql).shape
    assert shape.partition_cols == ("g", "active")
    decision, affected = window_affected_partitions(
        shape,
        WriteEvent("orders", old={"g": 1, "active": 1}, new={"g": 2, "active": 0}),
    )
    assert decision.reason == "window_partition_changed"
    assert affected == {shape.partition_key((1, 1)), shape.partition_key((2, 0))}


@pytest.mark.parametrize(
    "event,reason",
    [
        (
            WriteEvent("orders", operation="UPDATE", old={"id": 1}, new={"g": 2}),
            "window_partition_evidence_missing",
        ),
        (
            WriteEvent("orders", old={"g": 1}, new={"g": 2}, old_image_complete=False),
            "window_partition_evidence_missing",
        ),
        (
            WriteEvent("orders", new={"g": 2}, unavailable_cols=["g"]),
            "window_partition_evidence_missing",
        ),
        (WriteEvent("orders", new={"g": 2.0}), "window_partition_type_unverified"),
        (WriteEvent("orders", new={"g": True}), "window_partition_type_unverified"),
        (
            WriteEvent("orders", new={"g": Decimal("NaN")}),
            "window_partition_type_unverified",
        ),
        (WriteEvent("orders", new={"g": "2"}), "window_partition_type_unverified"),
        (WriteEvent("orders", operation="TRUNCATE"), "window_global_change"),
        (WriteEvent("orders", schema_change=True), "window_global_change"),
        (WriteEvent("orders", operation="TX_VIOLATION"), "window_global_change"),
        (WriteEvent("orders", operation="UNKNOWN"), "window_global_change"),
        (WriteEvent("*", new={"g": 2}), "ambiguous_relation"),
        (
            WriteEvent("orders", operation="DELETE", old={"g": 1}, new={"g": 2}),
            "invalid_event_payload",
        ),
    ],
)
def test_window_uncertain_evidence_invalidates_all(event, reason):
    decision, affected = window_affected_partitions(shape_for(), event)
    assert decision.kind == DecisionKind.INVALIDATE and decision.reason == reason
    assert affected is None


@pytest.mark.parametrize("redis", [False, True])
def test_window_store_partition_move_receipts_replay_and_exact_values(redis):
    store = (
        RedisStoreAdapter(fakeredis.FakeRedis()) if redis else InMemoryStoreAdapter()
    )
    owner = WindowPartitionedCache(shape_for(), store=store)
    for group in [1, 2, 3]:
        load(owner, group, [(group, group, Decimal("123456789.123456789"))])
    before = owner.get((3,))
    event = WriteEvent(
        "orders", old={"g": 1}, new={"g": 2}, event_id="move", boundary_clock="0/10"
    )
    decisions = owner.apply(event)
    assert sorted(d.kind.value for d in decisions.values()) == [
        "invalidate",
        "invalidate",
        "preserve",
    ]
    assert owner.get((1,)) is None and owner.get((2,)) is None
    assert owner.get((3,)) == before
    assert owner.apply(event) == decisions
    assert store.get_watermark() == "0/10"
    for key, decision in decisions.items():
        if redis:
            assert store.redis.get(f"smpl:cert:{key}:move") is not None
    load(owner, 1, [(1, 4, Decimal("5.5"))])
    assert owner.apply(event) == decisions
    assert owner.get((1,)) == [(1, 4, Decimal("5.5"))]
    # Another owner never reuses an old process's published data without recovery.
    assert WindowPartitionedCache(shape_for(), store=store).get((3,)) is None


def test_window_load_fence_identity_and_detached_custody():
    owner = WindowPartitionedCache(shape_for())
    ticket = owner.begin_load((1,))
    owner.apply(WriteEvent("orders", new={"g": 1}, event_id="e"))
    with pytest.raises(ValueError, match="stale_or_foreign"):
        owner.finish_load(ticket, [(1, 1, 5)])
    other = WindowPartitionedCache(shape_for())
    ticket = owner.begin_load((1,))
    with pytest.raises(ValueError):
        other.finish_load(ticket, [(1, 1, 5)])
    with pytest.raises(ValueError):
        owner.finish_load(replace(ticket, epoch=999), [(1, 1, 5)])
    with pytest.raises(ValueError, match="partition_mismatch"):
        owner.finish_load(ticket, [(2, 1, 5)])
    rows = [[1, 1, 5]]
    owner.finish_load(ticket, rows)
    rows[0][2] = 999
    fetched = owner.get((1,))
    fetched.clear()
    assert owner.get((1,)) == [(1, 1, 5)]
    with pytest.raises(ValueError):
        owner.finish_load(ticket, [(1, 1, 5)])


def test_window_numeric_partition_canonicalization_and_text_contract():
    owner = WindowPartitionedCache(shape_for())
    with localcontext() as ctx:
        ctx.prec = 2
        load(owner, Decimal("123456789.000"), [(123456789, 1, 5)])
    assert owner.get((123456789,)) == [(123456789, 1, 5)]
    shape = shape_for(text_columns=["g"])
    assert shape.partition_key(("A",)) != shape.partition_key(("a",))
    for value in [1, "é", "A ", "a\x00"]:
        with pytest.raises(TypeError):
            shape.partition_key((value,))


def test_window_security_and_ambiguous_relation_drop_all():
    shape = shape_for(security_cols=["permission"])
    decision, affected = window_affected_partitions(
        shape,
        WriteEvent(
            "orders", old={"g": 1, "permission": "a"}, new={"g": 1, "permission": "b"}
        ),
    )
    assert affected is None and decision.reason == "security_column_changed"
    scoped = parse_window_sql(
        sql_for("sum").replace("FROM orders", "FROM public.orders")
    ).shape
    assert (
        window_affected_partitions(scoped, WriteEvent("orders", new={"g": 1}))[1]
        is None
    )
    owner = WindowPartitionedCache(shape)
    load(owner, 1, [(1, 1, 5)])
    owner.apply(WriteEvent("orders", operation="TRUNCATE", event_id="global"))
    assert owner.get((1,)) is None


@pytest.mark.parametrize("failure", ["publish", "conflict", "identity", "seed"])
def test_window_owner_latches_publication_and_custody_failures(monkeypatch, failure):
    store = InMemoryStoreAdapter()
    owner = WindowPartitionedCache(shape_for(), store=store)
    load(owner, 1, [(1, 1, 5)])
    load(owner, 2, [(2, 2, 6)])

    def fail(*args, **kwargs):
        raise OSError("injected publication failure")

    if failure == "publish":
        original = store.apply_certified_decision
        calls = []

        def partial(*args, **kwargs):
            calls.append(1)
            if len(calls) == 2:
                fail()
            return original(*args, **kwargs)

        monkeypatch.setattr(store, "apply_certified_decision", partial)
    event = WriteEvent(
        "orders", new={"g": 1}, event_id="e" if failure != "identity" else "unknown"
    )
    if failure == "conflict":
        owner.apply(event)
        event.new["g"] = 2
    with pytest.raises((OSError, ValueError)):
        if failure == "seed":
            monkeypatch.setattr(store, "set", fail)
            load(owner, 1, [(1, 1, 6)])
        else:
            owner.apply(event)
    with pytest.raises(RuntimeError, match="recovery_required"):
        owner.get((2,))


RECURSIVE = "WITH RECURSIVE walk(id) AS (SELECT id FROM nodes WHERE parent IS NULL UNION ALL SELECT n.id FROM nodes n JOIN walk w ON n.parent=w.id) SELECT id FROM walk"


@pytest.mark.parametrize("dialect", ["postgres", "tsql", "sqlite"])
def test_recursive_admission_always_rereads(dialect):
    sql = RECURSIVE.replace(" RECURSIVE", "") if dialect == "tsql" else RECURSIVE
    result = parse_recursive_sql(sql, dialect=dialect)
    assert result.is_supported, result.reason
    for event in [
        WriteEvent("nodes", new={"id": 2, "parent": 1}),
        WriteEvent("other", new={"id": 1}),
        WriteEvent("*", schema_change=True),
        WriteEvent("nodes", operation="UNKNOWN"),
    ]:
        decision = result.shape.certify(event)
        assert decision.kind == DecisionKind.INVALIDATE
        assert decision.reason == "recursive_cte_reread"
        assert decision.certificate.repair_program is None


@pytest.mark.parametrize(
    "sql",
    [
        RECURSIVE.replace(
            "SELECT id FROM nodes WHERE parent IS NULL",
            "DELETE FROM nodes RETURNING id",
        ),
        RECURSIVE.replace("SELECT id FROM walk", "SELECT random() FROM walk"),
        RECURSIVE.replace("SELECT id FROM walk", "SELECT current_user FROM walk"),
        RECURSIVE.replace("UNION ALL", "UNION"),
        RECURSIVE.replace("walk(id) AS", "walk(id) AS MATERIALIZED"),
        RECURSIVE.replace("JOIN walk w", "JOIN nodes w"),
        RECURSIVE.replace("nodes WHERE", "walk WHERE"),
        RECURSIVE + "; DELETE FROM nodes",
        RECURSIVE.replace("SELECT id FROM walk", "SELECT id FROM walk LIMIT 1"),
        RECURSIVE.replace("SELECT n.id", "SELECT random()"),
        RECURSIVE.replace("JOIN walk w", "LEFT JOIN walk w"),
    ],
)
def test_recursive_rejects_unsafe_neighbors(sql):
    assert not parse_recursive_sql(sql).is_supported


def test_recursive_original_sql_reread_oracle():
    rows = [{"id": 1, "parent": None}, {"id": 2, "parent": 1}, {"id": 3, "parent": 2}]
    schema = {"id": "INTEGER PRIMARY KEY", "parent": "INTEGER"}
    shape = parse_recursive_sql(RECURSIVE).shape
    assert set(execute_native_sqlite_oracle(rows, RECURSIVE, schema, "nodes")) == {
        (1,),
        (2,),
        (3,),
    }
    old = rows.pop(1)
    assert shape.certify(WriteEvent("nodes", old=old)).reason == "recursive_cte_reread"
    assert execute_native_sqlite_oracle(rows, RECURSIVE, schema, "nodes") == [(1,)]


@pytest.mark.parametrize("dialect", ["postgres", "tsql", "sqlite"])
@pytest.mark.parametrize("anchor,step,guard", [(1, "n+1", "n<3"), (3, "n-1", "n>1")])
def test_recursive_integer_step_admission_and_sqlite_oracle(
    dialect, anchor, step, guard
):
    prefix = "WITH" if dialect == "tsql" else "WITH RECURSIVE"
    sql = f"{prefix} r(n) AS (SELECT {anchor} UNION ALL SELECT {step} FROM r WHERE {guard}) SELECT SUM(n) FROM r"
    parsed = parse_recursive_sql(sql, dialect=dialect)
    assert parsed.is_supported, parsed.reason
    assert (
        parsed.shape.certify(WriteEvent("anything", new={"id": 1})).reason
        == "recursive_cte_reread"
    )
    assert execute_native_sqlite_oracle([], sql, {"id": "INTEGER"}) == [(6,)]
    assert not parse_recursive_sql(
        sql.replace(step, step.replace("1", "random()")), dialect=dialect
    ).is_supported


def test_window_former_rejection_is_verbatim_positive_fixture():
    sql = "SELECT customer_id, SUM(amount) OVER (PARTITION BY customer_id) FROM orders"
    assert sql in Path("tests/corpus/phase5_now_accepted.sql").read_text()
    assert parse_window_sql(sql).is_supported
    # Old single-table kernel still cannot accidentally claim window repair.
    assert not parse_sql(sql).is_supported
