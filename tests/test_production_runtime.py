# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
from decimal import Decimal
import sqlite3
import tempfile
from pathlib import Path

import fakeredis
from hypothesis import given, settings, strategies as st
import pytest

from smplcache import ReadContext, parse_sql, parse_join_sql, parse_set_sql
from smplcache.production import (
    Authority,
    Identity,
    ProductionError,
    Publisher,
    RedisMirror,
    binary_fingerprint,
)
from smplcache.production_runtime import Binding, RuntimeCatalog


def catalog():
    parsed = parse_sql(
        "SELECT SUM(amount) FROM public.items WHERE tenant_id = current_setting('app.tenant_id')::int",
        dialect="postgres",
    )
    assert parsed.is_supported, parsed.reason
    assert parsed.shape is not None
    cat = RuntimeCatalog(
        [
            Binding(
                f"tenant-{tenant}",
                parsed.shape,
                ReadContext({"app.tenant_id": tenant}, source_id="pg"),
            )
            for tenant in (1, 2)
        ]
    )
    # These tests have no source schema: arm the numeric guard with no
    # guarded column (an unarmed catalog refuses every apply).
    cat.set_numeric_guard({})
    return cat


@pytest.mark.parametrize("joined", [False, True])
def test_postgres_average_requires_an_explicit_division_profile(joined):
    parsed = (
        parse_join_sql(
            "SELECT AVG(o.amount) FROM public.items o JOIN public.labels l ON o.tenant_id=l.id"
        )
        if joined
        else parse_sql("SELECT AVG(amount) FROM public.items")
    )
    assert parsed.is_supported
    with pytest.raises(
        ProductionError, match="postgres_avg_rounding_profile_unverified"
    ):
        Binding("average", parsed.shape, ReadContext({}, source_id="pg"))


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT COUNT(*) FROM public.items WHERE amount > 1e-20000",
        "SELECT SUM(amount) FILTER (WHERE amount > 1e-20000) FROM public.items",
        "SELECT SUM(CASE WHEN tenant_id=1 THEN 1e-20000 ELSE 0 END) FROM public.items",
        "SELECT SUM(amount) FROM public.items HAVING SUM(amount) > 1e-20000",
        "SELECT SUM(o.amount) FROM public.items o JOIN public.labels l ON o.tenant_id=l.id WHERE o.amount > 1e-20000",
    ],
)
def test_out_of_range_query_literals_are_refused_before_empty_seed(sql):
    parsed = parse_join_sql(sql) if "JOIN" in sql else parse_sql(sql)
    assert parsed.is_supported, parsed.reason
    with pytest.raises(ProductionError, match="postgres_numeric_range_exceeded"):
        Binding("out", parsed.shape, ReadContext({}, source_id="pg"))


def test_out_of_range_context_constant_is_refused():
    parsed = parse_sql("SELECT COUNT(*) FROM public.items")
    with pytest.raises(ProductionError, match="postgres_numeric_range_exceeded"):
        Binding(
            "out",
            parsed.shape,
            ReadContext({"threshold": Decimal("1e-20000")}, source_id="pg"),
        )


def setup(path, cat=None):
    cat = cat or catalog()
    cat.set_numeric_guard({})
    identity = Identity(
        "pg",
        "instance",
        "slot",
        cat.fingerprint,
        "schema",
        "policy",
        binary_fingerprint(),
    )
    authority = Authority.sqlite(str(path), "runtime")
    lease = authority.acquire(identity, "worker", 300_000)
    publisher = Publisher(
        authority, identity, lease, RedisMirror(fakeredis.FakeRedis(), "runtime")
    )
    return cat, publisher


def change(kind, old=None, new=None):
    result = {"kind": kind, "schema": "public", "table": "items"}
    if new is not None:
        result.update(
            columnnames=["id", "tenant_id", "amount"],
            columntypes=["integer", "integer", "numeric"],
            columnvalues=[new[k] for k in ("id", "tenant_id", "amount")],
        )
    if old is not None:
        result["oldkeys"] = {
            "keynames": ["id", "tenant_id", "amount"],
            "keytypes": ["integer", "integer", "numeric"],
            "keyvalues": [old[k] for k in ("id", "tenant_id", "amount")],
        }
    return result


def values(publisher):
    return {
        key: entry["value"]
        for key, entry in publisher.authority.view()[0]["manifest"]["outputs"].items()
    }


def test_multi_context_transaction_and_reconstruction(tmp_path):
    cat, p = setup(tmp_path / "state.db")
    rows = [{"id": 1, "tenant_id": 1, "amount": Decimal(3)}]
    cat.bootstrap(p, {"public.items": rows}, 10, lambda _: None)
    moved = {"id": 1, "tenant_id": 2, "amount": Decimal(9)}
    payload = {"xid": 20, "change": [change("update", rows[0], moved)]}
    cat.apply(p, payload, 20, 10, lambda _: None)
    assert values(p) == {"tenant-1": {(): None}, "tenant-2": {(): Decimal(9)}}
    p.authority.release(p.lease)
    lease = p.authority.acquire(p.identity, "restarted", 300_000)
    restarted = Publisher(
        Authority(p.authority.connect, "runtime"), p.identity, lease, p.mirror
    )
    restarted.recover()
    cat.apply(
        restarted,
        {"xid": 30, "change": [change("delete", moved)]},
        30,
        20,
        lambda _: None,
    )
    assert values(restarted) == {"tenant-1": {(): None}, "tenant-2": {(): None}}


def test_idle_frontier_preserves_state_and_publishes_before_ack(tmp_path):
    cat, p = setup(tmp_path / "idle.db")
    cat.bootstrap(p, {"public.items": []}, 10, lambda _: None)
    old = p.recover()

    def ack(offset):
        durable = p.recover()
        assert durable["offset"] == offset
        assert durable["outputs"] == old["outputs"]
        assert durable["snapshot"] == old["snapshot"]

    cat.advance_idle(p, 20, 10, ack)
    with pytest.raises(ProductionError, match="source_gap_or_reorder"):
        cat.advance_idle(p, 30, 10, lambda _: pytest.fail("gap acknowledged"))
    cat.apply(
        p,
        {
            "xid": 30,
            "change": [change("insert", new={"id": 1, "tenant_id": 1, "amount": 7})],
        },
        30,
        20,
        lambda _: None,
    )
    assert values(p)["tenant-1"] == {(): 7}


def test_second_output_failure_leaves_first_output_unpublished(tmp_path, monkeypatch):
    cat, p = setup(tmp_path / "state.db")
    cat.bootstrap(p, {"public.items": []}, 10, lambda _: None)
    before = p.authority.view()[0]
    original = Binding.build

    def failing(binding, tables):
        if binding.key == "tenant-2":
            raise RuntimeError("second output failed")
        return original(binding, tables)

    monkeypatch.setattr(Binding, "build", failing)
    row = {"id": 1, "tenant_id": 1, "amount": 3}
    with pytest.raises(RuntimeError):
        cat.apply(
            p,
            {"xid": 20, "change": [change("insert", new=row)]},
            20,
            10,
            lambda _: pytest.fail("ack before all outputs committed"),
        )
    assert p.authority.view()[0] == before


def test_invalidated_context_remains_unservable_across_replay(tmp_path):
    cat, p = setup(tmp_path / "state.db")
    cat.bootstrap(p, {"public.items": []}, 10, lambda _: None)
    payload = {
        "xid": 20,
        "change": [change("update", new={"id": 1, "tenant_id": 1, "amount": 3})],
    }
    cat.apply(p, payload, 20, 10, lambda _: None)
    outputs = p.authority.view()[0]["manifest"]["outputs"]
    assert all(not output["valid"] for output in outputs.values())
    cat.apply(p, {"xid": 30, "change": []}, 30, 20, lambda _: None)
    assert all(not output["valid"] for output in p.recover()["outputs"].values())


@pytest.mark.parametrize(
    "kind", ["min", "max", "distinct", "topk", "join", "membership", "set"]
)
def test_all_runtime_kinds_reconstruct_before_next_transaction(tmp_path, kind):
    if kind in ("min", "max", "distinct"):
        aggregate = (
            "COUNT(DISTINCT tenant_id)"
            if kind == "distinct"
            else f"{kind.upper()}(amount)"
        )
        parsed = parse_sql(f"SELECT {aggregate} FROM public.items", allow_extremum=True)
    elif kind == "topk":
        parsed = parse_sql(
            "SELECT id,amount FROM public.items ORDER BY amount DESC,id ASC LIMIT 2",
            unique_key=("id",),
        )
    elif kind == "join":
        parsed = parse_join_sql(
            "SELECT SUM(o.amount) FROM public.items o JOIN public.labels l ON o.tenant_id=l.id"
        )
    elif kind == "membership":
        parsed = parse_join_sql(
            "SELECT COUNT(*) FROM public.items o WHERE EXISTS(SELECT 1 FROM public.labels l WHERE l.id=o.tenant_id)"
        )
    else:
        parsed = parse_set_sql(
            "SELECT tenant_id FROM public.items EXCEPT SELECT id FROM public.labels"
        )
    assert parsed.is_supported, parsed.reason
    binding = Binding("out", parsed.shape, ReadContext({}, source_id="pg"))
    cat = RuntimeCatalog([binding])
    metadata = {
        "public.items": {
            "columns": [["id", "int4"], ["tenant_id", "int4"], ["amount", "numeric"]],
            "primary_key": ["id"],
        },
        "public.labels": {"columns": [["id", "int4"]], "primary_key": ["id"]},
    }
    cat.validate_schema(metadata)
    cat, p = setup(tmp_path / "state.db", cat)
    old = {"id": 1, "tenant_id": 1, "amount": Decimal(10)}
    new = {"id": 1, "tenant_id": 2, "amount": Decimal(20)}
    cat.bootstrap(
        p, {"public.items": [old], "public.labels": [{"id": 1}]}, 10, lambda _: None
    )
    cat.apply(
        p, {"xid": 1, "change": [change("update", old, new)]}, 20, 10, lambda _: None
    )
    expected = {
        "min": {"extremum": 20},
        "max": {"extremum": 20},
        "distinct": {(): 1},
        "topk": {0: (1, 20)},
        "join": {(): None},
        "membership": {(): 0},
        "set": {(2,): 1},
    }[kind]
    output = p.recover()["outputs"]["out"]
    assert output["valid"] and output["value"] == expected


@pytest.mark.parametrize(
    "sql,columns",
    [
        ("SELECT SUM(missing) FROM public.items", [["id", "int4"]]),
        (
            "SELECT SUM(amount) FROM public.items WHERE id='1'",
            [["id", "int4"], ["amount", "numeric"]],
        ),
        ("SELECT SUM(amount) FROM public.items", [["id", "int4"], ["amount", "text"]]),
    ],
)
def test_empty_source_cannot_hide_invalid_sql_types_or_columns(sql, columns):
    parsed = parse_sql(sql)
    assert parsed.is_supported
    cat = RuntimeCatalog(
        [Binding("out", parsed.shape, ReadContext({}, source_id="pg"))]
    )
    with pytest.raises(ProductionError):
        cat.validate_schema(
            {"public.items": {"columns": columns, "primary_key": ["id"]}}
        )


@settings(max_examples=1000, deadline=None)
@given(
    st.lists(
        st.tuples(
            st.integers(1, 4),
            st.integers(1, 2),
            st.one_of(st.none(), st.integers(-1000, 1000)),
            st.booleans(),
        ),
        max_size=12,
    )
)
def test_transaction_generations_match_independent_sqlite(operations):
    """Two context outputs + restart after every commit versus origin SQL."""
    with tempfile.TemporaryDirectory(prefix="smpl-generation-") as directory:
        cat, p = setup(Path(directory) / "state.db")
        origin = sqlite3.connect(":memory:")
        origin.execute(
            "CREATE TABLE items(id INTEGER PRIMARY KEY, tenant_id INTEGER, amount INTEGER)"
        )
        cat.bootstrap(p, {"public.items": []}, 10, lambda _: None)
        rows = {}
        previous = 10
        for index, (key, tenant, amount, delete) in enumerate(operations):
            old = rows.get(key)
            new = {"id": key, "tenant_id": tenant, "amount": amount}
            if delete and old is not None:
                event = change("delete", old)
                del rows[key]
                origin.execute("DELETE FROM items WHERE id=?", (key,))
            elif not delete:
                event = change("insert" if old is None else "update", old, new)
                rows[key] = new
                origin.execute(
                    "INSERT INTO items VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET tenant_id=excluded.tenant_id, amount=excluded.amount",
                    (key, tenant, amount),
                )
            else:
                continue
            offset = 20 + index
            payload = {"xid": index + 1, "change": [event]}
            cat.apply(p, payload, offset, previous, lambda _: None)
            expected = {
                f"tenant-{t}": {
                    (): origin.execute(
                        "SELECT SUM(amount) FROM items WHERE tenant_id=?", (t,)
                    ).fetchone()[0]
                }
                for t in (1, 2)
            }
            assert values(p) == expected
            assert all(
                o["valid"]
                for o in p.authority.view()[0]["manifest"]["outputs"].values()
            )
            # New catalog/authority objects must restore the same auxiliary state.
            cat = catalog()
            p = Publisher(
                Authority(p.authority.connect, "runtime"), p.identity, p.lease, p.mirror
            )
            p.recover()
            cat.apply(p, payload, offset, previous, lambda _: None)
            assert values(p) == expected
            previous = offset
        origin.close()


def test_schema_preflight_builds_each_binding_before_any_source_work():
    parsed = parse_sql("SELECT flag, COUNT(*) FROM public.items GROUP BY flag")
    assert parsed.is_supported, parsed.reason
    cat = RuntimeCatalog(
        [Binding("out", parsed.shape, ReadContext({}, source_id="pg"))]
    )
    metadata = {
        "public.items": {
            "columns": [["id", "int4"], ["flag", "bool"]],
            "primary_key": ["id"],
        }
    }
    with pytest.raises(ProductionError, match="query_source_type_or_column_mismatch"):
        cat.validate_schema(metadata)


FLAGGED = {
    "public.items": {
        "columns": [
            ["id", "int4"],
            ["flag", "bool"],
            ["name", "text"],
            ["amount", "numeric"],
        ],
        "primary_key": ["id"],
    },
    "public.labels": {
        "columns": [["id", "int4"], ["flag", "bool"]],
        "primary_key": ["id"],
    },
}


@pytest.mark.parametrize(
    "sql",
    [
        # The preflight sample row is (id=0, flag=false, name='', amount=0):
        # every predicate here rejects it, so the sample build keys nothing.
        "SELECT flag, COUNT(*) FROM public.items WHERE flag = true GROUP BY flag",
        "SELECT flag, COUNT(*) FROM public.items WHERE id > 0 GROUP BY flag",
        "SELECT flag, SUM(amount) FROM public.items WHERE id > 0 GROUP BY flag "
        "HAVING SUM(amount) > 1",
        "SELECT id, flag, SUM(amount) FROM public.items WHERE id > 0 GROUP BY id, flag",
        "SELECT COUNT(DISTINCT flag) FROM public.items WHERE id > 0",
        "SELECT id, COUNT(DISTINCT flag) FROM public.items WHERE id > 0 GROUP BY id",
        "SELECT COUNT(DISTINCT name) FROM public.items WHERE id > 0",
        "TOPK SELECT id, flag FROM public.items WHERE id > 0 "
        "ORDER BY flag DESC, id ASC LIMIT 2",
        "TOPK SELECT id, name FROM public.items WHERE id > 0 "
        "ORDER BY name DESC, id ASC LIMIT 2",
        "EXTREMUM SELECT flag, MAX(amount) FROM public.items WHERE id > 0 GROUP BY flag",
        "JOIN SELECT o.flag, COUNT(*) FROM public.items o JOIN public.labels l "
        "ON o.id = l.id WHERE o.id > 0 GROUP BY o.flag",
    ],
)
def test_schema_preflight_checks_key_types_the_sample_row_never_reaches(sql):
    kind, _, rest = sql.partition(" ")
    if kind == "TOPK":
        parsed = parse_sql(rest, dialect="postgres", unique_key=("id",))
    elif kind == "EXTREMUM":
        parsed = parse_sql(rest, dialect="postgres", allow_extremum=True)
    elif kind == "JOIN":
        parsed = parse_join_sql(rest)
    else:
        parsed = parse_sql(sql, dialect="postgres")
    assert parsed.is_supported, parsed.reason
    binding = Binding("out", parsed.shape, ReadContext({}, source_id="pg"))
    # The refusal is real: rows the predicate admits cannot be held.
    rows = [
        {"id": 1, "flag": True, "name": "a", "amount": Decimal(1)},
        {"id": 2, "flag": False, "name": "b", "amount": Decimal(2)},
    ]
    with pytest.raises(TypeError):
        binding.build({rel: rows for rel in binding.relations})
    with pytest.raises(ProductionError, match="query_source_type_or_column_mismatch"):
        RuntimeCatalog([binding]).validate_schema(FLAGGED)


@pytest.mark.parametrize(
    "sql, profile, unique_key",
    [
        (
            "SELECT name, COUNT(*) FROM public.items WHERE id > 0 GROUP BY name",
            None,
            (),
        ),
        (
            "SELECT amount, COUNT(*) FROM public.items WHERE id > 0 GROUP BY amount",
            None,
            (),
        ),
        ("SELECT SUM(amount) FROM public.items WHERE flag = true", None, ()),
        ("SELECT COUNT(DISTINCT id) FROM public.items WHERE id > 0", None, ()),
        (
            "SELECT COUNT(DISTINCT name) FROM public.items WHERE id > 0",
            "postgres_c",
            (),
        ),
        (
            "SELECT id, name FROM public.items WHERE id > 0 "
            "ORDER BY name DESC, id ASC LIMIT 2",
            "postgres_c",
            ("id",),
        ),
        (
            "SELECT id, amount FROM public.items WHERE id > 0 "
            "ORDER BY amount DESC, id ASC LIMIT 2",
            None,
            ("id",),
        ),
    ],
)
def test_schema_preflight_still_admits_filtered_shapes_it_can_hold(
    sql, profile, unique_key
):
    options = {"text_profile": profile} if profile else {}
    if unique_key:
        options["unique_key"] = unique_key
    parsed = parse_sql(sql, dialect="postgres", **options)
    assert parsed.is_supported, parsed.reason
    binding = Binding("out", parsed.shape, ReadContext({}, source_id="pg"))
    RuntimeCatalog([binding]).validate_schema(FLAGGED)
    rows = [
        {"id": 1, "flag": True, "name": "é", "amount": Decimal(1)},
        {"id": 2, "flag": False, "name": "b ", "amount": Decimal(2)},
    ]
    binding.build({"public.items": rows})


NAMED = {
    "public.items": {
        "columns": [["id", "int4"], ["amount", "numeric"], ["name", "text"]],
        "primary_key": ["id"],
    },
    "public.labels": {"columns": [["id", "int4"]], "primary_key": ["id"]},
    "public.keyed": {
        "columns": [["id", "int4"], ["code", "int4"]],
        "primary_key": ["code"],
    },
}


@pytest.mark.parametrize(
    "sql, reason",
    [
        ("SELECT SUM(missing) FROM public.items", "query_column_not_in_source"),
        (
            "SELECT COUNT(*) FROM public.items WHERE missing = 1",
            "query_column_not_in_source",
        ),
        (
            "SELECT missing, COUNT(*) FROM public.items GROUP BY missing",
            "query_column_not_in_source",
        ),
        (
            "SELECT COUNT(DISTINCT missing) FROM public.items",
            "query_column_not_in_source",
        ),
        ("SELECT SUM(name) FROM public.items", "aggregate_source_type_unverified"),
        (
            "SELECT SUM(name) FROM public.items WHERE id > 0",
            "aggregate_source_type_unverified",
        ),
        (
            "TOPK SELECT id, amount FROM public.items ORDER BY amount DESC, id ASC LIMIT 2",
            None,
        ),
        (
            "TOPK SELECT id, code FROM public.keyed ORDER BY id ASC LIMIT 2",
            "topk_key_not_source_unique",
        ),
        (
            # Keyed by a text column that is not the primary key: the sample
            # build fails on it too, so it must run after the named check.
            "TOPK:name SELECT id, amount FROM public.items "
            "ORDER BY amount DESC, name ASC LIMIT 2",
            "topk_key_not_source_unique",
        ),
        (
            "JOIN SELECT COUNT(*) FROM public.items o JOIN public.labels l "
            "ON o.id = l.id WHERE o.missing = 1",
            "join_column_not_in_source",
        ),
        (
            "JOIN SELECT COUNT(*) FROM public.items o JOIN public.keyed l ON o.id = l.id",
            "join_key_not_source_primary",
        ),
        (
            "JOIN SELECT SUM(o.name) FROM public.items o JOIN public.labels l "
            "ON o.id = l.id",
            "aggregate_source_type_unverified",
        ),
        (
            "SET SELECT amount FROM public.items EXCEPT SELECT code FROM public.keyed",
            "set_key_not_source_primary",
        ),
    ],
)
def test_schema_preflight_keeps_the_name_of_each_refusal(sql, reason):
    kind, _, rest = sql.partition(" ")
    if kind.startswith("TOPK"):
        unique_key = (kind.partition(":")[2] or "id",)
        parsed = parse_sql(rest, dialect="postgres", unique_key=unique_key)
    elif kind == "JOIN":
        parsed = parse_join_sql(rest)
    elif kind == "SET":
        parsed = parse_set_sql(rest)
    else:
        parsed = parse_sql(sql, dialect="postgres")
    assert parsed.is_supported, parsed.reason
    catalog = RuntimeCatalog(
        [Binding("out", parsed.shape, ReadContext({}, source_id="pg"))]
    )
    if reason is None:
        catalog.validate_schema(NAMED)
        return
    with pytest.raises(ProductionError) as refusal:
        catalog.validate_schema(NAMED)
    assert str(refusal.value) == reason
