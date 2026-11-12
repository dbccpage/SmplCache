# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Provenance gaps found in the fourth review of the write audit.

- Generated columns and every type that converts what is written refuse
  on a table the adapter did not seed (``unknown_source_provenance``):
  every DuckDB column; SQLite INTEGER, REAL, NUMERIC affinity, generated
  columns, and TEXT affinity holding numeric-looking text. Plain text,
  untyped, BLOB and STRICT ``ANY`` columns are checked value by value.
- The audit counter is main's, and the objects around it are the
  adapter's own: one DDL statement cannot switch the audit off. Dropping
  and recreating an identical audit trigger around a write is a pinned
  limit.
- Joins and pools read only the columns their shapes read, and a refusal
  is scoped to the shapes that read the refused columns.
- A write inside the caller's transaction on an ``autocommit=True``
  connection, and a chain of reads partly rolled back, are reconciled.
"""

from decimal import Decimal
import sqlite3
import sys

import pytest

from smplcache import (
    JoinCacheManager,
    QueryShape,
    SharedJoinAuxPool,
    SourceTypeRefused,
    WriteEvent,
    parse_join_sql,
)
from smplcache.predicates import Predicate
from smplcache.substrate import HAS_DUCKDB, ColdRebuildSubstrate

REASON = "unobserved_write_unverified_source"
UNKNOWN = "unknown_source_provenance"
SUM = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
duckdb_only = pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")
py312 = pytest.mark.skipif(sys.version_info < (3, 12), reason="autocommit= is 3.12+")


def _refused(sub, shape, reason=UNKNOWN):
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(shape)
    assert caught.value.reason == reason


def _external(ddl, rows, backend="sqlite"):
    sub = ColdRebuildSubstrate(backend=backend)
    sub.conn.execute(ddl)
    for row in rows:
        sub.conn.execute(f"INSERT INTO t VALUES {row}")
    if backend == "sqlite":
        sub.conn.commit()
    return sub


def _sum(col="v"):
    return QueryShape(relation="t", agg_fn="sum", agg_col=col)


def _count_by(col="v"):
    return QueryShape(relation="t", agg_fn="count", agg_col=None, group_cols=(col,))


# --- 1. Generated columns ---------------------------------------------------


@pytest.mark.parametrize(
    "generated",
    [
        "g INTEGER GENERATED ALWAYS AS (a) VIRTUAL",
        "g GENERATED ALWAYS AS (a) STORED",
        "g AS (a + 0)",
        "g AS (CAST(a AS TEXT))",
    ],
)
def test_generated_column_of_an_unseeded_table_is_unknown_provenance(generated):
    sub = _external(f"CREATE TABLE t (id, a INTEGER, {generated})", ["(1, '20')"])
    _refused(sub, _sum("g"))
    _refused(sub, _count_by("g"))
    assert sub.query_group_state(_sum("id")) == {(): (Decimal(1), 1, 1)}


def test_generated_column_added_to_a_seeded_table_is_refused():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
    sub.conn.execute(
        "ALTER TABLE amounts ADD COLUMN g INTEGER GENERATED ALWAYS AS (amount) VIRTUAL"
    )
    sub.conn.commit()
    _refused(sub, SUM, REASON)


# --- 2. Every converting type of an unseeded table --------------------------


@pytest.mark.parametrize("written", ["1", "1.0", "1e5", "Inf", " 2 ", "-0"])
def test_sqlite_text_column_holding_numeric_looking_text_is_unknown(written):
    # TEXT affinity stores the number 1 as '1': the text may have been a number.
    sub = _external("CREATE TABLE t (id, v TEXT)", ["(1, 1)", f"(2, '{written}')"])
    _refused(sub, _count_by())
    predicate = QueryShape(
        relation="t", agg_fn="sum", agg_col="id", predicate=Predicate.from_eq("v", "x")
    )
    _refused(sub, predicate)
    with pytest.raises(SourceTypeRefused) as caught:
        sub.fetch_table_rows("t", preserve_types=True, typed_columns={"v"})
    assert caught.value.reason == UNKNOWN


def test_sqlite_text_column_holding_plain_text_is_certified():
    sub = _external("CREATE TABLE t (id, v TEXT)", ["(1, 'a')", "(2, 'A')", "(3, 'a')"])
    assert sub.query_group_state(_count_by()) == {
        "a": (Decimal(0), 2, 2),
        "A": (Decimal(0), 1, 1),
    }


def test_sqlite_strict_any_column_is_checked_value_by_value():
    sub = _external("CREATE TABLE t (id INTEGER, v ANY) STRICT", ["(1, 20)", "(2, 5)"])
    assert sub.query_group_state(_sum()) == {(): (Decimal(25), 2, 2)}
    text = _external("CREATE TABLE t (id INTEGER, v ANY) STRICT", ["(1, '20')"])
    with pytest.raises(TypeError, match="invalid_evidence_type"):
        text.query_group_state(_sum())


def test_sqlite_any_column_outside_a_strict_table_is_unknown():
    # Not STRICT, ANY has NUMERIC affinity: '20' is stored as 20.
    sub = _external("CREATE TABLE t (id, v ANY)", ["(1, '20')", "(2, 5)"])
    _refused(sub, _sum())


def test_sqlite_blob_int_has_integer_affinity():
    # 'BLOB INT' contains INT, which wins: '20' is stored as 20.
    sub = _external("CREATE TABLE t (id, v BLOB INT)", ["(1, '20')", "(2, 5)"])
    assert sub.conn.execute("SELECT typeof(v) FROM t").fetchall() == [
        ("integer",),
        ("integer",),
    ]
    _refused(sub, _sum())


@duckdb_only
@pytest.mark.parametrize(
    ("declared", "rows", "shape"),
    [
        ("VARCHAR", ["(1, 10)", "(2, '10')"], _count_by()),
        ("BOOLEAN", ["(1, 1)", "(2, 'true')"], _count_by()),
        ("BOOLEAN", ["(1, 1)", "(2, 'true')"], _sum()),
        ("DATE", ["(1, '2024-01-01')"], _count_by()),
        ("DECIMAL(10,2)", ["(1, '1.5')", "(2, 2)"], _sum()),
    ],
)
def test_duckdb_every_column_of_an_unseeded_table_is_unknown(declared, rows, shape):
    sub = _external(f"CREATE TABLE t (id INTEGER, v {declared})", rows, "duckdb")
    _refused(sub, shape)
    assert sub.query_group_state(
        QueryShape(relation="t", agg_fn="count", agg_col=None)
    ) == {(): (Decimal(0), len(rows), len(rows))}


@duckdb_only
def test_duckdb_view_over_a_seeded_table_is_unknown():
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.create_and_seed_table(
        "amounts", [{"id": 1, "amount": 0.1}, {"id": 2, "amount": 0.1}]
    )
    sub.conn.execute(
        "CREATE VIEW v AS SELECT id, CAST(amount AS VARCHAR) AS k FROM amounts"
    )
    _refused(
        sub,
        QueryShape(relation="v", agg_fn="count", agg_col=None, group_cols=("k",)),
    )


# --- 3. The audit objects ---------------------------------------------------


def _audited():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "amounts", [{"id": 1, "amount": 1}, {"id": 2, "amount": 2}]
    )
    sub.create_and_seed_table("other", [{"id": 1, "amount": 1}])
    assert sub.query_group_state(SUM) == {(): (Decimal(3), 2, 2)}
    return sub


@pytest.mark.parametrize(
    "ddl",
    [
        "CREATE TRIGGER freeze AFTER UPDATE ON _smpl_write_audit "
        "WHEN NEW.n <> OLD.n BEGIN "
        "UPDATE _smpl_write_audit SET n = OLD.n WHERE tbl = NEW.tbl; END",
        "CREATE TEMP TABLE _smpl_write_audit AS SELECT * FROM main._smpl_write_audit",
        "CREATE TEMP VIEW _smpl_write_audit AS " "SELECT 'amounts' AS tbl, 0 AS n",
        "CREATE TEMP TABLE _smpl_audit_spare (x)",
    ],
)
def test_one_statement_around_the_audit_table_refuses_every_seeded_table(ddl):
    sub = _audited()
    sub.conn.execute(ddl)
    sub.conn.commit()
    _refused(sub, SUM, REASON)
    _refused(sub, QueryShape(relation="other", agg_fn="sum", agg_col="amount"), REASON)


def test_audit_table_redefined_behind_the_adapter_refuses():
    sub = _audited()
    rows = sub.conn.execute("SELECT tbl, n FROM _smpl_write_audit").fetchall()
    sub.conn.execute("DROP TABLE _smpl_write_audit")
    sub.conn.execute("CREATE TABLE _smpl_write_audit (tbl TEXT, n INTEGER)")
    sub.conn.executemany("INSERT INTO _smpl_write_audit VALUES (?, ?)", rows)
    sub.conn.commit()
    _refused(sub, SUM, REASON)


def test_audit_counter_shadow_cannot_hide_a_later_identity_write():
    sub = _audited()
    sub.conn.execute(
        "CREATE TEMP TABLE _smpl_write_audit AS SELECT * FROM main._smpl_write_audit"
    )
    sub.conn.commit()
    with pytest.raises(SourceTypeRefused):
        sub.query_group_state(SUM)
    sub.conn.execute("UPDATE amounts SET amount = 1.0 WHERE id = 1")
    sub.conn.commit()
    _refused(sub, SUM, REASON)


def test_drop_write_recreate_identical_audit_trigger_is_not_detected():
    # Pinned known limit: a writer that deliberately manipulates the
    # adapter's audit objects. Dropping a trigger, writing and recreating
    # the byte-identical trigger leaves nothing in SQL to tell. This pins
    # the limit; it is not a guarantee.
    sub = _audited()
    (sql,) = sub.conn.execute(
        "SELECT sql FROM sqlite_master WHERE name = '_smpl_audit_update_amounts'"
    ).fetchone()
    sub.conn.execute('DROP TRIGGER "_smpl_audit_update_amounts"')
    sub.conn.execute("UPDATE amounts SET amount = 1.0 WHERE id = 1")
    sub.conn.execute(sql)
    sub.conn.commit()
    assert sub.query_group_state(SUM) == {(): (Decimal(3), 2, 2)}


# --- 4. Joins and pools read only their own columns -------------------------

A = (
    "SELECT r.name, SUM(a.amount) FROM amounts a JOIN regions r "
    "ON a.region = r.id GROUP BY r.name"
)
B = (
    "SELECT z.name, COUNT(*) FROM regions r JOIN zones z ON r.id = z.id "
    "GROUP BY z.name"
)
C = (
    "SELECT z.name, SUM(z.extra) FROM regions r JOIN zones z ON r.id = z.id "
    "GROUP BY z.name"
)


def _join_base():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "amounts",
        [{"id": 1, "region": 1, "amount": 10}],
        columns=("id", "region", "amount"),
    )
    sub.create_and_seed_table("regions", [{"id": 1, "name": "north"}])
    # Not seeded: untyped join key and name, and an INTEGER column holding
    # coerced text that only shape C reads.
    sub.conn.execute("CREATE TABLE zones (id, name, extra INTEGER)")
    sub.conn.execute("INSERT INTO zones VALUES (1, 'z', '7')")
    sub.conn.commit()
    return sub


def test_join_manager_does_not_refuse_on_a_column_the_shape_does_not_read():
    sub = _join_base()
    manager = JoinCacheManager(parse_join_sql(B, name="b").shape)
    assert sub.rebuild_join_manager(manager).values == {"z": Decimal(1)}
    reading = JoinCacheManager(parse_join_sql(C, name="c").shape)
    with pytest.raises(SourceTypeRefused) as caught:
        sub.rebuild_join_manager(reading)
    assert caught.value.reason == UNKNOWN


def test_pool_refusal_is_scoped_to_the_shapes_that_read_the_column():
    sub = _join_base()
    a = parse_join_sql(A, name="a").shape
    b = parse_join_sql(B, name="b").shape
    c = parse_join_sql(C, name="c").shape
    pool = SharedJoinAuxPool([a, b], tables={"amounts": [], "regions": [], "zones": []})
    sub.rebuild_shared_join_pool(pool)
    assert pool.caches["a"].values == {"north": Decimal(10)}
    assert pool.caches["b"].values == {"z": Decimal(1)}
    pool = SharedJoinAuxPool(
        [a, b, c], tables={"amounts": [], "regions": [], "zones": []}
    )
    with pytest.raises(SourceTypeRefused, match=UNKNOWN):
        sub.rebuild_shared_join_pool(pool)
    assert pool.caches["a"].values == {"north": Decimal(10)}
    assert pool.caches["b"].values == {"z": Decimal(1)}
    assert pool.caches["c"].values == {} and "c" in pool.invalidated_queries


# --- 5. Caller transactions -------------------------------------------------


def _seeded(**kwargs):
    sub = ColdRebuildSubstrate(sqlite3.connect(":memory:", **kwargs))
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    return sub


def _event(row_id, amount):
    return WriteEvent("amounts", new={"id": row_id, "amount": amount})


BY_REGION = QueryShape(
    relation="amounts", agg_fn="sum", agg_col="amount", group_cols=("region",)
)
BY_ZONE = QueryShape(
    relation="amounts", agg_fn="sum", agg_col="amount", group_cols=("zone",)
)


@py312
def test_autocommit_write_then_caller_rollback_is_reconciled():
    sub = _seeded(autocommit=True)
    sub.conn.execute("BEGIN")
    sub.apply_write_event(_event(2, 5), pk_col="id")
    assert sub.conn.in_transaction  # commit() was a no-op
    sub.conn.execute("ROLLBACK")
    assert sub.query_group_state(SUM) == {(): (Decimal(10), 1, 1)}
    sub.apply_write_event(_event(3, 7), pk_col="id")
    assert sub.query_group_state(SUM) == {(): (Decimal(17), 2, 2)}
    assert sub._unverified_tables == set()


@py312
def test_autocommit_write_then_caller_commit_is_kept():
    sub = _seeded(autocommit=True)
    sub.conn.execute("BEGIN")
    sub.apply_write_event(_event(2, 5), pk_col="id")
    sub.conn.execute("COMMIT")
    assert sub.query_group_state(SUM) == {(): (Decimal(15), 2, 2)}
    assert sub._pending_reads == {} and sub._unverified_tables == set()


@py312
def test_autocommit_pending_read_and_write_then_caller_rollback():
    sub = _seeded(autocommit=True)
    sub.conn.execute("BEGIN")
    sub.query_group_state(BY_REGION)
    sub.apply_write_event(_event(2, 5), pk_col="id")
    sub.conn.execute("ROLLBACK")
    assert sub.query_group_state(SUM) == {(): (Decimal(10), 1, 1)}
    assert sub._table_columns["amounts"] == ("id", "amount")
    assert sub._unverified_tables == set()


@py312
def test_autocommit_write_rollback_then_foreign_identity_write_is_refused():
    sub = _seeded(autocommit=True)
    sub.conn.execute("BEGIN")
    sub.apply_write_event(_event(2, 5), pk_col="id")
    sub.conn.execute("ROLLBACK")
    sub.conn.execute("UPDATE amounts SET amount = 10.0 WHERE id = 1")
    _refused(sub, SUM, REASON)


def test_two_pending_reads_with_the_second_rolled_back_are_reconciled():
    sub = _seeded()
    sub.conn.execute("BEGIN")
    sub.query_group_state(BY_REGION)
    sub.conn.execute("SAVEPOINT s2")
    sub.query_group_state(BY_ZONE)
    sub.conn.execute("ROLLBACK TO s2")
    sub.conn.execute("COMMIT")
    assert sub.query_group_state(SUM) == {(): (Decimal(10), 1, 1)}
    assert sub._table_columns["amounts"] == ("id", "amount", "region")
    assert sub._unverified_tables == set() and sub._pending_reads == {}


def test_two_pending_reads_both_rolled_back_are_reconciled():
    sub = _seeded()
    sub.conn.execute("BEGIN")
    sub.query_group_state(BY_REGION)
    sub.query_group_state(BY_ZONE)
    sub.conn.execute("ROLLBACK")
    assert sub.query_group_state(SUM) == {(): (Decimal(10), 1, 1)}
    assert sub._table_columns["amounts"] == ("id", "amount")
    assert sub._unverified_tables == set()


def test_partly_rolled_back_reads_then_a_full_rollback_are_reconciled():
    sub = _seeded()
    sub.conn.execute("BEGIN")
    sub.query_group_state(BY_REGION)
    sub.conn.execute("SAVEPOINT s2")
    sub.query_group_state(BY_ZONE)
    sub.conn.execute("ROLLBACK TO s2")
    # Still inside the caller's transaction: the first read stays pending.
    assert sub.query_group_state(SUM) == {(): (Decimal(10), 1, 1)}
    assert sub._table_columns["amounts"] == ("id", "amount", "region")
    sub.conn.execute("ROLLBACK")
    assert sub.query_group_state(SUM) == {(): (Decimal(10), 1, 1)}
    assert sub._table_columns["amounts"] == ("id", "amount")
    assert sub._unverified_tables == set() and sub._pending_reads == {}


def test_audit_trigger_freeze_then_adapter_write_then_identity_write_is_refused():
    # No read between the DDL and the adapter's write: the write does not
    # compare the audit objects, the next read does.
    sub = _audited()
    sub.conn.execute(
        "CREATE TRIGGER freeze AFTER UPDATE ON _smpl_write_audit "
        "WHEN NEW.n <> OLD.n BEGIN "
        "UPDATE _smpl_write_audit SET n = OLD.n WHERE tbl = NEW.tbl; END"
    )
    sub.conn.commit()
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 3, "amount": 4}), pk_col="id"
    )
    sub.conn.execute("UPDATE amounts SET amount = 1.0 WHERE id = 1")
    sub.conn.commit()
    _refused(sub, SUM, REASON)
