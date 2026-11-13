# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Provenance gaps found in the first review of PR #62.

- A relation is judged as SQLite resolves its name: temp, then main, then
  attached schemas in attach order. A view anywhere is unknown provenance.
- Any trigger or view other than the adapter's own audit triggers that
  names the audit table refuses every seeded table, and the adapter's
  triggers must carry exactly the adapter's SQL.
- Each adapter write records ``seen = n`` in its own transaction, so a
  rolled-back write replayed by someone else is not taken for the
  adapter's.
- A non-BINARY collation on a table the adapter did not seed makes its
  text columns unknown provenance.
- The chain of pending operations is bounded.
"""

from decimal import Decimal
import sqlite3
import sys

import pytest

from smplcache import QueryShape, SourceTypeRefused, WriteEvent
from smplcache.substrate import _AUDIT_COLUMNS, HAS_DUCKDB, ColdRebuildSubstrate

REASON = "unobserved_write_unverified_source"
UNKNOWN = "unknown_source_provenance"
SUM = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
OTHER = QueryShape(relation="other", agg_fn="sum", agg_col="amount")
duckdb_only = pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")
py312 = pytest.mark.skipif(sys.version_info < (3, 12), reason="autocommit= is 3.12+")


def _refused(sub, shape, reason=UNKNOWN):
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(shape)
    assert caught.value.reason == reason


def _external(statements, conn=None):
    sub = ColdRebuildSubstrate(conn) if conn is not None else ColdRebuildSubstrate()
    for statement in statements:
        sub.conn.execute(statement)
    sub.conn.commit()
    return sub


def _sum(col="v"):
    return QueryShape(relation="t", agg_fn="sum", agg_col=col)


def _count_by(col="v"):
    return QueryShape(relation="t", agg_fn="count", agg_col=None, group_cols=(col,))


# --- F1. Name resolution ----------------------------------------------------


@pytest.mark.parametrize(
    "statements, shape",
    [
        (
            [
                "CREATE TABLE aux.base (id, a INTEGER)",
                "INSERT INTO aux.base VALUES (1, '20'), (2, 5)",
                "CREATE VIEW aux.t AS SELECT id, a + 0 AS v FROM aux.base",
            ],
            _sum(),
        ),
        (
            [
                "CREATE TABLE aux.base (id, k TEXT)",
                "INSERT INTO aux.base VALUES (1, 1), (2, '1')",
                "CREATE VIEW aux.t AS SELECT id, k || '' AS v FROM aux.base",
            ],
            _count_by(),
        ),
    ],
)
def test_view_in_an_attached_schema_is_unknown_provenance(statements, shape):
    sub = _external(["ATTACH ':memory:' AS aux", *statements])
    _refused(sub, shape)


def test_attached_plain_table_is_judged_by_its_own_definition():
    sub = _external(
        [
            "ATTACH ':memory:' AS aux",
            "CREATE TABLE aux.t (id, v)",
            "INSERT INTO aux.t VALUES (1, 20), (2, 5)",
        ]
    )
    assert sub.query_group_state(_sum()) == {(): (Decimal(25), 2, 2)}
    sub.conn.execute("CREATE TABLE aux.s (id, v TEXT)")
    sub.conn.execute("INSERT INTO aux.s VALUES (1, 'x'), (2, 1)")
    sub.conn.commit()
    _refused(
        sub,
        QueryShape(relation="s", agg_fn="count", agg_col=None, group_cols=("v",)),
    )


def test_attached_strict_any_column_is_checked_value_by_value():
    # The STRICT flag is the resolved table's, wherever it lives.
    sub = _external(
        [
            "ATTACH ':memory:' AS aux",
            "CREATE TABLE aux.t (id INTEGER, v ANY) STRICT",
            "INSERT INTO aux.t VALUES (1, 20), (2, 5)",
        ]
    )
    assert sub.query_group_state(_sum()) == {(): (Decimal(25), 2, 2)}


@pytest.mark.parametrize(
    "temp_ddl, main_ddl, refused",
    [
        ("CREATE TEMP TABLE t (id, v)", "CREATE TABLE main.t (id, v INTEGER)", False),
        ("CREATE TEMP TABLE t (id, v INTEGER)", "CREATE TABLE main.t (id, v)", True),
    ],
)
def test_temp_table_shadowing_main_is_judged_by_the_temp_table(
    temp_ddl, main_ddl, refused
):
    sub = _external(
        [
            main_ddl,
            "INSERT INTO main.t VALUES (1, 1)",
            temp_ddl,
            "INSERT INTO temp.t VALUES (1, 20), (2, 5)",
        ]
    )
    if refused:
        _refused(sub, _sum())
    else:
        assert sub.query_group_state(_sum()) == {(): (Decimal(25), 2, 2)}


def test_name_in_two_attached_schemas_resolves_in_attach_order():
    # aux1 is attached first, so ``t`` is aux1's view, not aux2's table.
    view_first = [
        "ATTACH ':memory:' AS aux1",
        "ATTACH ':memory:' AS aux2",
        "CREATE TABLE aux2.t (id, v)",
        "INSERT INTO aux2.t VALUES (1, 20)",
        "CREATE TABLE aux1.base (id, v)",
        "INSERT INTO aux1.base VALUES (1, 20)",
        "CREATE VIEW aux1.t AS SELECT id, v FROM aux1.base",
    ]
    _refused(_external(view_first), _sum())
    # And the value probe reads the resolved table: aux1's numeric text.
    probe = [
        "ATTACH ':memory:' AS aux1",
        "ATTACH ':memory:' AS aux2",
        "CREATE TABLE aux2.t (id, v TEXT)",
        "INSERT INTO aux2.t VALUES (1, 'x')",
        "CREATE TABLE aux1.t (id, v TEXT)",
        "INSERT INTO aux1.t VALUES (1, 1), (2, 'x')",
    ]
    _refused(_external(probe), _count_by())
    table_first = [
        "ATTACH ':memory:' AS aux2",
        "ATTACH ':memory:' AS aux1",
        *view_first[2:],
    ]
    assert _external(table_first).query_group_state(_sum()) == {(): (Decimal(20), 1, 1)}


# --- F2. Anything else that names the audit table ---------------------------


def _audited(**kwargs):
    sub = ColdRebuildSubstrate(sqlite3.connect(":memory:", **kwargs))
    sub.create_and_seed_table(
        "amounts", [{"id": 1, "amount": 1}, {"id": 2, "amount": 2}]
    )
    sub.create_and_seed_table("other", [{"id": 1, "amount": 1}])
    assert sub.query_group_state(SUM) == {(): (Decimal(3), 2, 2)}
    return sub


@pytest.mark.parametrize(
    "ddl",
    [
        # The reviewer's repro: a lasting temp trigger on another table.
        # SQLite forbids schema-qualified DML targets inside a trigger body.
        "CREATE TEMP TRIGGER rw AFTER INSERT ON main.other BEGIN "
        "UPDATE amounts SET amount = 1.0 WHERE id = 1; "
        "UPDATE _smpl_write_audit SET n = n - 1 WHERE tbl = 'amounts'; END",
        # The same from main, on a table the adapter did not seed.
        "CREATE TABLE side (x); CREATE TRIGGER rw AFTER INSERT ON side BEGIN "
        "UPDATE amounts SET amount = 1.0 WHERE id = 1; "
        "UPDATE _smpl_write_audit SET n = n - 1 WHERE tbl = 'amounts'; END",
        # An INSTEAD OF trigger on a view over the audit table.
        "CREATE VIEW av AS SELECT * FROM _smpl_write_audit; "
        "CREATE TRIGGER rw INSTEAD OF INSERT ON av BEGIN "
        "UPDATE amounts SET amount = 1.0 WHERE id = 1; "
        "UPDATE _smpl_write_audit SET n = n - 1 WHERE tbl = 'amounts'; END",
        # A view that names it, alone.
        "CREATE TEMP VIEW peek AS SELECT n FROM main._SMPL_WRITE_AUDIT",
    ],
)
def test_trigger_or_view_naming_the_audit_table_refuses_every_seeded_table(ddl):
    sub = _audited()
    sub.conn.executescript(ddl)
    sub.conn.commit()
    for fire in (
        "INSERT INTO other VALUES (9, 9)",
        "INSERT INTO side VALUES (1)",
        "INSERT INTO av VALUES ('x', 0)",
    ):
        try:
            sub.conn.execute(fire)
        except sqlite3.OperationalError:
            pass  # that object is not part of this case
    sub.conn.commit()
    _refused(sub, SUM, REASON)
    _refused(sub, OTHER, REASON)


def test_adapter_named_trigger_with_another_body_refuses_every_seeded_table():
    # Named like the adapter's trigger on ``other``, but rewinding amounts.
    sub = _audited()
    sub.conn.executescript(
        'DROP TRIGGER "_smpl_audit_insert_other"; '
        'CREATE TRIGGER "_smpl_audit_insert_other" AFTER INSERT ON "other" '
        "BEGIN UPDATE \"_smpl_write_audit\" SET n = n + 1 WHERE tbl = 'other'; "
        "UPDATE amounts SET amount = 1.0 WHERE id = 1; "
        "UPDATE \"_smpl_write_audit\" SET n = n - 1 WHERE tbl = 'amounts'; END"
    )
    sub.conn.execute("INSERT INTO other VALUES (9, 9)")
    sub.conn.commit()
    _refused(sub, SUM, REASON)


def test_adapter_trigger_on_the_wrong_table_refuses_every_seeded_table():
    # The adapter's exact name and body, but on another table.
    sub = _audited()
    (sql,) = sub.conn.execute(
        "SELECT sql FROM sqlite_master WHERE name = '_smpl_audit_update_amounts'"
    ).fetchone()
    sub.conn.execute('DROP TRIGGER "_smpl_audit_update_amounts"')
    sub.conn.execute("CREATE TABLE side (x)")
    sub.conn.execute(sql.replace('ON "amounts"', 'ON "side"'))
    sub.conn.commit()
    _refused(sub, OTHER, REASON)


@pytest.mark.parametrize(
    "statements",
    [
        # A temporary copy with the adapter's exact DDL is still not main's.
        [f'CREATE TEMP TABLE "_smpl_write_audit" {_AUDIT_COLUMNS}'],
        # Attached schemas are looked at too.
        [
            "ATTACH ':memory:' AS aux",
            "CREATE TABLE aux._smpl_write_audit (tbl TEXT PRIMARY KEY, n INTEGER)",
        ],
        [
            "ATTACH ':memory:' AS aux",
            "CREATE TABLE aux.base (x)",
            "CREATE VIEW aux.peek AS SELECT x AS _smpl_write_audit FROM aux.base",
        ],
    ],
)
def test_audit_lookalikes_outside_main_refuse_every_seeded_table(statements):
    sub = _audited()
    for statement in statements:
        sub.conn.execute(statement)
    # ATTACH alone moves no change counter: any later write makes the next
    # read compare the audit objects.
    sub.conn.execute("INSERT INTO other VALUES (9, 9)")
    sub.conn.commit()
    _refused(sub, SUM, REASON)


def test_audit_objects_intact_with_several_seeded_tables_and_writes():
    # No over-refusal: the adapter's own triggers are recognised.
    sub = _audited()
    sub.apply_write_event(WriteEvent("other", new={"id": 2, "amount": 4}), pk_col="id")
    sub.conn.execute("CREATE TEMP TABLE scratch (x)")
    sub.conn.execute("CREATE VIEW unrelated AS SELECT 1 AS one")
    sub.conn.commit()
    assert sub.query_group_state(SUM) == {(): (Decimal(3), 2, 2)}
    assert sub.query_group_state(OTHER) == {(): (Decimal(5), 2, 2)}


# --- F3. Rollback, then a foreign replay ------------------------------------


def _amounts(**kwargs):
    sub = ColdRebuildSubstrate(sqlite3.connect(":memory:", **kwargs))
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    return sub


def _update(row_id, old, new):
    return WriteEvent(
        "amounts", old={"id": row_id, "amount": old}, new={"id": row_id, "amount": new}
    )


def _insert(row_id, amount, rel="amounts"):
    return WriteEvent(rel, new={"id": row_id, "amount": amount})


@py312
@pytest.mark.parametrize(
    "event, replay",
    [
        (_update(1, 10, 5), "UPDATE amounts SET amount = 5.0 WHERE id = 1"),
        (_insert(2, 5), "INSERT INTO amounts VALUES (2, '5')"),
        (_insert(2, 5), "INSERT INTO amounts VALUES (2, 5.0)"),
        (_insert(2, 5), "INSERT INTO amounts VALUES (2, 6)"),
    ],
)
def test_autocommit_rollback_then_foreign_replay_is_refused(event, replay):
    sub = _amounts(autocommit=True)
    sub.conn.execute("BEGIN")
    sub.apply_write_event(event, pk_col="id")
    sub.conn.execute("ROLLBACK")
    sub.conn.execute(replay)
    _refused(sub, SUM, REASON)


@py312
def test_autocommit_rollback_then_replay_from_another_connection_is_refused(
    tmp_path,
):
    path = str(tmp_path / "db.sqlite")
    sub = ColdRebuildSubstrate(sqlite3.connect(path, autocommit=True))
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    sub.conn.execute("BEGIN")
    sub.apply_write_event(_update(1, 10, 5), pk_col="id")
    sub.conn.execute("ROLLBACK")
    other = sqlite3.connect(path)
    other.execute("UPDATE amounts SET amount = 5.0 WHERE id = 1")
    other.commit()
    other.close()
    _refused(sub, SUM, REASON)


@py312
def test_autocommit_partial_rollback_then_foreign_replay_is_refused():
    sub = _amounts(autocommit=True)
    sub.conn.execute("BEGIN")
    sub.apply_write_event(_insert(2, 5), pk_col="id")
    sub.conn.execute("SAVEPOINT sp")
    sub.apply_write_event(_insert(3, 7), pk_col="id")
    sub.conn.execute("ROLLBACK TO sp")
    sub.conn.execute("INSERT INTO amounts VALUES (3, 7.0)")
    sub.conn.execute("COMMIT")
    _refused(sub, SUM, REASON)


@py312
def test_autocommit_partial_rollback_without_replay_is_reconciled():
    sub = _amounts(autocommit=True)
    sub.conn.execute("BEGIN")
    sub.apply_write_event(_insert(2, 5), pk_col="id")
    sub.conn.execute("SAVEPOINT sp")
    sub.apply_write_event(_insert(3, 7), pk_col="id")
    sub.conn.execute("ROLLBACK TO sp")
    sub.conn.execute("COMMIT")
    assert sub.query_group_state(SUM) == {(): (Decimal(15), 2, 2)}
    assert sub._unverified_tables == set()


@py312
def test_autocommit_rollback_then_foreign_write_to_another_table():
    # Same counter delta on another seeded table: that table is refused,
    # and the rolled-back one is restored, not mistaken for the replay.
    sub = _amounts(autocommit=True)
    sub.create_and_seed_table("other", [{"id": 1, "amount": 1}])
    sub.conn.execute("BEGIN")
    sub.apply_write_event(_insert(2, 5), pk_col="id")
    sub.conn.execute("ROLLBACK")
    sub.conn.execute("INSERT INTO other VALUES (2, 5.0)")
    assert sub.query_group_state(SUM) == {(): (Decimal(10), 1, 1)}
    _refused(sub, OTHER, REASON)


@pytest.mark.parametrize("isolation_level", ["", None])
def test_legacy_caller_transaction_then_foreign_replay_is_refused(isolation_level):
    # Legacy transaction control: the adapter's commit() commits the
    # caller's transaction too, so the caller has nothing left to roll
    # back, and a replay is a foreign write like any other.
    sub = _amounts(isolation_level=isolation_level)
    sub.conn.execute("BEGIN")
    sub.apply_write_event(_update(1, 10, 5), pk_col="id")
    assert not sub.conn.in_transaction
    sub.conn.rollback()
    sub.conn.execute("UPDATE amounts SET amount = 5.0 WHERE id = 1")
    sub.conn.commit()
    _refused(sub, SUM, REASON)


def _audit_row(sub, rel="amounts"):
    return sub.conn.execute(
        "SELECT n, seen FROM _smpl_write_audit WHERE tbl = ?", (rel,)
    ).fetchone()


@py312
@pytest.mark.parametrize("on_file", [True, False])
def test_seen_follows_adapter_writes_in_their_transaction(tmp_path, on_file):
    # On a file every adapter write records ``seen = n``. In memory only a
    # write inside a transaction the caller owns does (nothing can reopen
    # the database, and the adapter's own commit cannot be rolled back):
    # the adapter-owned hot path keeps main's cost.
    target = str(tmp_path / "db.sqlite") if on_file else ":memory:"
    sub = ColdRebuildSubstrate(sqlite3.connect(target, autocommit=True))
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    assert _audit_row(sub) == (0, 0)
    sub.apply_write_event(_insert(2, 5), pk_col="id")
    assert _audit_row(sub) == ((1, 1) if on_file else (1, 0))
    sub.conn.execute("BEGIN")
    sub.apply_write_event(_insert(3, 7), pk_col="id")
    assert _audit_row(sub) == (2, 2)
    sub.conn.execute("ROLLBACK")
    assert _audit_row(sub) == ((1, 1) if on_file else (1, 0))
    assert sub.query_group_state(SUM) == {(): (Decimal(15), 2, 2)}


def test_seen_moved_behind_the_adapter_refuses():
    sub = _amounts()
    sub.conn.execute("UPDATE _smpl_write_audit SET seen = seen + 1")
    sub.conn.commit()
    _refused(sub, SUM, REASON)


def test_write_found_behind_the_adapter_is_recorded_in_seen(tmp_path):
    # The adapter's own next write does not launder a foreign one.
    sub = ColdRebuildSubstrate(sqlite3.connect(str(tmp_path / "db.sqlite")))
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    sub.conn.execute("UPDATE amounts SET amount = 10.0 WHERE id = 1")
    sub.conn.commit()
    sub.apply_write_event(_insert(2, 5), pk_col="id")
    _refused(sub, SUM, REASON)
    assert _audit_row(sub)[1] == -1


# --- F4. Collations ---------------------------------------------------------


@pytest.mark.parametrize(
    "ddl, rows",
    [
        ("CREATE TABLE t (id, v TEXT COLLATE NOCASE)", "(1, 'a'), (2, 'A')"),
        ("CREATE TABLE t (id, v TEXT COLLATE RTRIM)", "(1, 'a'), (2, 'a ')"),
        ("CREATE TABLE t (id, v COLLATE nocase)", "(1, 'a'), (2, 'A')"),
        ('CREATE TABLE t (id, v VARCHAR(5) COLLATE "NoCase")', "(1, 'a'), (2, 'A')"),
    ],
)
def test_non_binary_collation_on_an_unseeded_table_is_unknown(ddl, rows):
    sub = _external([ddl, f"INSERT INTO t VALUES {rows}"])
    _refused(sub, _count_by())


def test_registered_collation_cannot_hide_numeric_text():
    conn = sqlite3.connect(":memory:")
    conn.create_collation("same", lambda a, b: 0)
    sub = _external(
        [
            "CREATE TABLE t (id, v TEXT COLLATE same)",
            "INSERT INTO t VALUES (1, 'abc'), (2, 1)",
        ],
        conn=conn,
    )
    _refused(sub, _count_by())


def test_numeric_text_probe_compares_with_binary():
    # The probe itself is BINARY: an equal-everything collation on the
    # column does not fold the written 1 into 'abc'.
    conn = sqlite3.connect(":memory:")
    conn.create_collation("same", lambda a, b: 0)
    sub = _external(
        [
            "CREATE TABLE t (id, v TEXT COLLATE same)",
            "INSERT INTO t VALUES (1, 'abc'), (2, 1)",
        ],
        conn=conn,
    )
    assert sub._has_numeric_text("main", "t", "v")


@pytest.mark.parametrize("spelled", ["BINARY", '"binary"', "[Binary]"])
def test_binary_collation_spelled_out_is_certified(spelled):
    sub = _external(
        [
            f"CREATE TABLE t (id, v TEXT COLLATE {spelled})",
            "INSERT INTO t VALUES (1, 'a'), (2, 'A')",
        ]
    )
    assert sub.query_group_state(_count_by()) == {"A": (0, 1, 1), "a": (0, 1, 1)}


# --- F5. The pending chain is bounded ---------------------------------------


@py312
def test_many_writes_then_full_rollback_is_reconciled():
    sub = _amounts(autocommit=True)
    sub.conn.execute("BEGIN")
    for i in range(100):
        sub.apply_write_event(_insert(100 + i, i), pk_col="id")
        assert len(sub._pending_reads["amounts"]) <= 33
    sub.conn.execute("ROLLBACK")
    assert sub.query_group_state(SUM) == {(): (Decimal(10), 1, 1)}
    assert sub._unverified_tables == set() and sub._pending_reads == {}


@py312
def test_many_writes_then_commit_is_kept():
    sub = _amounts(autocommit=True)
    sub.conn.execute("BEGIN")
    for i in range(100):
        sub.apply_write_event(_insert(100 + i, i), pk_col="id")
    sub.conn.execute("COMMIT")
    assert sub.query_group_state(SUM) == {(): (Decimal(10 + 4950), 101, 101)}
    assert sub._unverified_tables == set() and sub._pending_reads == {}


@py312
def test_rollback_to_a_point_older_than_the_kept_window_refuses_until_reseed():
    sub = _amounts(autocommit=True)
    sub.conn.execute("BEGIN")
    for i in range(100):
        if i == 10:
            sub.conn.execute("SAVEPOINT early")
        sub.apply_write_event(_insert(100 + i, i), pk_col="id")
    sub.conn.execute("ROLLBACK TO early")
    sub.conn.execute("COMMIT")
    _refused(sub, SUM, REASON)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    assert sub.query_group_state(SUM) == {(): (Decimal(10), 1, 1)}


@py312
def test_rollback_inside_the_kept_window_is_reconciled():
    sub = _amounts(autocommit=True)
    sub.conn.execute("BEGIN")
    for i in range(100):
        if i == 90:
            sub.conn.execute("SAVEPOINT late")
        sub.apply_write_event(_insert(100 + i, i), pk_col="id")
    sub.conn.execute("ROLLBACK TO late")
    sub.conn.execute("COMMIT")
    assert sub.query_group_state(SUM) == {(): (Decimal(10 + sum(range(90))), 91, 91)}
    assert sub._unverified_tables == set()


# --- F6. Over-refusal pins --------------------------------------------------


@pytest.mark.parametrize(
    "declared", ["VARCHAR(10)", "CHARACTER(5)", "NCHAR(3)", "CLOB", "BLOB"]
)
def test_plain_text_in_text_or_blob_declared_columns_is_certified(declared):
    sub = _external(
        [
            f"CREATE TABLE t (id, v {declared})",
            "INSERT INTO t VALUES (1, 'ab'), (2, 'cd'), (3, 'ab')",
        ]
    )
    assert sub.query_group_state(_count_by()) == {"ab": (0, 2, 2), "cd": (0, 1, 1)}


def test_sum_over_blob_declared_integers_is_certified():
    sub = _external(
        ["CREATE TABLE t (id, v BLOB)", "INSERT INTO t VALUES (1, 20), (2, 5)"]
    )
    assert sub.query_group_state(_sum()) == {(): (Decimal(25), 2, 2)}


@duckdb_only
def test_duckdb_unseeded_integer_column_is_unknown_even_with_integer_values():
    # The per-value kind check alone would certify these integers.
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.conn.execute("CREATE TABLE t (id INTEGER, v INTEGER)")
    sub.conn.execute("INSERT INTO t VALUES (1, 20), (2, 5)")
    _refused(sub, _sum())
    assert sub._unknown_provenance("t", {"v"})


# --- PR #56 review 5, M3: a refused pool rebuild leaves nothing servable ---

_POOL_A = (
    "SELECT c.tier, SUM(o.amount) FROM orders o JOIN customers c "
    "ON o.customer_id = c.id GROUP BY c.tier"
)
_POOL_B = (
    "SELECT c.tier, COUNT(*) FROM orders o JOIN customers c "
    "ON o.customer_id = c.id GROUP BY c.tier"
)


def _stale_pool():
    from smplcache import SharedJoinAuxPool, parse_join_sql

    tables = {
        "orders": [{"id": 9, "customer_id": 10, "amount": Decimal(1)}],
        "customers": [{"id": 10, "tier": "gold"}],
    }
    shapes = [
        parse_join_sql(_POOL_A, name="a").shape,
        parse_join_sql(_POOL_B, name="b").shape,
    ]
    pool = SharedJoinAuxPool(shapes, tables=tables)
    assert pool.caches["a"].values == {"gold": Decimal(1)}
    return pool


def _unseeded_typed_join():
    return _external(
        [
            "CREATE TABLE orders(id INTEGER, customer_id INTEGER, amount INTEGER)",
            "CREATE TABLE customers(id INTEGER, tier TEXT)",
            "INSERT INTO orders VALUES (1, 10, 5)",
            "INSERT INTO customers VALUES (10, 'gold')",
        ]
    )


def test_refused_pool_rebuild_invalidates_every_refused_shape_with_its_reason():
    pool = _stale_pool()
    sub = _unseeded_typed_join()
    with pytest.raises(SourceTypeRefused, match=UNKNOWN):
        sub.rebuild_shared_join_pool(pool)
    for name in ("a", "b"):
        assert pool.caches[name].values == {}
        assert pool.caches[name].uncacheable_reason == UNKNOWN
        assert name in pool.invalidated_queries


def test_refused_pool_shape_rebuild_invalidates_that_shape():
    pool = _stale_pool()
    sub = _unseeded_typed_join()
    with pytest.raises(SourceTypeRefused, match=UNKNOWN):
        sub.rebuild_pool_shape(pool, "a")
    assert pool.caches["a"].values == {}
    assert pool.caches["a"].uncacheable_reason == UNKNOWN
    assert "a" in pool.invalidated_queries
