# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""The adapter's bookkeeping moves with the database, or not at all.

- A write, a reseed or a cold read that fails leaves the column lists, the
  exact-decimal and float column sets, the written-behind-the-adapter marks
  and the fingerprints as they were before it.
- A failure inside the caller's own open transaction is undone by a
  savepoint on SQLite. Where none can be taken (DuckDB), what the adapter
  knew is restored and the table is compared again before it is trusted.
- The table definition a fingerprint carries is the table the adapter's
  SQL resolves, with its collations and constraints.
- A fingerprint that cannot be taken is an error or a refusal, never a pass.
"""

from decimal import Decimal
import sqlite3

import pytest

from smplcache import (
    FloatNotExact,
    QueryShape,
    SortedMultisetExtremumCache,
    SourceTypeRefused,
    WriteEvent,
)
from smplcache.substrate import HAS_DUCKDB, ColdRebuildSubstrate

REASON = "unobserved_write_unverified_source"
SUM = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
MAX = QueryShape(relation="amounts", agg_fn="max", agg_col="amount")
SUM_N = QueryShape(relation="amounts", agg_fn="sum", agg_col="n")
BY_NAME = QueryShape(
    relation="amounts", agg_fn="sum", agg_col="n", group_cols=("name",)
)
COUNT = QueryShape(relation="amounts", agg_fn="count", agg_col=None)
BACKENDS = ["sqlite", "duckdb"]
duckdb_only = pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")


def _sub(backend):
    if backend == "duckdb" and not HAS_DUCKDB:
        pytest.skip("duckdb not installed")
    return ColdRebuildSubstrate(backend=backend)


def _stored_columns(sub, table="amounts"):
    return [d[0] for d in sub.conn.execute(f"SELECT * FROM {table}").description]


FLOATS = [{"id": 1, "amount": 0.1}, {"id": 2, "amount": 0.2}]
UNBINDABLE_RESEED = [
    {"id": 1, "amount": Decimal("0.5")},
    {"id": 2, "amount": Decimal("0.5"), "tags": object()},
]


# --- A failed reseed -------------------------------------------------------


@pytest.mark.parametrize("backend", BACKENDS)
def test_failed_reseed_leaves_the_old_float_rows_refused(backend):
    sub = _sub(backend)
    sub.create_and_seed_table("amounts", FLOATS)
    with pytest.raises(Exception) as failed:
        sub.create_and_seed_table("amounts", UNBINDABLE_RESEED)
    assert not isinstance(failed.value, SourceTypeRefused)
    stored = sub.conn.execute("SELECT amount FROM amounts ORDER BY id").fetchall()
    assert stored == [(0.1,), (0.2,)]
    assert sub._table_decimal_cols["amounts"] == set()
    assert sub._table_float_cols["amounts"] == {"amount"}
    assert sub._table_columns["amounts"] == ("id", "amount")
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)
    with pytest.raises(FloatNotExact):
        sub.rebuild_extremum_cache(SortedMultisetExtremumCache(MAX))


@pytest.mark.parametrize("backend", BACKENDS)
def test_failed_reseed_does_not_clear_a_written_behind_mark(backend):
    sub = _sub(backend)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10, "n": 1}])
    sub.conn.execute("UPDATE amounts SET n = 2")
    if backend == "sqlite":
        sub.conn.commit()
    with pytest.raises(SourceTypeRefused):
        sub.query_group_state(SUM_N)
    with pytest.raises(Exception):
        sub.create_and_seed_table(
            "amounts", [{"id": 1, "amount": 10, "n": 1, "tags": object()}]
        )
    assert sub._unverified_tables == {"amounts"}
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(SUM_N)
    assert caught.value.reason == REASON


def test_sqlite_reseed_that_fails_to_commit_keeps_the_old_metadata():
    conn = _FailingCommit(sqlite3.connect(":memory:"))
    sub = ColdRebuildSubstrate(connection=conn)
    sub.create_and_seed_table("amounts", FLOATS, pk_col="id")
    conn.armed = True
    with pytest.raises(sqlite3.OperationalError):
        sub.create_and_seed_table(
            "amounts", [{"key": 1, "amount": Decimal("0.5")}], pk_col="key"
        )
    assert sub._table_pk_cols["amounts"] == "id"
    assert sub._table_col_types["amounts"] == {"id": "INTEGER", "amount": "REAL"}
    assert sub._predicate_kinds["amounts"]["amount"] == {"float"}
    with pytest.raises(FloatNotExact):
        sub.rebuild_extremum_cache(SortedMultisetExtremumCache(MAX))


class _FailingCommit:
    """A connection whose next explicit COMMIT fails."""

    def __init__(self, conn):
        self._conn, self.armed = conn, False

    def execute(self, sql, *args):
        if sql == "COMMIT" and self.armed:
            self.armed = False
            raise sqlite3.OperationalError("disk I/O error")
        return self._conn.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self._conn, name)


# --- A failed write --------------------------------------------------------


@pytest.mark.parametrize("backend", BACKENDS)
def test_failed_write_does_not_leave_a_column_the_table_lacks(backend):
    sub = _sub(backend)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    with pytest.raises(Exception):
        sub.apply_write_event(
            WriteEvent("amounts", new={"id": 2, "amount": 5, "note": object()}),
            pk_col="id",
        )
    assert sub._table_columns["amounts"] == ("id", "amount")
    assert "note" not in sub._table_col_types["amounts"]
    assert "note" not in sub._predicate_kinds["amounts"]
    assert _stored_columns(sub) == ["id", "amount"]
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 3, "amount": 5, "note": "x"}), pk_col="id"
    )
    assert _stored_columns(sub) == ["id", "amount", "note"]
    assert sub.query_group_state(SUM) == {(): (Decimal(15), 2, 2)}
    assert sub._unverified_tables == set()


@duckdb_only
def test_duckdb_value_rejected_after_a_column_was_added_recovers():
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.create_and_seed_table("t", [{"id": 1, "flag": True}])
    with pytest.raises(Exception):
        sub.apply_write_event(
            WriteEvent("t", new={"id": 2, "flag": Decimal("0.1"), "note": "a"}),
            pk_col="id",
        )
    assert sub._table_columns["t"] == ("id", "flag")
    assert sub._table_decimal_cols["t"] == set()
    assert sub._predicate_kinds["t"]["flag"] == {"bool"}
    sub.apply_write_event(
        WriteEvent("t", new={"id": 3, "flag": False, "note": "b"}), pk_col="id"
    )
    assert sub.conn.execute("SELECT * FROM t ORDER BY id").fetchall() == [
        (1, True, None),
        (3, False, "b"),
    ]
    count = QueryShape(relation="t", agg_fn="count", agg_col=None)
    assert sub.query_group_state(count) == {(): (Decimal(0), 2, 2)}


def test_failed_write_does_not_keep_a_float_mark_for_a_value_never_stored():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    with pytest.raises(Exception):
        sub.apply_write_event(
            WriteEvent("amounts", new={"id": 2, "amount": 0.25, "note": object()}),
            pk_col="id",
        )
    assert sub._table_float_cols["amounts"] == set()
    assert sub.query_group_state(SUM) == {(): (Decimal("0.5"), 1, 1)}


# --- A failure inside the caller's own transaction -------------------------


def test_sqlite_failed_write_in_the_callers_transaction_is_undone_alone():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    sub.create_and_seed_table("logs", [{"id": 1}])
    sub.conn.execute("INSERT INTO logs VALUES (2)")  # opens the caller's transaction
    assert sub.conn.in_transaction
    with pytest.raises(Exception):
        sub.apply_write_event(
            WriteEvent("amounts", new={"id": 2, "amount": 5, "note": object()}),
            pk_col="id",
        )
    # The adapter's own statements are undone; the caller's are not.
    assert sub.conn.in_transaction
    assert sub._table_columns["amounts"] == ("id", "amount")
    assert _stored_columns(sub) == ["id", "amount"]
    sub.conn.commit()
    assert sub.conn.execute("SELECT count(*) FROM logs").fetchall() == [(2,)]
    assert sub.query_group_state(SUM) == {(): (Decimal(10), 1, 1)}
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 3, "amount": 5, "note": "x"}), pk_col="id"
    )
    assert sub.query_group_state(SUM) == {(): (Decimal(15), 2, 2)}


class _NoSavepoint:
    """A connection on which savepoints are not available."""

    def __init__(self, conn):
        self._conn = conn

    def execute(self, sql, *args):
        if sql.startswith("SAVEPOINT"):
            raise sqlite3.OperationalError("savepoints are disabled")
        return self._conn.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self._conn, name)


def test_sqlite_failed_write_that_cannot_be_undone_is_compared_again():
    conn = _NoSavepoint(sqlite3.connect(":memory:"))
    sub = ColdRebuildSubstrate(connection=conn)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    sub.create_and_seed_table("logs", [{"id": 1}])
    conn.execute("INSERT INTO logs VALUES (2)")
    with pytest.raises(Exception):
        sub.apply_write_event(
            WriteEvent("amounts", new={"id": 2, "amount": 5, "note": object()}),
            pk_col="id",
        )
    # Not undone: metadata is what it was, and the table is not trusted
    # until it has been compared again.
    assert sub._table_columns["amounts"] == ("id", "amount")
    assert "amounts" not in sub._verified_tokens
    conn.commit()  # keeps the column the failed write had added
    assert _stored_columns(sub) == ["id", "amount", "note"]
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(SUM)
    assert caught.value.reason == REASON


@duckdb_only
def test_duckdb_failed_write_in_the_callers_transaction_recovers_after_rollback():
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10, "flag": True}])
    sub.conn.execute("BEGIN TRANSACTION")
    with pytest.raises(Exception):
        sub.apply_write_event(
            WriteEvent(
                "amounts",
                new={"id": 2, "amount": 5, "flag": Decimal("0.1"), "note": "a"},
            ),
            pk_col="id",
        )
    sub.conn.execute("ROLLBACK")
    assert sub._table_columns["amounts"] == ("id", "amount", "flag")
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 3, "amount": 5, "flag": False, "note": "b"}),
        pk_col="id",
    )
    assert sub.query_group_state(SUM) == {(): (Decimal(15), 2, 2)}


# --- A refused cold read ---------------------------------------------------


@pytest.mark.parametrize("backend", BACKENDS)
def test_refused_read_does_not_leave_a_column_the_table_lacks(backend):
    sub = _sub(backend)
    sub.create_and_seed_table(
        "amounts",
        [{"id": 1, "amount": 1.5, "n": 10}, {"id": 2, "amount": 2.5, "n": 5}],
    )
    by_region = QueryShape(
        relation="amounts", agg_fn="max", agg_col="amount", group_cols=("region",)
    )
    with pytest.raises(FloatNotExact):
        sub.rebuild_extremum_cache(SortedMultisetExtremumCache(by_region))
    assert sub._table_columns["amounts"] == tuple(_stored_columns(sub))
    assert sub.query_group_state(SUM_N) == {(): (Decimal(15), 2, 2)}
    grouped = QueryShape(
        relation="amounts", agg_fn="sum", agg_col="n", group_cols=("region",)
    )
    assert list(sub.query_group_state(grouped).values()) == [(Decimal(15), 2, 2)]
    assert sub._table_columns["amounts"] == tuple(_stored_columns(sub))
    assert sub._unverified_tables == set()


# --- The definition a fingerprint carries ----------------------------------


def _named(backend):
    sub = _sub(backend)
    sub.create_and_seed_table(
        "amounts", [{"id": 1, "name": "a", "n": 1}, {"id": 2, "name": "A", "n": 2}]
    )
    assert sub.query_group_state(BY_NAME) == {
        "a": (Decimal(1), 1, 1),
        "A": (Decimal(2), 1, 1),
    }
    return sub


def test_sqlite_swap_to_a_case_insensitive_twin_is_refused():
    sub = _named("sqlite")
    info = sub.conn.execute("PRAGMA table_info(amounts)").fetchall()
    sub.conn.execute(
        'CREATE TABLE x ("id" INTEGER, "name" TEXT COLLATE NOCASE, "n" INTEGER)'
    )
    sub.conn.execute("INSERT INTO x SELECT * FROM amounts")
    sub.conn.execute("DROP TABLE amounts")
    sub.conn.execute("ALTER TABLE x RENAME TO amounts")
    sub.conn.commit()
    assert sub.conn.execute("PRAGMA table_info(amounts)").fetchall() == info
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(BY_NAME)
    assert caught.value.reason == REASON


@duckdb_only
def test_duckdb_column_made_case_insensitive_is_refused():
    sub = _named("duckdb")
    sub.conn.execute("ALTER TABLE amounts ALTER name TYPE VARCHAR COLLATE NOCASE")
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(BY_NAME)
    assert caught.value.reason == REASON


def test_sqlite_swap_that_adds_a_foreign_key_is_refused():
    sub = _named("sqlite")
    sub.create_and_seed_table("parents", [{"id": 1}])
    sub.conn.execute(
        'CREATE TABLE x ("id" INTEGER REFERENCES parents(id) ON DELETE SET NULL, '
        '"name" TEXT, "n" INTEGER)'
    )
    sub.conn.execute("INSERT INTO x SELECT * FROM amounts")
    sub.conn.execute("DROP TABLE amounts")
    sub.conn.execute("ALTER TABLE x RENAME TO amounts")
    sub.conn.commit()
    with pytest.raises(SourceTypeRefused):
        sub.query_group_state(BY_NAME)


@duckdb_only
def test_duckdb_seed_beside_a_same_named_table_in_another_schema():
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.conn.execute("CREATE SCHEMA audit")
    sub.conn.execute("CREATE TABLE audit.amounts(changed_at TEXT)")
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    assert sub.conn.execute("SELECT id FROM main.amounts").fetchall() == [(1,)]
    assert sub._fingerprint_columns["amounts"] == ("id", "amount")
    assert sub.query_group_state(SUM) == {(): (Decimal("0.5"), 1, 1)}
    # A write to the other schema's table is not a write to this one.
    sub.conn.execute("INSERT INTO audit.amounts VALUES ('now')")
    assert sub.query_group_state(SUM) == {(): (Decimal("0.5"), 1, 1)}


@duckdb_only
def test_duckdb_reseed_after_a_same_named_table_appears_elsewhere():
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.create_and_seed_table("amounts", FLOATS)
    sub.conn.execute("CREATE SCHEMA audit")
    sub.conn.execute("CREATE TABLE audit.amounts(changed_at TEXT)")
    sub.create_and_seed_table(
        "amounts",
        [{"id": 1, "amount": Decimal("0.5")}, {"id": 2, "amount": Decimal("0.25")}],
    )
    assert "amounts" in sub._table_fingerprints
    cache = sub.rebuild_extremum_cache(SortedMultisetExtremumCache(MAX))
    assert cache.values == {"extremum": Decimal("0.5")}
    sub.conn.execute("UPDATE main.amounts SET amount = 0.9 WHERE id = 1")
    with pytest.raises(FloatNotExact):
        sub.rebuild_extremum_cache(SortedMultisetExtremumCache(MAX))


@duckdb_only
def test_duckdb_column_dropped_behind_the_adapter_is_a_refusal():
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.create_and_seed_table("amounts", [{"id": 1, "region": "n", "amount": 10}])
    sub.conn.execute("ALTER TABLE amounts DROP COLUMN region")
    # A bare row count reads no column: it is answered, not a database error.
    assert sub.query_group_state(COUNT) == {(): (Decimal(0), 1, 1)}
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(SUM)
    assert caught.value.reason == REASON
    # The connection is usable: no transaction was left aborted.
    assert sub.conn.execute("SELECT count(*) FROM amounts").fetchall() == [(1,)]


# --- A fingerprint that cannot be taken ------------------------------------


@pytest.mark.parametrize("backend", BACKENDS)
def test_a_scan_error_during_a_read_is_raised_not_a_pass(backend):
    sub = _sub(backend)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    sub.conn.execute("UPDATE amounts SET amount = 11")
    if backend == "sqlite":
        sub.conn.commit()

    def broken(rel):
        return sub.conn.execute("SELECT * FROM no_such_table").fetchall()

    sub._scan_content = broken
    with pytest.raises(Exception) as failed:
        sub.query_group_state(SUM)
    assert not isinstance(failed.value, SourceTypeRefused)
    del sub._scan_content
    # Nothing was left aborted, and the write is still detected.
    with pytest.raises(SourceTypeRefused):
        sub.query_group_state(SUM)


@duckdb_only
def test_duckdb_scan_error_during_a_seed_fails_the_seed():
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.create_and_seed_table("amounts", FLOATS)
    real = sub._scan_content

    def broken(rel):
        return sub.conn.execute("SELECT * FROM no_such_table").fetchall()

    sub._scan_content = broken
    with pytest.raises(Exception):
        sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    sub._scan_content = real
    # The seed did not report success with its rows rolled back.
    assert sub.conn.execute("SELECT amount FROM amounts ORDER BY id").fetchall() == [
        (0.1,),
        (0.2,),
    ]
    with pytest.raises(FloatNotExact):
        sub.rebuild_extremum_cache(SortedMultisetExtremumCache(MAX))


@pytest.mark.parametrize("backend", BACKENDS)
def test_a_seeded_table_whose_definition_cannot_be_read_is_refused(backend):
    sub = _sub(backend)
    sub._table_definition = lambda rel: None
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    assert "amounts" in sub._unverified_tables
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(SUM)
    assert caught.value.reason == REASON


# --- Connections that hide their counters ----------------------------------


class _Bare:
    """A connection wrapper exposing only what it is told to."""

    def __init__(self, conn, hidden):
        self._conn, self._hidden, self.statements = conn, hidden, []

    def execute(self, sql, *args):
        self.statements.append(sql)
        return self._conn.execute(sql, *args)

    def __getattr__(self, name):
        if name in self._hidden:
            raise AttributeError(name)
        return getattr(self._conn, name)


def test_sqlite_wrapper_without_in_transaction_still_gets_a_write_transaction():
    conn = _Bare(sqlite3.connect(":memory:"), {"in_transaction"})
    sub = ColdRebuildSubstrate(connection=conn)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    conn.statements.clear()
    sub.apply_write_event(
        WriteEvent("amounts", old={"id": 1}, new={"id": 1, "amount": 12}),
        pk_col="id",
    )
    assert conn.statements[0] == "BEGIN IMMEDIATE"
    assert conn.statements[-1] == "COMMIT"
    assert sub.query_group_state(SUM) == {(): (Decimal(12), 1, 1)}


def test_sqlite_wrapper_without_in_transaction_joins_an_open_transaction():
    conn = _Bare(sqlite3.connect(":memory:"), {"in_transaction"})
    sub = ColdRebuildSubstrate(connection=conn)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    sub.create_and_seed_table("logs", [{"id": 1}])
    conn.execute("INSERT INTO logs VALUES (2)")  # the caller's open transaction
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "amount": 5}), pk_col="id"
    )
    assert sub.query_group_state(SUM) == {(): (Decimal(15), 2, 2)}
    with pytest.raises(SourceTypeRefused):
        sub.query_group_state(QueryShape(relation="logs", agg_fn="sum", agg_col="id"))


def test_sqlite_wrapper_without_total_changes_compares_on_every_read():
    conn = _Bare(sqlite3.connect(":memory:"), {"total_changes"})
    sub = ColdRebuildSubstrate(connection=conn)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    assert sub._change_token() is None
    scans = []
    real = sub._scan_content

    def scan(rel):
        scans.append(rel)
        return real(rel)

    sub._scan_content = scan
    assert sub.query_group_state(SUM) == {(): (Decimal(10), 1, 1)}
    assert sub.query_group_state(SUM) == {(): (Decimal(10), 1, 1)}
    assert scans == ["amounts", "amounts"]
    # A write on the same connection, which no counter reports, is detected.
    conn.execute("UPDATE amounts SET amount = 11")
    conn.commit()
    with pytest.raises(SourceTypeRefused):
        sub.query_group_state(SUM)


@pytest.mark.parametrize("backend", BACKENDS)
def test_write_found_behind_the_adapter_by_a_failed_write_stays_found(backend):
    sub = _sub(backend)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    sub.conn.execute("UPDATE amounts SET amount = 0.25")
    if backend == "sqlite":
        sub.conn.commit()
    with pytest.raises(Exception):
        # Adding a column compares the table first; the row then fails.
        sub.apply_write_event(
            WriteEvent("amounts", new={"id": 2, "amount": 5, "note": object()}),
            pk_col="id",
        )
    assert sub._unverified_tables == {"amounts"}
    assert sub._table_columns["amounts"] == ("id", "amount")
    assert sub._table_decimal_cols["amounts"] == set()
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)


@duckdb_only
def test_duckdb_temporary_table_shadowing_the_seeded_one_is_refused():
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    sub.conn.execute("CREATE TEMP TABLE amounts AS SELECT * FROM main.amounts")
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(SUM)
    assert caught.value.reason == REASON


@pytest.mark.parametrize(
    "transaction_mode",
    ["explicit"]
    + (["autocommit_false"] if hasattr(sqlite3.Connection, "autocommit") else []),
)
def test_sqlite_failed_write_in_an_open_transaction_is_undone(transaction_mode):
    # Exercise caller-owned transactions on every supported Python. Python 3.12+
    # additionally supplies autocommit=False, which reopens after each commit.
    conn = (
        sqlite3.connect(":memory:", autocommit=False)
        if transaction_mode == "autocommit_false"
        else sqlite3.connect(":memory:")
    )
    sub = ColdRebuildSubstrate(conn)
    sub.create_and_seed_table(
        "amounts", [{"id": 1, "amount": Decimal(5)}, {"id": 2, "amount": Decimal(10)}]
    )
    if transaction_mode == "explicit":
        conn.execute("BEGIN")
    assert conn.in_transaction
    with pytest.raises(Exception):
        sub.apply_write_event(
            WriteEvent(
                "amounts", new={"id": 3, "amount": Decimal(1), "note": object()}
            ),
            pk_col="id",
        )
    assert _stored_columns(sub) == ["id", "amount"]
    assert conn.in_transaction
    assert sub.query_group_state(SUM) == {(): (Decimal(15), 2, 2)}
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 4, "amount": Decimal(1), "note": "x"}),
        pk_col="id",
    )
    assert sub.query_group_state(SUM) == {(): (Decimal(16), 3, 3)}
    assert sub._unverified_tables == set()


def test_sqlite_failed_reseed_in_the_callers_transaction_keeps_the_old_table():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", FLOATS)
    sub.create_and_seed_table("logs", [{"id": 1}])
    sub.conn.execute("INSERT INTO logs VALUES (2)")
    with pytest.raises(Exception):
        sub.create_and_seed_table("amounts", UNBINDABLE_RESEED)
    sub.conn.commit()
    stored = sub.conn.execute("SELECT amount FROM amounts ORDER BY id").fetchall()
    assert stored == [(0.1,), (0.2,)]
    assert sub.conn.execute("SELECT count(*) FROM logs").fetchall() == [(2,)]
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)


def test_sqlite_write_in_the_callers_transaction_releases_its_savepoint():
    conn = _Bare(sqlite3.connect(":memory:"), set())
    sub = ColdRebuildSubstrate(connection=conn)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    sub.create_and_seed_table("logs", [{"id": 1}])
    conn.execute("INSERT INTO logs VALUES (2)")
    conn.statements.clear()
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "amount": 5}), pk_col="id"
    )
    assert conn.statements[0] == "SAVEPOINT smpl_write"
    assert conn.statements[-1] == "RELEASE smpl_write"
    assert "BEGIN IMMEDIATE" not in conn.statements
    assert not conn.in_transaction
    assert sub.query_group_state(SUM) == {(): (Decimal(15), 2, 2)}


class _StuckSavepoint:
    """A connection on which a savepoint cannot be rolled back to."""

    def __init__(self, conn):
        self._conn = conn

    def execute(self, sql, *args):
        if sql.startswith("ROLLBACK TO"):
            raise sqlite3.OperationalError("cannot roll back")
        return self._conn.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self._conn, name)


def test_sqlite_savepoint_that_cannot_be_rolled_back_is_not_trusted():
    conn = _StuckSavepoint(sqlite3.connect(":memory:"))
    sub = ColdRebuildSubstrate(connection=conn)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    sub.create_and_seed_table("logs", [{"id": 1}])
    conn.execute("INSERT INTO logs VALUES (2)")
    with pytest.raises(Exception):
        sub.apply_write_event(
            WriteEvent("amounts", new={"id": 2, "amount": 5, "note": object()}),
            pk_col="id",
        )
    assert "amounts" not in sub._verified_tokens
    conn.commit()
    with pytest.raises(SourceTypeRefused):
        sub.query_group_state(SUM)
