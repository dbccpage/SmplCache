# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Source provenance on the cold path, as distinct from the value stored.

SQLite affinity can turn a write into the very value that was already
stored (``SET amount = 1.0`` or ``= '1'`` over integer 1): content and DDL
then look unchanged. What the adapter certifies from is therefore what it
saw written, and:

- SQLite: every table the adapter seeds carries write audit triggers that
  count row writes by anyone. A count the adapter did not make refuses the
  table (``unobserved_write_unverified_source``), whatever is stored.
- A table the adapter did not seed has unknown source types in every column
  whose affinity converts what is written (``unknown_source_provenance``);
  untyped SQLite columns keep values as written and are checked per value.
- DuckDB has no triggers: drift in stored content and DDL is detected, a
  foreign write whose stored result is identical is not. The adapter must
  be the only writer there (pinned below).
- A cold read that changed a table inside the caller's transaction is
  matched to the database after the caller commits or rolls back.
"""

from decimal import Decimal
import sqlite3

import pytest

from smplcache import (
    QueryShape,
    SortedMultisetExtremumCache,
    SourceTypeRefused,
    WriteEvent,
)
from smplcache.substrate import HAS_DUCKDB, ColdRebuildSubstrate

REASON = "unobserved_write_unverified_source"
UNKNOWN = "unknown_source_provenance"
SUM = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
COUNT = QueryShape(relation="amounts", agg_fn="count", agg_col=None)
BY_REGION = QueryShape(
    relation="amounts", agg_fn="sum", agg_col="amount", group_cols=("region",)
)
MAX_BY_REGION = QueryShape(
    relation="amounts", agg_fn="max", agg_col="amount", group_cols=("region",)
)
duckdb_only = pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")


def _refused(sub, shape=SUM, reason=REASON):
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(shape)
    assert caught.value.reason == reason


def _columns(sub, table="amounts"):
    return [row[1] for row in sub.conn.execute(f"PRAGMA table_info({table})")]


# --- Gate 1: a coercive write that leaves the stored value as it was --------


@pytest.mark.parametrize("written", ["1.0", "'1'"])
def test_identity_preserving_coercive_update_is_refused(written):
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
    assert sub.query_group_state(SUM) == {(): (Decimal(1), 1, 1)}
    fingerprint = sub._table_fingerprints["amounts"]
    sub.conn.execute(f"UPDATE amounts SET amount = {written} WHERE id = 1")
    sub.conn.commit()
    # Affinity stored the same integer: nothing in the rows or DDL moved.
    assert sub.conn.execute("SELECT typeof(amount) FROM amounts").fetchall() == [
        ("integer",)
    ]
    assert sub._scan_fingerprint("amounts") == fingerprint
    _refused(sub)
    # Sticky until reseeded; a bare row count reads no column.
    assert sub.query_group_state(COUNT) == {(): (Decimal(0), 1, 1)}
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
    assert sub.query_group_state(SUM) == {(): (Decimal(1), 1, 1)}


def test_identity_preserving_write_from_another_connection_is_refused(tmp_path):
    path = str(tmp_path / "x.db")
    sub = ColdRebuildSubstrate(connection=sqlite3.connect(path))
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
    assert sub.query_group_state(SUM) == {(): (Decimal(1), 1, 1)}
    other = sqlite3.connect(path)
    other.execute("UPDATE amounts SET amount = 1.0 WHERE id = 1")
    other.commit()
    other.close()
    _refused(sub)


def test_identity_preserving_write_before_an_adapter_write_is_refused():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
    sub.conn.execute("UPDATE amounts SET amount = '1' WHERE id = 1")
    sub.conn.commit()
    # Found by the adapter's own write, which reads the counter first.
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "amount": 2}), pk_col="id"
    )
    assert "amounts" in sub._unverified_tables
    _refused(sub)


def test_adapter_writes_are_counted_without_a_scan():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "amounts", [{"id": i, "amount": i} for i in range(1, 101)]
    )
    # The seed rows are the baseline: no trigger fired for them.
    assert sub._audit_count("amounts") == 0
    scans = []
    real = sub._scan_content
    sub._scan_content = lambda rel: scans.append(rel) or real(rel)
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 200, "amount": 5}), pk_col="id"
    )
    sub.apply_write_event(
        WriteEvent("amounts", old={"id": 200}, new={"id": 200, "amount": 6}),
        pk_col="id",
    )
    sub.apply_write_event(WriteEvent("amounts", old={"id": 1}), pk_col="id")
    assert sub._audit_count("amounts") == 3
    assert sub.query_group_state(SUM) == {(): (Decimal(5055), 100, 100)}
    assert scans == []


def test_dropped_write_audit_trigger_is_refused():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
    sub.conn.execute('DROP TRIGGER "_smpl_audit_update_amounts"')
    sub.conn.commit()
    _refused(sub)


def test_reset_write_counter_is_refused():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
    sub.conn.execute("DELETE FROM _smpl_write_audit")
    sub.conn.commit()
    _refused(sub)


# --- Gate 2: the same table, recreated with the same rows -------------------


def test_identical_definition_table_replacement_is_refused():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
    assert sub.query_group_state(SUM) == {(): (Decimal(1), 1, 1)}
    (ddl,) = sub.conn.execute(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'amounts'"
    ).fetchone()
    sub.conn.execute(ddl.replace('"amounts"', '"replacement"'))
    sub.conn.execute("INSERT INTO replacement VALUES (1, '1')")
    sub.conn.execute("DROP TABLE amounts")
    sub.conn.execute('ALTER TABLE replacement RENAME TO "amounts"')
    sub.conn.commit()
    # Same DDL text, same stored rows: only the lost triggers tell.
    (now,) = sub.conn.execute(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'amounts'"
    ).fetchone()
    assert now == ddl
    assert sub._scan_content("amounts") == sub._table_fingerprints["amounts"][1:]
    _refused(sub)


# --- Gate 3: a table the adapter did not seed -------------------------------


def _external(declared="INTEGER", rows=((1, "20"),)):
    conn = sqlite3.connect(":memory:")
    conn.execute(f"CREATE TABLE amounts(id INTEGER, amount {declared})")
    conn.executemany("INSERT INTO amounts VALUES (?, ?)", rows)
    conn.commit()
    return ColdRebuildSubstrate(conn)


def test_untracked_table_then_first_adapter_insert_is_unknown_provenance():
    sub = _external()
    # '20' was written as text and stored as the integer 20.
    assert sub.conn.execute("SELECT typeof(amount) FROM amounts").fetchall() == [
        ("integer",)
    ]
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "amount": 5}), pk_col="id"
    )
    _refused(sub, reason=UNKNOWN)
    # Not adopted: no fingerprint, counter or kinds from the adapter's row.
    assert "amounts" not in sub._table_fingerprints
    assert "amounts" not in sub._audit_expected
    assert sub._predicate_kinds.get("amounts", {}) == {}
    assert sub.query_group_state(COUNT) == {(): (Decimal(0), 2, 2)}


@pytest.mark.parametrize("declared", ["INTEGER", "NUMERIC", "REAL", "DECIMAL(10,2)"])
def test_untracked_coercing_column_is_unknown_provenance(declared):
    sub = _external(declared, rows=((1, 20),))
    _refused(sub, reason=UNKNOWN)
    with pytest.raises(SourceTypeRefused) as caught:
        sub.rebuild_extremum_cache(
            SortedMultisetExtremumCache(
                QueryShape(relation="amounts", agg_fn="max", agg_col="amount")
            )
        )
    assert caught.value.reason == UNKNOWN


def test_untracked_untyped_column_is_checked_value_by_value():
    sub = _external("", rows=((1, 20), (2, 5)))
    assert sub.query_group_state(SUM) == {(): (Decimal(25), 2, 2)}
    text = _external("", rows=((1, "20"),))
    with pytest.raises(TypeError, match="invalid_evidence_type"):
        text.query_group_state(SUM)


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_untracked_view_is_unknown_provenance(backend):
    # A view's columns carry no affinity of their own; its values come from
    # a table that may have converted them.
    if backend == "duckdb" and not HAS_DUCKDB:
        pytest.skip("duckdb not installed")
    sub = ColdRebuildSubstrate(backend=backend)
    sub.conn.execute("CREATE TABLE src(id INTEGER, amount INTEGER)")
    sub.conn.execute("INSERT INTO src VALUES (1, '20')")
    sub.conn.execute("CREATE VIEW amounts AS SELECT id, amount + 0 AS amount FROM src")
    _refused(sub, reason=UNKNOWN)


@duckdb_only
def test_duckdb_untracked_numeric_column_is_unknown_provenance():
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.conn.execute("CREATE TABLE amounts(id BIGINT, amount BIGINT)")
    sub.conn.execute("INSERT INTO amounts VALUES (1, '20')")
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "amount": 5}), pk_col="id"
    )
    _refused(sub, reason=UNKNOWN)
    assert sub.query_group_state(COUNT) == {(): (Decimal(0), 2, 2)}


# --- Gate 4: a read inside the caller's transaction, then ROLLBACK ----------


def test_failed_read_adding_a_column_then_caller_rollback_is_not_refused():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": "10"}])
    sub.conn.execute("BEGIN")
    with pytest.raises(SourceTypeRefused):
        # Adds the missing region column, then refuses the numeric text.
        sub.rebuild_extremum_cache(SortedMultisetExtremumCache(MAX_BY_REGION))
    # The savepoint took the column back with the failed read.
    assert _columns(sub) == ["id", "amount"]
    assert sub._table_columns["amounts"] == ("id", "amount")
    sub.conn.execute("ROLLBACK")
    assert sub.query_group_state(COUNT) == {(): (Decimal(0), 1, 1)}
    assert sub._unverified_tables == set()
    grouped = QueryShape(relation="amounts", agg_fn="count", group_cols=("amount",))
    assert sub.query_group_state(grouped) == {"10": (Decimal(0), 1, 1)}


def test_read_adding_a_column_then_caller_rollback_restores_the_table():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    sub.conn.execute("BEGIN")
    assert sub.query_group_state(BY_REGION) == {
        next(iter(sub.query_group_state(BY_REGION))): (Decimal(10), 1, 1)
    }
    assert sub._table_columns["amounts"] == ("id", "amount", "region")
    sub.conn.execute("ROLLBACK")
    assert _columns(sub) == ["id", "amount"]
    assert sub.query_group_state(SUM) == {(): (Decimal(10), 1, 1)}
    assert sub._table_columns["amounts"] == ("id", "amount")
    assert sub._unverified_tables == set() and sub._pending_reads == {}
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "amount": 5}), pk_col="id"
    )
    assert sub.query_group_state(SUM) == {(): (Decimal(15), 2, 2)}


def test_read_adding_a_column_then_caller_commit_keeps_the_table():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    sub.conn.execute("BEGIN")
    sub.query_group_state(BY_REGION)
    sub.conn.execute("COMMIT")
    assert _columns(sub) == ["id", "amount", "region"]
    assert sub.query_group_state(SUM) == {(): (Decimal(10), 1, 1)}
    assert sub._table_columns["amounts"] == ("id", "amount", "region")
    assert sub._unverified_tables == set() and sub._pending_reads == {}
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "amount": 5, "region": "n"}),
        pk_col="id",
    )
    assert sub.query_group_state(SUM) == {(): (Decimal(15), 2, 2)}


def test_read_adding_a_column_then_an_adapter_write_commits_it():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    sub.conn.execute("BEGIN")
    sub.query_group_state(BY_REGION)
    # The adapter's write commits the caller's transaction, column and all.
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "amount": 5}), pk_col="id"
    )
    assert not sub.conn.in_transaction and sub._pending_reads == {}
    assert _columns(sub) == ["id", "amount", "region"]
    assert sub.query_group_state(SUM) == {(): (Decimal(15), 2, 2)}


def test_read_adding_a_column_then_a_foreign_redefinition_is_refused():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    sub.conn.execute("BEGIN")
    sub.query_group_state(BY_REGION)
    sub.conn.execute("ROLLBACK")
    sub.conn.execute("ALTER TABLE amounts ADD COLUMN other TEXT")
    sub.conn.commit()
    _refused(sub)


# --- Gate 5: a write to another table ---------------------------------------


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_unrelated_foreign_write_does_not_refuse_the_table(backend):
    if backend == "duckdb" and not HAS_DUCKDB:
        pytest.skip("duckdb not installed")
    sub = ColdRebuildSubstrate(backend=backend)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
    sub.create_and_seed_table("other", [{"id": 1, "amount": 1}])
    sub.conn.execute("UPDATE other SET amount = 1.0 WHERE id = 1")
    if backend == "sqlite":
        sub.conn.commit()
    assert sub.query_group_state(SUM) == {(): (Decimal(1), 1, 1)}
    assert sub._unverified_tables <= {"other"}
    other = QueryShape(relation="other", agg_fn="sum", agg_col="amount")
    if backend == "sqlite":
        _refused(sub, other)


# --- DuckDB: what is not detected (pinned) ----------------------------------


@duckdb_only
@pytest.mark.parametrize("written", ["1.0", "'1'"])
def test_duckdb_identity_preserving_foreign_write_is_not_detected(written):
    # DuckDB has no triggers or change counter. A foreign write whose stored
    # result is identical leaves nothing to compare, and the answer is
    # certified: on DuckDB the adapter must be the only writer. This pins
    # that limit; it is not a guarantee.
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
    sub.conn.execute(f"UPDATE amounts SET amount = {written} WHERE id = 1")
    assert sub.query_group_state(SUM) == {(): (Decimal(1), 1, 1)}


@duckdb_only
def test_duckdb_foreign_write_that_changes_the_stored_value_is_detected():
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
    sub.conn.execute("UPDATE amounts SET amount = 2 WHERE id = 1")
    _refused(sub)
