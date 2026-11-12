# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""A seeded SQLite table keeps its provenance across a restart.

The audit row of each seeded table records, in the transaction of every
adapter write, ``seen = n`` (the trigger counter), the table's definition,
the adapter's metadata and the content fingerprint. A new substrate on the
same file adopts the table when the row says nothing was written since and
the definition is the recorded one; anything else stays unseeded (refused).
DuckDB has no triggers and keeps refusing after a reopen.
"""

from decimal import Decimal
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import textwrap

import pytest

from smplcache import (
    FloatNotExact,
    QueryShape,
    SortedMultisetExtremumCache,
    SourceTypeRefused,
    WriteEvent,
)
from smplcache.predicates import Predicate
from smplcache.substrate import HAS_DUCKDB, ColdRebuildSubstrate

UNKNOWN = "unknown_source_provenance"
ROOT = Path(__file__).resolve().parents[1]
SUM = QueryShape(relation="orders", agg_fn="sum", agg_col="amount")
PAID_BY_CUSTOMER = QueryShape(
    relation="orders",
    agg_fn="sum",
    agg_col="amount",
    group_cols=("customer_id",),
    predicate=Predicate.from_eq("status", "PAID"),
)
MIN_BY_CUSTOMER = QueryShape(
    relation="orders", agg_fn="min", agg_col="amount", group_cols=("customer_id",)
)
ORDERS = [
    {"id": 1, "customer_id": 10, "status": "PAID", "amount": Decimal("100.00")},
    {"id": 2, "customer_id": 10, "status": "OPEN", "amount": Decimal("0.50")},
    {"id": 3, "customer_id": 20, "status": "PAID", "amount": Decimal("150.25")},
]
duckdb_only = pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")


def _answers(sub):
    extremum = SortedMultisetExtremumCache(shape=MIN_BY_CUSTOMER, window_size=8)
    sub.rebuild_extremum_cache(extremum)
    return (
        sub.query_group_state(SUM),
        sub.query_group_state(PAID_BY_CUSTOMER),
        sub.rebuild_aggregate_cache(PAID_BY_CUSTOMER).values,
        dict(extremum.values),
    )


def _seeded_file(path):
    sub = ColdRebuildSubstrate(database=str(path))
    sub.create_and_seed_table("orders", ORDERS)
    sub.apply_write_event(
        WriteEvent(
            "orders",
            new={"id": 4, "customer_id": 20, "status": "PAID", "amount": 2},
        ),
        pk_col="id",
    )
    expected = _answers(sub)
    sub.close()
    return expected


def _refused(sub, reason=UNKNOWN):
    with pytest.raises((SourceTypeRefused, FloatNotExact)) as caught:
        sub.query_group_state(SUM)
    if reason is not None:
        assert getattr(caught.value, "reason", "float_not_exact") == reason


def _foreign(path, *statements):
    conn = sqlite3.connect(str(path))
    for statement in statements:
        conn.execute(statement)
    conn.commit()
    conn.close()


def test_reopen_after_a_clean_close_is_certified_with_the_same_answers(tmp_path):
    path = tmp_path / "db.sqlite"
    expected = _seeded_file(path)
    sub = ColdRebuildSubstrate(database=str(path))
    assert _answers(sub) == expected
    # And it is the adapter's table again: its writes keep it certified.
    sub.apply_write_event(
        WriteEvent(
            "orders",
            new={"id": 5, "customer_id": 10, "status": "PAID", "amount": 1},
        ),
        pk_col="id",
    )
    assert sub.query_group_state(SUM) == {(): (Decimal("253.75"), 5, 5)}
    sub.close()
    again = ColdRebuildSubstrate(database=str(path))
    assert again.query_group_state(SUM) == {(): (Decimal("253.75"), 5, 5)}


def test_reopen_keeps_exactness_marks(tmp_path):
    # A float written through the adapter is still known after a reopen.
    path = tmp_path / "db.sqlite"
    sub = ColdRebuildSubstrate(database=str(path))
    sub.create_and_seed_table("orders", ORDERS)
    sub.apply_write_event(
        WriteEvent(
            "orders",
            new={"id": 9, "customer_id": 30, "status": "PAID", "amount": 0.25},
        ),
        pk_col="id",
    )
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)
    sub.close()
    with pytest.raises(FloatNotExact):
        ColdRebuildSubstrate(database=str(path)).query_group_state(SUM)


def test_first_operation_after_reopen_may_be_a_write(tmp_path):
    path = tmp_path / "db.sqlite"
    _seeded_file(path)
    sub = ColdRebuildSubstrate(database=str(path))
    sub.apply_write_event(
        WriteEvent("orders", old={"id": 2}, explicit_operation="DELETE"),
        pk_col="id",
    )
    assert sub.query_group_state(SUM) == {(): (Decimal("252.25"), 3, 3)}


@pytest.mark.parametrize(
    "statements",
    [
        ["INSERT INTO orders VALUES (7, 10, 'PAID', 5)"],
        # An identity write: the stored rows are exactly as they were.
        ["UPDATE orders SET amount = amount WHERE id = 1"],
        ["UPDATE orders SET amount = 100.0 WHERE id = 1"],
    ],
)
def test_reopen_after_a_foreign_write_while_closed_is_refused(tmp_path, statements):
    path = tmp_path / "db.sqlite"
    _seeded_file(path)
    _foreign(path, *statements)
    _refused(ColdRebuildSubstrate(database=str(path)))


@pytest.mark.parametrize(
    "statements",
    [
        ["ALTER TABLE orders ADD COLUMN note TEXT"],
        ['DROP TRIGGER "_smpl_audit_update_orders"'],
        [
            "ALTER TABLE orders RENAME TO orders_old",
            'CREATE TABLE "orders" ("id" INTEGER, "customer_id" INTEGER, '
            '"status" TEXT, "amount" NUMERIC)',
            "INSERT INTO orders SELECT * FROM orders_old",
            "DROP TABLE orders_old",
        ],
        ["CREATE TEMP TABLE orders AS SELECT * FROM main.orders"],
    ],
)
def test_reopen_after_foreign_ddl_is_refused(tmp_path, statements):
    path = tmp_path / "db.sqlite"
    _seeded_file(path)
    _foreign(path, *statements)
    sub = ColdRebuildSubstrate(database=str(path))
    if statements[0].startswith("CREATE TEMP"):
        # A temporary object lives on its connection: create it on this one.
        sub.conn.execute(statements[0])
    _refused(sub)


def test_reopen_after_a_lasting_counter_rewind_elsewhere_is_refused(tmp_path):
    # Written while closed through a trigger on another table that also
    # rewinds the counter: n == seen and the table's own definition are
    # unchanged, but the audit objects are not the adapter's.
    path = tmp_path / "db.sqlite"
    _seeded_file(path)
    _foreign(
        path,
        "CREATE TABLE side (x)",
        "CREATE TRIGGER rw AFTER INSERT ON side BEGIN "
        "UPDATE orders SET amount = 100.0 WHERE id = 1; "
        "UPDATE _smpl_write_audit SET n = n - 1 WHERE tbl = 'orders'; END",
        "INSERT INTO side VALUES (1)",
    )
    _refused(ColdRebuildSubstrate(database=str(path)))


def test_reopen_of_another_audit_version_is_refused(tmp_path):
    path = tmp_path / "db.sqlite"
    _seeded_file(path)
    _foreign(path, "UPDATE _smpl_write_audit SET version = 1")
    _refused(ColdRebuildSubstrate(database=str(path)))


@pytest.mark.skipif(
    not hasattr(sqlite3.Connection, "blobopen"),
    reason="Incremental BLOB writes require Python 3.11+",
)
def test_drift_found_below_sql_is_recorded_for_a_reopen(tmp_path):
    # Another connection's blob write moves no counter. The adapter finds it
    # by its fingerprint and records it, so a reopen does not adopt the table.
    path = tmp_path / "db.sqlite"
    sub = ColdRebuildSubstrate(database=str(path))
    sub.create_and_seed_table("orders", ORDERS)
    other = sqlite3.connect(str(path))
    blob = other.blobopen("orders", "status", 1)
    blob.write(b"OPEN")
    blob.close()
    other.commit()
    other.close()
    _refused(sub, None)
    sub.close()
    _refused(ColdRebuildSubstrate(database=str(path)))


def test_reopen_after_adapter_ddl_in_a_write_and_a_read(tmp_path):
    # The adapter's own column additions are recorded with them.
    path = tmp_path / "db.sqlite"
    sub = ColdRebuildSubstrate(database=str(path))
    sub.create_and_seed_table("orders", ORDERS)
    sub.apply_write_event(
        WriteEvent(
            "orders",
            new={
                "id": 4,
                "customer_id": 20,
                "status": "PAID",
                "amount": 2,
                "note": "x",
            },
        ),
        pk_col="id",
    )
    by_region = QueryShape(
        relation="orders", agg_fn="sum", agg_col="amount", group_cols=("region",)
    )
    expected = sub.query_group_state(by_region)
    columns = sub._table_columns["orders"]
    assert "note" in columns and "region" in columns
    sub.close()
    again = ColdRebuildSubstrate(database=str(path))
    assert again.query_group_state(by_region) == expected
    assert again._table_columns["orders"] == columns


def test_reopen_after_a_write_found_and_recorded_is_refused(tmp_path):
    path = tmp_path / "db.sqlite"
    sub = ColdRebuildSubstrate(database=str(path))
    sub.create_and_seed_table("orders", ORDERS)
    sub.conn.execute("UPDATE orders SET amount = amount WHERE id = 1")
    sub.conn.commit()
    _refused(sub, None)
    # Even after the adapter's own write, the foreign one is remembered.
    sub.apply_write_event(
        WriteEvent(
            "orders",
            new={"id": 8, "customer_id": 10, "status": "PAID", "amount": 1},
        ),
        pk_col="id",
    )
    sub.close()
    _refused(ColdRebuildSubstrate(database=str(path)))


@pytest.mark.skipif(sys.version_info < (3, 12), reason="autocommit= is 3.12+")
def test_uncommitted_adapter_write_lost_with_the_connection(tmp_path):
    path = tmp_path / "db.sqlite"
    expected = _seeded_file(path)
    sub = ColdRebuildSubstrate(sqlite3.connect(str(path), autocommit=True))
    sub.conn.execute("BEGIN")
    sub.apply_write_event(
        WriteEvent(
            "orders",
            new={"id": 6, "customer_id": 10, "status": "PAID", "amount": 9},
        ),
        pk_col="id",
    )
    sub.conn.close()  # never committed
    assert _answers(ColdRebuildSubstrate(database=str(path))) == expected


@pytest.mark.skipif(not hasattr(signal, "SIGKILL"), reason="needs SIGKILL")
@pytest.mark.skipif(sys.version_info < (3, 12), reason="autocommit= is 3.12+")
def test_writer_killed_mid_transaction_reopens_with_the_committed_values(tmp_path):
    path = tmp_path / "db.sqlite"
    expected = _seeded_file(path)
    child = textwrap.dedent(f"""
        import sqlite3, sys, time
        from smplcache import WriteEvent
        from smplcache.substrate import ColdRebuildSubstrate
        conn = sqlite3.connect({str(path)!r}, autocommit=True)
        sub = ColdRebuildSubstrate(conn)
        conn.execute("BEGIN")
        conn.execute("SAVEPOINT caller")
        sub.apply_write_event(
            WriteEvent("orders", new={{"id": 6, "customer_id": 10,
                                       "status": "PAID", "amount": 9}}),
            pk_col="id",
        )
        conn.execute("INSERT INTO orders VALUES (7, 10, 'PAID', 1)")
        print("ready", flush=True)
        time.sleep(60)
        """)
    env = dict(os.environ, PYTHONPATH=str(ROOT))
    proc = subprocess.Popen(
        [sys.executable, "-c", child], stdout=subprocess.PIPE, env=env, text=True
    )
    try:
        assert proc.stdout is not None
        line = proc.stdout.readline()
        if "ready" not in line:
            pytest.skip("child did not reach the open transaction")
    finally:
        proc.send_signal(signal.SIGKILL)
        proc.wait(timeout=30)
    assert _answers(ColdRebuildSubstrate(database=str(path))) == expected


def test_two_adapters_on_one_file_refuse_after_each_others_writes(tmp_path):
    # Pinned behaviour: an adapter never certifies its in-memory state after
    # another adapter wrote the table. Each refuses until the table is
    # reseeded, and so does a later reopen.
    path = tmp_path / "db.sqlite"
    first = ColdRebuildSubstrate(database=str(path))
    first.create_and_seed_table("orders", ORDERS)
    second = ColdRebuildSubstrate(database=str(path))
    assert second.query_group_state(SUM) == first.query_group_state(SUM)
    first.apply_write_event(
        WriteEvent(
            "orders",
            new={"id": 4, "customer_id": 20, "status": "PAID", "amount": 2},
        ),
        pk_col="id",
    )
    assert first.query_group_state(SUM) == {(): (Decimal("252.75"), 4, 4)}
    _refused(second, None)
    second.apply_write_event(
        WriteEvent(
            "orders",
            new={"id": 5, "customer_id": 20, "status": "PAID", "amount": 3},
        ),
        pk_col="id",
    )
    _refused(second, None)
    _refused(first, None)
    first.close()
    second.close()
    _refused(ColdRebuildSubstrate(database=str(path)))


def test_forged_seen_is_the_documented_manipulation_limit(tmp_path):
    # Pinned known limit: a writer that rewrites the audit row itself after
    # a write whose stored result is identical (100.0 is stored as integer
    # 100 in a NUMERIC column), so the adoption scan matches too.
    path = tmp_path / "db.sqlite"
    _seeded_file(path)
    _foreign(
        path,
        "UPDATE orders SET amount = 100.0 WHERE id = 1",
        "UPDATE _smpl_write_audit SET seen = n",
    )
    sub = ColdRebuildSubstrate(database=str(path))
    assert sub.query_group_state(SUM) == {(): (Decimal("252.75"), 4, 4)}


def test_old_audit_table_is_not_adopted_and_the_next_seed_replaces_it(tmp_path):
    path = tmp_path / "db.sqlite"
    _seeded_file(path)
    # The audit table as main's #55 code created it.
    _foreign(
        path,
        "CREATE TABLE audit_rows AS SELECT tbl, n FROM _smpl_write_audit",
        "DROP TABLE _smpl_write_audit",
        'CREATE TABLE "_smpl_write_audit" (tbl TEXT PRIMARY KEY, n INTEGER NOT NULL)',
        "INSERT INTO _smpl_write_audit SELECT tbl, n FROM audit_rows",
        "DROP TABLE audit_rows",
    )
    sub = ColdRebuildSubstrate(database=str(path))
    _refused(sub)
    sub.create_and_seed_table("customers", [{"id": 10, "region": "NA"}])
    (ddl,) = sub.conn.execute(
        "SELECT sql FROM sqlite_master WHERE name = '_smpl_write_audit'"
    ).fetchone()
    assert "seen" in ddl
    assert sub.query_group_state(
        QueryShape(relation="customers", agg_fn="count", agg_col="id")
    ) == {(): (Decimal(0), 1, 1)}
    _refused(sub)  # still not adopted: its row went with the old table
    sub.create_and_seed_table("orders", ORDERS)
    assert sub.query_group_state(SUM) == {(): (Decimal("250.75"), 3, 3)}


@duckdb_only
def test_duckdb_file_keeps_refusing_after_a_reopen(tmp_path):
    path = tmp_path / "db.duckdb"
    sub = ColdRebuildSubstrate(backend="duckdb", database=str(path))
    sub.create_and_seed_table("orders", ORDERS)
    assert sub.query_group_state(SUM) == {(): (Decimal("250.75"), 3, 3)}
    sub.close()
    _refused(ColdRebuildSubstrate(backend="duckdb", database=str(path)))
