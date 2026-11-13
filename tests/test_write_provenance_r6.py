# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""PR #62 review 2: adoption scan, durable record, previous-release files,
the cost of the audit object check, and two test gaps.

- Adoption compares the stored rows with the recorded content fingerprint
  once per table per process, so a change no counter saw is not adopted.
- The audit row is never staler than the adapter's own state once a seal is
  written, so a copy of an in-memory database is never adopted with old
  metadata.
- Version-2 audit triggers differ from the previous release's, so a file
  that release seeded or wrote is refused, whatever the counts.
- The audit object check is two statements and opens no connection.
"""

from decimal import Decimal
import random
import sqlite3
import sys

import pytest

import smplcache.substrate as substrate_module
from smplcache import FloatNotExact, QueryShape, SourceTypeRefused, WriteEvent
from smplcache.substrate import ColdRebuildSubstrate, _audit_trigger_stored

UNKNOWN = "unknown_source_provenance"
SUM = QueryShape(relation="orders", agg_fn="sum", agg_col="amount")
COUNT = QueryShape(relation="orders", agg_fn="count", agg_col=None)
SUM_BY_GRP = QueryShape(
    relation="orders", agg_fn="sum", agg_col="amount", group_cols=("grp",)
)
MIN_BY_GRP = QueryShape(
    relation="orders", agg_fn="min", agg_col="amount", group_cols=("grp",)
)
ORDERS = [
    {"id": 1, "grp": "a", "amount": Decimal("1.10")},
    {"id": 2, "grp": "b", "amount": Decimal("2.20")},
    {"id": 3, "grp": "a", "amount": Decimal("150.25")},
]
needs_autocommit = pytest.mark.skipif(
    sys.version_info < (3, 12), reason="autocommit=True needs Python 3.12"
)


def _outcome(sub, shape=SUM):
    try:
        return ("certified", sub.query_group_state(shape))
    except (SourceTypeRefused, FloatNotExact) as error:
        return ("refused", getattr(error, "reason", "float_not_exact"))


def _write(sub, row):
    sub.apply_write_event(WriteEvent("orders", new=row), pk_col="id")


def _seeded_file(path, writes=1):
    sub = ColdRebuildSubstrate(database=str(path))
    sub.create_and_seed_table("orders", ORDERS)
    for k in range(writes):
        _write(sub, {"id": 10 + k, "grp": "b", "amount": Decimal("1.00")})
    expected = sub.query_group_state(SUM)
    sub.close()
    return expected


def _on_file(path, *statements, triggers=True):
    conn = sqlite3.connect(str(path))
    if not triggers:
        conn.setconfig(sqlite3.SQLITE_DBCONFIG_ENABLE_TRIGGER, False)
    for statement in statements:
        conn.execute(statement)
    conn.commit()
    conn.close()


def _audit(path):
    conn = sqlite3.connect(str(path))
    try:
        return conn.execute(
            "SELECT tbl, n, seen FROM _smpl_write_audit ORDER BY tbl"
        ).fetchall()
    finally:
        conn.close()


# ---------------------------------------------------------------- M2: scan


needs_setconfig = pytest.mark.skipif(
    not hasattr(sqlite3, "SQLITE_DBCONFIG_ENABLE_TRIGGER"),
    reason="Connection.setconfig needs Python 3.12",
)


@needs_setconfig
def test_reopen_after_a_write_with_triggers_disabled_is_refused(tmp_path):
    # No counter moves and no audit object changes: only the content shows it.
    path = tmp_path / "db.sqlite"
    _seeded_file(path)
    before = _audit(path)
    _on_file(path, "UPDATE orders SET amount = 0.1 WHERE id = 1", triggers=False)
    assert _audit(path) == before
    assert _outcome(ColdRebuildSubstrate(database=str(path))) == ("refused", UNKNOWN)


def test_reopen_after_dropping_and_re_adding_the_last_column_is_refused(tmp_path):
    # The DDL text comes back identical and no counter moves.
    path = tmp_path / "db.sqlite"
    _seeded_file(path)
    _on_file(
        path,
        "ALTER TABLE orders DROP COLUMN amount",
        'ALTER TABLE orders ADD COLUMN "amount" NUMERIC',
    )
    sub = ColdRebuildSubstrate(database=str(path))
    assert _outcome(sub) == ("refused", UNKNOWN)
    assert "orders" not in sub._table_fingerprints  # not adopted


@pytest.mark.skipif(
    not hasattr(sqlite3.Connection, "blobopen"),
    reason="Incremental BLOB writes require Python 3.11+",
)
def test_reopen_after_a_blob_write_while_closed_is_refused(tmp_path):
    # Below SQL: the incremental blob API moves no counter.
    path = tmp_path / "db.sqlite"
    _seeded_file(path)
    conn = sqlite3.connect(str(path))
    blob = conn.blobopen("orders", "grp", 1)
    blob.write(b"z")
    blob.close()
    conn.commit()
    conn.close()
    sub = ColdRebuildSubstrate(database=str(path))
    assert _outcome(sub, SUM_BY_GRP) == ("refused", UNKNOWN)


@needs_setconfig
def test_a_rowid_only_change_is_not_seen_by_the_fingerprint(tmp_path):
    # Documented limit: the fingerprint hashes the stored columns, not the
    # rowid, and is order-free. A change of rowids alone changes no answer.
    path = tmp_path / "db.sqlite"
    expected = _seeded_file(path)
    _on_file(path, "UPDATE orders SET rowid = rowid + 100", triggers=False)
    assert _outcome(ColdRebuildSubstrate(database=str(path))) == (
        "certified",
        expected,
    )


def test_adoption_scans_each_table_once_per_process(tmp_path, monkeypatch):
    path = tmp_path / "db.sqlite"
    expected = _seeded_file(path)
    scans = []
    original = ColdRebuildSubstrate._scan_content

    def counted(self, rel):
        scans.append(rel)
        return original(self, rel)

    monkeypatch.setattr(ColdRebuildSubstrate, "_scan_content", counted)
    sub = ColdRebuildSubstrate(database=str(path))
    assert scans == []  # nothing at open
    for _ in range(3):
        assert _outcome(sub) == ("certified", expected)
    assert scans == ["orders"]


def test_a_refused_adoption_is_not_rescanned_while_the_row_is_unchanged(
    tmp_path, monkeypatch
):
    path = tmp_path / "db.sqlite"
    _seeded_file(path)
    _on_file(
        path,
        "ALTER TABLE orders DROP COLUMN amount",
        'ALTER TABLE orders ADD COLUMN "amount" NUMERIC',
    )
    scans = []
    original = ColdRebuildSubstrate._scan_content

    def counted(self, rel):
        scans.append(rel)
        return original(self, rel)

    monkeypatch.setattr(ColdRebuildSubstrate, "_scan_content", counted)
    sub = ColdRebuildSubstrate(database=str(path))
    for _ in range(3):
        assert _outcome(sub) == ("refused", UNKNOWN)
    assert scans == ["orders"]


# ------------------------------------------------- H1: the record is current


def _h1_memory_substrate(conn):
    sub = ColdRebuildSubstrate(conn)
    conn.execute("BEGIN")  # a caller-owned seed: its row gets the metadata
    sub.create_and_seed_table("orders", ORDERS)
    conn.commit()
    # An adapter-owned write on an in-memory database: its seal is skipped.
    _write(sub, {"id": 4, "grp": "a", "amount": 0.1})
    # A caller-owned write that changes no metadata of its own.
    conn.execute("BEGIN")
    _write(sub, {"id": 5, "grp": "b", "amount": Decimal("3.30")})
    conn.commit()
    assert _outcome(sub) == ("refused", "float_not_exact")
    return sub


@pytest.mark.parametrize("copy", ["backup", "vacuum"])
def test_a_copy_of_an_in_memory_database_carries_current_metadata(tmp_path, copy):
    sub = _h1_memory_substrate(sqlite3.connect(":memory:"))
    path = tmp_path / "copy.sqlite"
    if copy == "backup":
        target = sqlite3.connect(str(path))
        sub.conn.backup(target)
        target.close()
    else:
        sub.conn.execute("VACUUM INTO ?", (str(path),))
    reopened = ColdRebuildSubstrate(database=str(path))
    assert _outcome(reopened) == ("refused", "float_not_exact")


def test_a_second_connection_to_a_shared_memory_database_is_not_certified():
    uri = "file:r6_h1_shared?mode=memory&cache=shared"
    first = sqlite3.connect(uri, uri=True)
    try:
        _h1_memory_substrate(first)
        second = ColdRebuildSubstrate(sqlite3.connect(uri, uri=True))
        assert _outcome(second) == ("refused", "float_not_exact")
    finally:
        first.close()


def _copy_of(sub, path):
    target = sqlite3.connect(str(path))
    sub.conn.backup(target)
    target.close()
    return ColdRebuildSubstrate(database=str(path))


_VALUES = [Decimal("1.10"), Decimal("-0.5"), 7, Decimal("0"), 0.1, 0.25, None]


@needs_autocommit
@pytest.mark.parametrize("where", ["memory", "file"])
@pytest.mark.parametrize("seed", range(16))
def test_a_copy_never_certifies_where_the_original_refuses(tmp_path, where, seed):
    """Invariant: after every step, a second substrate on a backup copy of the
    database never certifies where the original refuses, and never answers a
    different value. Adapter-owned and caller-owned writes, commits and
    rollbacks, exact and binary-float values, seeded at random."""
    rng = random.Random(seed)
    target = ":memory:" if where == "memory" else str(tmp_path / "db.sqlite")
    conn = sqlite3.connect(target, autocommit=True)
    sub = ColdRebuildSubstrate(conn)
    if rng.random() < 0.75:
        conn.execute("BEGIN")
        sub.create_and_seed_table("orders", ORDERS)
        conn.execute("COMMIT")
    else:
        sub.create_and_seed_table("orders", ORDERS)
    shapes = [SUM, COUNT, SUM_BY_GRP, MIN_BY_GRP]
    certified = 0
    for step in range(16):
        kind = rng.choice(["write", "write", "caller", "read"])
        if kind == "caller":
            conn.execute("BEGIN")
            for _ in range(rng.randint(1, 3)):
                _write(
                    sub,
                    {
                        "id": rng.randint(1, 8),
                        "grp": rng.choice("ab"),
                        "amount": rng.choice(_VALUES),
                    },
                )
            conn.execute(rng.choice(["COMMIT", "ROLLBACK"]))
        elif kind == "write":
            _write(
                sub,
                {
                    "id": rng.randint(1, 8),
                    "grp": rng.choice("ab"),
                    "amount": rng.choice(_VALUES),
                },
            )
        else:
            _outcome(sub, rng.choice(shapes))
        copy = _copy_of(sub, tmp_path / f"copy{step}.sqlite")
        for shape in shapes:
            from_copy = _outcome(copy, shape)
            original = _outcome(sub, shape)
            if original[0] == "refused":
                assert from_copy[0] == "refused", (step, shape, from_copy)
            elif from_copy[0] == "certified":
                certified += 1
                assert from_copy == original, (step, shape)
        copy.close()
    assert certified, "the copy was never adopted: the invariant was not tested"


# ----------------------------------------------- H2: the previous release

# The statements the previous release (main 471e3f9, PR #55) runs, exactly:
# its seed of "orders" and its audit objects, and one row write.
PREVIOUS_RELEASE_SEED = [
    'DROP TABLE IF EXISTS "orders"',
    'CREATE TABLE "orders" ("id" INTEGER, "grp" TEXT, "amount" NUMERIC)',
    'INSERT INTO "orders" ("id", "grp", "amount") VALUES (1, \'a\', \'1.10\')',
    'INSERT INTO "orders" ("id", "grp", "amount") VALUES (2, \'b\', \'2.20\')',
    'CREATE TABLE IF NOT EXISTS "_smpl_write_audit" '
    "(tbl TEXT PRIMARY KEY, n INTEGER NOT NULL)",
    "INSERT INTO \"_smpl_write_audit\" (tbl, n) VALUES ('orders', 0) "
    "ON CONFLICT (tbl) DO UPDATE SET n = 0",
    'CREATE TRIGGER "_smpl_audit_insert_orders" AFTER INSERT ON "orders" BEGIN '
    "UPDATE \"_smpl_write_audit\" SET n = n + 1 WHERE tbl = 'orders'; END",
    'CREATE TRIGGER "_smpl_audit_update_orders" AFTER UPDATE ON "orders" BEGIN '
    "UPDATE \"_smpl_write_audit\" SET n = n + 1 WHERE tbl = 'orders'; END",
    'CREATE TRIGGER "_smpl_audit_delete_orders" AFTER DELETE ON "orders" BEGIN '
    "UPDATE \"_smpl_write_audit\" SET n = n + 1 WHERE tbl = 'orders'; END",
]


def _previous_release_seed_of(rel):
    return [
        s.replace('"orders"', f'"{rel}"')
        .replace("'orders'", f"'{rel}'")
        .replace("_orders", f"_{rel}")
        for s in PREVIOUS_RELEASE_SEED
    ]


def _previous_release_writes(k):
    first = 'INSERT INTO "orders" ("amount", "grp", "id") VALUES (0.1, \'a\', 3)'
    rest = [
        f'INSERT INTO "orders" ("amount", "grp", "id") VALUES (1, \'b\', {20 + i})'
        for i in range(k - 1)
    ]
    return [first, *rest]


@pytest.mark.parametrize("k", [1, 2])
def test_a_previous_release_reseed_is_refused_whatever_the_counts(tmp_path, k):
    path = tmp_path / "db.sqlite"
    _seeded_file(path, writes=k)
    _on_file(path, *PREVIOUS_RELEASE_SEED, *_previous_release_writes(k))
    # The counts match again: n == seen == k.
    assert _audit(path) == [("orders", k, k)]
    sub = ColdRebuildSubstrate(database=str(path))
    assert _outcome(sub) == ("refused", UNKNOWN)
    assert not sub._audit_objects_intact()


def test_previous_release_triggers_beside_version_2_ones_refuse(tmp_path):
    path = tmp_path / "db.sqlite"
    expected = _seeded_file(path)
    _on_file(path, *_previous_release_seed_of("other"))
    sub = ColdRebuildSubstrate(database=str(path))
    assert not sub._audit_objects_intact()
    assert _outcome(sub) == ("refused", UNKNOWN)
    # The next seed removes the previous release's triggers: then "orders"
    # is adopted again.
    sub.create_and_seed_table("x", [{"id": 1}])
    sub.close()
    assert _outcome(ColdRebuildSubstrate(database=str(path))) == ("certified", expected)


def test_a_table_the_previous_release_recreated_is_refused(tmp_path):
    # Without the previous release's triggers either: the version-2 ones
    # are gone with the dropped table.
    path = tmp_path / "db.sqlite"
    _seeded_file(path)
    _on_file(path, *PREVIOUS_RELEASE_SEED[:4])
    assert _outcome(ColdRebuildSubstrate(database=str(path))) == ("refused", UNKNOWN)


def test_after_a_previous_release_file_this_seed_keeps_the_signal(tmp_path):
    # The previous release seeded "orders" and "other" and wrote both; this
    # version then seeds "orders".
    path = tmp_path / "db.sqlite"
    _on_file(
        path,
        *PREVIOUS_RELEASE_SEED,
        *_previous_release_writes(2),
        *_previous_release_seed_of("other"),
        'INSERT INTO "other" ("amount", "grp", "id") VALUES (0.5, \'a\', 9)',
    )
    sub = ColdRebuildSubstrate(database=str(path))
    assert _outcome(sub) == ("refused", UNKNOWN)  # the old format: not adopted
    sub.create_and_seed_table("orders", ORDERS)
    expected = sub.query_group_state(SUM)
    sub.close()
    conn = sqlite3.connect(str(path))
    triggers = [
        r[0]
        for r in conn.execute("SELECT sql FROM sqlite_master WHERE type = 'trigger'")
    ]
    conn.close()
    assert triggers and all(", version = 2 " in t for t in triggers)
    reopened = ColdRebuildSubstrate(database=str(path))
    assert _outcome(reopened) == ("certified", expected)
    other_sum = QueryShape(relation="other", agg_fn="sum", agg_col="amount")
    assert _outcome(reopened, other_sum) == ("refused", UNKNOWN)
    # A foreign write to "orders" is still counted and refused.
    _on_file(path, "UPDATE orders SET amount = amount WHERE id = 1")
    assert _outcome(ColdRebuildSubstrate(database=str(path))) == ("refused", UNKNOWN)


def test_version_2_triggers_differ_from_the_previous_release(tmp_path):
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("orders", ORDERS)
    stored = {
        name: sql
        for name, sql in sub.conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'trigger'"
        )
    }
    previous = {
        s.split('"')[1]: s
        for s in PREVIOUS_RELEASE_SEED
        if s.startswith("CREATE TRIGGER")
    }
    assert set(stored) == set(previous)
    assert all(stored[name] != previous[name] for name in stored)


# ------------------------------------------ M1: the audit object check cost


@pytest.mark.parametrize(
    "rel", ["orders", "t42", "Mixed_Case", "s.t", 'u"q', "with space", "ünï"]
)
def test_formatted_trigger_text_is_what_sqlite_stores(rel):
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(rel, [{"id": 1, "v": Decimal("1")}])
    key = sub.conn.execute("SELECT tbl FROM _smpl_write_audit").fetchone()[0]
    stored = sorted(
        sub.conn.execute("SELECT sql FROM sqlite_master WHERE type = 'trigger'")
    )
    assert stored == sorted(
        (_audit_trigger_stored(op, key),) for op in ("insert", "update", "delete")
    )
    assert sub._audit_objects_intact()


def test_audit_check_at_400_tables_is_two_statements_and_no_connection(monkeypatch):
    sub = ColdRebuildSubstrate()
    sub.conn.execute("BEGIN")
    for k in range(400):
        sub.create_and_seed_table(f"t{k}", [{"id": 1, "d": Decimal(k)}])
    sub.create_and_seed_table("s.t", [{"id": 1, "d": Decimal(1)}])
    sub.conn.commit()
    statements = []
    sub.conn.set_trace_callback(statements.append)
    checked = []
    original = substrate_module._own_trigger_sql

    def counted(name, sql, **kwargs):
        checked.append(name)
        return original(name, sql, **kwargs)

    def no_connect(*args, **kwargs):
        raise AssertionError("the check opened a connection")

    monkeypatch.setattr(substrate_module, "_own_trigger_sql", counted)
    monkeypatch.setattr(substrate_module.sqlite3, "connect", no_connect)
    assert sub._audit_objects_intact()
    assert len(statements) == 2
    # Only the triggers whose table name needs quoting reach Python.
    assert sorted(checked) == [
        "_smpl_audit_delete_s_t",
        "_smpl_audit_insert_s_t",
        "_smpl_audit_update_s_t",
    ]


@pytest.mark.parametrize("rel", ["orders", "s.t"])
def test_an_adapter_named_trigger_with_a_longer_body_refuses(rel):
    # The adapter's text followed by more: a prefix match is not enough,
    # whether the trigger is matched in SQLite or in Python.
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(rel, [{"id": 1, "v": Decimal("1")}])
    key = sub.conn.execute("SELECT tbl FROM _smpl_write_audit").fetchone()[0]
    name = sub.conn.execute(
        "SELECT name FROM sqlite_master WHERE name LIKE '%insert%'"
    ).fetchone()[0]
    own = _audit_trigger_stored("insert", key)
    assert own.endswith("; END")
    sub.conn.execute(f'DROP TRIGGER "{name}"')
    # It counts the row and takes it back: the counter is frozen.
    sub.conn.execute(
        own[: -len(" END")]
        + ' UPDATE "_smpl_write_audit" SET n = n - 1 WHERE tbl = '
        + "'"
        + key.replace("'", "''")
        + "'; END"
    )
    assert not sub._audit_objects_intact()


# ---------------------------------------------------------- L1: two gaps


@pytest.mark.parametrize("read", ["certified", "refused"])
@pytest.mark.skipif(
    not hasattr(sqlite3.Connection, "blobopen"),
    reason="Incremental BLOB writes require Python 3.11+",
)
def test_a_taint_found_by_a_read_is_recorded_for_a_reopen(tmp_path, read):
    # T1: drift below SQL, a COUNT(*) the drift does not change (certified),
    # or a SUM it refuses (the record is written again after the rollback),
    # then the drift undone while closed. Only seen = -1 still says so.
    path = tmp_path / "db.sqlite"
    sub = ColdRebuildSubstrate(database=str(path))
    sub.create_and_seed_table("orders", ORDERS)
    other = sqlite3.connect(str(path))
    blob = other.blobopen("orders", "grp", 1)
    blob.write(b"z")
    blob.close()
    other.commit()
    assert _outcome(sub, COUNT if read == "certified" else SUM)[0] == read
    sub.close()
    assert _audit(path) == [("orders", 0, -1)]
    blob = other.blobopen("orders", "grp", 1)
    blob.write(b"a")
    blob.close()
    other.commit()
    other.close()
    reopened = ColdRebuildSubstrate(database=str(path))
    assert _outcome(reopened, SUM_BY_GRP) == ("refused", UNKNOWN)


@pytest.mark.parametrize("reopen", [False, True])
def test_a_seven_column_audit_table_without_its_key_refuses(tmp_path, reopen):
    # I3: the same columns, no PRIMARY KEY: only the DDL comparison sees it.
    path = tmp_path / "db.sqlite"
    sub = ColdRebuildSubstrate(database=str(path))
    sub.create_and_seed_table("orders", ORDERS)
    expected = sub.query_group_state(SUM)
    if reopen:
        sub.close()
    conn = sub.conn if not reopen else sqlite3.connect(str(path))
    # Legacy renames leave the triggers' text alone: they keep counting
    # into the table of that name.
    conn.execute("PRAGMA legacy_alter_table = ON")
    conn.execute(
        "CREATE TABLE new_audit (tbl TEXT, n INTEGER NOT NULL, seen INTEGER, "
        "version INTEGER, definition TEXT, meta TEXT, fingerprint TEXT)"
    )
    conn.execute("INSERT INTO new_audit SELECT * FROM _smpl_write_audit")
    conn.execute("DROP TABLE _smpl_write_audit")
    conn.execute("ALTER TABLE new_audit RENAME TO _smpl_write_audit")
    conn.execute("PRAGMA legacy_alter_table = OFF")
    conn.commit()
    if reopen:
        conn.close()
        sub = ColdRebuildSubstrate(database=str(path))
    assert expected is not None
    assert not sub._audit_objects_intact()
    assert _outcome(sub)[0] == "refused"


def test_forged_seen_after_a_write_that_changes_rows_is_refused(tmp_path):
    # The adoption scan sees what the forged counter hides.
    path = tmp_path / "db.sqlite"
    _seeded_file(path)
    _on_file(
        path,
        "UPDATE orders SET amount = 0.1 WHERE id = 1",
        "UPDATE _smpl_write_audit SET seen = n",
    )
    assert _outcome(ColdRebuildSubstrate(database=str(path))) == ("refused", UNKNOWN)


def test_a_refused_adoption_is_retried_once_the_row_changes(tmp_path):
    path = tmp_path / "db.sqlite"
    _seeded_file(path)
    _on_file(
        path,
        "ALTER TABLE orders DROP COLUMN amount",
        'ALTER TABLE orders ADD COLUMN "amount" NUMERIC',
    )
    sub = ColdRebuildSubstrate(database=str(path))
    assert _outcome(sub) == ("refused", UNKNOWN)
    # Another substrate reseeds the table: its new record is adopted.
    other = ColdRebuildSubstrate(database=str(path))
    other.create_and_seed_table("orders", ORDERS)
    expected = other.query_group_state(SUM)
    other.close()
    assert _outcome(sub) == ("certified", expected)


def test_own_trigger_filter_uses_no_function_newer_than_the_oldest_sqlite():
    # format() exists only since SQLite 3.38; the adapter also runs on older
    # libraries (it has fallbacks for 3.35 and 3.37), where a missing function
    # would fail every audit object check and refuse every seeded table.
    sql = substrate_module._OWN_TRIGGER_FILTER
    assert "printf(" in sql
    assert "format(" not in sql.replace("printf(", "")
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute("CREATE TABLE t (x)")
        conn.execute(
            'CREATE TABLE "_smpl_write_audit" (tbl TEXT PRIMARY KEY, n INTEGER, '
            "version INTEGER)"
        )
        conn.execute(substrate_module._audit_trigger_ddl("insert", "t"))
        rows = conn.execute(
            f"SELECT name, {sql} FROM sqlite_master WHERE type = 'trigger'"
        ).fetchall()
    finally:
        conn.close()
    assert rows == [("_smpl_audit_insert_t", 1)]
