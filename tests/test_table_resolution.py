# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""What the adapter's unqualified SQL resolves to is what it certifies.

Anything on the connection that makes ``"amounts"`` name a different object,
or compare its text differently, is refused: temporary tables and views that
shadow the table, same-named objects of another kind, DuckDB's default
collation. Objects that do not change the resolution are not refused.

Not covered (see the class docstring): functions, macros and collations
registered on the connection under a built-in name.
"""

from decimal import Decimal
import sqlite3

import pytest

from smplcache import QueryShape, SourceTypeRefused, WriteEvent
from smplcache.predicates import Like, Predicate
from smplcache.substrate import HAS_DUCKDB, ColdRebuildSubstrate

REASON = "unobserved_write_unverified_source"
ROWS = [{"id": 1, "name": "a", "n": 1}, {"id": 2, "name": "A", "n": 2}]
BY_NAME = QueryShape(
    relation="amounts", agg_fn="sum", agg_col="n", group_cols=("name",)
)
SUM_N = QueryShape(relation="amounts", agg_fn="sum", agg_col="n")
EXACT = {"a": (Decimal(1), 1, 1), "A": (Decimal(2), 1, 1)}
duckdb_only = pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")


def _seeded(backend="sqlite", connection=None):
    sub = ColdRebuildSubstrate(connection, backend=backend)
    sub.create_and_seed_table("amounts", ROWS)
    assert sub.query_group_state(BY_NAME) == EXACT
    return sub


def _refused(sub, shape=BY_NAME):
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(shape)
    assert caught.value.reason == REASON


# --- SQLite ----------------------------------------------------------------


@pytest.mark.parametrize(
    "ddl",
    [
        "CREATE TEMP VIEW amounts AS "
        "SELECT id, name COLLATE NOCASE AS name, n FROM main.amounts",
        "CREATE TEMP TABLE amounts AS "
        "SELECT id, name COLLATE NOCASE AS name, n FROM main.amounts",
        "CREATE TEMP TABLE amounts AS "
        "SELECT id, name, n + 100 AS n FROM main.amounts",
        "CREATE TEMP TABLE amounts AS SELECT * FROM main.amounts",
    ],
)
def test_sqlite_temporary_object_shadowing_the_table_is_refused(ddl):
    sub = _seeded()
    token = sub._change_token()
    sub.conn.execute(ddl)
    sub.conn.commit()
    assert sub._change_token() != token
    _refused(sub)


def test_sqlite_dropping_a_temporary_shadow_the_adapter_wrote_through_is_refused():
    sub = _seeded()
    sub.conn.execute("CREATE TEMP TABLE amounts AS SELECT * FROM main.amounts")
    sub.conn.commit()
    # The write lands in the shadow; dropping the shadow loses it unseen.
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 3, "name": "b", "n": 40}), pk_col="id"
    )
    sub.conn.execute("DROP TABLE temp.amounts")
    sub.conn.commit()
    _refused(sub, SUM_N)


def test_sqlite_trigger_named_like_the_table_is_not_its_definition():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE other(x)")
    conn.execute("CREATE TRIGGER amounts AFTER INSERT ON other BEGIN SELECT 1; END")
    conn.execute(
        "CREATE TEMP TRIGGER amounts AFTER DELETE ON other BEGIN SELECT 1; END"
    )
    conn.commit()
    sub = _seeded(connection=conn)
    assert sub._table_fingerprints["amounts"][0][0][0] == "table"
    conn.execute("CREATE TABLE x(id INTEGER, name TEXT COLLATE NOCASE, n INTEGER)")
    conn.execute("INSERT INTO x SELECT * FROM amounts")
    conn.execute("DROP TABLE amounts")
    conn.execute("ALTER TABLE x RENAME TO amounts")
    conn.commit()
    _refused(sub)


def test_sqlite_temporary_trigger_rewriting_adapter_writes_is_refused():
    sub = _seeded()
    sub.conn.execute(
        "CREATE TEMP TRIGGER bump AFTER INSERT ON main.amounts "
        "BEGIN UPDATE amounts SET n = n + 100 WHERE id = new.id; END"
    )
    sub.conn.commit()
    # The trigger alone changes no row and no resolution.
    assert sub.query_group_state(BY_NAME) == EXACT
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 3, "name": "b", "n": 40}), pk_col="id"
    )
    _refused(sub, SUM_N)


def test_sqlite_attached_database_with_the_same_table_name_does_not_shadow():
    sub = _seeded()
    sub.conn.commit()
    sub.conn.execute("ATTACH ':memory:' AS other")
    sub.conn.execute(
        "CREATE TABLE other.amounts(id INTEGER, name TEXT COLLATE NOCASE, n INTEGER)"
    )
    sub.conn.execute("INSERT INTO other.amounts VALUES (9, 'z', 900)")
    sub.conn.commit()
    # main is searched before attached databases: still the seeded table.
    assert sub.query_group_state(BY_NAME) == EXACT
    assert sub._unverified_tables == set()


def test_sqlite_reverse_unordered_selects_changes_no_answer():
    sub = _seeded()
    sub.conn.execute("PRAGMA reverse_unordered_selects = ON")
    sub.conn.execute("CREATE TABLE elsewhere(x)")  # moves the token: compare again
    sub.conn.commit()
    assert sub.query_group_state(BY_NAME) == EXACT
    assert sub._unverified_tables == set()


def test_sqlite_case_sensitive_like_changes_no_answer():
    # The adapter translates LIKE to GLOB on SQLite, which the pragma does
    # not affect.
    sub = _seeded()
    like_a = QueryShape(
        relation="amounts",
        agg_fn="sum",
        agg_col="n",
        predicate=Predicate(expression=Like("name", "a%")),
    )
    assert sub.query_group_state(like_a) == {(): (Decimal(1), 1, 1)}
    for setting in ("ON", "OFF"):
        sub.conn.execute(f"PRAGMA case_sensitive_like = {setting}")
        assert sub.query_group_state(like_a) == {(): (Decimal(1), 1, 1)}
    assert sub._unverified_tables == set()


def test_sqlite_view_replacing_the_table_is_refused():
    sub = _seeded()
    sub.conn.execute("ALTER TABLE amounts RENAME TO src")
    sub.conn.execute(
        "CREATE VIEW amounts AS SELECT id, name COLLATE NOCASE AS name, n FROM src"
    )
    sub.conn.commit()
    # A view in the table's place is never a definition to certify from.
    assert sub._table_definition("amounts") is None
    _refused(sub)


# --- DuckDB ----------------------------------------------------------------


@duckdb_only
@pytest.mark.parametrize(
    "statements",
    [
        [
            "CREATE TABLE src AS SELECT * FROM main.amounts",
            "CREATE TEMP VIEW amounts AS "
            "SELECT id, name COLLATE NOCASE AS name, n FROM memory.main.src",
        ],
        ["CREATE TEMP VIEW amounts AS SELECT * FROM memory.main.amounts"],
        [
            "CREATE TEMP TABLE amounts AS "
            "SELECT id, name COLLATE NOCASE AS name, n FROM main.amounts"
        ],
        [
            "CREATE SCHEMA audit",
            "CREATE TABLE audit.amounts AS "
            "SELECT id, name COLLATE NOCASE AS name, n FROM main.amounts",
            "SET search_path = 'audit,main'",
        ],
        [
            "ATTACH ':memory:' AS other",
            "CREATE TABLE other.amounts AS "
            "SELECT id, name COLLATE NOCASE AS name, n FROM main.amounts",
            "USE other",
        ],
        ["SET default_collation = 'nocase'"],
    ],
)
def test_duckdb_change_of_what_the_name_resolves_to_is_refused(statements):
    sub = _seeded("duckdb")
    for statement in statements:
        sub.conn.execute(statement)
    _refused(sub)


@duckdb_only
def test_duckdb_seed_under_a_non_binary_default_collation_is_refused():
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.conn.execute("SET default_collation = 'nocase'")
    sub.create_and_seed_table("amounts", ROWS)
    _refused(sub)


@duckdb_only
def test_duckdb_objects_that_do_not_change_the_resolution_are_not_refused():
    sub = _seeded("duckdb")
    sub.conn.execute("ATTACH ':memory:' AS other")
    sub.conn.execute("CREATE TABLE other.amounts(id BIGINT)")
    sub.conn.execute("CREATE SCHEMA audit")
    sub.conn.execute("CREATE VIEW audit.amounts AS SELECT 1 AS id")
    sub.conn.execute("CREATE TEMP VIEW unrelated AS SELECT * FROM main.amounts")
    sub.conn.execute("SET search_path = 'main,audit'")
    assert sub.query_group_state(BY_NAME) == EXACT
    assert sub._unverified_tables == set()


@duckdb_only
@pytest.mark.parametrize(
    "macro", ["CREATE MACRO sum(x) AS 42", "CREATE TEMP MACRO sum(x) AS 42"]
)
def test_duckdb_macro_named_sum_is_refused(macro):
    # Only because the content fingerprint itself sums the row hashes: a
    # macro under a built-in name is not detected as such (class docstring).
    sub = _seeded("duckdb")
    sub.conn.execute(macro)
    _refused(sub)


@duckdb_only
@pytest.mark.parametrize(
    "setting",
    ["SET default_null_order = 'nulls_first'", "SET integer_division = true"],
)
def test_duckdb_settings_that_change_no_answer_are_not_refused(setting):
    sub = _seeded("duckdb")
    sub.conn.execute(setting)
    assert sub.query_group_state(BY_NAME) == EXACT
    assert sub._unverified_tables == set()


@duckdb_only
def test_duckdb_view_in_the_tables_place_is_never_a_definition():
    sub = _seeded("duckdb")
    sub.conn.execute("CREATE TEMP VIEW amounts AS SELECT * FROM memory.main.amounts")
    assert sub._table_definition("amounts") is None
    sub.conn.execute("DROP VIEW temp.amounts")
    assert sub._table_definition("amounts") is not None
