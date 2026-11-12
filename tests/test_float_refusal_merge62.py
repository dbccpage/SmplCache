# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""PR #56's name and row rules on PR #62's reopened (adopted) tables.

PR #62 adopts a seeded SQLite table on a reopened file at its first use,
restoring the adapter's recorded metadata. PR #56's rules for seeded
tables (rows keyed by the adapter's own names, another spelling refused,
decimals read as Decimal) must hold after the reopen exactly as before it,
and the rows of a read are fetched before any other statement, the
adoption scan and audit checks of a first use included.
"""

from decimal import Decimal
import sqlite3

import pytest

from smplcache import (
    AggregateCache,
    QueryShape,
    SortedMultisetExtremumCache,
    SourceTypeRefused,
    WriteEvent,
)
from smplcache.smplcache import DecisionKind
from smplcache.substrate import HAS_DUCKDB, ColdRebuildSubstrate, _stored_decimal

from tests.test_float_refusal_review5 import _PATHS, _Recording, _same_rows

duckdb_only = pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")
BACKENDS = ["sqlite", pytest.param("duckdb", marks=duckdb_only)]
KELVIN = "K"
DASHED = [
    {"id": 1, "unit-price": Decimal("1.5")},
    {"id": 2, "unit-price": Decimal("2")},
    {"id": 3, "unit-price": Decimal("2")},
]


def _outcome(call):
    try:
        return ("ok", call())
    except SourceTypeRefused as refused:
        return ("refused", refused.reason)


def _reopened_dashed(tmp_path):
    path = tmp_path / "dashed.sqlite"
    sub = ColdRebuildSubstrate(database=str(path))
    sub.create_and_seed_table("amounts", DASHED)
    sub.close()
    return path


def _reads(name):
    return {
        "sum": lambda sub: sub.query_group_state(
            QueryShape(relation="amounts", agg_fn="sum", agg_col=name)
        ),
        "max": lambda sub: dict(
            sub.rebuild_extremum_cache(
                SortedMultisetExtremumCache(
                    QueryShape(relation="amounts", agg_fn="max", agg_col=name)
                )
            ).values
        ),
        "count-distinct": lambda sub: dict(
            sub.rebuild_aggregate_cache(
                QueryShape(
                    relation="amounts",
                    agg_fn="count",
                    count_distinct=True,
                    agg_col=name,
                )
            ).values
        ),
        "fetch": lambda sub: sub.fetch_table_rows(
            "amounts", preserve_types=True, typed_columns={name}
        ),
    }


_OWN_ANSWERS = {
    "sum": {(): (Decimal("5.5"), 3, 3)},
    "max": {"extremum": Decimal("2")},
    "count-distinct": {(): Decimal(2)},
    "fetch": DASHED,
}


@pytest.mark.parametrize("path", sorted(_OWN_ANSWERS))
def test_a_reopened_dashed_table_is_read_under_the_adapters_own_name(tmp_path, path):
    sub = ColdRebuildSubstrate(database=str(_reopened_dashed(tmp_path)))
    try:
        got = _reads("unit-price")[path](sub)
        assert got == _OWN_ANSWERS[path]
        if path == "fetch":
            # Decimal, never float, and keyed by the adapter's own name.
            assert all(type(row["unit-price"]) is Decimal for row in got)
        # The whole-row read is keyed by the adapter's own name too.
        rows = sub.fetch_table_rows("amounts")
        assert rows == DASHED and all(type(r["unit-price"]) is Decimal for r in rows)
    finally:
        sub.close()


@pytest.mark.parametrize("path", sorted(_OWN_ANSWERS))
def test_another_spelling_on_a_reopened_table_is_refused_by_name(tmp_path, path):
    sub = ColdRebuildSubstrate(database=str(_reopened_dashed(tmp_path)))
    try:
        assert _outcome(lambda: _reads("unit_price")[path](sub)) == (
            "refused",
            "unverified_column_type",
        )
        # Refusing it adopted nothing wrong: the own name still answers.
        assert _reads("unit-price")[path](sub) == _OWN_ANSWERS[path]
    finally:
        sub.close()


def test_process_or_rebuild_on_a_reopened_table_refuses_another_spelling(tmp_path):
    sub = ColdRebuildSubstrate(database=str(_reopened_dashed(tmp_path)))
    try:
        shape = QueryShape(
            relation="amounts",
            agg_fn="count",
            count_distinct=True,
            agg_col="unit_price",
        )
        event = WriteEvent("amounts", new={"id": 9}, event_id="e1")
        decision, cache, _ = sub.process_or_rebuild(shape, AggregateCache(shape), event)
        assert decision.kind == DecisionKind.UNSUPPORTED
        assert cache.uncacheable_reason == "unverified_column_type"
    finally:
        sub.close()


@pytest.mark.parametrize("kind", ["insert", "update"])
def test_writes_on_a_reopened_table_keep_the_seeded_name_rules(tmp_path, kind):
    path = _reopened_dashed(tmp_path)
    sub = ColdRebuildSubstrate(database=str(path))
    try:
        if kind == "insert":
            other = WriteEvent("amounts", new={"id": 4, "unit_price": Decimal(8)})
            own = WriteEvent("amounts", new={"id": 4, "unit-price": Decimal("0.5")})
        else:
            before = {"id": 1, "unit-price": Decimal("1.5")}
            other = WriteEvent("amounts", old=before, new={"id": 1, "unit_price": 8})
            own = WriteEvent(
                "amounts", old=before, new={"id": 1, "unit-price": Decimal("4.5")}
            )
        with pytest.raises(SourceTypeRefused) as raised:
            sub.apply_write_event(other, pk_col="id")
        assert raised.value.reason == "unverified_column_type"
        assert sub.fetch_table_rows("amounts") == DASHED
        sub.apply_write_event(own, pk_col="id")
        total = Decimal("6.0") if kind == "insert" else Decimal("8.5")
        rows = 4 if kind == "insert" else 3
        shape = QueryShape(relation="amounts", agg_fn="sum", agg_col="unit-price")
        assert sub.query_group_state(shape) == {(): (total, rows, rows)}
    finally:
        sub.close()
    # The adapter's own write is recorded: a second reopen adopts it again.
    again = ColdRebuildSubstrate(database=str(path))
    try:
        shape = QueryShape(relation="amounts", agg_fn="sum", agg_col="unit-price")
        assert again.query_group_state(shape) == {(): (total, rows, rows)}
        assert all(
            type(row["unit-price"]) is Decimal
            for row in again.fetch_table_rows("amounts")
        )
    finally:
        again.close()


def _file_with(tmp_path, *statements):
    path = tmp_path / "names.sqlite"
    seeded = ColdRebuildSubstrate(database=str(path))
    seeded.create_and_seed_table("amounts", DASHED)
    seeded.close()
    conn = sqlite3.connect(str(path))
    for statement in statements:
        conn.execute(statement)
    conn.commit()
    conn.close()
    return ColdRebuildSubstrate(database=str(path))


def test_a_kelvin_sign_column_on_a_reopened_file_is_refused(tmp_path):
    sub = _file_with(
        tmp_path,
        f'CREATE TABLE t(id TEXT, "{KELVIN}" TEXT)',
        "INSERT INTO t VALUES ('p', 'x'), ('q', 'y')",
    )
    try:
        shape = QueryShape(relation="t", agg_fn="count", group_cols=("k",))
        assert _outcome(lambda: sub.query_group_state(shape)) == (
            "refused",
            "unverified_column_type",
        )
        assert _outcome(
            lambda: sub.fetch_table_rows("t", preserve_types=True, typed_columns={"k"})
        ) == ("refused", "unverified_column_type")
        # The adopted table beside it is unaffected.
        assert sub.fetch_table_rows("amounts") == DASHED
    finally:
        sub.close()


@pytest.mark.parametrize(
    "ddl",
    [
        f'CREATE TABLE t(id TEXT, k TEXT, "{KELVIN}" TEXT)',
        'CREATE TABLE t(id TEXT, "unit-price" TEXT, unit_price TEXT)',
    ],
    ids=["k-and-kelvin", "dash-and-underscore"],
)
def test_colliding_names_on_a_reopened_file_are_refused(tmp_path, ddl):
    sub = _file_with(tmp_path, ddl, "INSERT INTO t VALUES ('p', 'x', 'y')")
    column = "k" if "k-and" in ddl or KELVIN in ddl else "unit-price"
    try:
        for call in (
            lambda: sub.fetch_table_rows("t"),
            lambda: sub.oracle_tables_provider(["t"])(),
            lambda: sub.query_group_state(
                QueryShape(relation="t", agg_fn="count", group_cols=(column,))
            ),
        ):
            assert _outcome(call) == ("refused", "unknown_source_provenance")
        assert sub.fetch_table_rows("amounts") == DASHED
    finally:
        sub.close()


# --- rows before any other statement, at a table's first use -------------


def _orders_file(path):
    from tests.test_float_refusal_review5 import _seeded

    sub = _seeded("sqlite")
    file_sub = ColdRebuildSubstrate(database=str(path))
    for rel in ("orders", "customers"):
        file_sub.create_and_seed_table(rel, sub.fetch_table_rows(rel))
    sub.close()
    file_sub.close()


@pytest.mark.parametrize("path", sorted(_PATHS))
def test_no_statement_runs_between_a_read_and_its_rows_on_an_adopted_table(
    tmp_path, path
):
    # The first use of a reopened table runs the adoption checks and scan.
    run, expected = _PATHS[path]
    db = tmp_path / "orders.sqlite"
    _orders_file(db)
    sub = ColdRebuildSubstrate(database=str(db))
    recording = _Recording(sub.conn)
    sub.conn = recording
    try:
        got = run(sub)
        if path == "topk":
            assert [(row[0], row[-1]) for row in got] == expected, got
        else:
            assert _same_rows(got, expected), got
        assert recording.interleaved() == []
        assert any(
            kind == "execute" and "_smpl_write_audit" in sql
            for kind, sql in recording.log
        )
    finally:
        sub.conn = recording._conn
        sub.close()


def _foreign_write(sub):
    # Nothing changes in the stored rows; SQLite's counter still moves.
    sub.conn.execute("UPDATE orders SET tag = tag")
    if sub.backend == "sqlite":
        sub.conn.commit()


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("path", sorted(_PATHS))
def test_no_statement_runs_between_a_read_and_its_rows_after_a_foreign_write(
    backend, path
):
    from tests.test_float_refusal_review5 import _seeded

    run, _ = _PATHS[path]
    sub = _seeded(backend)
    run(sub)
    _foreign_write(sub)
    recording = _Recording(sub.conn)
    sub.conn = recording
    try:
        try:
            run(sub)
            # DuckDB has no counter: an identical result is not detected.
            assert backend == "duckdb"
        except SourceTypeRefused as refused:
            assert backend == "sqlite"
            assert refused.reason == "unobserved_write_unverified_source"
        assert recording.interleaved() == []
    finally:
        sub.conn = recording._conn
        sub.close()


# --- a non-numeric value in a decimal column -----------------------------


def test_a_non_numeric_stored_decimal_is_refused_by_name():
    assert _stored_decimal("2.50") == Decimal("2.50")
    for value in ("true", "abc", b"\x01"):
        with pytest.raises(SourceTypeRefused) as raised:
            _stored_decimal(value)
        assert raised.value.reason == "invalid_evidence_type"


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("column", ["amount", "unit-price"])
@pytest.mark.parametrize("text", ["abc", "true", "1_000", " 1 ", "1e5", "NaN"])
def test_text_in_a_seeded_decimal_column_is_refused_not_invalid_operation(
    backend, column, text
):
    # Seeded as text, then a Decimal written: the column is marked decimal
    # and holds the text on both backends (SQLite keeps text that is not a
    # well-formed number, and '1e5' is not how the adapter writes 100000).
    sub = ColdRebuildSubstrate(backend=backend)
    try:
        sub.create_and_seed_table("t", [{"id": 0, column: text, "tag": "x"}])
        sub.apply_write_event(
            WriteEvent("t", new={"id": 1, column: Decimal("2.5"), "tag": "y"}),
            pk_col="id",
        )
        assert column in sub._table_decimal_cols["t"]
        stored_name = column.replace("-", "_")  # the stored spelling
        stored = sub.conn.execute(f"SELECT {stored_name} FROM t WHERE id = 0")
        assert stored.fetchone()[0] == text
        calls = {
            "fetch": lambda: sub.fetch_table_rows("t"),
            "oracle": lambda: sub.oracle_tables_provider(["t"])(),
            "max": lambda: dict(
                sub.rebuild_extremum_cache(
                    SortedMultisetExtremumCache(
                        QueryShape(relation="t", agg_fn="max", agg_col=column)
                    )
                ).values
            ),
            # The group keys of the extremum SQL path.
            "max group": lambda: dict(
                sub.rebuild_extremum_cache(
                    SortedMultisetExtremumCache(
                        QueryShape(
                            relation="t",
                            agg_fn="max",
                            agg_col="id",
                            group_cols=(column,),
                        )
                    )
                ).values
            ),
        }
        for name, call in calls.items():
            assert _outcome(call) == ("refused", "invalid_evidence_type"), name
        # The observed kinds refuse the group-by first.
        assert _outcome(
            lambda: sub.query_group_state(
                QueryShape(relation="t", agg_fn="count", group_cols=(column,))
            )
        ) == ("refused", "incompatible_source_types")
    finally:
        sub.close()


# --- a pool rebuild with a provenance and a float refusal ----------------


def _mixed_pool():
    from smplcache import SharedJoinAuxPool, parse_join_sql

    conn = sqlite3.connect(":memory:")
    sub = ColdRebuildSubstrate(connection=conn)
    sub.create_and_seed_table("customers", [{"id": "c1", "tier": "gold"}])
    sub.create_and_seed_table(
        "paid", [{"id": "p1", "cid": "c1", "amount": Decimal("0.5")}]
    )
    sub.create_and_seed_table("clean", [{"id": "k1", "cid": "c1", "amount": 2}])
    # Unseeded: every typed column's provenance is unknown.
    conn.execute("CREATE TABLE foreign_orders(id TEXT, cid TEXT, amount INTEGER)")
    conn.execute("INSERT INTO foreign_orders VALUES ('f1', 'c1', 3)")
    # Seeded, then a float written behind the adapter.
    conn.execute("UPDATE paid SET amount = 0.1")
    conn.commit()

    def shape(rel, name):
        return parse_join_sql(
            f"SELECT c.tier, SUM(o.amount) FROM {rel} o "
            "JOIN customers c ON o.cid = c.id GROUP BY c.tier",
            name=name,
        ).shape

    shapes = [
        shape("foreign_orders", "provenance"),
        shape("paid", "float"),
        shape("clean", "clean"),
    ]
    return sub, SharedJoinAuxPool(shapes, tables={})


def test_a_pool_rebuild_refuses_each_shape_with_its_own_reason():
    sub, pool = _mixed_pool()
    with pytest.raises(SourceTypeRefused) as raised:
        sub.rebuild_shared_join_pool(pool)
    # Any float refusal is a FloatNotExact; the others are listed with theirs.
    assert type(raised.value).__name__ == "FloatNotExact"
    assert "float" in str(raised.value)
    assert "'provenance': 'unknown_source_provenance'" in str(raised.value)
    assert pool.caches["provenance"].uncacheable_reason == "unknown_source_provenance"
    assert pool.caches["float"].uncacheable_reason == "float_not_exact"
    for name in ("provenance", "float"):
        assert pool.caches[name].values == {}
        assert name in pool.invalidated_queries
    # The sibling rebuilt from the same snapshot.
    assert "clean" not in pool.invalidated_queries
    assert dict(pool.caches["clean"].values) == {"gold": Decimal(2)}


# --- column listings are read once per read, never across reads ----------


def test_a_column_retyped_between_two_reads_is_judged_by_the_new_listing():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t(id, amount)")
    conn.execute("INSERT INTO t VALUES (1, 2)")
    conn.commit()
    sub = ColdRebuildSubstrate(connection=conn)
    shape = QueryShape(relation="t", agg_fn="sum", agg_col="amount")
    # Untyped: values are stored as written, so the read is answered.
    assert sub.query_group_state(shape) == {(): (Decimal(2), 1, 1)}
    conn.execute("DROP TABLE t")
    conn.execute("CREATE TABLE t(id, amount INTEGER)")
    conn.execute("INSERT INTO t VALUES (1, '2')")
    conn.commit()
    # INTEGER affinity converted the text: the new listing refuses it.
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(shape)
    assert raised.value.reason == "unknown_source_provenance"


def test_one_cold_read_lists_an_unseeded_tables_columns_once():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t(id, amount)")
    conn.execute("INSERT INTO t VALUES (1, 2)")
    conn.commit()
    sub = ColdRebuildSubstrate(connection=conn)
    shape = QueryShape(relation="t", agg_fn="sum", agg_col="amount")
    sub.query_group_state(shape)
    recording = _Recording(conn)
    sub.conn = recording
    try:
        assert sub.query_group_state(shape) == {(): (Decimal(2), 1, 1)}
    finally:
        sub.conn = conn
    listings = [
        sql
        for kind, sql in recording.log
        if kind == "execute" and ("table_xinfo" in sql or "table_info" in sql)
    ]
    assert len(listings) == 1, listings
