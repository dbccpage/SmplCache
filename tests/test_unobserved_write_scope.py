# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""A write behind the adapter refuses its own table, and only that table.

What detects it is per backend (see test_write_provenance.py for the SQLite
write audit and the DuckDB limit); these cases change what is stored.

- DuckDB: in-place updates, count-preserving delete+insert and table swaps
  change the table's content fingerprint (row counts alone miss them).
- SQLite: DDL on the adapter's own connection (rename + CREATE TABLE AS)
  leaves ``total_changes`` alone; ``PRAGMA schema_version`` catches it.
- After an unobserved write no cold path certifies from any column of the
  written table: predicates, top-k order, join keys and join aggregates too.
- A write to one table does not revoke the provenance of the others.
- Numeric text in a table the adapter did not seed is not a cold MIN/MAX.
"""

from decimal import Decimal
import sqlite3

import pytest

from smplcache import (
    AggregateCache,
    DecisionKind,
    FloatNotExact,
    JoinCacheManager,
    QueryShape,
    SortedMultisetExtremumCache,
    SourceTypeRefused,
    TopKCache,
    WriteEvent,
    parse_join_sql,
    parse_sql,
)
from smplcache.substrate import HAS_DUCKDB, ColdRebuildSubstrate

REASON = "unobserved_write_unverified_source"
SUM = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
MIN = QueryShape(relation="amounts", agg_fn="min", agg_col="amount")
MAX = QueryShape(relation="amounts", agg_fn="max", agg_col="amount")
duckdb_only = pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")


def _duck():
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.create_and_seed_table(
        "amounts",
        [{"id": 1, "amount": Decimal("0.5")}, {"id": 2, "amount": Decimal("0.7")}],
    )
    assert sub.query_group_state(SUM) == {(): (Decimal("1.2"), 2, 2)}
    return sub


@duckdb_only
@pytest.mark.parametrize(
    "statements",
    [
        ["UPDATE amounts SET amount = 0.1::DOUBLE WHERE id = 2"],
        [
            "DELETE FROM amounts WHERE id = 2",
            "INSERT INTO amounts VALUES (2, 0.1::DOUBLE)",
        ],
        [
            "CREATE TABLE copy AS SELECT id, "
            "CASE WHEN id = 2 THEN 0.1::DOUBLE ELSE amount END AS amount FROM amounts",
            "DROP TABLE amounts",
            "ALTER TABLE copy RENAME TO amounts",
        ],
        ["UPDATE amounts SET amount = 0.3333333333333333::DOUBLE WHERE id = 1"],
    ],
)
def test_duckdb_count_preserving_writes_are_detected(statements):
    sub = _duck()
    for statement in statements:
        sub.conn.execute(statement)
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)
    for shape in (MIN, MAX):
        with pytest.raises(FloatNotExact):
            sub.rebuild_extremum_cache(SortedMultisetExtremumCache(shape))
    # Sticky: the adapter's next write does not launder the lost provenance.
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 3, "amount": Decimal(1)}), pk_col="id"
    )
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)


@duckdb_only
def test_duckdb_same_type_table_swap_is_detected():
    sub = _duck()
    sub.conn.execute("CREATE TABLE copy AS SELECT * FROM amounts")
    sub.conn.execute("DROP TABLE amounts")
    sub.conn.execute("ALTER TABLE copy RENAME TO amounts")
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)


@duckdb_only
def test_duckdb_adapter_writes_and_column_additions_are_not_detected():
    sub = _duck()
    sub.create_and_seed_table("log", [{"id": 1, "n": 1}])
    for i in range(3, 6):
        sub.apply_write_event(
            WriteEvent("amounts", new={"id": i, "amount": Decimal("0.1")}),
            pk_col="id",
        )
    sub.apply_write_event(
        WriteEvent(
            "amounts",
            old={"id": 3, "amount": Decimal("0.1")},
            new={"id": 3, "amount": Decimal("0.2")},
        ),
        pk_col="id",
    )
    sub.apply_write_event(
        WriteEvent("amounts", old={"id": 4, "amount": Decimal("0.1")}), pk_col="id"
    )
    by_region = QueryShape(
        relation="amounts", agg_fn="sum", agg_col="amount", group_cols=("region",)
    )
    # The grouped read adds the missing ``region`` column itself.
    assert list(sub.query_group_state(by_region).values()) == [(Decimal("1.5"), 4, 4)]
    assert sub.query_group_state(SUM) == {(): (Decimal("1.5"), 4, 4)}
    assert sub._unverified_tables == set()


@duckdb_only
def test_duckdb_write_to_another_table_keeps_this_one_exact():
    sub = _duck()
    sub.create_and_seed_table("log", [{"id": 1, "n": 1}])
    sub.conn.execute("UPDATE log SET n = 2 WHERE id = 1")
    assert sub.query_group_state(SUM) == {(): (Decimal("1.2"), 2, 2)}
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(QueryShape(relation="log", agg_fn="sum", agg_col="n"))
    assert caught.value.reason == REASON


def test_sqlite_rename_and_create_as_on_the_same_connection_is_detected():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    before = sub.conn.total_changes
    sub.conn.execute("ALTER TABLE amounts RENAME TO old")
    sub.conn.execute(
        "CREATE TABLE amounts AS SELECT * FROM old UNION ALL SELECT 2, 0.1"
    )
    sub.conn.commit()
    assert sub.conn.total_changes == before  # the old detector saw nothing
    with pytest.raises(FloatNotExact):
        sub.rebuild_extremum_cache(SortedMultisetExtremumCache(MIN))
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)


def test_sqlite_trigger_created_behind_the_adapter_revokes_every_table():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    sub.create_and_seed_table("log", [{"id": 1, "n": 1}])
    assert sub.query_group_state(SUM) == {(): (Decimal("0.5"), 1, 1)}
    sub.conn.execute(
        "CREATE TRIGGER launder AFTER INSERT ON log "
        "BEGIN INSERT INTO amounts VALUES (new.id + 100, 0.1); END"
    )
    # The adapter's own write now carries a float it never saw.
    sub.apply_write_event(WriteEvent("log", new={"id": 2, "n": 2}), pk_col="id")
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)


def test_sqlite_adapter_ddl_is_not_an_unobserved_write():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    assert sub.get_watermark() is None  # creates the watermark table
    by_region = QueryShape(
        relation="amounts", agg_fn="sum", agg_col="amount", group_cols=("region",)
    )
    assert list(sub.query_group_state(by_region).values()) == [(Decimal("0.5"), 1, 1)]
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "amount": Decimal("0.1"), "note": "x"}),
        pk_col="id",
    )
    assert sub.query_group_state(SUM) == {(): (Decimal("0.6"), 2, 2)}
    assert sub._unverified_tables == set()


def _regional():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "amounts",
        [{"id": 1, "region": 1, "amount": 10}],
        columns=("id", "region", "amount"),
    )
    sub.create_and_seed_table("regions", [{"id": 1, "name": "north"}])
    return sub


def _coerced():
    sub = _regional()
    sub.conn.execute("INSERT INTO amounts VALUES (2, 1.0, '20')")
    sub.conn.commit()
    return sub


def test_unobserved_write_refuses_a_predicate_column():
    shape = parse_sql("SELECT COUNT(*) FROM amounts WHERE region = 1").shape
    assert _regional().query_group_state(shape) == {(): (Decimal(0), 1, 1)}
    sub = _coerced()
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(shape)
    assert caught.value.reason == REASON
    cache = AggregateCache(shape)
    decision, cache, rebuilt = sub.process_or_rebuild(
        shape, cache, WriteEvent("amounts", new={"id": 9, "region": "x"}, event_id="e")
    )
    assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
    assert cache.values == {} and cache.uncacheable_reason == REASON


def test_unobserved_write_leaves_a_bare_row_count_certified():
    # COUNT(*) with no predicate reads no column, so no source type matters.
    shape = QueryShape(relation="amounts", agg_fn="count_star")
    assert _coerced().query_group_state(shape) == {(): (Decimal(0), 2, 2)}


def test_unobserved_write_refuses_topk_order_and_key_columns():
    parsed = parse_sql(
        "SELECT id, amount FROM amounts ORDER BY amount DESC, id ASC LIMIT 2",
        unique_key=("id",),
        topk_buffer=2,
    )
    cache = TopKCache(parsed.shape)
    _regional().rebuild_topk_cache(cache)
    assert cache.values == {0: (1, 10)}
    cache = TopKCache(parsed.shape)
    sub = _coerced()
    with pytest.raises(SourceTypeRefused) as caught:
        sub.rebuild_topk_cache(cache)
    assert caught.value.reason == REASON
    assert cache.is_invalidated
    decision, cache, rebuilt = sub.process_or_rebuild(
        parsed.shape,
        TopKCache(parsed.shape),
        WriteEvent("amounts", new={"id": 9, "region": 1, "amount": 5}, event_id="e"),
    )
    assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
    assert decision.reason == "uncacheable_source_type"


JOIN_SQL = (
    "SELECT r.name, SUM(a.amount) FROM amounts a "
    "JOIN regions r ON a.region = r.id GROUP BY r.name"
)


def test_unobserved_write_refuses_join_keys_and_join_aggregates():
    shape = parse_join_sql(JOIN_SQL).shape
    assert _regional().query_group_state(shape) == {"north": (Decimal(10), 1, 1)}
    sub = _coerced()
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(shape)
    assert caught.value.reason == REASON
    manager = JoinCacheManager(shape)
    with pytest.raises(SourceTypeRefused):
        sub.rebuild_join_manager(manager)
    assert manager.cache.values == {} and manager.cache.uncacheable_reason == REASON


def test_unobserved_write_refuses_the_whole_table_snapshot_provider():
    sub = _coerced()
    with pytest.raises(SourceTypeRefused) as caught:
        sub.oracle_tables_provider(["amounts"])()
    assert caught.value.reason == REASON
    assert sub.oracle_tables_provider(["regions"])() == {
        "regions": [{"id": 1, "name": "north"}]
    }


def test_write_to_another_table_keeps_this_one_certified():
    sub = _regional()
    sub.conn.execute("CREATE TABLE log(id INTEGER, note TEXT)")
    by_region = QueryShape(
        relation="amounts", agg_fn="sum", agg_col="amount", group_cols=("region",)
    )
    sub.conn.execute("INSERT INTO log VALUES (1, 'x')")
    sub.conn.commit()
    assert sub.query_group_state(by_region) == {1: (Decimal(10), 1, 1)}
    # Still scoped after adapter writes: the cold read re-took the fingerprint.
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "region": 1, "amount": 5}), pk_col="id"
    )
    assert sub.query_group_state(by_region) == {1: (Decimal(15), 2, 2)}
    sub.conn.execute("INSERT INTO log VALUES (2, 'y')")
    sub.conn.commit()
    assert sub.query_group_state(by_region) == {1: (Decimal(15), 2, 2)}
    # A write to a seeded table refuses that table only.
    sub.conn.execute("UPDATE regions SET name = 5 WHERE id = 1")
    sub.conn.commit()
    assert sub.query_group_state(by_region) == {1: (Decimal(15), 2, 2)}
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(parse_join_sql(JOIN_SQL).shape)
    assert caught.value.reason == REASON


def test_in_place_coercion_that_keeps_the_row_count_is_refused():
    sub = _regional()
    assert sub.query_group_state(SUM) == {(): (Decimal(10), 1, 1)}
    sub.conn.execute("UPDATE amounts SET amount = '20' WHERE id = 1")
    sub.conn.commit()
    with pytest.raises(SourceTypeRefused):
        sub.query_group_state(SUM)


def test_second_connection_write_is_scoped_to_its_table(tmp_path):
    path = str(tmp_path / "x.db")
    sub = ColdRebuildSubstrate(connection=sqlite3.connect(path))
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    sub.create_and_seed_table("other", [{"id": 1, "amount": Decimal("0.5")}])
    other = sqlite3.connect(path)
    other.execute("INSERT INTO other VALUES (2, 0.1)")
    other.commit()
    other.close()
    assert sub.query_group_state(SUM) == {(): (Decimal("0.5"), 1, 1)}
    with pytest.raises(FloatNotExact):
        sub.query_group_state(
            QueryShape(relation="other", agg_fn="sum", agg_col="amount")
        )


def _external_text(rows, declared="TEXT"):
    conn = sqlite3.connect(":memory:")
    conn.execute(f"CREATE TABLE amounts(id INT, amount {declared})")
    conn.executemany("INSERT INTO amounts VALUES (?, ?)", rows)
    conn.commit()
    return ColdRebuildSubstrate(connection=conn)


@pytest.mark.parametrize("shape", [MIN, MAX])
@pytest.mark.parametrize(
    ("declared", "reason"),
    [
        # Untyped: the text was written as text, and numeric text is no
        # MIN/MAX evidence.
        ("", "invalid_evidence_type"),
        # TEXT affinity: numeric-looking text may have been written as a
        # number, so its provenance is unknown before it is evidence at all.
        ("TEXT", "unknown_source_provenance"),
    ],
)
def test_external_numeric_text_extremum_is_refused(shape, declared, reason):
    sub = _external_text([(1, "9"), (2, "10")], declared)
    assert sub.conn.execute("SELECT MAX(amount) FROM amounts").fetchone()[0] == "9"
    cache = SortedMultisetExtremumCache(shape)
    with pytest.raises(SourceTypeRefused) as caught:
        sub.rebuild_extremum_cache(cache)
    assert caught.value.reason == reason
    assert cache.values == {} and cache.is_invalidated
    decision, cache, rebuilt = sub.process_or_rebuild(
        shape, cache, WriteEvent("other", new={"id": 1}, event_id="e1")
    )
    assert rebuilt is False


def test_external_plain_text_extremum_is_still_certified():
    sub = _external_text([(1, "apple"), (2, "pear")])
    cache = sub.rebuild_extremum_cache(SortedMultisetExtremumCache(MAX))
    assert cache.values == {"extremum": "pear"}


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_adapter_seeded_numeric_text_extremum_is_refused(backend):
    # The column is TEXT in the substrate, where MAX('9', '10') is '9'; the
    # fold would read the values as numbers and answer 10.
    if backend == "duckdb" and not HAS_DUCKDB:
        pytest.skip("duckdb not installed")
    sub = ColdRebuildSubstrate(backend=backend)
    sub.create_and_seed_table(
        "amounts", [{"id": 1, "amount": "9"}, {"id": 2, "amount": "10"}]
    )
    assert sub.conn.execute("SELECT MAX(amount) FROM amounts").fetchone()[0] == "9"
    for shape in (MIN, MAX):
        cache = SortedMultisetExtremumCache(shape)
        with pytest.raises(SourceTypeRefused) as caught:
            sub.rebuild_extremum_cache(cache)
        assert caught.value.reason == "invalid_evidence_type"
        assert cache.values == {} and cache.is_invalidated


def test_adapter_seeded_decimal_and_plain_text_extrema_are_still_certified():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "amounts",
        [
            {"id": 1, "amount": Decimal("9"), "name": "pear"},
            {"id": 2, "amount": Decimal("10.5"), "name": "apple"},
        ],
    )
    cache = sub.rebuild_extremum_cache(SortedMultisetExtremumCache(MAX))
    assert cache.values == {"extremum": Decimal("10.5")}
    by_name = QueryShape(relation="amounts", agg_fn="min", agg_col="name")
    cache = sub.rebuild_extremum_cache(SortedMultisetExtremumCache(by_name))
    assert cache.values == {"extremum": "apple"}


def test_snapshot_provider_names_a_float_refusal_for_a_decimal_table():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    sub.conn.execute("INSERT INTO amounts VALUES (2, 0.1)")
    sub.conn.commit()
    with pytest.raises(FloatNotExact):
        sub.oracle_tables_provider()()


@duckdb_only
def test_duckdb_fingerprint_covers_every_column_of_a_table_with_a_column_a():
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.create_and_seed_table("amounts", [{"id": 1, "a": 1, "amount": 10}])
    assert sub.query_group_state(SUM) == {(): (Decimal(10), 1, 1)}
    sub.conn.execute("UPDATE amounts SET amount = '20' WHERE id = 1")
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(SUM)
    assert caught.value.reason == REASON


# --- Review round on PR #55 ------------------------------------------------


def _write_before_snapshot(sub, statement):
    """Run ``statement`` behind the adapter just before the next read snapshot.

    This is the window between an up-front check and the snapshot the rows are
    read in: a check made before it does not cover the rows read after it.
    """
    fired = []

    def racing(real):
        def snapshot(**kwargs):
            if not fired:
                fired.append(True)
                sub.conn.execute(statement)
                sub.conn.commit()
            return real(**kwargs)

        return snapshot

    for name in ("consistent_snapshot", "_read_snapshot"):
        if hasattr(sub, name):
            setattr(sub, name, racing(getattr(sub, name)))
    return fired


def test_snapshot_provider_checks_inside_its_snapshot():
    sub = _regional()
    provider = sub.oracle_tables_provider(["amounts"])
    fired = _write_before_snapshot(sub, "INSERT INTO amounts VALUES (2, 1.0, '20')")
    with pytest.raises(SourceTypeRefused) as caught:
        provider()
    assert fired and caught.value.reason == REASON


def test_join_manager_checks_inside_its_snapshot():
    sub = _regional()
    manager = JoinCacheManager(parse_join_sql(JOIN_SQL).shape)
    fired = _write_before_snapshot(sub, "INSERT INTO amounts VALUES (2, 1.0, '20')")
    with pytest.raises(SourceTypeRefused) as caught:
        sub.rebuild_join_manager(manager)
    assert fired and caught.value.reason == REASON
    assert manager.cache.values == {}


def test_untyped_fetch_refuses_a_table_written_behind_the_adapter():
    sub = _coerced()
    with pytest.raises(SourceTypeRefused) as caught:
        sub.fetch_table_rows("amounts")
    assert caught.value.reason == REASON
    assert sub.fetch_table_rows("regions") == [{"id": 1, "name": "north"}]


def test_pool_rebuild_refuses_only_the_shapes_reading_the_written_table():
    from smplcache import SharedJoinAuxPool

    sub = _regional()
    sub.create_and_seed_table("zones", [{"id": 1, "name": "z"}])
    tainted = parse_join_sql(JOIN_SQL, name="a").shape
    clean = parse_join_sql(
        "SELECT z.name, COUNT(*) FROM regions r JOIN zones z ON r.id = z.id "
        "GROUP BY z.name",
        name="b",
    ).shape
    pool = SharedJoinAuxPool(
        [tainted, clean],
        tables={
            rel: sub.fetch_table_rows(rel) for rel in ("amounts", "regions", "zones")
        },
    )
    sub.conn.execute("INSERT INTO amounts VALUES (2, 1.0, '20')")
    sub.conn.commit()
    with pytest.raises(SourceTypeRefused):
        sub.rebuild_shared_join_pool(pool)
    assert pool.caches["a"].values == {} and "a" in pool.invalidated_queries
    assert pool.caches["a"].uncacheable_reason == REASON
    assert pool.caches["b"].values == {"z": 1}
    assert "b" not in pool.invalidated_queries


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_scope_holds_through_the_normal_cdc_loop(backend):
    if backend == "duckdb" and not HAS_DUCKDB:
        pytest.skip("duckdb not installed")
    sub = ColdRebuildSubstrate(backend=backend)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    sub.create_and_seed_table("logs", [{"id": 1, "n": 1}])
    # No cold read between the adapter's write and the write behind it.
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "amount": 5}), pk_col="id"
    )
    sub.conn.execute("INSERT INTO logs VALUES (2, 2)")
    sub.conn.commit()
    assert sub.query_group_state(SUM) == {(): (Decimal(15), 2, 2)}
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(QueryShape(relation="logs", agg_fn="sum", agg_col="n"))
    assert caught.value.reason == REASON
    # The written table stays refused through later adapter writes to it.
    sub.apply_write_event(WriteEvent("logs", new={"id": 3, "n": 3}), pk_col="id")
    sub.apply_write_event(
        WriteEvent("logs", old={"id": 2, "n": 2}, new={"id": 2, "n": 9}), pk_col="id"
    )
    sub.apply_write_event(WriteEvent("logs", old={"id": 2, "n": 9}), pk_col="id")
    with pytest.raises(SourceTypeRefused):
        sub.query_group_state(QueryShape(relation="logs", agg_fn="sum", agg_col="n"))
    assert sub.query_group_state(SUM) == {(): (Decimal(15), 2, 2)}


class _RacingConnection:
    """A connection whose next commit is followed at once by a foreign write."""

    def __init__(self, conn, foreign_write):
        self._conn, self._foreign_write, self.armed = conn, foreign_write, False

    def _committed(self):
        if self.armed:
            self.armed = False
            self._foreign_write()

    def commit(self):
        self._conn.commit()
        self._committed()

    def execute(self, sql, *args):
        result = self._conn.execute(sql, *args)
        if sql == "COMMIT":
            self._committed()
        return result

    def __getattr__(self, name):
        return getattr(self._conn, name)


@pytest.mark.parametrize("seed", [False, True])
def test_sqlite_write_committing_inside_an_adapter_write_is_not_absorbed(
    tmp_path, seed
):
    path = str(tmp_path / "x.db")
    other = sqlite3.connect(path)

    def foreign_write():
        other.execute("INSERT INTO amounts VALUES (99, 0.1)")
        other.commit()

    conn = _RacingConnection(sqlite3.connect(path), foreign_write)
    sub = ColdRebuildSubstrate(connection=conn)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    conn.armed = True
    if seed:
        sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    else:
        sub.apply_write_event(
            WriteEvent("amounts", new={"id": 2, "amount": Decimal("0.2")}),
            pk_col="id",
        )
    assert not conn.armed
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)
    other.close()


@duckdb_only
@pytest.mark.parametrize("seed", [False, True])
def test_duckdb_write_committing_inside_an_adapter_write_is_not_absorbed(seed):
    import duckdb

    real = duckdb.connect(":memory:")
    other = real.cursor()

    def foreign_write():
        other.execute("INSERT INTO amounts VALUES (99, 0.1::DOUBLE)")

    conn = _RacingConnection(real, foreign_write)
    sub = ColdRebuildSubstrate(connection=conn, backend="duckdb")
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    conn.armed = True
    if seed:
        sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    else:
        sub.apply_write_event(
            WriteEvent("amounts", new={"id": 2, "amount": Decimal("0.2")}),
            pk_col="id",
        )
    assert not conn.armed
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)


def test_sqlite_unrelated_schema_changes_do_not_refuse_any_table():
    sub = _regional()
    sub.conn.execute("CREATE INDEX amounts_region ON amounts(region)")
    sub.conn.execute("CREATE TABLE elsewhere(id INTEGER)")
    sub.conn.execute("INSERT INTO elsewhere VALUES (1)")
    sub.conn.commit()
    by_region = QueryShape(
        relation="amounts", agg_fn="sum", agg_col="amount", group_cols=("region",)
    )
    assert sub.query_group_state(by_region) == {1: (Decimal(10), 1, 1)}
    assert sub.query_group_state(parse_join_sql(JOIN_SQL).shape) == {
        "north": (Decimal(10), 1, 1)
    }
    assert sub._unverified_tables == set()


def test_sqlite_column_definition_changed_behind_the_adapter_is_refused():
    sub = _regional()
    sub.conn.execute("ALTER TABLE amounts ADD COLUMN extra REAL")
    sub.conn.commit()
    with pytest.raises(SourceTypeRefused):
        sub.query_group_state(SUM)
    assert sub._unverified_tables == {"amounts"}


def _count_scans(sub):
    scans = []
    real = sub._scan_content

    def scan(rel):
        scans.append(rel)
        return real(rel)

    sub._scan_content = scan
    return scans


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_adapter_writes_never_rescan_a_table(backend):
    if backend == "duckdb" and not HAS_DUCKDB:
        pytest.skip("duckdb not installed")
    sub = ColdRebuildSubstrate(backend=backend)
    sub.create_and_seed_table(
        "amounts", [{"id": i, "amount": Decimal(i)} for i in range(1, 6)]
    )
    sub.create_and_seed_table("other", [{"id": 1, "n": 1}])
    scans = _count_scans(sub)
    for i in range(6, 16):
        sub.apply_write_event(
            WriteEvent("amounts", new={"id": i, "amount": Decimal(i)}), pk_col="id"
        )
    for i in range(1, 6):
        sub.apply_write_event(
            WriteEvent(
                "amounts",
                old={"id": i, "amount": Decimal(i)},
                new={"id": i, "amount": Decimal("0.5")},
            ),
            pk_col="id",
        )
    for i in range(6, 11):
        sub.apply_write_event(
            WriteEvent("amounts", old={"id": i, "amount": Decimal(i)}), pk_col="id"
        )
    assert scans == []
    assert sub.query_group_state(SUM) == {(): (Decimal("67.5"), 10, 10)}
    # A cold read compares only the table it reads: none on SQLite when its
    # change counters did not move, exactly one on DuckDB.
    assert scans == ([] if backend == "sqlite" else ["amounts"])
    # The maintained fingerprint is exactly what a scan finds.
    assert sub._table_fingerprints["amounts"] == sub._scan_fingerprint("amounts")
    assert sub._unverified_tables == set()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_a_join_read_compares_each_of_its_tables_once(backend):
    if backend == "duckdb" and not HAS_DUCKDB:
        pytest.skip("duckdb not installed")
    sub = ColdRebuildSubstrate(backend=backend)
    sub.create_and_seed_table(
        "amounts",
        [{"id": 1, "region": 1, "amount": 10}],
        columns=("id", "region", "amount"),
    )
    sub.create_and_seed_table("regions", [{"id": 1, "name": "north"}])
    sub.create_and_seed_table("other", [{"id": 1, "n": 1}])
    sub.conn.execute("INSERT INTO other VALUES (2, 2)")  # moves SQLite's counters
    if backend == "sqlite":
        sub.conn.commit()
    scans = _count_scans(sub)
    shape = parse_join_sql(JOIN_SQL).shape
    assert sub.query_group_state(shape) == {"north": (Decimal(10), 1, 1)}
    assert sorted(scans) == ["amounts", "regions"]
    del scans[:]
    manager = JoinCacheManager(shape)
    sub.rebuild_join_manager(manager)
    assert manager.cache.values == {"north": Decimal(10)}
    # SQLite already compared both tables against the moved counters.
    assert sorted(scans) == ([] if backend == "sqlite" else ["amounts", "regions"])


def test_truncate_and_table_ddl_keep_the_fingerprint_current():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "amount": Decimal(1), "note": "x"}),
        pk_col="id",
    )
    assert sub._table_fingerprints["amounts"] == sub._scan_fingerprint("amounts")
    sub.apply_write_event(
        WriteEvent("amounts", explicit_operation="TRUNCATE"), pk_col="id"
    )
    assert sub._table_fingerprints["amounts"] == sub._scan_fingerprint("amounts")
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 3, "amount": Decimal(2)}), pk_col="id"
    )
    assert sub.query_group_state(SUM) == {(): (Decimal(2), 1, 1)}
    assert sub._unverified_tables == set()


def test_failed_adapter_write_rolls_the_fingerprint_back():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    sub.conn.execute("CREATE UNIQUE INDEX one_id ON amounts(id)")
    sub.conn.commit()
    with pytest.raises(sqlite3.IntegrityError):
        sub.apply_write_event(
            WriteEvent("amounts", new={"id": 1, "amount": Decimal(1)}), pk_col="id"
        )
    assert sub.query_group_state(SUM) == {(): (Decimal("0.5"), 1, 1)}
    assert sub._unverified_tables == set()


def test_sqlite_without_returning_rescans_and_still_detects(monkeypatch):
    import smplcache.substrate as substrate

    monkeypatch.setattr(substrate.sqlite3, "sqlite_version_info", (3, 31, 0))
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "amount": Decimal("0.2")}), pk_col="id"
    )
    sub.apply_write_event(
        WriteEvent(
            "amounts",
            old={"id": 2, "amount": Decimal("0.2")},
            new={"id": 2, "amount": Decimal("0.3")},
        ),
        pk_col="id",
    )
    assert sub.query_group_state(SUM) == {(): (Decimal("0.8"), 2, 2)}
    sub.conn.execute("INSERT INTO amounts VALUES (3, 0.1)")
    sub.conn.commit()
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 4, "amount": Decimal(1)}), pk_col="id"
    )
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)


def test_sqlite_same_rows_under_a_different_column_affinity_are_refused():
    sub = _regional()
    sub.conn.execute("ALTER TABLE amounts RENAME TO old")
    sub.conn.execute("CREATE TABLE amounts(id INTEGER, region INTEGER, amount NUMERIC)")
    sub.conn.execute("INSERT INTO amounts SELECT * FROM old")
    sub.conn.commit()
    assert sub.conn.execute("SELECT * FROM amounts").fetchall() == [(1, 1, 10)]
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(SUM)
    assert caught.value.reason == REASON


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


def test_write_that_fails_to_commit_leaves_the_fingerprint_unmoved():
    conn = _FailingCommit(sqlite3.connect(":memory:"))
    sub = ColdRebuildSubstrate(connection=conn)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    before = sub._table_fingerprints["amounts"]
    conn.armed = True
    with pytest.raises(sqlite3.OperationalError):
        sub.apply_write_event(
            WriteEvent("amounts", new={"id": 2, "amount": Decimal(1)}), pk_col="id"
        )
    assert sub._table_fingerprints["amounts"] == before
    assert sub.query_group_state(SUM) == {(): (Decimal("0.5"), 1, 1)}
    assert sub._unverified_tables == set()
