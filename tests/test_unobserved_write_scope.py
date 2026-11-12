# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Every write behind the adapter is detected, and only its table is refused.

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
    sub._sync_observed_changes()  # the table is part of the starting state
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


def test_unfingerprinted_table_is_refused_when_rows_changed_somewhere():
    sub = _regional()
    # An adapter write drops the fingerprint; with no cold read since, the
    # table cannot be shown unchanged, so the unobserved write refuses it.
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "region": 1, "amount": 5}), pk_col="id"
    )
    sub.conn.execute("UPDATE amounts SET amount = '7' WHERE id = 2")
    sub.conn.commit()
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(SUM)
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


def _external_text(rows):
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE amounts(id INT, amount TEXT)")
    conn.executemany("INSERT INTO amounts VALUES (?, ?)", rows)
    conn.commit()
    return ColdRebuildSubstrate(connection=conn)


@pytest.mark.parametrize("shape", [MIN, MAX])
def test_external_numeric_text_extremum_is_refused(shape):
    sub = _external_text([(1, "9"), (2, "10")])
    assert sub.conn.execute("SELECT MAX(amount) FROM amounts").fetchone()[0] == "9"
    cache = SortedMultisetExtremumCache(shape)
    with pytest.raises(SourceTypeRefused) as caught:
        sub.rebuild_extremum_cache(cache)
    assert caught.value.reason == "invalid_evidence_type"
    assert cache.values == {} and cache.is_invalidated
    decision, cache, rebuilt = sub.process_or_rebuild(
        shape, cache, WriteEvent("other", new={"id": 1}, event_id="e1")
    )
    assert rebuilt is False


def test_external_plain_text_extremum_is_still_certified():
    sub = _external_text([(1, "apple"), (2, "pear")])
    cache = sub.rebuild_extremum_cache(SortedMultisetExtremumCache(MAX))
    assert cache.values == {"extremum": "pear"}


def test_adapter_seeded_numeric_text_keeps_its_decimal_reading():
    # Decimals arrive as text from CDC; the adapter observed these values.
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "amounts", [{"id": 1, "amount": "9"}, {"id": 2, "amount": "10"}]
    )
    cache = sub.rebuild_extremum_cache(SortedMultisetExtremumCache(MAX))
    assert cache.values == {"extremum": Decimal(10)}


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
