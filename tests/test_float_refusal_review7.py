# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Review 7 of the merged PR #56 head: the seams between the two lanes.

- Inside the caller's ``consistent_snapshot()`` block the caller's own DDL,
  writes and ``ROLLBACK TO`` run between two adapter reads: every read
  verifies on its own (column listings, audit, definition check).
- A refusal raised while a pool or join manager fetches rows empties and
  invalidates every cache reading that relation; columns no shape reads
  refuse nothing.
- A pool rebuild never leaves a refused shape valid, whatever it raises.
- A decimal column reads back only what the adapter writes.
- MIN/MAX over numbers and text is a named refusal.
"""

from decimal import Decimal

from hypothesis import assume, given, settings, strategies as st
import pytest

import smplcache.join as join_module
from smplcache import (
    AggregateCache,
    JoinCacheManager,
    QueryShape,
    SharedJoinAuxPool,
    SortedMultisetExtremumCache,
    SourceTypeRefused,
    WriteEvent,
    parse_join_sql,
    parse_sql,
)
from smplcache.smplcache import DecisionKind
from smplcache.substrate import HAS_DUCKDB, ColdRebuildSubstrate, _stored_decimal

duckdb_only = pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")
BACKENDS = ["sqlite", pytest.param("duckdb", marks=duckdb_only)]

SUM_V = QueryShape(relation="t", agg_fn="sum", agg_col="v")
MAX_V = QueryShape(relation="t", agg_fn="max", agg_col="v")
COUNT_G = QueryShape(relation="t", agg_fn="count", group_cols=("g",))
COUNT_G2 = QueryShape(relation="t", agg_fn="count", group_cols=("g2",))
EVENT = WriteEvent("t", new={"id": 99}, event_id="e")


def _untyped(sub):
    sub.conn.execute("CREATE TABLE t (g, v)")
    sub.conn.execute("INSERT INTO t VALUES ('x', 1), ('y', 2)")
    sub.conn.commit()


def _refused_and_emptied(sub, shape, cache, reason):
    """The read refuses with ``reason`` and the cache holds nothing."""
    decision, after, _ = sub.process_or_rebuild(shape, cache, EVENT)
    assert decision.kind == DecisionKind.UNSUPPORTED
    assert after.uncacheable_reason == reason
    assert dict(after.values) == {}


# --- F1: each read inside the caller's block verifies on its own ----------


def test_table_recreated_with_integer_affinity_inside_the_block_is_refused():
    sub = ColdRebuildSubstrate()
    _untyped(sub)
    with sub.consistent_snapshot():
        cache = sub.rebuild_aggregate_cache(SUM_V)
        assert dict(cache.values) == {(): Decimal(3)}
        sub.conn.execute("DROP TABLE t")
        sub.conn.execute("CREATE TABLE t (g, v INTEGER)")
        # INTEGER affinity converts the text '20' and the float 1.0.
        sub.conn.execute("INSERT INTO t VALUES ('x', '20'), ('y', 1.0)")
        _refused_and_emptied(sub, SUM_V, cache, "unknown_source_provenance")


@pytest.mark.parametrize("agg", ["sum", "max"])
def test_column_dropped_and_added_as_integer_inside_the_block_is_refused(agg):
    sub = ColdRebuildSubstrate()
    _untyped(sub)
    shape = SUM_V if agg == "sum" else MAX_V
    with sub.consistent_snapshot():
        if agg == "sum":
            cache = sub.rebuild_aggregate_cache(shape)
            assert dict(cache.values) == {(): Decimal(3)}
        else:
            cache = sub.rebuild_extremum_cache(SortedMultisetExtremumCache(shape))
            assert dict(cache.values) == {"extremum": Decimal(2)}
        sub.conn.execute("ALTER TABLE t DROP COLUMN v")
        sub.conn.execute("ALTER TABLE t ADD COLUMN v INTEGER")
        sub.conn.execute("UPDATE t SET v = '7'")
        _refused_and_emptied(sub, shape, cache, "unknown_source_provenance")


def test_group_column_dropped_inside_the_block_is_refused():
    # SQLite reads the missing double-quoted "g" as the literal 'g'.
    sub = ColdRebuildSubstrate()
    _untyped(sub)
    with sub.consistent_snapshot():
        cache = sub.rebuild_aggregate_cache(COUNT_G)
        assert set(cache.values) == {"x", "y"}
        sub.conn.execute("ALTER TABLE t DROP COLUMN g")
        _refused_and_emptied(sub, COUNT_G, cache, "unverified_column_type")


def test_caller_rollback_to_a_savepoint_inside_the_block_is_seen():
    sub = ColdRebuildSubstrate()
    _untyped(sub)
    with sub.consistent_snapshot():
        sub.conn.execute("SAVEPOINT caller")
        sub.conn.execute("ALTER TABLE t ADD COLUMN g2")
        sub.conn.execute("UPDATE t SET g2 = 'p'")
        cache = sub.rebuild_aggregate_cache(COUNT_G2)
        assert set(cache.values) == {"p"}
        sub.conn.execute("ROLLBACK TO caller")
        sub.conn.execute("RELEASE caller")
        # g2 is gone: it would read as the literal 'g2'.
        _refused_and_emptied(sub, COUNT_G2, cache, "unverified_column_type")


def test_seeded_table_shadowed_by_a_temp_view_inside_the_block_is_refused():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("t", [{"id": 1, "amount": Decimal("0.5")}])
    shape = QueryShape(relation="t", agg_fn="sum", agg_col="amount")
    with sub.consistent_snapshot():
        cache = sub.rebuild_aggregate_cache(shape)
        assert dict(cache.values) == {(): Decimal("0.5")}
        sub.conn.execute("CREATE TEMP VIEW t AS SELECT 1 AS id, 7 AS amount")
        # The same refusal as outside any block: the table was redefined.
        _refused_and_emptied(sub, shape, cache, "float_not_exact")
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(shape)
    assert raised.value.reason == "float_not_exact"


def test_one_listing_per_read_inside_the_block():
    # The memo still serves the checks of one read: each read lists the
    # relation once, and the next read lists it again.
    sub = ColdRebuildSubstrate()
    _untyped(sub)
    listed = []
    sub.conn.set_trace_callback(
        lambda sql: listed.append(sql) if "table_xinfo" in sql else None
    )
    with sub.consistent_snapshot():
        sub.query_group_state(SUM_V)
        first = len(listed)
        sub.query_group_state(SUM_V)
    sub.conn.set_trace_callback(None)
    assert first == 1
    assert len(listed) == 2


# --- F2: refusals while a pool or join manager fetches rows ---------------

JC = "SELECT c.tier, COUNT(*) FROM t o JOIN c c ON o.tag = c.id GROUP BY c.tier"
JS = "SELECT c.tier, SUM(o.amount) FROM t o JOIN c c ON o.tag = c.id GROUP BY c.tier"
JU = "SELECT c.tier, COUNT(*) FROM u o JOIN c c ON o.g = c.id GROUP BY c.tier"


def _state(pool):
    return {
        name: (
            dict(cache.values),
            cache.uncacheable_reason,
            name in pool.invalidated_queries,
        )
        for name, cache in pool.caches.items()
    }


def _pool(*specs):
    return SharedJoinAuxPool(
        [parse_join_sql(sql, name=name).shape for name, sql in specs], tables={}
    )


def _text_then_decimal(backend):
    """``t.amount`` is decimal-marked and holds the text 'seven'."""
    sub = ColdRebuildSubstrate(backend=backend)
    sub.create_and_seed_table("c", [{"id": "a", "tier": "g"}])
    sub.create_and_seed_table("t", [{"id": 1, "tag": "a", "amount": "seven"}])
    sub.create_and_seed_table("u", [{"id": 1, "g": "a"}])
    return sub


def _write_second_rows(sub, amount=Decimal(1)):
    sub.apply_write_event(
        WriteEvent("t", new={"id": 2, "tag": "a", "amount": amount}), pk_col="id"
    )
    sub.apply_write_event(WriteEvent("u", new={"id": 2, "g": "a"}), pk_col="id")


@pytest.mark.parametrize("backend", BACKENDS)
def test_pool_rebuilds_over_an_unread_column_holding_text(backend):
    sub = _text_then_decimal(backend)
    pool = _pool(("tc", JC), ("uc", JU))
    sub.rebuild_shared_join_pool(pool)
    _write_second_rows(sub)
    assert "amount" in sub._table_decimal_cols["t"]
    # No shape reads amount: both shapes rebuild to the two rows.
    sub.rebuild_shared_join_pool(pool)
    assert _state(pool) == {
        "tc": ({"g": Decimal(2)}, None, False),
        "uc": ({"g": Decimal(2)}, None, False),
    }


@pytest.mark.parametrize("backend", BACKENDS)
def test_pool_rebuilds_over_unread_colliding_columns(backend):
    sub = ColdRebuildSubstrate(backend=backend)
    sub.create_and_seed_table("c", [{"id": "a", "tier": "g"}])
    sub.create_and_seed_table("t", [{"id": 1, "tag": "a"}])
    sub.conn.execute("CREATE TABLE u (id INTEGER, g TEXT)")
    sub.conn.execute("INSERT INTO u VALUES (1, 'a')")
    sub.conn.commit()
    pool = _pool(("tc", JC), ("uc", JU))
    first = None if backend == "sqlite" else "unknown_source_provenance"
    try:
        sub.rebuild_shared_join_pool(pool)
    except SourceTypeRefused as refused:
        assert refused.reason == first
    sub.conn.execute('ALTER TABLE u ADD COLUMN "a-b" INTEGER')
    sub.conn.execute("ALTER TABLE u ADD COLUMN a_b INTEGER")
    sub.conn.execute("INSERT INTO u VALUES (2, 'a', 1, 2)")
    sub.conn.commit()
    sub.apply_write_event(WriteEvent("t", new={"id": 2, "tag": "a"}), pk_col="id")
    if backend == "sqlite":
        sub.rebuild_shared_join_pool(pool)
        assert _state(pool)["uc"] == ({"g": Decimal(2)}, None, False)
    else:
        # Every unseeded DuckDB column is of unknown provenance (#62).
        with pytest.raises(SourceTypeRefused) as raised:
            sub.rebuild_shared_join_pool(pool)
        assert raised.value.reason == "unknown_source_provenance"
        assert _state(pool)["uc"] == ({}, "unknown_source_provenance", True)
    assert _state(pool)["tc"] == ({"g": Decimal(2)}, None, False)


@pytest.mark.parametrize("backend", BACKENDS)
def test_pool_fetch_refusal_invalidates_every_shape_reading_the_relation(backend):
    sub = _text_then_decimal(backend)
    pool = _pool(("tc", JC), ("ts", JS), ("uc", JU))
    with pytest.raises(SourceTypeRefused):
        sub.rebuild_shared_join_pool(pool)
    sub.rebuild_shared_join_pool(pool, shape_names=["tc", "uc"])
    assert _state(pool)["tc"] == ({"g": Decimal(1)}, None, False)
    _write_second_rows(sub)
    # ts reads amount, whose 'seven' the fetch refuses: t has no rows, and
    # every shape reading t (tc as well) is emptied and invalidated.
    with pytest.raises(SourceTypeRefused) as raised:
        sub.rebuild_shared_join_pool(pool)
    assert raised.value.reason == "invalid_evidence_type"
    assert _state(pool) == {
        "tc": ({}, "invalid_evidence_type", True),
        "ts": ({}, "invalid_evidence_type", True),
        "uc": ({"g": Decimal(2)}, None, False),
    }


@pytest.mark.parametrize("backend", BACKENDS)
def test_pool_shape_rebuild_fetch_refusal_invalidates_its_siblings_on_the_relation(
    backend,
):
    sub = _text_then_decimal(backend)
    pool = _pool(("tc", JC), ("ts", JS), ("uc", JU))
    with pytest.raises(SourceTypeRefused):
        sub.rebuild_shared_join_pool(pool)
    sub.rebuild_shared_join_pool(pool, shape_names=["tc", "uc"])
    _write_second_rows(sub)
    # Rebuilding ts alone: tc reads t too and must not keep its old value.
    with pytest.raises(SourceTypeRefused) as raised:
        sub.rebuild_pool_shape(pool, "ts")
    assert raised.value.reason == "invalid_evidence_type"
    state = _state(pool)
    assert state["tc"] == ({}, "invalid_evidence_type", True)
    assert state["ts"] == ({}, "invalid_evidence_type", True)


@pytest.mark.parametrize("backend", BACKENDS)
def test_join_manager_rebuilds_over_an_unread_column_holding_text(backend):
    sub = _text_then_decimal(backend)
    manager = JoinCacheManager(parse_join_sql(JC).shape)
    sub.rebuild_join_manager(manager)
    _write_second_rows(sub)
    sub.rebuild_join_manager(manager)
    assert dict(manager.cache.values) == {"g": Decimal(2)}
    assert manager.cache.uncacheable_reason is None


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("kind", ["pool", "manager"])
def test_any_refusal_while_rows_are_fetched_invalidates_the_caches(
    backend, kind, monkeypatch
):
    sub = ColdRebuildSubstrate(backend=backend)
    sub.create_and_seed_table("c", [{"id": "a", "tier": "g"}])
    sub.create_and_seed_table("t", [{"id": 1, "tag": "a"}])
    sub.create_and_seed_table("u", [{"id": 1, "g": "a"}])
    pool = _pool(("tc", JC), ("uc", JU))
    manager = JoinCacheManager(parse_join_sql(JC).shape)
    sub.rebuild_shared_join_pool(pool)
    sub.rebuild_join_manager(manager)
    real = ColdRebuildSubstrate._fetch_table_rows

    def refusing(self, table_name, **kwargs):
        if table_name == "t":
            raise SourceTypeRefused("injected", reason="injected_refusal")
        return real(self, table_name, **kwargs)

    monkeypatch.setattr(ColdRebuildSubstrate, "_fetch_table_rows", refusing)
    with pytest.raises(SourceTypeRefused) as raised:
        if kind == "pool":
            sub.rebuild_shared_join_pool(pool)
        else:
            sub.rebuild_join_manager(manager)
    assert raised.value.reason == "injected_refusal"
    if kind == "pool":
        assert _state(pool) == {
            "tc": ({}, "injected_refusal", True),
            "uc": ({"g": Decimal(1)}, None, False),
        }
    else:
        assert dict(manager.cache.values) == {}
        assert manager.cache.uncacheable_reason == "injected_refusal"
        assert manager.aux_state.is_invalidated


# --- F3: whatever a pool rebuild raises, no refused shape stays valid ------

JA = "SELECT o.tag, SUM(o.amount) FROM t o JOIN c c ON o.tag = c.id GROUP BY o.tag"
JX = "SELECT c.tier, SUM(o.v) FROM x o JOIN c c ON o.g = c.id GROUP BY c.tier"


@pytest.mark.parametrize("backend", BACKENDS)
def test_text_in_a_pool_sum_is_a_named_refusal_and_the_sibling_rebuilds(backend):
    sub = ColdRebuildSubstrate(backend=backend)
    sub.create_and_seed_table("c", [{"id": "a", "tier": "g"}])
    sub.create_and_seed_table("t", [{"id": 1, "tag": "a", "amount": Decimal(5)}])
    pool = _pool(("cnt", JC), ("sum", JA))
    sub.rebuild_shared_join_pool(pool)
    sub.apply_write_event(
        WriteEvent("t", new={"id": 2, "tag": "a", "amount": "x7"}), pk_col="id"
    )
    with pytest.raises(SourceTypeRefused) as raised:
        sub.rebuild_shared_join_pool(pool)
    assert raised.value.reason == "invalid_evidence_type"
    assert _state(pool) == {
        "cnt": ({"g": Decimal(2)}, None, False),
        "sum": ({}, "invalid_evidence_type", True),
    }


@pytest.mark.parametrize("value", ["x7", True, b"1"])
def test_non_numeric_sum_fold_is_a_named_refusal(value):
    with pytest.raises(SourceTypeRefused) as raised:
        AggregateCache.from_rows(SUM_V, [{"v": 1}, {"v": value}])
    assert raised.value.reason == "invalid_evidence_type"


def _provenance_and_text_pool():
    """xsum is refused by provenance; tsum's rebuild meets the text 'x7'."""
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("c", [{"id": "a", "tier": "g"}])
    sub.create_and_seed_table("t", [{"id": 1, "tag": "a", "amount": Decimal(5)}])
    sub.conn.execute("CREATE TABLE x (id, g, v)")
    sub.conn.execute("INSERT INTO x VALUES (1, 'a', 3)")
    sub.conn.commit()
    pool = _pool(("xsum", JX), ("tsum", JA), ("cnt", JC))
    sub.rebuild_shared_join_pool(pool)
    assert _state(pool)["xsum"] == ({"g": Decimal(3)}, None, False)
    sub.conn.execute("DROP TABLE x")
    sub.conn.execute("CREATE TABLE x (id, g, v INTEGER)")
    sub.conn.execute("INSERT INTO x VALUES (1, 'a', '40')")
    sub.conn.commit()
    sub.apply_write_event(
        WriteEvent("t", new={"id": 2, "tag": "a", "amount": "x7"}), pk_col="id"
    )
    return sub, pool


def test_pool_lists_a_text_sum_beside_a_provenance_refusal():
    sub, pool = _provenance_and_text_pool()
    with pytest.raises(SourceTypeRefused) as raised:
        sub.rebuild_shared_join_pool(pool)
    assert "xsum" in str(raised.value) and "tsum" in str(raised.value)
    assert _state(pool) == {
        "xsum": ({}, "unknown_source_provenance", True),
        "tsum": ({}, "invalid_evidence_type", True),
        "cnt": ({"g": Decimal(2)}, None, False),
    }


@pytest.mark.parametrize("failing", ["xsum", "tsum", "cnt"])
def test_an_arbitrary_rebuild_error_propagates_and_leaves_nothing_valid(
    failing, monkeypatch
):
    sub, pool = _provenance_and_text_pool()
    real = join_module.rebuild_join_cache

    def failing_rebuild(shape, *args, **kwargs):
        if shape.name == failing:
            raise RuntimeError("injected")
        return real(shape, *args, **kwargs)

    monkeypatch.setattr(join_module, "rebuild_join_cache", failing_rebuild)
    with pytest.raises(RuntimeError, match="injected"):
        sub.rebuild_shared_join_pool(pool)
    state = _state(pool)
    assert state["xsum"] == ({}, "unknown_source_provenance", True)
    # No shape keeps a value the rebuild may have left stale.
    for name in ("tsum", "cnt"):
        assert state[name][0] == {} and state[name][2], name


def test_an_arbitrary_rebuild_error_without_refusals_invalidates_every_shape(
    monkeypatch,
):
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("c", [{"id": "a", "tier": "g"}])
    sub.create_and_seed_table("t", [{"id": 1, "tag": "a", "amount": Decimal(5)}])
    pool = _pool(("cnt", JC), ("sum", JA))
    sub.rebuild_shared_join_pool(pool)
    real = join_module.rebuild_join_cache

    def failing_rebuild(shape, *args, **kwargs):
        if shape.name == "cnt":
            raise RuntimeError("injected")
        return real(shape, *args, **kwargs)

    monkeypatch.setattr(join_module, "rebuild_join_cache", failing_rebuild)
    with pytest.raises(RuntimeError, match="injected"):
        sub.rebuild_shared_join_pool(pool)
    assert all(not values and stale for values, _, stale in _state(pool).values())


# --- F4: a decimal column reads back only what the adapter writes ---------


@given(st.decimals(allow_nan=False, allow_infinity=False))
def test_written_spelling_reads_back_equal(value):
    if value == 0 and value.is_signed():
        value = abs(value)  # the writer stores zero unsigned
    assert _stored_decimal(str(value)) == value


@pytest.mark.parametrize(
    "value",
    [
        "1_000",
        " 1 ",
        "1 ",
        "1e5",
        "1E5",
        "+1",
        ".5",
        "1.",
        "",
        "NaN",
        "nan",
        "sNaN",
        "Infinity",
        "-Infinity",
        "inf",
        "abc",
        "true",
        "１",  # a full-width digit Decimal() accepts
        b"1",
        True,
        False,
        float("nan"),
        float("inf"),
        Decimal("NaN"),
        Decimal("-Infinity"),
    ],
)
def test_anything_the_writer_never_stores_is_refused(value):
    with pytest.raises(SourceTypeRefused) as raised:
        _stored_decimal(value)
    assert raised.value.reason == "invalid_evidence_type"


@pytest.mark.parametrize("backend", BACKENDS)
@settings(max_examples=40, deadline=None)
@given(
    st.decimals(
        allow_nan=False,
        allow_infinity=False,
        min_value=Decimal("-1E+27"),
        max_value=Decimal("1E+27"),
        places=10,
    )
)
def test_adapter_written_decimals_round_trip_through_every_reader(backend, value):
    sub = ColdRebuildSubstrate(backend=backend)
    try:
        try:
            sub.create_and_seed_table("t", [{"id": 1, "amount": Decimal("0.5")}])
            sub.apply_write_event(
                WriteEvent("t", new={"id": 2, "amount": value}), pk_col="id"
            )
        except ValueError as refused:
            assume("substrate_decimal_not_exactly_representable" not in str(refused))
            raise
        expected = abs(value) if value == 0 else value
        rows = {row["id"]: row["amount"] for row in sub.fetch_table_rows("t")}
        assert rows == {1: Decimal("0.5"), 2: expected}
        shape = QueryShape(relation="t", agg_fn="max", agg_col="amount")
        maximum = sub.rebuild_extremum_cache(SortedMultisetExtremumCache(shape))
        assert dict(maximum.values) == {"extremum": max(Decimal("0.5"), expected)}
        grouped = QueryShape(
            relation="t", agg_fn="max", agg_col="id", group_cols=("amount",)
        )
        keys = sub.rebuild_extremum_cache(SortedMultisetExtremumCache(grouped))
        assert set(keys.values) == set(rows.values())
    finally:
        sub.close()


# --- F6: MIN/MAX over numbers and text ------------------------------------


@pytest.mark.parametrize(
    "ddl", ["CREATE TABLE x (id ANY, g ANY) STRICT", "CREATE TABLE x (id, g)"]
)
@pytest.mark.parametrize("agg", ["max", "min"])
def test_extremum_over_numbers_and_text_is_a_named_refusal(ddl, agg):
    sub = ColdRebuildSubstrate()
    sub.conn.execute(ddl)
    sub.conn.execute("INSERT INTO x VALUES (1, 5), (2, 'a')")
    sub.conn.commit()
    shape = QueryShape(relation="x", agg_fn=agg, agg_col="g")
    with pytest.raises(SourceTypeRefused) as raised:
        sub.rebuild_extremum_cache(SortedMultisetExtremumCache(shape))
    assert raised.value.reason == "incompatible_source_types"
    cache = SortedMultisetExtremumCache(shape)
    decision, after, _ = sub.process_or_rebuild(
        shape, cache, WriteEvent("x", new={"id": 9}, event_id="e")
    )
    assert decision.kind == DecisionKind.UNSUPPORTED
    assert after.uncacheable_reason == "incompatible_source_types"
    assert dict(after.values) == {}


def test_extremum_groups_of_different_kinds_still_certify():
    # Each group holds one kind: SQL and the fold agree group by group.
    sub = ColdRebuildSubstrate()
    sub.conn.execute("CREATE TABLE x (id, k, g)")
    sub.conn.execute("INSERT INTO x VALUES (1, 'n', 5), (2, 'n', 7), (3, 's', 'a')")
    sub.conn.commit()
    shape = QueryShape(relation="x", agg_fn="max", agg_col="g", group_cols=("k",))
    cache = sub.rebuild_extremum_cache(SortedMultisetExtremumCache(shape))
    assert dict(cache.values) == {"n": Decimal(7), "s": "a"}


def test_extremum_over_numbers_text_and_a_float_is_refused_as_a_float():
    sub = ColdRebuildSubstrate()
    sub.conn.execute("CREATE TABLE x (id, g)")
    sub.conn.execute("INSERT INTO x VALUES (1, 5), (2, 'a'), (3, 1.5)")
    sub.conn.commit()
    shape = QueryShape(relation="x", agg_fn="max", agg_col="g")
    with pytest.raises(SourceTypeRefused) as raised:
        sub.rebuild_extremum_cache(SortedMultisetExtremumCache(shape))
    assert raised.value.reason == "float_not_exact"


@pytest.mark.parametrize("backend", BACKENDS)
def test_pool_reads_the_primary_key_too(backend):
    # The pool keys its rows by the primary key: text in a decimal-marked
    # id column is refused although no shape names the column.
    sub = ColdRebuildSubstrate(backend=backend)
    sub.create_and_seed_table("c", [{"id": "a", "tier": "g"}])
    sub.create_and_seed_table("t", [{"id": "seven", "tag": "a"}])
    sub.apply_write_event(
        WriteEvent("t", new={"id": Decimal(2), "tag": "a"}), pk_col="id"
    )
    assert "id" in sub._table_decimal_cols["t"]
    pool = _pool(("tc", JC))
    with pytest.raises(SourceTypeRefused) as raised:
        sub.rebuild_shared_join_pool(pool)
    assert raised.value.reason == "invalid_evidence_type"
    assert _state(pool) == {"tc": ({}, "invalid_evidence_type", True)}


@pytest.mark.parametrize("backend", BACKENDS)
def test_partial_pool_rebuild_refuses_the_text_sum_and_rebuilds_the_sibling(backend):
    sub = ColdRebuildSubstrate(backend=backend)
    sub.create_and_seed_table("c", [{"id": "a", "tier": "g"}])
    sub.create_and_seed_table("t", [{"id": 1, "tag": "a", "amount": Decimal(5)}])
    pool = _pool(("sum", JA), ("cnt", JC))
    sub.rebuild_shared_join_pool(pool)
    sub.apply_write_event(
        WriteEvent("t", new={"id": 2, "tag": "a", "amount": "x7"}), pk_col="id"
    )
    with pytest.raises(SourceTypeRefused) as raised:
        sub.rebuild_shared_join_pool(pool, shape_names=["sum", "cnt"])
    assert raised.value.reason == "invalid_evidence_type"
    assert _state(pool) == {
        "sum": ({}, "invalid_evidence_type", True),
        "cnt": ({"g": Decimal(2)}, None, False),
    }


@pytest.mark.parametrize(
    "values, reason",
    [
        ("(1, 5), (2, 'a')", "incompatible_source_types"),
        ("(1, 5), (2, 'a'), (3, 1.5)", "float_not_exact"),
    ],
)
def test_extremum_rows_path_over_numbers_and_text_is_a_named_refusal(values, reason):
    # A predicate on a column with no observed kinds takes the rows path.
    sub = ColdRebuildSubstrate()
    sub.conn.execute("CREATE TABLE x (id, g)")
    sub.conn.execute(f"INSERT INTO x VALUES {values}")
    sub.conn.commit()
    shape = parse_sql("SELECT MAX(g) FROM x WHERE id > 0").shape
    assert not sub._sql_predicate_safe(shape)
    with pytest.raises(SourceTypeRefused) as raised:
        sub.rebuild_extremum_cache(SortedMultisetExtremumCache(shape))
    assert raised.value.reason == reason
