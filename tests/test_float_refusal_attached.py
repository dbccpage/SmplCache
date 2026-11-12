# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Refusals hold against attached catalog objects, missing columns and wires.

- A trigger attached to a seeded table is part of its recorded definition
  (PR #55's write audit): it rewrites values inside the adapter's own write.
  Every rebuild path refuses. An index is not: it stores no values, and a
  UNIQUE one can only make an adapter write fail (no REPLACE or upsert).
- Every row-fetch path (``fetch_table_rows``, TopK) refuses a replaced table.
- Any column a shape reads that an external relation lacks is refused
  (SQLite would read it as a string literal).
- Float-subclass group keys keep their exact value on the store wire; the
  store decode refuses whatever its encoder never writes.
- The fail-closed guards (unreadable catalog, unreadable values, NaN on the
  Redis wire, refusal-record bookkeeping) are pinned.
- ``register_shape`` never publishes an answer for a state that has none.
"""

import json
import math
import sqlite3
from decimal import Decimal

import pytest

from smplcache import (
    AggregateCache,
    FloatKey,
    InMemoryStoreAdapter,
    QueryShape,
    RegisteredShapesRegistry,
    SortedMultisetExtremumCache,
    SourceTypeRefused,
    TopKCache,
    WriteEvent,
    parse_join_sql,
    parse_sql,
)
from smplcache.smplcache import DecisionKind, _normalize_group_atom
from smplcache.store_adapter import RedisStoreAdapter, _decode_typed_item
from smplcache.substrate import HAS_DUCKDB, ColdRebuildSubstrate

SUM = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
MAX = QueryShape(relation="amounts", agg_fn="max", agg_col="amount")
TOPK_SQL = "SELECT id, score FROM scores ORDER BY score DESC, id ASC LIMIT 2"
duckdb_only = pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")


def _event(event_id, amount=Decimal("0.25"), row_id=2, relation="amounts"):
    return WriteEvent(relation, new={"id": row_id, "amount": amount}, event_id=event_id)


def _seeded(backend="sqlite"):
    sub = ColdRebuildSubstrate(backend=backend)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    assert sub.query_group_state(SUM) == {(): (Decimal("0.5"), 1, 1)}
    return sub


def _assert_refused_everywhere(sub):
    with pytest.raises(SourceTypeRefused):
        sub.query_group_state(SUM)
    cache = AggregateCache(SUM)
    decision, cache, rebuilt = sub.process_or_rebuild(SUM, cache, _event("p1"))
    assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
    assert cache.values == {} and cache.uncacheable_reason is not None
    ext = SortedMultisetExtremumCache(MAX)
    with pytest.raises(SourceTypeRefused):
        sub.rebuild_extremum_cache(ext)
    assert ext.values == {} and ext.is_invalidated
    store = InMemoryStoreAdapter()
    registry = RegisteredShapesRegistry(store)
    registry.register_shape(SUM, runtime_state=AggregateCache(SUM), substrate=sub)
    (result,) = registry.process_write_event(_event("p2", row_id=50))
    assert result["rebuild_decision"] == "unsupported"
    assert store.get(SUM.name) is None


# --- H1. a trigger attached to a seeded table -----------------------------

_TRIGGERS = {
    "rewrites the inserted row": (
        "CREATE {temp} TRIGGER t AFTER INSERT ON amounts BEGIN "
        "UPDATE amounts SET amount = 0.1 WHERE rowid = NEW.rowid; END"
    ),
    "inserts an extra row": (
        "CREATE {temp} TRIGGER t AFTER INSERT ON amounts WHEN NEW.id = 2 BEGIN "
        "INSERT INTO amounts(id, amount) VALUES (99, 0.1); END"
    ),
    "updates another row": (
        "CREATE {temp} TRIGGER t AFTER INSERT ON amounts BEGIN "
        "UPDATE amounts SET amount = 1e-1 WHERE id = 1; END"
    ),
}


@pytest.mark.parametrize("temp", ["", "TEMP"])
@pytest.mark.parametrize("trigger", sorted(_TRIGGERS))
def test_trigger_rewriting_adapter_writes_is_refused_on_every_path(trigger, temp):
    sub = _seeded()
    sub.conn.execute(_TRIGGERS[trigger].format(temp=temp))
    sub.apply_write_event(_event("e1"), pk_col="id")
    with pytest.raises(SourceTypeRefused):
        sub.fetch_table_rows("amounts")
    _assert_refused_everywhere(sub)


def test_trigger_present_before_any_adapter_write_is_refused():
    sub = _seeded()
    sub.conn.execute(_TRIGGERS["rewrites the inserted row"].format(temp=""))
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    # PR #55's reason: the table is revoked, its decimal columns count as
    # float evidence.
    assert raised.value.reason == "float_not_exact"


def test_trigger_on_another_table_writing_a_seeded_table_is_refused():
    sub = _seeded()
    sub.create_and_seed_table("orders", [{"id": 1, "amount": Decimal(1)}])
    # Attached to orders, it rewrites amounts inside the adapter's write.
    sub.conn.execute(
        "CREATE TRIGGER t AFTER INSERT ON orders BEGIN "
        "UPDATE amounts SET amount = 0.1; END"
    )
    sub.apply_write_event(_event("e1", relation="orders"), pk_col="id")
    _assert_refused_everywhere(sub)


def test_trigger_on_an_unseeded_table_writing_a_seeded_table_is_refused():
    sub = _seeded()
    sub.conn.execute("CREATE TABLE log(id INTEGER, amount NUMERIC)")
    sub.conn.execute(
        "CREATE TRIGGER t AFTER INSERT ON log BEGIN "
        "UPDATE amounts SET amount = 0.1; END"
    )
    sub.apply_write_event(_event("e1", relation="log"), pk_col="id")
    _assert_refused_everywhere(sub)


def test_trigger_dropped_before_any_adapter_write_is_certified_again():
    sub = _seeded()
    sub.conn.execute(_TRIGGERS["rewrites the inserted row"].format(temp=""))
    sub.conn.execute("DROP TRIGGER t")
    # It never fired: the catalog is the adapter's again.
    sub.apply_write_event(_event("e1"), pk_col="id")
    assert sub.query_group_state(SUM) == {(): (Decimal("0.75"), 2, 2)}


def test_trigger_dropped_after_an_adapter_write_stays_refused_until_reseed():
    sub = _seeded()
    sub.conn.execute(_TRIGGERS["rewrites the inserted row"].format(temp=""))
    sub.apply_write_event(_event("e1"), pk_col="id")
    sub.conn.execute("DROP TRIGGER t")
    # The catalog looks like the adapter's again, but the write that ran
    # under the trigger left content other than the adapter wrote: the
    # fingerprint no longer matches, and the table stays refused until it is
    # reseeded.
    _assert_refused_everywhere(sub)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    assert sub.query_group_state(SUM) == {(): (Decimal("0.5"), 1, 1)}


def test_trigger_dropped_after_a_write_that_kept_the_content_is_certified_again():
    # The exact rule: certified again only when the stored content still
    # equals what the adapter wrote. Here the trigger's rewrite is undone by
    # NUMERIC affinity ('0.25' is stored as 0.25 again) and it was dropped
    # before any read: the values read are the adapter's own.
    sub = _seeded()
    sub.conn.execute(
        "CREATE TRIGGER t AFTER INSERT ON amounts BEGIN UPDATE amounts "
        "SET amount = CAST(amount AS TEXT) WHERE rowid = NEW.rowid; END"
    )
    sub.apply_write_event(_event("e1"), pk_col="id")
    sub.conn.execute("DROP TRIGGER t")
    assert sub.query_group_state(SUM) == {(): (Decimal("0.75"), 2, 2)}


def test_index_added_to_a_seeded_table_is_still_certified():
    # PR #55's rule: an index stores no values. A UNIQUE one changes what a
    # write does only through REPLACE or an upsert, which the adapter never
    # issues on a seeded table: a conflicting adapter write fails and rolls
    # back (tests/test_unobserved_write_scope.py pins that).
    sub = _seeded()
    sub.conn.execute("CREATE UNIQUE INDEX ix ON amounts(id)")
    sub.conn.commit()
    assert sub.query_group_state(SUM) == {(): (Decimal("0.5"), 1, 1)}
    sub.apply_write_event(_event("e1"), pk_col="id")
    assert sub.query_group_state(SUM) == {(): (Decimal("0.75"), 2, 2)}


@duckdb_only
def test_duckdb_default_added_to_a_seeded_table_is_refused():
    # DuckDB has no triggers; a default changes the table's DDL, which is
    # part of its recorded definition (PR #55's reason wins).
    sub = _seeded("duckdb")
    try:
        sub.conn.execute("ALTER TABLE amounts ALTER amount SET DEFAULT 0.1")
        with pytest.raises(SourceTypeRefused) as raised:
            sub.query_group_state(SUM)
        assert raised.value.reason == "float_not_exact"
    finally:
        sub.close()


@duckdb_only
def test_duckdb_index_added_to_a_seeded_table_is_still_certified():
    sub = _seeded("duckdb")
    try:
        sub.conn.execute("CREATE INDEX ix ON amounts(id)")
        assert sub.query_group_state(SUM) == {(): (Decimal("0.5"), 1, 1)}
    finally:
        sub.close()


# --- M1. row-fetch paths over a replaced seeded table ---------------------


def _replaced_scores():
    sub = ColdRebuildSubstrate()
    sub.conn.execute("CREATE TABLE base(a REAL)")
    sub.conn.execute("INSERT INTO base VALUES (0.1)")
    sub.create_and_seed_table("scores", [{"id": 1, "score": Decimal("0.5")}])
    sub.conn.execute("DROP TABLE scores")
    sub.conn.execute("CREATE VIEW scores AS SELECT 1 AS id, a + 0 AS score FROM base")
    return sub


def _topk_shape():
    return parse_sql(TOPK_SQL, unique_key=("id",), topk_buffer=2).shape


def test_row_fetch_paths_refuse_a_replaced_seeded_table():
    sub = _replaced_scores()
    with pytest.raises(SourceTypeRefused) as raised:
        sub.fetch_table_rows("scores", preserve_types=True)
    assert raised.value.reason == "float_not_exact"

    shape = _topk_shape()
    cache = TopKCache(shape)
    with pytest.raises(SourceTypeRefused):
        sub.rebuild_topk_cache(cache)
    assert cache.is_invalidated and cache.values == {}

    cache = TopKCache(shape)
    event = WriteEvent("scores", new={"id": 9, "score": Decimal(1)}, event_id="t1")
    decision, cache, rebuilt = sub.process_or_rebuild(shape, cache, event)
    assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
    assert cache.is_invalidated and cache.values == {}

    store = InMemoryStoreAdapter()
    registry = RegisteredShapesRegistry(store)
    registry.register_shape(shape, runtime_state=TopKCache(shape), substrate=sub)
    (result,) = registry.process_write_event(
        WriteEvent("scores", new={"id": 9, "score": Decimal(1)}, event_id="t2")
    )
    assert result["rebuild_decision"] == "unsupported"
    assert result["uncacheable_reason"] == "float_not_exact"
    assert store.get(shape.name) is None


# --- L1. columns missing from an external relation ------------------------


def _external():
    conn = sqlite3.connect(":memory:")
    # Untyped: PR #55 refuses a typed column of an unseeded table outright
    # (unknown_source_provenance) before any column is looked up.
    conn.execute("CREATE TABLE a(id, amount)")
    conn.execute("CREATE TABLE c(id, tier)")
    conn.execute("INSERT INTO a VALUES (1, 2), (2, 3)")
    conn.execute("INSERT INTO c VALUES (1, 'gold')")
    conn.commit()
    return ColdRebuildSubstrate(connection=conn)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT g, SUM(amount) FROM a GROUP BY g",
        "SELECT SUM(amount) FROM a WHERE k = 'k'",
        "SELECT g, COUNT(*) FROM a GROUP BY g",
        "SELECT c.nope, SUM(a.amount) FROM a JOIN c ON a.id = c.id GROUP BY c.nope",
        "SELECT c.tier, SUM(a.amount) FROM a JOIN c ON a.cid = c.id GROUP BY c.tier",
    ],
)
def test_missing_column_of_an_external_relation_is_refused(sql):
    sub = _external()
    parsed = parse_join_sql(sql) if " JOIN " in sql else parse_sql(sql)
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(parsed.shape)
    assert raised.value.reason == "unverified_column_type"


def test_missing_extremum_and_topk_columns_of_an_external_relation_are_refused():
    sub = _external()
    ext = SortedMultisetExtremumCache(
        QueryShape(relation="a", agg_fn="max", agg_col="price")
    )
    with pytest.raises(SourceTypeRefused) as raised:
        sub.rebuild_extremum_cache(ext)
    assert raised.value.reason == "unverified_column_type"
    assert ext.values == {} and ext.is_invalidated

    shape = parse_sql(
        "SELECT id, score FROM a ORDER BY score DESC, id ASC LIMIT 2",
        unique_key=("id",),
        topk_buffer=2,
    ).shape
    with pytest.raises(SourceTypeRefused) as raised:
        sub.rebuild_topk_cache(TopKCache(shape))
    assert raised.value.reason == "unverified_column_type"


def test_present_columns_of_an_external_relation_are_still_answered():
    sub = _external()
    shape = parse_sql("SELECT id, COUNT(*) FROM a GROUP BY id").shape
    assert sub.query_group_state(shape) == {
        1: (Decimal(0), 1, 1),
        2: (Decimal(0), 1, 1),
    }
    ext = sub.rebuild_extremum_cache(
        SortedMultisetExtremumCache(
            QueryShape(relation="a", agg_fn="max", agg_col="amount")
        )
    )
    assert ext.values == {"extremum": Decimal(3)}


def test_column_the_adapter_has_not_seen_yet_is_still_a_null_group():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 2}])
    shape = parse_sql("SELECT g, SUM(amount) FROM amounts GROUP BY g").shape
    assert list(sub.query_group_state(shape).values()) == [(Decimal(2), 1, 1)]


# --- M2/L2. the store wire -----------------------------------------------


class _Float(float):
    pass


def _subclass_values():
    values = [_Float(1.5)]
    try:
        import numpy

        values += [numpy.float64(1.5)]
    except ImportError:  # pragma: no cover - numpy is optional
        pass
    return values


@pytest.mark.parametrize("value", _subclass_values(), ids=type)
def test_float_subclass_group_key_keeps_its_value_on_the_store_wire(value):
    key = _normalize_group_atom(value)
    assert type(key.value) is float and key == FloatKey(1.5)
    store = RedisStoreAdapter()
    store.set("k", {key: Decimal(1)})
    assert store.get("k") == {FloatKey(1.5): Decimal(1)}


@pytest.mark.parametrize("v", [None, 1, 10**400, "1.5", True])
def test_store_decode_refuses_a_float_key_its_encoder_never_writes(v):
    with pytest.raises(ValueError, match="invalid_float_key"):
        _decode_typed_item({"t": "float_key", "v": v})


def test_store_decode_reads_negative_zero_as_its_one_spelling():
    key = _decode_typed_item({"t": "float_key", "v": -0.0})
    assert key == FloatKey(0.0) and math.copysign(1.0, key.value) == 1.0


@pytest.mark.parametrize("token", ["NaN", "Infinity", "-Infinity"])
def test_redis_get_refuses_a_planted_nonfinite_constant(token):
    store = RedisStoreAdapter()
    store._mock_memory["k"] = (
        '{"__v": 1, "entries": [{"k": {"t": "str", "v": "a"}, '
        f'"v": {{"t": "float", "v": {token}}}}}]}}'
    )
    with pytest.raises(ValueError, match="nonfinite_json"):
        store.get("k")
    store._mock_memory["smpl:x"] = token
    with pytest.raises(ValueError, match="nonfinite_json"):
        store.get("smpl:x")


@pytest.mark.parametrize("key", ["k", "smpl:x"])
def test_redis_set_refuses_a_nonfinite_value(key):
    # Kills dropping allow_nan=False: json would write a bare NaN.
    store = RedisStoreAdapter()
    with pytest.raises(ValueError):
        store.set(key, {"a": float("nan")} if key == "k" else float("inf"))
    assert key not in store._mock_memory


# --- L4. fail-closed guards ----------------------------------------------


class _Refusing:
    """A connection refusing statements that start with ``prefix``."""

    def __init__(self, conn, *fragments):
        self._conn = conn
        self._fragments = fragments

    def execute(self, sql, *args):
        if any(f in sql for f in self._fragments):
            raise sqlite3.OperationalError("not authorized")
        return self._conn.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self._conn, name)


@pytest.mark.parametrize(
    "fragment", ["sqlite_master", "type = 'trigger'", "PRAGMA table_info"]
)
def test_unreadable_catalog_refuses_a_seeded_table(fragment):
    sub = _seeded()
    # Anything changed since the last read: the definition is compared again.
    sub.conn.execute("CREATE TABLE other(x)")
    sub.conn.commit()
    sub.conn = _Refusing(sub.conn, fragment)
    # PR #55's definition check fails the read: no answer is certified.
    with pytest.raises(sqlite3.OperationalError):
        sub.query_group_state(SUM)


def test_catalog_unreadable_from_the_seed_on_is_never_the_adapters():
    sub = ColdRebuildSubstrate()
    sub.conn = _Refusing(sub.conn, "type = 'trigger'")
    # Nothing recorded at the seed: an unreadable catalog then and now
    # must not compare equal. PR #55 fails the seed itself.
    with pytest.raises(sqlite3.OperationalError):
        sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    # PR #62: an unseeded table whose metadata cannot be read is unknown
    # provenance, checked before the catalog columns.
    assert raised.value.reason == "unknown_source_provenance"


@duckdb_only
def test_unreadable_values_refuse_the_duckdb_placeholder():
    sub = ColdRebuildSubstrate(backend="duckdb")
    try:
        sub.create_and_seed_table("amounts", [{"id": 1, "amount": None}])
        sub.conn.execute("UPDATE amounts SET amount = 'abc'")
        sub.conn = _Refusing(sub.conn, "SELECT DISTINCT typeof")
        with pytest.raises(SourceTypeRefused) as raised:
            sub.query_group_state(SUM)
        # Written behind the adapter: PR #55's reason wins.
        assert raised.value.reason == "unobserved_write_unverified_source"
    finally:
        sub.conn._conn.close()


@duckdb_only
def test_unreadable_values_refuse_the_duckdb_placeholder_without_a_write():
    # The same guard with nothing written behind the adapter (PR #55 has no
    # reason of its own to give): the placeholder's values cannot be read.
    sub = ColdRebuildSubstrate(backend="duckdb")
    try:
        sub.create_and_seed_table("amounts", [{"id": 1, "amount": None}])
        sub.conn = _Refusing(sub.conn, "SELECT DISTINCT typeof")
        with pytest.raises(SourceTypeRefused) as raised:
            sub.query_group_state(SUM)
        assert raised.value.reason == "unverified_column_type"
    finally:
        sub.conn._conn.close()


def test_unreadable_values_refuse_an_untyped_external_column():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE amounts(id, amount)")
    conn.execute("INSERT INTO amounts VALUES (1, 2)")
    conn.commit()
    sub = ColdRebuildSubstrate(connection=_Refusing(conn, "SELECT DISTINCT typeof"))
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    assert raised.value.reason == "unverified_column_type"


def _refused_topk_registry():
    conn = sqlite3.connect(":memory:")
    # Untyped: a typed column of an unseeded table is refused as
    # unknown_source_provenance; the stored float is the refusal here.
    conn.execute("CREATE TABLE scores(id, score)")
    conn.execute("INSERT INTO scores VALUES (1, 0.5)")
    conn.commit()
    sub = ColdRebuildSubstrate(connection=conn)
    shape = _topk_shape()
    cache = TopKCache(shape)
    registry = RegisteredShapesRegistry(InMemoryStoreAdapter())
    registry.register_shape(shape, runtime_state=cache, substrate=sub)
    refused = WriteEvent("scores", new={"id": 9, "score": Decimal(1)}, event_id="e1")
    (first,) = registry.process_write_event(refused)
    assert first["uncacheable_reason"] == "float_not_exact"
    return registry, sub, shape, cache, refused


def _fix_scores(sub):
    sub.conn.execute("DROP TABLE scores")
    sub.conn.execute("CREATE TABLE scores(id, score)")
    sub.conn.commit()


def test_replay_after_a_rebuild_outside_the_registry_carries_no_refusal():
    registry, sub, shape, cache, refused = _refused_topk_registry()
    _fix_scores(sub)
    sub.rebuild_topk_cache(cache)
    assert not cache.is_invalidated
    (replay,) = registry.process_write_event(refused)
    assert replay["reason"] == "duplicate_lsn_skipped"
    assert "rebuild_decision" not in replay


def test_replay_after_a_clean_registry_rebuild_carries_no_refusal():
    registry, sub, shape, cache, refused = _refused_topk_registry()
    _fix_scores(sub)
    (clean,) = registry.process_write_event(
        WriteEvent("scores", new={"id": 10, "score": 1}, event_id="e2")
    )
    assert "rebuild_decision" not in clean and not cache.is_invalidated
    # Invalidated later for an ordinary reason: no stale refusal.
    cache.invalidate()
    (replay,) = registry.process_write_event(refused)
    assert replay["reason"] == "duplicate_lsn_skipped"
    assert "rebuild_decision" not in replay


def test_replay_after_re_registering_carries_no_stale_refusal():
    registry, sub, shape, cache, refused = _refused_topk_registry()
    registry.register_shape(shape, runtime_state=TopKCache(shape))
    (replay,) = registry.process_write_event(refused)
    assert replay["reason"] == "duplicate_lsn_skipped"
    assert "rebuild_decision" not in replay


# --- L5. registering a state that has no answer --------------------------


def _unservable_states():
    refused_sum = AggregateCache(SUM)
    refused_sum.uncacheable_reason = "float_not_exact"
    refused_max = SortedMultisetExtremumCache(MAX)
    refused_max.uncacheable_reason = "invalid_evidence_type"
    invalid_max = SortedMultisetExtremumCache.from_rows(MAX, [{"amount": 1}])
    invalid_max.is_invalidated = True
    shape = _topk_shape()
    return [
        (SUM, refused_sum),
        (MAX, refused_max),
        (MAX, invalid_max),
        (shape, TopKCache(shape)),
    ]


@pytest.mark.parametrize(
    "shape, state", _unservable_states(), ids=["sum", "max", "max-invalid", "topk"]
)
def test_register_shape_publishes_nothing_for_a_state_with_no_answer(shape, state):
    store = InMemoryStoreAdapter()
    store.set(shape.name, {"stale": 1})
    registry = RegisteredShapesRegistry(store)
    registry.register_shape(shape, runtime_state=state)
    # No key: a reader goes to origin, as after an INVALIDATE. A stored {}
    # would read as a cached empty answer.
    assert store.get(shape.name) is None


def test_register_shape_still_publishes_a_built_state():
    store = InMemoryStoreAdapter()
    registry = RegisteredShapesRegistry(store)
    registry.register_shape(
        SUM, runtime_state=AggregateCache.from_rows(SUM, [{"amount": Decimal(2)}])
    )
    assert store.get(SUM.name) == {(): Decimal(2)}


# --- merge with PR #55: one precedence, and its rule for every column -----


def _plain(*statements):
    conn = sqlite3.connect(":memory:")
    for statement in statements:
        conn.execute(statement)
    conn.commit()
    return ColdRebuildSubstrate(connection=conn)


@pytest.mark.parametrize(
    "column_sql",
    [
        "unit_price INT",
        "a, unit_price INT GENERATED ALWAYS AS (a) VIRTUAL",
        "a, unit_price INT GENERATED ALWAYS AS (a) STORED",
    ],
    ids=["sanitized-name", "generated-virtual", "generated-stored"],
)
def test_unknown_provenance_covers_every_way_the_adapter_reads_a_column(column_sql):
    # INTEGER affinity turns the written text '5' into 5. PR #55 refuses such
    # a column of an unseeded table; before the merge fix its check compared
    # the shape's raw name ("unit-price", which the adapter's SQL reads as
    # unit_price) and skipped generated columns (PRAGMA table_info omits
    # them), so both were certified as 5.
    fill = "a" if column_sql.startswith("a,") else "unit_price"
    sub = _plain(
        f"CREATE TABLE amounts(id, {column_sql})",
        f"INSERT INTO amounts(id, {fill}) VALUES (1, '5')",
    )
    for agg_col in ("unit-price", "unit_price"):
        shape = QueryShape(relation="amounts", agg_fn="sum", agg_col=agg_col)
        with pytest.raises(SourceTypeRefused) as raised:
            sub.query_group_state(shape)
        assert raised.value.reason == "unknown_source_provenance"


def _written_behind(sub):
    sub.conn.execute("UPDATE amounts SET id = id")
    sub.conn.commit()
    return sub


def _seeded_with(amount):
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": amount}])
    return sub


# One order on every path: PR #55's provenance refusals first (an unseeded
# typed column or view, then a table written behind the adapter), then this
# lane's checks (a column the relation lacks, the declared type, the values).
_PRECEDENCE = [
    # Unseeded, typed, and the shape reads a missing column too.
    (
        lambda: _plain("CREATE TABLE amounts(id INT, amount INT)"),
        "SELECT g, SUM(amount) FROM amounts GROUP BY g",
        "unknown_source_provenance",
    ),
    # Unseeded view over a float, missing column too.
    (
        lambda: _plain(
            "CREATE TABLE base(a)",
            "INSERT INTO base VALUES (0.5)",
            "CREATE VIEW amounts AS SELECT 1 AS id, a AS amount FROM base",
        ),
        "SELECT g, SUM(amount) FROM amounts GROUP BY g",
        "unknown_source_provenance",
    ),
    # Untyped: the missing column before the stored float.
    (
        lambda: _plain(
            "CREATE TABLE amounts(id, amount)", "INSERT INTO amounts VALUES (1, 0.5)"
        ),
        "SELECT g, SUM(amount) FROM amounts GROUP BY g",
        "unverified_column_type",
    ),
    (
        lambda: _plain(
            "CREATE TABLE amounts(id, amount)", "INSERT INTO amounts VALUES (1, 0.5)"
        ),
        "SELECT SUM(amount) FROM amounts",
        "float_not_exact",
    ),
    # Seeded, written behind the adapter: PR #55 names the decimal column a
    # float column, and any other column unverified.
    (
        lambda: _written_behind(_seeded_with(Decimal("0.5"))),
        "SELECT SUM(amount) FROM amounts",
        "float_not_exact",
    ),
    (
        lambda: _written_behind(_seeded_with(5)),
        "SELECT SUM(amount) FROM amounts",
        "unobserved_write_unverified_source",
    ),
]


@pytest.mark.parametrize(
    "make, sql, reason",
    _PRECEDENCE,
    ids=[
        "typed-and-missing",
        "view-and-missing",
        "untyped-missing-and-float",
        "untyped-float",
        "seeded-written-decimal",
        "seeded-written-integer",
    ],
)
def test_one_refusal_precedence_on_every_path(make, sql, reason):
    shape = parse_sql(sql).shape
    with pytest.raises(SourceTypeRefused) as raised:
        make().query_group_state(shape)
    assert raised.value.reason == reason
    cache = AggregateCache(shape)
    event = WriteEvent("amounts", new={"id": 9, "amount": Decimal(1)}, event_id="e1")
    decision, cache, rebuilt = make().process_or_rebuild(shape, cache, event)
    assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
    assert cache.uncacheable_reason == reason
    if not shape.group_cols:
        ext = SortedMultisetExtremumCache(
            QueryShape(relation="amounts", agg_fn="max", agg_col="amount")
        )
        with pytest.raises(SourceTypeRefused) as raised:
            make().rebuild_extremum_cache(ext)
        assert raised.value.reason == reason
