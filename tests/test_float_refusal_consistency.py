# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Refusals stay consistent across rebuild paths, shapes, backends and wires.

- A clean rebuild clears ``uncacheable_reason`` on every path (registry, the
  SQL extremum window path), so a repaired source becomes cacheable again.
- A pool rebuild gives every refused shape its own reason, and the raised
  exception does not depend on the order the shapes were registered in.
- The REAL guard fails closed and resolves a column name as the SQL does.
- DuckDB DOUBLE/FLOAT/REAL columns are refused like SQLite REAL columns.
- The registry reports a refused rebuild as UNSUPPORTED beside the event's
  certified decision, and stays consistent when a set rebuild refuses in the
  middle of several shapes.
- ``FloatKey`` equality, hash and wire form agree for signed zero.
- An empty refusal reason is never set and never written to a checkpoint.
"""

import sqlite3
from decimal import Decimal

import pytest

from smplcache import (
    AggregateCache,
    FloatKey,
    FloatNotExact,
    InMemoryStoreAdapter,
    QueryShape,
    RegisteredShapesRegistry,
    SetCache,
    SharedJoinAuxPool,
    SortedMultisetExtremumCache,
    SourceTypeRefused,
    TopKCache,
    WalStreamProcessor,
    WriteEvent,
    parse_join_sql,
    parse_set_sql,
    parse_sql,
)
from smplcache.production import ProductionError, decode, encode
from smplcache.store_adapter import _decode_typed_item, _encode_typed_item
from smplcache.substrate import HAS_DUCKDB, ColdRebuildSubstrate

SUM = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
MAX = QueryShape(relation="amounts", agg_fn="max", agg_col="amount")
TOPK_SQL = "SELECT id, score FROM scores ORDER BY score DESC, id ASC LIMIT 2"


def _sqlite(*statements):
    conn = sqlite3.connect(":memory:")
    for statement in statements:
        conn.execute(statement)
    conn.commit()
    return ColdRebuildSubstrate(connection=conn)


def _amount_event(event_id, amount=Decimal(1), row_id=9):
    return WriteEvent(
        "amounts", new={"id": row_id, "amount": amount}, event_id=event_id
    )


# --- 1. a clean rebuild clears the refusal on every path ------------------


def test_registry_clean_sql_extremum_rebuild_clears_the_refusal():
    sub = _sqlite(
        "CREATE TABLE amounts(id INT, amount BLOB)",
        "INSERT INTO amounts VALUES (1, x'01')",
        "INSERT INTO amounts VALUES (2, 5)",
    )
    cache = SortedMultisetExtremumCache(MAX)
    registry = RegisteredShapesRegistry(InMemoryStoreAdapter())
    registry.register_shape(MAX, runtime_state=cache, substrate=sub)
    registry.process_write_event(_amount_event("e1"))
    assert cache.uncacheable_reason == "invalid_evidence_type"

    sub.conn.execute("DELETE FROM amounts WHERE id = 1")
    sub.conn.commit()
    registry.process_write_event(_amount_event("e2"))
    assert cache.uncacheable_reason is None
    assert cache.values == {"extremum": 5} and not cache.is_invalidated
    # The repaired cache is cacheable again: the next insert is a REPAIR.
    (result,) = registry.process_write_event(_amount_event("e3", Decimal(7), 10))
    assert result["decision"] == "repair"
    assert registry.store.get(MAX.name) == {"extremum": 7}


def test_substrate_extremum_rebuild_clears_the_refusal_for_callbacks():
    # WalStreamProcessor.on_invalidate callbacks return this cache as rebuilt.
    sub = _sqlite(
        "CREATE TABLE amounts(id, amount)",
        "INSERT INTO amounts VALUES (1, 5)",
    )
    cache = SortedMultisetExtremumCache(MAX)
    cache.uncacheable_reason = "invalid_evidence_type"
    cache.is_invalidated = True
    assert sub.rebuild_extremum_cache(cache) is cache
    assert cache.uncacheable_reason is None
    state = WalStreamProcessor(MAX).checkpoint_state(cache)
    assert "uncacheable_reason" not in state["cache_state"]


def test_registry_clean_aggregate_rebuild_clears_the_refusal():
    sub = _sqlite(
        "CREATE TABLE amounts(id, amount)",
        "INSERT INTO amounts VALUES (1, 'abc')",
    )
    cache = AggregateCache(SUM)
    registry = RegisteredShapesRegistry(InMemoryStoreAdapter())
    registry.register_shape(SUM, runtime_state=cache, substrate=sub)
    registry.process_write_event(_amount_event("e1"))
    assert cache.uncacheable_reason == "invalid_evidence_type"

    sub.conn.execute("DELETE FROM amounts")
    sub.conn.execute("INSERT INTO amounts VALUES (2, 5)")
    sub.conn.commit()
    registry.process_write_event(_amount_event("e2"))
    assert cache.uncacheable_reason is None
    assert cache.values == {(): Decimal(5)}
    (result,) = registry.process_write_event(_amount_event("e3", Decimal(2), 10))
    assert result["decision"] == "repair"
    assert registry.store.get(SUM.name) == {(): Decimal(7)}


# --- 2. pool refusals are per shape and order independent -----------------

FLOAT_JOIN = (
    "SELECT c.tier, SUM(o.amount) FROM orders o "
    "JOIN customers c ON o.customer_id = c.id GROUP BY c.tier"
)
MIXED_JOIN = "SELECT COUNT(*) FROM orders o JOIN regions r ON o.region_id = r.id"
EXACT_JOIN = (
    "SELECT c.tier, COUNT(*) FROM orders o "
    "JOIN customers c ON o.customer_id = c.id GROUP BY c.tier"
)


def _pool_substrate():
    return _sqlite(
        # Untyped: a typed column of an unseeded table is PR #55's
        # unknown_source_provenance before any value is looked at.
        "CREATE TABLE orders(id, customer_id, region_id, amount)",
        "CREATE TABLE customers(id, tier)",
        "CREATE TABLE regions(id, name)",
        "INSERT INTO orders VALUES (1, 10, 7, 0.1)",
        "INSERT INTO orders VALUES (2, 10, 7, 0.2)",
        "INSERT INTO customers VALUES (10, 'gold')",
        "INSERT INTO regions VALUES ('7', 'north')",
    )


def _pool(order):
    shapes = {
        "float": parse_join_sql(FLOAT_JOIN, name="float").shape,
        "mixed": parse_join_sql(MIXED_JOIN, name="mixed").shape,
        "exact": parse_join_sql(EXACT_JOIN, name="exact").shape,
    }
    tables = {
        "orders": [{"id": 9, "customer_id": 10, "region_id": 7, "amount": Decimal(1)}],
        "customers": [{"id": 10, "tier": "gold"}],
        "regions": [{"id": 7, "name": "north"}],
    }
    return SharedJoinAuxPool([shapes[n] for n in order], tables=tables)


@pytest.mark.parametrize(
    "order",
    [
        ("float", "mixed", "exact"),
        ("mixed", "float", "exact"),
        ("exact", "mixed", "float"),
    ],
)
def test_pool_refusals_are_per_shape_and_order_independent(order):
    sub = _pool_substrate()
    pool = _pool(order)
    with pytest.raises(SourceTypeRefused) as raised:
        sub.rebuild_shared_join_pool(pool)
    # A float refusal is reported as one whatever else was refused with it.
    assert type(raised.value) is FloatNotExact
    assert "['float']" in str(raised.value) and "mixed_join_key_types" in str(
        raised.value
    )
    assert pool.caches["float"].uncacheable_reason == "float_not_exact"
    assert pool.caches["mixed"].uncacheable_reason == "mixed_join_key_types"
    assert pool.caches["float"].values == {} and pool.caches["mixed"].values == {}
    assert {"float", "mixed"} <= pool.invalidated_queries
    assert pool.caches["exact"].values == {"gold": 2}
    assert pool.caches["exact"].uncacheable_reason is None
    assert "exact" not in pool.invalidated_queries


def test_pool_refusal_without_a_float_keeps_its_own_type_and_reason():
    sub = _pool_substrate()
    pool = _pool(("mixed", "exact"))
    with pytest.raises(SourceTypeRefused) as raised:
        sub.rebuild_shared_join_pool(pool)
    assert not isinstance(raised.value, FloatNotExact)
    assert raised.value.reason == "mixed_join_key_types"
    assert pool.caches["mixed"].uncacheable_reason == "mixed_join_key_types"


# --- 3. the REAL guard fails closed and resolves names as the SQL does ----


def test_real_guard_resolves_a_sanitized_column_name():
    sub = _sqlite(
        "CREATE TABLE amounts(id INT, unit_price REAL)",
        "INSERT INTO amounts VALUES (1, NULL)",
    )
    # The adapter's SQL spells this column "unit_price", the stored name. PR
    # #55's rule now resolves it the same way and wins (REAL is typed).
    shape = QueryShape(relation="amounts", agg_fn="sum", agg_col="unit-price")
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(shape)
    assert raised.value.reason == "unknown_source_provenance"


class _NoPragma:
    """A connection whose schema cannot be inspected."""

    def __init__(self, conn):
        self._conn = conn

    def execute(self, sql, *args):
        if sql.lstrip().upper().startswith("PRAGMA TABLE_"):
            raise sqlite3.OperationalError("not authorized")
        return self._conn.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self._conn, name)


def test_real_guard_fails_closed_when_the_schema_cannot_be_read():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE amounts(id INT, amount REAL)")
    conn.execute("INSERT INTO amounts VALUES (1, NULL)")
    conn.commit()
    sub = ColdRebuildSubstrate(connection=_NoPragma(conn))
    # PR #55 reads the same catalog first: unreadable, every column of an
    # unseeded table is of unknown provenance.
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    assert raised.value.reason == "unknown_source_provenance"
    cache = AggregateCache(SUM)
    decision, cache, rebuilt = sub.process_or_rebuild(SUM, cache, _amount_event("e1"))
    assert decision.reason == "uncacheable_source_type" and rebuilt is False
    assert cache.uncacheable_reason == "unknown_source_provenance"


def test_adapter_seeded_columns_still_sum_exactly_with_odd_names():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "amounts", [{"id": 1, "unit-price": Decimal("0.1")}, {"id": 2, "unit-price": 2}]
    )
    shape = QueryShape(relation="amounts", agg_fn="sum", agg_col="unit-price")
    assert sub.query_group_state(shape) == {(): (Decimal("2.1"), 2, 2)}


# --- 5. DuckDB declared float types ---------------------------------------

duckdb_only = pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")


def _duckdb(declared, rows=((1, None),)):
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.conn.execute(f"CREATE TABLE amounts(id INTEGER, amount {declared})")
    sub.conn.executemany("INSERT INTO amounts VALUES (?, ?)", [list(r) for r in rows])
    return sub


@duckdb_only
@pytest.mark.parametrize("declared", ["DOUBLE", "FLOAT", "REAL", "FLOAT4", "FLOAT8"])
def test_duckdb_float_column_is_refused_even_when_all_null(declared):
    sub = _duckdb(declared)
    try:
        # A typed numeric column of an unseeded table: PR #55's reason wins.
        with pytest.raises(SourceTypeRefused) as raised:
            sub.query_group_state(SUM)
        assert raised.value.reason == "unknown_source_provenance"
        cache = AggregateCache(SUM)
        decision, cache, rebuilt = sub.process_or_rebuild(
            SUM, cache, _amount_event("e1")
        )
        assert decision.reason == "uncacheable_source_type" and rebuilt is False
        assert cache.uncacheable_reason == "unknown_source_provenance"
    finally:
        sub.close()


@duckdb_only
def test_duckdb_float_column_is_refused_when_no_row_matches_the_predicate():
    sub = _duckdb("DOUBLE", [(1, 0.5)])
    try:
        shape = parse_sql("SELECT SUM(amount) FROM amounts WHERE id > 5").shape
        with pytest.raises(SourceTypeRefused) as raised:
            sub.query_group_state(shape)
        assert raised.value.reason == "unknown_source_provenance"
    finally:
        sub.close()


@duckdb_only
@pytest.mark.parametrize("declared", ["DECIMAL(38, 10)", "BIGINT", "INTEGER"])
def test_duckdb_exact_columns_of_an_unseeded_table_are_unknown(declared):
    # PR #55: an insert casts into a typed numeric column, so its stored
    # values are not evidence of what was written.
    sub = _duckdb(declared, [(1, None), (2, 5)])
    try:
        with pytest.raises(SourceTypeRefused) as raised:
            sub.query_group_state(SUM)
        assert raised.value.reason == "unknown_source_provenance"
    finally:
        sub.close()


@duckdb_only
def test_duckdb_adapter_seeded_decimal_column_still_sums_exactly():
    sub = ColdRebuildSubstrate(backend="duckdb")
    try:
        sub.create_and_seed_table(
            "amounts",
            [{"id": 1, "amount": Decimal("0.1")}, {"id": 2, "amount": Decimal("0.2")}],
        )
        assert sub.query_group_state(SUM) == {(): (Decimal("0.3"), 2, 2)}
    finally:
        sub.close()


# --- 4. the registry reports a refused rebuild ----------------------------


def _scores(values):
    return _sqlite(
        "CREATE TABLE scores(id, score)",
        *[f"INSERT INTO scores VALUES ({i + 1}, {v!r})" for i, v in enumerate(values)],
    )


def _score_event(event_id, row_id=9):
    return WriteEvent(
        "scores", new={"id": row_id, "score": Decimal(1)}, event_id=event_id
    )


def test_registry_reports_a_float_topk_rebuild_as_unsupported():
    sub = _scores([0.5, 1.5, 2.5])
    shape = parse_sql(TOPK_SQL, unique_key=("id",), topk_buffer=2).shape
    cache = TopKCache(shape)
    store = InMemoryStoreAdapter()
    registry = RegisteredShapesRegistry(store)
    registry.register_shape(shape, runtime_state=cache, substrate=sub)
    (result,) = registry.process_write_event(_score_event("e1"))
    # The certified decision is the event's; the rebuild's refusal is beside it.
    assert result["decision"] == "invalidate"
    assert result["rebuild_decision"] == "unsupported"
    assert result["rebuild_reason"] == "uncacheable_float_aggregate"
    assert result["uncacheable_reason"] == "float_not_exact"
    # Counts follow the store's receipts: the event's certified INVALIDATE.
    assert registry.decision_counts["invalidate"] == 1
    assert registry.decision_counts["unsupported"] == 0
    assert cache.is_invalidated and cache.values == {}
    assert store.get(shape.name) is None

    # The refusal is not sticky: once the source is exact, the next event on
    # the relation rebuilds the cache and publishes it.
    sub.conn.execute("DELETE FROM scores")
    sub.conn.execute("INSERT INTO scores VALUES (1, NULL)")
    sub.conn.commit()
    (result,) = registry.process_write_event(_score_event("e2"))
    assert result["decision"] == "invalidate"
    assert "rebuild_decision" not in result and "uncacheable_reason" not in result
    assert not cache.is_invalidated
    assert store.get(shape.name) == {0: (1, None)}


@pytest.mark.parametrize(
    "shape, declared, value, reason, outcome",
    [
        # Untyped, not REAL: a REAL column of an unseeded table is PR #55's
        # unknown_source_provenance; the stored float is the refusal here.
        (SUM, "", "0.5", "float_not_exact", "uncacheable_float_aggregate"),
        (SUM, "TEXT", "'abc'", "invalid_evidence_type", "uncacheable_source_type"),
        (MAX, "", "0.5", "float_not_exact", "uncacheable_float_aggregate"),
        (MAX, "BLOB", "x'01'", "invalid_evidence_type", "uncacheable_source_type"),
    ],
)
def test_registry_reports_a_refused_rebuild_as_unsupported(
    shape, declared, value, reason, outcome
):
    sub = _sqlite(
        f"CREATE TABLE amounts(id INT, amount {declared})",
        f"INSERT INTO amounts VALUES (1, {value})",
    )
    cache = (
        SortedMultisetExtremumCache(shape) if shape is MAX else AggregateCache(shape)
    )
    registry = RegisteredShapesRegistry(InMemoryStoreAdapter())
    registry.register_shape(shape, runtime_state=cache, substrate=sub)
    (result,) = registry.process_write_event(_amount_event("e1"))
    assert (result["rebuild_decision"], result["rebuild_reason"]) == (
        "unsupported",
        outcome,
    )
    assert result["uncacheable_reason"] == reason == cache.uncacheable_reason
    # The stored receipt is the event's own certified decision.
    assert result["decision"] == "invalidate"
    assert result["certificate"]["decision_kind"].value == "invalidate"


# --- 6. a refusing set rebuild leaves the registry consistent -------------


def test_set_refusal_between_shapes_leaves_the_registry_consistent():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("orders", [{"id": 1, "k": 2}, {"id": 5, "k": 1.5}])
    sub.create_and_seed_table("witnesses", [{"id": 2, "k": 2}])
    before = parse_sql("SELECT COUNT(*) FROM orders", name="a_count").shape
    after = parse_sql("SELECT COUNT(*) FROM orders", name="z_count").shape
    setop = parse_set_sql(
        "SELECT k FROM orders EXCEPT SELECT k FROM witnesses", name="m_set"
    ).shape
    set_cache = SetCache.from_tables(
        setop, {"orders": [{"id": 1, "k": 2}], "witnesses": [{"id": 2, "k": 2}]}
    )
    caches = {
        before.name: AggregateCache.from_rows(before, [{"id": 1}, {"id": 5}]),
        after.name: AggregateCache.from_rows(after, [{"id": 1}, {"id": 5}]),
    }
    store = InMemoryStoreAdapter()
    registry = RegisteredShapesRegistry(store)
    registry.register_shape(before, runtime_state=caches[before.name])
    registry.register_shape(setop, runtime_state=set_cache, substrate=sub)
    registry.register_shape(after, runtime_state=caches[after.name])
    assert list(registry.shapes) == [before.name, setop.name, after.name]

    lsn = "0/16B3748"
    event = WriteEvent(
        "orders",
        new={"id": 3},
        event_id=f"wal_{lsn}_0",
        boundary_clock=lsn,
    )
    # The set shape lacks its key column in this event, so it invalidates and
    # its rebuild meets the float key: the refusal is that shape's result, and
    # every shape's result reaches the caller.
    results = registry.process_write_event(event)
    assert [r["shape"] for r in results] == [before.name, setop.name, after.name]
    assert [r["decision"] for r in results] == ["repair", "invalidate", "repair"]
    assert results[1]["rebuild_decision"] == "unsupported"
    assert results[1]["rebuild_reason"] == "uncacheable_float_aggregate"
    assert results[1]["uncacheable_reason"] == "float_not_exact"
    assert "rebuild_decision" not in results[0] and "rebuild_decision" not in results[2]
    assert caches[before.name].values == {(): 3}
    assert caches[after.name].values == {(): 3}
    assert store.get(after.name) == {(): 3}
    assert set_cache.is_invalidated and not set_cache.values
    assert store.get_watermark(registry.stream_id) == lsn
    assert sum(registry.decision_counts.values()) == 3
    assert registry.decision_counts == {
        "preserve": 0,
        "repair": 2,
        "invalidate": 1,
        "unsupported": 0,
    }

    # A retry of the same event re-applies nothing.
    results = registry.process_write_event(event)
    assert [r["reason"] for r in results] == ["duplicate_lsn_skipped"] * 3
    assert caches[before.name].values == {(): 3}
    assert caches[after.name].values == {(): 3}

    # A stream loop keeps going: later events still return every result while
    # the set source stays refused, and the other shapes keep repairing.
    for n, lsn in enumerate(("0/16B3750", "0/16B3758"), start=4):
        results = registry.process_write_event(
            WriteEvent(
                "orders", new={"id": n}, event_id=f"wal_{lsn}_0", boundary_clock=lsn
            )
        )
        assert [r["decision"] for r in results] == ["repair", "invalidate", "repair"]
        assert results[1]["rebuild_decision"] == "unsupported"
        assert caches[after.name].values == {(): n}
        assert store.get_watermark(registry.stream_id) == lsn


def test_set_refusal_for_mixed_key_types_is_a_result_not_a_raise():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("orders", [{"id": 1, "k": 2}, {"id": 5, "k": "x"}])
    sub.create_and_seed_table("witnesses", [{"id": 2, "k": 2}])
    setop = parse_set_sql("SELECT k FROM orders EXCEPT SELECT k FROM witnesses").shape
    cache = SetCache.from_tables(
        setop, {"orders": [{"id": 1, "k": 2}], "witnesses": [{"id": 2, "k": 2}]}
    )
    registry = RegisteredShapesRegistry(InMemoryStoreAdapter())
    registry.register_shape(setop, runtime_state=cache, substrate=sub)
    (result,) = registry.process_write_event(
        WriteEvent("orders", new={"id": 3}, event_id="e1")
    )
    assert result["decision"] == "invalidate"
    assert result["rebuild_decision"] == "unsupported"
    assert result["rebuild_reason"] == "uncacheable_source_type"
    assert result["uncacheable_reason"] == "incompatible_source_types"
    assert cache.is_invalidated and not cache.values
    assert registry.store.get(setop.name) is None


# --- 7. FloatKey: equality, hash and wire agree ---------------------------


def test_float_key_signed_zero_has_one_wire_form():
    assert FloatKey(0.0) == FloatKey(-0.0)
    assert hash(FloatKey(0.0)) == hash(FloatKey(-0.0))
    positive = encode({FloatKey(0.0): Decimal(1)})
    assert encode({FloatKey(-0.0): Decimal(1)}) == positive
    ((key, _),) = decode(positive).items()
    assert key == FloatKey(-0.0) and key.value.hex() == "0x0.0p+0"
    # One key has one blob: the negative spelling is not a second wire form.
    with pytest.raises(ProductionError, match="^invalid_float_key$"):
        decode(positive.replace("0x0.0p+0", "-0x0.0p+0"))
    assert _encode_typed_item(FloatKey(-0.0)) == _encode_typed_item(FloatKey(0.0))
    assert _decode_typed_item(_encode_typed_item(FloatKey(-0.0))) == FloatKey(0.0)
    assert str(_encode_typed_item(FloatKey(-0.0))["v"]) == "0.0"


# --- 8. an empty refusal reason is never set or checkpointed --------------


def test_source_type_refused_never_carries_an_empty_reason():
    assert SourceTypeRefused("x", reason="").reason == "invalid_evidence_type"
    assert FloatNotExact("x", reason="").reason == "float_not_exact"
    assert SourceTypeRefused("x", reason="named").reason == "named"


@pytest.mark.parametrize("reason", ["", 5])
def test_checkpoint_refuses_to_write_an_invalid_uncacheable_reason(reason):
    extremum = SortedMultisetExtremumCache(MAX)
    extremum.uncacheable_reason = reason
    with pytest.raises(ValueError, match="uncacheable reason"):
        WalStreamProcessor(MAX).checkpoint_state(extremum)
    aggregate = AggregateCache(SUM)
    aggregate.uncacheable_reason = reason
    with pytest.raises(ValueError, match="uncacheable reason"):
        WalStreamProcessor(SUM).checkpoint_state(aggregate)


def test_every_written_checkpoint_reason_restores():
    cache = SortedMultisetExtremumCache(MAX)
    cache.uncacheable_reason = SourceTypeRefused("x", reason="").reason
    processor = WalStreamProcessor(MAX)
    target = SortedMultisetExtremumCache(MAX)
    processor.restore_checkpoint(processor.checkpoint_state(cache), target)
    assert target.uncacheable_reason == "invalid_evidence_type"


# --- 9. declared types are read from the catalog, not remembered ----------


def test_table_recreated_as_real_behind_the_adapter_is_refused():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 5}])
    assert sub.query_group_state(SUM) == {(): (Decimal(5), 1, 1)}
    # The adapter remembers INTEGER; the catalog now says REAL.
    sub.conn.execute("DROP TABLE amounts")
    sub.conn.execute("CREATE TABLE amounts(id INT, amount REAL)")
    sub.conn.execute("INSERT INTO amounts VALUES (1, NULL)")
    sub.conn.commit()
    # PR #55's write audit revokes the table first (it held no decimal).
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    assert raised.value.reason == "unobserved_write_unverified_source"


@duckdb_only
def test_duckdb_declared_type_is_resolved_as_the_query_resolves_the_table():
    # Adapter-seeded, the same data: an unseeded DECIMAL table is refused as
    # unknown_source_provenance before the bare name is resolved.
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.1")}])
    try:
        sub.conn.execute("CREATE SCHEMA other")
        sub.conn.execute("CREATE TABLE other.amounts(id INTEGER, amount DOUBLE)")
        sub.conn.execute("INSERT INTO other.amounts VALUES (1, 0.5)")
        # The bare name reads main.amounts, an exact DECIMAL column.
        assert sub.query_group_state(SUM) == {(): (Decimal("0.10"), 1, 1)}
        # Once the search path makes the bare name read the DOUBLE table,
        # that table's declaration is the one judged.
        sub.conn.execute("SET search_path = 'other,main'")
        with pytest.raises(FloatNotExact):
            sub.query_group_state(SUM)
    finally:
        sub.close()


@duckdb_only
@pytest.mark.parametrize(
    "declared, value",
    [("VARCHAR", "'0.1'"), ("BLOB", "'\\x01'::BLOB"), ("BOOLEAN", "true")],
)
def test_duckdb_non_numeric_amount_is_refused_not_a_binder_error(declared, value):
    sub = ColdRebuildSubstrate(backend="duckdb")
    try:
        sub.conn.execute(f"CREATE TABLE amounts(id INTEGER, amount {declared})")
        sub.conn.execute(f"INSERT INTO amounts VALUES (1, {value})")
        with pytest.raises(SourceTypeRefused) as raised:
            sub.query_group_state(SUM)
        assert not isinstance(raised.value, FloatNotExact)
        # PR #62: every column of an unseeded DuckDB table is unknown
        # provenance, checked before the declared type.
        assert raised.value.reason == "unknown_source_provenance"
        cache = AggregateCache(SUM)
        decision, cache, rebuilt = sub.process_or_rebuild(
            SUM, cache, _amount_event("e1")
        )
        assert decision.reason == "uncacheable_source_type" and rebuilt is False
        assert cache.uncacheable_reason == "unknown_source_provenance"
        registry = RegisteredShapesRegistry(InMemoryStoreAdapter())
        registry.register_shape(SUM, runtime_state=AggregateCache(SUM), substrate=sub)
        (result,) = registry.process_write_event(_amount_event("e2"))
        assert result["rebuild_reason"] == "uncacheable_source_type"
        assert result["uncacheable_reason"] == "unknown_source_provenance"
    finally:
        sub.close()


@duckdb_only
@pytest.mark.parametrize(
    "declared", ["TINYINT", "SMALLINT", "HUGEINT", "UBIGINT", "DECIMAL(10, 2)"]
)
def test_duckdb_every_exact_numeric_type_of_an_unseeded_table_is_unknown(declared):
    sub = _duckdb(declared, [(1, None), (2, 5)])
    try:
        with pytest.raises(SourceTypeRefused) as raised:
            sub.query_group_state(SUM)
        assert raised.value.reason == "unknown_source_provenance"
    finally:
        sub.close()


# --- a column with no declared type on an unseeded relation ---------------


@pytest.mark.parametrize("expression", ["a + 0", "a", "CAST(a AS REAL)"])
def test_sqlite_view_over_an_all_null_real_column_is_refused(expression):
    sub = _sqlite(
        "CREATE TABLE base(id INT, a REAL)",
        "INSERT INTO base VALUES (1, NULL)",
        f"CREATE VIEW amounts AS SELECT id, {expression} AS amount FROM base",
    )
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    # A view's values come from tables of any type: PR #55's reason wins
    # (before the merge: unverified_column_type for the expression column,
    # float_not_exact for the others).
    expected = "unknown_source_provenance"
    assert raised.value.reason == expected
    cache = AggregateCache(SUM)
    decision, cache, rebuilt = sub.process_or_rebuild(SUM, cache, _amount_event("e1"))
    assert decision.kind.value == "unsupported" and rebuilt is False
    assert cache.uncacheable_reason == expected


_INT_B = ("CREATE TABLE b(id INT, q INT, p INT)", "INSERT INTO b VALUES (1, 2, 3)")


@pytest.mark.parametrize(
    "statements, expected",
    [
        (
            (
                "CREATE TABLE amounts(id, amount)",
                "INSERT INTO amounts VALUES (1, 2), (2, 3)",
            ),
            (Decimal(5), 2, 2),
        ),
        (
            (
                "CREATE TABLE amounts(id INTEGER PRIMARY KEY, amount)",
                "INSERT INTO amounts VALUES (1, 2), (2, 3)",
            ),
            (Decimal(5), 2, 2),
        ),
        (("CREATE TABLE amounts AS SELECT 1 AS id, 2 AS amount",), (Decimal(2), 1, 1)),
        (
            (*_INT_B, "CREATE TABLE amounts AS SELECT id, q * p AS amount FROM b"),
            (Decimal(6), 1, 1),
        ),
    ],
)
def test_untyped_external_column_holding_exact_values_is_still_certified(
    statements, expected
):
    sub = _sqlite(*statements)
    assert sub.query_group_state(SUM) == {(): expected}
    cache = AggregateCache(SUM)
    decision, cache, rebuilt = sub.process_or_rebuild(SUM, cache, _amount_event("e1"))
    assert rebuilt is True and cache.uncacheable_reason is None
    assert cache.values == {(): expected[0]}


@pytest.mark.parametrize(
    "statements",
    [
        (
            *_INT_B,
            "INSERT INTO b VALUES (2, 4, 5)",
            "CREATE VIEW amounts AS SELECT id, q * p AS amount FROM b",
        ),
        (
            *_INT_B,
            "INSERT INTO b VALUES (2, NULL, NULL)",
            "CREATE VIEW amounts AS SELECT id, COALESCE(q, 0) AS amount FROM b",
        ),
        (
            "CREATE TABLE b(c INT, a INT)",
            "INSERT INTO b VALUES (1, 2), (1, 3), (2, 4)",
            "CREATE VIEW amounts AS SELECT c AS id, SUM(a) AS amount FROM b GROUP BY c",
        ),
    ],
)
def test_view_over_exact_values_is_of_unknown_provenance(statements):
    # These were certified before the merge (26, 2 and 9). PR #55: a view's
    # values come from tables of any type, so any view is refused.
    sub = _sqlite(*statements)
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    assert raised.value.reason == "unknown_source_provenance"
    cache = AggregateCache(SUM)
    decision, cache, rebuilt = sub.process_or_rebuild(SUM, cache, _amount_event("e1"))
    assert rebuilt is False
    assert cache.uncacheable_reason == "unknown_source_provenance"


def test_join_over_an_untyped_aggregate_side_is_still_certified():
    sub = _sqlite(
        "CREATE TABLE orders(id, customer_id, amount)",
        "CREATE TABLE customers(id, tier)",
        "INSERT INTO orders VALUES (1, 10, 2), (2, 10, 3)",
        "INSERT INTO customers VALUES (10, 'gold')",
    )
    shape = parse_join_sql(FLOAT_JOIN).shape
    assert sub.query_group_state(shape) == {"gold": (Decimal(5), 2, 2)}


def test_untyped_external_column_holding_a_float_is_float_not_exact():
    sub = _sqlite(
        "CREATE TABLE amounts(id, amount)", "INSERT INTO amounts VALUES (1, 2.5)"
    )
    with pytest.raises(FloatNotExact):
        sub.query_group_state(SUM)
    cache = AggregateCache(SUM)
    decision, cache, rebuilt = sub.process_or_rebuild(SUM, cache, _amount_event("e1"))
    assert decision.reason == "uncacheable_float_aggregate"
    assert cache.uncacheable_reason == "float_not_exact"


def test_untyped_external_column_with_no_value_is_unverified():
    sub = _sqlite(
        "CREATE TABLE amounts(id, amount)", "INSERT INTO amounts VALUES (1, NULL)"
    )
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    assert raised.value.reason == "unverified_column_type"


def test_expression_view_float_outside_the_predicate_is_still_refused():
    # Only NULLs match the predicate, but the column demonstrably holds floats.
    # An untyped table with the same data: PR #55 refuses any view first.
    sub = _sqlite(
        "CREATE TABLE amounts(id, amount)",
        "INSERT INTO amounts VALUES (1, NULL), (9, 0.5)",
    )
    shape = parse_sql("SELECT SUM(amount) FROM amounts WHERE id < 5").shape
    with pytest.raises(FloatNotExact):
        sub.query_group_state(shape)


# --- generated columns ----------------------------------------------------


@pytest.mark.parametrize("kind", ["VIRTUAL", "STORED"])
def test_all_null_real_generated_column_is_refused(kind):
    sub = _sqlite(
        "CREATE TABLE amounts(id INT, a INT,"
        f" amount REAL GENERATED ALWAYS AS (a * 1.0) {kind})",
        "INSERT INTO amounts(id, a) VALUES (1, NULL)",
    )
    # A typed (generated) column of an unseeded table: PR #55's reason wins.
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    assert raised.value.reason == "unknown_source_provenance"


# --- DuckDB precedence, exact types and the NULL placeholder --------------


@duckdb_only
@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_float_wins_over_text_in_an_adapter_column_on_both_backends(backend):
    sub = ColdRebuildSubstrate(backend=backend)
    try:
        sub.create_and_seed_table(
            "amounts", [{"id": 1, "amount": 1.5}, {"id": 2, "amount": "x"}]
        )
        with pytest.raises(FloatNotExact):
            sub.query_group_state(SUM)
        sub.create_and_seed_table("amounts", [{"id": 1, "amount": 1}])
        for row_id, value in ((2, 1.5), (3, "x")):
            sub.apply_write_event(
                WriteEvent("amounts", new={"id": row_id, "amount": value}), pk_col="id"
            )
        with pytest.raises(FloatNotExact):
            sub.query_group_state(SUM)
    finally:
        sub.close()


@duckdb_only
@pytest.mark.parametrize("declared", ["BIGNUM", "VARINT"])
def test_duckdb_bignum_is_a_typed_numeric_column(declared):
    # BIGNUM casts what is inserted into it like any numeric type: PR #55's
    # list of typed numeric columns includes it (it did not before the merge,
    # and this column was then certified from cast values).
    big = 123456789012345678901234567890123456789012345
    sub = ColdRebuildSubstrate(backend="duckdb")
    try:
        sub.conn.execute(f"CREATE TABLE amounts(id INTEGER, amount {declared})")
        sub.conn.execute(f"INSERT INTO amounts VALUES (1, {big}), (2, 1)")
        with pytest.raises(SourceTypeRefused) as raised:
            sub.query_group_state(SUM)
        assert raised.value.reason == "unknown_source_provenance"
    finally:
        sub.close()


def _duckdb_placeholder():
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": None}])
    return sub


@duckdb_only
def test_duckdb_null_placeholder_is_exempt_only_while_it_holds_nothing():
    sub = _duckdb_placeholder()
    try:
        assert sub.query_group_state(SUM) == {(): (Decimal(0), 0, 1)}
        # The adapter giving it a type is unchanged.
        sub.apply_write_event(
            WriteEvent("amounts", new={"id": 2, "amount": Decimal("0.5")}), pk_col="id"
        )
        assert sub.query_group_state(SUM) == {(): (Decimal("0.5"), 1, 2)}
    finally:
        sub.close()


@duckdb_only
@pytest.mark.parametrize(
    "statements",
    [
        ("UPDATE amounts SET amount = '0.00000000001'",),
        ("UPDATE amounts SET amount = 'abc'",),
        (
            "ALTER TABLE amounts ALTER amount TYPE BOOLEAN",
            "UPDATE amounts SET amount = true",
        ),
        ("ALTER TABLE amounts ALTER amount TYPE BOOLEAN",),
    ],
)
def test_duckdb_placeholder_changed_behind_the_adapter_is_refused(statements):
    sub = _duckdb_placeholder()
    try:
        for statement in statements:
            sub.conn.execute(statement)
        with pytest.raises(SourceTypeRefused) as raised:
            sub.query_group_state(SUM)
        # Changed behind the adapter: PR #55's write audit refuses it first.
        assert raised.value.reason == "unobserved_write_unverified_source"
    finally:
        sub.close()
