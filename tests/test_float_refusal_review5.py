# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Review 5 of the merged head: row reads, the resolved definition, names.

- A row read is consumed before any other statement runs on the connection:
  a DuckDB connection holds one pending result, which a catalog query
  replaces (the rows of an unseeded text table were read as none).
- Every cold read compares the name's resolved definition (which object it
  is and its stored SQL, with the triggers on it), so resetting a schema
  counter hides no temp view or trigger put in a seeded table's place.
- One resolver maps a shape's column names to stored ones on every path: a
  name two stored columns answer to is ambiguous and refused.
- The declared-type layer under PR #55's provenance rule is tested on its own.
"""

import sqlite3
from decimal import Decimal

import pytest

from smplcache import (
    AggregateCache,
    FloatNotExact,
    JoinCacheManager,
    QueryShape,
    SharedJoinAuxPool,
    SortedMultisetExtremumCache,
    SourceTypeRefused,
    TopKCache,
    WriteEvent,
    parse_join_sql,
    parse_sql,
)
from smplcache.smplcache import DecisionKind
from smplcache.substrate import HAS_DUCKDB, ColdRebuildSubstrate

duckdb_only = pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")
SUM = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
JOIN_SQL = (
    "SELECT c.tier, COUNT(*) FROM orders o JOIN customers c ON o.cid = c.id "
    "GROUP BY c.tier"
)
TOPK_SQL = "SELECT id, tag FROM orders ORDER BY tag DESC, id ASC LIMIT 2"
ORDERS = [("o1", "c1", "x"), ("o2", "c1", "y"), ("o3", "c2", "y")]
CUSTOMERS = [("c1", "gold"), ("c2", "silver")]


# --- H1. a row read is consumed before the next statement ----------------


class _Result:
    """A result whose every read is logged against the statement it reads."""

    def __init__(self, inner, log, index):
        self._inner = inner
        self._log = log
        self._index = index

    def _fetched(self):
        self._log.append(("fetch", self._index))

    def fetchall(self):
        self._fetched()
        return self._inner.fetchall()

    def fetchone(self):
        self._fetched()
        return self._inner.fetchone()

    def fetchmany(self, *args):
        self._fetched()
        return self._inner.fetchmany(*args)

    def __iter__(self):
        while True:
            self._fetched()
            row = self._inner.fetchone()
            if row is None:
                return
            yield row

    def __getattr__(self, name):
        return getattr(self._inner, name)


class _Recording:
    """A connection that records each statement and each read of a result.

    ``execute``, ``executemany`` and ``executescript`` are recorded on the
    connection and on every cursor ``cursor()`` makes from it.
    """

    def __init__(self, conn, log=None):
        self._conn = conn
        self.log = [] if log is None else log

    def _run(self, method, sql, *args):
        index = len(self.log)
        self.log.append(("execute", sql))
        result = getattr(self._conn, method)(sql, *args)
        return _Result(result, self.log, index)

    def execute(self, sql, *args):
        return self._run("execute", sql, *args)

    def executemany(self, sql, *args):
        return self._run("executemany", sql, *args)

    def executescript(self, sql):
        return self._run("executescript", sql)

    def cursor(self, *args):
        return _Recording(self._conn.cursor(*args), self.log)

    def __getattr__(self, name):
        return getattr(self._conn, name)

    def interleaved(self):
        """Statements run between a result's statement and its last read."""
        found = []
        last_read = {}
        for position, (kind, value) in enumerate(self.log):
            if kind == "fetch":
                last_read[value] = position
        for index, position in last_read.items():
            between = [
                sql for kind, sql in self.log[index + 1 : position] if kind == "execute"
            ]
            if between:
                found.append((self.log[index][1], between))
        return found


def test_the_recording_sees_every_statement_and_every_read():
    import sqlite3

    recording = _Recording(sqlite3.connect(":memory:"))
    recording.executescript("CREATE TABLE t(a); INSERT INTO t VALUES (1), (2)")
    recording.executemany("INSERT INTO t VALUES (?)", [(3,)])
    cursor = recording.cursor()
    result = cursor.execute("SELECT a FROM t ORDER BY a")
    assert result.fetchone() == (1,)
    recording.execute("SELECT 1").fetchall()
    assert list(result) == [(2,), (3,)]
    kinds = [kind for kind, _ in recording.log]
    assert kinds.count("execute") == 4
    # Read once, then another statement, then read to the end.
    assert recording.interleaved() == [("SELECT a FROM t ORDER BY a", ["SELECT 1"])]


def _unseeded(backend):
    sub = ColdRebuildSubstrate(backend=backend)
    text = "VARCHAR" if backend == "duckdb" else "TEXT"
    sub.conn.execute(f"CREATE TABLE orders(id {text}, cid {text}, tag {text})")
    sub.conn.execute(f"CREATE TABLE customers(id {text}, tier {text})")
    sub.conn.executemany("INSERT INTO orders VALUES (?, ?, ?)", ORDERS)
    sub.conn.executemany("INSERT INTO customers VALUES (?, ?)", CUSTOMERS)
    if backend == "sqlite":
        sub.conn.commit()
    return sub


def _seeded(backend):
    sub = ColdRebuildSubstrate(backend=backend)
    sub.create_and_seed_table(
        "orders", [{"id": i, "cid": c, "tag": t} for i, c, t in ORDERS]
    )
    sub.create_and_seed_table("customers", [{"id": i, "tier": t} for i, t in CUSTOMERS])
    return sub


def _distinct(profile):
    return QueryShape(
        relation="orders",
        agg_fn="count",
        count_distinct=True,
        agg_col="tag",
        distinct_text_profile=profile,
    )


def _join_manager(sub):
    manager = JoinCacheManager(parse_join_sql(JOIN_SQL).shape)
    sub.rebuild_join_manager(manager)
    assert manager.cache.uncacheable_reason is None
    return dict(manager.cache.values)


def _pool(sub):
    shape = parse_join_sql(JOIN_SQL, name="a").shape
    pool = SharedJoinAuxPool(
        [shape],
        tables={
            "orders": [{"id": "o1", "cid": "c1", "tag": "x"}],
            "customers": [{"id": "c1", "tier": "gold"}],
        },
    )
    sub.rebuild_shared_join_pool(pool)
    assert "a" not in pool.invalidated_queries
    return dict(pool.caches["a"].values)


def _topk(sub):
    shape = parse_sql(
        TOPK_SQL, unique_key=("id",), topk_buffer=2, text_profile="postgres_c"
    ).shape
    cache = sub.rebuild_topk_cache(TopKCache(shape))
    assert not cache.is_invalidated
    return [tuple(cache.values[rank]) for rank in sorted(cache.values)]


def _extremum_fetch(sub):
    shape = parse_sql(
        "SELECT MAX(tag) FROM orders WHERE id IN ('o1', 'o2')",
        text_profile="postgres_c",
    ).shape
    cache = sub.rebuild_extremum_cache(SortedMultisetExtremumCache(shape))
    assert not cache.is_invalidated
    return dict(cache.values)


_ROWS = [{"id": i, "cid": c, "tag": t} for i, c, t in ORDERS]
_PATHS = {
    "fetch": (lambda sub: sub.fetch_table_rows("orders"), _ROWS),
    "fetch-typed": (
        lambda sub: sub.fetch_table_rows(
            "orders", preserve_types=True, typed_columns={"tag"}
        ),
        _ROWS,
    ),
    "count-distinct": (
        lambda sub: sub.rebuild_aggregate_cache(_distinct("postgres_c")).values,
        {(): Decimal(2)},
    ),
    "join-manager": (_join_manager, {"gold": Decimal(2), "silver": Decimal(1)}),
    "pool": (_pool, {"gold": Decimal(2), "silver": Decimal(1)}),
    "oracle": (
        lambda sub: sub.oracle_tables_provider(["orders"])(),
        {"orders": _ROWS},
    ),
    # ORDER BY tag DESC, id ASC LIMIT 2, as the SQL itself answers.
    "topk": (_topk, [("o2", "y"), ("o3", "y")]),
    "extremum-fetch": (_extremum_fetch, {"extremum": "y"}),
}


def _same_rows(got, expected):
    if isinstance(expected, list):
        key = lambda row: row["id"]  # noqa: E731
        return sorted(got, key=key) == sorted(expected, key=key)
    if isinstance(expected, dict) and "orders" in expected:
        return _same_rows(got["orders"], expected["orders"])
    return got == expected


@duckdb_only
@pytest.mark.parametrize("make", [_unseeded, _seeded], ids=["unseeded", "seeded"])
@pytest.mark.parametrize("path", sorted(_PATHS))
def test_duckdb_row_reads_return_the_rows_the_table_holds(make, path):
    run, expected = _PATHS[path]
    sub = make("duckdb")
    try:
        if make is _unseeded:
            # Every column of an unseeded DuckDB table is unknown provenance
            # (PR #62): no row of it is certified.
            with pytest.raises(SourceTypeRefused) as raised:
                run(sub)
            assert raised.value.reason == "unknown_source_provenance"
            return
        got = run(sub)
        if path == "topk":
            assert [(row[0], row[-1]) for row in got] == expected, got
        else:
            assert _same_rows(got, expected), got
    finally:
        sub.close()


@duckdb_only
def test_duckdb_count_distinct_without_a_text_profile_is_still_refused():
    sub = _unseeded("duckdb")
    try:
        cache = AggregateCache(_distinct(None))
        event = WriteEvent("orders", new={"id": "o9"}, event_id="e1")
        decision, cache, rebuilt = sub.process_or_rebuild(_distinct(None), cache, event)
        assert decision.kind == DecisionKind.UNSUPPORTED and rebuilt is False
        assert cache.values == {}
        # PR #62: every column of an unseeded DuckDB table is unknown.
        assert cache.uncacheable_reason == "unknown_source_provenance"
    finally:
        sub.close()


_BACKENDS = ["sqlite", pytest.param("duckdb", marks=duckdb_only)]


@pytest.mark.parametrize("backend", _BACKENDS)
@pytest.mark.parametrize("make", [_unseeded, _seeded], ids=["unseeded", "seeded"])
@pytest.mark.parametrize("path", sorted(_PATHS))
def test_no_statement_runs_between_a_read_and_its_rows(backend, make, path):
    run, _ = _PATHS[path]
    sub = make(backend)
    recording = _Recording(sub.conn)
    sub.conn = recording
    try:
        try:
            run(sub)
        except SourceTypeRefused as refused:
            # PR #62: every column of an unseeded DuckDB table is unknown.
            # The rows were still read before any other statement.
            assert (backend, make) == ("duckdb", _unseeded)
            assert refused.reason == "unknown_source_provenance"
        assert recording.interleaved() == []
    finally:
        sub.conn = recording._conn
        sub.close()


# --- M1. the resolved definition on every cold read -----------------------


def _seeded_amounts():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    sub.conn.commit()
    assert sub.query_group_state(SUM) == {(): (Decimal("0.5"), 1, 1)}
    return sub


def _hidden(variant):
    sub = _seeded_amounts()
    if variant == "temp view":
        schema, statement = "temp", (
            "CREATE TEMP VIEW amounts AS SELECT 1 AS id, 0.1 + 0 AS amount"
        )
    elif variant == "upper-case temp view":
        # The engine folds AMOUNTS to the seeded table's name.
        schema, statement = "temp", (
            "CREATE TEMP VIEW AMOUNTS AS SELECT 1 AS id, 0.1 + 0 AS amount"
        )
    elif variant == "exact temp view":
        # Exact values: nothing but the definition tells it apart.
        schema, statement = "temp", (
            "CREATE TEMP VIEW amounts AS SELECT 1 AS id, 7 AS amount"
        )
    elif variant == "temp trigger":
        schema, statement = "temp", (
            "CREATE TEMP TRIGGER t AFTER INSERT ON amounts BEGIN "
            "UPDATE amounts SET amount = 0.1 WHERE rowid = NEW.rowid; END"
        )
    elif variant == "upper-case main trigger":
        # The catalog keeps the trigger's table name as written.
        schema, statement = "main", (
            "CREATE TRIGGER t AFTER INSERT ON AMOUNTS BEGIN "
            "UPDATE amounts SET amount = 0.1 WHERE rowid = NEW.rowid; END"
        )
    else:
        schema, statement = "main", (
            "CREATE TRIGGER t AFTER INSERT ON amounts BEGIN "
            "UPDATE amounts SET amount = 0.1 WHERE rowid = NEW.rowid; END"
        )
    version = sub.conn.execute(f"PRAGMA {schema}.schema_version").fetchone()[0]
    sub.conn.execute(statement)
    # A documented-dangerous pragma: the change token no longer moves.
    sub.conn.execute(f"PRAGMA {schema}.schema_version = {version}")
    sub.conn.commit()
    return sub


_HIDDEN = [
    "temp view",
    "upper-case temp view",
    "exact temp view",
    "temp trigger",
    "main trigger",
    "upper-case main trigger",
]


@pytest.mark.parametrize("variant", _HIDDEN)
def test_a_schema_counter_reset_hides_nothing_put_in_a_tables_place(variant):
    # The seeded decimal column holds REAL values, so a definition the
    # adapter did not make refuses it as float evidence that is not exact.
    sub = _hidden(variant)
    if "trigger" in variant:
        # A trigger rewrites values inside the adapter's next write.
        sub.apply_write_event(
            WriteEvent("amounts", new={"id": 2, "amount": Decimal("0.25")}),
            pk_col="id",
        )
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    assert raised.value.reason == "float_not_exact"
    sub = _hidden(variant)
    with pytest.raises(SourceTypeRefused) as raised:
        sub.fetch_table_rows("amounts")
    assert raised.value.reason == "float_not_exact"


def test_unchanged_tables_still_skip_the_content_scan():
    sub = _seeded_amounts()
    scans = []
    real = sub._scan_content

    def scan(rel):
        scans.append(rel)
        return real(rel)

    sub._scan_content = scan
    for _ in range(3):
        assert sub.query_group_state(SUM) == {(): (Decimal("0.5"), 1, 1)}
    assert scans == []


# --- M2, L1, L2. one resolver for a shape's column names ------------------


def _plain(*statements, backend="sqlite"):
    if backend == "duckdb":
        sub = ColdRebuildSubstrate(backend="duckdb")
        for statement in statements:
            sub.conn.execute(statement)
        return sub
    conn = sqlite3.connect(":memory:")
    for statement in statements:
        conn.execute(statement)
    conn.commit()
    return ColdRebuildSubstrate(connection=conn)


_COLLIDING = [
    ("sqlite", 'CREATE TABLE amounts(id, "unit-price" REAL, unit_price)'),
    ("sqlite", 'CREATE TABLE amounts(id, "unit price" REAL, unit_price)'),
    ("sqlite", 'CREATE TABLE amounts(id, "unit-price", unit_price)'),
    # VARCHAR converts nothing: only the collision refuses these.
    pytest.param(
        "duckdb",
        'CREATE TABLE amounts(id INTEGER, "unit-price" VARCHAR, unit_price VARCHAR)',
        marks=duckdb_only,
    ),
    pytest.param(
        "duckdb",
        'CREATE TABLE amounts(id INTEGER, "unit price" VARCHAR, unit_price VARCHAR)',
        marks=duckdb_only,
    ),
    pytest.param(
        "duckdb",
        'CREATE TABLE amounts(id INTEGER, "unit-price" DOUBLE, unit_price VARCHAR)',
        marks=duckdb_only,
    ),
]


@pytest.mark.parametrize("backend, ddl", _COLLIDING)
def test_a_name_two_stored_columns_answer_to_is_refused_on_every_path(backend, ddl):
    def make():
        values = "(1, 0.1, 7)" if backend == "sqlite" else "(1, '0.1', '7')"
        return _plain(ddl, f"INSERT INTO amounts VALUES {values}", backend=backend)

    def reason(call):
        with pytest.raises(SourceTypeRefused) as raised:
            call()
        return raised.value.reason

    shape = QueryShape(relation="amounts", agg_fn="sum", agg_col="unit-price")
    assert reason(lambda: make().query_group_state(shape)) == (
        "unknown_source_provenance"
    )
    cache = AggregateCache(shape)
    event = WriteEvent("amounts", new={"id": 9}, event_id="e1")
    decision, cache, rebuilt = make().process_or_rebuild(shape, cache, event)
    assert decision.kind == DecisionKind.UNSUPPORTED and cache.values == {}
    assert cache.uncacheable_reason == "unknown_source_provenance"
    ext = QueryShape(relation="amounts", agg_fn="max", agg_col="unit-price")
    assert reason(
        lambda: make().rebuild_extremum_cache(SortedMultisetExtremumCache(ext))
    ) == ("unknown_source_provenance")
    assert reason(
        lambda: make().fetch_table_rows(
            "amounts", preserve_types=True, typed_columns={"unit-price"}
        )
    ) == ("unknown_source_provenance")
    grouped = QueryShape(relation="amounts", agg_fn="count", group_cols=("unit-price",))
    assert reason(lambda: make().query_group_state(grouped)) == (
        "unknown_source_provenance"
    )
    # Whole-row reads: rows keyed by names the adapter's SQL reads alike.
    assert reason(lambda: make().fetch_table_rows("amounts")) == (
        "unknown_source_provenance"
    )
    assert reason(lambda: make().fetch_table_rows("amounts", preserve_types=True)) == (
        "unknown_source_provenance"
    )
    assert reason(lambda: make().oracle_tables_provider(["amounts"])()) == (
        "unknown_source_provenance"
    )


def test_one_stored_column_under_a_sanitised_name_is_still_answered():
    sub = _plain(
        "CREATE TABLE amounts(id, unit_price)", "INSERT INTO amounts VALUES (1, 7)"
    )
    shape = QueryShape(relation="amounts", agg_fn="sum", agg_col="unit-price")
    assert sub.query_group_state(shape) == {(): (Decimal(7), 1, 1)}


def test_a_dashed_decimal_column_written_behind_the_adapter_is_float_not_exact():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "unit-price": Decimal("0.5")}])
    sub.conn.execute("UPDATE amounts SET unit_price = 0.1")
    sub.conn.commit()
    shape = QueryShape(relation="amounts", agg_fn="sum", agg_col="unit-price")
    with pytest.raises(FloatNotExact):
        sub.query_group_state(shape)
    with pytest.raises(FloatNotExact):
        sub.fetch_table_rows("amounts", typed_columns={"unit-price"})


def test_fetch_and_query_resolve_a_missing_column_alike():
    # The adapter's SQL reads "unit-price" as unit_price, which is not there.
    def make():
        return _plain(
            'CREATE TABLE amounts(id, "unit-price")',
            "INSERT INTO amounts VALUES (1, 5)",
        )

    for call in (
        lambda sub: sub.query_group_state(
            QueryShape(relation="amounts", agg_fn="sum", agg_col="unit-price")
        ),
        lambda sub: sub.fetch_table_rows(
            "amounts", preserve_types=True, typed_columns={"unit-price"}
        ),
    ):
        with pytest.raises(SourceTypeRefused) as raised:
            call(make())
        assert raised.value.reason == "unverified_column_type"


# --- L3. guards no test pinned -------------------------------------------


@pytest.mark.parametrize(
    "shape",
    [
        QueryShape(relation="amounts", agg_fn="max", agg_col="unit-price"),
        QueryShape(relation="amounts", agg_fn="count", group_cols=("unit-price",)),
    ],
    ids=["max", "group-by"],
)
def test_catalog_check_compares_the_name_the_sql_reads(shape):
    # Mutant C5: without sanitising, SQLite reads "unit_price" (absent) as the
    # string literal 'unit_price' and that literal would be certified.
    sub = _plain(
        'CREATE TABLE amounts(id, "unit-price")', "INSERT INTO amounts VALUES (1, 5)"
    )
    with pytest.raises(SourceTypeRefused) as raised:
        if shape.agg_fn == "max":
            sub.rebuild_extremum_cache(SortedMultisetExtremumCache(shape))
        else:
            sub.query_group_state(shape)
    assert raised.value.reason == "unverified_column_type"


@pytest.mark.parametrize("kind", ["VIRTUAL", "STORED"])
def test_untyped_generated_column_of_an_unseeded_table_is_refused_by_provenance(kind):
    # Mutant X2: PRAGMA table_info omits a generated column, which would then
    # be refused as missing (unverified_column_type). PR #62 refuses every
    # generated column of an unseeded table as unknown provenance.
    sub = _plain(
        f"CREATE TABLE amounts(id, a, amount GENERATED ALWAYS AS (a) {kind})",
        "INSERT INTO amounts(id, a) VALUES (1, 2), (2, 3)",
    )
    with pytest.raises(SourceTypeRefused) as raised:
        sub.query_group_state(SUM)
    assert raised.value.reason == "unknown_source_provenance"


# --- the declared-type layer on its own -----------------------------------
#
# PR #55's provenance rule refuses these relations before the layer runs on
# every public path. The layer is defence in depth, so it keeps its own tests.


def _external_sqlite(declared):
    return _plain(
        f"CREATE TABLE amounts(id INT, amount {declared})",
        "INSERT INTO amounts VALUES (1, NULL)",
    )


@pytest.mark.parametrize(
    "declared",
    ["REAL", "FLOAT", "DOUBLE", "DOUBLE PRECISION", "real", "Float8", "FLOA", "DOUB"],
)
def test_declared_real_affinity_is_refused_by_the_type_layer(declared):
    sub = _external_sqlite(declared)
    with pytest.raises(FloatNotExact):
        sub._require_exact_declared_type("amounts", "amount")


@pytest.mark.parametrize(
    "declared",
    [
        "FLOATINT",
        "INT REAL",
        "CHARREAL",
        "BLOBDOUBLE",
        "TEXTFLOAT",
        "INTEGER",
        "NUMERIC",
    ],
)
def test_affinity_order_is_applied_before_real_by_the_type_layer(declared):
    # INT, then CHAR/CLOB/TEXT, then BLOB win over REAL/FLOA/DOUB.
    _external_sqlite(declared)._require_exact_declared_type("amounts", "amount")


@duckdb_only
@pytest.mark.parametrize("declared", ["DOUBLE", "FLOAT", "REAL", "FLOAT4", "FLOAT8"])
def test_duckdb_declared_float_is_refused_by_the_type_layer(declared):
    sub = ColdRebuildSubstrate(backend="duckdb")
    try:
        sub.conn.execute(f"CREATE TABLE amounts(id INTEGER, amount {declared})")
        with pytest.raises(FloatNotExact):
            sub._require_exact_declared_type("amounts", "amount")
    finally:
        sub.close()


@duckdb_only
@pytest.mark.parametrize(
    "declared",
    ["TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "UBIGINT", "BIGNUM"]
    + ["DECIMAL(10, 2)", "DECIMAL(38, 10)"],
)
def test_duckdb_declared_exact_type_passes_the_type_layer(declared):
    sub = ColdRebuildSubstrate(backend="duckdb")
    try:
        sub.conn.execute(f"CREATE TABLE amounts(id INTEGER, amount {declared})")
        sub._require_exact_declared_type("amounts", "amount")
    finally:
        sub.close()


def test_row_paths_refuse_a_name_their_rows_are_not_keyed_by():
    # The rows are keyed by the stored names; the row folds read the shape's
    # own name. The SQL reads unit_price for "unit-price" and answers; the row
    # fold would find no "unit-price" and is refused by name, not a crash.
    def make():
        return _plain(
            "CREATE TABLE amounts(id, unit_price)", "INSERT INTO amounts VALUES (1, 7)"
        )

    shape = QueryShape(
        relation="amounts", agg_fn="count", count_distinct=True, agg_col="unit-price"
    )
    event = WriteEvent("amounts", new={"id": 9}, event_id="e1")
    decision, cache, rebuilt = make().process_or_rebuild(
        shape, AggregateCache(shape), event
    )
    assert decision.kind == DecisionKind.UNSUPPORTED and cache.values == {}
    assert cache.uncacheable_reason == "unverified_column_type"
