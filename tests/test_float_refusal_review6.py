# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Review 6: column names are folded as the engines fold them.

- SQLite and DuckDB fold identifier case for ASCII letters only (pinned
  below). A name Python's ``str.lower`` folds differently (KELVIN SIGN,
  ``É``) is refused, and so is a name more than one stored column answers to
  under any folding the adapter applies, on every path.
- PR #55's rule compares both spellings of a column on both sides, so a
  whole-row read refuses a typed ``"unit-price"`` column of an unseeded table.
- The adapter's own DuckDB NULL placeholder is recognised under its stored
  name; a seeded column named by another spelling is refused by name.
- Incremental BLOB I/O on the adapter's own connection is a documented limit.
"""

import sqlite3
from decimal import Decimal

import pytest

from smplcache import (
    AggregateCache,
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
from smplcache.substrate import HAS_DUCKDB, ColdRebuildSubstrate, _fold_ident

duckdb_only = pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")
BACKENDS = ["sqlite", pytest.param("duckdb", marks=duckdb_only)]
KELVIN = "K"


def _connect(backend):
    if backend == "duckdb":
        import duckdb

        return duckdb.connect()
    return sqlite3.connect(":memory:")


def _quoted(name):
    return '"' + name.replace('"', '""') + '"'


# --- the engines' identifier folding --------------------------------------

_PAIRS = [
    ("A", "a"),
    ("Amount", "amount"),
    (KELVIN, "k"),
    (KELVIN, "K"),
    ("İ", "i"),
    ("İ", "i̇"),
    ("ß", "ss"),
    ("ẞ", "ß"),
    ("É", "é"),
    ("Ａ", "ａ"),
    ("Σ", "σ"),
    ("Ω", "ω"),
]


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("left, right", _PAIRS)
def test_engines_fold_identifier_case_for_ascii_letters_only(backend, left, right):
    conn = _connect(backend)
    same = True
    try:
        conn.execute(
            f"CREATE TABLE t({_quoted(left)} INTEGER, {_quoted(right)} INTEGER)"
        )
        same = False
    except Exception:
        pass
    assert same == (_fold_ident(left) == _fold_ident(right))
    if same:
        return
    # Each name reads its own column, never the other one.
    conn.execute("INSERT INTO t VALUES (1, 2)")
    got = conn.execute(f"SELECT {_quoted(right)} FROM t").fetchall()
    assert got == [(2,)]


def test_fold_ident_folds_ascii_only():
    assert _fold_ident("Unit_Price") == "unit_price"
    for name in (KELVIN, "É", "İ", "Ａ", "Σ"):
        assert _fold_ident(name) == name


# --- F1. names Python folds differently ------------------------------------


def _only_kelvin(backend):
    sub = ColdRebuildSubstrate(backend=backend)
    text = "TEXT" if backend == "sqlite" else "VARCHAR"
    sub.conn.execute(f"CREATE TABLE t(id {text}, {_quoted(KELVIN)} {text})")
    # Plain-text ids: numeric-looking text in an unseeded TEXT column is
    # unknown provenance (PR #62), which would refuse TopK before the name.
    sub.conn.execute("INSERT INTO t VALUES ('p', 'x'), ('q', 'y')")
    return sub


def _k_and_kelvin(backend):
    sub = ColdRebuildSubstrate(backend=backend)
    text = "TEXT" if backend == "sqlite" else "VARCHAR"
    sub.conn.execute(
        f"CREATE TABLE orders(id {text}, k {text}, {_quoted(KELVIN)} {text})"
    )
    sub.conn.execute(
        "INSERT INTO orders VALUES ('o1', 'c1', 'c2'), ('o2', 'c1', 'c2'), "
        "('o3', 'c2', 'c1')"
    )
    sub.conn.execute(f"CREATE TABLE customers(id {text}, tier {text})")
    sub.conn.execute("INSERT INTO customers VALUES ('c1', 'gold'), ('c2', 'silver')")
    return sub


JOIN_SQL = (
    "SELECT c.tier, COUNT(*) FROM orders o JOIN customers c ON o.k = c.id "
    "GROUP BY c.tier"
)
_RIGHT_JOIN = {"gold": Decimal(2), "silver": Decimal(1)}


def _outcome(call):
    try:
        return ("answer", call())
    except SourceTypeRefused as refused:
        return ("refused", refused.reason)


def _kelvin_paths(table):
    def extremum(sub):
        shape = QueryShape(relation=table, agg_fn="max", agg_col="k")
        cache = sub.rebuild_extremum_cache(SortedMultisetExtremumCache(shape))
        return dict(cache.values)

    def grouped(sub):
        shape = QueryShape(relation=table, agg_fn="count", group_cols=("k",))
        return sub.query_group_state(shape)

    def fetch(sub):
        return sub.fetch_table_rows(table, preserve_types=True, typed_columns={"k"})

    def distinct(sub):
        shape = QueryShape(
            relation=table,
            agg_fn="count",
            count_distinct=True,
            agg_col="k",
            distinct_text_profile="postgres_c",
        )
        return sub.rebuild_aggregate_cache(shape).values

    def topk(sub):
        shape = parse_sql(
            f"SELECT id, k FROM {table} ORDER BY k DESC, id ASC LIMIT 2",
            unique_key=("id",),
            topk_buffer=2,
            text_profile="postgres_c",
        ).shape
        cache = sub.rebuild_topk_cache(TopKCache(shape))
        assert not cache.is_invalidated
        return dict(cache.values)

    return {
        "max": extremum,
        "group-by": grouped,
        "fetch": fetch,
        "count-distinct": distinct,
        "topk": topk,
    }


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("path", sorted(_kelvin_paths("t")))
def test_a_column_only_python_folds_to_the_shapes_name_is_refused(backend, path):
    # The relation has no column k (KELVIN SIGN is another letter to both
    # engines): the SQL would read the literal 'k' (SQLite) or fail to bind.
    sub = _only_kelvin(backend)
    # Every column of an unseeded DuckDB table is unknown provenance (PR
    # #62), which is checked first; SQLite reaches the name refusal.
    reason = (
        "unknown_source_provenance" if backend == "duckdb" else "unverified_column_type"
    )
    try:
        assert _outcome(lambda: _kelvin_paths("t")[path](sub)) == ("refused", reason)
    finally:
        sub.close()


def _join_manager(sub):
    manager = JoinCacheManager(parse_join_sql(JOIN_SQL).shape)
    sub.rebuild_join_manager(manager)
    if manager.cache.uncacheable_reason is not None:
        raise SourceTypeRefused("refused", reason=manager.cache.uncacheable_reason)
    return dict(manager.cache.values)


def _pool(sub):
    shape = parse_join_sql(JOIN_SQL, name="p").shape
    pool = SharedJoinAuxPool([shape], tables={"orders": [], "customers": []})
    sub.rebuild_shared_join_pool(pool)
    return dict(pool.caches["p"].values)


_BOTH_PATHS = {
    **{name: call for name, call in _kelvin_paths("orders").items()},
    "join-manager": _join_manager,
    "pool": _pool,
    "oracle": lambda sub: sub.oracle_tables_provider(["orders"])(),
    "whole-row-fetch": lambda sub: sub.fetch_table_rows("orders"),
    "sql-join": lambda sub: {
        tier: count
        for tier, (_, _, count) in sub.query_group_state(
            parse_join_sql(JOIN_SQL).shape
        ).items()
    },
}


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("path", sorted(_BOTH_PATHS))
def test_k_beside_a_kelvin_sign_column_never_answers_from_the_other(backend, path):
    sub = _k_and_kelvin(backend)
    try:
        kind, value = _outcome(lambda: _BOTH_PATHS[path](sub))
    finally:
        sub.close()
    if kind == "refused":
        assert value == "unknown_source_provenance"
        return
    # Only the database's own answer: k holds c1, c1, c2.
    if path in ("join-manager", "pool"):
        assert value == _RIGHT_JOIN
    elif path == "sql-join":
        assert value == {"gold": 2, "silver": 1}
    else:
        pytest.fail(f"{path} answered over an ambiguous name: {value!r}")


@pytest.mark.parametrize("backend", BACKENDS)
def test_a_name_python_folds_differently_is_refused_where_it_arrives_unlowered(
    backend,
):
    # Shapes lower their names with str.lower when built; a caller's typed
    # columns arrive as given. "\u00c9" folds to "\u00e9" in Python only.
    sub = ColdRebuildSubstrate(backend=backend)
    try:
        sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal(1)}])
        call = lambda: sub.fetch_table_rows(  # noqa: E731
            "amounts", preserve_types=True, typed_columns={"\u00c9"}
        )
        assert _outcome(call) == ("refused", "unverified_column_type")
    finally:
        sub.close()


# --- F2. both spellings on both sides --------------------------------------


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("name", ["unit-price", "unit price"])
def test_whole_row_reads_refuse_a_typed_column_with_a_non_identifier_name(
    backend, name
):
    sub = ColdRebuildSubstrate(backend=backend)
    try:
        sub.conn.execute(f"CREATE TABLE t(k TEXT, {_quoted(name)} INTEGER)")
        sub.conn.execute("INSERT INTO t VALUES ('a', '20'), ('b', 1)")
        for call in (
            lambda: sub.fetch_table_rows("t"),
            lambda: sub.fetch_table_rows("t", preserve_types=True),
            lambda: sub.oracle_tables_provider(["t"])(),
        ):
            assert _outcome(call) == ("refused", "unknown_source_provenance")
    finally:
        sub.close()


# --- F3. the DuckDB NULL placeholder under its stored name ----------------


@duckdb_only
def test_duckdb_seeded_dashed_null_column_sums_as_main_does():
    sub = ColdRebuildSubstrate(backend="duckdb")
    try:
        sub.create_and_seed_table(
            "t", [{"id": 1, "unit-price": None}, {"id": 2, "unit-price": None}]
        )
        shape = QueryShape(relation="t", agg_fn="sum", agg_col="unit-price")
        assert sub.query_group_state(shape) == {(): (Decimal(0), 0, 2)}
        event = WriteEvent("t", new={"id": 3}, event_id="e1")
        decision, cache, rebuilt = sub.process_or_rebuild(
            shape, AggregateCache(shape), event
        )
        assert decision.kind != DecisionKind.UNSUPPORTED
        assert cache.uncacheable_reason is None
        sub.apply_write_event(
            WriteEvent("t", new={"id": 4, "unit-price": Decimal("1.5")}), pk_col="id"
        )
        assert sub.query_group_state(shape) == {(): (Decimal("1.5"), 1, 3)}
    finally:
        sub.close()


# --- F4. another spelling of a seeded column -------------------------------


def _distinct(column, relation="amounts"):
    return QueryShape(
        relation=relation, agg_fn="count", count_distinct=True, agg_col=column
    )


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize(
    "seeded_name, shape_name",
    [("unit_price", "unit-price"), ("unit-price", "unit_price")],
)
def test_another_spelling_of_a_seeded_column_is_refused_by_name(
    backend, seeded_name, shape_name
):
    def make():
        sub = ColdRebuildSubstrate(backend=backend)
        sub.create_and_seed_table("amounts", [{"id": 1, seeded_name: 7}])
        return sub

    paths = {
        "sum": lambda sub: sub.query_group_state(
            QueryShape(relation="amounts", agg_fn="sum", agg_col=shape_name)
        ),
        "max": lambda sub: sub.rebuild_extremum_cache(
            SortedMultisetExtremumCache(
                QueryShape(relation="amounts", agg_fn="max", agg_col=shape_name)
            )
        ).values,
        "count-distinct": lambda sub: sub.rebuild_aggregate_cache(
            _distinct(shape_name)
        ).values,
        "fetch": lambda sub: sub.fetch_table_rows(
            "amounts", preserve_types=True, typed_columns={shape_name}
        ),
    }
    for name, call in paths.items():
        sub = make()
        try:
            assert _outcome(lambda: call(sub)) == (
                "refused",
                "unverified_column_type",
            ), name
        finally:
            sub.close()
    sub = make()
    try:
        shape = _distinct(shape_name)
        event = WriteEvent("amounts", new={"id": 9}, event_id="e1")
        decision, cache, rebuilt = sub.process_or_rebuild(
            shape, AggregateCache(shape), event
        )
        assert decision.kind == DecisionKind.UNSUPPORTED
        assert cache.uncacheable_reason == "unverified_column_type"
    finally:
        sub.close()


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("kind", ["insert", "update"])
@pytest.mark.parametrize(
    "seeded_name, other_name",
    [("unit_price", "unit-price"), ("unit-price", "unit_price")],
)
def test_a_write_under_another_spelling_of_a_seeded_column_is_refused_by_name(
    backend, kind, seeded_name, other_name
):
    sub = ColdRebuildSubstrate(backend=backend)
    try:
        sub.create_and_seed_table("amounts", [{"id": 1, seeded_name: 7}])
        if kind == "insert":
            event = WriteEvent("amounts", new={"id": 2, other_name: 8})
        else:
            event = WriteEvent(
                "amounts",
                old={"id": 1, seeded_name: 7},
                new={"id": 1, other_name: 8},
            )
        with pytest.raises(SourceTypeRefused) as raised:
            sub.apply_write_event(event, pk_col="id")
        assert raised.value.reason == "unverified_column_type"
        # Nothing was written or recorded: the table still answers.
        assert sub.fetch_table_rows("amounts") == [{"id": 1, seeded_name: 7}]
        assert other_name not in sub._predicate_kinds.get("amounts", {})
        shape = QueryShape(relation="amounts", agg_fn="sum", agg_col=seeded_name)
        assert sub.query_group_state(shape) == {(): (Decimal(7), 1, 1)}
    finally:
        sub.close()


@pytest.mark.parametrize("backend", BACKENDS)
def test_a_seeded_dashed_column_is_read_under_its_own_name(backend):
    sub = ColdRebuildSubstrate(backend=backend)
    try:
        sub.create_and_seed_table(
            "t",
            [
                {"id": 1, "unit-price": Decimal("1.5")},
                {"id": 2, "unit-price": Decimal("2")},
                {"id": 3, "unit-price": Decimal("2")},
            ],
        )
        rows = sub.fetch_table_rows(
            "t", preserve_types=True, typed_columns={"unit-price"}
        )
        values = sorted(row["unit-price"] for row in rows)
        assert values == [Decimal("1.5"), Decimal(2), Decimal(2)]
        assert all(type(v) is Decimal for v in values)
        assert sub.rebuild_aggregate_cache(_distinct("unit-price", "t")).values == {
            (): Decimal(2)
        }
        shape = QueryShape(relation="t", agg_fn="sum", agg_col="unit-price")
        assert sub.query_group_state(shape) == {(): (Decimal("5.5"), 3, 3)}
    finally:
        sub.close()


# --- F5. a documented limit ------------------------------------------------


def test_blob_io_on_the_adapters_own_connection_is_a_documented_limit():
    # Documented limit (class docstring): incremental BLOB I/O
    # (``Connection.blobopen``) on the adapter's own connection writes below
    # SQL, moves no change counter and fires no trigger, so the change token
    # cannot see it and the content scan is skipped. It reaches only
    # same-length TEXT/BLOB overwrites; decimal columns are stored as
    # INTEGER/REAL, which blob I/O cannot open. This pins today's behaviour.
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "amounts", [{"id": 1, "amount": Decimal("0.5"), "tag": "a"}]
    )
    sub.conn.commit()
    shape = parse_sql("SELECT MAX(tag) FROM amounts", text_profile="postgres_c").shape
    assert sub.rebuild_extremum_cache(SortedMultisetExtremumCache(shape)).values == {
        "extremum": "a"
    }
    rowid = sub.conn.execute("SELECT rowid FROM amounts").fetchone()[0]
    if not hasattr(sqlite3.Connection, "blobopen"):
        # Python 3.10 has no incremental BLOB API. Pin that refusal boundary;
        # the actual BLOB-write assertions below run on Python 3.11+.
        with pytest.raises(AttributeError, match="blobopen"):
            sub.conn.blobopen("amounts", "tag", rowid)
        assert sub.conn.execute("SELECT tag FROM amounts").fetchone() == ("a",)
        return
    with sub.conn.blobopen("amounts", "tag", rowid) as blob:
        blob.write(b"z")
    sub.conn.commit()
    cache = sub.rebuild_extremum_cache(SortedMultisetExtremumCache(shape))
    assert cache.values == {"extremum": "z"}
    assert sub._unverified_tables == set()
    with pytest.raises(sqlite3.OperationalError):
        sub.conn.blobopen("amounts", "amount", rowid)
