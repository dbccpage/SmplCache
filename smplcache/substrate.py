# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
# SPDX-License-Identifier: LicenseRef-Anomalon-Proprietary
"""
Cold-Rebuild SQL Substrate Adapter for SmplCache (Milestone 4).

Executes grouped cold-miss rebuild queries (`SELECT <group_cols>, SUM(...), COUNT(...), COUNT(*) ...`)
against a SQLite (`sqlite3`) or DuckDB (`duckdb`) substrate and seeds
`AggregateCache.from_group_state()`, `SortedMultisetExtremumCache`, and `JoinCacheManager`
using bulk SQL for unfiltered statistics and exact source-row folds for filtered
row-local shapes and aggregate-local inputs.
"""

from __future__ import annotations

import bisect
import hashlib
from collections.abc import Iterator
import contextlib
import functools
from decimal import Decimal
import importlib
import json
import math
import re
import sqlite3
from typing import Any, Callable, Iterable, Literal, Mapping, Sequence, overload

from smplcache.predicates import predicate_sql
from smplcache.context import require_bound

from smplcache.debezium import (
    _NON_UNIQUE_DEFAULT_EVENT_IDS,
    is_lsn_at_or_below_watermark,
    parse_postgres_lsn,
)
from smplcache.join import (
    JoinCacheManager,
    MultiTableJoinShape,
    SharedJoinAuxPool,
    _float_shapes_refused,
    _mark_uncacheable,
)
from smplcache.normal_forms import SortedMultisetExtremumCache, _comparable_extremum_val
from smplcache.topk import TopKCache
from smplcache.smplcache import (
    AggregateCache,
    Decision,
    DecisionKind,
    QueryShape,
    WriteEvent,
    UNCACHEABLE_FLOAT_AGGREGATE,
    UNCACHEABLE_SOURCE_TYPE,
    SourceTypeRefused,
    _checked_group_atom,
    _normalize_group_atom,
    _decimal_add,
    FloatNotExact,
    _to_decimal,
    normalize_relation,
    process_event,
)

_duckdb_mod: Any = None
try:
    _duckdb_mod = importlib.import_module("duckdb")
    HAS_DUCKDB = True
except ImportError:
    HAS_DUCKDB = False


def _quote_ident(name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_]", "_", str(name).strip())
    if not cleaned:
        raise ValueError(f"Invalid SQL identifier: {name!r}")
    return f'"{cleaned.lower()}"'


_ASCII_FOLD = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")


def _fold_ident(name: Any) -> str:
    """``name`` folded as SQLite and DuckDB fold an identifier: ASCII only.

    Both engines treat ``K`` and KELVIN SIGN, ``É`` and ``é`` as different
    identifiers (tests/test_float_refusal_review6.py pins it); Python's
    ``str.lower`` would fold them together.
    """
    return str(name).translate(_ASCII_FOLD)


def _folds_alike(name: Any) -> bool:
    """Whether Python's ``str.lower`` folds ``name`` as the engines do."""
    return str(name).lower() == _fold_ident(name)


def _name_keys(name: Any) -> set[str]:
    """Every name the adapter may read ``name`` as: folded, lowered, stored."""
    return {_fold_ident(name), str(name).lower(), _stored_column_name(name)}


def _refuse_another_spelling(column: str, known: Iterable[str]) -> None:
    """Refuse a new column of a seeded table stored under a known column.

    ``unit_price`` beside the adapter's ``unit-price`` (both stored as
    ``unit_price``): no column can be added under it, and it is not the
    adapter's name for the stored one.
    """
    stored = _stored_column_name(column)
    if any(_stored_column_name(name) == stored for name in known):
        raise SourceTypeRefused(
            "Column is named by another spelling than the adapter's "
            "(unverified_column_type)",
            reason="unverified_column_type",
        )


# What the adapter writes for a finite Decimal (_db_bind_val: str(Decimal)):
# sign, digits, an optional fraction, an optional exponent as E, sign, digits.
_WRITTEN_DECIMAL = re.compile(r"-?[0-9]+(?:\.[0-9]+)?(?:E[+-][0-9]+)?")


def _stored_decimal(value: Any) -> Decimal:
    """A value read back from a column the adapter marked decimal, as Decimal.

    Only what the adapter's own writer stores, as the backend returns it: a
    Decimal (DuckDB), an int or a float (SQLite NUMERIC affinity, which the
    writer checked converts back exactly), or text spelled as ``str(Decimal)``
    spells a finite value. The column may since hold anything else (text the
    adapter wrote into it such as ``'1_000'``, ``' 1 '``, ``'1e5'``, ``'NaN'``,
    bytes, a boolean): that is refused by name (``invalid_evidence_type``),
    never a Decimal and never a ``decimal.InvalidOperation``.
    """
    kind = type(value)
    parsed: Decimal | None = None
    if kind is Decimal:
        parsed = value
    elif kind is int:
        parsed = Decimal(value)
    elif kind is float:
        parsed = Decimal(str(value)) if math.isfinite(value) else None
    elif kind is str and _WRITTEN_DECIMAL.fullmatch(value):
        parsed = Decimal(value)
    if parsed is None or not parsed.is_finite():
        raise SourceTypeRefused(
            "Value in a decimal column is not one the adapter writes "
            "(invalid_evidence_type)",
            reason="invalid_evidence_type",
        )
    return parsed


def _refuse_mixed_extremum(values: Iterable[tuple[Any, Any]]) -> None:
    """Refuse a MIN/MAX group holding both numbers and text.

    ``values``: (group key, value) pairs. SQL orders every number before
    every text; the exact fold cannot compare the two at all, so neither
    answer is certified. A float among them is refused as a float
    (float_not_exact), as the fold refuses it alone.
    """
    kinds: dict[Any, set[str]] = {}
    for group, value in values:
        if value is None:
            continue
        seen = kinds.setdefault(group, set())
        seen.add("text" if isinstance(value, str) else "number")
        if isinstance(value, float):
            seen.add("float")
    for seen in kinds.values():
        if {"text", "number"} <= seen:
            if "float" in seen:
                raise FloatNotExact("Boolean and float extremum values are unsupported")
            raise SourceTypeRefused(
                "Numbers and text in one MIN/MAX group (incompatible_source_types)",
                reason="incompatible_source_types",
            )


def _stored_column_name(name: Any) -> str:
    """The column ``name`` reads in the adapter's SQL (``_quote_ident``)."""
    try:
        return _quote_ident(name)[1:-1]
    except ValueError:
        return _fold_ident(name)


def _format_sql_literal(val: Any) -> str:
    if val is None:
        return "NULL"
    if isinstance(val, bool):
        return "1" if val else "0"
    if isinstance(val, (int, Decimal)):
        return str(val)
    if isinstance(val, float):
        return repr(val)
    escaped = str(val).replace("'", "''")
    return f"'{escaped}'"


def _db_bind_val(val: Any) -> Any:
    if isinstance(val, Decimal):
        if val == 0 and val.is_signed():
            val = abs(val)
        return str(val)
    return val


def _sqlite_affinity(declared: str) -> str:
    """SQLite's column affinity for a declared type (its documented rules)."""
    upper = declared.upper()
    if "INT" in upper:
        return "integer"
    if any(t in upper for t in ("CHAR", "CLOB", "TEXT")):
        return "text"
    if "BLOB" in upper or not upper.strip():
        return "none"
    if any(t in upper for t in ("REAL", "FLOA", "DOUB")):
        return "real"
    return "numeric"


def _numeric_looking(text: str) -> bool:
    """Whether SQLite could have produced ``text`` from a number.

    Generous on purpose: anything Decimal or float parses (``'1'``,
    ``'1.0'``, ``'1e5'``, ``'Inf'``, ``' 2 '``) counts. This is deliberately
    wider than SQLite's own numeric parsing (``'nan'``, ``'+5'``,
    ``'1_000'`` count too): over-refusal is safe, under-refusal is not.
    """
    candidate = text.strip()
    try:
        Decimal(candidate)
        return True
    except Exception:
        pass
    try:
        float(candidate)
        return True
    except ValueError:
        return False


def _sqlite_extremum_cmp(s1: str, s2: str) -> int:
    try:
        d1 = Decimal(s1)
        d2 = Decimal(s2)
        if d1.is_finite() and d2.is_finite():
            return -1 if d1 < d2 else (1 if d1 > d2 else 0)
    except Exception:
        pass
    return -1 if s1 < s2 else (1 if s1 > s2 else 0)


# Returned by SMPL_STRICT_SUM when a REAL value was summed, and by
# SMPL_FLOAT_SUM for any value of a float-tainted column. SQLite's own SUM of
# REAL is an order-dependent binary sum; Decimal(str(x)) would show a decimal
# total the engine never computed, so the caller refuses it as float_not_exact.
_FLOAT_SUM_REFUSED = "smplcache:float_not_exact"
# Returned by SMPL_STRICT_SUM for a TEXT or BLOB value. SQLite's SUM parses
# numeric text into a binary float; the exact fold refuses non-numeric
# evidence, so the cold path refuses it the same way.
_TEXT_SUM_REFUSED = "smplcache:invalid_evidence_type"


_FINGERPRINT_MODULUS = 1 << 128

# SQLite: the adapter's per-table write counters. Triggers on each table the
# adapter seeds count every row inserted, updated or deleted, by anyone.
_AUDIT_TABLE = "_smpl_write_audit"
# Per table: ``n`` counts every row write (the triggers); ``seen`` is the
# count the adapter last left it at (its own write, in the same
# transaction), or -1 once the adapter found the table written behind it.
# ``definition``, ``meta`` and ``fingerprint`` are what the adapter knew of
# the table then, so that a new substrate on the same file can adopt it.
_AUDIT_COLUMNS = (
    "(tbl TEXT PRIMARY KEY, n INTEGER NOT NULL, seen INTEGER, "
    "version INTEGER, definition TEXT, meta TEXT, fingerprint TEXT)"
)
_AUDIT_VERSION = 2
_AUDIT_OPS = ("insert", "update", "delete")
_AUDIT_MAIN = f'main."{_AUDIT_TABLE}"'
_AUDIT_PAIR_SQL = f"SELECT n, seen FROM {_AUDIT_MAIN} WHERE tbl = ?"
# Pending operations kept per table besides the oldest (see _remember_pending).
_PENDING_KEEP = 32
# A COLLATE clause and the collation it names (quoted or not).
_COLLATE_RE = re.compile(
    r"\bCOLLATE\s*(\"(?:[^\"]|\"\")*\"|'(?:[^']|'')*'|\[[^\]]*\]|`[^`]*`|\w+)?",
    re.IGNORECASE,
)


# The counter key at the end of an audit trigger's statement.
_AUDIT_KEY_RE = re.compile(r"WHERE tbl = '((?:[^']|'')*)'; END$")


def _quote_schema(name: str) -> str:
    """A schema name as SQL, exactly (attached names are the caller's)."""
    return '"' + str(name).replace('"', '""') + '"'


def _non_binary_collation(sql: str | None) -> bool:
    """Whether DDL names a collation other than BINARY (over-approximated)."""
    for match in _COLLATE_RE.finditer(sql or ""):
        name = match.group(1)
        if not name:
            return True
        if name[0] in "\"'[`":
            name = name[1:-1]
        if name.upper() != "BINARY":
            return True
    return False


@functools.lru_cache(maxsize=1)
def _audit_ddl_stored() -> str:
    """The audit table's DDL as this SQLite library records it."""
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute(
            f"CREATE TABLE IF NOT EXISTS main.{_quote_ident(_AUDIT_TABLE)} "
            f"{_AUDIT_COLUMNS}"
        )
        return str(conn.execute("SELECT sql FROM sqlite_master").fetchone()[0])
    finally:
        conn.close()


# What an audit trigger sets. Version 2 also sets ``version``, so that its
# triggers differ from the previous release's (which set ``n`` only): a table
# that release seeded or reseeded never passes as this version's.
_AUDIT_SET = f"n = n + 1, version = {_AUDIT_VERSION}"
_PREVIOUS_AUDIT_SET = "n = n + 1"
_AUDIT_TRIGGER_PREFIX = "_smpl_audit_"


def _audit_trigger_stored(op: str, rel: str, *, set_clause: str = _AUDIT_SET) -> str:
    """``rel``'s audit trigger for ``op`` as SQLite stores its text.

    Built by formatting, never by asking SQLite: SQLite keeps the statement
    as written, less the ``main.`` qualifier of the trigger's name (the
    tests compare this with what SQLite stores). ``set_clause`` gives the
    previous release's form.
    """
    return _audit_trigger_text(
        _quote_ident(f"{_AUDIT_TRIGGER_PREFIX}{op}_{rel}"),
        op.upper(),
        _quote_ident(rel),
        _format_sql_literal(rel),
        set_clause,
    )


def _audit_trigger_text(name: str, op: str, table: str, key: str, sets: str) -> str:
    """The text of an audit trigger, from its already quoted parts."""
    return (
        f"CREATE TRIGGER {name} AFTER {op} ON {table} BEGIN UPDATE "
        f"{_quote_ident(_AUDIT_TABLE)} SET {sets} WHERE tbl = {key}; END"
    )


def _audit_trigger_ddl(op: str, rel: str) -> str:
    """The statement that creates ``rel``'s audit trigger for ``op``."""
    # A trigger of main resolves the unqualified name in main.
    stored = _audit_trigger_stored(op, rel)
    return "CREATE TRIGGER main." + stored[len("CREATE TRIGGER ") :]


def _audit_trigger_op(name: str) -> str | None:
    """The operation an audit trigger's name says it counts."""
    start = len(_AUDIT_TRIGGER_PREFIX)
    op = name[start : start + 6]
    if (
        name.startswith(_AUDIT_TRIGGER_PREFIX)
        and op in _AUDIT_OPS
        and name[start + 6 : start + 7] == "_"
    ):
        return op
    return None


def _own_trigger_sql(name: str, sql: Any, *, set_clause: str = _AUDIT_SET) -> bool:
    """Whether a trigger of main is exactly one the adapter creates.

    The operation is read from its name and the table from its counter key;
    the whole stored statement, name included, must then be the formatted
    one: one comparison per trigger.
    """
    op = _audit_trigger_op(name)
    key = _AUDIT_KEY_RE.search(str(sql or ""))
    if op is None or key is None:
        return False
    rel = key.group(1).replace("''", "'")
    try:
        return bool(sql == _audit_trigger_stored(op, rel, set_clause=set_clause))
    except Exception:
        return False


def _own_trigger_filter() -> str:
    """SQL that is 1 for an adapter audit trigger whose table name needs no
    quoting, formatted as _audit_trigger_stored formats it. Those are matched
    inside SQLite; every other trigger is fetched and left to
    _own_trigger_sql (exact, in Python). This only saves fetching rows.
    """
    start = len(_AUDIT_TRIGGER_PREFIX)
    rel = f"substr(name, {start + 8})"
    text = _audit_trigger_text('"%s"', "%s", '"%s"', "'%s'", _AUDIT_SET)
    text = text.replace("'", "''")
    return (
        f"(type = 'trigger' AND substr(name, 1, {start}) = '{_AUDIT_TRIGGER_PREFIX}' "
        f"AND substr(name, {start + 7}, 1) = '_' "
        f"AND {rel} NOT GLOB '*[^a-z0-9_]*' "
        # printf, not format: SQLite has printf() since 3.8.3 and format()
        # only since 3.38, and this module also runs on older libraries.
        f"AND sql = printf('{text}', name, upper(substr(name, {start + 1}, 6)), "
        f"{rel}, {rel}))"
    )


_OWN_TRIGGER_FILTER = _own_trigger_filter()


# Per-table adapter bookkeeping. It describes what the database holds, so it
# is restored whenever the database work it was changed for is rolled back.
_TABLE_STATE = (
    "_table_columns",
    "_predicate_kinds",
    "_table_decimal_cols",
    "_table_float_cols",
    "_table_untyped_null_cols",
    "_table_col_types",
    "_table_pk_cols",
    "_table_fingerprints",
    "_fingerprint_columns",
    "_verified_tokens",
    "_audit_expected",
    "_audit_seen",
    "_durable_record",
)


_MISSING = object()


@functools.lru_cache(maxsize=64)
def _seal_sql(
    seen: str, fingerprint: bool, definition: bool, meta: bool, returning: bool
) -> str | None:
    """The audit row update of _seal_tables, for the parts it records."""
    sets = [f"seen = {seen}"] if seen else []
    if fingerprint:
        sets.append("fingerprint = ?")
    if definition:
        sets.append("definition = ?")
    if meta:
        sets.append("meta = ?")
    if not sets:
        return None
    tail = " RETURNING n, seen" if returning else ""
    return f"UPDATE {_AUDIT_MAIN} SET {', '.join(sets)} WHERE tbl = ?{tail}"


# What a new substrate needs to certify an adopted table as its seeder did.
_META_STATE = (
    "_table_columns",
    "_predicate_kinds",
    "_table_decimal_cols",
    "_table_float_cols",
    "_table_untyped_null_cols",
    "_table_col_types",
    "_table_pk_cols",
)


def _meta_json(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): _meta_json(item) for key, item in value.items()}
    if isinstance(value, (set, frozenset)):
        return {"set": sorted(str(item) for item in value)}
    if isinstance(value, tuple):
        return {"tuple": [_meta_json(item) for item in value]}
    return value


def _meta_value(value: Any) -> Any:
    if isinstance(value, dict):
        if set(value) == {"set"}:
            return set(value["set"])
        if set(value) == {"tuple"}:
            return tuple(_meta_value(item) for item in value["tuple"])
        return {key: _meta_value(item) for key, item in value.items()}
    return value


def _copy_state(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _copy_state(item) for key, item in value.items()}
    if isinstance(value, set):
        return set(value)
    return value


def _refuse_numeric_text(value: Any) -> None:
    """Refuse numeric text as a cold MIN/MAX value outside a decimal column.

    The exact fold reads ``'10'`` as the number 10, but SQL compares a text
    column's values as text, where ``'9' > '10'``. The two answers differ, so
    neither is certified.
    """
    if isinstance(value, str) and isinstance(_comparable_extremum_val(value), Decimal):
        raise SourceTypeRefused(
            "Numeric text MIN/MAX evidence is unsupported (invalid_evidence_type)"
        )


def _uncacheable(decision: Decision, refused: SourceTypeRefused) -> Decision:
    """The explicit outcome of a cold rebuild that refused source evidence."""
    outcome = (
        UNCACHEABLE_FLOAT_AGGREGATE
        if isinstance(refused, FloatNotExact)
        else UNCACHEABLE_SOURCE_TYPE
    )
    return Decision.unsupported(outcome, decision.certificate)


def _pool_refusal(refused: Mapping[str, SourceTypeRefused]) -> SourceTypeRefused:
    """The one exception for a pool rebuild that refused ``refused`` shapes.

    It depends only on which shapes were refused and why, never on the order
    the pool lists them in. Any float refusal makes it a ``FloatNotExact``
    naming the float shapes (as the pool's own float refusal does), so a
    caller that treats float refusals as an outcome sees one whenever one
    happened; the other shapes are listed with their reasons.
    """
    floats = [n for n in sorted(refused) if isinstance(refused[n], FloatNotExact)]
    others = {n: refused[n].reason for n in sorted(refused) if n not in floats}
    if floats:
        error = _float_shapes_refused(floats)
        if others:
            error = FloatNotExact(f"{error}; also refused: {others}")
        return error
    if len(others) == 1:
        return next(iter(refused.values()))
    first = min(others)
    return SourceTypeRefused(
        f"Source evidence is refused for {others}", reason=others[first]
    )


class _SqliteDecimalSum:
    """Custom SQLite aggregate function accumulating exact `Decimal` sums without IEEE-754 float drift."""

    def __init__(self) -> None:
        self.total = Decimal(0)
        self.has_value = False
        self.float_seen = False
        self.text_seen = False

    def step(self, value: Any) -> None:
        if value is not None:
            d = Decimal(str(value))
            if d == 0 and d.is_signed():
                d = abs(d)
            self.total = _decimal_add(self.total, d)
            if self.total == 0 and self.total.is_signed():
                self.total = abs(self.total)
            self.has_value = True

    def finalize(self) -> str | None:
        if self.float_seen:
            return _FLOAT_SUM_REFUSED
        if self.text_seen:
            return _TEXT_SUM_REFUSED
        return str(self.total) if self.has_value else None


class _SqliteStrictSum(_SqliteDecimalSum):
    """SUM for columns not declared decimal: it admits INTEGER values only.

    Declared decimal columns may come back from SQLite's NUMERIC affinity as
    REAL or TEXT; every such value was verified to round-trip exactly, and a
    column loses that declaration the moment a float enters it, so they keep
    the decimal sum. In any other column a REAL is a genuine float (refused as
    float_not_exact) and TEXT or BLOB is not numeric evidence (refused as
    invalid_evidence_type), matching the exact fold rather than SQLite's
    float parse of numeric text.
    """

    def step(self, value: Any) -> None:
        if isinstance(value, float):
            self.float_seen = True
            return
        if isinstance(value, (str, bytes)):
            self.text_seen = True
            return
        super().step(value)


class _SqliteFloatSum(_SqliteDecimalSum):
    """SUM for a column that has held a float: every value is refused.

    SQLite's INTEGER affinity stores an integral float such as ``2.0`` as the
    integer ``2``, so a per-value type check cannot see it. The column's float
    taint is sticky (as on DuckDB, where the column becomes DOUBLE), so any
    non-NULL value refuses the sum as float_not_exact.
    """

    def step(self, value: Any) -> None:
        if value is not None:
            self.float_seen = True


class ColdRebuildSubstrate:
    """
    SQL substrate adapter (supporting built-in `sqlite3` and optional `duckdb`)
    that executes grouped cold-miss rebuild queries and seeds `AggregateCache.from_group_state()`,
    `SortedMultisetExtremumCache`, and `JoinCacheManager`.

    Not thread-safe: use one substrate, and its connection, from one thread
    at a time. Concurrent use fails closed (a table refused) or loses a write
    that shared a transaction another thread rolled back.

    What a write behind the adapter is detected by, per backend:

    - SQLite: each table the adapter seeds has write audit triggers that
      count every row inserted, updated or deleted, by any connection, in
      ``_smpl_write_audit``. A count the adapter did not make refuses the
      table, even when the stored rows are unchanged (``SET amount = 1.0``
      over integer 1). The definition (DDL, columns, the table's triggers)
      and a content fingerprint are compared too. The counter is always
      read from ``main``. Every seeded table is refused when the audit
      table's definition is not the adapter's, when any trigger or view in
      any schema other than the adapter's own audit triggers (byte for
      byte) names the audit table, or when an object outside ``main`` is
      named like the audit table or an audit trigger. Version-2 audit
      triggers also set ``version``, so they differ from the previous
      release's: a table that release seeded or reseeded is refused, and
      the next seed removes that release's triggers.
    - SQLite: at the end of each adapter write, in that write's own
      transaction, the table's audit row records ``seen = n`` (the counter
      as the adapter leaves it), with the table's definition, the adapter's
      metadata and the content fingerprint. A caller rollback reverts them
      with the write; a foreign write, a replay of a rolled-back adapter
      write included, moves only ``n``, so it is never taken for the
      adapter's. A table found written behind the adapter gets ``seen =
      -1``. Whatever moved the adapter's metadata since the last record (a
      write on an in-memory database, whose record is skipped, or a read),
      the next record writes it: a row's metadata always describes the
      content its fingerprint describes.
    - SQLite, across a restart: a new substrate on the same file adopts a
      table at its first read or write when its audit row is this
      version's, ``n == seen``, the audit objects are intact and the
      table's definition (DDL, columns, audit triggers) is the recorded
      one, and then (once per table per process, at its first use, never
      at open) when its stored rows match the recorded content
      fingerprint. Only then are its recorded metadata and fingerprint
      taken over. Anything else stays unseeded and is refused until
      reseeded; an
      audit table of an older version is replaced by the next seed (the
      tables it counted are refused until reseeded). Two substrates
      writing the same file refuse each other's tables after each other's
      writes (and so does a later reopen) until reseeded.
    - DuckDB: no triggers and no change counter, and nothing survives a
      restart (a reopened file's tables are unseeded). Drift in stored
      content or DDL is detected; a foreign write whose stored result is
      identical is not. The adapter must be the only writer of its DuckDB
      tables.
    - A table the adapter did not seed (and, on SQLite, cannot adopt as
      above) is never adopted. Typed cold reads
      of it refuse (``unknown_source_provenance``) when a column they read
      may not hold what was written: every DuckDB column; on SQLite, a view,
      a generated column, INTEGER, REAL or NUMERIC affinity, any column of
      a table whose DDL names a collation other than BINARY, and TEXT
      affinity holding numeric-looking text (deliberately wider than
      SQLite's own numeric parsing). Untyped, BLOB and STRICT ``ANY``
      SQLite columns keep values as written and are checked value by value.
      The name is resolved as SQLite does (temp, main, then attached
      schemas in attach order), and every check reads that relation. A
      bare ``COUNT(*)`` is answered.

    Known limits:

    - In a running substrate, a writer that deliberately manipulates the
      adapter's audit objects and leaves the stored rows looking the same
      is not detected: one that rewrites a counter or ``seen`` directly
      after its own write, drops an audit trigger, writes and recreates the
      identical trigger, or disables triggers on its connection
      (``SQLITE_DBCONFIG_ENABLE_TRIGGER``), for a write whose stored result
      is identical (``SET amount = 100.0`` over integer 100). A write that
      changes stored rows is seen by the content fingerprint. (A trigger or
      view that names the audit table is detected.)
    - After a restart the same holds: a write made while no substrate had
      the file open is detected by its counter or, when it moved none
      (triggers disabled, a column dropped and re-added, a write below
      SQL), by the adoption scan, unless its stored result is identical
      and the writer also set ``seen = n`` itself. A writer that also
      rewrites the recorded fingerprint and metadata to match its rows
      is not detected.
    - The content fingerprint hashes every stored column value with its
      storage class (``1``, ``1.0``, ``'1'`` and ``b'1'`` differ), summed
      over rows: it does not see a change of rowids alone, or rows whose
      values are exchanged between rowids. Neither changes an answer.
    - DuckDB cold reads inside a transaction the caller opened with BEGIN
      fail (DuckDB aborts the transaction on the adapter's own BEGIN).
    - Inside one caller transaction, the adapter keeps what it knew before
      the transaction and before each of its last 32 operations there. A
      rollback to a point older than those refuses the tables it touched
      until they are reseeded.
    - Incremental BLOB I/O (``sqlite3_blob_write``, ``Connection.blobopen``)
      on the adapter's own connection is a write below SQL: it moves no
      change token, so a same-length TEXT/BLOB overwrite is not detected
      in a running substrate.

    The adapter certifies what its unqualified SQL resolves to on this
    connection, and detects a table, view or temporary object put in a
    table's place. It trusts the connection's own function and collation
    registry: a function, macro or collation registered under a built-in
    name or one the adapter registers (``create_function("typeof", ...)``,
    ``create_collation("BINARY", ...)``, ``SMPL_DEC_SUM``, a DuckDB
    ``CREATE MACRO`` named like a built-in) and Python-level connection
    settings (``text_factory``, converters) are not detected.
    """

    def __init__(
        self,
        connection: Any | None = None,
        *,
        backend: Literal["sqlite", "duckdb"] = "sqlite",
        database: str = ":memory:",
    ) -> None:
        self.backend = backend
        if connection is not None:
            self.conn = connection
            self._owns_conn = False
        elif backend == "sqlite":
            self.conn = sqlite3.connect(database)
            self._owns_conn = True
        elif backend == "duckdb":
            if not HAS_DUCKDB or _duckdb_mod is None:
                raise RuntimeError(
                    "duckdb is not installed in this Python environment."
                )
            self.conn = _duckdb_mod.connect(database)
            self._owns_conn = True
        else:
            raise ValueError(f"Unsupported substrate backend: {backend!r}")

        if self.backend == "sqlite" and hasattr(self.conn, "create_aggregate"):
            self.conn.create_aggregate("SMPL_DEC_SUM", 1, _SqliteDecimalSum)
            self.conn.create_aggregate("SMPL_STRICT_SUM", 1, _SqliteStrictSum)
            self.conn.create_aggregate("SMPL_FLOAT_SUM", 1, _SqliteFloatSum)
        if self.backend == "sqlite" and hasattr(self.conn, "create_collation"):
            self.conn.create_collation("SMPL_EXTREMUM_CMP", _sqlite_extremum_cmp)

        self._table_columns: dict[str, tuple[str, ...]] = {}
        self._predicate_kinds: dict[str, dict[str, set[str]]] = {}
        self._table_decimal_cols: dict[str, set[str]] = {}
        # Columns that have ever held a float. Sticky: once a float is stored,
        # NUMERIC/DECIMAL storage can no longer tell it from an exact value,
        # so the column never regains exact-decimal aggregate eligibility.
        self._table_float_cols: dict[str, set[str]] = {}
        # Exactness is certified only for writes the adapter observed: its
        # per-column source kinds are the provenance, not SQLite's storage
        # affinity (which turns "2" into 2 and a verified 0.1 into REAL).
        # The adapter owns the substrate's writes, and keeps a content
        # fingerprint of every table it seeds: its definition, the row count
        # and an order-independent sum of row hashes (SQLite: BLAKE2b-128 of
        # each row's repr, summed mod 2^128, xor slot 0; DuckDB: hash() of
        # each row, summed as HUGEINT, and their bit_xor). Each adapter write moves the fingerprint by exactly the
        # rows it stored, inside the write's own transaction, so it is always
        # what the table must hold if only the adapter wrote it.
        #
        # A content hash shows drift in stored values, not the types that
        # were written; on SQLite the write audit counter (below) is what
        # proves no row was written behind the adapter.
        #
        # A cold read recomputes the fingerprint of the tables it reads, once
        # per operation and inside the read snapshot. A table that differs was
        # written behind the adapter: its stored values no longer prove their
        # source types (INTEGER affinity turns ``1.0`` and ``'20'`` into
        # integers, DECIMAL casts a DOUBLE, a REAL may sit among decimals), so
        # no cold answer reading a column of it is certified until it is
        # reseeded. Other tables are unaffected.
        self._table_fingerprints: dict[str, tuple[Any, ...]] = {}
        self._fingerprint_columns: dict[str, tuple[str, ...]] = {}
        self._unverified_tables: set[str] = set()
        # SQLite can tell cheaply that nothing was written behind the adapter:
        # ``total_changes`` (this connection), ``PRAGMA data_version`` (other
        # connections) and ``PRAGMA main.schema_version`` and
        # ``temp.schema_version`` (DDL, including a temporary object that
        # shadows a table), less the adapter's own share of the first and
        # the main schema counter. A table whose last comparison saw
        # the same token is not rescanned. DuckDB has no such counters, so
        # there every cold read compares the tables it reads.
        #
        # The token is per database, not per table: SQLite keeps no per-table
        # change counter, so a write by anyone else to any table makes the
        # next cold read of each table rescan it once (a Python hash per
        # row). A connection that hides one of the counters has no token and
        # is compared on every read.
        self._own_changes: int = 0
        self._own_schema_changes: int = 0
        self._verified_tokens: dict[str, Any] = {}
        # SQLite: the write counter each seeded table should show. A row
        # write by anyone but the adapter moves it, even one that leaves the
        # stored value as it was (``SET amount = 1.0`` over integer 1).
        self._audit_expected: dict[str, int | None] = {}
        # SQLite: the ``seen`` each seeded table's audit row should show (the
        # adapter sets it to the counter at the end of each of its writes,
        # inside that write's transaction, so a rollback reverts it and a
        # foreign write, replayed or not, moves only the counter).
        self._audit_seen: dict[str, int | None] = {}
        # Per table: the definition and metadata its audit row holds, as far
        # as the adapter wrote them (None: not written). Restored with the
        # rest on a rollback, so it always says what the row holds.
        self._durable_record: dict[str, tuple[Any, dict[str, Any]]] = {}
        # Per table: the audit row an adoption scan found not to match, so
        # the same row is not scanned again in this process.
        self._adoption_refused: dict[str, tuple[Any, ...]] = {}
        # Tables an operation changed inside a transaction the caller owns
        # and may still roll back: per operation, what the adapter knew
        # before, its signature after, and whether it was a write.
        self._pending_reads: dict[
            str,
            list[tuple[tuple[dict[str, Any], bool], tuple[Any, Any, Any], bool]],
        ] = {}
        self._snapshot_depth: int = 0
        # 1 while a caller's consistent_snapshot() block is the outermost
        # snapshot: the caller's own statements can run between two adapter
        # reads there, so what one read checked is never reused by the next.
        self._snapshot_base: int = 0
        # Tables audited, and column listings read (SQLite, by schema or None
        # for the unqualified name, and relation), in the current adapter read.
        self._snapshot_checked: set[str] = set()
        self._snapshot_xinfo: dict[tuple[str | None, str], list[tuple[Any, ...]]] = {}
        # Tables whose bookkeeping a cold read changed (it may add a column),
        # as they were before: restored if the read's snapshot rolls back.
        self._snapshot_saved: dict[str, tuple[dict[str, Any], bool]] = {}
        # Tables an operation recorded as written behind the adapter.
        self._taints_recorded: set[str] = set()
        self._write_depth: int = 0
        self._fresh_audit: dict[str, tuple[int | None, int | None]] = {}
        self._main_file: bool | None = None
        self._ddl_dirty: set[str] = set()
        self._table_untyped_null_cols: dict[str, set[str]] = {}
        self._table_col_types: dict[str, dict[str, str]] = {}
        self._table_pk_cols: dict[str, str] = {}
        self._watermarks_initialized: bool = False
        self._applied_event_ids: set[str] = set()
        self._current_batch_lsn: str | None = None
        self.cold_rebuild_count: int = 0

    def _data_version(self) -> int | None:
        if self.backend != "sqlite":
            return None
        try:
            row = self.conn.execute("PRAGMA data_version").fetchone()
        except Exception:
            return None
        return int(row[0]) if row else None

    def _schema_version(self, schema: str = "main") -> int | None:
        if self.backend != "sqlite":
            return None
        try:
            row = self.conn.execute(f"PRAGMA {schema}.schema_version").fetchone()
        except Exception:
            return None
        return int(row[0]) if row else None

    def _change_token(self) -> Any:
        """Changes when anything but the adapter wrote (SQLite); None elsewhere."""
        if self.backend != "sqlite":
            return None
        changes = getattr(self.conn, "total_changes", None)
        schema = self._schema_version()
        data = self._data_version()
        # Temporary objects have their own schema counter, and shadow main's:
        # the adapter creates none, so every change of it is someone else's.
        temp_schema = self._schema_version("temp")
        if changes is None or schema is None or data is None or temp_schema is None:
            # A connection that hides a counter proves nothing: always compare.
            return None
        return (
            int(changes) - self._own_changes,
            data,
            schema - self._own_schema_changes,
            temp_schema,
        )

    @staticmethod
    def _row_hash(row: Sequence[Any]) -> int:
        # repr keeps the storage class apart: 1, 1.0, '1' and b'1' differ.
        return int.from_bytes(
            hashlib.blake2b(repr(tuple(row)).encode(), digest_size=16).digest(), "big"
        )

    def _hash_sql(self, rel: str) -> str:
        """DuckDB expression hashing one stored row of ``rel``."""
        columns = ", ".join(_quote_ident(c) for c in self._fingerprint_columns[rel])
        return f"hash({columns})"

    def _table_definition(self, rel: str) -> tuple[Any, ...] | None:
        """What ``rel`` is, as the adapter's unqualified SQL resolves it.

        The full DDL text is part of it: collations, constraints and foreign
        keys change what SQL answers over the same stored rows. None when the
        name does not resolve to a table the adapter can certify: no such
        table, a view in its place, or (DuckDB) a default collation under
        which text does not compare byte for byte.
        """
        if self.backend == "duckdb":
            # A temporary table or view shadows the current schema's; a
            # same-named object in any other schema or database is a
            # different one.
            scope = (
                "(temporary OR (database_name = current_database() "
                "AND schema_name = current_schema()))"
            )
            found = self.conn.execute(
                "SELECT database_name, schema_name, table_oid, sql, "
                "false AS is_view, temporary, "
                "current_setting('default_collation') "
                f"FROM duckdb_tables() WHERE table_name = ? AND {scope} "
                "UNION ALL "
                "SELECT database_name, schema_name, view_oid, sql, "
                "true AS is_view, temporary, "
                "current_setting('default_collation') "
                f"FROM duckdb_views() WHERE view_name = ? AND {scope} "
                "ORDER BY temporary DESC LIMIT 1",
                (rel, rel),
            ).fetchone()
            if found is None or found[4] or found[6]:
                return None
            table = found[:4]
            columns = self.conn.execute(
                "SELECT column_name, data_type FROM duckdb_columns() "
                "WHERE database_name = ? AND schema_name = ? AND table_oid = ? "
                "ORDER BY column_index",
                tuple(table[:3]),
            ).fetchall()
            return (tuple(table), *(tuple(row) for row in columns))
        # Tables and views share a namespace (triggers and indexes have their
        # own); a temporary one shadows main's, and main shadows attached
        # databases.
        master = self.conn.execute(
            "SELECT type, sql, 0 AS place FROM sqlite_temp_master "
            "WHERE name = ?1 COLLATE NOCASE AND type IN ('table', 'view') "
            "UNION ALL "
            "SELECT type, sql, 1 AS place FROM sqlite_master "
            "WHERE name = ?1 COLLATE NOCASE AND type IN ('table', 'view') "
            "ORDER BY place LIMIT 1",
            (rel,),
        ).fetchone()
        if master is None or master[0] != "table":
            return None
        info = self.conn.execute(f"PRAGMA table_info({_quote_ident(rel)})").fetchall()
        # The triggers on the table too: a write audit trigger dropped or
        # replaced, or a table recreated without them, is a different table;
        # a foreign trigger rewrites values inside the adapter's own writes.
        # An index is not part of it: it stores no values, and the adapter
        # writes seeded tables with plain INSERT, UPDATE and DELETE (no
        # REPLACE or upsert), so a UNIQUE one can only make a write fail.
        triggers = self.conn.execute(
            "SELECT name, sql FROM sqlite_temp_master "
            "WHERE type = 'trigger' AND tbl_name = ?1 COLLATE NOCASE "
            "UNION ALL "
            "SELECT name, sql FROM sqlite_master "
            "WHERE type = 'trigger' AND tbl_name = ?1 COLLATE NOCASE "
            "ORDER BY 1, 2",
            (rel,),
        ).fetchall()
        return (
            tuple(master),
            *(tuple(row) for row in info),
            ("triggers", *(tuple(row) for row in triggers)),
        )

    def _resolved_definition(self, rel: str) -> tuple[Any, ...]:
        """What ``rel`` resolves to and the triggers on it, in one statement.

        The head and the triggers entry of ``_table_definition`` (SQLite):
        the object the name resolves to (temp before main), its stored SQL,
        and every trigger on the name. Each catalog is scanned once (it has
        no index, so the cost grows with the schema), for the head and the
        triggers together: a table's or a view's ``tbl_name`` is its name.
        """
        rows = self.conn.execute(
            "SELECT 0 AS place, type, name, sql FROM sqlite_temp_master "
            "WHERE tbl_name = ?1 COLLATE NOCASE "
            "AND type IN ('table', 'view', 'trigger') "
            "UNION ALL "
            "SELECT 1, type, name, sql FROM sqlite_master "
            "WHERE tbl_name = ?1 COLLATE NOCASE "
            "AND type IN ('table', 'view', 'trigger')",
            (rel,),
        ).fetchall()
        heads = sorted(
            (row[0], index, row[1], row[3])
            for index, row in enumerate(rows)
            if row[1] != "trigger"
        )
        head = (heads[0][2], heads[0][3], heads[0][0]) if heads else None
        triggers = tuple(
            sorted((row[2], row[3]) for row in rows if row[1] == "trigger")
        )
        return (head, ("triggers", *triggers))

    def _audit_count(self, rel: str) -> int | None:
        """The write counter of ``rel`` as stored now (None: no counter).

        Always main's: a temporary object of that name must not stand in.
        """
        try:
            row = self.conn.execute(
                f"SELECT n FROM {_AUDIT_MAIN} WHERE tbl = ?",
                (rel,),
            ).fetchone()
        except Exception:
            return None
        return int(row[0]) if row and row[0] is not None else None

    def _audit_pair(self, rel: str) -> tuple[int | None, int | None]:
        """``rel``'s write counter and ``seen``, as stored now.

        One statement; None for a row or value that is not there.
        """
        try:
            row = self.conn.execute(_AUDIT_PAIR_SQL, (rel,)).fetchone()
        except Exception:
            return (None, None)
        if row is None:
            return (None, None)
        return (
            None if row[0] is None else int(row[0]),
            None if row[1] is None else int(row[1]),
        )

    def _install_write_audit(self, rel: str) -> None:
        """Count every row write to ``rel`` (SQLite), from now on.

        Called after the seed rows are stored, in the seeding transaction:
        they are the baseline, not writes to count.
        """
        audit = _AUDIT_MAIN
        stored = self.conn.execute(
            "SELECT sql FROM main.sqlite_master "
            "WHERE type = 'table' AND name = ?1 COLLATE NOCASE",
            (_AUDIT_TABLE,),
        ).fetchone()
        if stored is not None and stored[0] != _audit_ddl_stored():
            # An older or altered audit table: replaced. Every other table it
            # counted loses its row and is refused until it is reseeded.
            self._own_ddl(f"DROP TABLE {audit}")
        # The previous release's audit triggers (exactly its text), on any
        # table: left in place they would fail every audit object check.
        previous = self.conn.execute(
            "SELECT name, sql FROM main.sqlite_master WHERE type = 'trigger' "
            f"AND substr(name, 1, {len(_AUDIT_TRIGGER_PREFIX)}) = ?",
            (_AUDIT_TRIGGER_PREFIX,),
        ).fetchall()
        for name, sql in previous:
            if _own_trigger_sql(str(name), sql, set_clause=_PREVIOUS_AUDIT_SET):
                self._own_ddl(f"DROP TRIGGER main.{_quote_schema(str(name))}")
        self._own_ddl(f"CREATE TABLE IF NOT EXISTS {audit} {_AUDIT_COLUMNS}")
        self._own_ddl(
            f"INSERT INTO {audit} (tbl, n, seen, version) "
            f"VALUES ({_format_sql_literal(rel)}, 0, 0, {_AUDIT_VERSION}) "
            "ON CONFLICT (tbl) DO UPDATE SET n = 0, seen = 0, "
            f"version = {_AUDIT_VERSION}, definition = NULL, meta = NULL, "
            "fingerprint = NULL"
        )
        for op in _AUDIT_OPS:
            self._own_ddl(_audit_trigger_ddl(op, rel))
        self._audit_expected[rel], self._audit_seen[rel] = self._audit_pair(rel)
        # The row holds no definition or metadata now: the seal writes both.
        self._durable_record.pop(rel, None)

    def _audit_objects_intact(self) -> bool:
        """The audit table is the adapter's own, and nothing works around it.

        Its definition is the adapter's DDL. In any schema (main, temp,
        attached), no trigger or view other than the adapter's own audit
        triggers, byte for byte, names it; no trigger is on it; and no
        object outside main is named like it or like an audit trigger.
        Anything else may freeze, rewind or stand in for every counter.

        Two statements whatever the number of tables, and no verdict is
        cached: the adapter's own triggers are matched inside SQLite (see
        _own_trigger_filter), so only the audit table and what is not the
        adapter's come back.
        """
        audit = _AUDIT_TABLE.lower()
        try:
            schemas = ["main", "temp"]
            for row in self.conn.execute("PRAGMA database_list"):
                if str(row[1]) not in schemas:
                    schemas.append(str(row[1]))
            parts = []
            for index, schema in enumerate(schemas):
                if schema == "main":
                    # The adapter's own triggers first: nothing else is
                    # evaluated for them.
                    own, outside = f"{_OWN_TRIGGER_FILTER} IS NOT 1 AND ", ""
                else:
                    own = ""
                    outside = " OR name LIKE '\\_smpl\\_audit%' ESCAPE '\\'"
                parts.append(
                    f"SELECT {index}, type, name, tbl_name, sql "
                    f"FROM {_quote_schema(schema)}.sqlite_master "
                    f"WHERE type <> 'index' AND {own}("
                    "(type IN ('trigger', 'view') AND instr(lower(sql), ?1) > 0) "
                    "OR name = ?1 COLLATE NOCASE OR tbl_name = ?1 COLLATE NOCASE"
                    f"{outside})"
                )
            rows = self.conn.execute(" UNION ALL ".join(parts), (audit,)).fetchall()
        except Exception:
            return False
        table_ok = False
        for index, kind, name, _table, sql in rows:
            if index != 0:
                return False
            if kind == "table" and str(name).lower() == audit:
                table_ok = sql == _audit_ddl_stored()
                if not table_ok:
                    return False
                continue
            if kind != "trigger" or not self._own_audit_trigger(str(name), sql):
                return False
        return table_ok

    @staticmethod
    def _own_audit_trigger(name: str, sql: Any) -> bool:
        """A trigger of main that is exactly one the adapter creates."""
        return _own_trigger_sql(name, sql)

    def _audit_matches(
        self,
        rel: str,
        *,
        objects: bool = True,
        stored: tuple[int | None, int | None] | None = None,
    ) -> bool:
        """No row of ``rel`` was written since the adapter last looked.

        Both the write counter and ``seen`` are as the adapter left them
        (so the counter is also what the adapter last saw). ``objects=False`` (the adapter's own writes)
        skips the audit object check: any DDL around them moves the change
        token, so the next read compares them before anything is certified.
        ``stored``: the counter and ``seen`` as read in this transaction
        with nothing written since (saves reading them again).
        """
        if rel not in self._audit_expected:
            return True
        expected = self._audit_expected[rel]
        if stored is None:
            stored = self._audit_pair(rel)
        return (
            expected is not None
            and (not objects or self._audit_objects_intact())
            and stored == (expected, self._audit_seen.get(rel))
        )

    def _scan_content(self, rel: str) -> tuple[int, int, int]:
        """``rel``'s row count, row-hash sum and row-hash xor.

        SQLite: ``(count, sum of BLAKE2b-128(repr(row)) mod 2^128, 0)``; the
        xor slot is always 0 there. DuckDB: ``(count, sum(hash(row)),
        bit_xor(hash(row)))``. Equal results say the stored rows look the
        same, not that nothing was written.

        A database error here is raised, never read as "no fingerprint": the
        caller's transaction is rolled back and nothing is certified.
        """
        q_table = _quote_ident(rel)
        if self.backend == "duckdb":
            expr = self._hash_sql(rel)
            count, total, mixed = self.conn.execute(
                f"SELECT count(*), sum({expr}::HUGEINT), bit_xor({expr}) "
                f"FROM {q_table}"
            ).fetchone()
            return (int(count), int(total or 0), int(mixed or 0))
        count, total = 0, 0
        for row in self.conn.execute(f"SELECT * FROM {q_table}"):
            count += 1
            total += self._row_hash(row)
        return (count, total % _FINGERPRINT_MODULUS, 0)

    def _scan_fingerprint(self, rel: str) -> tuple[Any, ...] | None:
        """The table's definition and content fingerprint as stored now."""
        definition = self._table_definition(rel)
        if definition is None:
            return None
        if self.backend == "duckdb":
            self._fingerprint_columns[rel] = tuple(str(r[0]) for r in definition[1:])
        return (definition, *self._scan_content(rel))

    def _rebaseline(self, rel: str) -> None:
        """Take ``rel``'s fingerprint from the table: its content is observed.

        A table whose fingerprint cannot be taken is refused, not untracked.
        """
        fingerprint = self._scan_fingerprint(rel)
        self._ddl_dirty.discard(rel)
        if fingerprint is None:
            self._table_fingerprints.pop(rel, None)
            self._fingerprint_columns.pop(rel, None)
            self._verified_tokens.pop(rel, None)
            self._taint_table(rel)
            return
        self._table_fingerprints[rel] = fingerprint
        self._verified_tokens[rel] = self._change_token()

    def _move_fingerprint(
        self, rel: str, removed: Iterable[int] = (), added: Iterable[int] = ()
    ) -> None:
        """Move ``rel``'s fingerprint by the row hashes the adapter stored."""
        fingerprint = self._table_fingerprints.get(rel)
        if fingerprint is None:
            return
        definition, count, total, mixed = fingerprint
        for value in removed:
            count, total, mixed = count - 1, total - int(value), mixed ^ int(value)
        for value in added:
            count, total, mixed = count + 1, total + int(value), mixed ^ int(value)
        if self.backend != "duckdb":
            total, mixed = total % _FINGERPRINT_MODULUS, 0
        self._table_fingerprints[rel] = (definition, count, total, mixed)

    def _taint_table(self, rel: str) -> None:
        self._unverified_tables.add(rel)
        dec_cols = self._table_decimal_cols.get(rel)
        if not dec_cols:
            return
        self._table_float_cols.setdefault(rel, set()).update(dec_cols)
        kinds = self._predicate_kinds.setdefault(rel, {})
        for column in dec_cols:
            kinds.setdefault(column, set()).add("float")
        dec_cols.clear()

    def _verify_table(self, rel: str) -> None:
        """Compare ``rel`` with its fingerprint; a difference revokes the table."""
        if rel not in self._table_fingerprints or rel in self._unverified_tables:
            return
        token = self._change_token()
        expected = self._table_fingerprints[rel]
        if (
            token is not None
            and self._verified_tokens.get(rel) == token
            # The token skips only the content scan: a schema counter can be
            # reset, so the name must still resolve to the table recorded.
            and self._resolved_definition(rel) == (expected[0][0], expected[0][-1])
        ):
            return
        # The definition first: the stored rows of a redefined table are not
        # comparable (and its old columns may no longer exist to hash).
        if (
            self._table_definition(rel) == expected[0]
            and (expected[0], *self._scan_content(rel)) == expected
            # The write counter decides when the stored rows look the same.
            and self._audit_matches(rel)
        ):
            self._verified_tokens[rel] = token
        else:
            self._taint_table(rel)
            self._record_taint(rel)

    def _record_taint(self, rel: str) -> None:
        """Mark ``rel``'s audit row so no later substrate adopts it.

        Best effort (a read-only database keeps it in memory only): most
        writes behind the adapter already moved the counter past ``seen``.
        """
        if rel not in self._audit_expected or self.backend != "sqlite":
            return
        # A refused operation rolls its transaction back, and this with it:
        # it is written again after that rollback (_record_taints_again).
        self._taints_recorded.add(rel)
        with contextlib.suppress(Exception):
            self._own_dml(f"UPDATE {_AUDIT_MAIN} SET seen = -1 WHERE tbl = ?", (rel,))
            self._audit_seen[rel] = -1

    def _record_taints_again(self, *, own_transaction: bool) -> None:
        """Write the taints a rolled-back operation recorded once more.

        ``own_transaction``: the adapter's transaction was rolled back, so the
        record gets one of its own; otherwise it joins the caller's.
        """
        rels, self._taints_recorded = self._taints_recorded, set()
        for rel in sorted(rels):
            with contextlib.suppress(Exception):
                if own_transaction:
                    self.conn.execute("BEGIN")
                try:
                    self._own_dml(
                        f"UPDATE {_AUDIT_MAIN} SET seen = -1 WHERE tbl = ?", (rel,)
                    )
                    if own_transaction:
                        self.conn.execute("COMMIT")
                except Exception:
                    if own_transaction:
                        self.conn.execute("ROLLBACK")
                    raise
                if rel in self._audit_seen:
                    self._audit_seen[rel] = -1

    def _adopt_seeded_table(self, rel: str) -> bool:
        """Adopt a table an earlier substrate seeded in this database file.

        SQLite only. Its audit row must be this version's, its counter equal
        to ``seen`` (no row written since the adapter's last write), the
        audit objects intact, and the table's definition (DDL, columns and
        audit triggers) the one recorded with it. Then, last and once per
        table per process, the stored rows are scanned and must match the
        recorded content fingerprint: the record is never taken on trust
        (triggers disabled on a connection, a column dropped and re-added,
        writes below SQL while the file was closed). Only then are the
        recorded metadata and fingerprint taken over. Anything else leaves
        the table unseeded.
        """
        if self.backend != "sqlite" or rel in self._table_columns:
            return False
        try:
            row = self.conn.execute(
                "SELECT n, seen, version, definition, meta, fingerprint "
                f"FROM {_AUDIT_MAIN} WHERE tbl = ?",
                (rel,),
            ).fetchone()
        except Exception:
            return False
        if row is None:
            return False
        counter, seen, version, definition, meta, fingerprint = row
        if self._adoption_refused.get(rel) == tuple(row):
            return False  # scanned in this process, and nothing changed since
        if (
            version != _AUDIT_VERSION
            or counter is None
            or seen != counter
            or definition is None
            or meta is None
            or fingerprint is None
            or not self._audit_objects_intact()
        ):
            return False
        current = self._table_definition(rel)
        if current is None or repr(current) != definition:
            return False
        try:
            known = {name: _meta_value(v) for name, v in json.loads(meta).items()}
            content = tuple(int(part) for part in str(fingerprint).split())
        except Exception:
            return False
        if len(content) != 3 or "_table_columns" not in known:
            return False
        try:
            stored = self._scan_content(rel)
        except Exception:
            return False
        if stored != content:
            self._adoption_refused[rel] = tuple(row)
            return False
        self._adoption_refused.pop(rel, None)
        for name in _META_STATE:
            mapping = getattr(self, name)
            if name in known:
                mapping[rel] = known[name]
            else:
                mapping.pop(rel, None)
        self._table_fingerprints[rel] = (current, *content)
        self._audit_expected[rel] = int(counter)
        self._audit_seen[rel] = int(seen)
        self._durable_record[rel] = (current, _copy_state(known))
        self._unverified_tables.discard(rel)
        self._verified_tokens[rel] = self._change_token()
        return True

    def _audit_unobserved_writes(self, reading: Iterable[str] = ()) -> None:
        """Revoke the tables in ``reading`` that were written behind the adapter.

        Called inside the read snapshot, so the comparison and the read see the
        same rows; a table is compared at most once per adapter read.
        """
        for raw in reading:
            rel = normalize_relation(raw)
            if self._in_one_read() and rel in self._snapshot_checked:
                continue
            if rel not in self._table_columns:
                self._adopt_seeded_table(rel)
            self._verify_table(rel)
            if self._in_one_read():
                self._snapshot_checked.add(rel)

    def _save_table_state(self, rel: str) -> tuple[dict[str, Any], bool]:
        """Everything the adapter knows about ``rel``, to restore on a rollback."""
        saved = {
            name: _copy_state(getattr(self, name)[rel])
            for name in _TABLE_STATE
            if rel in getattr(self, name)
        }
        return saved, rel in self._unverified_tables

    def _restore_table_state(
        self, rel: str, state: tuple[dict[str, Any], bool]
    ) -> None:
        saved, was_refused = state
        found_written = rel in self._unverified_tables
        for name in _TABLE_STATE:
            mapping = getattr(self, name)
            if name in saved:
                mapping[rel] = saved[name]
            else:
                mapping.pop(rel, None)
        self._ddl_dirty.discard(rel)
        self._unverified_tables.discard(rel)
        if was_refused:
            self._unverified_tables.add(rel)
        elif found_written:
            # Found written behind the adapter during the operation that
            # failed: that is still true of the table.
            self._taint_table(rel)

    @contextlib.contextmanager
    def _write_transaction(self, *rels: str) -> Iterator[None]:
        """One adapter write to ``rels``: rows and bookkeeping move together.

        The transaction is taken before the first statement (``BEGIN
        IMMEDIATE`` on SQLite), so no other connection writes between the
        rows the adapter reads back and the rows it stores. If anything
        fails, the database is rolled back and everything the adapter knows
        about ``rels`` (columns, exact and float column sets, source kinds,
        refusal marks, fingerprints) is put back as it was.

        Inside a transaction the caller already opened, SQLite gets a
        savepoint, so a failure undoes this write alone. DuckDB has no
        savepoints: there a failure restores what the adapter knew and the
        tables are compared with the database again before they are trusted
        (a table left changed is refused until it is reseeded). On success
        the adapter commits, which also commits the caller's transaction,
        except on a Python 3.12+ ``autocommit=True`` connection, where
        ``commit()`` does nothing: there the caller's transaction stays open,
        and what the adapter knew before the write is kept until the next
        operation finds the write committed or rolled back.
        """
        if self._write_depth:
            yield
            return
        started = False
        if self.backend == "sqlite":
            in_transaction = getattr(self.conn, "in_transaction", None)
            if in_transaction is not True:
                try:
                    self.conn.execute("BEGIN IMMEDIATE")
                    started = True
                except Exception as error:
                    # A connection that does not say whether a transaction is
                    # open is asked; only "already open" is not an error.
                    if in_transaction is False or "within a transaction" not in str(
                        error
                    ):
                        raise
        elif self.backend == "duckdb" and not self._snapshot_depth:
            try:
                self.conn.execute("BEGIN TRANSACTION")
                started = True
            except Exception:
                started = False  # the caller's transaction is already open
        savepoint = False
        if self.backend == "sqlite" and not started:
            # Inside the caller's transaction a savepoint still makes this
            # write all-or-nothing. DuckDB has none.
            try:
                self.conn.execute("SAVEPOINT smpl_write")
                savepoint = True
            except Exception:
                savepoint = False
        self._taints_recorded = set()
        try:
            # Before saving the state this write would restore on failure.
            fresh = self._reconcile_pending_reads(owned=started)
        except BaseException:
            with contextlib.suppress(Exception):
                if started:
                    self.conn.execute("ROLLBACK")
                elif savepoint:
                    self.conn.execute("ROLLBACK TO smpl_write")
                    self.conn.execute("RELEASE smpl_write")
            raise
        for rel in rels:
            if rel not in self._table_columns:
                self._adopt_seeded_table(rel)
        saved = {rel: self._save_table_state(rel) for rel in rels}
        counters = (self._own_changes, self._own_schema_changes)
        self._write_depth += 1
        # The audit rows as just read, for the write's own first comparison
        # (_apply_row_change): nothing has written them since.
        self._fresh_audit = fresh
        try:
            yield
            # In the write's own transaction: rolled back with it.
            if not started or self._file_backed():
                self._seal_tables(saved, wrote=True)
            else:
                # An in-memory database the adapter commits itself: no caller
                # rollback can follow, so only the counter is read back.
                # ``seen`` is left behind it, so a copy of the database is not
                # adopted, and the next record writes whatever moved here
                # (_durable_record).
                for rel in saved:
                    if rel in self._audit_expected:
                        self._audit_expected[rel] = self._audit_count(rel)
            if started:
                # Explicitly: ``commit()`` is a no-op on an autocommit connection.
                self.conn.execute("COMMIT")
            else:
                if savepoint:
                    self.conn.execute("RELEASE smpl_write")
                if hasattr(self.conn, "commit"):
                    self.conn.commit()
            if (
                not started
                and getattr(self.conn, "autocommit", None) is True
                and getattr(self.conn, "in_transaction", False)
            ):
                # ``autocommit=True`` (Python 3.12+): ``commit()`` is a no-op
                # and the caller's BEGIN is still open. The caller may roll
                # this write back: keep what the adapter knew before it.
                self._remember_pending(saved, write=True)
            else:
                # Committed, with whatever the caller's transaction held.
                self._pending_reads.clear()
        except BaseException:
            undone = False
            try:
                if started:
                    self.conn.execute("ROLLBACK")
                    undone = True
                elif savepoint:
                    self.conn.execute("ROLLBACK TO smpl_write")
                    self.conn.execute("RELEASE smpl_write")
                    undone = True
            except Exception:
                undone = False
            if undone:
                self._own_changes, self._own_schema_changes = counters
            for rel, state in saved.items():
                self._restore_table_state(rel, state)
                if not undone:
                    # What the database keeps of this write is unknown here.
                    self._verified_tokens.pop(rel, None)
            if undone:
                self._record_taints_again(own_transaction=started)
            raise
        finally:
            self._taints_recorded = set()
            self._write_depth -= 1
            self._fresh_audit = {}
            self._ddl_dirty.clear()

    def _seal_tables(
        self, saved: Mapping[str, tuple[dict[str, Any], bool]], *, wrote: bool
    ) -> None:
        """Record in the audit row what the adapter now knows of each table.

        One statement per audited table, in the transaction of the operation
        that changed it. After a write (``wrote``), ``seen`` becomes the
        counter, which then holds this write too: it is read back as the
        new expectation. A table the adapter found written behind it gets
        ``seen = -1`` instead, so no later substrate adopts it. The content
        fingerprint is always written; the definition and metadata whenever
        they differ from what the row holds (_durable_record), whatever
        moved them since the last seal (a write whose seal was skipped, a
        read). So a row is always one consistent record: the metadata it
        holds describes the content its fingerprint describes.
        """
        if self.backend != "sqlite":
            return
        returning = sqlite3.sqlite_version_info >= (3, 35, 0)
        for rel in saved:
            if rel not in self._audit_expected:
                continue
            fingerprint = self._table_fingerprints.get(rel)
            clean = fingerprint is not None and rel not in self._unverified_tables
            durable = self._durable_record.get(rel)
            params: list[Any] = []
            if wrote:
                seen = "n" if clean else "-1"
            else:
                seen = "" if clean else "-1"
            definition = False
            if fingerprint is not None:
                params.append(f"{fingerprint[1]} {fingerprint[2]} {fingerprint[3]}")
                if (
                    durable is None
                    or durable[0] is None
                    or (
                        durable[0] is not fingerprint[0]
                        and durable[0] != fingerprint[0]
                    )
                ):
                    definition = True
                    params.append(repr(fingerprint[0]))
            current = {
                name: getattr(self, name)[rel]
                for name in _META_STATE
                if rel in getattr(self, name)
            }
            meta = durable is None or durable[1] != current
            if meta:
                params.append(
                    json.dumps(
                        {name: _meta_json(value) for name, value in current.items()},
                        sort_keys=True,
                    )
                )
            sql = _seal_sql(seen, fingerprint is not None, definition, meta, returning)
            if sql is None:
                continue
            params.append(rel)
            pair: tuple[int | None, int | None] = (None, None)
            if returning:
                rows = self._own_dml(sql, params, returning=True)
                if rows:
                    pair = (
                        None if rows[0][0] is None else int(rows[0][0]),
                        None if rows[0][1] is None else int(rows[0][1]),
                    )
            else:
                self._own_dml(sql, params)
                pair = self._audit_pair(rel)
            self._audit_expected[rel], self._audit_seen[rel] = pair
            if durable is None:
                durable = (None, {})
            self._durable_record[rel] = (
                (
                    fingerprint[0]
                    if definition and fingerprint is not None
                    else durable[0]
                ),
                _copy_state(current) if meta else durable[1],
            )

    def _file_backed(self) -> bool:
        """Whether main is a database file a later substrate can reopen."""
        if self._main_file is None:
            try:
                self._main_file = any(
                    str(row[1]) == "main" and bool(row[2])
                    for row in self.conn.execute("PRAGMA database_list")
                )
            except Exception:
                self._main_file = True  # record it: the safe side
        return self._main_file

    def _own_dml(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        returning: bool = False,
        audited: bool = False,
    ) -> list[Any]:
        """Run the adapter's own DML and count its rows as the adapter's.

        Only the rows the statement itself changed are counted, plus (on an
        ``audited`` table) the one counter update its write audit trigger
        makes per row: a change made by any other trigger stays
        unattributed and is detected.
        """
        self._fresh_audit = {}  # stale once anything is written
        cursor = self.conn.execute(sql, params)
        rows = list(cursor.fetchall()) if returning else []
        if self.backend == "sqlite":
            changed = len(rows) if returning else getattr(cursor, "rowcount", 0)
            self._own_changes += max(int(changed or 0), 0) * (2 if audited else 1)
        return rows

    def _own_ddl(self, sql: str) -> None:
        """Run DDL the adapter owns without reporting it as a foreign write."""
        self._fresh_audit = {}
        self._snapshot_xinfo = {}
        if self.backend != "sqlite":
            self.conn.execute(sql)
            return
        schema = self._schema_version()
        changes = int(getattr(self.conn, "total_changes", 0) or 0)
        self.conn.execute(sql)
        after = self._schema_version()
        if schema is not None and after is not None:
            self._own_schema_changes += after - schema
        self._own_changes += int(getattr(self.conn, "total_changes", 0) or 0) - changes

    def _table_ddl(self, rel: str, sql: str) -> None:
        """Adapter DDL on a fingerprinted table: compare first, re-take after."""
        if rel in self._table_fingerprints and rel not in self._ddl_dirty:
            self._verify_table(rel)
            self._ddl_dirty.add(rel)
        self._own_ddl(sql)

    def _finish_table_ddl(self, rel: str) -> None:
        if rel in self._ddl_dirty:
            self._rebaseline(rel)

    def _unknown_provenance(self, rel: str, used: set[str]) -> bool:
        """Whether a column in ``used`` of an unseeded ``rel`` may not hold
        the value that was written to it.

        - DuckDB: always. Every column is typed and an insert casts into it
          (a number into VARCHAR, ``'true'`` into BOOLEAN, text into DATE).
        - SQLite resolves the name itself: temp, then main, then attached
          schemas in attach order. Every lookup below is that relation's.
        - SQLite, a view or a generated or hidden column: always. Its values
          are computed from other columns, of any affinity.
        - SQLite INTEGER, REAL or NUMERIC affinity: always. Numeric text is
          stored as a number, and REAL stores integers as floats.
        - SQLite, a table whose DDL names a collation other than BINARY:
          all its other columns too. Grouping and comparing under it merge
          values the exact fold keeps apart (``'a'`` and ``'A'``).
        - SQLite TEXT affinity: when the column holds numeric-looking text,
          which may have been written as a number. Plain text cannot have
          been anything else.
        - SQLite with no declared type, BLOB, or ANY in a STRICT table:
          never. Values are stored as written, and the per-value checks
          apply.

        Unreadable column metadata counts as unknown.
        """
        if self.backend == "duckdb":
            return True
        _quote_ident(rel)  # a name the adapter cannot quote raises here
        try:
            resolved = self._resolve_sqlite_relation(rel)
            if resolved is None:
                return True
            schema, kind, strict = resolved
            if kind == "view":
                return True
            info = self._table_xinfo(rel, schema, resolved=True)
        except Exception:
            return True
        collated: bool | None = None
        for row in info:
            declared, hidden = str(row[2] or ""), row[6]
            # Both spellings of the stored name: as the engine folds it and
            # as the adapter's SQL names it (``_stored_column_name``).
            if not {_fold_ident(row[1]), _stored_column_name(row[1])} & used:
                continue
            if hidden:
                return True
            if not (strict and declared.strip().upper() == "ANY"):
                affinity = _sqlite_affinity(declared)
                if affinity in ("integer", "real", "numeric"):
                    return True
            else:
                affinity = "none"
            if collated is None:
                collated = self._non_binary_collation(schema, rel)
            if collated:
                return True
            if affinity == "text" and self._has_numeric_text(schema, rel, str(row[1])):
                return True
        return False

    def _table_xinfo(
        self, rel: str, schema: str | None = None, *, resolved: bool = False
    ) -> list[tuple[Any, ...]]:
        """``PRAGMA table_xinfo`` rows of ``rel`` (SQLite), in ``schema`` if given.

        The one column listing: table_xinfo also lists generated and hidden
        columns, which table_info leaves out. A SQLite without table_xinfo
        (before 3.26) answers nothing; table_info is read then, hidden 0.
        Without ``schema`` the name resolves as an unqualified query's does.

        Within one adapter read a listing is read once: nothing but the
        adapter's own DDL, which clears them, can change the catalog there.
        Never across reads, not even inside the caller's consistent_snapshot()
        block, where the caller's DDL or ROLLBACK TO can run between reads.
        With ``resolved``, ``schema`` is what the unqualified name resolves
        to, so the listing also answers the unqualified lookup.
        """
        key = (schema, rel)
        if self._in_one_read() and key in self._snapshot_xinfo:
            return self._snapshot_xinfo[key]
        prefix = "" if schema is None else f"{_quote_schema(schema)}."
        q_rel = _quote_ident(rel)
        info = [
            tuple(row)
            for row in self.conn.execute(
                f"PRAGMA {prefix}table_xinfo({q_rel})"
            ).fetchall()
        ]
        if not info:
            info = [
                (*tuple(row), 0)
                for row in self.conn.execute(
                    f"PRAGMA {prefix}table_info({q_rel})"
                ).fetchall()
            ]
        if self._in_one_read():
            self._snapshot_xinfo[key] = info
            if resolved:
                self._snapshot_xinfo[(None, rel)] = info
        return info

    def _resolve_sqlite_relation(self, rel: str) -> tuple[str, str, bool] | None:
        """The schema, type and STRICT flag of what ``rel`` names (SQLite).

        As SQLite resolves an unqualified name: temp, then main, then the
        attached schemas in attach order (``PRAGMA table_list`` lists them
        in database order: main, temp, attached). None when nothing does.
        """
        listed = [
            tuple(r)
            for r in self.conn.execute(f"PRAGMA table_list({_quote_ident(rel)})")
        ]
        if listed:
            order = {"temp": 0, "main": 1}
            first = min(
                enumerate(listed),
                key=lambda item: (order.get(str(item[1][0]), 2), item[0]),
            )[1]
            return (str(first[0]), str(first[2]), bool(first[5]))
        # SQLite before 3.37 has no table_list (and no STRICT tables). What
        # temp or main does not hold is outside what can be resolved here.
        found = self.conn.execute(
            "SELECT 'temp', type FROM sqlite_temp_master "
            "WHERE name = ?1 COLLATE NOCASE AND type IN ('table', 'view') "
            "UNION ALL SELECT 'main', type FROM sqlite_master "
            "WHERE name = ?1 COLLATE NOCASE AND type IN ('table', 'view') LIMIT 1",
            (rel,),
        ).fetchone()
        return None if found is None else (str(found[0]), str(found[1]), False)

    def _non_binary_collation(self, schema: str, rel: str) -> bool:
        try:
            row = self.conn.execute(
                f"SELECT sql FROM {_quote_schema(schema)}.sqlite_master "
                "WHERE type = 'table' AND name = ?1 COLLATE NOCASE",
                (_quote_ident(rel)[1:-1],),
            ).fetchone()
        except Exception:
            return True
        return row is None or _non_binary_collation(row[0])

    def _has_numeric_text(self, schema: str, rel: str, column: str) -> bool:
        q_col = _quote_ident(column)
        try:
            # BINARY: a collation on the column must not fold values together.
            values = self.conn.execute(
                f"SELECT DISTINCT {q_col} COLLATE BINARY "
                f"FROM {_quote_schema(schema)}.{_quote_ident(rel)} "
                f"WHERE typeof({q_col}) = 'text'"
            )
            return any(_numeric_looking(str(row[0])) for row in values)
        except Exception:
            return True

    def _require_verified_source(self, rel: str, columns: Iterable[str]) -> None:
        """Refuse to certify from columns whose written types are unknown.

        A table written behind the adapter is refused by name
        (``unobserved_write_unverified_source``). So is a column of a table
        the adapter did not seed whose stored values need not be the values
        written (``unknown_source_provenance``, see _unknown_provenance),
        whoever wrote them. A bare ``COUNT(*)`` reads no column and is
        answered.

        Every read path calls this first, so its reasons win over the
        checks that follow it: a column the relation lacks
        (``_require_catalog_columns``), then the declared type and the stored
        values (``_require_exact_aggregate``).
        """
        rel = normalize_relation(rel)
        # Each column under both spellings, on both sides: as the engine
        # folds it (``unit-price``, the name rows are keyed by) and as it is
        # stored (``unit_price``, what the adapter's SQL reads). A whole-row
        # read names each column as it is stored.
        used = {_fold_ident(c) for c in columns} | {
            _stored_column_name(c) for c in columns
        }
        if not used:
            return
        if rel not in self._table_columns and self._unknown_provenance(rel, used):
            raise SourceTypeRefused(
                "Source types of a table the adapter did not seed are unknown "
                "(unknown_source_provenance)",
                reason="unknown_source_provenance",
            )
        if rel not in self._unverified_tables:
            return
        floats = self._table_float_cols.get(rel, set())
        if used & (floats | {_stored_column_name(column) for column in floats}):
            raise FloatNotExact(
                "Float evidence is not exact after an unobserved write "
                "(float_not_exact)"
            )
        raise SourceTypeRefused(
            "Source types may have been rewritten by an unobserved write "
            "(unobserved_write_unverified_source)",
            reason="unobserved_write_unverified_source",
        )

    def _require_catalog_columns(self, rel: str, columns: Iterable[str]) -> None:
        """Refuse a column the shape reads that the relation lacks or blurs.

        SQLite reads a double-quoted unknown column as a string literal, so a
        missing column would be certified as its own name. The adapter's own
        table adds such a column as a NULL placeholder before it reads, and
        its column names are the ones the adapter recorded (verified against
        the recorded definition by the write audit): no catalog read.
        """
        rel = normalize_relation(rel)
        seeded = self._table_columns.get(rel)
        if seeded is not None:
            self._resolve_columns(columns, seeded, missing_ok=True, own_names=True)
            return
        names = [name for name, _ in self._catalog_columns(rel)]
        self._resolve_columns(columns, names, missing_ok=False)

    @staticmethod
    def _resolve_columns(
        columns: Iterable[str],
        names: Iterable[str],
        *,
        missing_ok: bool,
        own_names: bool = False,
        by_row_key: bool = False,
    ) -> None:
        """Map each shape column to the one stored column that is read.

        The one resolver for every path. Names are folded as the engines
        fold them (``_fold_ident``, ASCII only); a shape name Python's
        ``str.lower`` folds otherwise (KELVIN SIGN, ``É``) is refused
        (``unverified_column_type``), since the folds downstream lower names
        with it. A stored name answers to a shape name when any of the names
        the adapter may read either as (``_name_keys``: folded, lowered,
        sanitised) meet; more than one answering is ambiguous, so whichever
        is read is not evidence of the other (``unknown_source_provenance``).

        ``names`` are the relation's stored names, or with ``own_names`` the
        adapter's own spellings of a table it seeded, where a shape that
        names the column another way (``unit_price`` for ``unit-price``) is
        refused (``unverified_column_type``). Otherwise the SQL reads the
        sanitised name and, with ``by_row_key``, the row folds read the
        folded one: each must be stored, unless ``missing_ok``.
        """
        names = [str(name) for name in names]
        folded = {_fold_ident(name) for name in names}
        for column in columns:
            if not _folds_alike(column):
                raise SourceTypeRefused(
                    "Column name does not fold as the engine folds it "
                    "(unverified_column_type)",
                    reason="unverified_column_type",
                )
            keys = _name_keys(column)
            matches = [name for name in names if _name_keys(name) & keys]
            if len(matches) > 1:
                raise SourceTypeRefused(
                    "More than one stored column answers to this name "
                    "(unknown_source_provenance)",
                    reason="unknown_source_provenance",
                )
            if own_names:
                if matches and _fold_ident(matches[0]) != _fold_ident(column):
                    raise SourceTypeRefused(
                        "Column is named by another spelling than the adapter's "
                        "(unverified_column_type)",
                        reason="unverified_column_type",
                    )
                if matches or missing_ok:
                    continue
            reads = {_stored_column_name(column)}
            if by_row_key:
                reads.add(_fold_ident(column))
            if not missing_ok and not reads <= folded:
                raise SourceTypeRefused(
                    "Column is not in the relation; its type cannot be verified "
                    "(unverified_column_type)",
                    reason="unverified_column_type",
                )

    @staticmethod
    def _require_distinct_names(
        names: Sequence[str], read: set[str] | None = None
    ) -> None:
        """Refuse rows keyed by names the adapter may read alike.

        With ``read``, only a collision involving one of those columns.
        """
        seen: dict[str, set[str]] = {}
        for name in names:
            keys = _name_keys(name)
            clash = set().union(*(seen.get(key, set()) for key in keys))
            if clash and (read is None or name in read or clash & read):
                raise SourceTypeRefused(
                    "Two stored columns may be read under one name "
                    "(unknown_source_provenance)",
                    reason="unknown_source_provenance",
                )
            for key in keys:
                seen.setdefault(key, set()).add(name)

    def _shape_columns(
        self, shape: QueryShape | MultiTableJoinShape
    ) -> dict[str, set[str]]:
        """The columns each relation of the shape is read for."""
        if isinstance(shape, QueryShape):
            return {
                normalize_relation(shape.relation): set(shape.required_evidence())
                | set(shape.aggregate_cols)
            }
        qual_to_rel = self._shape_relations(shape)
        base_rel = normalize_relation(shape.base_relation)
        out: dict[str, set[str]] = {rel: set() for rel in qual_to_rel.values()}

        def add(qualifier: str, column: str) -> None:
            rel = qual_to_rel.get(qualifier.lower(), base_rel)
            out.setdefault(rel, set()).add(column.lower())

        for j in shape.joins:
            add(j.left_qualifier, j.left_key)
            out.setdefault(normalize_relation(j.right_relation), set()).add(
                j.right_key.lower()
            )
        if shape.agg_col is not None:
            add(*shape.agg_col)
        for q, c in shape.group_cols:
            add(q, c)
        for q, c, _, _ in shape.predicate_terms:
            add(q, c)
        return out

    def _observed_kinds(self, rel: str, column: str) -> set[str]:
        kinds = self._predicate_kinds.get(normalize_relation(rel), {})
        return set(kinds.get(column.lower(), set())) - {"null"}

    def _storage_kinds(self, rel: str, column: str) -> set[str]:
        """Kinds as SQLite stored them (what SQL equality will compare)."""
        if self.backend != "sqlite":
            return set()
        rel = normalize_relation(rel)
        column = column.lower()
        try:
            rows = self.conn.execute(
                f"SELECT DISTINCT typeof({_quote_ident(column)}) "
                f"FROM {_quote_ident(rel)}"
            ).fetchall()
        except Exception:
            return set()
        decimal = column in self._table_decimal_cols.get(rel, set())
        names = {
            "integer": "number",
            "real": "number" if decimal else "float",
            "text": "number" if decimal else "text",
            "blob": "unsupported",
        }
        return {names[str(r[0])] for r in rows if str(r[0]) in names}

    # DuckDB's binary float types as its catalog spells them (REAL and FLOAT4
    # are reported as FLOAT, FLOAT8 and DOUBLE PRECISION as DOUBLE).
    _DUCKDB_FLOAT_TYPES = frozenset({"DOUBLE", "FLOAT", "REAL", "FLOAT4", "FLOAT8"})
    # DuckDB's exact numeric types; DECIMAL(p, s) is matched by its prefix.
    _DUCKDB_EXACT_TYPES = frozenset(
        {
            "TINYINT",
            "SMALLINT",
            "INTEGER",
            "BIGINT",
            "HUGEINT",
            "UTINYINT",
            "USMALLINT",
            "UINTEGER",
            "UBIGINT",
            "UHUGEINT",
            "BIGNUM",
            "VARINT",
        }
    )

    def _declared_column_types(self, rel: str) -> dict[str, str]:
        """Declared types of the relation's columns, keyed by folded name."""
        return {
            _fold_ident(name): type_name
            for name, type_name in self._catalog_columns(rel)
        }

    def _catalog_columns(self, rel: str) -> list[tuple[str, str]]:
        """Every stored column of the relation and its declared type.

        Read from the catalog on every call: a table re-created behind the
        adapter must not be judged by the types the adapter remembers. A
        catalog that cannot be read verifies nothing, so it is a refusal,
        never an empty answer.
        """
        table = _quote_ident(normalize_relation(rel))
        try:
            if self.backend == "sqlite":
                rows = [
                    (row[1], row[2])
                    for row in self._table_xinfo(normalize_relation(rel))
                ]
            else:
                # DESCRIBE resolves the bare name through the search path, as
                # the query itself does: a same-named table elsewhere is not
                # the one read, so it is not the one judged.
                rows = [
                    (row[0], row[1])
                    for row in self.conn.execute(f"DESCRIBE {table}").fetchall()
                ]
        except Exception as exc:
            raise SourceTypeRefused(
                "Column types cannot be verified (unverified_column_type)",
                reason="unverified_column_type",
            ) from exc
        return [(str(name), str(type_name or "")) for name, type_name in rows]

    def _stored_value_kinds(self, rel: str, stored: str) -> set[str]:
        """``typeof`` of the column's non-NULL values, over the whole relation.

        Used where the declared type says nothing. A relation that cannot be
        read verifies nothing, so that is a refusal.
        """
        try:
            rows = self.conn.execute(
                f'SELECT DISTINCT typeof("{stored}") '
                f"FROM {_quote_ident(normalize_relation(rel))} "
                f'WHERE "{stored}" IS NOT NULL'
            ).fetchall()
        except Exception as exc:
            raise SourceTypeRefused(
                "Column types cannot be verified (unverified_column_type)",
                reason="unverified_column_type",
            ) from exc
        return {str(row[0]).lower() for row in rows}

    def _require_exact_declared_type(self, rel: str, column: str) -> None:
        """Refuse a SUM/AVG column whose declared type cannot hold exact sums.

        The column is resolved as the adapter's SQL resolves it: through
        ``_quote_ident``, which maps ``unit-price`` to ``unit_price``.

        A REAL-affinity (SQLite) or DOUBLE/FLOAT (DuckDB) column stores every
        numeric value as a binary float, so it is never a verified decimal
        column: no exact sum is certified over it, whatever it holds now (all
        NULL, no rows under the shape's predicate, or values the adapter wrote
        as Decimal). SQLite's affinity rules apply in order: a declared type
        containing INT is INTEGER; CHAR, CLOB or TEXT is TEXT; BLOB is BLOB;
        only then REAL, FLOA or DOUB make it REAL.

        DuckDB is strictly typed, so any other non-exact type (VARCHAR, BLOB,
        BOOLEAN, nested types) is refused by name here rather than left to
        fail in the engine's binder. The one exception is the adapter's own
        placeholder for a column that has only ever held NULL: a VARCHAR
        column that still holds no value.

        A SQLite column that declares no type on a relation the adapter did
        not seed (an untyped column, or a view or CREATE TABLE AS expression)
        stores each value as it was produced, so its values are the only
        evidence. If any of them, anywhere in the relation, is a float, the
        column is a float column (``a + 0`` over a REAL column whose floats
        the shape's predicate happens to exclude). If it holds no value at
        all, nothing verifies it. Otherwise the strict per-value sum judges
        the exact values it holds. A seeded table is the adapter's only while
        its recorded definition and write audit verify it
        (``_require_verified_source`` runs first).

        A column the catalog does not list is refused, except on the
        adapter's own table, which adds it as a NULL placeholder before the
        read.
        """
        stored = _stored_column_name(column)
        declared = self._declared_column_types(rel).get(stored)
        seeded = normalize_relation(rel)
        if declared is None:
            if seeded in self._table_columns:
                # The adapter adds a column it has not seen yet as a NULL
                # placeholder before it reads the relation.
                return
            # Not in the catalog: SQLite reads a double-quoted unknown column
            # as a string literal, so nothing the engine returns is evidence.
            raise SourceTypeRefused(
                "Column is not in the relation; its type cannot be verified "
                "(unverified_column_type)",
                reason="unverified_column_type",
            )
        declared = declared.strip().upper()
        if self.backend != "sqlite":
            if declared in self._DUCKDB_FLOAT_TYPES:
                is_float = True
            elif declared in self._DUCKDB_EXACT_TYPES or declared.startswith("DECIMAL"):
                return
            elif (
                declared == "VARCHAR"
                and stored
                in {
                    _stored_column_name(c)
                    for c in self._table_untyped_null_cols.get(seeded, set())
                }
                and not self._stored_value_kinds(rel, stored)
            ):
                return
            else:
                raise SourceTypeRefused(
                    "Non-numeric SUM/AVG evidence is unsupported "
                    "(invalid_evidence_type)"
                )
        elif not declared:
            if seeded in self._table_columns:
                return
            kinds = self._stored_value_kinds(rel, stored)
            if not kinds:
                raise SourceTypeRefused(
                    "Column types cannot be verified (unverified_column_type)",
                    reason="unverified_column_type",
                )
            is_float = "real" in kinds
        else:
            is_float = not any(
                t in declared for t in ("INT", "CHAR", "CLOB", "TEXT", "BLOB")
            ) and any(t in declared for t in ("REAL", "FLOA", "DOUB"))
        if is_float:
            raise FloatNotExact("Float SUM/AVG evidence is not exact (float_not_exact)")

    def _require_exact_aggregate(self, rel: str, column: str) -> None:
        kinds = self._observed_kinds(rel, column)
        # An observed float wins over every other refusal, on both backends.
        if "float" in kinds:
            raise FloatNotExact("Float SUM/AVG evidence is not exact (float_not_exact)")
        self._require_exact_declared_type(rel, column)
        if kinds - {"number"}:
            raise SourceTypeRefused(
                "Non-numeric SUM/AVG evidence is unsupported (invalid_evidence_type)"
            )

    def _require_group_kinds(self, rel: str, column: str) -> None:
        kinds = self._observed_kinds(rel, column)
        if "float" in kinds:
            raise FloatNotExact(
                "Boolean and float group keys are unsupported (float_not_exact)"
            )
        if kinds & {"bool", "unsupported"}:
            raise SourceTypeRefused(
                "Boolean and float group keys are unsupported (invalid_evidence_type)"
            )
        if len(kinds) > 1:
            raise SourceTypeRefused(
                "Incompatible group key types; SQL coercion is not admitted "
                "(incompatible_source_types)",
                reason="incompatible_source_types",
            )

    def _shape_relations(self, shape: MultiTableJoinShape) -> dict[str, str]:
        base_rel = normalize_relation(shape.base_relation)
        qual_to_rel = {shape.effective_base_qualifier.lower(): base_rel}
        for j in shape.joins:
            qual_to_rel[j.effective_right_qualifier.lower()] = normalize_relation(
                j.right_relation
            )
        return qual_to_rel

    def _require_join_provenance(self, shape: MultiTableJoinShape) -> None:
        """Refuse a join whose cached answer could differ from the SQL join.

        SQL equality compares 10.0 with 10, and SQLite affinity compares "10"
        with 10; the type-strict cache does neither. Join keys must therefore
        share one admitted kind on both sides, both as written and as stored.
        Aggregate and group columns must carry exact, single-kind provenance.
        """
        qual_to_rel = self._shape_relations(shape)
        base_rel = normalize_relation(shape.base_relation)
        self._audit_unobserved_writes(shape.relations())
        for rel in shape.relations():
            self._require_verified_source(
                rel, set().union(*shape.table_dependency_set(rel).values())
            )
        for rel, columns in self._shape_columns(shape).items():
            self._require_catalog_columns(rel, columns)
        for j in shape.joins:
            sides = (
                (qual_to_rel.get(j.left_qualifier.lower(), base_rel), j.left_key),
                (normalize_relation(j.right_relation), j.right_key),
            )
            kinds: set[str] = set()
            for rel, column in sides:
                kinds |= self._observed_kinds(rel, column)
                kinds |= self._storage_kinds(rel, column)
            if "float" in kinds:
                raise FloatNotExact(
                    "Boolean and float join keys are unsupported (float_not_exact)"
                )
            if kinds & {"bool", "unsupported"}:
                raise SourceTypeRefused(
                    "Boolean and float join keys are unsupported (invalid_evidence_type)"
                )
            if len(kinds) > 1:
                raise SourceTypeRefused(
                    "Mixed join key types; SQL and type-strict equality disagree "
                    "(mixed_join_key_types)",
                    reason="mixed_join_key_types",
                )
        if shape.agg_fn in ("sum", "avg") and shape.agg_col is not None:
            aq, ac = shape.agg_col
            self._require_exact_aggregate(qual_to_rel.get(aq.lower(), base_rel), ac)
        for q, c in shape.group_cols:
            self._require_group_kinds(qual_to_rel.get(q.lower(), base_rel), c)

    @contextlib.contextmanager
    def consistent_snapshot(self) -> Iterator[None]:
        if self.backend == "duckdb" and self._snapshot_depth:
            # Nesting is the caller's error on DuckDB, as it always was.
            self.conn.execute("BEGIN TRANSACTION")
        with self._read_snapshot(strict=True, caller_block=True):
            yield

    def _in_one_read(self) -> bool:
        """Inside one adapter read, where its per-read memos are kept."""
        return self._snapshot_depth > self._snapshot_base

    @contextlib.contextmanager
    def _read_snapshot(
        self, *, strict: bool = False, caller_block: bool = False
    ) -> Iterator[None]:
        """The snapshot one cold read runs in; nested uses join the outermost.

        The audit of the tables read, the provenance checks and the reads all
        happen inside it, so a write behind the adapter cannot land between a
        check and the rows it covers.
        """
        if self._snapshot_depth:
            # An adapter read directly inside the caller's block starts and
            # ends its own per-read memos: the caller's statements can run
            # before and after it.
            fresh = self._snapshot_depth == self._snapshot_base
            if fresh:
                self._snapshot_checked = set()
                self._snapshot_xinfo = {}
            self._snapshot_depth += 1
            try:
                yield
            finally:
                self._snapshot_depth -= 1
                if fresh:
                    self._snapshot_checked = set()
                    self._snapshot_xinfo = {}
            return
        if self.backend not in ("sqlite", "duckdb"):
            raise ValueError(f"Unsupported snapshot backend: {self.backend!r}")
        we_started = False
        if self.backend == "sqlite":
            if not getattr(self.conn, "in_transaction", False):
                self.conn.execute("BEGIN DEFERRED")
                we_started = True
                # A deferred transaction takes its snapshot at the first read.
                pinned = self.conn.execute("SELECT 1 FROM sqlite_master LIMIT 1")
                if pinned is not None:
                    pinned.fetchall()
        elif not self._write_depth:
            try:
                self.conn.execute("BEGIN TRANSACTION")
                we_started = True
            except Exception as error:
                # A single read inside the caller's own transaction uses it.
                if strict or "within a transaction" not in str(error):
                    raise
        savepoint = False
        if self.backend == "sqlite" and not we_started:
            # Inside the caller's transaction: a savepoint still undoes what
            # a failed read did (a column it added). DuckDB has none.
            try:
                self.conn.execute("SAVEPOINT smpl_read")
                savepoint = True
            except Exception:
                savepoint = False
        self._snapshot_depth = 1
        self._snapshot_base = 1 if caller_block else 0
        self._snapshot_checked = set()
        self._snapshot_xinfo = {}
        self._snapshot_saved = {}
        self._taints_recorded = set()
        counters = (self._own_changes, self._own_schema_changes)
        try:
            self._reconcile_pending_reads(owned=we_started)
            yield
            # A table this read changed (a column it added): recorded in the
            # read's own transaction, rolled back with it, for a reopen.
            if self._snapshot_saved and self._file_backed():
                self._seal_tables(self._snapshot_saved, wrote=False)
            if we_started:
                self.conn.execute("COMMIT")
            elif savepoint:
                self.conn.execute("RELEASE smpl_read")
            if not we_started:
                # The caller can still roll back what this read changed.
                self._remember_pending_reads()
        except BaseException:
            undone = False
            try:
                if we_started:
                    self.conn.execute("ROLLBACK")
                    undone = True
                elif savepoint:
                    self.conn.execute("ROLLBACK TO smpl_read")
                    self.conn.execute("RELEASE smpl_read")
                    undone = True
            except Exception:
                undone = False
            # A column the read added went with the rollback; where nothing
            # was rolled back (DuckDB inside the caller's transaction), the
            # table is compared before it is trusted again.
            for rel, state in self._snapshot_saved.items():
                self._restore_table_state(rel, state)
                if not undone:
                    self._verified_tokens.pop(rel, None)
            if undone:
                self._own_changes, self._own_schema_changes = counters
                self._record_taints_again(own_transaction=we_started)
            raise
        finally:
            self._taints_recorded = set()
            self._snapshot_depth = 0
            self._snapshot_base = 0
            self._snapshot_checked = set()
            self._snapshot_xinfo = {}
            self._snapshot_saved = {}

    @staticmethod
    def _state_signature(state: tuple[dict[str, Any], bool]) -> tuple[Any, Any, Any]:
        """The signature a table would show in the state the adapter saved:
        its definition, write counter and ``seen``."""
        fingerprint = state[0].get("_table_fingerprints")
        return (
            None if fingerprint is None else fingerprint[0],
            state[0].get("_audit_expected"),
            state[0].get("_audit_seen"),
        )

    def _current_signature(self, rel: str) -> tuple[Any, Any, Any]:
        """The signature of the state the adapter holds for ``rel`` now."""
        fingerprint = self._table_fingerprints.get(rel)
        return (
            None if fingerprint is None else fingerprint[0],
            self._audit_expected.get(rel),
            self._audit_seen.get(rel),
        )

    def _remember_pending(
        self, states: Mapping[str, tuple[dict[str, Any], bool]], *, write: bool
    ) -> None:
        """Keep what the adapter knew before an operation the caller may undo.

        For an operation inside a transaction the caller owns and the
        adapter did not commit (a read, or a write when ``commit()`` is a
        no-op): each one adds a link, the state before it and the signature
        of the state it left, so a rollback to any point between them is
        recognised (_reconcile_pending_reads). Tables the adapter does not
        track have nothing to restore.

        The chain is bounded: the oldest link (the state before the
        caller's transaction) and the newest ``_PENDING_KEEP``. Older links
        are merged into the oldest, so a rollback to a point between them
        matches nothing and refuses the table until it is reseeded.
        """
        for rel, state in states.items():
            if rel not in self._table_fingerprints:
                continue
            chain = self._pending_reads.setdefault(rel, [])
            chain.append((state, self._current_signature(rel), write))
            if len(chain) > _PENDING_KEEP + 1:
                chain[0:2] = [(chain[0][0], chain[1][1], chain[1][2])]

    def _remember_pending_reads(self) -> None:
        self._remember_pending(self._snapshot_saved, write=False)

    def _reconcile_pending_reads(
        self, *, owned: bool
    ) -> dict[str, tuple[int | None, int | None]]:
        """Match tables changed in the caller's transaction to the database.

        ``owned``: the adapter has just begun its own transaction, so the
        caller's has ended. A table as the last operation left it was kept
        (committed, once ``owned``). One as it was before some operation in
        the chain was rolled back to there, and what the adapter knew then
        is restored. Anything else is refused until it is reseeded.

        After a write the counter and ``seen`` alone place the table (one
        statement): ``seen`` moves only with the adapter's writes, and a
        rollback of any DDL since moves it back too. Returns the counter
        and ``seen`` it read of each table, as stored now.
        """
        pairs: dict[str, tuple[int | None, int | None]] = {}
        for rel, chain in list(self._pending_reads.items()):
            after, wrote = chain[-1][1], chain[-1][2]
            pair = self._audit_pair(rel) if rel in self._audit_expected else None
            if pair is not None:
                pairs[rel] = pair
            if wrote and pair is not None and pair == after[1:]:
                if owned:
                    del self._pending_reads[rel]
                continue
            now = (
                self._table_definition(rel),
                *(pair if pair is not None else (None, None)),
            )
            if now == after:
                if owned:
                    del self._pending_reads[rel]
                continue
            del self._pending_reads[rel]
            # Rolled-back statements still count in the adapter's own
            # change counters: no earlier token may vouch for any table.
            self._verified_tokens.clear()
            for index in range(len(chain) - 1, -1, -1):
                before = chain[index][0]
                if now == self._state_signature(before):
                    self._restore_table_state(rel, before)
                    if index and not owned:
                        # The links before it may still be rolled back.
                        self._pending_reads[rel] = chain[:index]
                    break
            else:
                self._restore_table_state(rel, chain[0][0])
                self._taint_table(rel)
        return pairs

    def _ensure_watermark_table(self) -> None:
        if not self._watermarks_initialized:
            self._own_ddl(
                'CREATE TABLE IF NOT EXISTS "_smpl_watermarks" ('
                '"stream_id" TEXT PRIMARY KEY, "watermark_lsn" TEXT)'
            )
            self._watermarks_initialized = True

    def get_watermark(self, stream_id: str = "default") -> str | None:
        self._ensure_watermark_table()
        cur = self.conn.execute(
            'SELECT "watermark_lsn" FROM "_smpl_watermarks" WHERE "stream_id" = ?',
            (str(stream_id),),
        )
        row = cur.fetchone()
        if row is None or row[0] is None:
            return None
        return str(row[0])

    def set_watermark(self, lsn: str, stream_id: str = "default") -> None:
        self._write_watermark(lsn, stream_id)

    def _write_watermark(self, lsn: str, stream_id: str = "default") -> None:
        lsn_str = str(lsn).strip()
        if not lsn_str:
            return
        self._ensure_watermark_table()
        current = self.get_watermark(stream_id)
        if current is not None and is_lsn_at_or_below_watermark(lsn_str, current):
            return
        self._current_batch_lsn = None
        self._own_dml(
            'DELETE FROM "_smpl_watermarks" WHERE "stream_id" = ?',
            (str(stream_id),),
        )
        self._own_dml(
            'INSERT INTO "_smpl_watermarks" ("stream_id", "watermark_lsn") VALUES (?, ?)',
            (str(stream_id), lsn_str),
        )
        if hasattr(self.conn, "commit"):
            self.conn.commit()

    def close(self) -> None:
        if self._owns_conn and self.conn is not None:
            self.conn.close()

    @staticmethod
    def _scalar_kind(value: Any) -> str:
        if value is None:
            return "null"
        if type(value) is bool:
            return "bool"
        if type(value) is int or isinstance(value, Decimal):
            return "number"
        if type(value) is str:
            return "text"
        if type(value) is float:
            return "float"
        return "unsupported"

    def _sql_predicate_safe(self, shape: QueryShape) -> bool:
        """Keep the legacy SQL fast path only with compatible seed evidence."""
        try:
            terms = shape.predicate.terms
        except ValueError:
            return False
        known = self._predicate_kinds.get(normalize_relation(shape.relation), {})
        for column, _op, literal in terms:
            if column not in known:
                return False
            kinds = known[column] - {"null"}
            kind = self._scalar_kind(literal)
            if "float" in kinds or kind == "float":
                raise FloatNotExact(
                    "Float predicate evidence is unsupported (float_not_exact)"
                )
            if "unsupported" in kinds or kind == "unsupported":
                raise SourceTypeRefused("Unsupported predicate evidence type")
            if literal is not None and kinds - {kind}:
                raise SourceTypeRefused(
                    "Incompatible predicate types; implicit SQL coercion is not admitted",
                    reason="incompatible_source_types",
                )
            if kind == "number":
                try:
                    self._check_decimal_storage(({column: Decimal(literal)},))
                except ValueError:
                    return False
        return True

    def _check_decimal_storage(self, rows: Iterable[Mapping[str, Any]]) -> None:
        """Refuse source values the declared backend column would round."""
        target = "NUMERIC" if self.backend == "sqlite" else "DECIMAL(38, 10)"
        for row in rows:
            for value in row.values():
                if not isinstance(value, Decimal):
                    continue
                if not value.is_finite():
                    raise ValueError("substrate_decimal_not_exactly_representable")
                try:
                    stored = self.conn.execute(
                        f"SELECT CAST(? AS {target})", (str(value),)
                    ).fetchone()[0]
                    exact = stored is not None and Decimal(str(stored)) == value
                except Exception as error:
                    raise ValueError(
                        "substrate_decimal_not_exactly_representable"
                    ) from error
                if not exact:
                    raise ValueError("substrate_decimal_not_exactly_representable")

    def create_and_seed_table(
        self,
        table_name: str,
        rows: Sequence[Mapping[str, Any]],
        *,
        columns: Sequence[str] | None = None,
        pk_col: str = "id",
    ) -> None:
        self._check_decimal_storage(rows)
        rel = normalize_relation(table_name)
        q_table = _quote_ident(rel)
        lower_rows = [{str(k).lower(): v for k, v in r.items()} for r in rows]

        col_order: list[str] = []
        if columns:
            for c in columns:
                c_low = str(c).lower()
                if c_low not in col_order:
                    col_order.append(c_low)
        for r in lower_rows:
            for k_low in r.keys():
                if k_low not in col_order:
                    col_order.append(k_low)

        if not col_order:
            col_order = [pk_col.lower()]

        dec_cols: set[str] = set()
        float_cols: set[str] = set()
        untyped_null_cols: set[str] = set()
        col_types: dict[str, str] = {}
        col_defs: list[str] = []
        for c in col_order:
            has_other = False
            has_decimal = False
            has_float = False
            has_int = False
            has_bool = False
            for r in lower_rows:
                v = r.get(c)
                if v is None:
                    continue
                if isinstance(v, bool):
                    has_bool = True
                elif isinstance(v, int):
                    has_int = True
                elif isinstance(v, Decimal):
                    has_decimal = True
                elif isinstance(v, float):
                    has_float = True
                else:
                    has_other = True

            if has_float:
                float_cols.add(c)
            if has_other:
                sql_t = "TEXT"
            elif has_decimal and not has_float:
                sql_t = "DECIMAL(38, 10)" if self.backend == "duckdb" else "NUMERIC"
                dec_cols.add(c)
            elif has_float:
                sql_t = "DOUBLE" if self.backend == "duckdb" else "REAL"
            elif has_int:
                sql_t = "BIGINT" if self.backend == "duckdb" else "INTEGER"
            elif has_bool:
                sql_t = "BOOLEAN" if self.backend == "duckdb" else "INTEGER"
            else:
                sql_t = "TEXT"
                untyped_null_cols.add(c)
            col_types[c] = sql_t
            col_defs.append(f"{_quote_ident(c)} {sql_t}")

        with self._write_transaction(rel):
            # With the table, or not at all: a reseed that fails leaves the
            # old rows described by the old metadata.
            self._predicate_kinds[rel] = {
                c: {self._scalar_kind(row.get(c)) for row in lower_rows}
                for c in col_order
            }
            self._table_columns[rel] = tuple(col_order)
            self._table_decimal_cols[rel] = dec_cols
            self._table_float_cols[rel] = float_cols
            self._table_untyped_null_cols[rel] = untyped_null_cols
            self._table_col_types[rel] = col_types
            self._unverified_tables.discard(rel)
            self._table_pk_cols[rel] = pk_col.lower()
            self._own_ddl(f"DROP TABLE IF EXISTS {q_table}")
            self._own_ddl(f"CREATE TABLE {q_table} ({', '.join(col_defs)})")

            if lower_rows:
                placeholders = ", ".join(["?"] * len(col_order))
                q_cols = ", ".join(_quote_ident(c) for c in col_order)
                insert_sql = f"INSERT INTO {q_table} ({q_cols}) VALUES ({placeholders})"
                batch = [
                    tuple(_db_bind_val(r.get(c)) for c in col_order) for r in lower_rows
                ]
                self.conn.executemany(insert_sql, batch)
                if self.backend == "sqlite":
                    self._own_changes += len(batch)
            if self.backend == "sqlite":
                self._install_write_audit(rel)
            # Inside the seeding transaction: exactly the rows just stored.
            self._rebaseline(rel)

    def _ensure_table_columns(self, rel: str, cols: Iterable[str]) -> None:
        if rel not in self._table_columns:
            return
        q_table = _quote_ident(rel)
        known_cols = list(self._table_columns[rel])
        untyped_null_cols = self._table_untyped_null_cols.setdefault(rel, set())
        col_types = self._table_col_types.setdefault(rel, {})
        changed = False
        for c_raw in cols:
            c = _fold_ident(c_raw)
            if c and c not in known_cols:
                _refuse_another_spelling(c, known_cols)
                if self._snapshot_depth and not self._write_depth:
                    self._snapshot_saved.setdefault(rel, self._save_table_state(rel))
                self._table_ddl(
                    rel, f"ALTER TABLE {q_table} ADD COLUMN {_quote_ident(c)} TEXT"
                )
                known_cols.append(c)
                untyped_null_cols.add(c)
                col_types[c] = "TEXT"
                changed = True
        if changed:
            self._table_columns[rel] = tuple(known_cols)
            self._finish_table_ddl(rel)

    def _promote_column_types_for_row(self, rel: str, row: Mapping[str, Any]) -> None:
        self._check_decimal_storage((row,))
        if rel not in self._table_columns:
            # Not seeded: the rows the adapter writes say nothing of the
            # rows already there, so no kind or exact-decimal mark is
            # recorded. Only a float mark, which refuses and never certifies.
            for column, value in row.items():
                if isinstance(value, float):
                    self._table_float_cols.setdefault(rel, set()).add(column)
            return
        kinds = self._predicate_kinds.setdefault(rel, {})
        for column, value in row.items():
            kinds.setdefault(column, set()).add(self._scalar_kind(value))
        q_table = _quote_ident(rel)
        dec_cols = self._table_decimal_cols.setdefault(rel, set())
        float_cols = self._table_float_cols.setdefault(rel, set())
        untyped_null_cols = self._table_untyped_null_cols.setdefault(rel, set())
        col_types = self._table_col_types.setdefault(rel, {})
        known_cols = (
            list(self._table_columns[rel]) if rel in self._table_columns else None
        )

        for c, v in row.items():
            if known_cols is not None and c not in known_cols:
                _refuse_another_spelling(c, known_cols)
                if v is None:
                    new_t = "TEXT"
                    untyped_null_cols.add(c)
                elif isinstance(v, bool):
                    new_t = "BOOLEAN" if self.backend == "duckdb" else "INTEGER"
                elif isinstance(v, Decimal):
                    new_t = "DECIMAL(38, 10)" if self.backend == "duckdb" else "NUMERIC"
                    if c not in float_cols:
                        dec_cols.add(c)
                elif isinstance(v, float):
                    new_t = "DOUBLE" if self.backend == "duckdb" else "REAL"
                    float_cols.add(c)
                elif isinstance(v, int):
                    new_t = "BIGINT" if self.backend == "duckdb" else "INTEGER"
                else:
                    new_t = "TEXT"
                self._table_ddl(
                    rel, f"ALTER TABLE {q_table} ADD COLUMN {_quote_ident(c)} {new_t}"
                )
                known_cols.append(c)
                self._table_columns[rel] = tuple(known_cols)
                col_types[c] = new_t
                continue

            if v is None:
                continue
            if c in untyped_null_cols:
                if isinstance(v, bool):
                    new_t = "BOOLEAN" if self.backend == "duckdb" else "INTEGER"
                elif isinstance(v, Decimal):
                    new_t = "DECIMAL(38, 10)" if self.backend == "duckdb" else "NUMERIC"
                    if c not in float_cols:
                        dec_cols.add(c)
                elif isinstance(v, float):
                    new_t = "DOUBLE" if self.backend == "duckdb" else "REAL"
                    float_cols.add(c)
                elif isinstance(v, int):
                    new_t = "BIGINT" if self.backend == "duckdb" else "INTEGER"
                else:
                    new_t = "TEXT"
                untyped_null_cols.discard(c)
                col_types[c] = new_t
                if new_t != "TEXT":
                    if self.backend == "duckdb":
                        self._table_ddl(
                            rel,
                            f"ALTER TABLE {q_table} ALTER COLUMN {_quote_ident(c)} "
                            f"TYPE {new_t} USING TRY_CAST({_quote_ident(c)} AS {new_t})",
                        )
                    else:
                        try:
                            self._table_ddl(
                                rel,
                                f"ALTER TABLE {q_table} DROP COLUMN {_quote_ident(c)}",
                            )
                            self._table_ddl(
                                rel,
                                f"ALTER TABLE {q_table} ADD COLUMN {_quote_ident(c)} {new_t}",
                            )
                        except Exception:
                            pass
            elif isinstance(v, Decimal) and c not in dec_cols and c not in float_cols:
                dec_cols.add(c)
                cur_t = col_types.get(c)
                if self.backend == "duckdb" and cur_t in ("BIGINT", "INTEGER", None):
                    new_t = "DECIMAL(38, 10)"
                    col_types[c] = new_t
                    self._table_ddl(
                        rel,
                        f"ALTER TABLE {q_table} ALTER COLUMN {_quote_ident(c)} "
                        f"TYPE {new_t} USING TRY_CAST({_quote_ident(c)} AS {new_t})",
                    )
            elif isinstance(v, float):
                # A float revokes exact-decimal eligibility for good: stored
                # beside verified decimals it is indistinguishable from them,
                # so an exact SUM over the column would invent a decimal.
                float_cols.add(c)
                dec_cols.discard(c)
                cur_t = col_types.get(c)
                if self.backend == "duckdb" and cur_t in (
                    "BIGINT",
                    "INTEGER",
                    "DECIMAL(38, 10)",
                ):
                    new_t = "DOUBLE"
                    col_types[c] = new_t
                    self._table_ddl(
                        rel,
                        f"ALTER TABLE {q_table} ALTER COLUMN {_quote_ident(c)} "
                        f"TYPE {new_t} USING TRY_CAST({_quote_ident(c)} AS {new_t})",
                    )
            elif not isinstance(v, (bool, int, float, Decimal)):
                cur_t = col_types.get(c)
                if cur_t is not None and cur_t != "TEXT":
                    dec_cols.discard(c)
                    col_types[c] = "TEXT"
                    if self.backend == "duckdb":
                        self._table_ddl(
                            rel,
                            f"ALTER TABLE {q_table} ALTER COLUMN {_quote_ident(c)} "
                            f"TYPE TEXT USING CAST({_quote_ident(c)} AS TEXT)",
                        )

    def apply_write_event(
        self,
        event: WriteEvent,
        *,
        pk_col: str | None = None,
        stream_id: str | None = None,
    ) -> None:
        eff_stream = stream_id or "default"
        evt_lsn = (
            str(event.boundary_clock).strip()
            if event.boundary_clock is not None and str(event.boundary_clock).strip()
            else None
        )
        evt_id = str(event.event_id) if event.event_id else "unknown"
        is_known_evt_id = evt_id not in _NON_UNIQUE_DEFAULT_EVENT_IDS

        if evt_lsn is not None and (
            stream_id is not None or self._watermarks_initialized
        ):
            cur_wm = self.get_watermark(eff_stream)
            is_fresh_batch_sibling = (
                cur_wm is not None
                and evt_lsn == cur_wm
                and self._current_batch_lsn == evt_lsn
                and is_known_evt_id
                and evt_id.startswith(f"wal_{evt_lsn}_")
                and evt_id not in self._applied_event_ids
            )
            if (
                cur_wm is not None
                and is_lsn_at_or_below_watermark(evt_lsn, cur_wm)
                and not is_fresh_batch_sibling
            ):
                self._current_batch_lsn = None
                return

        rel = normalize_relation(event.relation)
        q_table = _quote_ident(rel)
        eff_pk = (pk_col or self._table_pk_cols.get(rel, "id")).lower()
        old_row = {str(k).lower(): v for k, v in (event.old or {}).items()}
        new_row = {str(k).lower(): v for k, v in (event.new or {}).items()}

        op = (event.explicit_operation or "").upper()
        if not op:
            if not old_row and new_row:
                op = "INSERT"
            elif old_row and not new_row:
                op = "DELETE"
            elif old_row and new_row:
                op = "UPDATE"

        with self._write_transaction(rel):
            self._apply_row_change(rel, op, eff_pk, old_row, new_row)

        if is_known_evt_id:
            self._applied_event_ids.add(evt_id)
        if (
            evt_lsn is not None
            and not evt_lsn.lower().startswith("seq:")
            and parse_postgres_lsn(evt_lsn) is not None
            and (stream_id is not None or self._watermarks_initialized)
        ):
            self._write_watermark(evt_lsn, eff_stream)
            self._current_batch_lsn = evt_lsn

    def _apply_row_change(
        self,
        rel: str,
        op: str,
        eff_pk: str,
        old_row: Mapping[str, Any],
        new_row: Mapping[str, Any],
    ) -> None:
        """Store one row change and move the table's fingerprint by it."""
        q_table = _quote_ident(rel)
        q_pk = _quote_ident(eff_pk)
        # A table the adapter did not seed is not adopted: its stored rows
        # say nothing of the types they were written with, so it gains no
        # fingerprint or write counter here (see _require_verified_source).
        audited = rel in self._audit_expected
        fresh = self._fresh_audit.pop(rel, None)
        self._fresh_audit = {}
        if audited and not self._audit_matches(rel, objects=False, stored=fresh):
            # Written behind the adapter since it last looked.
            self._taint_table(rel)
        tracked = rel in self._table_fingerprints
        # Old SQLite (before 3.35) has no RETURNING: compare, write, then
        # re-take by a scan. Correct, but every write there costs two scans
        # of the table; the incremental path needs RETURNING.
        rescan = tracked and (
            self.backend == "sqlite" and sqlite3.sqlite_version_info < (3, 35, 0)
        )
        if rescan:
            self._verify_table(rel)
        incremental = tracked and not rescan

        def stored(sql: str, params: Sequence[Any]) -> list[int]:
            """Run a row statement; the hashes of the rows it returns."""
            if not incremental:
                self._own_dml(sql, params, audited=audited)
                return []
            if self.backend == "duckdb":
                rows = self._own_dml(
                    f"{sql} RETURNING {self._hash_sql(rel)}", params, returning=True
                )
                return [int(row[0]) for row in rows]
            rows = self._own_dml(
                f"{sql} RETURNING *", params, returning=True, audited=audited
            )
            return [self._row_hash(row) for row in rows]

        if op == "TRUNCATE":
            self._own_dml(f"DELETE FROM {q_table}", audited=audited)
            if tracked:
                definition = self._table_fingerprints[rel][0]
                self._table_fingerprints[rel] = (definition, 0, 0, 0)
        elif op == "INSERT" and new_row:
            self._promote_column_types_for_row(rel, new_row)
            self._finish_table_ddl(rel)
            cols = sorted(new_row.keys())
            q_cols = ", ".join(_quote_ident(c) for c in cols)
            placeholders = ", ".join(["?"] * len(cols))
            vals = tuple(_db_bind_val(new_row[c]) for c in cols)
            added = stored(
                f"INSERT INTO {q_table} ({q_cols}) VALUES ({placeholders})", vals
            )
            self._move_fingerprint(rel, added=added)
        elif op == "DELETE" and old_row:
            if eff_pk in old_row:
                deleted = stored(
                    f"DELETE FROM {q_table} WHERE {q_pk} = ?",
                    (_db_bind_val(old_row[eff_pk]),),
                )
                self._move_fingerprint(rel, removed=deleted)
        elif op == "UPDATE" and new_row:
            pk_val = old_row.get(eff_pk, new_row.get(eff_pk))
            if pk_val is not None:
                self._promote_column_types_for_row(rel, new_row)
                self._finish_table_ddl(rel)
                cols = sorted(new_row.keys())
                set_clause = ", ".join(f"{_quote_ident(c)} = ?" for c in cols)
                vals = tuple(_db_bind_val(new_row[c]) for c in cols) + (
                    _db_bind_val(pk_val),
                )
                removed: list[int] = []
                if incremental:
                    # The rows as stored before the update, in this transaction.
                    select = self._hash_sql(rel) if self.backend == "duckdb" else "*"
                    before = self.conn.execute(
                        f"SELECT {select} FROM {q_table} WHERE {q_pk} = ?",
                        (_db_bind_val(pk_val),),
                    ).fetchall()
                    removed = [
                        (
                            int(row[0])
                            if self.backend == "duckdb"
                            else self._row_hash(row)
                        )
                        for row in before
                    ]
                added = stored(
                    f"UPDATE {q_table} SET {set_clause} WHERE {q_pk} = ?", vals
                )
                self._move_fingerprint(rel, removed=removed, added=added)
        self._finish_table_ddl(rel)
        if rescan:
            self._rebaseline(rel)
        # The counter is read back with ``seen`` when the write transaction
        # records it (_seal_tables).

    def fetch_table_rows(
        self,
        table_name: str,
        *,
        preserve_types: bool = False,
        typed_columns: Iterable[str] | None = None,
        read_columns: Iterable[str] | None = None,
    ) -> list[dict[str, Any]]:
        with self._read_snapshot():
            return self._fetch_table_rows(
                table_name,
                preserve_types=preserve_types,
                typed_columns=typed_columns,
                read_columns=read_columns,
            )

    def _fetch_table_rows(
        self,
        table_name: str,
        *,
        preserve_types: bool = False,
        typed_columns: Iterable[str] | None = None,
        read_columns: Iterable[str] | None = None,
    ) -> list[dict[str, Any]]:
        """The rows of ``table_name``, checked and converted.

        ``read_columns``: the only columns the reading shapes use (a pool or
        join manager). The name and decimal checks then apply to those
        columns alone; the others are passed through as stored. Without it
        every column is checked (a whole-row reader).
        """
        rel = normalize_relation(table_name)
        self._audit_unobserved_writes((rel,))
        q_table = _quote_ident(rel)
        cur = self.conn.execute(f"SELECT * FROM {q_table}")
        described = [str(desc[0]) for desc in cur.description]
        # Read the rows now: a DuckDB connection holds one pending result,
        # and the checks below run catalog statements on it.
        raw_rows = cur.fetchall()
        own = self._table_columns.get(rel)
        if own is not None:
            # A seeded table's rows are keyed by the adapter's own spellings,
            # which its kinds, decimal marks and shapes use.
            spelled = {_stored_column_name(name): name for name in own}
            col_names = [
                spelled.get(_fold_ident(name), _fold_ident(name)) for name in described
            ]
        else:
            col_names = [_fold_ident(name) for name in described]
        # Each row is a dict by these names: two the adapter may read alike
        # would overwrite or stand in for each other.
        read: set[str] | None = None
        if read_columns is not None:
            wanted = set().union(*(_name_keys(c) for c in read_columns))
            read = {name for name in col_names if _name_keys(name) & wanted}
        self._require_distinct_names(col_names, read)
        dec_cols = self._table_decimal_cols.get(rel, set())
        relevant = (
            set(col_names)
            if typed_columns is None
            else {_fold_ident(c) for c in typed_columns}
        )
        kinds = self._predicate_kinds.get(rel, {})
        # Every read refuses a table written behind the adapter: its rows
        # are only ever read to be folded into a certified answer.
        self._require_verified_source(rel, relevant)
        if typed_columns is not None:
            # The rows are folded by the shape's own names: a name only the
            # SQL resolves is not read here (by_row_key).
            seeded = own is not None
            self._resolve_columns(
                typed_columns,
                col_names,
                missing_ok=seeded,
                own_names=seeded,
                by_row_key=True,
            )
        if preserve_types:
            for column in relevant:
                seen_kinds = kinds.get(column, set()) - {"null"}
                if len(seen_kinds) > 1:
                    message = (
                        "Incompatible predicate types; source type identity was coerced"
                    )
                    if "float" in seen_kinds:
                        # A float beside exact values is refused by name.
                        raise FloatNotExact(message)
                    raise SourceTypeRefused(message, reason="incompatible_source_types")
        out: list[dict[str, Any]] = []
        for raw_row in raw_rows:
            row_dict: dict[str, Any] = {}
            for c_name, val in zip(col_names, raw_row):
                if (
                    val is not None
                    and preserve_types
                    and c_name in relevant
                    and kinds.get(c_name, set()) - {"null"} == {"bool"}
                ):
                    if type(val) not in (bool, int) or val not in (0, 1):
                        raise SourceTypeRefused("Unverified boolean source evidence")
                    row_dict[c_name] = bool(val)
                elif val is not None and c_name in dec_cols:
                    try:
                        d_val = _stored_decimal(val)
                    except SourceTypeRefused:
                        if read is None or c_name in read:
                            raise
                        # Not read by any shape: passed through as stored.
                        row_dict[c_name] = val
                        continue
                    row_dict[c_name] = (
                        abs(d_val) if (d_val == 0 and d_val.is_signed()) else d_val
                    )
                else:
                    # A float stays a float on every path, typed or not: the
                    # exact folds refuse it by name (float_not_exact).
                    row_dict[c_name] = val
            out.append(row_dict)
        return out

    def _sql_col_for_predicate(
        self, rel: str, col_expr: str, col_name: str, lit: Any
    ) -> str:
        if (
            self.backend == "duckdb"
            and col_name.lower() in self._table_untyped_null_cols.get(rel, set())
        ):
            if isinstance(lit, bool):
                return f"TRY_CAST({col_expr} AS BOOLEAN)"
            if isinstance(lit, (int, float, Decimal)):
                return f"TRY_CAST({col_expr} AS DECIMAL(38, 10))"
        return col_expr

    def _sum_fn(self, relation: str, column: str | None) -> str:
        if self.backend != "sqlite":
            return "SUM"
        col = column.lower() if column is not None else None
        if col is not None and col in self._table_float_cols.get(relation, set()):
            return "SMPL_FLOAT_SUM"
        if col is not None and col in self._table_decimal_cols.get(relation, set()):
            return "SMPL_DEC_SUM"
        return "SMPL_STRICT_SUM"

    def build_group_state_sql(
        self, shape: QueryShape | MultiTableJoinShape
    ) -> tuple[str, list[str]]:
        if isinstance(shape, QueryShape):
            require_bound(shape)
            if shape.count_distinct or shape.topk is not None:
                raise ValueError("stateful_auxiliary_rows_required")
        sum_fn = "SMPL_DEC_SUM" if self.backend == "sqlite" else "SUM"
        if isinstance(shape, MultiTableJoinShape):
            if shape.membership is not None:
                raise ValueError("membership_requires_source_snapshot_rebuild")
            base_rel = normalize_relation(shape.base_relation)
            base_qual = shape.effective_base_qualifier
            qual_to_rel: dict[str, str] = {base_qual.lower(): base_rel}
            for j in shape.joins:
                qual_to_rel[j.effective_right_qualifier.lower()] = normalize_relation(
                    j.right_relation
                )

            rel_needed_cols: dict[str, list[str]] = {}
            for j in shape.joins:
                r_rel = normalize_relation(j.right_relation)
                l_rel = qual_to_rel.get(j.left_qualifier.lower(), base_rel)
                rel_needed_cols.setdefault(l_rel, []).append(j.left_key)
                rel_needed_cols.setdefault(r_rel, []).append(j.right_key)
            for q, c in shape.group_cols:
                rel_needed_cols.setdefault(
                    qual_to_rel.get(q.lower(), base_rel), []
                ).append(c)
            if shape.agg_col is not None:
                aq, ac = shape.agg_col
                rel_needed_cols.setdefault(
                    qual_to_rel.get(aq.lower(), base_rel), []
                ).append(ac)
            for q, c, _op, _lit in shape.predicate_terms:
                rel_needed_cols.setdefault(
                    qual_to_rel.get(q.lower(), base_rel), []
                ).append(c)
            for r_name, r_cols in rel_needed_cols.items():
                self._ensure_table_columns(r_name, r_cols)

            from_sql = f"{_quote_ident(base_rel)} AS {_quote_ident(base_qual)}"
            for j in shape.joins:
                r_rel = normalize_relation(j.right_relation)
                r_qual = j.effective_right_qualifier
                l_qual = j.left_qualifier.lower()
                l_rel = qual_to_rel.get(l_qual, base_rel)
                j_kw = "LEFT JOIN" if j.join_type == "LEFT" else "INNER JOIN"
                l_expr = f"{_quote_ident(l_qual)}.{_quote_ident(j.left_key)}"
                r_expr = f"{_quote_ident(r_qual)}.{_quote_ident(j.right_key)}"
                if self.backend == "duckdb":
                    l_untyped = j.left_key.lower() in self._table_untyped_null_cols.get(
                        l_rel, set()
                    )
                    r_untyped = (
                        j.right_key.lower()
                        in self._table_untyped_null_cols.get(r_rel, set())
                    )
                    if l_untyped and not r_untyped:
                        r_type = self._table_col_types.get(r_rel, {}).get(
                            j.right_key.lower(), "BIGINT"
                        )
                        l_expr = f"TRY_CAST({l_expr} AS {r_type})"
                    elif r_untyped and not l_untyped:
                        l_type = self._table_col_types.get(l_rel, {}).get(
                            j.left_key.lower(), "BIGINT"
                        )
                        r_expr = f"TRY_CAST({r_expr} AS {l_type})"
                from_sql += (
                    f" {j_kw} {_quote_ident(r_rel)} AS {_quote_ident(r_qual)} "
                    f"ON {l_expr} = {r_expr}"
                )

            select_exprs: list[str] = []
            group_exprs: list[str] = []
            group_col_keys: list[str] = []
            for idx, (q, c) in enumerate(shape.group_cols):
                q_expr = f"{_quote_ident(q)}.{_quote_ident(c)}"
                alias = f"g_{idx}"
                select_exprs.append(f"{q_expr} AS {_quote_ident(alias)}")
                group_exprs.append(q_expr)
                group_col_keys.append(alias)

            if shape.agg_fn in ("sum", "avg") and shape.agg_col is not None:
                aq, ac = shape.agg_col
                agg_rel = qual_to_rel.get(aq.lower(), base_rel)
                agg_expr = f"{_quote_ident(aq)}.{_quote_ident(ac)}"
                sum_fn = self._sum_fn(agg_rel, ac)
                sum_arg = (
                    f"TRY_CAST({agg_expr} AS DECIMAL(38, 10))"
                    if (
                        self.backend == "duckdb"
                        and ac.lower()
                        in self._table_untyped_null_cols.get(agg_rel, set())
                    )
                    else agg_expr
                )
                select_exprs.append(f"COALESCE({sum_fn}({sum_arg}), 0) AS sum_val")
                select_exprs.append(f"COUNT({agg_expr}) AS non_null_count")
            elif shape.agg_fn == "count" and shape.agg_col is not None:
                aq, ac = shape.agg_col
                agg_expr = f"{_quote_ident(aq)}.{_quote_ident(ac)}"
                select_exprs.append("0 AS sum_val")
                select_exprs.append(f"COUNT({agg_expr}) AS non_null_count")
            else:
                select_exprs.append("0 AS sum_val")
                select_exprs.append("COUNT(*) AS non_null_count")
            select_exprs.append("COUNT(*) AS row_count")

            where_parts: list[str] = []
            for q, c, op, lit in shape.predicate_terms:
                sql_op = "=" if op == "==" else op
                pred_rel = qual_to_rel.get(q.lower(), base_rel)
                col_expr = self._sql_col_for_predicate(
                    pred_rel, f"{_quote_ident(q)}.{_quote_ident(c)}", c, lit
                )
                where_parts.append(f"{col_expr} {sql_op} {_format_sql_literal(lit)}")

            sql = f"SELECT {', '.join(select_exprs)} FROM {from_sql}"
            if where_parts:
                sql += f" WHERE {' AND '.join(where_parts)}"
            if group_exprs:
                sql += f" GROUP BY {', '.join(group_exprs)}"
            return sql, group_col_keys

        rel = normalize_relation(shape.relation)
        req_cols = list(shape.group_cols)
        if shape.agg_col is not None:
            req_cols.append(shape.agg_col)
        req_cols.extend(shape.predicate_cols)
        self._ensure_table_columns(rel, req_cols)

        q_table = _quote_ident(rel)
        select_exprs = []
        group_exprs = []
        group_col_keys = []
        for c in shape.group_cols:
            c_low = c.lower()
            select_exprs.append(_quote_ident(c_low))
            group_exprs.append(_quote_ident(c_low))
            group_col_keys.append(c_low)

        input_sql = _quote_ident(shape.agg_col) if shape.agg_col else "1"
        if shape.aggregate_filter is not None:
            input_sql = shape.aggregate_filter.to_sql(
                shape.agg_col,
                dialect=self.backend,
                column=lambda c, lit: self._sql_col_for_predicate(
                    rel, _quote_ident(c), c, lit
                ),
            )
        if shape.agg_fn in ("sum", "avg"):
            sum_fn = self._sum_fn(rel, shape.agg_col)
            sum_arg = (
                f"TRY_CAST({input_sql} AS DECIMAL(38, 10))"
                if self.backend == "duckdb"
                and shape.agg_col in self._table_untyped_null_cols.get(rel, set())
                else input_sql
            )
            select_exprs.append(f"COALESCE({sum_fn}({sum_arg}), 0) AS sum_val")
            select_exprs.append(f"COUNT({input_sql}) AS non_null_count")
        elif shape.agg_fn == "count":
            select_exprs.append("0 AS sum_val")
            select_exprs.append(f"COUNT({input_sql}) AS non_null_count")
        else:
            select_exprs.append("0 AS sum_val")
            select_exprs.append("COUNT(*) AS non_null_count")
        select_exprs.append("COUNT(*) AS row_count")

        where_parts = [
            predicate_sql(
                shape.predicate.expression,
                dialect=self.backend,
                column=lambda c, lit: self._sql_col_for_predicate(
                    rel, _quote_ident(c), c, lit
                ),
            )
        ]

        sql = f"SELECT {', '.join(select_exprs)} FROM {q_table}"
        if where_parts:
            sql += f" WHERE {' AND '.join(where_parts)}"
        if group_exprs:
            sql += f" GROUP BY {', '.join(group_exprs)}"
        return sql, group_col_keys

    def _normalize_group_val(
        self, val: Any, *, is_decimal_col: bool = False, is_float_col: bool = False
    ) -> Any:
        if val is not None and is_float_col:
            # INTEGER affinity reads an integral float back as an int; the
            # column's sticky float taint refuses it like the exact fold does.
            raise FloatNotExact("Boolean and float group keys are unsupported")
        if val is not None and is_decimal_col and isinstance(val, str):
            try:
                val = Decimal(val)
            except Exception:
                pass
        if isinstance(val, float):
            if not is_decimal_col:
                # Same refusal as the exact fold's group keys.
                return _checked_group_atom(val)
            # A verified decimal column read back through NUMERIC affinity.
            val = Decimal(repr(val))
        return _normalize_group_atom(val)

    def query_group_state(
        self, shape: QueryShape | MultiTableJoinShape
    ) -> dict[Any, tuple[Decimal, int, int]]:
        # One snapshot: the audit, the provenance checks and the read agree.
        with self._read_snapshot():
            return self._query_group_state(shape)

    def _query_group_state(
        self, shape: QueryShape | MultiTableJoinShape
    ) -> dict[Any, tuple[Decimal, int, int]]:
        if isinstance(shape, QueryShape):
            require_bound(shape)
        self._audit_unobserved_writes(
            (shape.relation,) if isinstance(shape, QueryShape) else shape.relations()
        )
        if isinstance(shape, QueryShape):
            # Adapter-observed provenance, not storage affinity: SQLite stores
            # the string "2" in an INTEGER column as 2, which the exact fold
            # refuses as non-numeric evidence.
            s_rel = normalize_relation(shape.relation)
            self._require_verified_source(
                s_rel, shape.required_evidence() | shape.predicate_cols
            )
            # After the provenance checks, before the type checks: a missing
            # column reads as a string literal, which they would misname.
            self._require_catalog_columns(s_rel, self._shape_columns(shape)[s_rel])
            if shape.agg_fn in ("sum", "avg"):
                for column in shape.aggregate_cols:
                    self._require_exact_aggregate(s_rel, column)
            for column in shape.group_cols:
                self._require_group_kinds(s_rel, column)
        else:
            self._require_join_provenance(shape)
        if isinstance(shape, QueryShape) and (
            shape.aggregate_filter is not None or not self._sql_predicate_safe(shape)
        ):
            # Native SQL coercion and literal evaluation need not implement
            # the admitted exact/type-strict predicate profile. Cold reads
            # of these shapes use the same validated contribution fold.
            rows = self.fetch_table_rows(
                shape.relation,
                preserve_types=True,
                typed_columns=shape.predicate_cols
                | frozenset(shape.group_cols)
                | (
                    shape.aggregate_cols
                    if shape.agg_fn in ("sum", "avg")
                    else frozenset()
                ),
            )
            cache = AggregateCache.from_rows(shape, rows)
            return dict(cache._group_state)
        sql, group_col_keys = self.build_group_state_sql(shape)
        cur = self.conn.execute(sql)
        rows = cur.fetchall()
        num_g = len(group_col_keys)
        is_grouped = num_g > 0
        group_stats: dict[Any, tuple[Decimal, int, int]] = {}
        if not is_grouped:
            group_stats[()] = (Decimal(0), 0, 0)

        group_is_dec: list[bool] = []
        group_is_float: list[bool] = []
        if isinstance(shape, MultiTableJoinShape):
            for q, c in shape.group_cols:
                g_rel = shape.qualifier_to_relation(q)
                group_is_dec.append(
                    c.lower() in self._table_decimal_cols.get(g_rel, set())
                )
                group_is_float.append(
                    c.lower() in self._table_float_cols.get(g_rel, set())
                )
        else:
            s_rel = normalize_relation(shape.relation)
            s_dec_cols = self._table_decimal_cols.get(s_rel, set())
            s_float_cols = self._table_float_cols.get(s_rel, set())
            for c in shape.group_cols:
                group_is_dec.append(c.lower() in s_dec_cols)
                group_is_float.append(c.lower() in s_float_cols)

        for raw in rows:
            g_vals = tuple(
                self._normalize_group_val(
                    v,
                    is_decimal_col=(
                        group_is_dec[idx] if idx < len(group_is_dec) else False
                    ),
                    is_float_col=(
                        group_is_float[idx] if idx < len(group_is_float) else False
                    ),
                )
                for idx, v in enumerate(raw[:num_g])
            )
            raw_sum = raw[num_g]
            raw_nn = int(raw[num_g + 1] or 0)
            raw_rc = int(raw[num_g + 2] or 0)
            if not is_grouped and raw_rc == 0:
                continue
            # A float SUM (SQLite REAL column) is refused, not converted.
            if raw_sum == _FLOAT_SUM_REFUSED:
                raise FloatNotExact(
                    "Float SUM/AVG evidence is not exact (float_not_exact)"
                )
            if raw_sum == _TEXT_SUM_REFUSED:
                raise SourceTypeRefused(
                    "Non-numeric SUM/AVG evidence is unsupported (invalid_evidence_type)"
                )
            if isinstance(raw_sum, str):
                raw_sum = Decimal(raw_sum)
            sum_dec = _to_decimal(raw_sum) if raw_sum is not None else Decimal(0)
            if not is_grouped:
                g_key: Any = ()
            elif num_g == 1:
                g_key = g_vals[0]
            else:
                g_key = g_vals
            group_stats[g_key] = (sum_dec, raw_nn, raw_rc)
        return group_stats

    fetch_group_state = query_group_state

    def rebuild_aggregate_cache(
        self, shape: QueryShape | MultiTableJoinShape
    ) -> AggregateCache:
        self.cold_rebuild_count += 1
        if isinstance(shape, QueryShape) and shape.count_distinct:
            require_bound(shape)
            return AggregateCache.from_rows(
                shape,
                self.fetch_table_rows(
                    shape.relation,
                    preserve_types=True,
                    typed_columns=shape.required_evidence(),
                ),
            )
        stats = self.query_group_state(shape)
        return AggregateCache.from_group_state(shape, stats)

    def rebuild_topk_cache(self, cache: TopKCache) -> TopKCache:
        self.cold_rebuild_count += 1
        # Invalidate before fetching: source/type preflight can itself fail.
        cache.invalidate()
        require_bound(cache.shape)
        cache.rebuild(
            self.fetch_table_rows(
                cache.shape.relation,
                preserve_types=True,
                typed_columns=cache.shape.required_evidence(),
            )
        )
        return cache

    @overload
    def process_or_rebuild(
        self,
        shape: QueryShape,
        cache: TopKCache,
        event: WriteEvent,
        *,
        apply_to_substrate: bool = False,
        pk_col: str | None = None,
    ) -> tuple[Decision, TopKCache, bool]: ...

    @overload
    def process_or_rebuild(
        self,
        shape: QueryShape,
        cache: AggregateCache,
        event: WriteEvent,
        *,
        apply_to_substrate: bool = False,
        pk_col: str | None = None,
    ) -> tuple[Decision, AggregateCache, bool]: ...

    @overload
    def process_or_rebuild(
        self,
        shape: QueryShape,
        cache: SortedMultisetExtremumCache,
        event: WriteEvent,
        *,
        apply_to_substrate: bool = False,
        pk_col: str | None = None,
    ) -> tuple[Decision, SortedMultisetExtremumCache, bool]: ...

    def process_or_rebuild(
        self,
        shape: QueryShape,
        cache: AggregateCache | SortedMultisetExtremumCache | TopKCache,
        event: WriteEvent,
        *,
        apply_to_substrate: bool = False,
        pk_col: str | None = None,
    ) -> tuple[
        Decision, AggregateCache | SortedMultisetExtremumCache | TopKCache, bool
    ]:
        """
        Certify and process `event` against `(shape, cache)`.
        If `apply_to_substrate=True`, first applies `event` to the SQL substrate.
        When the boundary decision is `PRESERVE` or `REPAIR`, returns `(decision, cache, False)`.
        When the boundary decision is `INVALIDATE` or `UNSUPPORTED` (`REREAD`), executes
        a grouped cold rebuild on the SQL substrate and returns `(decision, rebuilt_cache, True)`.

        If that rebuild refuses the source evidence (`SourceTypeRefused`, of which
        `FloatNotExact` covers a float SUM/AVG value, group key, predicate value,
        join key or extremum value), the query is not cacheable: the cache is
        emptied and unseeded (aggregate and extremum caches also get
        `cache.uncacheable_reason` naming the refusal: `"float_not_exact"`,
        `"invalid_evidence_type"`, `"incompatible_source_types"`, ...; a top-k
        cache is left invalidated), and `(UNSUPPORTED reason, cache,
        False)` is returned, with reason `"uncacheable_float_aggregate"` for float
        evidence and `"uncacheable_source_type"` otherwise. The caller answers
        from the origin query and must not read the cache's values, which certify
        nothing. Later events on a marked aggregate or extremum cache never
        PRESERVE or REPAIR it; they rebuild, and a clean rebuild clears the mark.
        """
        if apply_to_substrate:
            self.apply_write_event(event, pk_col=pk_col)

        if isinstance(cache, TopKCache):
            if cache.shape != shape:
                raise ValueError("topk_shape_mismatch")
            decision = cache.process(event)
            if decision.kind in (DecisionKind.PRESERVE, DecisionKind.REPAIR):
                return decision, cache, False
            try:
                self.rebuild_topk_cache(cache)
            except SourceTypeRefused as refused:
                # rebuild_topk_cache invalidated the cache before fetching.
                return _uncacheable(decision, refused), cache, False
            return decision, cache, True

        if isinstance(cache, SortedMultisetExtremumCache):
            decision = cache.process(event)
            if decision.kind in (DecisionKind.PRESERVE, DecisionKind.REPAIR):
                return decision, cache, False
            try:
                self.rebuild_extremum_cache(cache)
            except SourceTypeRefused as refused:
                # rebuild_extremum_cache emptied and invalidated the cache.
                cache.uncacheable_reason = refused.reason
                return _uncacheable(decision, refused), cache, False
            cache.uncacheable_reason = None
            return decision, cache, True

        decision = process_event(shape, cache, event)
        if decision.kind in (DecisionKind.PRESERVE, DecisionKind.REPAIR):
            return decision, cache, False

        try:
            rebuilt = self.rebuild_aggregate_cache(shape)
        except SourceTypeRefused as refused:
            cache._drop_state(refused.reason)
            return _uncacheable(decision, refused), cache, False
        cache.uncacheable_reason = None
        cache.values = dict(rebuilt.values)
        cache._group_state = dict(rebuilt._group_state)
        cache._distinct_counts = {
            key: dict(counts) for key, counts in rebuilt._distinct_counts.items()
        }
        cache._count_distinct = rebuilt._count_distinct
        cache._having = rebuilt._having
        cache._feature_identity = rebuilt._feature_identity
        cache._from_rows = True
        return decision, cache, True

    def rebuild_join_manager(self, manager: JoinCacheManager) -> AggregateCache:
        self.cold_rebuild_count += 1
        # The provenance checks and the reads share one snapshot, so a write
        # behind the adapter cannot land between them.
        with self._read_snapshot():
            try:
                self._require_join_provenance(manager.shape)
                membership = manager.shape.membership is not None
                if membership:
                    manager.aux_state.is_invalidated = True
                    manager.cache.values.clear()
                    manager.cache._group_state.clear()
                    manager.cache._from_rows = False
                tables = {}
                for rel in manager.shape.relations():
                    # Only the columns the shape reads are evidence: an
                    # unrelated column of the table refuses nothing.
                    columns = (
                        manager.shape.table_required_evidence(
                            rel, manager.aux_state.pk_col_for(rel)
                        )
                        if membership
                        else set().union(
                            *manager.shape.table_dependency_set(rel).values()
                        )
                    )
                    tables[rel] = self.fetch_table_rows(
                        rel,
                        preserve_types=membership,
                        typed_columns=columns,
                        read_columns=columns,
                    )
            except SourceTypeRefused as refused:
                # Refused while checking or fetching: no value older than
                # the refusal stays servable.
                manager.aux_state.is_invalidated = True
                _mark_uncacheable(manager.cache, refused.reason)
                raise
        manager.rebuild(tables)
        return manager.cache

    def rebuild_shared_join_pool(
        self,
        pool: SharedJoinAuxPool,
        *,
        only_invalidated: bool = False,
        shape_names: Iterable[str] | None = None,
        preserve_telemetry: bool = True,
    ) -> dict[str, AggregateCache]:
        """
        Rebuild `pool` (either all shapes or only invalidated / specified shapes when
        `only_invalidated=True` or `shape_names` is provided) from the current SQL
        substrate snapshot.
        """
        if not only_invalidated and shape_names is None:
            self.cold_rebuild_count += 1
            all_rels = sorted(
                {rel for shape in pool.shapes for rel in shape.relations()}
            )
            with self._read_snapshot():
                tables, fetch_refused = self._pool_tables(pool, all_rels)
                self._rebuild_pool_checked(
                    pool,
                    {s.name for s in pool.shapes},
                    lambda: pool.rebuild(
                        tables,
                        preserve_telemetry=preserve_telemetry,
                        only_invalidated=False,
                    ),
                    fetch_refused,
                )
            return pool.caches

        target_names: set[str] = set()
        if only_invalidated:
            target_names.update(pool.invalidated_queries)
        resolved_shape_names: tuple[str, ...] | None = None
        if shape_names is not None:
            resolved_shape_names = tuple(
                n.name if isinstance(n, MultiTableJoinShape) else str(n)
                for n in shape_names
            )
            for name_str in resolved_shape_names:
                if name_str not in pool.caches:
                    raise KeyError(f"Unknown shape {name_str!r}")
                target_names.add(name_str)

        if not target_names:
            return pool.caches

        self.cold_rebuild_count += 1
        needed_rels = sorted(
            {
                rel
                for shape in pool.shapes
                if shape.name in target_names
                for rel in shape.relations()
            }
        )
        with self._read_snapshot():
            tables, fetch_refused = self._pool_tables(pool, needed_rels)
            self._rebuild_pool_checked(
                pool,
                target_names,
                lambda: pool.rebuild(
                    tables,
                    preserve_telemetry=preserve_telemetry,
                    only_invalidated=only_invalidated,
                    shape_names=resolved_shape_names,
                ),
                fetch_refused,
            )
        return pool.caches

    def _pool_tables(
        self, pool: SharedJoinAuxPool, relations: Iterable[str]
    ) -> tuple[dict[str, list[dict[str, Any]]], dict[str, SourceTypeRefused]]:
        """Rows for a pool rebuild, inside the caller's snapshot.

        A table written behind the adapter contributes no rows. The rows are
        checked on the columns the pool's shapes read. A relation whose
        fetch is refused contributes no rows either: every shape reading it
        is refused for that reason (returned by shape name), whether or not
        it is rebuilt now. Provenance is checked per shape, on the columns
        each reads, by ``_rebuild_pool_checked``: the shapes it refuses are
        emptied, and the sibling shapes still rebuild from the same snapshot.
        """
        relations = [normalize_relation(rel) for rel in relations]
        self._audit_unobserved_writes(relations)
        tables: dict[str, list[dict[str, Any]]] = {}
        refused: dict[str, SourceTypeRefused] = {}
        for rel in relations:
            readers = [s for s in pool.shapes if rel in s.relations()]
            pk_col = pool.aux_state.pk_col_for(rel)
            read: set[str] = set()
            for s in readers:
                read |= s.table_required_evidence(rel, pk_col) | s.table_fingerprint(
                    rel
                )
            tables[rel] = []
            if rel in self._unverified_tables:
                continue
            try:
                tables[rel] = self.fetch_table_rows(
                    rel, typed_columns=(), read_columns=read
                )
            except SourceTypeRefused as error:
                for s in readers:
                    refused.setdefault(s.name, error)
        return tables, refused

    def _rebuild_pool_checked(
        self,
        pool: SharedJoinAuxPool,
        names: set[str],
        rebuild: Callable[[], Any],
        fetch_refused: Mapping[str, SourceTypeRefused],
    ) -> Any:
        """Run a pool rebuild, then refuse the shapes whose provenance fails.

        Sibling shapes keep their fresh caches; refused shapes (``fetch_refused``
        by the row fetch, the others by provenance or by their own rebuild)
        are emptied, invalidated and named in the raised ``SourceTypeRefused``.
        Whatever the rebuild raises, no refused shape is left valid, and after
        an error that names no shape, no shape the rebuild touched is either.
        """
        refused: dict[str, SourceTypeRefused] = dict(fetch_refused)
        for shape in pool.shapes:
            if shape.name in names and shape.name not in refused:
                try:
                    self._require_join_provenance(shape)
                except SourceTypeRefused as error:
                    refused[shape.name] = error
        try:
            result = rebuild()
        except BaseException as error:
            by_shape = getattr(error, "refused_shapes", None)
            if isinstance(error, SourceTypeRefused) and by_shape:
                # Refused by their own rebuild (the pool emptied them); the
                # siblings rebuilt.
                for name, shape_error in by_shape.items():
                    refused.setdefault(name, shape_error)
            else:
                # Nothing says which shapes it left stale: none stays valid.
                pool._drop_shapes(sorted(names - refused.keys()), error)
                # The pool's own seed check rejects float/bool join keys with
                # a ValueError; when a shape was already refused, that
                # refusal is the one reported.
                if not refused or not isinstance(
                    error, (SourceTypeRefused, ValueError)
                ):
                    for name in sorted(refused):
                        pool._drop_shapes([name], refused[name])
                    raise
            result = None
        if refused:
            # Each refused shape keeps its own reason.
            for name in sorted(refused):
                pool._drop_shapes([name], refused[name])
            raise _pool_refusal(refused)
        return result

    def rebuild_pool_shape(
        self,
        pool: SharedJoinAuxPool,
        shape_or_name: str | MultiTableJoinShape,
        *,
        preserve_telemetry: bool = True,
    ) -> AggregateCache:
        """
        Rebuild a single registered `shape_or_name` on `pool` by fetching only that
        shape's participating relations from the SQL substrate.
        """
        name = (
            shape_or_name.name
            if isinstance(shape_or_name, MultiTableJoinShape)
            else str(shape_or_name)
        )
        target_shape: MultiTableJoinShape | None = None
        for s in pool.shapes:
            if s.name == name:
                target_shape = s
                break
        if target_shape is None:
            raise KeyError(f"Unknown shape {name!r}")
        self.cold_rebuild_count += 1
        with self._read_snapshot():
            tables, fetch_refused = self._pool_tables(
                pool, sorted(target_shape.all_relations)
            )
            rebuilt: AggregateCache = self._rebuild_pool_checked(
                pool,
                {name},
                lambda: pool.rebuild_shape(
                    target_shape, tables, preserve_telemetry=preserve_telemetry
                ),
                fetch_refused,
            )
        return rebuilt

    def oracle_tables_provider(
        self, relations: Sequence[str] | None = None
    ) -> Callable[[], dict[str, list[dict[str, Any]]]]:
        """
        Return a callable suitable for `SharedJoinAuxPool.ingest_wal(..., oracle_tables_provider=...)`
        or `WalStreamProcessor(..., oracle_tables_provider=...)` that fetches the
        committed table snapshot from this SQL substrate on cold-rebuild boundaries.
        """

        def _provider() -> dict[str, list[dict[str, Any]]]:
            self.cold_rebuild_count += 1
            target_rels = (
                [normalize_relation(r) for r in relations]
                if relations is not None
                else sorted(self._table_columns.keys())
            )
            # fetch_table_rows refuses a table written behind the adapter,
            # inside this snapshot: the caller folds whole rows.
            with self._read_snapshot():
                return {rel: self.fetch_table_rows(rel) for rel in target_rels}

        return _provider

    def build_extremum_window_sql(
        self, ext_cache: SortedMultisetExtremumCache
    ) -> tuple[str, list[str]]:
        shape = ext_cache.shape
        if shape.predicate.has_text_pattern:
            for row in self.fetch_table_rows(shape.relation):
                shape.predicate.matches(row)
        rel = normalize_relation(shape.relation)
        q_table = _quote_ident(rel)
        agg_col = (shape.agg_col or "").lower()
        if not agg_col:
            raise ValueError("SortedMultisetExtremumCache requires shape.agg_col")
        self._ensure_table_columns(
            rel,
            [
                *shape.group_cols,
                agg_col,
                *shape.predicate_cols,
            ],
        )
        q_agg = _quote_ident(agg_col)

        group_col_keys = [gc.lower() for gc in shape.group_cols]
        group_exprs = [_quote_ident(gc) for gc in group_col_keys]
        direction = "ASC" if ext_cache.agg_fn == "min" else "DESC"
        if self.backend == "sqlite":
            order_expr = f"CAST({q_agg} AS TEXT) COLLATE SMPL_EXTREMUM_CMP {direction}"
        else:
            order_expr = f"{q_agg} {direction}"

        partition_clause = (
            f"PARTITION BY {', '.join(group_exprs)} " if group_exprs else ""
        )
        where_parts = [f"{q_agg} IS NOT NULL"]
        where_parts.append(
            predicate_sql(
                shape.predicate.expression,
                dialect=self.backend,
                column=lambda c, lit: self._sql_col_for_predicate(
                    rel, _quote_ident(c), c, lit
                ),
            )
        )

        inner_select = [
            *group_exprs,
            f"{q_agg} AS __agg_val",
            f"ROW_NUMBER() OVER ({partition_clause}ORDER BY {order_expr}) AS __rn",
            f"COUNT(*) OVER ({partition_clause.strip()}) AS __grp_cnt",
        ]
        inner_sql = (
            f"SELECT {', '.join(inner_select)} FROM {q_table} "
            f"WHERE {' AND '.join(where_parts)}"
        )
        outer_cols = [*group_exprs, "__agg_val", "__rn", "__grp_cnt"]
        sql = f"SELECT {', '.join(outer_cols)} FROM ({inner_sql}) AS __win"
        if ext_cache.max_window_per_group is not None:
            sql += f" WHERE __rn <= {int(ext_cache.max_window_per_group) + 1}"
        order_tail = ", ".join([*group_exprs, "__rn"]) if group_exprs else "__rn"
        sql += f" ORDER BY {order_tail}"
        return sql, group_col_keys

    def rebuild_extremum_cache(
        self, ext_cache: SortedMultisetExtremumCache
    ) -> SortedMultisetExtremumCache:
        self.cold_rebuild_count += 1
        try:
            with self._read_snapshot():
                self._rebuild_extremum_cache(ext_cache)
        except BaseException:
            ext_cache.values.clear()
            ext_cache._windows.clear()
            ext_cache._group_counts.clear()
            ext_cache._truncated_groups.clear()
            ext_cache._truncation_bound.clear()
            ext_cache.is_invalidated = True
            raise
        # Clean on either path (the SQL window path does not go through
        # ``ext_cache.rebuild``): an earlier refusal no longer holds.
        ext_cache.uncacheable_reason = None
        return ext_cache

    def _rebuild_extremum_cache(
        self, ext_cache: SortedMultisetExtremumCache
    ) -> SortedMultisetExtremumCache:
        shape = ext_cache.shape
        require_bound(shape)
        rel = normalize_relation(shape.relation)
        self._audit_unobserved_writes((rel,))
        self._require_verified_source(
            rel, shape.required_evidence() | shape.predicate_cols
        )
        self._require_catalog_columns(rel, shape.required_evidence())
        agg_col = (shape.agg_col or "").lower()
        # Outside a verified decimal column a text value is compared by SQL
        # as text; the fold would read numeric text as a number.
        text_values = agg_col not in self._table_decimal_cols.get(rel, set())
        if (
            not agg_col
            or shape._has_unparsed_predicate
            or not self._sql_predicate_safe(shape)
        ):
            rows = self.fetch_table_rows(
                shape.relation,
                preserve_types=True,
                typed_columns=shape.required_evidence(),
            )
            if text_values:
                for row in rows:
                    _refuse_numeric_text(row.get(agg_col))
                _refuse_mixed_extremum(
                    (shape.extract_group_key(row), row.get(agg_col)) for row in rows
                )
            ext_cache.rebuild(rows)
            return ext_cache

        dec_cols = self._table_decimal_cols.get(rel, set())
        float_cols = self._table_float_cols.get(rel, set())
        sql, group_col_keys = self.build_extremum_window_sql(ext_cache)
        cur = self.conn.execute(sql)
        fetched = cur.fetchall()

        ext_cache.values.clear()
        ext_cache._windows.clear()
        ext_cache._group_counts.clear()
        ext_cache._truncated_groups.clear()
        ext_cache._truncation_bound.clear()
        ext_cache.is_invalidated = False
        ext_cache._from_rows = True

        num_g = len(group_col_keys)
        k_limit = ext_cache.max_window_per_group

        # Every value is converted and checked before any is compared.
        windows: list[tuple[Any, Any, Any, int, int]] = []
        for raw in fetched:
            group_row: dict[str, Any] = {}
            for c_name, val in zip(group_col_keys, raw[:num_g]):
                if val is not None and c_name in dec_cols:
                    group_row[c_name] = _stored_decimal(val)
                else:
                    group_row[c_name] = self._normalize_group_val(
                        val, is_float_col=c_name in float_cols
                    )
            g_key = shape.extract_group_key(group_row)

            raw_agg = raw[num_g]
            rn = int(raw[num_g + 1])
            grp_cnt = int(raw[num_g + 2])

            if text_values:
                _refuse_numeric_text(raw_agg)
            if raw_agg is not None and agg_col in float_cols:
                # Sticky taint, as for SUM: an integral float may read back
                # as an int, and the fold refuses float extremum values.
                raise FloatNotExact("Boolean and float extremum values are unsupported")
            if raw_agg is not None and agg_col in dec_cols:
                # A verified decimal read back through NUMERIC affinity.
                comp_v = _comparable_extremum_val(_stored_decimal(raw_agg))
            else:
                # A genuine float is refused (float_not_exact), as the exact
                # fold and the event path refuse it, never made a Decimal.
                comp_v = _comparable_extremum_val(raw_agg)
            windows.append((g_key, raw_agg, comp_v, rn, grp_cnt))
        if text_values:
            # A verified decimal column reads back as numbers and as text
            # (NUMERIC affinity): _stored_decimal converted each value.
            _refuse_mixed_extremum((g_key, raw_agg) for g_key, raw_agg, *_ in windows)
        for g_key, _, comp_v, rn, grp_cnt in windows:
            ext_cache._group_counts[g_key] = grp_cnt
            win = ext_cache._windows.setdefault(g_key, [])
            if k_limit is not None and rn > k_limit:
                ext_cache._truncated_groups.add(g_key)
                ext_cache._truncation_bound[g_key] = comp_v
            else:
                bisect.insort(win, comp_v)

        ext_cache._refresh_all_values()
        return ext_cache


ColdRebuildAdapter = ColdRebuildSubstrate

__all__ = [
    "ColdRebuildAdapter",
    "ColdRebuildSubstrate",
    "HAS_DUCKDB",
]
