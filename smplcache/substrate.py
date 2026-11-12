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
from collections.abc import Iterator
import contextlib
from decimal import Decimal
import importlib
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
        # The adapter owns the substrate's writes. On SQLite a write it did
        # not make is detected, on this connection through ``total_changes``
        # and from any other connection through ``PRAGMA data_version``, and
        # revokes exact-decimal SUM eligibility everywhere, for good: the lost
        # source types cannot be recovered, only refused. DuckDB has neither
        # counter, so there the guarantee covers adapter writes only.
        self._observed_changes: int = 0
        self._observed_data_version: int | None = None
        self._table_untyped_null_cols: dict[str, set[str]] = {}
        # The catalog objects each seeded name resolved to right after the
        # adapter's own DDL. Everything the adapter remembers about a table
        # (decimal and float columns, observed kinds) describes that object
        # only: a name now resolving to anything else (a view, a table
        # re-created behind the adapter, a trigger attached to it) verifies
        # nothing.
        self._table_catalog_identity: dict[str, tuple[tuple[str, ...], ...] | None] = {}
        # Seeded tables the adapter wrote or altered while they were not its
        # own: refused until seeded again.
        self._table_identity_revoked: set[str] = set()
        self._table_col_types: dict[str, dict[str, str]] = {}
        self._table_pk_cols: dict[str, str] = {}
        self._watermarks_initialized: bool = False
        self._applied_event_ids: set[str] = set()
        self._current_batch_lsn: str | None = None
        self.cold_rebuild_count: int = 0
        self._sync_observed_changes()

    def _data_version(self) -> int | None:
        if self.backend != "sqlite":
            return None
        try:
            row = self.conn.execute("PRAGMA data_version").fetchone()
        except Exception:
            return None
        return int(row[0]) if row else None

    def _sync_observed_changes(self) -> None:
        """Record the adapter's own writes as observed.

        Every caller audits first, so the counters never move past a write
        the adapter did not make.
        """
        self._observed_changes = int(getattr(self.conn, "total_changes", 0) or 0)
        self._observed_data_version = self._data_version()

    def _audit_unobserved_writes(self) -> None:
        """Revoke exact-decimal eligibility if rows changed behind the adapter."""
        changes = getattr(self.conn, "total_changes", None)
        if self.backend != "sqlite" or changes is None:
            return
        version = self._data_version()
        if int(changes) == self._observed_changes and (
            self._observed_data_version is None
            or version == self._observed_data_version
        ):
            return
        self._revoke_exact_provenance()
        self._sync_observed_changes()

    def _revoke_exact_provenance(self) -> None:
        """Withdraw exact-decimal eligibility everywhere, for good."""
        for rel, dec_cols in self._table_decimal_cols.items():
            self._table_float_cols.setdefault(rel, set()).update(dec_cols)
            kinds = self._predicate_kinds.get(rel, {})
            for column in dec_cols:
                kinds.setdefault(column, set()).add("float")
            dec_cols.clear()

    def _catalog_identity(self, rel: str) -> tuple[tuple[str, ...], ...] | None:
        """Every catalog object the relation's name resolves to or that is
        attached to it, with its DDL.

        On SQLite that is every ``sqlite_master`` row, main and temp (temp
        objects shadow main ones), named like the relation or whose
        ``tbl_name`` is the relation: triggers and indexes included. A
        trigger can rewrite values inside the adapter's own write, where the
        write audit counts its changes as the adapter's. DuckDB has no
        triggers; its indexes are listed, and defaults and generated columns
        are part of the table's DDL. ``None`` if the catalog cannot be read.
        """
        name = _quote_ident(normalize_relation(rel))[1:-1].lower()
        if self.backend == "sqlite":
            sql = " UNION ALL ".join(
                f"SELECT '{schema}', type, name, sql FROM {schema}.sqlite_master "
                "WHERE lower(name) = ? OR lower(tbl_name) = ?"
                for schema in ("main", "temp")
            )
            params: tuple[str, ...] = (name,) * 4
        else:
            sql = (
                "SELECT database_name || '.' || schema_name, 'table', table_name, "
                "sql FROM duckdb_tables() WHERE lower(table_name) = ? UNION ALL "
                "SELECT database_name || '.' || schema_name, 'view', view_name, "
                "sql FROM duckdb_views() WHERE lower(view_name) = ? "
                "AND NOT internal UNION ALL "
                "SELECT database_name || '.' || schema_name, 'index', index_name, "
                "sql FROM duckdb_indexes() WHERE lower(table_name) = ?"
            )
            params = (name,) * 3
        try:
            rows = self.conn.execute(sql, params).fetchall()
        except Exception:
            return None
        return tuple(sorted(tuple(str(x) for x in row) for row in rows))

    def _record_catalog_identity(self, rel: str) -> None:
        self._table_catalog_identity[rel] = self._catalog_identity(rel)
        self._table_identity_revoked.discard(rel)

    def _adapter_owns(self, rel: str) -> bool:
        """Whether ``rel`` still resolves to exactly the table the adapter made,
        with nothing attached to it that the adapter did not leave there."""
        rel = normalize_relation(rel)
        recorded = self._table_catalog_identity.get(rel)
        return (
            rel not in self._table_identity_revoked
            and recorded is not None
            and self._catalog_identity(rel) == recorded
        )

    def _adapter_ddl(self, rel: str, sql: str) -> None:
        """Run the adapter's own DDL on ``rel`` and record the table it leaves.

        DDL on a table that was already replaced behind the adapter does not
        make it the adapter's table again.
        """
        owned = self._adapter_owns(rel)
        self.conn.execute(sql)
        if owned:
            self._record_catalog_identity(rel)
        else:
            self._table_identity_revoked.add(rel)

    def _foreign_triggers(self, rel: str) -> bool:
        """Whether a trigger the adapter did not see at its last DDL is attached
        to ``rel`` (any trigger, if it never seeded ``rel``)."""
        current = self._catalog_identity(rel)
        if current is None:
            return True
        recorded = set(self._table_catalog_identity.get(rel) or ())
        return any(row[1] == "trigger" and row not in recorded for row in current)

    def _guard_adapter_write(self, rel: str) -> None:
        """Run before the adapter's own write to ``rel``.

        A foreign trigger fires inside that write, on any table, and the
        write audit counts its changes as the adapter's: exact-decimal
        eligibility is withdrawn everywhere. A seeded table written while it
        is not the adapter's stays refused until it is seeded again, even if
        the foreign object is later dropped. (SQLite only: DuckDB has no
        triggers, and no write audit.)
        """
        if self.backend != "sqlite":
            return
        if rel in self._table_columns and not self._adapter_owns(rel):
            self._table_identity_revoked.add(rel)
        if self._foreign_triggers(rel):
            self._revoke_exact_provenance()

    def _require_catalog_columns(self, rel: str, columns: Iterable[str]) -> None:
        """Refuse a column the shape reads that the relation does not have.

        SQLite reads a double-quoted unknown column as a string literal, so a
        missing column would be certified as its own name. The adapter's own
        table adds such a column as a NULL placeholder before it reads.
        """
        rel = normalize_relation(rel)
        if rel in self._table_columns and self._adapter_owns(rel):
            return
        declared = self._declared_column_types(rel)
        for column in columns:
            if _quote_ident(column)[1:-1].lower() not in declared:
                raise SourceTypeRefused(
                    "Column is not in the relation; its type cannot be verified "
                    "(unverified_column_type)",
                    reason="unverified_column_type",
                )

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

    def _require_adapter_tables(self, rels: Iterable[str]) -> None:
        """Refuse a seeded relation whose name no longer resolves to the
        adapter's table: its remembered provenance describes another object."""
        for rel in rels:
            rel = normalize_relation(rel)
            if rel in self._table_columns and not self._adapter_owns(rel):
                raise SourceTypeRefused(
                    "Relation was replaced behind the adapter; column types "
                    "cannot be verified (unverified_column_type)",
                    reason="unverified_column_type",
                )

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
        """Declared types of the relation's columns, as the engine reports them.

        Keyed by the lowercased stored column name. Read from the catalog on
        every call: a table re-created behind the adapter must not be judged
        by the types the adapter remembers. A catalog that cannot be read
        verifies nothing, so it is a refusal, never an empty answer.
        """
        table = _quote_ident(normalize_relation(rel))
        try:
            if self.backend == "sqlite":
                rows = [
                    (row[1], row[2])
                    for row in self.conn.execute(
                        # table_xinfo also lists generated columns.
                        f"PRAGMA table_xinfo({table})"
                    ).fetchall()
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
        return {str(name).lower(): str(type_name or "") for name, type_name in rows}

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
        the exact values it holds. A seeded name counts as the adapter's only
        while it still resolves to the table the adapter made.

        A column the catalog does not list is refused, except on the
        adapter's own table, which adds it as a NULL placeholder before the
        read.
        """
        stored = _quote_ident(column)[1:-1]
        declared = self._declared_column_types(rel).get(stored)
        seeded = normalize_relation(rel)
        if declared is None:
            if seeded in self._table_columns and self._adapter_owns(seeded):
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
                and stored in self._table_untyped_null_cols.get(seeded, set())
                and not self._stored_value_kinds(rel, stored)
            ):
                return
            else:
                raise SourceTypeRefused(
                    "Non-numeric SUM/AVG evidence is unsupported "
                    "(invalid_evidence_type)"
                )
        elif not declared:
            if seeded in self._table_columns and self._adapter_owns(seeded):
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
        if self.backend == "sqlite":
            in_tx = getattr(self.conn, "in_transaction", False)
            we_started = False
            if not in_tx:
                self.conn.execute("BEGIN DEFERRED")
                we_started = True
            try:
                yield
                if we_started:
                    self.conn.execute("COMMIT")
            except BaseException:
                if we_started:
                    try:
                        self.conn.execute("ROLLBACK")
                    except Exception:
                        pass
                raise
        elif self.backend == "duckdb":
            we_started = False
            self.conn.execute("BEGIN TRANSACTION")
            we_started = True
            try:
                yield
                if we_started:
                    self.conn.execute("COMMIT")
            except BaseException:
                if we_started:
                    try:
                        self.conn.execute("ROLLBACK")
                    except Exception:
                        pass
                raise
        else:
            raise ValueError(f"Unsupported snapshot backend: {self.backend!r}")

    def _ensure_watermark_table(self) -> None:
        if not self._watermarks_initialized:
            self.conn.execute(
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
        self._audit_unobserved_writes()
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
        self.conn.execute(
            'DELETE FROM "_smpl_watermarks" WHERE "stream_id" = ?',
            (str(stream_id),),
        )
        self.conn.execute(
            'INSERT INTO "_smpl_watermarks" ("stream_id", "watermark_lsn") VALUES (?, ?)',
            (str(stream_id), lsn_str),
        )
        if hasattr(self.conn, "commit"):
            self.conn.commit()
        self._sync_observed_changes()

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
        self._audit_unobserved_writes()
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

        self._predicate_kinds[rel] = {
            c: {self._scalar_kind(row.get(c)) for row in lower_rows} for c in col_order
        }
        self._table_columns[rel] = tuple(col_order)
        self._table_decimal_cols[rel] = dec_cols
        self._table_float_cols[rel] = float_cols
        self._table_untyped_null_cols[rel] = untyped_null_cols
        self._table_col_types[rel] = col_types
        self._table_pk_cols[rel] = pk_col.lower()

        self.conn.execute(f"DROP TABLE IF EXISTS {q_table}")
        self.conn.execute(f"CREATE TABLE {q_table} ({', '.join(col_defs)})")
        self._record_catalog_identity(rel)

        if lower_rows:
            placeholders = ", ".join(["?"] * len(col_order))
            q_cols = ", ".join(_quote_ident(c) for c in col_order)
            insert_sql = f"INSERT INTO {q_table} ({q_cols}) VALUES ({placeholders})"
            batch = [
                tuple(_db_bind_val(r.get(c)) for c in col_order) for r in lower_rows
            ]
            self.conn.executemany(insert_sql, batch)

        if hasattr(self.conn, "commit"):
            self.conn.commit()
        self._sync_observed_changes()

    def _ensure_table_columns(self, rel: str, cols: Iterable[str]) -> None:
        if rel not in self._table_columns:
            return
        q_table = _quote_ident(rel)
        known_cols = list(self._table_columns[rel])
        untyped_null_cols = self._table_untyped_null_cols.setdefault(rel, set())
        col_types = self._table_col_types.setdefault(rel, {})
        changed = False
        for c_raw in cols:
            c = str(c_raw).lower()
            if c and c not in known_cols:
                self._adapter_ddl(
                    rel, f"ALTER TABLE {q_table} ADD COLUMN {_quote_ident(c)} TEXT"
                )
                known_cols.append(c)
                untyped_null_cols.add(c)
                col_types[c] = "TEXT"
                changed = True
        if changed:
            self._table_columns[rel] = tuple(known_cols)

    def _promote_column_types_for_row(self, rel: str, row: Mapping[str, Any]) -> None:
        self._check_decimal_storage((row,))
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
                self._adapter_ddl(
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
                        self._adapter_ddl(
                            rel,
                            f"ALTER TABLE {q_table} ALTER COLUMN {_quote_ident(c)} "
                            f"TYPE {new_t} USING TRY_CAST({_quote_ident(c)} AS {new_t})",
                        )
                    else:
                        try:
                            self._adapter_ddl(
                                rel,
                                f"ALTER TABLE {q_table} DROP COLUMN {_quote_ident(c)}",
                            )
                            self._adapter_ddl(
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
                    self._adapter_ddl(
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
                    self._adapter_ddl(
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
                        self._adapter_ddl(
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
        self._audit_unobserved_writes()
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

        if op in ("TRUNCATE", "INSERT", "DELETE", "UPDATE"):
            self._guard_adapter_write(rel)
        if op == "TRUNCATE":
            self.conn.execute(f"DELETE FROM {q_table}")
        elif op == "INSERT" and new_row:
            self._promote_column_types_for_row(rel, new_row)
            cols = sorted(new_row.keys())
            q_cols = ", ".join(_quote_ident(c) for c in cols)
            placeholders = ", ".join(["?"] * len(cols))
            vals = tuple(_db_bind_val(new_row[c]) for c in cols)
            self.conn.execute(
                f"INSERT INTO {q_table} ({q_cols}) VALUES ({placeholders})", vals
            )
        elif op == "DELETE" and old_row:
            if eff_pk in old_row:
                self.conn.execute(
                    f"DELETE FROM {q_table} WHERE {_quote_ident(eff_pk)} = ?",
                    (_db_bind_val(old_row[eff_pk]),),
                )
        elif op == "UPDATE" and new_row:
            pk_val = old_row.get(eff_pk, new_row.get(eff_pk))
            if pk_val is not None:
                self._promote_column_types_for_row(rel, new_row)
                cols = sorted(new_row.keys())
                set_clause = ", ".join(f"{_quote_ident(c)} = ?" for c in cols)
                vals = tuple(_db_bind_val(new_row[c]) for c in cols) + (
                    _db_bind_val(pk_val),
                )
                self.conn.execute(
                    f"UPDATE {q_table} SET {set_clause} WHERE {_quote_ident(eff_pk)} = ?",
                    vals,
                )

        if hasattr(self.conn, "commit"):
            self.conn.commit()

        if is_known_evt_id:
            self._applied_event_ids.add(evt_id)
        if (
            evt_lsn is not None
            and not evt_lsn.lower().startswith("seq:")
            and parse_postgres_lsn(evt_lsn) is not None
            and (stream_id is not None or self._watermarks_initialized)
        ):
            self._sync_observed_changes()
            self._write_watermark(evt_lsn, eff_stream)
            self._current_batch_lsn = evt_lsn
        self._sync_observed_changes()

    def fetch_table_rows(
        self,
        table_name: str,
        *,
        preserve_types: bool = False,
        typed_columns: Iterable[str] | None = None,
    ) -> list[dict[str, Any]]:
        self._audit_unobserved_writes()
        rel = normalize_relation(table_name)
        self._require_adapter_tables((rel,))
        q_table = _quote_ident(rel)
        cur = self.conn.execute(f"SELECT * FROM {q_table}")
        col_names = [str(desc[0]).lower() for desc in cur.description]
        if (
            typed_columns is not None
            and rel not in self._table_columns
            and not set(typed_columns) <= set(col_names)
        ):
            raise SourceTypeRefused(
                "Column is not in the relation; its type cannot be verified "
                "(unverified_column_type)",
                reason="unverified_column_type",
            )
        dec_cols = self._table_decimal_cols.get(rel, set())
        relevant = set(col_names) if typed_columns is None else set(typed_columns)
        kinds = self._predicate_kinds.get(rel, {})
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
        for raw_row in cur.fetchall():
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
                    d_val = Decimal(str(val))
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
        if isinstance(shape, QueryShape):
            require_bound(shape)
        self._audit_unobserved_writes()
        # First: a missing column reads as a string literal, which every later
        # type check would misname.
        for rel, columns in self._shape_columns(shape).items():
            self._require_catalog_columns(rel, columns)
        if isinstance(shape, QueryShape):
            # Adapter-observed provenance, not storage affinity: SQLite stores
            # the string "2" in an INTEGER column as 2, which the exact fold
            # refuses as non-numeric evidence.
            s_rel = normalize_relation(shape.relation)
            if shape.agg_fn in ("sum", "avg"):
                for column in shape.aggregate_cols:
                    self._require_exact_aggregate(s_rel, column)
            for column in shape.group_cols:
                self._require_group_kinds(s_rel, column)
        else:
            self._require_join_provenance(shape)
        # After the type checks (an observed float is named first): what the
        # adapter remembers (decimal columns read through SMPL_DEC_SUM) holds
        # only while each name still resolves to the table it made.
        self._require_adapter_tables(
            (shape.relation,)
            if isinstance(shape, QueryShape)
            else self._shape_relations(shape).values()
        )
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
        try:
            self._require_join_provenance(manager.shape)
        except SourceTypeRefused as refused:
            manager.aux_state.is_invalidated = True
            _mark_uncacheable(manager.cache, refused.reason)
            raise
        membership = manager.shape.membership is not None
        if membership:
            manager.aux_state.is_invalidated = True
            manager.cache.values.clear()
            manager.cache._group_state.clear()
            manager.cache._from_rows = False
        with self.consistent_snapshot():
            tables = {
                rel: (
                    self.fetch_table_rows(
                        rel,
                        preserve_types=True,
                        typed_columns=manager.shape.table_required_evidence(
                            rel, manager.aux_state.pk_col_for(rel)
                        ),
                    )
                    if membership
                    else self.fetch_table_rows(rel)
                )
                for rel in manager.shape.relations()
            }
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
            with self.consistent_snapshot():
                tables = {rel: self.fetch_table_rows(rel) for rel in all_rels}
            self._rebuild_pool_checked(
                pool,
                {s.name for s in pool.shapes},
                lambda: pool.rebuild(
                    tables,
                    preserve_telemetry=preserve_telemetry,
                    only_invalidated=False,
                ),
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
        with self.consistent_snapshot():
            tables = {rel: self.fetch_table_rows(rel) for rel in needed_rels}
        self._rebuild_pool_checked(
            pool,
            target_names,
            lambda: pool.rebuild(
                tables,
                preserve_telemetry=preserve_telemetry,
                only_invalidated=only_invalidated,
                shape_names=resolved_shape_names,
            ),
        )
        return pool.caches

    def _rebuild_pool_checked(
        self,
        pool: SharedJoinAuxPool,
        names: set[str],
        rebuild: Callable[[], Any],
    ) -> Any:
        """Run a pool rebuild, then refuse the shapes whose provenance fails.

        Sibling shapes keep their fresh caches; refused shapes are emptied,
        invalidated and named in the raised ``SourceTypeRefused``.
        """
        refused: dict[str, SourceTypeRefused] = {}
        for shape in pool.shapes:
            if shape.name in names:
                try:
                    self._require_join_provenance(shape)
                except SourceTypeRefused as error:
                    refused[shape.name] = error
        try:
            result = rebuild()
        except (SourceTypeRefused, ValueError):
            # The pool's own seed check rejects float/bool join keys with a
            # ValueError; when provenance already refused a shape, that
            # refusal is the one reported.
            if not refused:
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
        with self.consistent_snapshot():
            tables = {
                rel: self.fetch_table_rows(rel)
                for rel in sorted(target_shape.all_relations)
            }
        rebuilt: AggregateCache = self._rebuild_pool_checked(
            pool,
            {name},
            lambda: pool.rebuild_shape(
                target_shape, tables, preserve_telemetry=preserve_telemetry
            ),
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
            with self.consistent_snapshot():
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
        agg_col = (shape.agg_col or "").lower()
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
            ext_cache.rebuild(rows)
            return ext_cache

        rel = normalize_relation(shape.relation)
        self._require_adapter_tables((rel,))
        self._require_catalog_columns(rel, shape.required_evidence())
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

        for raw in fetched:
            group_row: dict[str, Any] = {}
            for c_name, val in zip(group_col_keys, raw[:num_g]):
                if val is not None and c_name in dec_cols:
                    group_row[c_name] = Decimal(str(val))
                else:
                    group_row[c_name] = self._normalize_group_val(
                        val, is_float_col=c_name in float_cols
                    )
            g_key = shape.extract_group_key(group_row)

            raw_agg = raw[num_g]
            rn = int(raw[num_g + 1])
            grp_cnt = int(raw[num_g + 2])

            if raw_agg is not None and agg_col in float_cols:
                # Sticky taint, as for SUM: an integral float may read back
                # as an int, and the fold refuses float extremum values.
                raise FloatNotExact("Boolean and float extremum values are unsupported")
            if raw_agg is not None and agg_col in dec_cols:
                # A verified decimal read back through NUMERIC affinity.
                comp_v = _comparable_extremum_val(Decimal(str(raw_agg)))
            else:
                # A genuine float is refused (float_not_exact), as the exact
                # fold and the event path refuse it, never made a Decimal.
                comp_v = _comparable_extremum_val(raw_agg)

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
