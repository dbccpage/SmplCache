# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""PostgreSQL 16 / wal2json-v1 production source with exported-snapshot alignment.

This profile refuses RLS, partitions, unlogged/temporary tables and unverified
types. TRUNCATE/DDL change the catalog fingerprint and gate reads immediately.
No hand-built fallback CDC is substituted for a missing native change stream.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from decimal import Decimal
import hashlib
import json
import logging
import re
import secrets
import threading
import time
from typing import Any, Callable, Iterator, Mapping

from smplcache.debezium import parse_postgres_lsn
from smplcache.production import (
    Authority,
    Identity,
    Lease,
    Limits,
    PostCommitError,
    ProductionError,
    Publisher,
    RedisMirror,
    _unique,
    control_origin_names,
    control_origin_rows,
    digest,
    encode,
    postgres_incarnation,
    require,
)
from smplcache.production_runtime import RuntimeCatalog, event_units, lsn_text

# Server-side cursor batch for the exported snapshot: one round trip per batch.
SNAPSHOT_ITERSIZE = 2000
# row_to_json spells a non-finite numeric as these strings.
NONFINITE_JSON = ("NaN", "Infinity", "-Infinity")

# A decoded commit not yet visible to new snapshots (see ``peek_many``).
COMMIT_NOT_VISIBLE = "source_commit_not_visible"
COMMIT_VISIBILITY_WAIT_SECONDS = 1.0


# A finite numeric below this magnitude is the one value whose exact wire
# encoding (Python's ``str(Decimal)``, exponent form) can be shorter than
# PostgreSQL's positional text; see ``snapshot_rows_sql``.
_EXPONENT_FORM_BELOW = "0.000001"


def snapshot_rows_sql(relation: str, numeric: list[str]) -> Any:
    """The snapshot query for ``relation``: one row per table row, with
    ``(payload, row_too_big, over_budget)``. The server keeps a running
    byte count and stops returning payloads once it exceeds ``budget``, so a
    fetch never carries more than the remaining snapshot budget.

    The running count is a lower bound of the exact accounting the client
    applies (``len(encode(row))``), so it never refuses a snapshot that
    accounting, and main's, accept. Proof, field by field: the typed codec
    writes ``[["str","k"],["<type>",v]]`` for PostgreSQL's ``"k":v`` (24 or
    more bytes longer), with the same digits for integers and for a numeric
    of magnitude 1e-6 or more, an ASCII-escaped string at least as long as
    PostgreSQL's UTF-8 one, and ``["NoneType",null]`` for NULL and for the
    non-finite ``"NaN"``/``"Infinity"`` (read as NULL). Only a numeric below
    1e-6 (``Decimal`` then prints the exponent form, at least 4 bytes) can be
    shorter, by at most its text length minus 28, which the count subtracts.

    Envelope: the payload bytes one relation's query returns are at most the
    remaining budget plus, for each numeric below 1e-6 they hold, its text
    beyond 28 bytes; each row is at most ``row_max``. The window frame is
    ``ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`` with no ``ORDER BY``
    or ``PARTITION BY``: a running sum over a scan, with no sort."""
    from psycopg import sql

    table = sql.SQL("{}.{}").format(*(sql.Identifier(p) for p in relation.split(".")))
    saved = sql.SQL(" + ").join(
        [sql.Literal(0)]
        + [
            sql.SQL(
                "CASE WHEN abs(t.{c}) < {below} THEN"
                " greatest(0, octet_length(t.{c}::text) - 28) ELSE 0 END"
            ).format(
                c=sql.Identifier(c), below=sql.Literal(Decimal(_EXPONENT_FORM_BELOW))
            )
            for c in numeric
        ]
    )
    return sql.SQL(
        "SELECT CASE WHEN NOT big AND running <= %(budget)s THEN j END,"
        " big, running > %(budget)s FROM ("
        "SELECT j, octet_length(j) > %(row_max)s AS big,"
        " sum(octet_length(j) - saved) OVER"
        " (ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running"
        " FROM (SELECT row_to_json(t)::text AS j, {saved} AS saved FROM {table} t) s"
        ") w"
    ).format(saved=saved, table=table)


def _fetch_batches(cursor: Any) -> Iterator[Any]:
    """Rows of a server-side cursor, ``SNAPSHOT_ITERSIZE`` per round trip."""
    while True:
        batch = cursor.fetchmany(SNAPSHOT_ITERSIZE)
        if not batch:
            return
        yield from batch


def xid_completed(xid: int, snapshot: str) -> bool:
    """Whether the 32-bit transaction id ``xid`` (wal2json's ``xid``) is
    complete in ``snapshot``, a ``pg_current_snapshot()::text`` value
    ``xmin:xmax:xip,...`` of 64-bit ids.

    ``xmax`` is one past the highest *completed* id, so an id at or above
    it is still in progress (it is not listed in ``xip``), and so is every
    id in ``xip``. The 32-bit id is widened by modular distance to the low
    32 bits of ``xmax`` (PostgreSQL keeps live ids within 2**31 of it)."""
    xmin_text, xmax_text, xip_text = snapshot.split(":")
    xmin, xmax = int(xmin_text), int(xmax_text)
    require(0 <= xmin <= xmax, "source_snapshot_unverified")
    ahead = (xid - xmax) % (1 << 32)
    if ahead < 1 << 31:
        return False  # xmax + ahead: at or after xmax, not completed
    full = xmax - ((1 << 32) - ahead)
    in_progress = {int(x) for x in xip_text.split(",")} if xip_text else set()
    return full < xmin or full not in in_progress


class SnapshotTables(dict[str, list[dict[str, Any]]]):
    """Snapshot rows by relation; ``poisoned`` maps a relation that held a
    NaN/Infinity numeric to those columns (the values are read as NULL)."""

    def __init__(self) -> None:
        super().__init__()
        self.poisoned: dict[str, set[str]] = {}


# How long a bootstrap waits for its slot's claim lock (another bootstrap of
# the same slot name holds it) before it refuses.
BOOTSTRAP_SLOT_LOCK_WAIT_MS = 5000


def bootstrap_slot_lock_key(slot: str) -> int:
    """Session advisory key every bootstrap of ``slot`` holds from before it
    checks for the slot until its cleanup has finished.

    Single-``bigint`` form: the first 8 bytes (big-endian, signed) of
    ``SHA-256("smplcache.bootstrap.v1.slot-lock:" + slot)``, a domain apart
    from the control init and pool keys and from any two-``int4`` key.
    Advisory locks are per database, as a logical slot is.
    """
    return int.from_bytes(
        hashlib.sha256(b"smplcache.bootstrap.v1.slot-lock:" + slot.encode()).digest()[
            :8
        ],
        "big",
        signed=True,
    )


@dataclass(frozen=True)
class IdleBoundary:
    """No admitted transactions were found through this flushed native LSN."""

    offset: int


class PeekedBatch(list[tuple[dict[str, Any], int]]):
    """Peeked ``(payload, offset)`` transactions, plus whether they drained
    the slot through the frontier read by that peek."""

    def __init__(
        self, transactions: list[tuple[dict[str, Any], int]], exhausted: bool
    ) -> None:
        super().__init__(transactions)
        self.exhausted = exhausted


# One GiB of WAL the worker has not yet confirmed: far above a healthy
# worker's lag, far below a typical disk, so reads stop trusting an abandoned
# or stuck consumer long before its slot fills the primary's volume.
DEFAULT_MAX_SLOT_LAG_BYTES = 1 << 30

_log = logging.getLogger(__name__)


def _context_scopes(catalog: RuntimeCatalog) -> dict[str, frozenset[str]]:
    """Context digest -> the relations of the bindings that carry it."""
    scopes: dict[str, frozenset[str]] = {}
    for binding in catalog.bindings:
        digest_ = binding.context.digest
        scopes[digest_] = scopes.get(digest_, frozenset()) | frozenset(
            binding.relations
        )
    return scopes


BACKEND_START_HIDDEN_WARNING = (
    "this PostgreSQL role is neither a superuser nor has pg_read_all_stats,"
    " so backend_start of the worker's session may be hidden from it (it is"
    " shown only to the worker's own role and roles that inherit it): strict"
    " reads may then refuse with source_owner_backend_unverifiable while the"
    " worker peeks the slot; GRANT pg_read_all_stats (or pg_monitor) to it"
)


# Advisory-lock key space of the owner lock. It is the two-``int4`` form,
# ``pg_advisory_lock(classid, objid)``, which PostgreSQL records in ``pg_locks``
# with ``objsubid = 2``. The control-row locks use the single-``bigint`` form
# (``objsubid = 1``), so no value of either can ever equal the other, whatever
# the hashes are. ``OWNER_LOCK_CLASS`` separates it from other two-int users.
OWNER_LOCK_CLASS = 0x534D4F4C
OWNER_LOCK_ATTEMPTS = 3


def owner_lock_key(slot: str, nonce: str) -> tuple[int, int]:
    """``(classid, objid)`` of the session lock of one claim of ``slot``.

    ``nonce`` is drawn fresh for every claim, so the key cannot be predicted
    or squatted in advance. Holding the lock proves nothing by itself: the
    key is visible in ``pg_locks`` while it is held, and any role can take it
    once the session that held it is gone. It only narrows which backend of
    the recorded role and pid can be exempted (see ``PostgresSource.health``).
    ``objid`` is a non-negative ``int4``.
    """
    blob = hashlib.sha256(f"smplcache.owner-lock.v2\0{slot}\0{nonce}".encode()).digest()
    return OWNER_LOCK_CLASS, int.from_bytes(blob[:4], "big") & 0x7FFFFFFF


class PostgresSource:
    def __init__(
        self,
        dsn: str,
        slot: str,
        relations: set[str],
        *,
        limits: Limits = Limits(),
        connect: Callable[..., Any] | None = None,
        persistent: bool = False,
        max_slot_lag_bytes: int = DEFAULT_MAX_SLOT_LAG_BYTES,
    ) -> None:
        """``max_slot_lag_bytes`` bounds how far the slot's consumer may be
        behind (WAL past ``confirmed_flush_lsn``): past it, reads and head
        attestation refuse with ``source_slot_lag_exceeded`` (an operator
        alert). The worker's own peek/recover path is exempt, so it keeps
        draining and the refusal clears once it has caught up. WAL held back
        by ``restart_lsn`` alone (a long transaction anywhere) is reported by
        ``slot_lag`` and never refuses a read."""
        require(bool(re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", slot)), "invalid_slot_name")
        require(
            type(max_slot_lag_bytes) is int and max_slot_lag_bytes > 0,
            "invalid_slot_lag_limit",
        )
        # PostgreSQL truncates an identifier to 63 bytes (NAMEDATALEN - 1),
        # so a longer schema or relation part would name another relation
        # than the one bound; it is refused before any query.
        require(
            bool(relations)
            and all(
                re.fullmatch(r"[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*", rel)
                and all(len(part.encode()) <= 63 for part in rel.split("."))
                for rel in relations
            ),
            "schema_qualified_relations_required",
        )
        if connect is None:
            import psycopg

            connect = psycopg.connect
        self.connect, self.dsn, self.slot = connect, dsn, slot
        self.relations, self.limits = frozenset(relations), limits
        self.persistent = persistent
        self.max_slot_lag_bytes = max_slot_lag_bytes
        self._session: Any = None
        self._lease: Lease | None = None
        self._authority: Authority | None = None
        self._guard = threading.RLock()
        self._control_origins: list[str] | None = None
        self._visibility_warned = False

    @contextmanager
    def connection(self, **kwargs: Any) -> Iterator[Any]:
        """Yield a source connection.

        With ``persistent=True`` (a single worker process), plain autocommit
        connections are reused; any failure discards the session. Replication
        and snapshot connections are always fresh.
        """
        if not (self.persistent and kwargs == {"autocommit": True}):
            conn = self.connect(self.dsn, connect_timeout=5, **kwargs)
            try:
                yield conn
            finally:
                conn.close()
            return
        with self._guard:
            if self._session is not None and not self._alive(self._session):
                # Killed by a source restart before this call used it. A
                # session that dies after this probe fails the call's first
                # statement and is discarded below; the next call reconnects.
                self._discard()
            if self._session is None:
                self._session = self.connect(
                    self.dsn, connect_timeout=5, autocommit=True
                )
                if self._lease is not None and self._authority is not None:
                    try:
                        self._claim_owner(self._session, self._lease, self._authority)
                    except BaseException:
                        self._discard()
                        raise
            conn = self._session
            try:
                yield conn
            except BaseException as exc:
                if not isinstance(exc, ProductionError):
                    self.close()
                raise

    @staticmethod
    def _alive(conn: Any) -> bool:
        try:
            conn.execute("SELECT 1").fetchone()
            return True
        except Exception:
            return False

    def _discard(self) -> None:
        try:
            self._session.close()
        except Exception:
            pass
        finally:
            self._session = None

    def close(self) -> None:
        with self._guard:
            if self._session is not None:
                try:
                    self._session.close()
                finally:
                    self._session = None

    def authority(self, namespace: str, *, persistent: bool = False) -> Authority:
        # Control state and source share one PostgreSQL incarnation. Promotion to
        # another timeline invalidates both readers and writers until reseeding.
        return Authority(
            lambda: self.connect(self.dsn, connect_timeout=5),
            namespace,
            postgres=True,
            limits=self.limits,
            persistent=persistent,
        )

    def _catalog(self, conn: Any) -> dict[str, Any]:
        require(
            160000
            <= int(conn.execute("SHOW server_version_num").fetchone()[0])
            < 170000,
            "postgres16_profile_required",
        )
        require(
            not conn.execute("SELECT pg_is_in_recovery()").fetchone()[0],
            "source_primary_required",
        )
        require(
            conn.execute("SHOW server_encoding").fetchone()[0] == "UTF8",
            "utf8_source_required",
        )
        require(
            conn.execute("SHOW wal_level").fetchone()[0] == "logical",
            "logical_wal_required",
        )
        catalog = {}
        for relation in sorted(self.relations):
            row = conn.execute(
                "SELECT oid::bigint, relfilenode::bigint, relkind, relpersistence, relreplident, relrowsecurity, relforcerowsecurity, relispartition FROM pg_class WHERE oid = to_regclass(%s)",
                (relation,),
            ).fetchone()
            require(row is not None, "source_relation_missing")
            require(
                row[2] == "r" and row[3] == "p" and not row[7],
                "partition_or_nonpersistent_origin_required",
            )
            require(row[4] == "f", "replica_identity_full_required")
            require(not row[5] and not row[6], "rls_origin_required")
            require(
                not conn.execute(
                    "SELECT EXISTS(SELECT 1 FROM pg_inherits WHERE inhrelid=%s OR inhparent=%s)",
                    (row[0], row[0]),
                ).fetchone()[0],
                "inherited_table_origin_required",
            )
            cols = conn.execute(
                "SELECT a.attname, t.typname, a.atttypmod, a.attnotnull, a.attgenerated, coalesce(c.collname, ''), a.attnum, t.oid::bigint, a.attcollation::bigint, coalesce(c.oid IN ('pg_catalog.\"C\"'::regcollation, 'pg_catalog.\"POSIX\"'::regcollation), false), c.collversion FROM pg_attribute a JOIN pg_type t ON t.oid=a.atttypid LEFT JOIN pg_collation c ON c.oid=a.attcollation WHERE a.attrelid=%s AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum",
                (row[0],),
            ).fetchall()
            require(bool(cols), "source_columns_required")
            for (
                name,
                typ,
                _,
                _,
                generated,
                _,
                _,
                type_oid,
                _,
                binary_collation,
                _,
            ) in cols:
                require(
                    bool(re.fullmatch(r"[a-z_][a-z0-9_]*", name)),
                    "source_column_identifier_unverified",
                )
                require(not generated, "generated_column_origin_required")
                require(
                    type_oid in (16, 20, 21, 23, 25, 1043, 1700),
                    "source_type_identity_unverified",
                )
                require(
                    typ
                    in ("int2", "int4", "int8", "numeric", "bool", "text", "varchar"),
                    "source_type_unverified",
                )
                require(
                    typ not in ("text", "varchar") or binary_collation,
                    "source_collation_unverified",
                )
            # The constraint oid makes a dropped and re-added constraint a
            # different schema for good, even with identical text: rows
            # written while it was gone were never checked by it.
            constraints = conn.execute(
                "SELECT contype, pg_get_constraintdef(oid), condeferrable, oid::bigint, convalidated FROM pg_constraint WHERE conrelid=%s ORDER BY contype, oid",
                (row[0],),
            ).fetchall()
            require(
                any(c[0] == "p" for c in constraints),
                "source_primary_key_required",
            )
            require(
                all(not c[2] for c in constraints if c[0] == "p"),
                "deferred_primary_key_origin_required",
            )
            primary_key = conn.execute(
                "SELECT a.attname FROM pg_index i CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(attnum, ord) JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum WHERE i.indrelid=%s AND i.indisprimary ORDER BY k.ord",
                (row[0],),
            ).fetchall()
            catalog[relation] = {
                "relation": list(row),
                "columns": [list(c) for c in cols],
                "constraints": [list(c) for c in constraints],
                "primary_key": [c[0] for c in primary_key],
            }
        return catalog

    def inspect(self) -> tuple[str, str]:
        with self.connection(autocommit=True) as conn:
            return postgres_incarnation(conn), digest(self._catalog(conn))

    def metadata(self) -> dict[str, Any]:
        """The verified catalog of the bound relations (columns, types, keys)."""
        with self.connection(autocommit=True) as conn:
            return self._catalog(conn)

    def validate_catalog(
        self, catalog: RuntimeCatalog, schema: str | None = None
    ) -> None:
        """Validate ``catalog`` against the live schema and arm its numeric
        guard from it. ``schema`` is the identity's schema fingerprint: the
        guard is only sound for the schema every later peek is checked
        against, so a live schema that differs is refused here."""
        with self.connection(autocommit=True) as conn:
            metadata = self._catalog(conn)
            require(
                schema is None or digest(metadata) == schema, "source_schema_changed"
            )
            catalog.validate_schema(metadata)
            catalog.set_numeric_guard(metadata)

    def assert_identity(self, identity: Identity) -> None:
        incarnation, schema = self.inspect()
        require(incarnation == identity.incarnation, "source_incarnation_changed")
        require(schema == identity.schema, "source_schema_changed")
        require(identity.stream == self.slot, "source_slot_mismatch")

    @contextmanager
    def snapshot(
        self,
        identity: Identity,
        keepalive: Callable[[], None] | None = None,
        *,
        authority: Authority | None = None,
    ) -> Iterator[tuple[SnapshotTables, int]]:
        """Create a NEW persistent slot and read its exact exported snapshot.

        The replication connection stays open until the snapshot transaction has
        finished. ``authority`` is the control authority the caller publishes
        the bootstrap generation to. If this attempt created the slot and then
        fails, the slot is dropped (it pins WAL forever otherwise) once its
        replication connection is closed and it is inactive, but only when
        the authority proves that this bootstrap did not commit. The
        exception type alone cannot prove that: a driver error or an
        ambiguous COMMIT can follow a commit, and the server may still be
        completing a COMMIT whose reply was lost. So the authority is read
        under its row lock (``Authority.settled``), which waits for any such
        transaction to end, and the slot is an orphan unless the document
        then carries this bootstrap's identity and a manifest at or past the
        slot's creation LSN.

        Never dropped: a slot this attempt did not provably create (a
        ``CREATE_REPLICATION_SLOT`` that failed is ownership-unknown even if
        the slot exists afterwards: another creator may have made it); a
        slot whose bootstrap committed or may have (``PostCommitError``, a
        durable manifest of this identity at its LSN, or an authority whose
        outcome cannot be settled in time); a slot that is no longer the
        incarnation this attempt created (the drop is one statement that
        also requires the slot's ``confirmed_flush_lsn`` to equal the
        consistent point creation returned, so a slot dropped and recreated
        under the name, or advanced since, is kept); and any slot when no
        ``authority`` is given, as before this cleanup existed. The one
        exception is a control row that the authority refuses to read
        because the source incarnation changed (``_settle_failed_bootstrap``):
        that generation is unusable whether or not it committed, and its slot
        is dropped. A slot this attempt created or may have created and
        kept, or could not drop, is reported as a ``bootstrap_slot_leaked``
        warning. Only ``Exception`` triggers the cleanup: an interrupt or
        process exit propagates at once.

        Every bootstrap of this slot name holds its claim lock
        (``bootstrap_slot_lock_key``) on a session of its own from before it
        checks for the slot until its cleanup is over, so compliant
        bootstraps of one slot never interleave. One that cannot get the
        claim within ``BOOTSTRAP_SLOT_LOCK_WAIT_MS`` refuses with
        ``bootstrap_slot_lock_timeout`` before touching the slot.

        ``keepalive`` is called between returned rows (the caller throttles
        it), so a snapshot made of many fetches can outlast one lease TTL.
        It is not called during one server fetch, nor while the slot is
        being created (PostgreSQL waits there for every open write
        transaction): an operation that outlasts the remaining lease is not
        renewed during it. Safety does not depend on it: the next renewal or
        the publish then fails by name (``stale_or_expired_owner``) and
        nothing is published. A NaN/Infinity numeric does not fail the
        snapshot: its relation and column are recorded in
        ``tables.poisoned`` and the value is read as NULL.

        Rows are fetched ``SNAPSHOT_ITERSIZE`` per round trip, and the server
        stops returning payloads once its running byte count passes what
        the snapshot may still accept (see :func:`snapshot_rows_sql` for the
        envelope), so one fetch never brings more than that to the client.
        """
        created: list[int | None] = []
        claim = self._claim_slot()
        try:
            try:
                with self._snapshot(identity, created, keepalive) as opened:
                    yield opened
            except PostCommitError:
                raise
            except Exception:
                if created and authority is not None:
                    self._settle_failed_bootstrap(identity, authority, created[-1])
                elif created:
                    self._leaked("no_authority")
                raise
        finally:
            try:
                claim.close()
            except Exception:
                pass

    def _claim_slot(self) -> Any:
        """A fresh session holding this slot's bootstrap claim lock.

        The lock is polled, not waited for, so a refusal is a named one.
        Closing the session releases it."""
        key = bootstrap_slot_lock_key(self.slot)
        conn: Any = self.connect(self.dsn, connect_timeout=5, autocommit=True)
        try:
            deadline = time.monotonic_ns() + BOOTSTRAP_SLOT_LOCK_WAIT_MS * 1_000_000
            while not conn.execute(
                "SELECT pg_try_advisory_lock(%s)", (key,)
            ).fetchone()[0]:
                require(time.monotonic_ns() < deadline, "bootstrap_slot_lock_timeout")
                time.sleep(0.02)
        except BaseException:
            conn.close()
            raise
        return conn

    def _settle_failed_bootstrap(
        self, identity: Identity, authority: Authority, offset: int | None
    ) -> None:
        """Drop the slot this attempt created unless its bootstrap is durable
        or the outcome cannot be established. Never raises."""
        if offset is None:
            # Created, but its reply (and so the consistent point that
            # identifies this incarnation of the slot) was never read. A
            # drop could not be bound to it: keep the slot.
            self._leaked("slot_incarnation_unknown")
            return
        try:
            doc: dict[str, Any] | None = authority.settled()[0]
        except ProductionError as exc:
            # The settled row and the live source disagree on the source
            # incarnation (a restore or promotion; the timeline part
            # changes at the first checkpoint after a promotion, which
            # can fall inside a bootstrap). Whether or not this bootstrap
            # committed, that generation is unusable: every read and
            # write of the row refuses it the same way, and only a new
            # bootstrap, which needs this slot name free, recovers. So
            # the slot is dropped even if its generation is durable.
            if str(exc) != "source_failover_requires_new_snapshot":
                self._leaked("bootstrap_outcome_unknown", exc)
                return
            doc = None
        except Exception as exc:
            self._leaked("bootstrap_outcome_unknown", exc)
            return
        if (
            doc is not None
            and doc["identity"] == identity.__dict__
            and doc["manifest"] is not None
            and doc["manifest"]["offset"] >= offset
        ):
            return
        self._drop_orphan_slot(offset)

    def _slot_exists(self) -> bool:
        with self.connection(autocommit=True) as conn:
            return (
                conn.execute(
                    "SELECT 1 FROM pg_replication_slots WHERE slot_name=%s",
                    (self.slot,),
                ).fetchone()
                is not None
            )

    def _leaked(self, reason: str, exc: BaseException | None = None) -> None:
        # Never the driver's message (it can carry connection details).
        _log.warning(
            "bootstrap_slot_leaked slot=%s reason=%s error=%s",
            self.slot,
            reason,
            "none" if exc is None else type(exc).__name__,
        )

    def _drop_orphan_slot(self, offset: int) -> None:
        """Drop the slot this attempt created; never masks the original
        failure. ``offset`` is the consistent point its creation returned,
        which an unused logical slot keeps as ``confirmed_flush_lsn``: the
        drop is one statement that requires both that and an inactive slot,
        so a slot replaced under the same name (or advanced since) is never
        dropped and is reported instead. Waits briefly for a walsender to
        release the slot, and reports a slot it could not drop."""
        lsn = lsn_text(offset)
        try:
            for _ in range(50):
                with self.connection(autocommit=True) as conn:
                    if (
                        conn.execute(
                            "SELECT pg_drop_replication_slot(slot_name)"
                            " FROM pg_replication_slots WHERE slot_name=%s"
                            " AND NOT active AND confirmed_flush_lsn = %s::pg_lsn",
                            (self.slot, lsn),
                        ).fetchone()
                        is not None
                    ):
                        return
                    row = conn.execute(
                        "SELECT active, confirmed_flush_lsn = %s::pg_lsn"
                        " FROM pg_replication_slots WHERE slot_name=%s",
                        (lsn, self.slot),
                    ).fetchone()
                if row is None:
                    return
                if row[1] is not True:
                    self._leaked("slot_replaced")
                    return
                time.sleep(0.1)
        except Exception as exc:
            self._leaked("drop_failed", exc)
            return
        self._leaked("slot_still_active")

    @contextmanager
    def _snapshot(
        self,
        identity: Identity,
        made: list[int | None],
        keepalive: Callable[[], None] | None = None,
    ) -> Iterator[tuple[SnapshotTables, int]]:
        """``made`` receives ``None`` as soon as this attempt has created the
        slot, then the slot's creation LSN once it is known. ``keepalive`` is
        as for :meth:`snapshot`; a refusal it or the byte bound raises is an
        ordinary failed bootstrap there (claim lock, settled cleanup)."""
        from psycopg import ClientCursor, OperationalError, errors, sql

        with self.connection(
            autocommit=True, replication="database", cursor_factory=ClientCursor
        ) as replication:
            system = replication.execute("IDENTIFY_SYSTEM").fetchone()
            with self.connection(autocommit=True) as inspect_conn:
                require(
                    postgres_incarnation(inspect_conn) == identity.incarnation,
                    "source_incarnation_changed",
                )
            require(
                str(system[0]) == identity.incarnation.split(":")[0],
                "source_incarnation_changed",
            )
            # Under the claim lock: a slot already there is never this
            # attempt's (an earlier attempt's kept slot, another consumer's,
            # or one of unknown ownership), so it is refused by name and
            # left alone rather than met by a duplicate-object error.
            require(not self._slot_exists(), "bootstrap_slot_exists")
            try:
                creation = replication.execute(
                    sql.SQL(
                        "CREATE_REPLICATION_SLOT {} LOGICAL wal2json (SNAPSHOT 'export')"
                    ).format(sql.Identifier(self.slot))
                )
            except errors.DuplicateObject:
                # Another creator took the name between the lookup and the
                # CREATE (one not under this claim lock: another database,
                # or a tool that does not take it). The reply is definite:
                # this command created nothing, so nothing is ours to drop.
                raise ProductionError("bootstrap_slot_exists") from None
            except OperationalError:
                # The connection can fail after the server created the slot,
                # but a slot that was not there before and is there now does
                # not prove that: another creator (one that does not take
                # the claim lock) may have made it, and this command's
                # duplicate-object reply may be what was lost. A slot
                # carries no creator identity, so ownership is unknown and
                # the slot is never dropped here; it is reported.
                try:
                    if self._slot_exists():
                        self._leaked("slot_creation_unknown")
                except Exception as exc:
                    self._leaked("slot_creation_unknown", exc)
                raise
            # The command succeeded, so the slot exists and is this attempt's,
            # whatever happens while its reply is read.
            made.append(None)
            slot_row = creation.fetchone()
            offset = parse_postgres_lsn(slot_row[1])
            require(offset is not None and slot_row[2], "exported_snapshot_required")
            made.append(offset)
            with self.connection() as conn:
                conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                conn.execute(
                    sql.SQL("SET TRANSACTION SNAPSHOT {}").format(
                        sql.Literal(slot_row[2])
                    )
                )
                metadata = self._catalog(conn)
                require(
                    digest(metadata) == identity.schema,
                    "snapshot_schema_changed",
                )
                tables = SnapshotTables()
                count = 0
                total_bytes = 0
                for relation in sorted(self.relations):
                    numeric = [
                        name
                        for name, typ, *_ in metadata[relation]["columns"]
                        if typ == "numeric"
                    ]
                    with conn.cursor(name="smpl_seed") as cursor:
                        cursor.execute(
                            snapshot_rows_sql(relation, numeric),
                            {
                                "row_max": self.limits.max_bytes,
                                # What this snapshot may still accept.
                                "budget": self.limits.max_bytes - total_bytes,
                            },
                        )
                        rows = []
                        for row in _fetch_batches(cursor):
                            if keepalive is not None:
                                keepalive()
                            count += 1
                            require(
                                count <= self.limits.max_nodes, "snapshot_row_limit"
                            )
                            require(not row[1], "snapshot_row_bytes_limit")
                            # The server stopped sending rows: what it has
                            # counted already exceeds what the exact
                            # accounting below could accept.
                            require(not row[2], "snapshot_bytes_limit")
                            value = json.loads(
                                row[0], parse_float=Decimal, object_pairs_hook=_unique
                            )
                            for name, typ, *_ in metadata[relation]["columns"]:
                                scalar = value[name]
                                if typ == "numeric" and scalar in NONFINITE_JSON:
                                    tables.poisoned.setdefault(relation, set()).add(
                                        name
                                    )
                                    value[name] = scalar = None
                                require(
                                    scalar is None
                                    or (
                                        type(scalar) is bool
                                        if typ == "bool"
                                        else (
                                            type(scalar) is str
                                            if typ in ("text", "varchar")
                                            else type(scalar) is int
                                            or isinstance(scalar, Decimal)
                                        )
                                    ),
                                    "source_value_type_unverified",
                                )
                            total_bytes += len(encode(value, self.limits).encode())
                            require(
                                total_bytes <= self.limits.max_bytes,
                                "snapshot_bytes_limit",
                            )
                            rows.append(value)
                        tables[relation] = rows
                encode(tables, self.limits)
                if offset is None:
                    raise ProductionError("exported_snapshot_required")
                yield tables, offset
                conn.commit()

    def bind_owner(self, lease: Lease, authority: Authority) -> None:
        """Make this worker's persistent session identifiable as the owner's.

        Every persistent session opened from now on is claimed before it is
        used: its backend (pid, start time and role) and a fresh lock nonce
        are recorded in the authority document under ``lease``, and the
        session takes the exclusive advisory lock of that nonce. ``health``
        then recognizes exactly that backend when it holds the slot while
        peeking, and does not mistake it for a competing consumer. A
        reconnect is a new backend: it is claimed and recorded again.

        Only a ``persistent=True`` source can be bound. A connection per call
        would be a different backend every time.
        """
        require(self.persistent, "owner_lock_requires_persistent_source")
        with self._guard:
            self._lease, self._authority = lease, authority
            if self._session is not None:
                # The next session is claimed for this lease.
                self._discard()

    def _claim_owner(self, conn: Any, lease: Lease, authority: Authority) -> None:
        # A fresh nonce per claim: nobody can hold this key yet, so a role
        # squatting an earlier claim's key cannot stop a reconnect. A lost
        # draw (a 31-bit collision or a lucky guess) simply draws again.
        for _ in range(OWNER_LOCK_ATTEMPTS):
            nonce = secrets.token_hex(16)
            if conn.execute(
                "SELECT pg_try_advisory_lock(%s, %s)", owner_lock_key(self.slot, nonce)
            ).fetchone()[0]:
                break
        else:
            raise ProductionError("source_owner_lock_unavailable")
        pid, started_us, role = conn.execute(
            "SELECT pid, (extract(epoch FROM backend_start) * 1000000)::bigint, usesysid::bigint"
            " FROM pg_stat_activity WHERE pid = pg_backend_pid()"
        ).fetchone()
        # One control write per source session, never per read. It fails if
        # the lease is no longer this worker's, and the session is discarded.
        authority.record_holder(
            lease,
            {"pid": pid, "started_us": started_us, "role": role, "nonce": nonce},
        )

    _SLOT_SQL = (
        "SELECT plugin, slot_type, database, active, restart_lsn::text,"
        " confirmed_flush_lsn::text, wal_status,"
        " pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::text,"
        " pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::text"
        " FROM pg_replication_slots WHERE slot_name=%s"
    )

    # The slot, whether its active backend is the recorded owner's, and its
    # unconfirmed WAL, in one statement: the backend is judged against the
    # same ``active_pid`` this row reports, so the slot cannot change hands
    # between two reads, and a read pays one round trip for all of it.
    _HEALTH_SQL = (
        "SELECT s.plugin, s.slot_type, s.database, s.active, s.restart_lsn::text,"
        " s.confirmed_flush_lsn::text, s.wal_status,"
        # 'owner': the recorded backend; 'hidden': the recorded pid, role and
        # lock, but this role may not see its start time. pg_locks is
        # scanned only while the slot is active.
        " CASE WHEN s.active THEN (SELECT CASE WHEN a.backend_start IS NULL"
        " THEN 'hidden' ELSE 'owner' END"
        " FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid"
        " WHERE l.pid = s.active_pid AND l.pid = %s AND a.usesysid = %s::oid"
        " AND (a.backend_start IS NULL OR"
        " (extract(epoch FROM a.backend_start) * 1000000)::bigint = %s)"
        " AND l.locktype = 'advisory' AND l.granted AND l.mode = 'ExclusiveLock'"
        " AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())"
        " AND l.classid = %s::oid AND l.objid = %s::oid AND l.objsubid = 2"
        " LIMIT 1) END,"
        " pg_wal_lsn_diff(pg_current_wal_lsn(), s.confirmed_flush_lsn)::text"
        " FROM pg_replication_slots s WHERE s.slot_name = %s"
    )

    def health(
        self,
        identity: Identity,
        durable_offset: int,
        holder: Mapping[str, Any] | None = None,
        *,
        enforce_lag: bool = True,
    ) -> None:
        """Refuse unless the slot can serve ``durable_offset`` without a gap,
        no foreign consumer holds it, and its consumer is at most
        ``max_slot_lag_bytes`` behind.

        ``holder`` is the live lease's recorded source backend, if any. An
        active slot is refused unless its backend is that one: the same pid,
        the same role, the same start time, and holding the lock of the
        recorded nonce. The start time separates it from a later backend that
        reuses the pid. PostgreSQL hides ``backend_start`` of other roles'
        sessions from a role without ``pg_read_all_stats``: a reader that
        cannot see it cannot tell the recorded backend from a later one with
        the same pid and role, so it refuses with
        ``source_owner_backend_unverifiable`` instead of exempting it. Give
        the reader's role ``pg_read_all_stats`` (or ``pg_monitor``).

        Holding the lock alone proves nothing: its key is public while held
        and any role can take it once the owner's session is gone. The
        recorded pid, role and start time are what another backend cannot
        copy.

        The lag bound is on WAL past ``confirmed_flush_lsn``: how stale the
        consumer is. WAL retained behind ``restart_lsn`` is not staleness (a
        long-running transaction anywhere holds it back while the worker is
        fully caught up); ``slot_lag`` reports it and nothing refuses on it.
        ``enforce_lag=False`` skips only that bound. The worker's own peek
        and recovery use it: refusing to consume could never shrink the lag.
        """
        self.assert_identity(identity)
        with self.connection(autocommit=True) as conn:
            key = owner_lock_key(self.slot, holder["nonce"]) if holder else (None, None)
            row = conn.execute(
                self._HEALTH_SQL,
                (
                    holder["pid"] if holder else None,
                    holder["role"] if holder else None,
                    holder["started_us"] if holder else None,
                    *key,
                    self.slot,
                ),
            ).fetchone()
            require(
                row is not None and row[0] == "wal2json" and row[1] == "logical",
                "source_slot_lost_or_incompatible",
            )
            require(
                row[2] == conn.execute("SELECT current_database()").fetchone()[0],
                "foreign_slot_database",
            )
            # An active slot is the owner's only if its backend is the one
            # the live lease recorded, and this role can see that it is.
            require(
                not row[3] or row[7] in ("owner", "hidden"),
                "source_slot_competing_consumer",
            )
            require(
                not row[3] or row[7] == "owner", "source_owner_backend_unverifiable"
            )
            require(row[6] in ("reserved", "extended"), "source_retention_gap")
            restart, confirmed = parse_postgres_lsn(row[4]), parse_postgres_lsn(row[5])
            require(
                restart is not None
                and confirmed is not None
                and restart <= durable_offset
                and confirmed <= durable_offset,
                "source_offset_gap",
            )
            # Unconfirmed WAL is current - confirmed_flush_lsn (numeric,
            # exact: no float).
            require(
                not enforce_lag
                or (row[8] is not None and Decimal(row[8]) <= self.max_slot_lag_bytes),
                "source_slot_lag_exceeded",
            )

    def slot_lag(self) -> dict[str, int | None]:
        """Diagnostics only, never a refusal: ``unconfirmed_bytes`` is WAL
        the consumer has not confirmed (what ``max_slot_lag_bytes`` bounds
        for reads); ``retained_bytes`` is WAL the slot keeps on disk behind
        ``restart_lsn``, which also grows under a long-running transaction.
        Both are ``None`` when the slot does not exist."""
        with self.connection(autocommit=True) as conn:
            row = conn.execute(self._SLOT_SQL, (self.slot,)).fetchone()
        return {
            "unconfirmed_bytes": None if row is None or row[7] is None else int(row[7]),
            "retained_bytes": None if row is None or row[8] is None else int(row[8]),
        }

    def peek(
        self,
        identity: Identity,
        durable_offset: int,
        *,
        origins: Mapping[str, int] | None,
        origin_xmins: Mapping[str, int] | None = None,
    ) -> tuple[dict[str, Any], int] | IdleBoundary:
        """The next committed transaction after the slot, or the idle frontier."""
        batch = self.peek_many(
            identity, durable_offset, 1, origins=origins, origin_xmins=origin_xmins
        )
        return batch if isinstance(batch, IdleBoundary) else batch[0]

    def _origin_names(self, conn: Any) -> list[str]:
        if self._control_origins is None:
            self._control_origins = control_origin_names(
                conn.execute(
                    "SELECT oid::text FROM pg_database"
                    " WHERE datname=current_database()"
                ).fetchone()[0]
            )
        return self._control_origins

    def _current_origins(self, conn: Any) -> dict[str, tuple[int, int]]:
        ids, xmins = control_origin_rows(conn, self._origin_names(conn))
        return {name: (ident, xmins[name]) for name, ident in ids.items()}

    def control_origin_ids(self) -> dict[str, int]:
        """This database's control origins that exist now, by name."""
        return {name: row[0] for name, row in self.control_origin_rows().items()}

    def control_origin_rows(self) -> dict[str, tuple[int, int]]:
        """This database's control origins that exist now, by name: each
        one's numeric identifier and catalog-row ``xmin``."""
        with self.connection(autocommit=True) as conn:
            return self._current_origins(conn)

    def peek_many(
        self,
        identity: Identity,
        durable_offset: int,
        max_transactions: int,
        *,
        origins: Mapping[str, int] | None,
        origin_xmins: Mapping[str, int] | None = None,
    ) -> PeekedBatch | IdleBoundary:
        """Up to ``max_transactions`` consecutive committed transactions.

        ``origins`` and ``origin_xmins`` are the namespace's origin binding
        (``origin_ids`` and ``origin_xmins`` of its control document): the
        numeric identifier of each control origin when its slot was
        bootstrapped, and the ``xmin`` of that origin's catalog row. The
        decode filters exactly those identifiers, and refuses with
        ``control_origin_replaced`` unless the control origins that exist now
        are exactly those names, with exactly those identifiers, in exactly
        those catalog rows. A dropped and recreated origin can get another
        identifier, or (PostgreSQL gives out the lowest free one) the same
        one after an unrelated origin used and released it; an identifier
        freed by a drop can be reused by an unrelated origin. Filtering by
        the current name alone would then decode undecoded control writes
        under the old identifier as source transactions, and filtering the
        bound identifier would drop the unrelated origin's source changes.
        A recreated origin is always a new catalog row, so the namespace is
        refused until a new snapshot binds again. Without ``origin_xmins``
        (a binding by identifier only, which a lease acquisition of this
        release either completes or blocks) this refuses with
        ``control_origin_replaced`` too.

        wal2json format-version 1 emits one row per transaction, so the native
        ``upto_nchanges`` count is a transaction count. The rows are cut on the
        server so that together they stay within ``max_bytes`` (the first row
        alone is held to the same per-transaction cap as before) and within
        ``max_events``. Nothing is acknowledged here.

        ``exhausted`` is true only when the batch holds every admitted
        transaction the slot had through the flushed frontier read here.
        """
        require(
            type(max_transactions) is int and 1 <= max_transactions <= 1024,
            "invalid_coalesce_limit",
        )
        self.health(identity, durable_offset, enforce_lag=False)
        with self.connection(autocommit=True) as conn:
            frontier = conn.execute(
                "SELECT pg_current_wal_flush_lsn()::text"
            ).fetchone()[0]
            if origins is None:
                raise ProductionError("control_origin_unbound")
            # Exactly this database's control origins (pool and pre-pool),
            # by the identifiers and catalog rows bound at bootstrap. Nothing
            # is peeked unless they are all still there, unchanged, with no
            # other one added.
            current = self._current_origins(conn)
            require(
                {name: row[0] for name, row in current.items()} == dict(origins),
                "control_origin_replaced",
            )
            # Identifiers without rows: a document of the previous release
            # that this release's lease acquisition did not bind (it binds
            # rows there or blocks). Nothing proves the rows unchanged since.
            if origin_xmins is None:
                raise ProductionError("control_origin_replaced")
            bound = {
                name: (ident, origin_xmins.get(name)) for name, ident in origins.items()
            }
            require(current == bound, "control_origin_replaced")
            origin = ",".join(str(ident) for ident in sorted(origins.values()))
            frontier_lsn = parse_postgres_lsn(frontier)
            if frontier_lsn is None:
                raise ProductionError("native_idle_lsn_required")
            # Server-side decode bound: a coalesced peek decodes only commits
            # within ``max_bytes`` of WAL past the durable offset, so one poll
            # cannot make PostgreSQL decode and materialize up to
            # ``max_transactions * max_bytes``. A transaction committing past
            # that window is then peeked alone, as before coalescing.
            upto = frontier_lsn
            if max_transactions > 1:
                upto = min(frontier_lsn, durable_offset + self.limits.max_bytes)
            rows = self._peek_rows(conn, upto, max_transactions, origin)
            if not rows and upto < frontier_lsn:
                upto = frontier_lsn
                rows = self._peek_rows(conn, upto, 1, origin)
            # Checked again once decoded (a peek consumes nothing): a
            # replacement between the check above and the decode, whose WAL
            # the decode may already include, refuses the rows it produced.
            require(self._current_origins(conn) == bound, "control_origin_replaced")
            if not rows:
                return IdleBoundary(frontier_lsn)
            batch: list[tuple[dict[str, Any], int]] = []
            events = 0
            for row in rows:
                require(row[1] is not None, "transaction_bytes_limit")
                payload = json.loads(
                    row[1],
                    parse_float=Decimal,
                    object_pairs_hook=_unique,
                    parse_constant=lambda _: require(False, "nonfinite_source_number"),
                )
                require(
                    type(payload) is dict
                    and type(payload.get("change")) is list
                    and payload.get("xid") is not None,
                    "incomplete_native_transaction",
                )
                require(
                    len(payload["change"]) <= self.limits.max_events,
                    "transaction_event_limit",
                )
                # An empty transaction still yields a decision and a receipt
                # per binding, so it costs at least one budget unit.
                units = event_units(payload)
                if batch and events + units > self.limits.max_events:
                    break
                offset = parse_postgres_lsn(row[0])
                # The SQL function's LSN is the authoritative consumption
                # boundary; runtime event clocks are stamped from it.
                if offset is None:
                    raise ProductionError("native_commit_lsn_required")
                require(not batch or offset > batch[-1][1], "source_gap_or_reorder")
                events += units
                batch.append((payload, offset))
            # Decoding reached the frontier (not a shorter window), stopped
            # short of the requested count, and every decoded row was admitted:
            # nothing committed through the frontier was left behind.
            exhausted = (
                upto == frontier_lsn and len(batch) == rows[0][3] < max_transactions
            )
            # Order of the checks in this method, all before anything is
            # applied, published or acknowledged (a refusal at any step
            # returns nothing): (1) ``health``, an early exit for the slot
            # and the schema; (2) the flushed frontier F, read first, so
            # every decoded commit is at or before it; (3) the control-origin
            # binding, checked before the decode and again right after it,
            # so the identifiers filtered were the bound ones for the whole
            # decode (a replacement refuses whatever rows it produced, before
            # they are parsed); (4) the rows are parsed (no side effect);
            # (5) the visibility wait for the decoded transactions, which
            # needs their ids; (6) the schema witness, which needs (5).
            #
            # Schema-generation witness (no lock is taken on a user table: an
            # ACCESS SHARE held across a peek would queue DDL, and every query
            # behind it). ``health`` above is only an early exit; this check,
            # made after the rows are in hand and before anything is applied,
            # published or acknowledged, is the proof. Why it is sound:
            #
            # * Every transaction in the batch committed at or before the
            #   frontier F read above (the decode is bounded by it).
            # * A NaN/Infinity can only enter a column covered by a validated
            #   finite CHECK after a transaction drops that CHECK, and the
            #   write can only rely on the drop once it is visible to the
            #   writer: the drop committed no later than the write, so at or
            #   before F. PostgreSQL 16 has no way to disable or un-validate a
            #   CHECK without dropping it (ALTER CONSTRAINT applies only to
            #   foreign keys; NOT VALID exists only at ADD; a column type
            #   change re-creates its constraints). Partitions, inheritance
            #   (so NO INHERIT, ATTACH/DETACH PARTITION) and domain types are
            #   refused by ``_catalog`` at every check.
            # * The fingerprint holds every constraint's oid and validation
            #   state, the relation oid and each column's attnum, type,
            #   typmod and NOT NULL. A drop therefore changes it for good,
            #   even if an identical CHECK is re-added later (new oid); a
            #   table swap changes the relation oid.
            # * The catalog read below must see every batched transaction:
            #   PostgreSQL flushes a commit record (and logical decoding
            #   returns it) before the transaction becomes visible, for as
            #   long as a synchronous-replication wait lasts. ``_await_visible``
            #   waits for that; a drop the batch relied on was visible to its
            #   writer, so it is visible here too.
            #
            # So an unchanged fingerprint now proves each recognised CHECK
            # existed without a break for every transaction in the batch.
            # A change refuses the batch (``source_schema_changed``) with
            # nothing published or acknowledged.
            self._await_visible(conn, [payload["xid"] for payload, _ in batch])
            self.assert_identity(identity)
            return PeekedBatch(batch, exhausted)

    def _await_visible(self, conn: Any, xids: list[Any]) -> None:
        """Wait, up to ``COMMIT_VISIBILITY_WAIT_SECONDS``, until every
        decoded transaction is visible to new snapshots; otherwise refuse
        (transient: nothing is published or acknowledged)."""
        require(
            all(type(xid) is int and 0 <= xid < 1 << 32 for xid in xids),
            "incomplete_native_transaction",
        )
        deadline = time.monotonic() + COMMIT_VISIBILITY_WAIT_SECONDS
        while True:
            snapshot = conn.execute("SELECT pg_current_snapshot()::text").fetchone()[0]
            if all(xid_completed(xid, snapshot) for xid in xids):
                return
            require(time.monotonic() < deadline, COMMIT_NOT_VISIBLE)
            time.sleep(0.01)

    def _peek_rows(
        self, conn: Any, upto: int, max_transactions: int, origin: str
    ) -> list[Any]:
        # Server-side byte cap prevents an oversized transaction from being
        # transferred/decoded in the worker. It is refused without an ack.
        # Later rows are only transferred while the running total fits.
        return list(
            conn.execute(
                "SELECT lsn, CASE WHEN n <= %s THEN data ELSE NULL END, n, total FROM ("
                "SELECT c.lsn::text AS lsn, c.data, octet_length(c.data) AS n, c.ord,"
                " count(*) OVER () AS total,"
                " sum(octet_length(c.data)) OVER (ORDER BY c.ord) AS running"
                " FROM pg_logical_slot_peek_changes(%s, %s::pg_lsn, %s,"
                " 'format-version', '1', 'include-lsn', 'true', 'include-xids', 'true',"
                " 'include-types', 'true', 'filter-origins', %s, 'add-tables', %s)"
                " WITH ORDINALITY AS c(lsn, xid, data, ord)"
                ") AS t WHERE ord = 1 OR running <= %s ORDER BY ord",
                (
                    self.limits.max_bytes,
                    self.slot,
                    lsn_text(upto),
                    max_transactions,
                    origin,
                    ",".join(sorted(self.relations)),
                    self.limits.max_bytes,
                ),
            ).fetchall()
        )

    def acknowledge(
        self,
        authority: Authority,
        identity: Identity,
        offset: int,
        *,
        committed: dict[str, Any] | None = None,
    ) -> None:
        """Advance the slot only to an offset already durable in the authority.

        ``committed`` is the document the caller's own ``Authority.publish``
        just committed; passing it avoids re-reading the row. Without it the
        durable state is read from the authority.
        """
        doc = committed if committed is not None else authority.view()[0]
        require(
            doc["identity"] == identity.__dict__
            and doc["manifest"] is not None
            and doc["manifest"]["offset"] >= offset,
            "ack_before_publication",
        )
        self.assert_identity(identity)
        with self.connection(autocommit=True) as conn:
            row = conn.execute(
                "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=%s",
                (self.slot,),
            ).fetchone()
            require(row is not None, "source_slot_lost")
            confirmed = parse_postgres_lsn(row[0])
            require(
                confirmed is not None and confirmed <= doc["manifest"]["offset"],
                "source_offset_gap",
            )
            if confirmed is not None and confirmed >= offset:
                return
            conn.execute(
                "SELECT pg_replication_slot_advance(%s, %s::pg_lsn)",
                (self.slot, lsn_text(offset)),
            ).fetchone()

    def _scopes(
        self, identity: Identity, catalog: RuntimeCatalog
    ) -> dict[str, frozenset[str]]:
        """Privilege scopes of ``catalog``, which must be this source's own.

        A stale or different catalog could bind a context to fewer relations
        than the worker publishes for it and so narrow the privilege check.
        """
        require(
            catalog.fingerprint == identity.queries
            and catalog.relations == self.relations,
            "authorization_catalog_mismatch",
        )
        return _context_scopes(catalog)

    def backend_start_visible(self) -> bool | None:
        """Whether this role sees ``backend_start`` of every other role.

        True for a superuser and a role with the privileges of
        ``pg_read_all_stats`` (``pg_monitor`` includes it). PostgreSQL also
        shows it for sessions of the role's own role and of roles it inherits,
        so False means "not for every role", not "never": a reader running as
        the worker's role still sees the worker's session. Conservative, so
        never True wrongly. A catalog question about the current role, so no
        secret is involved. ``None`` when it cannot be answered.
        """
        try:
            with self.connection(autocommit=True) as conn:
                value = conn.execute(
                    "SELECT rolsuper OR pg_has_role(current_user, 'pg_read_all_stats', 'USAGE')"
                    " FROM pg_roles WHERE rolname = current_user"
                ).fetchone()[0]
        except Exception:
            return None
        return value if type(value) is bool else None

    def _warn_if_backend_start_hidden(self) -> None:
        # Once per source, at setup: never a per-read cost.
        if not self._visibility_warned and self.backend_start_visible() is False:
            self._visibility_warned = True
            _log.warning(BACKEND_START_HIDDEN_WARNING)

    def authorizer(
        self,
        identity: Identity,
        grants: Mapping[str, frozenset[str]],
        authority: Authority,
        catalog: RuntimeCatalog,
    ) -> Callable[..., bool]:
        """Each read checks current PostgreSQL SELECT privilege and source catalog.

        ``grants`` is trusted server configuration mapping a database role to the
        context digests it may use. It is never supplied by the requesting client.
        A context is checked only against the relations of the ``catalog``
        bindings that carry it, not every relation the source replicates. A
        context no binding carries is denied. ``catalog`` must be the one
        ``identity`` was built from.

        The returned callable is ``authorize(subject, context, view)``:
        ``Reader`` hands over the one authority snapshot it is certifying
        against, because a second read could straddle a publication.
        ``authority`` is accepted for call compatibility and is not read.
        """
        allowed = {subject: frozenset(contexts) for subject, contexts in grants.items()}
        scopes = self._scopes(identity, catalog)
        self._warn_if_backend_start_hidden()

        def authorize(
            subject: str, context: str, view: tuple[dict[str, Any], int]
        ) -> bool:
            relations = scopes.get(context)
            if context not in allowed.get(subject, frozenset()) or not relations:
                return False
            state, now = view
            require(state["manifest"] is not None, "aligned_snapshot_required")
            # The recorded backend belongs to the lease in this same document
            # (``acquire`` clears it), and counts only while that lease lives.
            holder = state.get("holder") if state["expires"] > now else None
            self.health(identity, state["manifest"]["offset"], holder)
            with self.connection(autocommit=True) as conn:
                return all(
                    conn.execute(
                        "SELECT has_table_privilege(%s, %s, 'SELECT') AND has_schema_privilege(%s, %s, 'USAGE')",
                        (subject, relation, subject, relation.split(".")[0]),
                    ).fetchone()[0]
                    for relation in sorted(relations)
                )

        return authorize

    def attestation(
        self,
        identity: Identity,
        grants: Mapping[str, frozenset[str]],
        catalog: RuntimeCatalog,
    ) -> Callable[[dict[str, Any]], dict[str, frozenset[str]]]:
        """Worker-side permission reconciliation for signed heads.

        For each trusted subject, return each configured context whose own
        relations (those of the ``catalog`` bindings that carry it) are all
        currently readable by that role. A context no binding carries is
        never attested. ``catalog`` must be the one ``identity`` was built
        from. ``has_table_privilege``
        resolves effective privileges, including those inherited through role
        membership, so a revoked membership is observed on the next attestation.
        Source identity, catalog and slot health are checked first. Any driver
        failure withdraws every grant rather than reusing an older result.
        """
        allowed = {subject: frozenset(contexts) for subject, contexts in grants.items()}
        scopes = self._scopes(identity, catalog)
        relations = sorted(self.relations)

        def attest(manifest: dict[str, Any]) -> dict[str, frozenset[str]]:
            try:
                self.health(identity, manifest["offset"])
                granted: dict[str, frozenset[str]] = {}
                with self.connection(autocommit=True) as conn:
                    for subject, contexts in sorted(allowed.items()):
                        exists = conn.execute(
                            "SELECT 1 FROM pg_roles WHERE rolname = %s", (subject,)
                        ).fetchone()
                        if exists is None or not contexts:
                            continue
                        # One round trip per subject, whatever the number of
                        # contexts: the relations this role can read now.
                        readable = {
                            row[0]
                            for row in conn.execute(
                                "SELECT r FROM unnest(%s::text[]) AS r WHERE has_table_privilege(%s, r, 'SELECT') AND has_schema_privilege(%s, split_part(r, '.', 1), 'USAGE')",
                                (relations, subject, subject),
                            ).fetchall()
                        }
                        kept = {
                            context
                            for context in contexts
                            if scopes.get(context) and scopes[context] <= readable
                        }
                        if kept:
                            granted[subject] = frozenset(kept)
                return granted
            except ProductionError:
                raise
            except Exception as exc:
                raise ProductionError("attestation_unavailable") from exc

        return attest


# Refusals that say nothing about the source's data or schema: they are
# operational or transient (a disposable Redis copy, a concurrent peek, a host
# clock step, a lost race or lease). The worker raises them without writing
# ``blocked``, so a valid namespace heals on the next poll or ``recover()``.
# Every other refusal during a poll is a safety block until a new snapshot.
TRANSIENT_POLL_REASONS = frozenset(
    {
        "mirror_publication_unconfirmed",
        "source_slot_competing_consumer",
        "source_owner_lock_unavailable",
        "source_owner_backend_unverifiable",
        "invalid_freshness_observation",
        "heartbeat_generation_changed",
        "generation_conflict",
        "stale_or_expired_owner",
        COMMIT_NOT_VISIBLE,
        "control_origin_cutover_incomplete",
    }
)


class PostgresWorker:
    def __init__(
        self,
        source: PostgresSource,
        catalog: RuntimeCatalog,
        publisher: Publisher,
        *,
        max_coalesce: int = 64,
        lease_ttl_ms: int = 30_000,
    ) -> None:
        """``max_coalesce`` caps how many committed transactions one generation
        may carry. 1 publishes every transaction as its own generation.
        ``lease_ttl_ms`` is the TTL the lease is renewed to, by ``bootstrap``
        while a long snapshot runs and by ``run`` (the default is
        ``Authority.renew``'s)."""
        require(
            type(max_coalesce) is int and 1 <= max_coalesce <= 1024,
            "invalid_coalesce_limit",
        )
        require(
            type(lease_ttl_ms) is int and 100 <= lease_ttl_ms <= 300_000,
            "invalid_lease_ttl",
        )
        self.max_coalesce, self.lease_ttl_ms = max_coalesce, lease_ttl_ms
        require(
            source.relations == catalog.relations, "source_catalog_relation_mismatch"
        )
        require(source.limits == publisher.authority.limits, "source_limit_mismatch")
        source.validate_catalog(catalog, publisher.identity.schema)
        self.source, self.catalog, self.publisher = source, catalog, publisher
        if source.persistent:
            # Only a persistent session can hold the owner lock. Without it
            # readers refuse while this worker's own peek holds the slot.
            source.bind_owner(publisher.lease, publisher.authority)

    def bootstrap(self) -> dict[str, Any]:
        p = self.publisher
        # Read before the slot is created: every commit before this instant
        # is inside the exported snapshot, so it is a sound freshness mark.
        doc, observed_at = p.authority.view()
        # Renew to the configured TTL, never to the time that happened to be
        # left when bootstrap started (that would keep a nearly expired lease
        # nearly expired), and never shorten a longer lease the caller took.
        remaining = doc["expires"] - observed_at
        lease_ttl_ms = min(300_000, max(self.lease_ttl_ms, remaining))
        # First due a third of the way into what is left now, then every
        # third of the TTL each renewal grants.
        renew_at = time.monotonic() + max(0, remaining) / 3000
        renew_every = lease_ttl_ms / 3000

        def keepalive() -> None:
            nonlocal renew_at
            if time.monotonic() >= renew_at:
                # The existing fenced renew: a lost or expired lease still
                # fails by name.
                p.authority.renew(p.lease, lease_ttl_ms)
                renew_at = time.monotonic() + renew_every

        # Also before the slot exists: the control origins its WAL can carry.
        # The bootstrap publication binds the identifiers it reads; if they
        # are not these, an origin was replaced while the slot was new, and
        # control writes under the old identifier may be in its WAL.
        before = self.source.control_origin_rows()
        with self.source.snapshot(p.identity, keepalive, authority=p.authority) as (
            tables,
            offset,
        ):
            # The exported SQL snapshot is still open during construction. Its
            # relation data and boundary enter the same durable generation.
            keepalive()
            receipt = self.catalog.bootstrap(
                p,
                tables,
                offset,
                lambda _: None,
                observed_at=observed_at,
                poisoned=getattr(tables, "poisoned", None),
                keepalive=keepalive,
            )
        bound = p.authority.view()[0]
        if {
            name: (ident, (bound.get("origin_xmins") or {}).get(name))
            for name, ident in (bound.get("origin_ids") or {}).items()
        } != before:
            self._block("control_origin_replaced")
            raise ProductionError("control_origin_replaced")
        self.source.acknowledge(p.authority, p.identity, offset)
        return receipt

    def recover(self) -> dict[str, Any]:
        p = self.publisher
        manifest = p.recover()
        self.source.health(p.identity, manifest["offset"], enforce_lag=False)
        self.source.acknowledge(p.authority, p.identity, manifest["offset"])
        return manifest

    def poll(self) -> bool:
        p = self.publisher
        doc, observed_at = p.authority.view()
        require(doc["manifest"] is not None, "aligned_snapshot_required")
        if doc.get("origin_ids") is None:
            # A namespace an older release bootstrapped (it used only the
            # pre-pool origin, so the pool is new and nothing in the slot
            # can carry a pool origin's earlier identifier): bind once.
            # Rows of a namespace bound by identifier only are bound at
            # lease acquisition, never here.
            p.authority.bind_control_origins(p.lease)
            doc, observed_at = p.authority.view()
        previous = doc["manifest"]["offset"]
        try:
            batch = self.source.peek_many(
                p.identity,
                previous,
                self.max_coalesce,
                origins=doc["origin_ids"],
                origin_xmins=doc.get("origin_xmins"),
            )
            if isinstance(batch, IdleBoundary):
                # Batch idle metadata writes so the worker does not continuously
                # chase its own control WAL. Every acknowledged frontier was
                # verified by a bounded, exhausted native peek first.
                interval = max(
                    1,
                    min(
                        5000,
                        p.authority.limits.max_lag_ms // 3,
                        p.mirror.ttl * 1000 // 3,
                    ),
                )
                if observed_at - doc["updated"] >= interval:
                    if batch.offset > previous:
                        self.catalog.advance_idle(
                            p,
                            batch.offset,
                            previous,
                            lambda lsn: self.source.acknowledge(
                                p.authority, p.identity, lsn
                            ),
                            observed_at=observed_at,
                        )
                        doc, _ = p.authority.view()
                        previous = batch.offset
                    p.authority.caught_up(
                        p.lease, doc["generation"], previous, observed_at
                    )
                    p.mirror.put(doc["manifest"])
                return False
            # Crash/restart can return already-published transactions again.
            # Recovery first acknowledges the durable boundary without replay.
            if batch[0][1] <= previous:
                # The committed generation may never have reached Redis (a
                # crash or mirror failure after commit): republish it first.
                p.mirror.put(doc["manifest"])
                self.source.acknowledge(p.authority, p.identity, previous)
                return True
            # One generation, one signed head and one slot acknowledgement for
            # every transaction the slot already holds, up to max_coalesce.
            self.catalog.apply_many(
                p,
                list(batch),
                previous,
                # Runs only after Authority.publish returned: last_committed is
                # the document that publish durably committed.
                lambda lsn: self.source.acknowledge(
                    p.authority,
                    p.identity,
                    lsn,
                    committed=p.authority.last_committed,
                ),
                state=(doc, observed_at),
                # ``observed_at`` was read before the peek's frontier. If the
                # batch drained the slot through that frontier, every commit
                # before ``observed_at`` is now reflected.
                observed_at=observed_at if batch.exhausted else None,
            )
            return True
        except PostCommitError:
            # Durable state is valid: keep ``ready`` so recover() can heal.
            raise
        except ProductionError as exc:
            if str(exc) not in TRANSIENT_POLL_REASONS:
                self._block(str(exc)[:256])
            raise
        except (TypeError, ValueError) as exc:
            self._block("source_semantics_unverified")
            raise ProductionError("source_semantics_unverified") from exc

    def _block(self, reason: str) -> None:
        """Record a safety block; a lost lease must not mask the cause."""
        try:
            self.publisher.block(reason)
        except ProductionError:
            # Only the current owner may block. A fenced-out worker raises
            # the original refusal; the new owner re-verifies the source.
            pass

    def run(self, stop: Callable[[], bool], *, poll_seconds: float = 0.1) -> None:
        require(0.01 <= poll_seconds <= 5, "invalid_poll_interval")
        renew_at = 0.0
        while not stop():
            if time.monotonic() >= renew_at:
                self.publisher.authority.renew(self.publisher.lease, self.lease_ttl_ms)
                # A third of the configured TTL, as before for the default.
                renew_at = time.monotonic() + self.lease_ttl_ms / 3000
            if not self.poll():
                time.sleep(poll_seconds)
