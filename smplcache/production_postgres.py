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
    digest,
    encode,
    postgres_incarnation,
    require,
)
from smplcache.production_runtime import RuntimeCatalog, event_units, lsn_text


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


def _context_scopes(catalog: RuntimeCatalog) -> dict[str, frozenset[str]]:
    """Context digest -> the relations of the bindings that carry it."""
    scopes: dict[str, frozenset[str]] = {}
    for binding in catalog.bindings:
        digest_ = binding.context.digest
        scopes[digest_] = scopes.get(digest_, frozenset()) | frozenset(
            binding.relations
        )
    return scopes


LOG = logging.getLogger(__name__)

BACKEND_START_HIDDEN_WARNING = (
    "this PostgreSQL role cannot see other roles' backend_start, so strict"
    " reads refuse with source_owner_backend_unverifiable while the worker"
    " peeks the slot; GRANT pg_read_all_stats (or pg_monitor) to it"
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
    ) -> None:
        require(bool(re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", slot)), "invalid_slot_name")
        require(
            bool(relations)
            and all(
                re.fullmatch(r"[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*", rel)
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
        self._session: Any = None
        self._lease: Lease | None = None
        self._authority: Authority | None = None
        self._guard = threading.RLock()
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
            constraints = conn.execute(
                "SELECT contype, pg_get_constraintdef(oid), condeferrable FROM pg_constraint WHERE conrelid=%s ORDER BY contype, oid",
                (row[0],),
            ).fetchall()
            require(
                any(kind == "p" for kind, _, _ in constraints),
                "source_primary_key_required",
            )
            require(
                all(not deferred for kind, _, deferred in constraints if kind == "p"),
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

    def validate_catalog(self, catalog: RuntimeCatalog) -> None:
        with self.connection(autocommit=True) as conn:
            catalog.validate_schema(self._catalog(conn))

    def assert_identity(self, identity: Identity) -> None:
        incarnation, schema = self.inspect()
        require(incarnation == identity.incarnation, "source_incarnation_changed")
        require(schema == identity.schema, "source_schema_changed")
        require(identity.stream == self.slot, "source_slot_mismatch")

    @contextmanager
    def snapshot(
        self, identity: Identity
    ) -> Iterator[tuple[dict[str, list[dict[str, Any]]], int]]:
        """Create a NEW persistent slot and read its exact exported snapshot.

        The replication connection stays open until the snapshot transaction has
        finished. A failed bootstrap leaves its slot for explicit recovery/cleanup;
        this method never drops a possibly used slot or silently reseeds one.
        """
        from psycopg import ClientCursor, sql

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
            created = replication.execute(
                sql.SQL(
                    "CREATE_REPLICATION_SLOT {} LOGICAL wal2json (SNAPSHOT 'export')"
                ).format(sql.Identifier(self.slot))
            ).fetchone()
            offset = parse_postgres_lsn(created[1])
            require(offset is not None and created[2], "exported_snapshot_required")
            with self.connection() as conn:
                conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                conn.execute(
                    sql.SQL("SET TRANSACTION SNAPSHOT {}").format(
                        sql.Literal(created[2])
                    )
                )
                metadata = self._catalog(conn)
                require(
                    digest(metadata) == identity.schema,
                    "snapshot_schema_changed",
                )
                tables: dict[str, list[dict[str, Any]]] = {}
                count = 0
                total_bytes = 0
                for relation in sorted(self.relations):
                    with conn.cursor(name="smpl_seed") as cursor:
                        cursor.itersize = 1
                        cursor.execute(
                            sql.SQL(
                                "SELECT CASE WHEN octet_length(row_to_json(t)::text) <= %s THEN row_to_json(t)::text ELSE NULL END FROM {}.{} t"
                            ).format(
                                *(sql.Identifier(part) for part in relation.split("."))
                            ),
                            (self.limits.max_bytes,),
                        )
                        rows = []
                        for row in cursor:
                            count += 1
                            require(
                                count <= self.limits.max_nodes, "snapshot_row_limit"
                            )
                            require(row[0] is not None, "snapshot_row_bytes_limit")
                            value = json.loads(
                                row[0], parse_float=Decimal, object_pairs_hook=_unique
                            )
                            for name, typ, *_ in metadata[relation]["columns"]:
                                scalar = value[name]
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

    def health(
        self,
        identity: Identity,
        durable_offset: int,
        holder: Mapping[str, Any] | None = None,
    ) -> None:
        """``holder`` is the live lease's recorded source backend, if any.

        An active slot is refused unless its backend is that one: the same
        pid, the same role, the same start time, and holding the lock of the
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
        """
        self.assert_identity(identity)
        with self.connection(autocommit=True) as conn:
            # One statement: the slot's current backend is judged against the
            # same ``active_pid`` this row reports, so the slot cannot change
            # hands between two reads.
            key = owner_lock_key(self.slot, holder["nonce"]) if holder else (None, None)
            row = conn.execute(
                "SELECT s.plugin, s.slot_type, s.database, s.active, s.restart_lsn::text,"
                " s.confirmed_flush_lsn::text, s.wal_status,"
                # 'owner': the recorded backend; 'hidden': the recorded pid,
                # role and lock, but this role may not see its start time.
                # pg_locks is scanned only while the slot is active.
                " CASE WHEN s.active THEN (SELECT CASE WHEN a.backend_start IS NULL"
                " THEN 'hidden' ELSE 'owner' END"
                " FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid"
                " WHERE l.pid = s.active_pid AND l.pid = %s AND a.usesysid = %s::oid"
                " AND (a.backend_start IS NULL OR"
                " (extract(epoch FROM a.backend_start) * 1000000)::bigint = %s)"
                " AND l.locktype = 'advisory' AND l.granted AND l.mode = 'ExclusiveLock'"
                " AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())"
                " AND l.classid = %s::oid AND l.objid = %s::oid AND l.objsubid = 2"
                " LIMIT 1) END"
                " FROM pg_replication_slots s WHERE s.slot_name = %s",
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

    def peek(
        self, identity: Identity, durable_offset: int
    ) -> tuple[dict[str, Any], int] | IdleBoundary:
        """The next committed transaction after the slot, or the idle frontier."""
        batch = self.peek_many(identity, durable_offset, 1)
        return batch if isinstance(batch, IdleBoundary) else batch[0]

    def peek_many(
        self, identity: Identity, durable_offset: int, max_transactions: int
    ) -> PeekedBatch | IdleBoundary:
        """Up to ``max_transactions`` consecutive committed transactions.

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
        self.health(identity, durable_offset)
        with self.connection(autocommit=True) as conn:
            frontier = conn.execute(
                "SELECT pg_current_wal_flush_lsn()::text"
            ).fetchone()[0]
            origin = conn.execute(
                "SELECT roident::text FROM pg_replication_origin WHERE roname='smplcache_control_v1_' || (SELECT oid::text FROM pg_database WHERE datname=current_database())"
            ).fetchone()
            require(origin is not None, "control_origin_required")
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
            rows = self._peek_rows(conn, upto, max_transactions, origin[0])
            if not rows and upto < frontier_lsn:
                upto = frontier_lsn
                rows = self._peek_rows(conn, upto, 1, origin[0])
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
            return PeekedBatch(batch, exhausted)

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
        """Whether this role can see another role's ``backend_start``.

        PostgreSQL shows it to a superuser and to a role with the privileges
        of ``pg_read_all_stats`` (``pg_monitor`` includes it). A catalog
        question about the current role, so no secret is involved. ``None``
        when it cannot be answered.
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
            LOG.warning(BACKEND_START_HIDDEN_WARNING)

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
    ) -> None:
        """``max_coalesce`` caps how many committed transactions one generation
        may carry. 1 publishes every transaction as its own generation."""
        require(
            type(max_coalesce) is int and 1 <= max_coalesce <= 1024,
            "invalid_coalesce_limit",
        )
        self.max_coalesce = max_coalesce
        require(
            source.relations == catalog.relations, "source_catalog_relation_mismatch"
        )
        require(source.limits == publisher.authority.limits, "source_limit_mismatch")
        source.validate_catalog(catalog)
        self.source, self.catalog, self.publisher = source, catalog, publisher
        if source.persistent:
            # Only a persistent session can hold the owner lock. Without it
            # readers refuse while this worker's own peek holds the slot.
            source.bind_owner(publisher.lease, publisher.authority)

    def bootstrap(self) -> dict[str, Any]:
        p = self.publisher
        # Read before the slot is created: every commit before this instant
        # is inside the exported snapshot, so it is a sound freshness mark.
        _, observed_at = p.authority.view()
        with self.source.snapshot(p.identity) as (tables, offset):
            # The exported SQL snapshot is still open during construction. Its
            # relation data and boundary enter the same durable generation.
            receipt = self.catalog.bootstrap(
                p,
                tables,
                offset,
                lambda _: None,
                observed_at=observed_at,
            )
        self.source.acknowledge(p.authority, p.identity, offset)
        return receipt

    def recover(self) -> dict[str, Any]:
        p = self.publisher
        manifest = p.recover()
        self.source.health(p.identity, manifest["offset"])
        self.source.acknowledge(p.authority, p.identity, manifest["offset"])
        return manifest

    def poll(self) -> bool:
        p = self.publisher
        doc, observed_at = p.authority.view()
        require(doc["manifest"] is not None, "aligned_snapshot_required")
        previous = doc["manifest"]["offset"]
        try:
            batch = self.source.peek_many(p.identity, previous, self.max_coalesce)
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
                self.publisher.authority.renew(self.publisher.lease)
                renew_at = time.monotonic() + 10
            if not self.poll():
                time.sleep(poll_seconds)
