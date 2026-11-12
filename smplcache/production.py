# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Durable transaction generations and authenticated, fail-closed cache reads.

The SQL authority is the commit point. Redis is a disposable copy, never a lease
allocator or the authority for a source acknowledgement. A production authority
must use a fenced, durable database primary; SQLite is the local reference backend.
"""

from __future__ import annotations

import base64
from contextlib import contextmanager, nullcontext
from dataclasses import asdict, dataclass
from decimal import Decimal
import functools
import hashlib
import hmac
import inspect
import json
import math
import re
import sqlite3
import threading
import time
from functools import lru_cache
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Mapping, cast

from smplcache.smplcache import NULL_GROUP_KEY, FloatKey


class ProductionError(RuntimeError):
    """The production boundary cannot establish safe publication or service."""


class PostCommitError(ProductionError):
    """The authority committed this generation; a later step did not finish.

    Raised by :meth:`Publisher.publish` when the Redis mirror write or the
    source acknowledgement fails after ``Authority.publish`` returned. The
    durable state is valid and complete, so the namespace stays ``ready``:
    :meth:`Publisher.recover` (or the next replayed poll) repopulates the
    mirror and acknowledges the committed offset. The message is the
    underlying refusal reason.
    """


def require(condition: Any, reason: str) -> None:
    if not condition:
        raise ProductionError(reason)


MAX_TRANSACTION_ID = 256
# The receipt of one committed generation, as ``Authority.publish`` returns it
# and keeps it in ``history``. The audit export validates exactly these fields.
COMMIT_RECEIPT_FIELDS = (
    "generation",
    "offset",
    "transaction_id",
    "payload_hash",
    "digest",
)


def valid_transaction_id(value: Any) -> bool:
    return type(value) is str and 0 < len(value) <= MAX_TRANSACTION_ID


# An output refusal: ``reason`` and ``offset`` (the commit offset of the
# transaction that refused the output, as in its refused-binding receipt), and
# ``relation`` and ``column`` when the refusal names them.
REFUSAL_FIELDS = frozenset({"reason", "relation", "column", "offset"})
REFUSAL_REQUIRED = frozenset({"reason", "offset"})


def _refusal_counts(outputs: Iterable[Mapping[str, Any]]) -> list[list[Any]]:
    """Sorted ``[reason, relation, column, offset, outputs]`` over refused
    outputs (relation and column are ``None`` when the refusal names none)."""
    counts: dict[tuple[str, str, str, int], int] = {}
    for output in outputs:
        refusal = output.get("refusal")
        if type(refusal) is dict:
            cause = (
                refusal["reason"],
                refusal.get("relation", ""),
                refusal.get("column", ""),
                refusal["offset"],
            )
            counts[cause] = counts.get(cause, 0) + 1
    return [
        [reason, relation or None, column or None, offset, count]
        for (reason, relation, column, offset), count in sorted(counts.items())
    ]


@dataclass(frozen=True)
class Limits:
    max_bytes: int = 8 * 1024 * 1024
    max_nodes: int = 100_000
    max_depth: int = 40
    max_outputs: int = 128
    max_events: int = 10_000
    receipt_window: int = 128
    max_lag_ms: int = 30_000

    def __post_init__(self) -> None:
        require(
            all(type(v) is int and v > 0 for v in asdict(self).values()),
            "invalid_limits",
        )


CONTROL_ORIGIN_PREFIX = "smplcache_control_v1_"
# Control writes run under one of a FIXED pool of replication origins per
# database. PostgreSQL keeps one replication-state slot (out of
# ``max_replication_slots``, cluster-wide) for every origin that has ever been
# set up in a session, until that origin is dropped. An origin per namespace
# would therefore exhaust the cluster after a handful of namespaces, and one
# origin per database would serialize every namespace's control writes. A pool
# bounds the cost at ``CONTROL_ORIGIN_POOL`` states per database (plus one for
# the pre-pool per-database origin ``smplcache_control_v1_<dboid>`` if an older
# release created it), independent of the number of namespaces, so creating or
# deleting a namespace never allocates or needs to release an origin.
CONTROL_ORIGIN_POOL = 4


def _namespace_hash(namespace: str) -> bytes:
    return hashlib.sha256(b"smplcache.control.v1:" + namespace.encode()).digest()


def control_origin_index(namespace: str) -> int:
    """The namespace's fixed position in the control-origin pool."""
    return int.from_bytes(_namespace_hash(namespace)[:8], "big") % CONTROL_ORIGIN_POOL


def control_origin_names(database_oid: int | str) -> list[str]:
    """Every origin a control write in this database may run under: the pool,
    then the pre-pool per-database origin an older release may have left."""
    return [
        f"{CONTROL_ORIGIN_PREFIX}{database_oid}_p{index}"
        for index in range(CONTROL_ORIGIN_POOL)
    ] + [f"{CONTROL_ORIGIN_PREFIX}{database_oid}"]


def advisory_lock_key(namespace: str) -> int:
    """Stable ``pg_advisory_lock(bigint)`` key for a namespace's control writes.

    PostgreSQL allows one active session per replication origin, so the lock
    must cover exactly the origin a write selects: the key is a function of
    the namespace's pool position, and two namespaces contend only when they
    share a pool origin (never across databases: advisory locks are
    per-database, like the origin names).

    Key space: the single-``bigint`` advisory lock form, with the key being
    the first 8 bytes (big-endian, signed) of
    ``SHA-256("smplcache.control.v1.origin-lock:" + <pool index>)``. Any other
    advisory lock in the same database must use a different SHA-256 domain
    tag (or the two-``int4`` form, which PostgreSQL keeps separate), so it
    cannot coincide with these ``CONTROL_ORIGIN_POOL`` keys except by a
    64-bit hash collision.
    """
    return _origin_lock_key(control_origin_index(namespace))


def _origin_lock_key(index: int) -> int:
    digest = hashlib.sha256(b"smplcache.control.v1.origin-lock:%d" % index).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


# Serializes first-start initialization (the control table and the pool
# origins) across every namespace of a database. Same single-``bigint``
# advisory form as the pool keys, under its own SHA-256 domain, so it meets
# neither them nor a two-``int4`` advisory key.
CONTROL_INIT_LOCK_KEY = int.from_bytes(
    hashlib.sha256(b"smplcache.control.v1.init-lock").digest()[:8], "big", signed=True
)


# How long a start waits for the one lock it needs to create something that
# is missing (the control table, or a pool origin). A start that finds
# everything in place takes no lock at all.
CONTROL_LOCK_WAIT_MS = 5000


# Every control document has these fields. A PostgreSQL document written by
# this release also has POOL_DOCUMENT_FIELDS: ``control_origins`` is the
# marker that its worker filters the whole origin pool, and ``origin_ids``
# binds each control origin's name to the numeric identifier the slot's
# filter uses (``None`` until the namespace is bound). ``origin_xmins``
# (optional, so that a document written before it existed still parses)
# binds each of those origins' ``pg_replication_origin`` catalog rows by
# the row's ``xmin``: a dropped and recreated origin can be given the same
# identifier again, but never the same row.
DOCUMENT_FIELDS = frozenset(
    {
        "version",
        "identity",
        "fence",
        "owner",
        "expires",
        "generation",
        "policy_epoch",
        "status",
        "reason",
        "updated",
        "manifest",
        "history",
    }
)
POOL_DOCUMENT_FIELDS = frozenset({"control_origins", "origin_ids"})
ORIGIN_ROW_FIELD = "origin_xmins"
CONTROL_ORIGINS_MARKER = "pool-v1"

# Namespaces of this database, other than the given one, whose lease is live
# (``expires`` past the given server time) and whose document lacks the pool
# marker: an older worker, which filters only the pre-pool origin. Only the
# document's top-level pairs are inspected (the wire form is
# ``["dict", [[key, value], ...]]`` with tagged scalars), in strict mode with
# errors suppressed, so data nested in a manifest cannot pose as either field.
_CUTOVER_BLOCKERS_SQL = (
    "SELECT namespace FROM public.smplcache_control WHERE namespace <> %s"
    " AND jsonb_path_exists(document::jsonb,"
    ' \'strict $ ? (@[0] == "dict")[1][*] ? (@[0][0] == "str"'
    ' && @[0][1] == "expires" && @[1][0] == "int" && @[1][1] > $now)\','
    " jsonb_build_object('now', %s::bigint), true)"
    " AND NOT jsonb_path_exists(document::jsonb,"
    ' \'strict $[1][*] ? (@[0][0] == "str" && @[0][1] == "control_origins"'
    ' && @[1][0] == "str" && @[1][1] == "' + CONTROL_ORIGINS_MARKER + "\")',"
    " '{}', true)"
    " ORDER BY namespace LIMIT 100"
)


def _lock_unless(
    conn: Any, key: int, wait_ms: int, reason: str, done: Callable[[], bool]
) -> bool:
    """Take session advisory lock ``key``, unless ``done()`` comes true first.

    Returns whether the lock is now held. A lock that stays taken while the
    work stays undone for ``wait_ms`` is refused with ``reason``. The lock is
    polled, not waited for, so the refusal is a named one and the connection
    stays usable; nothing is held or left open between polls.
    """
    deadline = time.monotonic_ns() + wait_ms * 1_000_000
    while True:
        finished = done()
        got = (
            not finished
            and conn.execute("SELECT pg_try_advisory_lock(%s)", (key,)).fetchone()[0]
        )
        conn.commit()
        if finished or got:
            return bool(got)
        require(time.monotonic_ns() < deadline, reason)
        time.sleep(0.02)


def _under_lock(conn: Any, key: int, work: Callable[[], None]) -> None:
    """Run ``work`` and commit it, then release held advisory lock ``key``."""
    try:
        work()
        conn.commit()
    except BaseException:
        try:
            conn.rollback()
            conn.execute("SELECT pg_advisory_unlock(%s)", (key,))
            conn.commit()
        except Exception:
            # The caller discards a connection whose statement failed, and
            # closing the session releases the lock.
            pass
        raise
    conn.execute("SELECT pg_advisory_unlock(%s)", (key,))
    conn.commit()


def ensure_control_origins(conn: Any, pool: list[str], wait_ms: int) -> None:
    """Create whichever origins of ``pool`` (in pool order) are missing.

    Existence is read without any lock, so with the whole pool in place this
    waits for nobody. A missing origin is created under its own pool lock,
    the lock every control write on that origin holds, after checking again
    under it; one lock at a time. If that lock cannot be had within
    ``wait_ms`` while the origin is still missing, this refuses with
    ``control_origin_lock_timeout``.
    """
    present = (
        conn.execute(
            "SELECT array_agg(roname) FROM pg_replication_origin"
            " WHERE roname = ANY(%s)",
            (pool,),
        ).fetchone()[0]
        or []
    )
    conn.commit()
    for index, origin in enumerate(pool):
        if origin in present:
            continue

        def exists(origin: str = origin) -> bool:
            return (
                conn.execute(
                    "SELECT 1 FROM pg_replication_origin WHERE roname=%s", (origin,)
                ).fetchone()
                is not None
            )

        def create(origin: str = origin) -> None:
            if not exists(origin):
                conn.execute("SELECT pg_replication_origin_create(%s)", (origin,))

        key = _origin_lock_key(index)
        if _lock_unless(conn, key, wait_ms, "control_origin_lock_timeout", exists):
            _under_lock(conn, key, create)


def control_origin_rows(
    conn: Any, names: list[str]
) -> tuple[dict[str, int], dict[str, int]]:
    """For each of ``names`` that exists now: its numeric identifier, and
    the ``xmin`` of its ``pg_replication_origin`` row (raw, so a freeze
    does not change it; an origin row is never updated, only inserted and
    deleted)."""
    rows = conn.execute(
        "SELECT roname, roident, xmin::text FROM pg_replication_origin"
        " WHERE roname = ANY(%s)",
        (names,),
    ).fetchall()
    return (
        {str(name): int(ident) for name, ident, _ in rows},
        {str(name): int(xmin) for name, _, xmin in rows},
    )


def control_origin_name(database_oid: int | str, namespace: str) -> str:
    """The pool origin (within one database) for a namespace's control writes.

    ``<prefix><dboid>_p<index>``. The source filters exactly
    ``control_origin_names(dboid)``, so an origin of another database is
    never filtered, whatever its OID starts with.
    """
    return control_origin_names(database_oid)[control_origin_index(namespace)]


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in pairs:
        require(key not in out, "duplicate_json_key")
        out[key] = value
    return out


def canonical(value: Any) -> str:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    )


def digest(value: Any) -> str:
    return hashlib.sha256(canonical(value).encode()).hexdigest()


@lru_cache(maxsize=1)
def binary_fingerprint() -> str:
    """Bind recovery to installed package sources (immutable deployment required)."""
    root = Path(__file__).resolve().parent
    return digest(
        [
            [
                path.relative_to(root).as_posix(),
                hashlib.sha256(path.read_bytes()).hexdigest(),
            ]
            for path in sorted(root.rglob("*.py"))
        ]
    )


def postgres_incarnation(conn: Any) -> str:
    row = conn.execute(
        "SELECT s.system_identifier::text, c.timeline_id::text, d.oid::text "
        "FROM pg_control_system() s CROSS JOIN pg_control_checkpoint() c "
        "JOIN pg_database d ON d.datname = current_database()"
    ).fetchone()
    return ":".join(row)


# Authority clock in integer Unix milliseconds, floored, so that
# 1969-12-31 23:59:59.999 is -1. Neither expression yields an SQL REAL; the old
# julianday() REAL was 1 ms low for ordinary timestamps. SQLite still formats
# %f through a C double internally, so its expression is admitted only for
# millisecond-resolution values: 'now' is one (SQLite keeps it as integer
# milliseconds). Sub-millisecond inputs can disagree between %s and %f by a
# whole second on some SQLite versions (3.45.1: '1969-12-31 23:59:59.9995'
# gives 999), so callers must not pass them.
def _postgres_epoch_ms_sql(source: str) -> str:
    """Trusted SQL fragment only; ``source`` is a constant or a placeholder."""
    return f"floor(EXTRACT(EPOCH FROM {source}) * 1000)::bigint"


def _sqlite_epoch_ms_sql(source: str) -> str:
    """Trusted SQL fragment only; millisecond-resolution ``source`` values."""
    return (
        f"CAST(strftime('%s', {source}) AS INTEGER) * 1000"
        f" + CAST(substr(strftime('%f', {source}), 4, 3) AS INTEGER)"
    )


POSTGRES_NOW_MS_SQL = _postgres_epoch_ms_sql("clock_timestamp()")
SQLITE_NOW_MS_SQL = _sqlite_epoch_ms_sql("'now'")


# Host clocks. The default is ``time.time_ns``: integer nanoseconds, floored
# to the unit a check needs, with no float on the authorization path. A float
# ``time.time``-style clock (seconds) is still accepted so existing callers
# keep working, but it is imprecise: a 2026 epoch in a double has about 240 ns
# resolution, and about 1 in 10,000 readings lands in the next millisecond.
# Anything else (bool, NaN, infinity, strings) is refused by name.
HostClock = Callable[[], int | float]
NS_PER_MS = 1_000_000
NS_PER_S = 1_000_000_000


def host_clock_floor(clock: HostClock, ns_per_unit: int) -> int:
    """Read ``clock`` once and floor it to integer units (ms or s)."""
    value = clock()
    if type(value) is int:
        return value // ns_per_unit
    require(type(value) is float and math.isfinite(value), "invalid_host_clock")
    return math.floor(value * (NS_PER_S // ns_per_unit))


def _integer_ms(value: Any) -> int:
    require(type(value) is int, "authority_clock_not_integer")
    return value


def _postgres_decimal(value: Decimal) -> None:
    require(value.is_finite(), "nonfinite_decimal")
    require(
        (value.is_zero() or value.adjusted() < 131072)
        and int(value.as_tuple().exponent) >= -16383,
        "postgres_numeric_range_exceeded",
    )


def encode(value: Any, limits: Limits = Limits()) -> str:
    """Exact bounded wire codec, with no pickle, coercion or repr fallback."""
    count = 0

    def visit(item: Any, depth: int) -> Any:
        nonlocal count
        count += 1
        require(count <= limits.max_nodes and depth <= limits.max_depth, "state_limit")
        if item is NULL_GROUP_KEY:
            return ["sql_null_group", None]
        if item is None or type(item) in (bool, int, str):
            return [type(item).__name__, item]
        if isinstance(item, Decimal):
            _postgres_decimal(item)
            return ["decimal", str(item)]
        if type(item) is FloatKey:
            # Exact: float.hex() is a lossless, canonical spelling of the
            # binary value; no float arithmetic. Keys compare by IEEE
            # equality, so -0.0 and 0.0 are one key and share one spelling.
            # Non-finite values are never valid keys (JSON has no NaN/inf).
            try:
                wire = item.finite_wire_value()
            except (TypeError, ValueError) as exc:
                raise ProductionError(str(exc)) from exc
            return ["float_key", wire.hex()]
        if isinstance(item, (tuple, list)):
            return [
                "tuple" if isinstance(item, tuple) else "list",
                [visit(v, depth + 1) for v in item],
            ]
        if isinstance(item, Mapping):
            pairs = [
                [visit(k, depth + 1), visit(v, depth + 1)] for k, v in item.items()
            ]
            return ["dict", sorted(pairs, key=lambda pair: canonical(pair[0]))]
        raise ProductionError(f"unsupported_wire_type:{type(item).__name__}")

    blob = canonical(visit(value, 0))
    require(len(blob.encode()) <= limits.max_bytes, "state_bytes_limit")
    return blob


def decode(blob: str, limits: Limits = Limits()) -> Any:
    require(
        type(blob) is str and len(blob.encode()) <= limits.max_bytes,
        "state_bytes_limit",
    )
    try:
        data = json.loads(
            blob,
            object_pairs_hook=_unique,
            parse_constant=lambda _: require(False, "nonfinite_json"),
        )
    except (ValueError, RecursionError) as exc:
        raise ProductionError("invalid_state_json") from exc
    count = 0

    def visit(item: Any, depth: int) -> Any:
        nonlocal count
        count += 1
        require(count <= limits.max_nodes and depth <= limits.max_depth, "state_limit")
        require(type(item) is list and len(item) == 2, "invalid_wire_item")
        tag, value = item
        if tag == "NoneType":
            require(value is None, "invalid_null")
            return None
        if tag == "sql_null_group":
            require(value is None, "invalid_null_group")
            return NULL_GROUP_KEY
        if tag in ("bool", "int", "str"):
            require(type(value).__name__ == tag, "invalid_scalar")
            return value
        if tag == "decimal":
            require(type(value) is str, "invalid_decimal")
            try:
                result = Decimal(value)
            except Exception as exc:
                raise ProductionError("invalid_decimal") from exc
            _postgres_decimal(result)
            return result
        if tag == "float_key":
            require(type(value) is str, "invalid_float_key")
            try:
                number = float.fromhex(value)
            except (ValueError, OverflowError) as exc:
                raise ProductionError("invalid_float_key") from exc
            # Only the canonical spelling is accepted, so one key has one blob
            # (a negative zero is spelled as zero).
            key = FloatKey(number)
            try:
                canonical = key.finite_wire_value()
            except (TypeError, ValueError) as exc:
                raise ProductionError("invalid_float_key") from exc
            require(canonical.hex() == value, "invalid_float_key")
            return key
        require(type(value) is list, "invalid_sequence")
        if tag in ("list", "tuple"):
            items = [visit(v, depth + 1) for v in value]
            return tuple(items) if tag == "tuple" else items
        require(tag == "dict", "unknown_wire_tag")
        out: dict[Any, Any] = {}
        for pair in value:
            require(type(pair) is list and len(pair) == 2, "invalid_mapping_pair")
            key, val = visit(pair[0], depth + 1), visit(pair[1], depth + 1)
            try:
                require(key not in out, "duplicate_wire_key")
                out[key] = val
            except TypeError as exc:
                raise ProductionError("unhashable_wire_key") from exc
        return out

    return visit(data, 0)


@dataclass(frozen=True)
class Identity:
    source: str
    incarnation: str
    stream: str
    queries: str
    schema: str
    security: str
    binary: str
    codec: str = "smpl-generation-v1"

    def __post_init__(self) -> None:
        require(
            all(type(v) is str and 0 < len(v) <= 512 for v in asdict(self).values()),
            "invalid_identity",
        )
        require(self.codec == "smpl-generation-v1", "incompatible_codec")

    @property
    def fingerprint(self) -> str:
        return digest(asdict(self))


class ControlDocumentError(ProductionError):
    """The stored control document itself is missing, undecodable or malformed.

    Every other refusal of a control read is about the environment (a replica,
    a failover, a non-durable server), not about the document.
    """


@dataclass(frozen=True)
class Lease:
    owner: str
    fence: int


_IDENTITY_FIELDS = frozenset(Identity.__dataclass_fields__)
_HOLDER_FIELDS = frozenset({"pid", "started_us", "role", "nonce"})
_MANIFEST_FIELDS = frozenset(
    {
        "version",
        "identity",
        "generation",
        "fence",
        "policy_epoch",
        "offset",
        "transaction_id",
        "payload_hash",
        "outputs",
        "snapshot",
        "receipts",
        "digest",
    }
)
_RECEIPT_FIELDS = frozenset(
    {"generation", "offset", "transaction_id", "payload_hash", "digest"}
)
_OUTPUT_FIELDS = frozenset({"context", "valid", "value"})

# ``incident()`` reads a stored document of at most this many times
# ``Limits.max_bytes``; a larger one is hashed without being materialized.
INCIDENT_DOCUMENT_CAP = 2
INCIDENT_HASH_CHUNK = 1 << 20


def _counter(value: Any) -> bool:
    return type(value) is int and value >= 0


def _hex64(value: Any) -> bool:
    return type(value) is str and bool(re.fullmatch(r"[a-f0-9]{64}", value))


def _transaction_id(value: Any) -> bool:
    return type(value) is str and 0 < len(value) <= 256


def _valid_receipt(receipt: Any) -> None:
    """One ``history`` entry, as :meth:`Authority.publish` writes it."""
    require(
        type(receipt) is dict
        and set(receipt) == _RECEIPT_FIELDS
        and _counter(receipt["generation"])
        and _counter(receipt["offset"])
        and _transaction_id(receipt["transaction_id"])
        and _hex64(receipt["payload_hash"])
        and _hex64(receipt["digest"]),
        "invalid_authority_schema",
    )


def _valid_manifest(manifest: Any) -> None:
    """Every manifest field that a reader, worker or head dereferences."""
    require(
        type(manifest) is dict
        and set(manifest) == _MANIFEST_FIELDS
        and type(manifest["version"]) is int
        and manifest["version"] == 1
        and type(manifest["identity"]) is str
        and all(
            _counter(manifest[field])
            for field in ("generation", "fence", "policy_epoch", "offset")
        )
        and _transaction_id(manifest["transaction_id"])
        and _hex64(manifest["payload_hash"])
        and _hex64(manifest["digest"])
        and type(manifest["outputs"]) is dict
        and type(manifest["snapshot"]) is dict
        and type(manifest["receipts"]) is list,
        "invalid_authority_schema",
    )
    for key, output in manifest["outputs"].items():
        require(
            type(key) is str
            and bool(key)
            and type(output) is dict
            and set(output) - {"refusal"} == _OUTPUT_FIELDS
            and type(output["context"]) is str
            and bool(output["context"])
            and type(output["valid"]) is bool
            and _valid_refusal(output, manifest["offset"]),
            "invalid_authority_schema",
        )


def _valid_refusal(output: Mapping[str, Any], offset: int) -> bool:
    """An output's optional ``refusal``: only on an invalid output, with a
    reason, an offset at or before the generation's ``offset`` and, when it
    names them, the relation and column."""
    if "refusal" not in output:
        return True
    refusal = output["refusal"]
    return (
        output["valid"] is False
        and type(refusal) is dict
        and REFUSAL_REQUIRED <= set(refusal) <= REFUSAL_FIELDS
        and type(refusal["offset"]) is int
        and 0 <= refusal["offset"] <= offset
        and all(
            type(item) is str and 0 < len(item) <= 256
            for name, item in refusal.items()
            if name != "offset"
        )
    )


def _valid_holder(holder: Any) -> None:
    """The lease owner's source backend, as recorded when it was claimed."""
    require(
        type(holder) is dict
        and set(holder) == _HOLDER_FIELDS
        and all(
            type(holder[field]) is int and 0 <= holder[field] < 2**63
            for field in ("pid", "started_us", "role")
        )
        and type(holder["nonce"]) is str
        and bool(re.fullmatch(r"[0-9a-f]{32}", holder["nonce"])),
        "invalid_authority_schema",
    )


class Authority:
    """One row-lock/CAS domain for identity, ownership and complete generations.

    Connection factories must return fresh connections. PostgreSQL factories must
    connect to the durable writer, never a read replica. All SQL identifiers here
    are fixed; namespace and document contents are bound parameters.
    """

    def __init__(
        self,
        connect: Callable[[], Any],
        namespace: str,
        *,
        postgres: bool = False,
        limits: Limits = Limits(),
        persistent: bool = False,
    ) -> None:
        require(
            type(namespace) is str and 0 < len(namespace) <= 256, "invalid_namespace"
        )
        self.connect, self.namespace, self.postgres, self.limits = (
            connect,
            namespace,
            postgres,
            limits,
        )
        self.persistent = persistent
        self._session: Any = None
        self._guard = threading.RLock()
        self.last_committed: dict[str, Any] | None = None
        self.marker = "%s" if postgres else "?"
        # Fixed for the life of this authority (one database, one namespace):
        # computed once, not on every control write.
        self._lock_key = advisory_lock_key(namespace)
        self._origin: str | None = None
        self._names: list[str] = []
        self._pool: list[str] = []
        try:
            with self._connection(write=not postgres) as conn:
                if postgres:
                    self._initialize(conn)
                else:
                    conn.execute(
                        "CREATE TABLE IF NOT EXISTS smplcache_control (namespace TEXT PRIMARY KEY, document TEXT NOT NULL)"
                    )
                    conn.commit()
        except BaseException:
            # A refused start (a named lock timeout) leaves a persistent
            # session open, and nobody holds the authority to close it.
            self.close()
            raise

    def _initialize(self, conn: Any) -> None:
        """Create the control table and the origin pool, whichever is missing.

        What exists is read without a lock, so a start on a database that has
        both takes no shared lock and waits for nobody, whatever any writer
        or other start is doing. Authorities of any namespaces may start
        together on a database that has neither. ``CREATE TABLE IF NOT
        EXISTS`` is not safe against a concurrent creator, so a missing table
        is created under the database-wide init lock; a missing pool origin
        is created under its own pool lock (``ensure_control_origins``). The
        source filters on the whole pool and never peeks unless all of it
        exists, so all of it is created here, not only this namespace's
        member (an unused origin holds no replication-origin state). A lock
        that cannot be had in ``CONTROL_LOCK_WAIT_MS`` is a named refusal.
        """

        def table_exists() -> bool:
            return bool(
                conn.execute(
                    "SELECT to_regclass('public.smplcache_control') IS NOT NULL"
                ).fetchone()[0]
            )

        def create_table() -> None:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS public.smplcache_control (namespace TEXT PRIMARY KEY, document TEXT NOT NULL)"
            )

        if _lock_unless(
            conn,
            CONTROL_INIT_LOCK_KEY,
            CONTROL_LOCK_WAIT_MS,
            "control_init_lock_timeout",
            table_exists,
        ):
            _under_lock(conn, CONTROL_INIT_LOCK_KEY, create_table)
        self._origin_name(conn)
        ensure_control_origins(conn, self._pool, CONTROL_LOCK_WAIT_MS)

    @staticmethod
    def _ensure_origin(conn: Any, origin: str) -> None:
        """Create ``origin`` if it is missing. The caller holds its pool lock."""
        if not conn.execute(
            "SELECT 1 FROM pg_replication_origin WHERE roname=%s", (origin,)
        ).fetchone():
            conn.execute("SELECT pg_replication_origin_create(%s)", (origin,))
            conn.commit()

    @classmethod
    def sqlite(
        cls, path: str, namespace: str, *, limits: Limits = Limits()
    ) -> Authority:
        require(path != ":memory:", "durable_sqlite_path_required")

        def connect() -> Any:
            conn = sqlite3.connect(path, timeout=10)
            conn.execute("PRAGMA synchronous=FULL")
            return conn

        return cls(connect, namespace, limits=limits)

    def _open(self) -> Any:
        conn = self.connect()
        if self.postgres:
            try:
                conn.execute("SET search_path = pg_catalog, public")
                conn.execute("SET statement_timeout = '5s'")
                conn.execute("SET lock_timeout = '5s'")
                conn.commit()
            except BaseException:
                conn.close()
                raise
        return conn

    def _origin_name(self, conn: Any) -> str:
        if self._origin is None:
            oid = conn.execute(
                "SELECT oid::text FROM pg_database WHERE datname=current_database()"
            ).fetchone()[0]
            self._names = control_origin_names(oid)
            self._pool = self._names[:CONTROL_ORIGIN_POOL]
            self._origin = control_origin_name(oid, self.namespace)
        return self._origin

    def _origin_rows(self, conn: Any) -> tuple[dict[str, int], dict[str, int]]:
        """The numeric identifier and catalog-row ``xmin`` of each control
        origin of this database that exists now: the whole pool (refused
        otherwise) and the pre-pool origin if an older release left it."""
        self._origin_name(conn)
        ids, xmins = control_origin_rows(conn, self._names)
        require(all(name in ids for name in self._pool), "control_origin_required")
        return ids, xmins

    def _bind_origin_rows(self, conn: Any, doc: dict[str, Any]) -> None:
        """Bind a namespace an older release bootstrapped (no identifiers
        yet), in ``doc``: identifiers and rows as they are now. Never changes
        an existing binding."""
        if doc.get("origin_ids") is None:
            doc["origin_ids"], doc[ORIGIN_ROW_FIELD] = self._origin_rows(conn)

    def _bind_rows_at_acquisition(self, conn: Any, doc: dict[str, Any]) -> None:
        """A document bound by identifier only (the previous release): bind
        its rows as they are now if every bound identifier still matches,
        otherwise block it, in this same write. Rows once bound are never
        rebound; only a bootstrap rebinds.

        Binding is trust on first use: an origin recreated under its old
        identifier before this acquisition cannot be told apart in the
        catalog. A mismatch is proof that the binding no longer holds, so it
        is recorded here and then, as for a refused peek, only a new
        snapshot recovers; it is never left for a later, matching look."""
        if doc.get("origin_ids") is None or doc.get(ORIGIN_ROW_FIELD) is not None:
            return
        if (doc["status"], doc["reason"]) == ("blocked", "control_origin_replaced"):
            # Already proven replaced: a later acquisition that finds the
            # identifiers matching again (an origin recreated in the same
            # slot) must not bind them; only a bootstrap recovers.
            return
        ids, xmins = control_origin_rows(conn, list(doc["origin_ids"]))
        if ids == doc["origin_ids"]:
            doc[ORIGIN_ROW_FIELD] = xmins
        else:
            doc.update(status="blocked", reason="control_origin_replaced")

    def _cutover_blockers(self, conn: Any, now: int) -> list[str]:
        if not self.postgres:
            return []
        return [
            str(row[0])
            for row in conn.execute(
                _CUTOVER_BLOCKERS_SQL, (self.namespace, now)
            ).fetchall()
        ]

    def cutover_blockers(self) -> list[str]:
        """Other namespaces of this database (at most 100) that a worker of
        an older release holds now: their lease is live and their document
        lacks the pool marker. While any exists, :meth:`acquire` refuses
        with ``control_origin_cutover_incomplete``."""
        if not self.postgres:
            return []
        with self._connection(write=False) as conn:
            if not conn.execute(
                "SELECT to_regclass('public.smplcache_control') IS NOT NULL"
            ).fetchone()[0]:
                conn.rollback()
                return []
            now = _integer_ms(
                conn.execute(f"SELECT {POSTGRES_NOW_MS_SQL}").fetchone()[0]
            )
            blockers = self._cutover_blockers(conn, now)
            conn.rollback()
            return blockers

    @staticmethod
    def _alive(conn: Any) -> bool:
        try:
            conn.execute("SELECT 1").fetchone()
            conn.rollback()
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
        """Close a persistent control session (no effect otherwise)."""
        with self._guard:
            if self._session is not None:
                try:
                    self._session.close()
                finally:
                    self._session = None

    @contextmanager
    def _connection(self, write: bool = True) -> Iterator[Any]:
        """Yield a control connection; writes run inside the replication origin.

        PostgreSQL 16 permits one active session per replication origin, so
        origin setup is serialized by a session advisory lock that is held only
        for the duration of one write and released afterwards. The origin is
        the namespace's member of a fixed per-database pool and the lock key
        covers exactly that origin (``advisory_lock_key``), so namespaces on
        different pool origins never wait for each other. With
        ``persistent=True`` (one worker process), the same connection is reused
        across calls; any non-refusal failure discards it.
        """
        # Only a shared persistent session needs in-process serialization;
        # independent connections keep concurrent reads concurrent.
        with self._guard if self.persistent else nullcontext():
            if self.persistent:
                if self._session is not None and not self._alive(self._session):
                    # A source restart or idle timeout killed the reused
                    # session before this call issued any statement, so
                    # reconnecting cannot repeat or split a transaction. The
                    # probe narrows the window but cannot close it: a session
                    # that dies after the probe fails this call's first
                    # statement, the call commits and acknowledges nothing,
                    # and the next call reconnects.
                    self._discard()
                if self._session is None:
                    self._session = self._open()
                conn = self._session
            else:
                conn = self._open()
            origin_selected = locked = False
            healthy = True
            try:
                if self.postgres and write:
                    conn.execute("SELECT pg_advisory_lock(%s)", (self._lock_key,))
                    locked = True
                    origin = self._origin_name(conn)
                    # A control write never runs without its origin: the
                    # source would decode it as a change of its own and
                    # publish again, endlessly. If the origin was dropped it
                    # is recreated here, under the lock that covers it.
                    self._ensure_origin(conn, origin)
                    conn.execute(
                        "SELECT pg_replication_origin_session_setup(%s)", (origin,)
                    )
                    origin_selected = True
                    conn.commit()
                yield conn
            except BaseException as exc:
                healthy = isinstance(exc, ProductionError)
                try:
                    conn.rollback()
                except Exception:
                    healthy = False
                raise
            finally:
                try:
                    if origin_selected or locked:
                        conn.rollback()
                        if origin_selected:
                            conn.execute("SELECT pg_replication_origin_session_reset()")
                        if locked:
                            conn.execute(
                                "SELECT pg_advisory_unlock(%s)", (self._lock_key,)
                            )
                        conn.commit()
                except Exception:
                    healthy = False
                    raise
                finally:
                    if not self.persistent or not healthy:
                        try:
                            conn.close()
                        finally:
                            if self.persistent:
                                self._session = None

    @contextmanager
    def _locked(
        self,
        identity: Identity | None = None,
        *,
        write: bool = True,
        row_lock: bool = False,
    ) -> Iterator[tuple[dict[str, Any], int]]:
        with self._locked_conn(identity, write=write, row_lock=row_lock) as (
            _,
            doc,
            now,
        ):
            yield doc, now

    @contextmanager
    def _locked_conn(
        self,
        identity: Identity | None = None,
        *,
        write: bool = True,
        row_lock: bool = False,
    ) -> Iterator[tuple[Any, dict[str, Any], int]]:
        """``_locked``, also yielding the connection of its transaction."""
        with self._connection(write) as conn:
            conn.execute("BEGIN" if self.postgres else "BEGIN IMMEDIATE")
            if self.postgres:
                conn.execute("SET LOCAL synchronous_commit = 'on'")
                require(
                    not conn.execute("SELECT pg_is_in_recovery()").fetchone()[0],
                    "authority_is_replica",
                )
                now = _integer_ms(
                    conn.execute(f"SELECT {POSTGRES_NOW_MS_SQL}").fetchone()[0]
                )
            else:
                now = _integer_ms(
                    conn.execute(f"SELECT {SQLITE_NOW_MS_SQL}").fetchone()[0]
                )
            if identity is not None:
                initial = {
                    "version": 1,
                    "identity": asdict(identity),
                    "fence": 0,
                    "owner": "",
                    "expires": 0,
                    "generation": 0,
                    "policy_epoch": 1,
                    "status": "uninitialized",
                    "reason": "snapshot_required",
                    "updated": now,
                    "manifest": None,
                    "history": [],
                }
                if self.postgres:
                    initial.update(
                        {
                            "control_origins": CONTROL_ORIGINS_MARKER,
                            "origin_ids": None,
                            ORIGIN_ROW_FIELD: None,
                        }
                    )
                conn.execute(
                    f"INSERT INTO smplcache_control(namespace, document) VALUES ({self.marker}, {self.marker}) ON CONFLICT(namespace) DO NOTHING",
                    (self.namespace, encode(initial, self.limits)),
                )
            suffix = " FOR UPDATE" if self.postgres and (write or row_lock) else ""
            # A document over the limit is refused without fetching it.
            size = self._size_sql
            row = conn.execute(
                f"SELECT CASE WHEN {size} <= {int(self.limits.max_bytes)} THEN document END,"
                f" {size} FROM smplcache_control WHERE namespace = {self.marker}{suffix}",
                (self.namespace,),
            ).fetchone()
            if row is None:
                raise ControlDocumentError("authority_uninitialized")
            if row[0] is None:
                raise ControlDocumentError("state_bytes_limit")
            if self.postgres:
                # A competing transaction may have held the row lock. Lease
                # validation must use server time AFTER that wait, not before it.
                now = _integer_ms(
                    conn.execute(f"SELECT {POSTGRES_NOW_MS_SQL}").fetchone()[0]
                )
            doc = self._parse_document(row[0])
            if identity is not None:
                require(
                    doc["identity"] == asdict(identity),
                    "identity_mismatch_requires_new_namespace",
                )
            if self.postgres:
                require(
                    postgres_incarnation(conn) == doc["identity"]["incarnation"],
                    "source_failover_requires_new_snapshot",
                )
                require(
                    conn.execute("SHOW fsync").fetchone()[0] == "on",
                    "durable_authority_required",
                )
            before = encode(doc, self.limits)
            yield conn, doc, now
            after = encode(doc, self.limits)
            require(write or before == after, "read_only_authority_mutated")
            if before != after:
                conn.execute(
                    f"UPDATE smplcache_control SET document = {self.marker} WHERE namespace = {self.marker}",
                    (after, self.namespace),
                )
            conn.commit()

    def _parse_document(self, raw: Any) -> dict[str, Any]:
        """Decode and validate a stored control document."""
        try:
            # SQLite can hold a BLOB in the TEXT column; it is not a document.
            require(type(raw) is str, "invalid_state_text")
            doc = decode(raw, self.limits)
            require(
                type(doc) is dict
                and type(doc.get("version")) is int
                and doc["version"] == 1,
                "incompatible_authority",
            )
            # ``holder`` is optional: a document written before a worker bound
            # its source session, or by a release without one, has none. A
            # document an older release wrote has no pool fields either; this
            # release adds them at its first lease or bootstrap.
            fields = set(doc) - {"holder"}
            require(
                fields == DOCUMENT_FIELDS
                or (
                    self.postgres
                    and fields - {ORIGIN_ROW_FIELD}
                    == DOCUMENT_FIELDS | POOL_DOCUMENT_FIELDS
                    and doc["control_origins"] == CONTROL_ORIGINS_MARKER
                    and (
                        doc["origin_ids"] is None
                        or (
                            type(doc["origin_ids"]) is dict
                            and all(
                                type(k) is str and type(v) is int and v > 0
                                for k, v in doc["origin_ids"].items()
                            )
                        )
                    )
                    # Optional: a document written before rows were bound.
                    # Rows are bound for exactly the bound identifiers.
                    and (
                        doc.get(ORIGIN_ROW_FIELD) is None
                        or (
                            type(doc[ORIGIN_ROW_FIELD]) is dict
                            and type(doc["origin_ids"]) is dict
                            and set(doc[ORIGIN_ROW_FIELD]) == set(doc["origin_ids"])
                            and all(
                                type(k) is str and type(v) is int and 0 <= v < 2**32
                                for k, v in doc[ORIGIN_ROW_FIELD].items()
                            )
                        )
                    )
                ),
                "invalid_authority_schema",
            )
            identity = doc["identity"]
            require(
                type(identity) is dict
                and set(identity) == _IDENTITY_FIELDS
                and all(type(value) is str for value in identity.values())
                and type(doc["owner"]) is str
                and type(doc["reason"]) is str
                and len(doc["reason"]) <= 256
                and type(doc["history"]) is list,
                "invalid_authority_schema",
            )
            # Lengths and the pinned codec, exactly as a constructed Identity.
            Identity(**identity)
            for receipt in doc["history"]:
                _valid_receipt(receipt)
            if "holder" in doc:
                _valid_holder(doc["holder"])
            for field in ("fence", "expires", "generation", "policy_epoch", "updated"):
                require(
                    type(doc[field]) is int and doc[field] >= 0,
                    "invalid_authority_counter",
                )
            require(
                doc["status"] in ("uninitialized", "ready", "blocked"),
                "invalid_authority_status",
            )
            if doc["manifest"] is not None:
                manifest = doc["manifest"]
                _valid_manifest(manifest)
                require(
                    manifest["generation"] == doc["generation"]
                    and manifest.get("identity") == digest(doc["identity"]),
                    "foreign_generation",
                )
                expected_digest = hashlib.sha256(
                    encode(
                        {k: v for k, v in manifest.items() if k != "digest"},
                        self.limits,
                    ).encode()
                ).hexdigest()
                require(manifest.get("digest") == expected_digest, "corrupt_generation")
        except ProductionError as exc:
            raise ControlDocumentError(str(exc)) from exc
        return cast(dict[str, Any], doc)

    @staticmethod
    def _owns(doc: dict[str, Any], lease: Lease, now: int) -> None:
        require(
            doc["owner"] == lease.owner
            and doc["fence"] == lease.fence
            and doc["expires"] > now,
            "stale_or_expired_owner",
        )

    def acquire(self, identity: Identity, owner: str, ttl_ms: int = 30_000) -> Lease:
        require(type(owner) is str and 0 < len(owner) <= 256, "invalid_owner")
        require(type(ttl_ms) is int and 100 <= ttl_ms <= 300_000, "invalid_lease_ttl")
        with self._locked_conn(identity) as (conn, doc, now):
            require(doc["expires"] <= now, "owner_already_active")
            if self.postgres:
                # Mixed-version fence. A worker of an older release filters
                # only the pre-pool origin, so it would decode every control
                # write of this release (all under pool origins) as a source
                # transaction. While one holds a live lease on this database,
                # this release takes no lease and so writes nothing under a
                # pool origin; the refusal rolls back. Checked at every lease
                # acquisition, so an older worker that starts later is seen
                # by the next one, not by owners already running.
                require(
                    not self._cutover_blockers(conn, now),
                    "control_origin_cutover_incomplete",
                )
                doc["control_origins"] = CONTROL_ORIGINS_MARKER
                doc.setdefault("origin_ids", None)
                # A namespace bound by identifier only: bind its rows now,
                # or block it if its identifiers no longer match.
                self._bind_rows_at_acquisition(conn, doc)
            doc.update(owner=owner, fence=doc["fence"] + 1, expires=now + ttl_ms)
            # A recorded source backend belonged to the previous lease.
            doc.pop("holder", None)
            return Lease(owner, doc["fence"])

    def renew(self, lease: Lease, ttl_ms: int = 30_000) -> None:
        require(type(ttl_ms) is int and 100 <= ttl_ms <= 300_000, "invalid_lease_ttl")
        with self._locked() as (doc, now):
            self._owns(doc, lease, now)
            doc["expires"] = now + ttl_ms

    def release(self, lease: Lease) -> None:
        with self._locked() as (doc, now):
            self._owns(doc, lease, now)
            doc["expires"] = 0
            doc.pop("holder", None)

    def record_holder(self, lease: Lease, holder: dict[str, Any]) -> None:
        """Record the live lease owner's source backend (see ``PostgresSource``).

        Written once per source session, when the worker claims it. Readers
        exempt a slot's active backend only if it is the one recorded here.
        """
        _valid_holder(holder)
        with self._locked() as (doc, now):
            self._owns(doc, lease, now)
            doc["holder"] = dict(holder)

    def settled(self) -> tuple[dict[str, Any], int]:
        """Read the committed document under its row lock.

        Unlike :meth:`view`, this waits for any transaction still writing the
        row to end, for example a publication whose COMMIT reply was lost
        while the server is still completing it (its locks are held until it
        has). What it returns is therefore the definite outcome of every
        earlier write. If such a transaction outlasts the control lock
        timeout this raises, and the outcome is still unknown.

        Only the row is locked. The origin session and its advisory lock are
        not taken: a backend that is going away releases that lock before its
        origin session, which would make this fail although the outcome is
        already decided. This is read-only for source data and for the
        document, but it is not free of WAL: locking the row assigns a
        transaction id and writes a row-lock record, outside any control
        origin. PostgreSQL 16 logical decoding emits nothing for a
        transaction whose only record is a row lock (a native test pins
        this), so on that version the worker does not see it.
        """
        with self._locked(write=False, row_lock=True) as (doc, now):
            return doc, now

    def bind_control_origins(self, lease: Lease) -> dict[str, int]:
        """Complete a missing origin binding (``_bind_origin_rows``): a
        document of an older release, which used only the pre-pool origin.
        Any existing binding is kept, and rows of one bound by identifier
        only are bound at lease acquisition, not here: only a bootstrap,
        which starts a new slot, rebinds."""
        require(self.postgres, "control_origins_postgres_only")
        with self._locked_conn() as (conn, doc, now):
            self._owns(doc, lease, now)
            doc["control_origins"] = CONTROL_ORIGINS_MARKER
            self._bind_origin_rows(conn, doc)
            return dict(doc["origin_ids"])

    def view(self) -> tuple[dict[str, Any], int]:
        """Read the committed document without a row lock or replication origin.

        Read-only views never write, so they need neither the origin session
        (which only filters this cache's own writes from its change feed) nor
        the advisory lock that serializes origin setup. A view linearizes at
        its committed-snapshot read.
        """
        with self._locked(write=False) as (doc, now):
            return doc, now

    def block(self, lease: Lease, reason: str) -> None:
        require(type(reason) is str and 0 < len(reason) <= 256, "invalid_block_reason")
        with self._locked() as (doc, now):
            self._owns(doc, lease, now)
            doc.update(status="blocked", reason=reason)

    def revoke(self) -> int:
        """Trusted administration boundary: invalidate all previously issued tokens."""
        with self._locked() as (doc, _):
            doc["policy_epoch"] += 1
            doc.update(
                status="blocked", reason="authorization_changed_requires_snapshot"
            )
            return doc["policy_epoch"]

    def caught_up(
        self, lease: Lease, generation: int, offset: int, observed_at: int
    ) -> None:
        """Worker-only heartbeat after a verified, exhausted native WAL peek."""
        with self._locked() as (doc, now):
            self._owns(doc, lease, now)
            require(
                doc["status"] == "ready"
                and doc["generation"] == generation
                and doc["manifest"]["offset"] == offset,
                "heartbeat_generation_changed",
            )
            require(
                type(observed_at) is int and 0 <= observed_at <= now,
                "invalid_freshness_observation",
            )
            doc["updated"] = max(doc["updated"], observed_at)

    def publish(
        self,
        lease: Lease,
        identity: Identity,
        *,
        expected_generation: int,
        previous_offset: int | None,
        offset: int,
        transaction_id: str,
        payload_hash: str,
        outputs: dict[str, Any],
        snapshot: dict[str, Any],
        receipts: list[Any],
        bootstrap: bool = False,
        observed_at: int | None = None,
    ) -> dict[str, Any]:
        """Commit one complete generation.

        ``observed_at`` (authority milliseconds) is optional freshness: the
        caller asserts that every source commit made before that instant is
        reflected in this generation (an exported snapshot taken after it, or
        a native peek, read after it, that this generation fully drained). It
        advances ``updated`` like :meth:`caught_up`, so continuous writes with
        no idle polls do not trip ``source_lag_limit``.
        """
        require(type(offset) is int and offset >= 0, "invalid_source_offset")
        require(
            observed_at is None or (type(observed_at) is int and observed_at >= 0),
            "invalid_freshness_observation",
        )
        require(
            type(expected_generation) is int and expected_generation >= 0,
            "invalid_generation",
        )
        require(valid_transaction_id(transaction_id), "invalid_transaction_identity")
        require(
            type(payload_hash) is str
            and bool(re.fullmatch(r"[a-f0-9]{64}", payload_hash)),
            "invalid_payload_hash",
        )
        require(
            type(outputs) is dict and len(outputs) <= self.limits.max_outputs,
            "output_limit",
        )
        require(
            type(snapshot) is dict
            and type(receipts) is list
            and len(receipts) <= self.limits.max_events * self.limits.max_outputs,
            "invalid_generation_state",
        )
        candidate = decode(
            encode(
                {"outputs": outputs, "snapshot": snapshot, "receipts": receipts},
                self.limits,
            ),
            self.limits,
        )
        require(set(outputs) == set(snapshot), "incomplete_output_snapshot_generation")
        for key, output in candidate["outputs"].items():
            require(
                type(key) is str
                and bool(key)
                and type(output) is dict
                and set(output) - {"refusal"} == {"context", "valid", "value"},
                "invalid_output_schema",
            )
            # Why an invalid output is refused: a reason, the offset of the
            # generation that refused it and, when the refusal names them,
            # the relation and column. It is part of the output, so it is
            # carried by every later generation until a new snapshot
            # replaces the output.
            require(_valid_refusal(output, offset), "invalid_output_refusal")
            require(
                type(output["context"]) is str
                and bool(output["context"])
                and type(output["valid"]) is bool,
                "invalid_output_identity",
            )
        with self._locked_conn(identity) as (conn, doc, now):
            self._owns(doc, lease, now)
            for old in doc["history"]:
                if old["transaction_id"] == transaction_id:
                    require(
                        old["payload_hash"] == payload_hash and old["offset"] == offset,
                        "conflicting_replay",
                    )
                    self.last_committed = doc
                    return {"duplicate": True, **old}
            require(doc["generation"] == expected_generation, "generation_conflict")
            current = doc["manifest"]
            actual_offset = None if current is None else current["offset"]
            require(previous_offset == actual_offset, "source_gap_or_reorder")
            if not bootstrap:
                require(
                    doc["status"] == "ready" and actual_offset is not None,
                    "aligned_snapshot_required",
                )
                require(
                    set(outputs) == set(current["outputs"]),
                    "incomplete_transaction_outputs",
                )
                require(
                    isinstance(actual_offset, int) and offset > actual_offset,
                    "old_or_reordered_source_offset",
                )
            else:
                require(
                    actual_offset is None or offset >= actual_offset,
                    "snapshot_offset_regressed",
                )
                if self.postgres:
                    # A new slot starts here: bind the numeric identifier of
                    # every control origin its filter will use.
                    doc["control_origins"] = CONTROL_ORIGINS_MARKER
                    doc["origin_ids"], doc[ORIGIN_ROW_FIELD] = self._origin_rows(conn)
            if observed_at is not None:
                require(observed_at <= now, "invalid_freshness_observation")
                doc["updated"] = max(doc["updated"], observed_at)
            generation = doc["generation"] + 1
            manifest = {
                "version": 1,
                "identity": identity.fingerprint,
                "generation": generation,
                "fence": lease.fence,
                "policy_epoch": doc["policy_epoch"],
                "offset": offset,
                "transaction_id": transaction_id,
                "payload_hash": payload_hash,
                **candidate,
            }
            manifest["digest"] = hashlib.sha256(
                encode(manifest, self.limits).encode()
            ).hexdigest()
            receipt = {
                "generation": generation,
                "offset": offset,
                "transaction_id": transaction_id,
                "payload_hash": payload_hash,
                "digest": manifest["digest"],
            }
            # Commit receipts keep exactly COMMIT_RECEIPT_FIELDS: the audit
            # exporter accepts nothing else. A refusal is durable in the
            # manifest (output["refusal"], with the refusing transaction's
            # offset) and counted by incident()["refused_outputs"].
            doc.update(
                generation=generation,
                manifest=manifest,
                status="ready",
                reason="",
            )
            doc["history"] = (doc["history"] + [receipt])[-self.limits.receipt_window :]
            # Read only by the caller after this call returns normally, i.e.
            # after the enclosing transaction has committed.
            self.last_committed = doc
            return {"duplicate": False, **receipt}

    @property
    def _size_sql(self) -> str:
        """The stored document's size in bytes, computed by the server."""
        return (
            "octet_length(document)"
            if self.postgres
            else "length(CAST(document AS BLOB))"
        )

    def _raw_document(self) -> tuple[str, int, bytes | None] | None:
        """``(sha256, length, bytes)`` of the stored document, undecoded.

        ``None`` if there is no row. The bytes are ``None`` when the document
        is over ``INCIDENT_DOCUMENT_CAP * Limits.max_bytes``: it is then hashed
        by the server (PostgreSQL) or in bounded chunks (SQLite), and never
        materialized here.
        """
        cap = INCIDENT_DOCUMENT_CAP * self.limits.max_bytes
        where = f"FROM smplcache_control WHERE namespace = {self.marker}"
        with self._connection(write=False) as conn:
            conn.execute("BEGIN")
            try:
                if self.postgres:
                    # The bytes a UTF-8 client receives, hashed in place.
                    utf8 = "convert_to(document, 'UTF8')"
                    row = conn.execute(
                        f"SELECT encode(sha256({utf8}), 'hex'), octet_length({utf8}),"
                        f" CASE WHEN octet_length({utf8}) <= %s THEN document END {where}",
                        (cap, self.namespace),
                    ).fetchone()
                    if row is None:
                        return None
                    raw = row[2]
                    return (
                        str(row[0]),
                        int(row[1]),
                        None if raw is None else raw.encode("utf-8", "surrogateescape"),
                    )
                # SQLite stores any value in a TEXT column: a BLOB, or text
                # that is not UTF-8, cannot be fetched as ``str``. Its driver's
                # decode error also quotes the stored text, so the bytes are
                # read as a BLOB: by incremental BLOB I/O where the driver has
                # it (Python 3.11+), which reads the stored pages a chunk at a
                # time, and otherwise by ``substr`` chunks, which bound only
                # what Python receives (SQLite loads the value for each one).
                blobopen = getattr(conn, "blobopen", None)
                if callable(blobopen):
                    try:
                        return self._blob_document(conn, blobopen, where, cap)
                    except sqlite3.Error:
                        # No rowid (a WITHOUT ROWID table made beforehand) or
                        # no incremental I/O for this value: read by chunks.
                        pass
                row = conn.execute(
                    f"SELECT length(CAST(document AS BLOB)) {where}", (self.namespace,)
                ).fetchone()
                if row is None or row[0] is None:
                    return None
                length = int(row[0])
                if length <= cap:
                    blob = conn.execute(
                        f"SELECT CAST(document AS BLOB) {where}", (self.namespace,)
                    ).fetchone()[0]
                    data = bytes(blob)
                    return hashlib.sha256(data).hexdigest(), len(data), data
                hasher, chunk = hashlib.sha256(), min(INCIDENT_HASH_CHUNK, cap)
                for start in range(1, length + 1, chunk):
                    hasher.update(
                        bytes(
                            conn.execute(
                                f"SELECT substr(CAST(document AS BLOB), ?, ?) {where}",
                                (start, chunk, self.namespace),
                            ).fetchone()[0]
                        )
                    )
                return hasher.hexdigest(), length, None
            finally:
                conn.rollback()

    def _blob_document(
        self, conn: Any, blobopen: Any, where: str, cap: int
    ) -> tuple[str, int, bytes | None] | None:
        """``_raw_document`` on SQLite by incremental BLOB I/O."""
        row = conn.execute(f"SELECT rowid {where}", (self.namespace,)).fetchone()
        if row is None:
            return None
        with blobopen("smplcache_control", "document", row[0], readonly=True) as blob:
            length = len(blob)
            if length <= cap:
                data = bytes(blob.read())
                return hashlib.sha256(data).hexdigest(), len(data), data
            hasher = hashlib.sha256()
            chunk = min(INCIDENT_HASH_CHUNK, cap)
            while piece := blob.read(chunk):
                hasher.update(piece)
            return hasher.hexdigest(), length, None

    def incident(self) -> dict[str, Any]:
        """Bounded diagnostics without SQL results, credentials or tenant claims.

        An uninitialized or corrupt control row is exactly when an operator needs
        this report, so it yields a redacted bundle (an error code and a SHA-256
        of the stored bytes, never the document) instead of raising. The code is
        a fixed refusal reason or an exception class name. An exception message
        is never reported: a driver's decode error can quote the stored text.
        """
        fault: Exception | None = None
        try:
            doc, now = self.view()
        except ControlDocumentError as exc:
            error = str(exc)
        except ProductionError:
            # A replica, a failover, a non-durable server: the document may be
            # fine, so this is a refusal to report, not an unreadable document.
            raise
        except (KeyError, TypeError, IndexError, ValueError) as exc:
            # A backstop: interpreting a document that decoded but that the
            # schema check let through. It is reported as unreadable.
            error = type(exc).__name__
        except Exception as exc:
            error, fault = type(exc).__name__, exc
        else:
            return {
                "version": 1,
                "namespace_digest": digest(self.namespace),
                "identity_digest": digest(doc["identity"]),
                "generation": doc["generation"],
                "fence": doc["fence"],
                "status": doc["status"],
                "reason": doc["reason"],
                "lag_ms": max(0, now - doc["updated"]),
                "lease_live": doc["expires"] > now,
                "manifest_digest": (
                    None if doc["manifest"] is None else doc["manifest"]["digest"]
                ),
                "retained_receipts": len(doc["history"]),
                # Outputs refused in the current generation, by cause: no
                # keys, contexts or values, only schema names.
                "refused_outputs": (
                    []
                    if doc["manifest"] is None
                    else _refusal_counts(doc["manifest"]["outputs"].values())
                ),
                "encoded_bytes": len(encode(doc, self.limits).encode()),
                "limits": asdict(self.limits),
            }
        # Outside the handlers, so a failure here (an unreachable authority)
        # does not carry the first exception and its message as context.
        stored = self._raw_document()
        raw = None if stored is None else stored[2]
        if fault is not None and self._document_parses(raw):
            # The stored document is sound: the driver failed for another
            # reason (a timeout, a lost connection), which is not corruption.
            raise fault
        return {
            "version": 1,
            "namespace_digest": digest(self.namespace),
            "status": "unreadable",
            "error": error,
            "document_sha256": None if stored is None else stored[0],
            "document_bytes": None if stored is None else stored[1],
            "oversized": stored is not None and raw is None,
            "limits": asdict(self.limits),
        }

    def _document_parses(self, raw: bytes | None) -> bool:
        if raw is None:
            # Absent, or too large to be a valid document at all.
            return False
        try:
            self._parse_document(raw.decode("utf-8"))
        except (UnicodeDecodeError, ProductionError):
            return False
        return True


_CLUSTER_MOVE_RETRIES = 3
_CLUSTER_MOVE_BACKOFF_S = 0.01

# Resolved once: redis is an optional driver, and these helpers also serve
# fakes and other clients when it is absent.
_RedisCluster: Any = None
_SLOT_MIGRATING: tuple[type[BaseException], ...] = ()
_SLOT_MOVED: tuple[type[BaseException], ...] = ()
_RETRIES_EXHAUSTED: type[BaseException] | None = None
# The message redis-py gives that error, the same from 5.0.0 through 8.1.0.
_RETRIES_EXHAUSTED_MESSAGES = frozenset({"TTL exhausted."})
_NODE_UNREACHABLE: tuple[type[BaseException], ...] = ()
_NODE_TIMED_OUT: tuple[type[BaseException], ...] = ()
_NOT_A_NODE_FAILURE: tuple[type[BaseException], ...] = ()
try:
    from redis.cluster import RedisCluster as _RedisCluster
    from redis.exceptions import (
        AskError as _AskError,
        AuthenticationError as _AuthenticationError,
        ClusterError as _ClusterError,
        ConnectionError as _RedisConnectionError,
        MaxConnectionsError as _MaxConnectionsError,
        MovedError as _MovedError,
        TimeoutError as _RedisTimeoutError,
        TryAgainError as _TryAgainError,
    )

    _SLOT_MIGRATING = (_AskError, _TryAgainError)
    _SLOT_MOVED = (_MovedError,)
    _RETRIES_EXHAUSTED = _ClusterError
    _NODE_UNREACHABLE = (_RedisConnectionError, _RedisTimeoutError)
    _NODE_TIMED_OUT = (_RedisTimeoutError,)
    # ConnectionError subclasses raised on this side of the socket (an
    # exhausted pool, refused credentials): redis-py re-raises them without a
    # topology refresh, and so does this module.
    _NOT_A_NODE_FAILURE = (_MaxConnectionsError, _AuthenticationError)
except ImportError:  # pragma: no cover - redis is an optional driver
    pass


def _is_cluster_move(exc: BaseException) -> bool:
    """Whether ``exc`` is an ASK or TRYAGAIN answer: a slot is mid-migration.

    ``MovedError`` (an ``AskError`` subclass) is a stale topology, not a
    migration. Nothing else counts either: a down cluster or master, an
    unreachable node and an exhausted redirection budget are an unavailable
    backend.
    """
    return isinstance(exc, _SLOT_MIGRATING) and not isinstance(exc, _SLOT_MOVED)


def _retries_exhausted(exc: BaseException) -> bool:
    """A cluster client's bare ``ClusterError("TTL exhausted.")``.

    It ends that client's own redirection loop, which sixteen TRYAGAINs (a
    straddling slot) and sixteen MOVEDs (a flapping topology) both reach. It
    says which only for a multi-key command, and only after a per-key probe.
    Only that exact type with that exact message counts: any other
    ``ClusterError`` (or subclass) is an unavailable backend, as before.
    """
    return (
        _RETRIES_EXHAUSTED is not None
        and type(exc) is _RETRIES_EXHAUSTED
        and len(exc.args) == 1
        and isinstance(exc.args[0], str)
        and exc.args[0] in _RETRIES_EXHAUSTED_MESSAGES
    )


def redis_get_bounded(client: Any, key: str) -> Any:
    """GET one key, retrying a live slot migration a bounded number of times.

    Only an ASK/TRYAGAIN answer this call sees itself is retried. A cluster
    client follows those on its own and reports its exhausted budget as a
    bare ``ClusterError``; that is raised unchanged, so the two retry budgets
    never multiply and a single-key redirection loop (which is not a
    migration) is an unavailable backend.
    """
    for attempt in range(_CLUSTER_MOVE_RETRIES):
        try:
            return client.get(key)
        except Exception as exc:
            if not _is_cluster_move(exc):
                raise
            last = exc
        if attempt + 1 < _CLUSTER_MOVE_RETRIES:
            time.sleep(_CLUSTER_MOVE_BACKOFF_S * (attempt + 1))
    raise ProductionError("cluster_slot_migrating") from last


def _slot_node(client: Any, key: str) -> tuple[Any, Any] | None:
    """The primary for ``key``'s slot and its own connection, or ``None``.

    Only for a redis-py ``RedisCluster`` that routes reads to primaries. A
    client configured to read from replicas keeps its own routing. The two
    accessors used are present from redis-py 5.0.0 (this package's minimum)
    through 8.1.0, the versions they were checked against; a client without
    them simply takes the ordinary path.
    """
    if _RedisCluster is None or not isinstance(client, _RedisCluster):
        return None
    if getattr(client, "read_from_replicas", False) or getattr(
        client, "load_balancing_strategy", None
    ):
        return None
    locate = getattr(client, "get_node_from_key", None)
    connection = getattr(client, "get_redis_connection", None)
    if locate is None or connection is None:
        return None
    try:
        primary = locate(key)
        return primary, connection(primary)
    except Exception:
        return None  # e.g. an uncovered slot: the cluster client reports it


def _refresh_topology(client: Any, failed: Any) -> None:
    """Re-read the topology after ``failed`` did not answer, asking it last.

    On redis-py 8.0 and later this is what redis-py's own handler does: the
    failed node goes to the end of the cached nodes and is named to
    ``initialize``, which otherwise shuffles the startup nodes and often asks
    a frozen node first (a second socket timeout). redis-py 5.0.0 through
    7.1.0 have neither the reordering nor the parameter and get a plain
    ``initialize()``, so there a frozen owner can still cost two socket
    timeouts. A refresh that fails is left for the next read.
    """
    name = getattr(failed, "name", None)
    try:
        manager = client.nodes_manager
        move = getattr(manager, "move_node_to_end_of_cached_nodes", None)
        if name is not None and move is not None:
            move(name)
        initialize = manager.initialize
        try:
            parameters = inspect.signature(initialize).parameters
        except (TypeError, ValueError):
            parameters = None
        if name is not None and parameters and "last_failed_node_name" in parameters:
            initialize(last_failed_node_name=name)
        else:
            initialize()
    except Exception:
        pass  # still unreachable; the next read tries again


def _mget_once(client: Any, keys: list[str]) -> list[Any]:
    """One MGET attempt, without a cluster client's own retry loop.

    A cluster client answers TRYAGAIN by re-sending the same MGET up to 16
    times, sleeping between the later ones (about 0.4 s), before it gives up.
    While a slot is straddling a migration every one of those fails. Asking
    the slot's node directly returns the first TRYAGAIN/ASK at once, so the
    caller can go per key.

    A node that timed out is not asked a second time through the cluster
    client (that would wait out the same timeout again): the topology is
    re-read with that node asked last, so the next read finds a promoted
    replica, and the error is raised. A connection that failed at once (a
    refused or reset connection, e.g. a dead old owner after a completed
    failover) cost no timeout: after the same re-read the cluster client is
    asked. A client-side connection error (an exhausted pool, refused
    credentials) is raised without a re-read. Any other failure (MOVED, a down
    cluster) is left to the cluster client, which follows redirections and
    re-reads the topology itself.
    """
    slot = _slot_node(client, keys[0])
    if slot is not None:
        primary, node = slot
        try:
            return list(node.mget(keys))
        except Exception as exc:
            if _is_cluster_move(exc) or isinstance(exc, _NOT_A_NODE_FAILURE):
                raise
            if isinstance(exc, _NODE_UNREACHABLE):
                _refresh_topology(client, primary)
                if isinstance(exc, _NODE_TIMED_OUT):
                    raise
    return list(client.mget(keys))


def redis_mget_bounded(client: Any, keys: list[str]) -> list[Any]:
    """MGET that degrades to per-key GETs when a slot is migrating.

    ASK/TRYAGAIN means some keys of a multi-key command already moved. Each
    key is then fetched on its own (the client follows ASK per key); callers
    still verify digests and generations, so a mixed pair is a clean miss.
    Retries are bounded and end in a named miss, never a loop. A cluster
    client's exhausted redirection budget (exactly ``ClusterError("TTL
    exhausted.")``) is probed the same way: a straddling slot then answers
    per key, and a flapping topology fails again and is raised. Any other
    ``ClusterError``, and a cluster or master that is down, is not a
    migration: that error is raised unchanged.
    """
    try:
        return _mget_once(client, keys)
    except Exception as exc:
        if not (_is_cluster_move(exc) or _retries_exhausted(exc)):
            raise
    return [redis_get_bounded(client, key) for key in keys]


class RedisMirror:
    """One bounded, single-slot copy; the authority selects its complete digest.

    A delayed SET can cause a cache miss, never a stale hit. Loss, rollback,
    migration or ambiguous SET results cannot alter durable commits. Keeping one
    expiring key per namespace bounds Redis payload memory independent of rate.
    """

    def __init__(
        self,
        client: Any,
        namespace: str,
        *,
        ttl_seconds: int = 120,
        limits: Limits = Limits(),
    ) -> None:
        require(
            type(ttl_seconds) is int and 1 <= ttl_seconds <= 3600, "invalid_mirror_ttl"
        )
        self.client, self.ttl, self.limits = client, ttl_seconds, limits
        self.prefix = "smplgen:{" + digest(namespace) + "}:"

    def key(self, manifest: dict[str, Any]) -> str:
        return self.prefix + "current"

    def put(self, manifest: dict[str, Any]) -> None:
        blob = encode(manifest, self.limits)
        self.client.set(self.key(manifest), blob, ex=self.ttl)
        try:
            raw = redis_get_bounded(self.client, self.key(manifest))
        except ProductionError as exc:
            # A slot still migrating after the bounded retries: the copy is
            # not confirmed, which the worker already treats as transient.
            raise ProductionError("mirror_publication_unconfirmed") from exc
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        require(raw == blob, "mirror_publication_unconfirmed")

    def withdraw_all(self, reason: str) -> None:
        """Delete every served copy after a durable safety block."""
        self.client.delete(self.prefix + "current")

    def get(self, manifest: dict[str, Any]) -> dict[str, Any] | None:
        raw = redis_get_bounded(self.client, self.key(manifest))
        if raw is None:
            return None
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        value = decode(raw, self.limits)
        newer = value.get("generation") if type(value) is dict else None
        if (
            type(newer) is int
            and type(manifest.get("generation")) is int
            and newer > manifest["generation"]
        ):
            # The single slot already holds a later generation: the worker
            # published after this read's authority view. This unauthenticated
            # value only selects one complete retry, never a hit.
            raise ProductionError("mirror_superseded")
        # Exact typed comparison: Python equality would accept True for
        # Decimal(1). The copy must be byte-identical to the canonical encoding.
        require(
            type(value) is dict and raw == encode(manifest, self.limits),
            "mirror_corrupt_or_foreign",
        )
        return value


class TokenAuthority:
    """HMAC tokens for a trusted login/origin boundary, not a JWT parser.

    The issuer validates credentials/authorization before minting a read grant.
    Verification checks the current durable revocation epoch on every read.
    """

    def __init__(
        self, key: bytes, audience: str, *, clock: HostClock = time.time_ns
    ) -> None:
        require(type(key) is bytes and len(key) >= 32, "token_key_requires_256_bits")
        require(type(audience) is str and bool(audience), "token_audience_required")
        self.key, self.audience, self.clock = key, audience, clock

    def issue(
        self,
        identity: Identity,
        *,
        subject: str,
        context: str,
        policy_epoch: int,
        minimum_offset: int = 0,
        ttl_seconds: int = 60,
    ) -> str:
        require(
            type(subject) is str
            and 0 < len(subject) <= 256
            and type(context) is str
            and 0 < len(context) <= 256,
            "invalid_token_context",
        )
        require(
            type(policy_epoch) is int
            and policy_epoch > 0
            and type(minimum_offset) is int
            and minimum_offset >= 0,
            "invalid_token_boundary",
        )
        require(
            type(ttl_seconds) is int and 1 <= ttl_seconds <= 300, "invalid_token_ttl"
        )
        data = {
            "v": 1,
            "aud": self.audience,
            "identity": identity.fingerprint,
            "subject": subject,
            "context": context,
            "epoch": policy_epoch,
            "minimum_offset": minimum_offset,
            "expires": host_clock_floor(self.clock, NS_PER_S) + ttl_seconds,
        }
        payload = base64.urlsafe_b64encode(canonical(data).encode()).rstrip(b"=")
        signature = hmac.new(self.key, payload, hashlib.sha256).hexdigest().encode()
        return (payload + b"." + signature).decode()

    def verify(self, token: str, identity: Identity, epoch: int) -> dict[str, Any]:
        require(type(token) is str and len(token) <= 4096, "invalid_token")
        try:
            payload, signature = token.encode("ascii").split(b".")
            expected = hmac.new(self.key, payload, hashlib.sha256).hexdigest().encode()
            require(hmac.compare_digest(signature, expected), "unauthenticated_token")
            data = json.loads(
                base64.b64decode(
                    payload + b"=" * (-len(payload) % 4), altchars=b"-_", validate=True
                ),
                object_pairs_hook=_unique,
            )
        except (ValueError, UnicodeError) as exc:
            raise ProductionError("invalid_token") from exc
        require(
            type(data) is dict
            and set(data)
            == {
                "v",
                "aud",
                "identity",
                "subject",
                "context",
                "epoch",
                "minimum_offset",
                "expires",
            },
            "invalid_token_schema",
        )
        require(
            type(data["v"]) is int
            and data["v"] == 1
            and data["aud"] == self.audience
            and data["identity"] == identity.fingerprint,
            "foreign_token",
        )
        require(type(data["epoch"]) is int and data["epoch"] == epoch, "revoked_token")
        require(
            type(data["expires"]) is int
            and data["expires"] > host_clock_floor(self.clock, NS_PER_S),
            "expired_token",
        )
        require(
            type(data["minimum_offset"]) is int and data["minimum_offset"] >= 0,
            "invalid_token_boundary",
        )
        require(
            type(data["subject"]) is str
            and bool(data["subject"])
            and type(data["context"]) is str
            and bool(data["context"]),
            "invalid_token_context",
        )
        return data


@dataclass(frozen=True)
class ReadResult:
    hit: bool
    value: Any = None
    reason: str = ""
    generation: int | None = None
    # For ``output_invalidated``: the durable refusal (reason, offset,
    # relation, column) recorded with the output, when one was.
    detail: Mapping[str, Any] | None = None


def _is_async(authorize: Any) -> bool:
    """Whether calling ``authorize`` would return an awaitable.

    ``functools.wraps`` chains, ``partial`` and bound methods are seen
    through, and so is a callable object's ``__call__``.
    """
    seen = 0
    while seen < 100:
        seen += 1
        if inspect.iscoroutinefunction(authorize) or inspect.isasyncgenfunction(
            authorize
        ):
            return True
        if isinstance(authorize, functools.partial):
            authorize = authorize.func
        elif getattr(authorize, "__wrapped__", None) is not None:
            authorize = authorize.__wrapped__
        elif not inspect.isroutine(authorize) and callable(authorize):
            call = getattr(type(authorize), "__call__", None)
            if call is None or call is authorize:
                return False
            authorize = call
        else:
            return False
    return False


def _with_view(authorize: Callable[..., bool]) -> Callable[..., bool]:
    """``authorize`` as ``(subject, context, view)``, decided once.

    The authority view is part of the authorizer protocol. The rule, by the
    callable's own signature (``functools.wraps`` and ``partial`` are seen
    through, as ``inspect.signature`` does):

    - three or more *required* positional parameters: it is called with
      ``(subject, context, view)``;
    - anything else, including an optional third parameter, a bare ``*args``
      and a callable with no readable signature: it is a two-argument
      authorizer and is called with ``(subject, context)``. An optional third
      parameter of an existing authorizer never silently receives the view.

    An authorizer that needs the view therefore declares it as a required
    third parameter. A two-argument wrapper around one cannot supply it; that
    read is refused as ``authorizer_protocol_mismatch``.
    """
    try:
        parameters = list(inspect.signature(authorize).parameters.values())
    except (TypeError, ValueError):
        parameters = []
    required = sum(
        p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD) and p.default is p.empty
        for p in parameters
    )
    if required >= 3:
        return authorize
    return lambda subject, context, view: authorize(subject, context)


class Reader:
    def __init__(
        self,
        authority: Authority,
        identity: Identity,
        tokens: TokenAuthority,
        mirror: RedisMirror,
        authorize: Callable[..., bool],
        *,
        retry_races: bool = True,
    ) -> None:
        self.authority, self.identity, self.tokens, self.mirror, self.authorize = (
            authority,
            identity,
            tokens,
            mirror,
            authorize,
        )
        self.retry_races = retry_races
        # A coroutine function would hand back an un-awaited coroutine, which
        # is truthy whatever it would decide. The protocol is synchronous.
        require(not _is_async(authorize), "authorizer_protocol_mismatch")
        self._authorize = _with_view(authorize)

    def read(
        self, key: str, token: str, *, isolation: str = "read_committed"
    ) -> ReadResult:
        """An unsuccessful read must execute origin under its own authorization.

        No cached value is used for repeatable-read/serializable transactions.
        The authority row read is the cache read's linearization point; an
        already in-flight read can precede a concurrent revocation/commit.

        A miss is retried at most once, and only on evidence that the worker
        moved on during this read (``retry_races=False`` disables it):

        - ``mirror_superseded``: Redis already holds a later generation than
          this read's authority view.
        - ``source_offset_gap`` / ``source_slot_competing_consumer``: retried
          only if a fresh authority view shows a later generation or source
          offset than the view this attempt used. Otherwise they are genuine
          refusals (external slot advance, a foreign consumer).

        ``mirror_miss`` (eviction, expiry) and ``mirror_corrupt_or_foreign``
        are never retried. The retry is a complete, independent check that
        linearizes at its own later view; it never reuses the first attempt.
        """
        result, seen = self._attempt(key, token, isolation)
        if result.hit or not self.retry_races:
            return result
        if result.reason == "mirror_superseded":
            return self._attempt(key, token, isolation)[0]
        if result.reason in self.SOURCE_RACE_REASONS and seen is not None:
            try:
                fresh = self.authority.view()
            except Exception:
                return result
            if self._position(fresh[0]) > seen:
                return self._attempt(key, token, isolation, fresh)[0]
        return result

    # Source-health refusals a concurrent publication can also cause.
    SOURCE_RACE_REASONS = frozenset(
        {"source_offset_gap", "source_slot_competing_consumer"}
    )

    @staticmethod
    def _position(doc: dict[str, Any]) -> tuple[int, int]:
        manifest = doc.get("manifest") or {}
        return doc["generation"], manifest.get("offset", -1)

    def _attempt(
        self,
        key: str,
        token: str,
        isolation: str,
        view: tuple[dict[str, Any], int] | None = None,
    ) -> tuple[ReadResult, tuple[int, int] | None]:
        """One complete check; also return the authority position it used."""
        seen = None
        try:
            require(isolation == "read_committed", "origin_isolation_required")
            require(
                self.identity.binary == binary_fingerprint(), "binary_version_mismatch"
            )
            doc, now = view if view is not None else self.authority.view()
            seen = self._position(doc)
            require(doc["identity"] == asdict(self.identity), "identity_mismatch")
            grant = self.tokens.verify(token, self.identity, doc["policy_epoch"])
            # The authorizer is handed this attempt's single authority view: its
            # slot and lease checks must judge the same document this read is
            # certified against, never a second read of the row.
            try:
                authorized = self._authorize(
                    grant["subject"], grant["context"], (doc, now)
                )
            except TypeError as exc:
                # Not an outage: the authorizer (or a wrapper around it) was
                # called with arguments it does not take.
                raise ProductionError("authorizer_protocol_mismatch") from exc
            # Only ``True`` allows. A coroutine, ``"False"``, ``1`` or any
            # other truthy object is not an answer, and never an ALLOW.
            if inspect.isawaitable(authorized):
                close = getattr(authorized, "close", None)
                if callable(close):
                    close()  # no "never awaited" warning, nothing left pending
                raise ProductionError("authorizer_protocol_mismatch")
            require(type(authorized) is bool, "authorizer_protocol_mismatch")
            require(authorized is True, "authorization_denied")
            require(doc["status"] == "ready", "source_not_ready")
            require(doc["expires"] > now, "owner_offline")
            # ``updated`` is never written above the authority's own ``now``,
            # so seeing it in the future proves the authority clock stepped back.
            require(now >= doc["updated"], "authority_clock_regressed")
            require(
                0 <= now - doc["updated"] <= self.authority.limits.max_lag_ms,
                "source_lag_limit",
            )
            manifest = doc["manifest"]
            require(
                manifest["offset"] >= grant["minimum_offset"],
                "read_your_writes_origin_required",
            )
            require(self.mirror.get(manifest) is not None, "mirror_miss")
            entry = manifest["outputs"].get(key)
            require(
                type(entry) is dict and entry.get("context") == grant["context"],
                "context_miss",
            )
            if entry.get("valid") is not True:
                return (
                    ReadResult(
                        False,
                        reason="output_invalidated",
                        detail=(
                            entry["refusal"]
                            if type(entry.get("refusal")) is dict
                            else None
                        ),
                    ),
                    seen,
                )
            return ReadResult(True, entry["value"], generation=doc["generation"]), seen
        except Exception as exc:
            # Never include an external driver's exception text (DSNs/secrets).
            reason = (
                str(exc) if isinstance(exc, ProductionError) else "backend_unavailable"
            )
            return ReadResult(False, reason=reason), seen


class Publisher:
    """Commit all outputs, state and receipts before acknowledging the source."""

    def __init__(
        self,
        authority: Authority,
        identity: Identity,
        lease: Lease,
        mirror: RedisMirror,
        *,
        fault: Callable[[str], None] = lambda _: None,
    ) -> None:
        self.authority, self.identity, self.lease, self.mirror, self.fault = (
            authority,
            identity,
            lease,
            mirror,
            fault,
        )

    def publish(
        self, *, acknowledge: Callable[[int], None], **generation: Any
    ) -> dict[str, Any]:
        self.fault("before_commit")
        receipt = self.authority.publish(self.lease, self.identity, **generation)
        self.fault("after_commit")
        # The document this publish just committed (or, for a retained replay,
        # the current one it read under the row lock): no second read needed.
        doc = self.authority.last_committed
        if doc is None:
            doc, _ = self.authority.view()
        try:
            # A replay of an old transaction must not overwrite the current output.
            self.mirror.put(doc["manifest"])
            self.fault("after_mirror")
            self.fault("before_ack")
            acknowledge(receipt["offset"])
            self.fault("after_ack")
        except PostCommitError:
            raise
        except ProductionError as exc:
            # The generation is durable; only its disposable copy or the
            # source acknowledgement is missing. Never report that as a
            # safety refusal that would block a valid namespace.
            raise PostCommitError(str(exc)) from exc
        return receipt

    def block(self, reason: str) -> None:
        """Durably block the namespace, then withdraw every Redis copy.

        The authority row is the commit point. Withdrawing the signed head and
        the whole-generation copy afterwards stops bounded readers at once
        instead of up to ``head_ttl_ms`` later. A Redis failure here cannot
        undo the block; any surviving head still expires on its own.
        """
        self.authority.block(self.lease, reason)
        try:
            self.mirror.withdraw_all(reason)
        except Exception:
            pass

    def recover(self) -> dict[str, Any]:
        """Resolve lost publication replies by re-reading durable state."""
        require(self.identity.binary == binary_fingerprint(), "binary_version_mismatch")
        doc, now = self.authority.view()
        self.authority._owns(doc, self.lease, now)
        require(doc["identity"] == asdict(self.identity), "identity_mismatch")
        require(doc["manifest"] is not None, "aligned_snapshot_required")
        self.mirror.put(doc["manifest"])
        return doc["manifest"]
