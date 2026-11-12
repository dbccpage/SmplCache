# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Strict reader snapshot reuse, privilege scope, and the incident bundle (RD-5, RD-8)."""

from dataclasses import replace
import hashlib
import json
import sqlite3
from types import SimpleNamespace

import fakeredis
import pytest

from smplcache import production_cli
from smplcache.context import ReadContext
from smplcache.production import (
    Authority,
    Identity,
    Lease,
    ProductionError,
    Publisher,
    Reader,
    RedisMirror,
    TokenAuthority,
    binary_fingerprint,
    digest,
)
from smplcache.production_postgres import PostgresSource
from smplcache.production_runtime import Binding, RuntimeCatalog
from smplcache.extractor import parse_sql

from tests.test_production_sessions import IDENTITY, bootstrap


class SpyAuthority(Authority):
    views = 0

    def view(self):
        self.views += 1
        return super().view()


def _spied_reader(tmp_path, authorize):
    path = str(tmp_path / "c.db")
    worker = Authority.sqlite(path, "ns")
    lease = worker.acquire(IDENTITY, "w", 300_000)
    server = fakeredis.FakeServer()
    Publisher(
        worker, IDENTITY, lease, RedisMirror(fakeredis.FakeRedis(server=server), "ns")
    ).publish(acknowledge=lambda _: None, **bootstrap())
    authority = SpyAuthority.sqlite(path, "ns")
    tokens = TokenAuthority(b"t" * 32, "ns")
    mirror = RedisMirror(fakeredis.FakeRedis(server=server), "ns")
    reader = Reader(authority, IDENTITY, tokens, mirror, authorize)
    grant = tokens.issue(IDENTITY, subject="alice", context="c", policy_epoch=1)
    return authority, reader, grant


def test_reader_hands_its_single_snapshot_to_a_snapshot_aware_authorizer(tmp_path):
    seen = []

    def authorize(subject, context, view=None):
        seen.append(view)
        return True

    authority, reader, grant = _spied_reader(tmp_path, authorize)
    assert reader.read("a", grant).hit
    assert authority.views == 1
    assert len(seen) == 1 and seen[0] is not None and seen[0][0]["status"] == "ready"


def _identity(catalog):
    """An identity built from ``catalog``, as the production CLI builds it."""
    return replace(IDENTITY, queries=catalog.fingerprint)


def _scoped_source(catalog, readable=None):
    source = PostgresSource(
        "dsn", "slot", catalog.relations, connect=lambda *a, **k: None
    )
    source.health = lambda *a, **k: None
    calls: list = []
    source.connection = (
        _recording_connection(calls)
        if readable is None
        else _privilege_connection(readable)
    )
    return source, calls


VIEW = ({"manifest": {"offset": 5}, "owner": "w", "fence": 3, "expires": 99}, 10)


def test_postgres_authorizer_does_not_reread_the_authority():
    catalog = _two_binding_catalog()
    ctx_a = catalog.bindings[0].context.digest
    source, _ = _scoped_source(catalog)
    authority = SimpleNamespace(
        view=lambda: pytest.fail("authority.view() re-read by the authorizer")
    )
    authorize = source.authorizer(
        _identity(catalog), {"bob": frozenset({ctx_a})}, authority, catalog
    )
    assert authorize("bob", ctx_a, VIEW) is True


def test_a_two_argument_wrapper_cannot_silently_drop_the_snapshot(tmp_path):
    """The view is a required argument, not an opt-in a wrapper can lose."""
    catalog = _two_binding_catalog()
    ctx_a = catalog.bindings[0].context.digest
    source, _ = _scoped_source(catalog)
    rereads: list = []
    authority = SimpleNamespace(view=lambda: rereads.append(1) or VIEW)
    inner = source.authorizer(
        _identity(catalog), {"bob": frozenset({ctx_a})}, authority, catalog
    )
    with pytest.raises(TypeError):
        inner("bob", ctx_a)

    def wrapper(subject, context):
        return inner(subject, context)

    spied, reader, grant = _spied_reader(tmp_path, wrapper)
    assert not reader.read("a", grant).hit
    assert rereads == []


@pytest.mark.parametrize("shape", ["positional", "defaulted", "varargs", "method"])
def test_reader_passes_the_snapshot_to_every_three_argument_authorizer(tmp_path, shape):
    seen: list = []

    class Holder:
        def method(self, subject, context, view):
            seen.append(view)
            return True

    def positional(subject, context, view):
        seen.append(view)
        return True

    def defaulted(subject, context, view=None):
        seen.append(view)
        return True

    def varargs(*args):
        seen.append(args[2])
        return True

    authorize = {
        "positional": positional,
        "defaulted": defaulted,
        "varargs": varargs,
        "method": Holder().method,
    }[shape]
    authority, reader, grant = _spied_reader(tmp_path, authorize)
    assert reader.read("a", grant).hit
    assert authority.views == 1
    assert len(seen) == 1 and seen[0][0]["status"] == "ready"


def test_reader_adapts_a_legacy_two_argument_authorizer(tmp_path):
    calls: list = []
    authority, reader, grant = _spied_reader(
        tmp_path, lambda subject, context: calls.append((subject, context)) or True
    )
    assert reader.read("a", grant).hit
    assert calls == [("alice", "c")] and authority.views == 1


def _recording_connection(calls):
    from contextlib import contextmanager

    class Conn:
        def execute(self, sql, params=()):
            calls.append((sql, params))
            return SimpleNamespace(fetchone=lambda: (True,))

    @contextmanager
    def connection(**kwargs):
        yield Conn()

    return connection


def _two_binding_catalog():
    def binding(key, relation):
        parsed = parse_sql(
            f"SELECT SUM(amount) FROM {relation} WHERE tenant_id = current_setting('app.tenant_id')::int",
            dialect="postgres",
        )
        assert parsed.shape is not None, parsed.reason
        ctx = ReadContext({"app.tenant_id": 1}, source_id=key)
        return Binding(key, parsed.shape, ctx)

    return RuntimeCatalog([binding("a", "s.a"), binding("b", "s.b")])


def test_authorizer_checks_privileges_only_on_the_context_binding_relations():
    catalog = _two_binding_catalog()
    ctx_a = catalog.bindings[0].context.digest
    source, calls = _scoped_source(catalog)
    authorize = source.authorizer(
        _identity(catalog), {"bob": frozenset({ctx_a})}, None, catalog
    )
    assert authorize("bob", ctx_a, VIEW) is True
    checked = {params[1] for _, params in calls}
    assert checked == {"s.a"}


# --- RD-8: incident bundle ------------------------------------------------


def _authority_with_document(tmp_path, document):
    path = str(tmp_path / "c.db")
    authority = Authority.sqlite(path, "ns")
    if document is not None:
        with sqlite3.connect(path) as conn:
            conn.execute(
                "INSERT INTO smplcache_control(namespace, document) VALUES ('ns', ?)",
                (document,),
            )
    return authority


@pytest.mark.parametrize(
    ("document", "code"),
    [
        (None, "authority_uninitialized"),
        ('{"secret": "tenant-payload", ', "invalid_state_json"),
    ],
)
def test_incident_returns_redacted_bundle_for_unreadable_authority(
    tmp_path, document, code
):
    authority = _authority_with_document(tmp_path, document)
    bundle = authority.incident()
    assert bundle["error"] == code
    assert bundle["namespace_digest"] == digest("ns")
    if document is None:
        assert bundle["document_sha256"] is None
    else:
        assert (
            bundle["document_sha256"] == hashlib.sha256(document.encode()).hexdigest()
        )
    assert "tenant-payload" not in json.dumps(bundle)


def test_production_cli_incident_exits_zero_on_corrupt_authority(
    tmp_path, monkeypatch, capsys
):
    authority = _authority_with_document(tmp_path, "{not json")
    source = SimpleNamespace(close=lambda: None)
    mirror = SimpleNamespace(client=SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(production_cli, "configuration", lambda path: {})
    monkeypatch.setattr(
        production_cli,
        "prepare",
        lambda config: (source, None, IDENTITY, authority, mirror),
    )
    assert production_cli.main(["incident", "--config", "unused"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["error"] == "invalid_state_json"
    assert out["document_sha256"] == hashlib.sha256(b"{not json").hexdigest()


# --- Review: tests killing surviving mutants -------------------------------


def _shared_context_catalog():
    """Two bindings over different relations that carry the same context."""
    ctx = ReadContext({"app.tenant_id": 1}, source_id="shared")

    def binding(key, relation):
        parsed = parse_sql(
            f"SELECT SUM(amount) FROM {relation} WHERE tenant_id = current_setting('app.tenant_id')::int",
            dialect="postgres",
        )
        assert parsed.shape is not None, parsed.reason
        return Binding(key, parsed.shape, ctx)

    return RuntimeCatalog([binding("a", "s.a"), binding("b", "s.b")])


def test_authorizer_scope_is_the_union_of_every_binding_sharing_the_context():
    catalog = _shared_context_catalog()
    ctx = catalog.bindings[0].context.digest
    assert catalog.bindings[1].context.digest == ctx
    source, calls = _scoped_source(catalog)
    authorize = source.authorizer(
        _identity(catalog), {"bob": frozenset({ctx})}, None, catalog
    )
    assert authorize("bob", ctx, VIEW) is True
    assert {params[1] for _, params in calls} == {"s.a", "s.b"}


@pytest.mark.parametrize(
    ("expires", "owner"), [(99, Lease("w", 3)), (10, None), (3, None)]
)
def test_authorizer_exempts_only_a_live_lease_owner(expires, owner):
    catalog = _two_binding_catalog()
    ctx_a = catalog.bindings[0].context.digest
    source, _ = _scoped_source(catalog)
    seen: list = []
    source.health = lambda identity, offset, holder=None: seen.append(holder)
    authorize = source.authorizer(
        _identity(catalog), {"bob": frozenset({ctx_a})}, None, catalog
    )
    view = (
        {"manifest": {"offset": 5}, "owner": "w", "fence": 3, "expires": expires},
        10,
    )
    assert authorize("bob", ctx_a, view) is True
    assert seen == [owner]


def _privilege_connection(readable_relations, calls=None):
    """A source on which a role can read exactly ``readable_relations``."""
    from contextlib import contextmanager

    class Conn:
        def execute(self, sql, params=()):
            if calls is not None:
                calls.append((sql, params))
            if "pg_roles" in sql:
                return SimpleNamespace(fetchone=lambda: (1,))
            if "unnest" in sql:
                rows = [(r,) for r in params[0] if r in readable_relations]
                return SimpleNamespace(fetchall=lambda: rows)
            ok = params[1] in readable_relations
            return SimpleNamespace(fetchone=lambda: (ok,))

    @contextmanager
    def connection(**kwargs):
        yield Conn()

    return connection


def test_attestation_keeps_only_contexts_whose_own_relations_are_readable():
    catalog = _two_binding_catalog()
    ctx_a, ctx_b = (b.context.digest for b in catalog.bindings)
    source, _ = _scoped_source(catalog, readable={"s.a"})
    attest = source.attestation(
        _identity(catalog), {"bob": frozenset({ctx_a, ctx_b})}, catalog
    )
    assert attest({"offset": 5}) == {"bob": frozenset({ctx_a})}
    source.connection = _privilege_connection(set())
    assert attest({"offset": 5}) == {}


def test_attestation_asks_once_per_subject_whatever_the_number_of_contexts():
    catalog = _two_binding_catalog()
    contexts = frozenset(b.context.digest for b in catalog.bindings)
    source, _ = _scoped_source(catalog)
    calls: list = []
    source.connection = _privilege_connection({"s.a", "s.b"}, calls)
    attest = source.attestation(
        _identity(catalog), {"bob": contexts, "eve": contexts}, catalog
    )
    assert attest({"offset": 5}) == {"bob": contexts, "eve": contexts}
    privilege = [params for sql, params in calls if "has_table_privilege" in sql]
    assert len(privilege) == 2
    assert [p[0] for p in privilege] == [["s.a", "s.b"]] * 2


# --- Review: the catalog is the identity's own; unknown contexts are denied -


def _stale_catalog():
    """The same context as ``_shared_context_catalog``, bound to ``s.a`` only."""
    ctx = ReadContext({"app.tenant_id": 1}, source_id="shared")
    parsed = parse_sql(
        "SELECT SUM(amount) FROM s.a WHERE tenant_id = current_setting('app.tenant_id')::int",
        dialect="postgres",
    )
    return RuntimeCatalog([Binding("a", parsed.shape, ctx)])


@pytest.mark.parametrize("builder", ["authorizer", "attestation"])
def test_a_catalog_other_than_the_identitys_cannot_narrow_the_scope(builder):
    """Context C reads s.a and s.b; a stale catalog knows only s.a."""
    current, stale = _shared_context_catalog(), _stale_catalog()
    ctx = current.bindings[0].context.digest
    assert stale.bindings[0].context.digest == ctx
    source, _ = _scoped_source(current, readable={"s.a"})  # no SELECT on s.b
    identity, grants = _identity(current), {"bob": frozenset({ctx})}

    def build(catalog):
        if builder == "authorizer":
            return source.authorizer(identity, grants, None, catalog)
        return source.attestation(identity, grants, catalog)

    with pytest.raises(ProductionError, match="^authorization_catalog_mismatch$"):
        build(stale)
    # Same queries, but another relation set than this source replicates.
    wider = PostgresSource(
        "dsn", "slot", current.relations | {"s.c"}, connect=lambda *a, **k: None
    )
    with pytest.raises(ProductionError, match="^authorization_catalog_mismatch$"):
        wider.authorizer(identity, grants, None, current)
    with pytest.raises(ProductionError, match="^authorization_catalog_mismatch$"):
        wider.attestation(identity, grants, current)
    # With its own catalog the role is refused: it cannot read s.b.
    if builder == "authorizer":
        assert build(current)("bob", ctx, VIEW) is False
    else:
        assert build(current)({"offset": 5}) == {}


def test_a_context_no_binding_carries_is_denied_and_never_attested():
    catalog = _two_binding_catalog()
    ctx_a = catalog.bindings[0].context.digest
    source, calls = _scoped_source(catalog)
    grants = {"bob": frozenset({ctx_a, "unbound"})}
    authorize = source.authorizer(_identity(catalog), grants, None, catalog)
    assert authorize("bob", "unbound", VIEW) is False
    assert calls == []  # denied before any privilege is consulted
    source.connection = _privilege_connection({"s.a", "s.b"})
    attest = source.attestation(_identity(catalog), grants, catalog)
    assert attest({"offset": 5}) == {"bob": frozenset({ctx_a})}


def test_incident_still_raises_on_a_replica_authority(tmp_path):
    class Replica(Authority):
        def view(self):
            raise ProductionError("authority_is_replica")

    authority = Replica.sqlite(str(tmp_path / "c.db"), "ns")
    with pytest.raises(ProductionError, match="authority_is_replica"):
        authority.incident()


class _LockTimeout(Exception):
    sqlstate = "55P03"


class _Session:
    """A source session; each owner-lock attempt answers from ``grants``."""

    def __init__(self, grants):
        self.sql: list = []
        self.grants = grants
        self.closed = False

    def execute(self, sql, params=()):
        self.sql.append((sql, tuple(params)))
        if "pg_advisory_lock" in sql:
            answer = self.grants.pop(0)
            if answer is not True:
                raise answer
        return SimpleNamespace(fetchone=lambda: (1,))

    def close(self):
        self.closed = True


def _session_source(grants, *, persistent=True):
    sessions: list = []

    def connect(*args, **kwargs):
        sessions.append(_Session(grants))
        return sessions[-1]

    source = PostgresSource(
        "dsn", "slot", {"s.a"}, connect=connect, persistent=persistent
    )
    return source, sessions


def test_owner_lock_is_taken_by_every_new_persistent_session():
    from smplcache.production_postgres import owner_lock_key

    source, sessions = _session_source([True, True])
    lease = Lease("w", 7)
    source.bind_owner(lease)
    for _ in range(2):
        with source.connection(autocommit=True):
            pass
        source.close()  # a reconnect (source restart) opens a fresh session
    assert len(sessions) == 2
    for session in sessions:
        # A bounded blocking wait, restored afterwards; nothing else: no
        # polling loop and no session tag.
        assert session.sql == [
            ("SET lock_timeout = '2000ms'", ()),
            ("SELECT pg_advisory_lock(%s, %s)", owner_lock_key("slot", lease)),
            ("RESET lock_timeout", ()),
        ]


def test_rebinding_the_owner_drops_the_session_holding_the_old_lock():
    from smplcache.production_postgres import owner_lock_key

    source, sessions = _session_source([True, True])
    source.bind_owner(Lease("w", 7))
    with source.connection(autocommit=True):
        pass
    source.bind_owner(Lease("w", 8))
    assert sessions[0].closed
    with source.connection(autocommit=True):
        pass
    assert len(sessions) == 2
    assert sessions[1].sql[1][1] == owner_lock_key("slot", Lease("w", 8))


def test_a_session_that_cannot_take_the_owner_lock_is_never_used():
    from smplcache.production_postgres import TRANSIENT_POLL_REASONS

    source, sessions = _session_source([_LockTimeout("canceling statement"), True])
    source.bind_owner(Lease("w", 7))
    with pytest.raises(ProductionError, match="^source_owner_lock_unavailable$"):
        with source.connection(autocommit=True):
            pytest.fail("ran without the owner lock")
    assert sessions[0].closed and source._session is None
    # A poll that hits this must not brick the namespace; the next one retries.
    assert "source_owner_lock_unavailable" in TRANSIENT_POLL_REASONS
    with source.connection(autocommit=True) as conn:
        assert conn is sessions[1]


def test_another_failure_while_taking_the_owner_lock_is_not_renamed():
    source, sessions = _session_source([RuntimeError("connection lost")])
    source.bind_owner(Lease("w", 7))
    with pytest.raises(RuntimeError, match="connection lost"):
        with source.connection(autocommit=True):
            pytest.fail("ran without the owner lock")
    assert sessions[0].closed and source._session is None


def test_only_a_persistent_source_can_be_bound_to_an_owner():
    source, sessions = _session_source([], persistent=False)
    with pytest.raises(
        ProductionError, match="^owner_lock_requires_persistent_source$"
    ):
        source.bind_owner(Lease("w", 7))
    with source.connection(autocommit=True):
        pass
    unbound, more = _session_source([])
    with unbound.connection(autocommit=True):
        pass
    assert not any("advisory" in sql for s in sessions + more for sql, _ in s.sql)


@pytest.mark.parametrize("persistent", [True, False])
def test_worker_binds_the_owner_only_on_a_persistent_source(persistent):
    from smplcache.production_postgres import PostgresWorker

    catalog = _two_binding_catalog()
    source, _ = _session_source([True], persistent=persistent)
    source.relations = frozenset(catalog.relations)
    source.validate_catalog = lambda catalog: None
    lease = Lease("w", 7)
    publisher = SimpleNamespace(
        lease=lease, authority=SimpleNamespace(limits=source.limits)
    )
    PostgresWorker(source, catalog, publisher)
    assert source._lease == (lease if persistent else None)


def test_owner_lock_key_is_bound_to_slot_owner_and_fence():
    from smplcache.production_postgres import OWNER_LOCK_CLASS, owner_lock_key

    base = owner_lock_key("slot", Lease("w", 7))
    others = {
        owner_lock_key("slot2", Lease("w", 7)),
        owner_lock_key("slot", Lease("w2", 7)),
        owner_lock_key("slot", Lease("w", 8)),
        # Field boundaries are unambiguous.
        owner_lock_key("slo", Lease("tw", 7)),
        owner_lock_key("slot", Lease("w7", 0)),
    }
    assert base not in others and len(others) == 5
    for classid, objid in others | {base}:
        # A fixed class in the two-int4 key space; both halves fit in int4.
        assert classid == OWNER_LOCK_CLASS == 0x534D4F4C
        assert type(objid) is int and 0 <= objid < 2**31
    digest_ = hashlib.sha256(b"smplcache.owner-lock.v1\0slot\0w\x007").digest()
    assert base[1] == int.from_bytes(digest_[:4], "big") & 0x7FFFFFFF


class _SlotServer:
    """A source whose slot is held by ``holder`` and whose backends hold ``locks``.

    ``after_statement`` runs after each statement returns, so a test can
    change the server between two statements of one ``health`` call.
    """

    def __init__(self, holder, locks, after_statement=lambda server: None):
        self.holder, self.locks = holder, set(locks)
        self.after_statement, self.statements = after_statement, []

    def source(self):
        from contextlib import contextmanager

        server = self

        class Conn:
            def execute(self, sql, params=()):
                server.statements.append(sql)
                value = server.answer(sql, tuple(params))
                server.after_statement(server)
                return SimpleNamespace(fetchone=lambda: value)

        @contextmanager
        def connection(**kwargs):
            yield Conn()

        source = PostgresSource("dsn", "slot", {"s.a"}, connect=lambda *a, **k: None)
        source.assert_identity = lambda identity: None
        source.connection = connection
        return source

    def answer(self, sql, params):
        assert "pg_stat_activity" not in sql
        slot = ("wal2json", "logical", "db", self.holder is not None, "0/1", "0/1")
        if "pg_replication_slots" in sql and "pg_locks" in sql:
            for clause in (
                "l.pid = s.active_pid",
                "l.locktype = 'advisory'",
                "l.granted",
                "l.mode = 'ExclusiveLock'",
                "l.objsubid = 2",
                "datname = current_database()",
            ):
                assert clause in sql
            classid, objid, name = params
            assert name == "slot"
            held = (self.holder, classid, objid) in self.locks
            return slot + ("reserved", held)
        if "pg_replication_slots" in sql:
            return slot + ("reserved", self.holder)
        if "pg_locks" in sql:
            return (params in self.locks,)
        return ("db",)


def test_health_exempts_only_the_backend_holding_the_owner_lock():
    from smplcache.production_postgres import owner_lock_key

    lease = Lease("w", 7)
    key = owner_lock_key("slot", lease)
    held = _SlotServer(41, {(41, *key)})
    held.source().health(IDENTITY, 5, lease)
    _SlotServer(None, set()).source().health(IDENTITY, 5, None)
    # Another backend holding the lock, a stale fence, another owner, or no
    # live lease at all: the slot's holder is a competing consumer.
    refused = [
        (_SlotServer(41, {(42, *key)}), lease),
        (held, Lease("w", 8)),
        (held, Lease("x", 7)),
        (held, None),
        (_SlotServer(41, set()), lease),
    ]
    for server, owner in refused:
        with pytest.raises(ProductionError, match="source_slot_competing_consumer"):
            server.source().health(IDENTITY, 5, owner)


def test_health_judges_the_slot_holder_and_its_lock_in_one_statement():
    """The owner's peek ends and a foreign consumer takes the slot mid-check.

    The owner's session still holds its lock, so a lock lookup made after the
    slot row was read would vouch for a backend that no longer holds the slot.
    """
    from smplcache.production_postgres import owner_lock_key

    lease = Lease("w", 7)
    key = owner_lock_key("slot", lease)
    foreign = 99

    def handover(server):
        if any("pg_replication_slots" in sql for sql in server.statements):
            server.holder = foreign

    server = _SlotServer(41, {(41, *key)}, handover)
    server.source().health(IDENTITY, 5, lease)
    slot_reads = [sql for sql in server.statements if "pg_replication_slots" in sql]
    assert len(slot_reads) == 1
    assert sum("pg_locks" in sql for sql in server.statements) == 1
    assert "pg_locks" in slot_reads[0]
    # Once the foreign consumer holds the slot, the next check refuses it.
    with pytest.raises(ProductionError, match="source_slot_competing_consumer"):
        server.source().health(IDENTITY, 5, lease)


def test_health_does_not_accept_a_non_boolean_lock_answer():
    lease = Lease("w", 7)
    server = _SlotServer(41, set())
    server.answer = lambda sql, params: (
        ("wal2json", "logical", "db", True, "0/1", "0/1", "reserved", "t")
        if "pg_replication_slots" in sql
        else ("db",)
    )
    with pytest.raises(ProductionError, match="source_slot_competing_consumer"):
        server.source().health(IDENTITY, 5, lease)


# --- Review: the incident bundle never crashes or quotes the document ------


def _incident_authority(tmp_path, sql, params):
    path = str(tmp_path / "c.db")
    authority = Authority.sqlite(path, "ns")
    with sqlite3.connect(path) as conn:
        conn.execute(
            f"INSERT INTO smplcache_control(namespace, document) VALUES ('ns', {sql})",
            params,
        )
    return authority


def _document(**changes):
    from smplcache.production import encode

    doc = {
        "version": 1,
        "identity": {"x": "y"},
        "fence": 0,
        "owner": "",
        "expires": 0,
        "generation": 0,
        "policy_epoch": 1,
        "status": "ready",
        "reason": "r",
        "updated": 0,
        "manifest": None,
        "history": [],
    }
    return encode({**doc, **changes})


@pytest.mark.parametrize(
    ("sql", "stored", "code"),
    [
        ("?", b'{"SECRET":1}\xff', "state_bytes_limit"),
        ("CAST(? AS TEXT)", b"\xff\xfeSECRET", "OperationalError"),
        ("?", _document(history=5).encode(), "invalid_authority_schema"),
        ("?", _document(identity="SECRET").encode(), "invalid_authority_schema"),
        ("?", _document(reason=3).encode(), "invalid_authority_schema"),
        ("?", _document(reason="S" * 257).encode(), "invalid_authority_schema"),
    ],
)
def test_incident_reports_an_undecodable_or_malformed_document_by_hash_only(
    tmp_path, sql, stored, code
):
    blob = sql == "?" and not stored.startswith(b'["dict"')
    authority = _incident_authority(
        tmp_path, sql, (stored if blob or "CAST" in sql else stored.decode(),)
    )
    bundle = authority.incident()
    assert bundle["status"] == "unreadable" and bundle["error"] == code
    assert bundle["document_sha256"] == hashlib.sha256(stored).hexdigest()
    assert bundle["document_bytes"] == len(stored)
    assert "SECRET" not in json.dumps(bundle)


@pytest.mark.parametrize(
    "reason",
    [
        "source_failover_requires_new_snapshot",
        "durable_authority_required",
        "authority_is_replica",
    ],
)
def test_incident_does_not_report_an_environment_refusal_as_corruption(
    tmp_path, monkeypatch, capsys, reason
):
    """A failover or a non-durable server says nothing about the document."""
    authority = _incident_authority(tmp_path, "?", (_document(),))

    def refuse():
        raise ProductionError(reason)

    authority.view = refuse
    with pytest.raises(ProductionError, match=f"^{reason}$"):
        authority.incident()
    source = SimpleNamespace(close=lambda: None)
    mirror = SimpleNamespace(client=SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(production_cli, "configuration", lambda path: {})
    monkeypatch.setattr(
        production_cli,
        "prepare",
        lambda config: (source, None, IDENTITY, authority, mirror),
    )
    assert production_cli.main(["incident", "--config", "unused"]) == 1
    assert json.loads(capsys.readouterr().out) == {
        "status": "origin_required",
        "reason": reason,
    }


def test_incident_reraises_a_driver_failure_when_the_document_is_sound(tmp_path):
    """A timeout or a lost connection is not an unreadable document."""
    authority = _incident_authority(tmp_path, "?", (_document(),))

    def fail():
        raise TimeoutError("statement timeout")

    authority.view = fail
    with pytest.raises(TimeoutError):
        authority.incident()


def test_document_refusals_are_a_distinct_error_class(tmp_path):
    from smplcache.production import ControlDocumentError

    for stored, code in [
        (None, "authority_uninitialized"),
        ("{", "invalid_state_json"),
        (_document(status="bogus"), "invalid_authority_status"),
        (_document(owner=3), "invalid_authority_schema"),
    ]:
        directory = tmp_path / code
        directory.mkdir()
        authority = (
            Authority.sqlite(str(directory / "c.db"), "ns")
            if stored is None
            else _incident_authority(directory, "?", (stored,))
        )
        with pytest.raises(ControlDocumentError, match=f"^{code}$"):
            authority.view()
        assert authority.incident()["error"] == code


def test_incident_reports_a_wellformed_document(tmp_path):
    authority = _incident_authority(tmp_path, "?", (_document(reason="S" * 256),))
    bundle = authority.incident()
    assert bundle["status"] == "ready" and bundle["retained_receipts"] == 0
    assert "error" not in bundle


def test_incident_failure_does_not_carry_the_driver_message(tmp_path):
    """An authority that stops answering raises, without the quoted text."""
    authority = _incident_authority(tmp_path, "CAST(? AS TEXT)", (b"\xffSECRET",))
    authority._raw_document = lambda: (_ for _ in ()).throw(RuntimeError("down"))
    with pytest.raises(RuntimeError) as caught:
        authority.incident()
    chain, seen = caught.value, []
    while chain is not None:
        seen.append(str(chain))
        chain = chain.__cause__ or chain.__context__
    assert seen == ["down"]


def test_production_cli_incident_exits_zero_on_undecodable_authority(
    tmp_path, monkeypatch, capsys
):
    authority = _incident_authority(tmp_path, "CAST(? AS TEXT)", (b"\xffSECRET",))
    source = SimpleNamespace(close=lambda: None)
    mirror = SimpleNamespace(client=SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(production_cli, "configuration", lambda path: {})
    monkeypatch.setattr(
        production_cli,
        "prepare",
        lambda config: (source, None, IDENTITY, authority, mirror),
    )
    assert production_cli.main(["incident", "--config", "unused"]) == 0
    printed = capsys.readouterr().out
    assert json.loads(printed)["error"] == "OperationalError"
    assert "SECRET" not in printed
