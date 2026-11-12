# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Strict reader snapshot reuse, privilege scope, and the incident bundle (RD-5, RD-8)."""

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

    authorize.takes_view = True
    authority, reader, grant = _spied_reader(tmp_path, authorize)
    assert reader.read("a", grant).hit
    assert authority.views == 1
    assert len(seen) == 1 and seen[0] is not None and seen[0][0]["status"] == "ready"


def test_postgres_authorizer_does_not_reread_the_authority(tmp_path):
    source = PostgresSource("dsn", "slot", {"s.a", "s.b"}, connect=lambda *a, **k: None)
    source.health = lambda *a, **k: None
    source.connection = _recording_connection([])
    authority = SimpleNamespace(
        view=lambda: pytest.fail("authority.view() re-read by the authorizer")
    )
    authorize = source.authorizer(
        IDENTITY, {"bob": frozenset({"c"})}, authority, _two_binding_catalog()
    )
    view = ({"manifest": {"offset": 5}, "owner": "w", "fence": 3, "expires": 99}, 10)
    assert authorize("bob", "c", view) is True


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
    source = PostgresSource(
        "dsn", "slot", catalog.relations, connect=lambda *a, **k: None
    )
    source.health = lambda *a, **k: None
    calls: list = []
    source.connection = _recording_connection(calls)
    authority = SimpleNamespace(view=lambda: None)
    authorize = source.authorizer(
        IDENTITY, {"bob": frozenset({ctx_a})}, authority, catalog=catalog
    )
    view = ({"manifest": {"offset": 5}, "owner": "w", "fence": 3, "expires": 99}, 10)
    assert authorize("bob", ctx_a, view) is True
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
    source = PostgresSource(
        "dsn", "slot", catalog.relations | {"s.unrelated"}, connect=lambda *a, **k: None
    )
    source.health = lambda *a, **k: None
    calls: list = []
    source.connection = _recording_connection(calls)
    authorize = source.authorizer(
        IDENTITY, {"bob": frozenset({ctx})}, SimpleNamespace(), catalog=catalog
    )
    view = ({"manifest": {"offset": 5}, "owner": "w", "fence": 3, "expires": 99}, 10)
    assert authorize("bob", ctx, view) is True
    assert {params[1] for _, params in calls} == {"s.a", "s.b"}


@pytest.mark.parametrize(
    ("expires", "owner"), [(99, Lease("w", 3)), (10, None), (3, None)]
)
def test_authorizer_exempts_only_a_live_lease_owner(expires, owner):
    source = PostgresSource("dsn", "slot", {"s.a"}, connect=lambda *a, **k: None)
    seen: list = []
    source.health = lambda identity, offset, holder=None: seen.append(holder)
    source.connection = _recording_connection([])
    authorize = source.authorizer(
        IDENTITY, {"bob": frozenset({"c"})}, None, _two_binding_catalog()
    )
    view = (
        {"manifest": {"offset": 5}, "owner": "w", "fence": 3, "expires": expires},
        10,
    )
    assert authorize("bob", "c", view) is True
    assert seen == [owner]


def _privilege_connection(readable_relations):
    from contextlib import contextmanager

    class Conn:
        def execute(self, sql, params=()):
            if "pg_roles" in sql:
                return SimpleNamespace(fetchone=lambda: (1,))
            relations = params[2]
            ok = all(r in readable_relations for r in relations)
            return SimpleNamespace(fetchone=lambda: (ok,))

    @contextmanager
    def connection(**kwargs):
        yield Conn()

    return connection


def test_attestation_keeps_only_contexts_whose_own_relations_are_readable():
    catalog = _two_binding_catalog()
    ctx_a, ctx_b = (b.context.digest for b in catalog.bindings)
    source = PostgresSource(
        "dsn", "slot", catalog.relations, connect=lambda *a, **k: None
    )
    source.health = lambda *a, **k: None
    source.connection = _privilege_connection({"s.a"})
    attest = source.attestation(
        IDENTITY, {"bob": frozenset({ctx_a, ctx_b})}, catalog=catalog
    )
    assert attest({"offset": 5}) == {"bob": frozenset({ctx_a})}
    # A context no binding carries still needs every relation.
    broad = source.attestation(IDENTITY, {"bob": frozenset({"unbound"})}, catalog)
    assert broad({"offset": 5}) == {}
    source.connection = _privilege_connection({"s.a", "s.b"})
    assert broad({"offset": 5}) == {"bob": frozenset({"unbound"})}


def test_incident_still_raises_on_a_replica_authority(tmp_path):
    class Replica(Authority):
        def view(self):
            raise ProductionError("authority_is_replica")

    authority = Replica.sqlite(str(tmp_path / "c.db"), "ns")
    with pytest.raises(ProductionError, match="authority_is_replica"):
        authority.incident()


class _Session:
    """A source session whose owner-lock attempts answer from ``grants``."""

    def __init__(self, grants):
        self.sql: list = []
        self.grants = grants
        self.closed = False

    def execute(self, sql, params=()):
        self.sql.append((sql, tuple(params)))
        value = self.grants.pop(0) if "pg_try_advisory_lock" in sql else 1
        return SimpleNamespace(fetchone=lambda: (value,))

    def close(self):
        self.closed = True


def _session_source(monkeypatch, grants):
    from smplcache import production_postgres

    monkeypatch.setattr(production_postgres, "OWNER_LOCK_WAIT_SECONDS", 0.0)
    sessions: list = []

    def connect(*args, **kwargs):
        sessions.append(_Session(grants))
        return sessions[-1]

    source = PostgresSource("dsn", "slot", {"s.a"}, connect=connect, persistent=True)
    return source, sessions


def test_owner_lock_is_taken_by_every_new_persistent_session(monkeypatch):
    from smplcache.production_postgres import owner_application_name, owner_lock_key

    source, sessions = _session_source(monkeypatch, [True, True])
    lease = Lease("w", 7)
    source.bind_owner(lease)
    for _ in range(2):
        with source.connection(autocommit=True):
            pass
        source.close()  # a reconnect (source restart) opens a fresh session
    assert len(sessions) == 2
    lock = ("SELECT pg_try_advisory_lock(%s, %s)", owner_lock_key("slot", lease))
    tag = (
        "SELECT set_config('application_name', %s, false)",
        (owner_application_name("w"),),
    )
    for session in sessions:
        assert session.sql.count(lock) == 1 and tag in session.sql


def test_rebinding_the_owner_drops_the_session_holding_the_old_lock(monkeypatch):
    from smplcache.production_postgres import owner_lock_key

    source, sessions = _session_source(monkeypatch, [True, True])
    source.bind_owner(Lease("w", 7))
    with source.connection(autocommit=True):
        pass
    source.bind_owner(Lease("w", 8))
    assert sessions[0].closed
    with source.connection(autocommit=True):
        pass
    assert len(sessions) == 2
    assert sessions[1].sql[-1][1] == owner_lock_key("slot", Lease("w", 8))


def test_a_session_that_cannot_take_the_owner_lock_is_never_used(monkeypatch):
    from smplcache.production_postgres import TRANSIENT_POLL_REASONS

    source, sessions = _session_source(monkeypatch, [False, True])
    source.bind_owner(Lease("w", 7))
    with pytest.raises(ProductionError, match="^source_owner_lock_unavailable$"):
        with source.connection(autocommit=True):
            pytest.fail("ran without the owner lock")
    assert sessions[0].closed and source._session is None
    # A poll that hits this must not brick the namespace; the next one retries.
    assert "source_owner_lock_unavailable" in TRANSIENT_POLL_REASONS
    with source.connection(autocommit=True) as conn:
        assert conn is sessions[1]


def test_owner_lock_waits_out_a_session_that_is_still_exiting(monkeypatch):
    from smplcache import production_postgres

    source, sessions = _session_source(monkeypatch, [False, False, True])
    monkeypatch.setattr(production_postgres, "OWNER_LOCK_WAIT_SECONDS", 5.0)
    source.bind_owner(Lease("w", 7))
    with source.connection(autocommit=True) as conn:
        assert conn is sessions[0]
    assert sum("pg_try_advisory_lock" in sql for sql, _ in sessions[0].sql) == 3


def test_unbound_or_non_persistent_sources_take_no_owner_lock(monkeypatch):
    source, sessions = _session_source(monkeypatch, [])
    with source.connection(autocommit=True):
        pass
    source.persistent = False
    source.bind_owner(Lease("w", 7))
    with source.connection(autocommit=True):
        pass
    assert len(sessions) == 2
    assert not any("advisory" in sql for s in sessions for sql, _ in s.sql)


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


def _health_source(active_pid, lock_holders):
    """A source whose slot is active under ``active_pid``.

    ``lock_holders`` maps a pg_locks lookup ``(pid, classid, objid)`` to
    whether that backend holds the lock.
    """
    from contextlib import contextmanager

    calls: list = []

    class Conn:
        def execute(self, sql, params=()):
            calls.append((sql, tuple(params)))
            if "pg_replication_slots" in sql:
                row = ("wal2json", "logical", "db", True, "0/1", "0/1", "reserved")
                return SimpleNamespace(fetchone=lambda: row + (active_pid,))
            if "current_database()" in sql and "pg_locks" not in sql:
                return SimpleNamespace(fetchone=lambda: ("db",))
            assert "pg_locks" in sql and "pg_stat_activity" not in sql
            for clause in (
                "locktype = 'advisory'",
                "granted",
                "mode = 'ExclusiveLock'",
                "objsubid = 2",
                "datname = current_database()",
            ):
                assert clause in sql
            held = lock_holders.get(tuple(params), False)
            return SimpleNamespace(fetchone=lambda: (held,))

    @contextmanager
    def connection(**kwargs):
        yield Conn()

    source = PostgresSource("dsn", "slot", {"s.a"}, connect=lambda *a, **k: None)
    source.assert_identity = lambda identity: None
    source.connection = connection
    return source, calls


def test_health_exempts_only_the_backend_holding_the_owner_lock():
    from smplcache.production_postgres import owner_lock_key

    lease = Lease("w", 7)
    key = owner_lock_key("slot", lease)
    source, calls = _health_source(41, {(41, *key): True})
    source.health(IDENTITY, 5, lease)
    assert not any("pg_stat_activity" in sql for sql, _ in calls)
    # Another backend holding the lock, a stale fence, another owner, or no
    # live lease at all: the slot's holder is a competing consumer.
    refused = [
        (_health_source(41, {(42, *key): True})[0], lease),
        (source, Lease("w", 8)),
        (source, Lease("x", 7)),
        (source, None),
        (_health_source(None, {(41, *key): True})[0], lease),
        (_health_source(41, {})[0], lease),
    ]
    for candidate, owner in refused:
        with pytest.raises(ProductionError, match="source_slot_competing_consumer"):
            candidate.health(IDENTITY, 5, owner)


def test_health_does_not_accept_a_non_boolean_lock_answer():
    from smplcache.production_postgres import owner_lock_key

    lease = Lease("w", 7)
    source, _ = _health_source(41, {(41, *owner_lock_key("slot", lease)): "t"})
    with pytest.raises(ProductionError, match="source_slot_competing_consumer"):
        source.health(IDENTITY, 5, lease)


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
