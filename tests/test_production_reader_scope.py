# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Strict reader snapshot reuse, privilege scope, and the incident bundle (RD-5, RD-8)."""

import dataclasses
from dataclasses import replace
from decimal import Decimal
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
    Limits,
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

    def authorize(subject, context, view):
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
    source.backend_start_visible = lambda: True  # the setup-time catalog check
    calls: list = []
    source.connection = (
        _recording_connection(calls)
        if readable is None
        else _privilege_connection(readable)
    )
    return source, calls


HOLDER = {"pid": 41, "started_us": 1700000000000000, "role": 10, "nonce": "ab" * 16}
VIEW = (
    {
        "manifest": {"offset": 5},
        "owner": "w",
        "fence": 3,
        "expires": 99,
        "holder": HOLDER,
    },
    10,
)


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


def test_a_two_argument_wrapper_is_refused_by_name_not_as_an_outage(tmp_path):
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

    def two_arguments(subject, context):
        return inner(subject, context)

    def star(*args):
        return inner(*args)

    for wrapper in (two_arguments, star):
        directory = tmp_path / wrapper.__name__
        directory.mkdir()
        spied, reader, grant = _spied_reader(directory, wrapper)
        result = reader.read("a", grant)
        assert not result.hit and result.reason == "authorizer_protocol_mismatch"
    assert rereads == []


@pytest.mark.parametrize("shape", ["positional", "wrapped", "partial", "method"])
def test_reader_passes_the_snapshot_to_a_three_argument_authorizer(tmp_path, shape):
    import functools

    seen: list = []

    def positional(subject, context, view):
        seen.append(view)
        return True

    class Holder:
        def method(self, subject, context, view):
            return positional(subject, context, view)

    @functools.wraps(positional)
    def wrapped(*args, **kwargs):
        return positional(*args, **kwargs)

    authorize = {
        "positional": positional,
        "wrapped": wrapped,
        "partial": functools.partial(lambda tag, s, c, v: positional(s, c, v), "t"),
        "method": Holder().method,
    }[shape]
    authority, reader, grant = _spied_reader(tmp_path, authorize)
    assert reader.read("a", grant).hit
    assert authority.views == 1
    assert len(seen) == 1 and seen[0][0]["status"] == "ready"


@pytest.mark.parametrize("shape", ["two", "optional_third", "star", "builtin"])
def test_reader_calls_every_other_authorizer_with_two_arguments(tmp_path, shape):
    """An optional third parameter never silently receives the view."""
    calls: list = []

    def two(subject, context):
        calls.append((subject, context))
        return True

    def optional_third(subject, context, strict=False):
        calls.append((subject, context, strict))
        return True

    def star(*args):
        calls.append(args)
        return True

    class Builtin:
        """No readable signature."""

        __signature__ = "unreadable"

        def __call__(self, *args):
            calls.append(args)
            return True

    authorize = {
        "two": two,
        "optional_third": optional_third,
        "star": star,
        "builtin": Builtin(),
    }[shape]
    authority, reader, grant = _spied_reader(tmp_path, authorize)
    assert reader.read("a", grant).hit
    expected = ("alice", "c", False) if shape == "optional_third" else ("alice", "c")
    assert calls == [expected] and authority.views == 1


def test_reader_reads_the_authorizer_signature_once(tmp_path, monkeypatch):
    from smplcache import production

    inspected: list = []
    real = production.inspect.signature
    monkeypatch.setattr(
        production.inspect,
        "signature",
        lambda fn: inspected.append(fn) or real(fn),
    )
    authority, reader, grant = _spied_reader(tmp_path, lambda subject, context: True)
    for _ in range(3):
        assert reader.read("a", grant).hit
    assert len(inspected) == 1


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
    ("expires", "recorded", "passed"),
    [(99, HOLDER, HOLDER), (99, None, None), (10, HOLDER, None), (3, HOLDER, None)],
)
def test_authorizer_exempts_only_the_recorded_backend_of_a_live_lease(
    expires, recorded, passed
):
    catalog = _two_binding_catalog()
    ctx_a = catalog.bindings[0].context.digest
    source, _ = _scoped_source(catalog)
    seen: list = []
    source.health = lambda identity, offset, holder=None: seen.append(holder)
    authorize = source.authorizer(
        _identity(catalog), {"bob": frozenset({ctx_a})}, None, catalog
    )
    state = {"manifest": {"offset": 5}, "owner": "w", "fence": 3, "expires": expires}
    if recorded is not None:
        state["holder"] = recorded
    assert authorize("bob", ctx_a, (state, 10)) is True
    assert seen == [passed]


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


class _Session:
    """A source session; each owner-lock attempt answers from ``grants``."""

    BACKEND = (41, 1700000000000000, 10)

    def __init__(self, grants):
        self.sql: list = []
        self.grants = grants
        self.closed = False

    def execute(self, sql, params=()):
        self.sql.append((sql, tuple(params)))
        if "pg_try_advisory_lock" in sql:
            answer = self.grants.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return SimpleNamespace(fetchone=lambda: (answer,))
        if sql == "SELECT 1":  # the liveness probe of a reused session
            return SimpleNamespace(fetchone=lambda: (1,))
        assert "pg_backend_pid()" in sql
        return SimpleNamespace(fetchone=lambda: self.BACKEND)

    def close(self):
        self.closed = True


class _Recorder:
    """The authority, as far as a claim uses it."""

    def __init__(self, error=None):
        self.recorded: list = []
        self.error = error

    def record_holder(self, lease, holder):
        if self.error is not None:
            raise self.error
        self.recorded.append((lease, dict(holder)))


def _session_source(grants, *, persistent=True):
    sessions: list = []

    def connect(*args, **kwargs):
        sessions.append(_Session(grants))
        return sessions[-1]

    source = PostgresSource(
        "dsn", "slot", {"s.a"}, connect=connect, persistent=persistent
    )
    return source, sessions


def test_every_new_persistent_session_is_claimed_and_recorded():
    from smplcache.production_postgres import owner_lock_key

    source, sessions = _session_source([True, True])
    lease, authority = Lease("w", 7), _Recorder()
    source.bind_owner(lease, authority)
    for _ in range(2):
        with source.connection(autocommit=True):
            pass
        with source.connection(autocommit=True):
            pass  # the same session: claimed once, not per use
        source.close()  # a reconnect (source restart) opens a fresh session
    assert len(sessions) == 2 and len(authority.recorded) == 2
    nonces = []
    for session, (recorded_lease, holder) in zip(sessions, authority.recorded):
        assert recorded_lease == lease
        assert holder == {
            "pid": 41,
            "started_us": 1700000000000000,
            "role": 10,
            "nonce": holder["nonce"],
        }
        # The lock taken is the one of the recorded nonce; nothing waits.
        claim = [sql for sql, _ in session.sql if sql != "SELECT 1"]
        assert claim == ["SELECT pg_try_advisory_lock(%s, %s)", session.sql[1][0]]
        assert "pg_backend_pid()" in claim[1]
        assert session.sql[0][1] == owner_lock_key("slot", holder["nonce"])
        nonces.append(holder["nonce"])
    # A fresh, unpredictable nonce per claim.
    assert len(set(nonces)) == 2
    assert all(len(n) == 32 and int(n, 16) >= 0 for n in nonces)


def test_a_squatted_key_only_costs_another_draw():
    from smplcache.production_postgres import OWNER_LOCK_ATTEMPTS, owner_lock_key

    source, sessions = _session_source([False, True])
    authority = _Recorder()
    source.bind_owner(Lease("w", 7), authority)
    with source.connection(autocommit=True):
        pass
    tried = [params for sql, params in sessions[0].sql if "advisory" in sql]
    assert len(tried) == 2 and tried[0] != tried[1]
    assert tried[1] == owner_lock_key("slot", authority.recorded[0][1]["nonce"])
    assert OWNER_LOCK_ATTEMPTS == 3


def test_a_session_that_cannot_be_claimed_is_never_used():
    from smplcache.production_postgres import TRANSIENT_POLL_REASONS

    source, sessions = _session_source([False, False, False, True])
    authority = _Recorder()
    source.bind_owner(Lease("w", 7), authority)
    with pytest.raises(ProductionError, match="^source_owner_lock_unavailable$"):
        with source.connection(autocommit=True):
            pytest.fail("ran unclaimed")
    assert sessions[0].closed and source._session is None
    assert authority.recorded == []
    # A poll that hits this must not brick the namespace; the next one retries.
    assert "source_owner_lock_unavailable" in TRANSIENT_POLL_REASONS
    with source.connection(autocommit=True) as conn:
        assert conn is sessions[1]


@pytest.mark.parametrize(
    "error", [ProductionError("stale_or_expired_owner"), RuntimeError("lost")]
)
def test_a_session_whose_backend_cannot_be_recorded_is_never_used(error):
    """A lease this worker no longer holds, or an authority that is down."""
    source, sessions = _session_source([True])
    source.bind_owner(Lease("w", 7), _Recorder(error))
    with pytest.raises(type(error), match=str(error)):
        with source.connection(autocommit=True):
            pytest.fail("ran unrecorded")
    assert sessions[0].closed and source._session is None


def test_rebinding_the_owner_drops_the_session_claimed_for_the_old_lease():
    source, sessions = _session_source([True, True])
    authority = _Recorder()
    source.bind_owner(Lease("w", 7), authority)
    with source.connection(autocommit=True):
        pass
    source.bind_owner(Lease("w", 8), authority)
    assert sessions[0].closed
    with source.connection(autocommit=True):
        pass
    assert [lease for lease, _ in authority.recorded] == [Lease("w", 7), Lease("w", 8)]


def test_only_a_persistent_source_can_be_bound_to_an_owner():
    source, sessions = _session_source([], persistent=False)
    with pytest.raises(
        ProductionError, match="^owner_lock_requires_persistent_source$"
    ):
        source.bind_owner(Lease("w", 7), _Recorder())
    with source.connection(autocommit=True):
        pass
    unbound, more = _session_source([])
    with unbound.connection(autocommit=True):
        pass
    assert [s.sql for s in sessions + more] == [[], []]  # no claim at all


@pytest.mark.parametrize("persistent", [True, False])
def test_worker_binds_the_owner_only_on_a_persistent_source(persistent):
    from smplcache.production_postgres import PostgresWorker

    catalog = _two_binding_catalog()
    source, _ = _session_source([True], persistent=persistent)
    source.relations = frozenset(catalog.relations)
    # The worker validates the catalog against its identity's schema (PR #61).
    source.validate_catalog = lambda catalog, schema: None
    lease = Lease("w", 7)
    authority = _Recorder()
    authority.limits = source.limits
    publisher = SimpleNamespace(
        lease=lease, authority=authority, identity=SimpleNamespace(schema="s")
    )
    PostgresWorker(source, catalog, publisher)
    assert source._lease == (lease if persistent else None)
    assert source._authority is (authority if persistent else None)


def test_owner_lock_key_is_bound_to_slot_and_nonce():
    from smplcache.production_postgres import OWNER_LOCK_CLASS, owner_lock_key

    base = owner_lock_key("slot", "ab" * 16)
    others = {
        owner_lock_key("slot2", "ab" * 16),
        owner_lock_key("slot", "cd" * 16),
        # Field boundaries are unambiguous.
        owner_lock_key("slo", "t" + "ab" * 16),
    }
    assert base not in others and len(others) == 3
    for classid, objid in others | {base}:
        # A fixed class in the two-int4 key space; both halves fit in int4.
        assert classid == OWNER_LOCK_CLASS == 0x534D4F4C
        assert type(objid) is int and 0 <= objid < 2**31
    material = b"smplcache.owner-lock.v2\0slot\0" + b"ab" * 16
    digest_ = hashlib.sha256(material).digest()
    assert base[1] == int.from_bytes(digest_[:4], "big") & 0x7FFFFFFF


class _SlotServer:
    """A source whose slot is held by backend ``holder``.

    ``backends`` maps a pid to ``(role, started_us, visible, locks)``:
    ``visible`` is whether this reader may see the backend's start time, and
    ``locks`` the ``(classid, objid)`` advisory locks it holds.
    ``after_statement`` runs after each statement returns, so a test can
    change the server between two statements of one ``health`` call.
    """

    def __init__(self, holder, backends, after_statement=lambda server: None):
        self.holder, self.backends = holder, dict(backends)
        self.after_statement, self.statements = after_statement, []
        self.lag = "0"  # unconfirmed WAL bytes, as PostgreSQL's numeric text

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
        if "pg_replication_slots" not in sql:
            return ("db",)
        for clause in (
            "pg_stat_activity a ON a.pid = l.pid",
            "l.pid = s.active_pid",
            "l.pid = %s",
            "a.usesysid = %s::oid",
            "a.backend_start IS NULL OR",
            "CASE WHEN s.active THEN",
            "THEN 'hidden' ELSE 'owner' END",
            "l.locktype = 'advisory'",
            "l.granted",
            "l.mode = 'ExclusiveLock'",
            "l.objsubid = 2",
            "datname = current_database()",
        ):
            assert clause in sql
        pid, role, started_us, classid, objid, name = params
        assert name == "slot"
        answer = None
        if self.holder in self.backends and pid is not None:
            its_role, its_start, visible, locks = self.backends[self.holder]
            if (
                self.holder == pid
                and its_role == role
                and (not visible or its_start == started_us)
                and (classid, objid) in locks
            ):
                answer = "owner" if visible else "hidden"
        slot = ("wal2json", "logical", "db", self.holder is not None, "0/1", "0/1")
        # The last column is the unconfirmed WAL the lag guard bounds.
        return slot + ("reserved", answer, self.lag)


def _owner_backend(**changes):
    from smplcache.production_postgres import owner_lock_key

    backend = {
        "role": HOLDER["role"],
        "started_us": HOLDER["started_us"],
        "visible": True,
        "locks": {owner_lock_key("slot", HOLDER["nonce"])},
    }
    backend.update(changes)
    return tuple(backend.values())


def test_health_exempts_only_the_recorded_backend():
    from smplcache.production_postgres import owner_lock_key

    _SlotServer(41, {41: _owner_backend()}).source().health(IDENTITY, 5, HOLDER)
    _SlotServer(None, {}).source().health(IDENTITY, 5, None)
    # A reader that cannot see the backend's start time cannot rule out a
    # later backend reusing the pid: it refuses, by its own name.
    hidden = _SlotServer(41, {41: _owner_backend(visible=False)})
    with pytest.raises(ProductionError, match="^source_owner_backend_unverifiable$"):
        hidden.source().health(IDENTITY, 5, HOLDER)
    key = owner_lock_key("slot", HOLDER["nonce"])
    refused = [
        # Another backend holds the slot, lock or no lock.
        (_SlotServer(42, {41: _owner_backend(), 42: _owner_backend()}), HOLDER),
        # The recorded pid, reused by a later backend.
        (_SlotServer(41, {41: _owner_backend(started_us=1700000000000001)}), HOLDER),
        # The recorded pid, under another role (start time visible or not).
        (_SlotServer(41, {41: _owner_backend(role=11)}), HOLDER),
        (_SlotServer(41, {41: _owner_backend(role=11, visible=False)}), HOLDER),
        # The recorded backend without the claim's lock.
        (_SlotServer(41, {41: _owner_backend(locks=set())}), HOLDER),
        (_SlotServer(41, {41: _owner_backend(locks={(key[0], key[1] ^ 1)})}), HOLDER),
        # Another claim's record, or no live lease at all.
        (_SlotServer(41, {41: _owner_backend()}), {**HOLDER, "nonce": "cd" * 16}),
        (_SlotServer(41, {41: _owner_backend()}), {**HOLDER, "pid": 40}),
        (_SlotServer(41, {41: _owner_backend()}), None),
    ]
    for server, holder in refused:
        with pytest.raises(ProductionError, match="source_slot_competing_consumer"):
            server.source().health(IDENTITY, 5, holder)


def test_health_judges_the_slot_holder_in_one_statement():
    """The owner's peek ends and a foreign consumer takes the slot mid-check.

    A lookup made after the slot row was read would vouch for a backend that
    no longer holds the slot.
    """

    def handover(server):
        if any("pg_replication_slots" in sql for sql in server.statements):
            server.holder = 99

    server = _SlotServer(41, {41: _owner_backend()}, handover)
    server.source().health(IDENTITY, 5, HOLDER)
    slot_reads = [sql for sql in server.statements if "pg_replication_slots" in sql]
    assert len(slot_reads) == 1
    assert sum("pg_locks" in sql for sql in server.statements) == 1
    assert "pg_locks" in slot_reads[0]
    # Once the foreign consumer holds the slot, the next check refuses it.
    with pytest.raises(ProductionError, match="source_slot_competing_consumer"):
        server.source().health(IDENTITY, 5, HOLDER)


@pytest.mark.parametrize("answer", ["t", True, 1, "OWNER", ""])
def test_health_does_not_accept_any_other_answer(answer):
    server = _SlotServer(41, {})
    server.answer = lambda sql, params: (
        ("wal2json", "logical", "db", True, "0/1", "0/1", "reserved", answer, "0")
        if "pg_replication_slots" in sql
        else ("db",)
    )
    with pytest.raises(ProductionError, match="source_slot_competing_consumer"):
        server.source().health(IDENTITY, 5, HOLDER)


def test_an_unverifiable_owner_backend_is_transient_for_the_worker():
    from smplcache.production_postgres import TRANSIENT_POLL_REASONS

    assert "source_owner_backend_unverifiable" in TRANSIENT_POLL_REASONS


# --- Review: the recorded backend lives in the document, under the lease ----


def test_record_holder_belongs_to_the_lease_and_ends_with_it(tmp_path):
    authority = Authority.sqlite(str(tmp_path / "c.db"), "ns")
    lease = authority.acquire(IDENTITY, "w", 300_000)
    assert "holder" not in authority.view()[0]
    authority.record_holder(lease, HOLDER)
    assert authority.view()[0]["holder"] == HOLDER
    # Only the live owner records; a fenced-out worker cannot.
    with pytest.raises(ProductionError, match="^stale_or_expired_owner$"):
        authority.record_holder(Lease("w", lease.fence + 1), HOLDER)
    with pytest.raises(ProductionError, match="^stale_or_expired_owner$"):
        authority.record_holder(Lease("x", lease.fence), HOLDER)
    authority.release(lease)
    assert "holder" not in authority.view()[0]
    # A new lease never inherits the previous owner's backend.
    lease = authority.acquire(IDENTITY, "w", 300_000)
    authority.record_holder(lease, HOLDER)
    with authority._locked() as (doc, _):
        doc["expires"] = 0  # the lease lapses without a release
    assert "holder" in authority.view()[0]
    authority.acquire(IDENTITY, "w2", 300_000)
    assert "holder" not in authority.view()[0]


@pytest.mark.parametrize(
    "holder",
    [
        None,
        {},
        {**HOLDER, "extra": 1},
        {k: v for k, v in HOLDER.items() if k != "role"},
        {**HOLDER, "pid": "41"},
        {**HOLDER, "pid": True},
        {**HOLDER, "pid": -1},
        {**HOLDER, "started_us": 2**63},
        {**HOLDER, "nonce": "AB" * 16},
        {**HOLDER, "nonce": "ab" * 15},
        {**HOLDER, "nonce": 5},
    ],
)
def test_a_malformed_holder_is_never_recorded_or_read(tmp_path, holder):
    from smplcache.production import ControlDocumentError

    authority = Authority.sqlite(str(tmp_path / "c.db"), "ns")
    lease = authority.acquire(IDENTITY, "w", 300_000)
    with pytest.raises(ProductionError, match="^invalid_authority_schema$"):
        authority.record_holder(lease, holder)
    (tmp_path / "stored").mkdir()
    stored = _incident_authority(tmp_path / "stored", "?", (_document(holder=holder),))
    with pytest.raises(ControlDocumentError, match="^invalid_authority_schema$"):
        stored.view()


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


_IDENTITY = {
    "source": "pg",
    "incarnation": "cluster:timeline:db",
    "stream": "slot",
    "queries": "queries",
    "schema": "schema",
    "security": "policy",
    "binary": "binary",
    "codec": "smpl-generation-v1",
}


def _document(**changes):
    from smplcache.production import encode

    doc = {
        "version": 1,
        "identity": _IDENTITY,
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
        ("?", b'{"SECRET":1}\xff', "invalid_state_text"),
        ("CAST(? AS TEXT)", b"\xff\xfeSECRET", "OperationalError"),
        ("?", _document(history=5).encode(), "invalid_authority_schema"),
        ("?", _document(identity="SECRET").encode(), "invalid_authority_schema"),
        ("?", _document(identity={"x": "y"}).encode(), "invalid_authority_schema"),
        (
            "?",
            _document(
                identity={k: v for k, v in _IDENTITY.items() if k != "incarnation"}
            ).encode(),
            "invalid_authority_schema",
        ),
        (
            "?",
            _document(identity={**_IDENTITY, "source": 5}).encode(),
            "invalid_authority_schema",
        ),
        (
            "?",
            _document(identity={**_IDENTITY, "extra": "SECRET"}).encode(),
            "invalid_authority_schema",
        ),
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


# --- Owner review: the whole document schema, and a bounded incident read --


BLOB_IO_CASES = [
    pytest.param(
        True,
        marks=pytest.mark.skipif(
            not hasattr(sqlite3.Connection, "blobopen"),
            reason="Incremental BLOB reads require Python 3.11+",
        ),
    ),
    False,  # The bounded SQL fallback runs on every supported Python.
]


class _CountingConnection:
    """A SQLite connection that records the size of every value it returns.

    With ``blob_io`` it also offers incremental BLOB I/O and records the
    size of every read; without, it has none (as before Python 3.11).
    """

    def __init__(self, conn, fetched, blob_io=False):
        self._conn, self._fetched, self._blob_io = conn, fetched, blob_io

    def __getattr__(self, name):
        if name == "blobopen":
            if not self._blob_io:
                raise AttributeError(name)
            return self._blobopen
        return getattr(self._conn, name)

    def _blobopen(self, *args, **kwargs):
        blob = self._conn.blobopen(*args, **kwargs)
        fetched = self._fetched

        class Counted:
            def __enter__(self):
                blob.__enter__()
                return self

            def __exit__(self, *exc):
                return blob.__exit__(*exc)

            def __len__(self):
                return len(blob)

            def read(self, *size):
                data = blob.read(*size)
                fetched.append(len(data))
                return data

        return Counted()

    def execute(self, sql, params=()):
        cursor = self._conn.execute(sql, params)
        fetched = self._fetched

        class Rows:
            def fetchone(self):
                row = cursor.fetchone()
                if row is not None:
                    fetched.append(
                        max(
                            [len(v) for v in row if isinstance(v, (str, bytes))],
                            default=0,
                        )
                    )
                return row

        return Rows()


def _counting_authority(path, limits=Limits(), blob_io=False):
    fetched: list = []

    def connect():
        conn = sqlite3.connect(path, timeout=10)
        return _CountingConnection(conn, fetched, blob_io)

    return Authority(connect, "ns", limits=limits), fetched


def _published_document(tmp_path):
    """A real stored document with a manifest, decoded."""
    from smplcache.production import decode

    authority = Authority.sqlite(str(tmp_path / "published.db"), "ns")
    lease = authority.acquire(IDENTITY, "w", 300_000)
    authority.publish(
        lease,
        IDENTITY,
        expected_generation=0,
        previous_offset=None,
        offset=5,
        transaction_id="t1",
        payload_hash="a" * 64,
        outputs={"k": {"context": "c", "valid": True, "value": 1}},
        snapshot={"k": {"state": 1}},
        receipts=[],
        bootstrap=True,
    )
    with sqlite3.connect(str(tmp_path / "published.db")) as conn:
        stored = conn.execute("SELECT document FROM smplcache_control").fetchone()[0]
    return decode(stored)


def _reseal(manifest):
    """Recompute the manifest digest, so only the schema can refuse it."""
    from smplcache.production import encode

    body = {k: v for k, v in manifest.items() if k != "digest"}
    return {**body, "digest": hashlib.sha256(encode(body).encode()).hexdigest()}


def _retagged(value):
    """A value of another JSON type, carrying a marker that must not leak."""
    if type(value) is str:
        return 7
    if type(value) is dict:
        return ["SECRET-retag"]
    return "SECRET-retag"


def _mutations(doc):
    for field in sorted(doc["identity"]):
        for change in ("delete", "retag"):
            identity = dict(doc["identity"])
            if change == "delete":
                del identity[field]
            else:
                identity[field] = _retagged(identity[field])
            yield f"identity.{field}.{change}", {**doc, "identity": identity}
    for field in sorted(doc["manifest"]):
        for change in ("delete", "retag"):
            manifest = dict(doc["manifest"])
            if change == "delete":
                del manifest[field]
            else:
                manifest[field] = _retagged(manifest[field])
            if field != "digest":
                manifest = _reseal(manifest)
            yield f"manifest.{field}.{change}", {**doc, "manifest": manifest}
    for field in sorted(doc["history"][0]):
        for change in ("delete", "retag"):
            receipt = dict(doc["history"][0])
            if change == "delete":
                del receipt[field]
            else:
                receipt[field] = _retagged(receipt[field])
            yield f"history.{field}.{change}", {**doc, "history": [receipt]}
    yield "identity.empty", {**doc, "identity": {}}
    yield "identity.codec", {
        **doc,
        "identity": {**doc["identity"], "codec": "smpl-generation-v0"},
    }
    yield "identity.too_long", {
        **doc,
        "identity": {**doc["identity"], "schema": "S" * 513},
    }
    yield "manifest.empty", {**doc, "manifest": {}}
    yield "manifest.output_shape", {
        **doc,
        "manifest": _reseal({**doc["manifest"], "outputs": {"k": ["SECRET-x"]}}),
    }
    yield "manifest.output_fields", {
        **doc,
        "manifest": _reseal(
            {**doc["manifest"], "outputs": {"k": {"context": "c", "valid": True}}}
        ),
    }
    yield "manifest.offset_negative", {
        **doc,
        "manifest": _reseal({**doc["manifest"], "offset": -1}),
    }


def test_every_malformed_identity_manifest_or_receipt_is_an_unreadable_document(
    tmp_path,
):
    """Delete or retag each field in turn: incident() never raises or leaks."""
    from smplcache.production import ControlDocumentError, encode

    doc = _published_document(tmp_path)
    reader = Authority.sqlite(str(tmp_path / "published.db"), "ns")
    reader.view()  # the unmutated document is sound
    cases = list(_mutations(doc))
    assert len(cases) > 40
    for name, mutated in cases:
        directory = tmp_path / name
        directory.mkdir()
        stored = encode(mutated)
        authority = _incident_authority(directory, "?", (stored,))
        with pytest.raises(ControlDocumentError):
            authority.view()
        bundle = authority.incident()
        assert bundle["status"] == "unreadable", name
        assert bundle["document_sha256"] == hashlib.sha256(stored.encode()).hexdigest()
        assert bundle["document_bytes"] == len(stored.encode())
        assert "SECRET" not in json.dumps(bundle), name


@pytest.mark.parametrize("error", [KeyError, TypeError, IndexError, ValueError])
def test_incident_backstop_turns_an_interpretation_fault_into_unreadable(
    tmp_path, error
):
    """A gap in validation still yields the redacted bundle, never a crash."""
    authority = _incident_authority(tmp_path, "?", (_document(),))

    def fault():
        raise error("SECRET quoted from the document")

    authority.view = fault
    bundle = authority.incident()
    assert bundle["status"] == "unreadable" and bundle["error"] == error.__name__
    assert "SECRET" not in json.dumps(bundle)


@pytest.mark.parametrize("blob_io", BLOB_IO_CASES)
def test_incident_never_materializes_an_oversized_document(tmp_path, blob_io):
    from smplcache.production import INCIDENT_DOCUMENT_CAP

    limits = Limits(max_bytes=4096)
    cap = INCIDENT_DOCUMENT_CAP * limits.max_bytes
    path = str(tmp_path / "c.db")
    authority, fetched = _counting_authority(path, limits, blob_io)
    stored = b"\xffSECRET" * (cap // 7 * 5)  # a corrupt BLOB, 5x the cap
    assert len(stored) > 4 * cap
    with sqlite3.connect(path) as conn:
        conn.execute(
            "INSERT INTO smplcache_control(namespace, document) VALUES ('ns', ?)",
            (stored,),
        )
    fetched.clear()
    bundle = authority.incident()
    assert bundle == {
        "version": 1,
        "namespace_digest": digest("ns"),
        "status": "unreadable",
        "error": "state_bytes_limit",
        "document_sha256": hashlib.sha256(stored).hexdigest(),
        "document_bytes": len(stored),
        "oversized": True,
        "limits": dataclasses.asdict(limits),
    }
    # No single fetched value was larger than the cap.
    assert fetched and max(fetched) <= cap


def test_view_never_fetches_a_document_over_the_limit(tmp_path):
    from smplcache.production import ControlDocumentError

    limits = Limits(max_bytes=4096)
    path = str(tmp_path / "c.db")
    authority, fetched = _counting_authority(path, limits)
    with sqlite3.connect(path) as conn:
        conn.execute(
            "INSERT INTO smplcache_control(namespace, document) VALUES ('ns', ?)",
            ("x" * (limits.max_bytes * 50),),
        )
    fetched.clear()
    with pytest.raises(ControlDocumentError, match="^state_bytes_limit$"):
        authority.view()
    assert max(fetched) <= limits.max_bytes


def test_incident_reports_a_small_unreadable_document_as_not_oversized(tmp_path):
    authority = _incident_authority(tmp_path, "?", (_document(history=5),))
    bundle = authority.incident()
    assert bundle["error"] == "invalid_authority_schema"
    assert bundle["oversized"] is False


# --- Round 3: only ``True`` allows; boundaries; reasons; visibility --------


def _async_shapes():
    import functools

    async def deny3(subject, context, view):
        return False

    async def allow3(subject, context, view):
        return True

    async def deny2(subject, context):
        return False

    class AsyncCall:
        async def __call__(self, subject, context, view):
            return False

    async def generator(subject, context, view):
        yield False

    @functools.wraps(deny3)
    def wrapped(*args, **kwargs):
        return deny3(*args, **kwargs)

    return {
        "deny3": deny3,
        "allow3": allow3,
        "deny2": deny2,
        "callable_object": AsyncCall(),
        "partial": functools.partial(deny3, "alice"),
        "async_generator": generator,
        "partial_of_callable_object": functools.partial(AsyncCall(), "alice"),
        "wraps": wrapped,
    }


@pytest.mark.parametrize("shape", sorted(_async_shapes()))
def test_an_async_authorizer_is_refused_at_construction(tmp_path, shape):
    import warnings

    authorize = _async_shapes()[shape]
    with warnings.catch_warnings():
        warnings.simplefilter("error", RuntimeWarning)  # "never awaited"
        with pytest.raises(ProductionError, match="^authorizer_protocol_mismatch$"):
            _spied_reader(tmp_path, authorize)


@pytest.mark.parametrize(
    ("result", "reason"),
    [
        (False, "authorization_denied"),
        ("False", "authorizer_protocol_mismatch"),
        ("True", "authorizer_protocol_mismatch"),
        (1, "authorizer_protocol_mismatch"),
        (0, "authorizer_protocol_mismatch"),
        (None, "authorizer_protocol_mismatch"),
        (object(), "authorizer_protocol_mismatch"),
        ([True], "authorizer_protocol_mismatch"),
    ],
)
def test_only_true_allows_a_read(tmp_path, result, reason):
    spied, reader, grant = _spied_reader(tmp_path, lambda subject, context: result)
    outcome = reader.read("a", grant)
    assert not outcome.hit and outcome.reason == reason


def test_an_awaitable_result_is_refused_and_closed(tmp_path):
    """A sync wrapper that returns a coroutine: never an ALLOW, never leaked."""
    import gc
    import warnings

    async def deny(subject, context):
        return False

    made: list = []

    def sync_wrapper(subject, context):
        made.append(deny(subject, context))
        return made[-1]

    spied, reader, grant = _spied_reader(tmp_path, sync_wrapper)
    with warnings.catch_warnings():
        warnings.simplefilter("error", RuntimeWarning)
        outcome = reader.read("a", grant)
        assert not outcome.hit and outcome.reason == "authorizer_protocol_mismatch"
        assert made and made[0].cr_frame is None  # closed, not left pending
        del made[:]
        gc.collect()


def test_a_document_of_exactly_max_bytes_is_read(tmp_path):
    from smplcache.production import encode

    path = str(tmp_path / "c.db")
    writer = Authority.sqlite(path, "ns")
    writer.acquire(IDENTITY, "w", 300_000)
    size = len(encode(writer.view()[0]).encode())
    assert Authority.sqlite(path, "ns", limits=Limits(max_bytes=size)).view()
    with pytest.raises(ProductionError, match="^state_bytes_limit$"):
        Authority.sqlite(path, "ns", limits=Limits(max_bytes=size - 1)).view()


@pytest.mark.parametrize("delta", [-1, 0, 1])
def test_incident_reads_a_document_of_exactly_the_cap(tmp_path, delta):
    from smplcache.production import INCIDENT_DOCUMENT_CAP

    limits = Limits(max_bytes=4096)
    cap = INCIDENT_DOCUMENT_CAP * limits.max_bytes
    path = str(tmp_path / "c.db")
    authority = Authority.sqlite(path, "ns", limits=limits)
    stored = "x" * (cap + delta)
    with sqlite3.connect(path) as conn:
        conn.execute(
            "INSERT INTO smplcache_control(namespace, document) VALUES ('ns', ?)",
            (stored,),
        )
    bundle = authority.incident()
    assert bundle["oversized"] is (delta > 0)
    assert bundle["document_bytes"] == len(stored)
    assert bundle["document_sha256"] == hashlib.sha256(stored.encode()).hexdigest()


@pytest.mark.parametrize("blob_io", BLOB_IO_CASES)
@pytest.mark.parametrize("extra", [0, 1, 2])
def test_incident_hashes_every_byte_of_a_chunked_document(
    tmp_path, monkeypatch, blob_io, extra
):
    """k chunks plus a short tail: the last chunk is hashed too."""
    from smplcache import production

    monkeypatch.setattr(production, "INCIDENT_HASH_CHUNK", 1000)
    limits = Limits(max_bytes=1000)
    path = str(tmp_path / "c.db")
    # Without incremental BLOB I/O the driver path is ``substr`` chunks.
    authority, fetched = _counting_authority(path, limits, blob_io)
    # Exactly 10 chunks of 1000, then a tail of 0, 1 or 2 bytes.
    stored = (bytes(range(256)) * 40)[:10_000] + b"\xff" * extra
    with sqlite3.connect(path) as conn:
        conn.execute(
            "INSERT INTO smplcache_control(namespace, document) VALUES ('ns', ?)",
            (stored,),
        )
    bundle = authority.incident()
    assert bundle["oversized"] is True
    assert bundle["document_bytes"] == len(stored)
    assert bundle["document_sha256"] == hashlib.sha256(stored).hexdigest()
    assert max(fetched) <= 1000


def test_an_identity_with_another_codec_is_refused_by_the_identity_check(tmp_path):
    """No manifest, so nothing but the Identity construction can refuse it."""
    from smplcache.production import ControlDocumentError

    for name, identity, code in [
        ("codec", {**_IDENTITY, "codec": "smpl-generation-v0"}, "incompatible_codec"),
        ("length", {**_IDENTITY, "schema": "S" * 513}, "invalid_identity"),
        ("empty", {**_IDENTITY, "schema": ""}, "invalid_identity"),
    ]:
        directory = tmp_path / name
        directory.mkdir()
        authority = _incident_authority(directory, "?", (_document(identity=identity),))
        with pytest.raises(ControlDocumentError, match=f"^{code}$"):
            authority.view()
        assert authority.incident()["error"] == code


@pytest.mark.parametrize("version", [True, Decimal("1"), "1", 2, None])
def test_only_the_integer_version_one_is_read(tmp_path, version):
    from smplcache.production import ControlDocumentError

    authority = _incident_authority(tmp_path, "?", (_document(version=version),))
    with pytest.raises(ControlDocumentError, match="^incompatible_authority$"):
        authority.view()


def test_a_small_blob_document_is_reported_as_not_text(tmp_path):
    authority = _incident_authority(tmp_path, "?", (_document().encode(),))
    bundle = authority.incident()
    assert bundle["error"] == "invalid_state_text" and bundle["oversized"] is False


class _VisibilityConnection:
    def __init__(self, answer, statements):
        self.answer, self.statements = answer, statements

    def execute(self, sql, params=()):
        self.statements.append(sql)
        if isinstance(self.answer, Exception):
            raise self.answer
        return SimpleNamespace(fetchone=lambda: (self.answer,))


def _visibility_source(answer):
    from contextlib import contextmanager

    statements: list = []
    source = PostgresSource(
        "dsn", "slot", frozenset({"s.t"}), connect=lambda *a, **k: None
    )

    @contextmanager
    def connection(**kwargs):
        yield _VisibilityConnection(answer, statements)

    source.connection = connection
    return source, statements


@pytest.mark.parametrize(
    ("answer", "expected"),
    [(True, True), (False, False), (None, None), (RuntimeError("down"), None)],
)
def test_backend_start_visibility_is_a_catalog_question(answer, expected):
    source, statements = _visibility_source(answer)
    assert source.backend_start_visible() is expected
    assert len(statements) == 1
    sql = statements[0]
    assert "pg_read_all_stats" in sql and "rolsuper" in sql
    assert "pg_has_role" in sql and "current_user" in sql


def test_the_authorizer_warns_once_when_backend_start_is_hidden(caplog):
    import logging

    catalog = _two_binding_catalog()
    ctx_a = catalog.bindings[0].context.digest
    source, calls = _scoped_source(catalog)
    answers = iter([False])
    source.backend_start_visible = lambda: next(answers)
    with caplog.at_level(logging.WARNING, logger="smplcache.production_postgres"):
        authorize = source.authorizer(
            _identity(catalog), {"bob": frozenset({ctx_a})}, None, catalog
        )
        source.authorizer(
            _identity(catalog), {"bob": frozenset({ctx_a})}, None, catalog
        )
        for _ in range(3):
            assert authorize("bob", ctx_a, VIEW) is True
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "pg_read_all_stats" in warnings[0].getMessage()
    assert "source_owner_backend_unverifiable" in warnings[0].getMessage()


@pytest.mark.parametrize("visible", [True, None])
def test_the_authorizer_does_not_warn_when_visible_or_unknown(caplog, visible):
    import logging

    catalog = _two_binding_catalog()
    ctx_a = catalog.bindings[0].context.digest
    source, _ = _scoped_source(catalog)
    source.backend_start_visible = lambda: visible
    with caplog.at_level(logging.WARNING, logger="smplcache.production_postgres"):
        source.authorizer(
            _identity(catalog), {"bob": frozenset({ctx_a})}, None, catalog
        )
    assert not [r for r in caplog.records if r.levelno == logging.WARNING]


@pytest.mark.parametrize(
    ("visible", "printed"), [(True, True), (False, False), (None, "unknown")]
)
def test_production_cli_check_reports_backend_start_visibility(
    monkeypatch, capsys, visible, printed
):
    authority = SimpleNamespace(limits=Limits())
    # ``check`` also validates the catalog and prints its numeric report
    # (PR #61).
    source = SimpleNamespace(
        close=lambda: None,
        backend_start_visible=lambda: visible,
        validate_catalog=lambda catalog, schema: None,
    )
    catalog = SimpleNamespace(
        numeric_report=lambda: {"numeric_columns": {}, "warnings": []}
    )
    mirror = SimpleNamespace(client=SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(production_cli, "configuration", lambda path: {})
    monkeypatch.setattr(
        production_cli,
        "prepare",
        lambda config: (source, catalog, IDENTITY, authority, mirror),
    )
    authority.close = lambda: None
    authority.cutover_blockers = lambda: []
    assert production_cli.main(["check", "--config", "unused"]) == 0
    assert (
        json.loads(capsys.readouterr().out)["dsn_role_sees_all_backend_start"]
        == printed
    )


# --- Merge with main: the pool fields of a PostgreSQL document -------------


def _parse(doc, *, postgres):
    from smplcache.production import encode

    return Authority._parse_document(
        SimpleNamespace(postgres=postgres, limits=Limits()), encode(doc)
    )


def _pool_document(**changes):
    from smplcache.production import decode

    doc = decode(_document())
    doc.update(control_origins="pool-v1", origin_ids=None)
    doc.update(changes)
    return doc


@pytest.mark.parametrize(
    "changes",
    [
        {},
        {"origin_ids": {"smplcache_pool_0": 1, "smplcache_pool_1": 7}},
        {"holder": HOLDER},
        {"origin_ids": {"smplcache_pool_0": 1}, "holder": HOLDER},
        # Catalog rows bound next to the identifiers (``origin_xmins``).
        {"origin_xmins": None},
        {
            "origin_ids": {"smplcache_pool_0": 1, "smplcache_pool_1": 7},
            "origin_xmins": {"smplcache_pool_0": 0, "smplcache_pool_1": 4021},
        },
        {
            "origin_ids": {"smplcache_pool_0": 1},
            "origin_xmins": {"smplcache_pool_0": 2**32 - 1},
            "holder": HOLDER,
        },
    ],
)
def test_a_postgres_document_with_pool_fields_is_read(changes):
    doc = _pool_document(**changes)
    assert _parse(doc, postgres=True) == doc


@pytest.mark.parametrize(
    "mutate",
    [
        lambda d: d.pop("control_origins"),
        lambda d: d.pop("origin_ids"),
        lambda d: d.update(control_origins="pool-v2"),
        lambda d: d.update(control_origins=None),
        lambda d: d.update(control_origins=1),
        lambda d: d.update(origin_ids=[]),
        lambda d: d.update(origin_ids="SECRET"),
        lambda d: d.update(origin_ids={"a": 0}),
        lambda d: d.update(origin_ids={"a": -1}),
        lambda d: d.update(origin_ids={"a": "1"}),
        lambda d: d.update(origin_ids={"a": True}),
        lambda d: d.update(origin_ids={"a": Decimal("1")}),
        lambda d: d.update(origin_ids={"a": None}),
        lambda d: d.update(origin_ids={1: 5}),
        lambda d: d.update(extra="SECRET"),
        # Catalog rows: only for exactly the bound identifiers, each a
        # non-negative integer.
        lambda d: d.update(origin_xmins={}),
        lambda d: d.update(origin_xmins={"a": 1}),
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins=[]),
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins="SECRET"),
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins={}),
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins={"b": 1}),
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins={"a": 1, "b": 1}),
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins={"a": -1}),
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins={"a": "1"}),
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins={"a": True}),
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins={"a": Decimal("1")}),
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins={"a": None}),
        lambda d: d.update(origin_ids={1: 1}, origin_xmins={1: 1}),
        # Not a dict, even one whose elements are the bound names (review 1
        # of #63, V6): a named refusal, never an AttributeError.
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins=["a"]),
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins=("a",)),
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins="a"),
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins=5),
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins=True),
        # An xid is 32 bits.
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins={"a": 2**32}),
        lambda d: d.update(origin_ids={"a": 1}, origin_xmins={"a": 2**64}),
        lambda d: d.update(control_origins=None, origin_xmins=None),
    ],
)
def test_malformed_pool_fields_are_refused(mutate):
    from smplcache.production import ControlDocumentError

    doc = _pool_document()
    mutate(doc)
    with pytest.raises(ControlDocumentError, match="^invalid_authority_schema$"):
        _parse(doc, postgres=True)


def test_pool_fields_are_postgres_only():
    from smplcache.production import ControlDocumentError

    with pytest.raises(ControlDocumentError, match="^invalid_authority_schema$"):
        _parse(_pool_document(), postgres=False)
    legacy = {
        k: v
        for k, v in _pool_document().items()
        if k not in ("control_origins", "origin_ids")
    }
    rows = _pool_document(
        origin_ids={"smplcache_pool_0": 1}, origin_xmins={"smplcache_pool_0": 9}
    )
    with pytest.raises(ControlDocumentError, match="^invalid_authority_schema$"):
        _parse(rows, postgres=False)
    with pytest.raises(ControlDocumentError, match="^invalid_authority_schema$"):
        _parse({**legacy, "origin_xmins": None}, postgres=True)
    # An older release's document, without pool fields, reads on both.
    assert _parse(legacy, postgres=True) == legacy
    assert _parse(legacy, postgres=False) == legacy


def test_pool_documents_survive_the_identity_manifest_and_receipt_fuzz(tmp_path):
    """The same field-by-field fuzz, with pool fields present (PostgreSQL)."""
    from smplcache.production import ControlDocumentError

    doc = _published_document(tmp_path)
    doc.update(
        control_origins="pool-v1",
        origin_ids={"smplcache_pool_0": 3},
        origin_xmins={"smplcache_pool_0": 812},
    )
    assert _parse(doc, postgres=True) == doc
    for name, mutated in _mutations(doc):
        with pytest.raises(ControlDocumentError):
            _parse(mutated, postgres=True)


# --- Merge with main: a catalog whose bindings carry the postgres_c profile -


def test_the_catalog_scope_check_follows_the_postgres_c_profile():
    """The profile changes the fingerprint: the scope check compares exactly it.

    The reader must hand over the catalog the identity was built from, with
    the profile the CLI chose; the same SQL bound without it is another catalog.
    """
    from smplcache.stateful_spec import POSTGRES_C_PROFILE

    sql = "SELECT COUNT(DISTINCT txt) FROM public.words"
    context = ReadContext({}, source_id="pg", policy_version="v1")
    profiled = RuntimeCatalog(
        [
            Binding(
                "words",
                parse_sql(
                    sql, dialect="postgres", text_profile=POSTGRES_C_PROFILE
                ).shape,
                context,
            )
        ]
    )
    plain = RuntimeCatalog(
        [Binding("words", parse_sql(sql, dialect="postgres").shape, context)]
    )
    assert profiled.bindings[0].shape.distinct_text_profile == POSTGRES_C_PROFILE
    assert profiled.fingerprint != plain.fingerprint
    assert profiled.relations == plain.relations == frozenset({"public.words"})
    source, calls = _scoped_source(profiled)
    identity = _identity(profiled)
    grants = {"bob": frozenset({context.digest})}
    authorize = source.authorizer(identity, grants, None, profiled)
    assert authorize("bob", context.digest, VIEW) is True
    # The context's scope is its binding's relations, under either profile.
    assert [p for _, p in calls] == [("bob", "public.words", "bob", "public")]
    assert source.attestation(identity, grants, profiled)
    with pytest.raises(ProductionError, match="^authorization_catalog_mismatch$"):
        source.authorizer(identity, grants, None, plain)
    with pytest.raises(ProductionError, match="^authorization_catalog_mismatch$"):
        source.attestation(identity, grants, plain)


# --- Review 4: the last gaps ------------------------------------------------


@pytest.mark.parametrize("stored", ["small_blob", "oversized_zeroblob"])
def test_incident_reads_a_without_rowid_control_table(tmp_path, stored):
    """No rowid, so no incremental BLOB I/O: the chunk path still reports it."""
    limits = Limits(max_bytes=4096)
    path = str(tmp_path / "c.db")
    with sqlite3.connect(path) as conn:
        conn.execute(
            "CREATE TABLE smplcache_control (namespace TEXT PRIMARY KEY,"
            " document TEXT NOT NULL) WITHOUT ROWID"
        )
    authority = Authority.sqlite(path, "ns", limits=limits)
    size = 2 if stored == "small_blob" else 3 * _incident_cap(limits)
    with sqlite3.connect(path) as conn:
        if stored == "small_blob":
            conn.execute("INSERT INTO smplcache_control VALUES ('ns', x'0001')")
        else:
            conn.execute(
                "INSERT INTO smplcache_control VALUES ('ns', zeroblob(?))", (size,)
            )
    bundle = authority.incident()
    expected = b"\x00\x01" if stored == "small_blob" else bytes(size)
    assert bundle["status"] == "unreadable"
    assert bundle["error"] == (
        "invalid_state_text" if stored == "small_blob" else "state_bytes_limit"
    )
    assert bundle["oversized"] is (stored != "small_blob")
    assert bundle["document_bytes"] == len(expected)
    assert bundle["document_sha256"] == hashlib.sha256(expected).hexdigest()


def _incident_cap(limits):
    from smplcache.production import INCIDENT_DOCUMENT_CAP

    return INCIDENT_DOCUMENT_CAP * limits.max_bytes


@pytest.mark.parametrize(
    ("lag", "refused"), [(0, False), (999, False), (1000, False), (1001, True)]
)
def test_the_slot_lag_bound_is_inclusive(lag, refused):
    server = _SlotServer(None, {})
    server.lag = str(lag)
    source = server.source()
    source.max_slot_lag_bytes = 1000
    if refused:
        with pytest.raises(ProductionError, match="^source_slot_lag_exceeded$"):
            source.health(IDENTITY, 5)
    else:
        source.health(IDENTITY, 5)
    source.health(IDENTITY, 5, enforce_lag=False)  # the worker's own peek


def test_attestation_enforces_the_slot_lag_bound():
    """A consumer past the bound withdraws every head grant (PR #58's guard)."""
    server = _SlotServer(None, {})
    source = server.source()
    source.max_slot_lag_bytes = 1000
    source._scopes = lambda identity, catalog: {}
    attest = source.attestation(IDENTITY, {}, None)
    server.lag = "1000"
    assert attest({"offset": 5}) == {}
    server.lag = "1001"
    with pytest.raises(ProductionError, match="^source_slot_lag_exceeded$"):
        attest({"offset": 5})
