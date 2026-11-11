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
    authorize = source.authorizer(IDENTITY, {"bob": frozenset({"c"})}, authority)
    view = ({"manifest": {"offset": 5}, "owner": "w", "expires": 99}, 10)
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
    view = ({"manifest": {"offset": 5}, "owner": "w", "expires": 99}, 10)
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
    view = ({"manifest": {"offset": 5}, "owner": "w", "expires": 99}, 10)
    assert authorize("bob", ctx, view) is True
    assert {params[1] for _, params in calls} == {"s.a", "s.b"}


@pytest.mark.parametrize(("expires", "owner"), [(99, "w"), (10, None), (3, None)])
def test_authorizer_exempts_only_a_live_lease_owner(expires, owner):
    source = PostgresSource("dsn", "slot", {"s.a"}, connect=lambda *a, **k: None)
    seen: list = []
    source.health = lambda identity, offset, holder=None: seen.append(holder)
    source.connection = _recording_connection([])
    authorize = source.authorizer(IDENTITY, {"bob": frozenset({"c"})}, None)
    view = ({"manifest": {"offset": 5}, "owner": "w", "expires": expires}, 10)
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
    # Without the catalog every context still needs every relation.
    broad = source.attestation(IDENTITY, {"bob": frozenset({ctx_a, ctx_b})})
    assert broad({"offset": 5}) == {}


def test_incident_still_raises_on_a_replica_authority(tmp_path):
    from smplcache.production import ProductionError

    class Replica(Authority):
        def view(self):
            raise ProductionError("authority_is_replica")

    authority = Replica.sqlite(str(tmp_path / "c.db"), "ns")
    with pytest.raises(ProductionError, match="authority_is_replica"):
        authority.incident()


def test_owner_tag_is_reapplied_to_every_new_persistent_session():
    from smplcache.production_postgres import owner_application_name

    sessions: list = []

    class Session:
        def __init__(self):
            self.sql: list = []

        def execute(self, sql, params=()):
            self.sql.append((sql, params))
            return SimpleNamespace(fetchone=lambda: (1,))

        def close(self):
            pass

    def connect(*args, **kwargs):
        sessions.append(Session())
        return sessions[-1]

    source = PostgresSource("dsn", "slot", {"s.a"}, connect=connect, persistent=True)
    source.bind_owner("w")
    tag = ("SELECT set_config('application_name', %s, false)",)
    for _ in range(2):
        with source.connection(autocommit=True):
            pass
        source.close()  # a reconnect (source restart) opens a fresh session
    assert len(sessions) == 2
    for session in sessions:
        assert (tag[0], (owner_application_name("w"),)) in session.sql
