# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Persistent worker sessions: reuse, discard on failure, read-only views."""

from decimal import Decimal
import sqlite3

import fakeredis
import pytest

from smplcache.production import (
    Authority,
    Identity,
    Lease,
    ProductionError,
    Publisher,
    RedisMirror,
    binary_fingerprint,
    digest,
)
from smplcache.production_postgres import PostgresSource


class Counting:
    def __init__(self, path):
        self.path, self.opened = path, 0
        self.fail_next = False  # fail the next control-row read, mid-call
        self.dead = False  # session killed server-side before the next call

    def __call__(self):
        self.opened += 1
        conn = sqlite3.connect(self.path, timeout=10)
        conn.execute("PRAGMA synchronous=FULL")
        outer = self

        class Wrapped:
            def execute(self, sql, *args):
                if outer.dead:
                    raise sqlite3.OperationalError("terminating connection")
                if outer.fail_next and sql.startswith("SELECT document"):
                    outer.fail_next = False
                    raise sqlite3.OperationalError("connection dropped")
                return conn.execute(sql, *args)

            def commit(self):
                conn.commit()

            def rollback(self):
                conn.rollback()

            def close(self):
                conn.close()

        return Wrapped()


IDENTITY = Identity(
    "pg",
    "cluster:timeline:db",
    "slot",
    "queries",
    "schema",
    "policy",
    binary_fingerprint(),
)


def bootstrap(**changes):
    value = dict(
        expected_generation=0,
        previous_offset=None,
        offset=10,
        transaction_id="snapshot:10",
        payload_hash=digest("snapshot"),
        outputs={"a": {"context": "c", "valid": True, "value": {(): Decimal(1)}}},
        snapshot={"a": {"aux": [1]}},
        receipts=[],
        bootstrap=True,
    )
    value.update(changes)
    return value


def test_persistent_authority_reuses_one_session(tmp_path):
    factory = Counting(str(tmp_path / "c.db"))
    authority = Authority(factory, "ns", persistent=True)
    lease = authority.acquire(IDENTITY, "w", 300_000)
    authority.publish(lease, IDENTITY, **bootstrap())
    for _ in range(5):
        authority.view()
    authority.renew(lease)
    assert factory.opened == 1
    authority.close()
    authority.view()
    assert factory.opened == 2


def test_driver_failure_discards_session_but_refusal_keeps_it(tmp_path):
    factory = Counting(str(tmp_path / "c.db"))
    authority = Authority(factory, "ns", persistent=True)
    lease = authority.acquire(IDENTITY, "w", 300_000)
    with pytest.raises(ProductionError, match="stale_or_expired_owner"):
        authority.renew(Lease("w", lease.fence + 1))
    assert factory.opened == 1
    factory.fail_next = True
    with pytest.raises(sqlite3.OperationalError):
        authority.view()
    authority.view()
    assert factory.opened == 2


def test_session_killed_between_calls_reconnects_before_any_statement(tmp_path):
    factory = Counting(str(tmp_path / "c.db"))
    authority = Authority(factory, "ns", persistent=True)
    lease = authority.acquire(IDENTITY, "w", 300_000)
    factory.dead = True  # e.g. PostgreSQL restarted while the worker idled

    real = factory.__call__

    def reopen():
        factory.dead = False
        return real()

    authority.connect = reopen
    authority.renew(lease)
    assert factory.opened == 2
    assert authority.view()[0]["expires"] > 0


def test_non_persistent_authority_opens_per_call(tmp_path):
    factory = Counting(str(tmp_path / "c.db"))
    authority = Authority(factory, "ns")
    authority.acquire(IDENTITY, "w", 300_000)
    authority.view()
    assert factory.opened == 3


def test_read_only_views_cannot_write(tmp_path):
    authority = Authority.sqlite(str(tmp_path / "c.db"), "ns")
    authority.acquire(IDENTITY, "w", 300_000)
    with pytest.raises(ProductionError, match="read_only_authority_mutated"):
        with authority._locked(write=False) as (doc, _):
            doc["fence"] += 1
    assert authority.view()[0]["fence"] == 1


def test_publisher_does_not_reread_after_its_commit(tmp_path, monkeypatch):
    authority = Authority.sqlite(str(tmp_path / "c.db"), "ns")
    lease = authority.acquire(IDENTITY, "w", 300_000)
    mirror = RedisMirror(fakeredis.FakeRedis(), "ns")
    publisher = Publisher(authority, IDENTITY, lease, mirror)
    acked = []

    def forbidden():
        raise AssertionError("publisher re-read the authority")

    monkeypatch.setattr(authority, "view", forbidden)
    receipt = publisher.publish(acknowledge=acked.append, **bootstrap())
    assert acked == [10] and receipt["generation"] == 1
    assert mirror.get(authority.last_committed["manifest"]) is not None


def test_ack_with_committed_document_still_refuses_unpublished_offsets():
    source = PostgresSource(
        "dsn", "slot", {"public.items"}, connect=lambda *a, **k: None
    )
    committed = {"identity": IDENTITY.__dict__, "manifest": {"offset": 10}}
    with pytest.raises(ProductionError, match="ack_before_publication"):
        source.acknowledge(None, IDENTITY, 11, committed=committed)


def test_persistent_source_reuses_autocommit_session_only():
    opened = []

    class Conn:
        closed = False

        def execute(self, sql):
            if self.closed:
                raise RuntimeError("closed")
            return self

        def fetchone(self):
            return (1,)

        def close(self):
            self.closed = True

    def connect(dsn, **kwargs):
        conn = Conn()
        opened.append((kwargs, conn))
        return conn

    source = PostgresSource(
        "dsn", "slot", {"public.items"}, connect=connect, persistent=True
    )
    for _ in range(3):
        with source.connection(autocommit=True):
            pass
    assert len(opened) == 1 and not opened[0][1].closed
    with source.connection(autocommit=True, replication="database"):
        pass
    assert len(opened) == 2 and opened[1][1].closed
    with pytest.raises(RuntimeError):
        with source.connection(autocommit=True):
            raise RuntimeError("driver failure")
    assert opened[0][1].closed
    with source.connection(autocommit=True):
        pass
    assert len(opened) == 3


def _strict_stack(tmp_path):
    from smplcache.production import Reader, TokenAuthority

    authority = Authority.sqlite(str(tmp_path / "c.db"), "ns")
    lease = authority.acquire(IDENTITY, "w", 300_000)
    mirror = RedisMirror(fakeredis.FakeRedis(), "ns")
    Publisher(authority, IDENTITY, lease, mirror).publish(
        acknowledge=lambda _: None, **bootstrap()
    )
    tokens = TokenAuthority(b"t" * 32, "ns")
    reader = Reader(authority, IDENTITY, tokens, mirror, lambda s, c: True)
    grant = tokens.issue(IDENTITY, subject="alice", context="c", policy_epoch=1)
    return mirror, reader, grant


def test_strict_read_retries_once_when_the_worker_moved_on(tmp_path):
    mirror, reader, grant = _strict_stack(tmp_path)
    original, calls = mirror.get, []

    def racing(manifest):
        calls.append(1)
        if len(calls) == 1:
            raise ProductionError("mirror_corrupt_or_foreign")
        return original(manifest)

    mirror.get = racing
    result = reader.read("a", grant)
    assert result.hit and result.value == {(): Decimal(1)} and len(calls) == 2


def test_strict_read_does_not_retry_real_refusals_or_retry_twice(tmp_path):
    mirror, reader, grant = _strict_stack(tmp_path)
    calls = []

    def always_foreign(manifest):
        calls.append(1)
        raise ProductionError("mirror_corrupt_or_foreign")

    mirror.get = always_foreign
    assert reader.read("a", grant).reason == "mirror_corrupt_or_foreign"
    assert len(calls) == 2
    calls.clear()
    assert reader.read("a", "garbage").reason == "invalid_token"
    assert calls == []
