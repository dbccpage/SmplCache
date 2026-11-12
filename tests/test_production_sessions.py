# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Persistent worker sessions: reuse, discard on failure, read-only views."""

from decimal import Decimal
import sqlite3
import threading
from types import SimpleNamespace

import fakeredis
import pytest

from smplcache.production import (
    Authority,
    Identity,
    Lease,
    Limits,
    ProductionError,
    Publisher,
    RedisMirror,
    binary_fingerprint,
    digest,
    encode,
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
                # The control-row read (it fetches the document only when it
                # is within the size limit).
                if outer.fail_next and "THEN document END" in sql:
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


def _strict_stack(tmp_path, authorize=lambda s, c: True, **options):
    """A worker and a reader with separate authority and Redis clients."""
    from smplcache.production import Reader, TokenAuthority

    path = str(tmp_path / "c.db")
    worker = Authority.sqlite(path, "ns")
    lease = worker.acquire(IDENTITY, "w", 300_000)
    server = fakeredis.FakeServer()
    publisher = Publisher(
        worker, IDENTITY, lease, RedisMirror(fakeredis.FakeRedis(server=server), "ns")
    )
    publisher.publish(acknowledge=lambda _: None, **bootstrap())
    authority = Authority.sqlite(path, "ns")
    mirror = RedisMirror(fakeredis.FakeRedis(server=server), "ns")
    tokens = TokenAuthority(b"t" * 32, "ns")
    reader = Reader(authority, IDENTITY, tokens, mirror, authorize, **options)
    grant = tokens.issue(IDENTITY, subject="alice", context="c", policy_epoch=1)
    return SimpleNamespace(
        worker=worker,
        publisher=publisher,
        authority=authority,
        mirror=mirror,
        reader=reader,
        grant=grant,
        lease=lease,
    )


def next_generation(value=2, context="c"):
    return bootstrap(
        expected_generation=1,
        previous_offset=10,
        offset=20,
        transaction_id="tx:20",
        payload_hash=digest("tx20"),
        outputs={"a": {"context": context, "valid": True, "value": {(): value}}},
        bootstrap=False,
    )


def _count(obj, name):
    calls, original = [], getattr(obj, name)

    def counted(*args):
        calls.append(args)
        return original(*args)

    setattr(obj, name, counted)
    return calls


@pytest.mark.parametrize(
    "damage,reason",
    [
        ("evicted", "mirror_miss"),
        ("foreign", "mirror_corrupt_or_foreign"),
        ("older", "mirror_corrupt_or_foreign"),
    ],
)
def test_strict_read_never_retries_mirror_loss_or_damage(tmp_path, damage, reason):
    # The authority generation is unchanged throughout: nothing raced.
    s = _strict_stack(tmp_path)
    manifest = s.authority.view()[0]["manifest"]
    key = s.mirror.key(manifest)
    if damage == "evicted":
        s.mirror.client.delete(key)
    elif damage == "foreign":
        s.mirror.client.set(key, encode(dict(manifest, digest="0" * 64), Limits()))
    else:
        older = dict(manifest, generation=manifest["generation"] - 1)
        s.mirror.client.set(key, encode(older, Limits()))
    gets, views = _count(s.mirror, "get"), _count(s.authority, "view")
    assert s.reader.read("a", s.grant).reason == reason
    assert len(gets) == 1 and len(views) == 1


@pytest.mark.parametrize(
    "reason", ["source_offset_gap", "source_slot_competing_consumer"]
)
def test_strict_read_refuses_source_health_failure_without_movement(tmp_path, reason):
    # E.g. an external slot advance or a foreign consumer: the authority shows
    # no new generation or offset, so the refusal is returned without a retry.
    checks = []

    def unhealthy(subject, context):
        checks.append(1)
        raise ProductionError(reason)

    s = _strict_stack(tmp_path, unhealthy)
    views = _count(s.authority, "view")
    assert s.reader.read("a", s.grant).reason == reason
    assert len(checks) == 1  # no second health/authorization check
    assert len(views) == 2  # the attempt, then one movement check


@pytest.mark.parametrize(
    "reason", ["source_offset_gap", "source_slot_competing_consumer"]
)
def test_strict_read_retries_source_race_when_the_worker_published(tmp_path, reason):
    stack: dict = {}
    checks = []

    def racing(subject, context):
        checks.append(1)
        if len(checks) == 1:
            # The worker publishes and acknowledges during this health check.
            stack["s"].publisher.publish(
                acknowledge=lambda _: None, **next_generation()
            )
            raise ProductionError(reason)
        return True

    stack["s"] = s = _strict_stack(tmp_path, racing)
    views = _count(s.authority, "view")
    result = s.reader.read("a", s.grant)
    assert result.hit and result.generation == 2 and result.value == {(): 2}
    # The retry linearizes at the fresh view used to detect the movement.
    assert len(checks) == 2 and len(views) == 2


def test_strict_read_retry_can_be_disabled(tmp_path):
    s = _strict_stack(tmp_path, retry_races=False)
    original = s.mirror.get

    def published_first(manifest):
        s.publisher.publish(acknowledge=lambda _: None, **next_generation())
        return original(manifest)

    s.mirror.get = published_first
    assert s.reader.read("a", s.grant).reason == "mirror_superseded"


@pytest.mark.parametrize(
    "after,expected",
    [
        (None, "hit"),
        ("revoke", "revoked_token"),
        ("context", "context_miss"),
        ("owner_released", "owner_offline"),
    ],
)
def test_publication_racing_a_strict_read_gets_a_fresh_checked_view(
    tmp_path, after, expected
):
    """Reader views G, pauses before its Redis read, the worker publishes G+1.

    The publication runs on another thread through the real Publisher and
    Redis client. The first attempt must see the newer Redis copy and refuse;
    the single retry must re-run every authority, revocation, context and
    liveness rule against G+1.
    """
    s = _strict_stack(tmp_path)
    at_redis, published = threading.Event(), threading.Event()
    original, outcomes = s.mirror.get, []

    def paused(manifest):
        if not outcomes:
            outcomes.append(("viewed", manifest["generation"]))
            at_redis.set()
            assert published.wait(10)
        try:
            value = original(manifest)
            outcomes.append(("got", manifest["generation"]))
            return value
        except ProductionError as exc:
            outcomes.append((str(exc), manifest["generation"]))
            raise

    s.mirror.get = paused

    def worker():
        assert at_redis.wait(10)
        s.publisher.publish(
            acknowledge=lambda _: None,
            **next_generation(context="d" if after == "context" else "c"),
        )
        if after == "revoke":
            s.worker.revoke()
        elif after == "owner_released":
            s.worker.release(s.lease)
        published.set()

    thread = threading.Thread(target=worker)
    thread.start()
    result = s.reader.read("a", s.grant)
    thread.join(10)
    assert outcomes[:2] == [("viewed", 1), ("mirror_superseded", 1)]
    if expected == "hit":
        assert result.hit and result.generation == 2 and result.value == {(): 2}
        assert outcomes[2:] == [("got", 2)]
    else:
        assert not result.hit and result.reason == expected


def test_control_session_killed_after_preflight_refuses_then_recovers(tmp_path):
    """The probe succeeds, then the server kills the session before the first
    operational statement: no commit, no acknowledgement, no duplicate."""
    factory = Counting(str(tmp_path / "c.db"))
    authority = Authority(factory, "ns", persistent=True)
    lease = authority.acquire(IDENTITY, "w", 300_000)
    mirror = RedisMirror(fakeredis.FakeRedis(), "ns")
    publisher = Publisher(authority, IDENTITY, lease, mirror)
    publisher.publish(acknowledge=lambda _: None, **bootstrap())
    armed, acks = [False], []

    def probe_then_die(conn):
        alive = Authority._alive(conn)
        if armed[0]:
            armed[0], factory.dead = False, True
        return alive

    authority._alive = probe_then_die  # type: ignore[method-assign]
    real = factory.__call__

    def reopen():
        factory.dead = False
        return real()

    authority.connect = reopen
    armed[0] = True
    with pytest.raises(sqlite3.OperationalError):
        publisher.publish(acknowledge=acks.append, **next_generation())
    assert acks == [] and factory.opened == 1
    independent = Authority.sqlite(str(tmp_path / "c.db"), "ns")
    assert independent.view()[0]["generation"] == 1
    assert mirror.get(independent.view()[0]["manifest"]) is not None

    publisher.publish(acknowledge=acks.append, **next_generation())
    assert acks == [20] and factory.opened == 2
    assert publisher.publish(acknowledge=acks.append, **next_generation())["duplicate"]
    assert independent.view()[0]["generation"] == 2


def test_source_session_killed_after_preflight_is_discarded_then_reopened():
    opened = []

    class Conn:
        dead = False

        def execute(self, sql):
            if self.dead:
                raise RuntimeError("terminating connection")
            return self

        def fetchone(self):
            return (1,)

        def close(self):
            self.dead = True

    def connect(dsn, **kwargs):
        opened.append(Conn())
        return opened[-1]

    source = PostgresSource(
        "dsn", "slot", {"public.items"}, connect=connect, persistent=True
    )
    with source.connection(autocommit=True):
        pass

    def probe_then_die(conn):
        alive = PostgresSource._alive(conn)
        conn.dead = True
        return alive

    source._alive = probe_then_die  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="terminating"):
        with source.connection(autocommit=True) as conn:
            conn.execute("SELECT 1")
    assert len(opened) == 1 and source._session is None
    del source._alive
    with source.connection(autocommit=True) as conn:
        conn.execute("SELECT 1")
    assert len(opened) == 2


def test_mirror_loss_after_commit_is_post_commit_and_recoverable(tmp_path):
    from smplcache.production import PostCommitError

    s = _strict_stack(tmp_path)
    worker_get = s.publisher.mirror.client.get
    s.publisher.mirror.client.get = lambda key: None
    acked = []
    with pytest.raises(PostCommitError, match="mirror_publication_unconfirmed"):
        s.publisher.publish(acknowledge=acked.append, **next_generation())
    assert acked == []  # never acknowledge a generation Redis did not confirm
    doc = s.authority.view()[0]
    assert doc["status"] == "ready" and doc["generation"] == 2
    s.publisher.mirror.client.get = worker_get
    s.publisher.recover()
    result = s.reader.read("a", s.grant)
    assert result.hit and result.generation == 2 and result.value == {(): 2}


def test_ack_failure_after_commit_is_post_commit(tmp_path):
    from smplcache.production import PostCommitError

    s = _strict_stack(tmp_path)

    def refuse(offset):
        raise ProductionError("source_offset_gap")

    with pytest.raises(PostCommitError, match="source_offset_gap"):
        s.publisher.publish(acknowledge=refuse, **next_generation())
    assert s.authority.view()[0]["status"] == "ready"


def test_publisher_block_withdraws_the_redis_copy(tmp_path):
    s = _strict_stack(tmp_path)
    assert s.reader.read("a", s.grant).hit
    s.publisher.block("source_schema_changed")
    doc = s.authority.view()[0]
    assert doc["status"] == "blocked" and doc["reason"] == "source_schema_changed"
    assert s.mirror.client.get(s.mirror.prefix + "current") is None
    assert s.reader.read("a", s.grant).reason == "source_not_ready"


def test_publisher_block_survives_redis_failure(tmp_path):
    s = _strict_stack(tmp_path)

    def down(*_):
        raise ConnectionError("redis down")

    s.publisher.mirror.client.delete = down
    s.publisher.block("source_schema_changed")
    assert s.authority.view()[0]["status"] == "blocked"


def test_advisory_lock_key_is_stable_int64_and_covers_exactly_the_pool_origin():
    from smplcache.production import (
        CONTROL_ORIGIN_POOL,
        advisory_lock_key,
        control_origin_index,
        control_origin_name,
    )

    names = [f"ns-{i}" for i in range(200)]
    keys = {advisory_lock_key(name) for name in names}
    # One key per pool origin, however many namespaces there are: the number
    # of origins (and of PostgreSQL replication-origin states) is bounded.
    assert len(keys) == CONTROL_ORIGIN_POOL == 4
    assert {control_origin_index(name) for name in names} == set(range(4))
    assert len({control_origin_name(5, name) for name in names}) == 4
    assert all(-(2**63) <= k < 2**63 for k in keys)
    assert 734981206 not in keys
    for a in names[:40]:
        for b in names[:40]:
            # Same lock exactly when the same origin: an origin admits one
            # session, and nothing else needs to wait.
            assert (advisory_lock_key(a) == advisory_lock_key(b)) == (
                control_origin_name(5, a) == control_origin_name(5, b)
            )
    # Frozen values: these are a cross-process, cross-release protocol.
    assert control_origin_name(16384, "ns") == "smplcache_control_v1_16384_p%d" % (
        control_origin_index("ns")
    )
    assert [advisory_lock_key(n) for n in ("ns-0", "ns-1", "ns-2")] == [
        -4650704917393049701,
        -4650704917393049701,
        -477553948584428026,
    ]


def test_origin_session_reset_failure_discards_the_connection():
    from smplcache.production import advisory_lock_key

    log: list[str] = []

    class Conn:
        closed = False

        def __init__(self):
            self.last = None

        def execute(self, sql, params=()):
            log.append(sql)
            self.last, self.params = sql, params
            if "session_reset" in sql and armed:
                raise RuntimeError("reset failed")
            return self

        def fetchone(self):
            if "oid::text" in (self.last or ""):
                return ("16384",)
            if "array_agg(roname)" in (self.last or ""):
                return (list(self.params[0]),)
            return (1,)

        def commit(self):
            pass

        def rollback(self):
            pass

        def close(self):
            self.closed = True

    conns = []
    armed = []

    def connect():
        conns.append(Conn())
        return conns[-1]

    authority = Authority(connect, "ns", postgres=True, persistent=True)
    armed.append(True)
    with pytest.raises(RuntimeError, match="reset failed"):
        with authority._connection(True):
            pass
    assert conns[-1].closed and authority._session is None
    assert any("pg_advisory_lock" in q for q in log)
    assert advisory_lock_key("ns") != 734981206


@pytest.mark.parametrize("bad", [0, -1, 1.5, True, "1"])
def test_slot_lag_limit_must_be_a_positive_int(bad):
    with pytest.raises(ProductionError, match="invalid_slot_lag_limit"):
        PostgresSource("dsn", "slot", {"public.items"}, max_slot_lag_bytes=bad)


def test_control_origin_names_are_the_exact_pool_and_the_pre_pool_origin():
    from smplcache.production import control_origin_name, control_origin_names

    names = control_origin_names(16384)
    assert names == [
        "smplcache_control_v1_16384_p0",
        "smplcache_control_v1_16384_p1",
        "smplcache_control_v1_16384_p2",
        "smplcache_control_v1_16384_p3",
        "smplcache_control_v1_16384",
    ]
    assert {control_origin_name(16384, f"ns-{i}") for i in range(50)} == set(names[:4])
    # A database whose OID merely starts with the same digits shares none.
    assert not set(names) & set(control_origin_names(163847))


def test_control_writes_resolve_the_origin_and_lock_key_once():
    queries: list[str] = []

    class Conn:
        def __init__(self):
            self.last = ""

        def execute(self, sql, params=()):
            queries.append(sql)
            self.last, self.params = sql, params
            return self

        def fetchone(self):
            if "array_agg(roname)" in self.last:
                return (list(self.params[0]),)
            return ("16384",) if "oid::text" in self.last else (1,)

        def commit(self):
            pass

        def rollback(self):
            pass

        def close(self):
            pass

    authority = Authority(Conn, "ns", postgres=True, persistent=True)
    for _ in range(5):
        with authority._connection(True):
            pass
    assert sum("pg_database" in q for q in queries) == 1
    # Start-up takes no lock when the table and the pool exist: one per write.
    assert sum("advisory_lock" in q for q in queries) == 5


class _ControlCatalog:
    """A scripted PostgreSQL: a control table flag, origins, advisory locks."""

    def __init__(self, table=True, origins=(), held=()):
        self.table, self.origins, self.held = table, set(origins), set(held)
        self.mine: set[int] = set()
        self.log: list[tuple[str, tuple]] = []
        self.result: tuple = (1,)
        self.closed = False

    def execute(self, sql, params=()):
        self.log.append((sql, tuple(params)))
        self.result = (1,)
        if "oid::text" in sql:
            self.result = ("16384",)
        elif "to_regclass" in sql:
            self.result = (self.table,)
        elif "CREATE TABLE" in sql:
            assert self.mine, "table created without the init lock"
            self.table = True
        elif "array_agg(roname)" in sql:
            self.result = (sorted(self.origins & set(params[0])) or None,)
        elif "FROM pg_replication_origin WHERE roname=" in sql:
            self.result = (1,) if params[0] in self.origins else None
        elif "pg_replication_origin_create" in sql:
            assert len(self.mine) == 1, "origin created without exactly its lock"
            assert params[0] not in self.origins
            self.origins.add(params[0])
        elif "pg_try_advisory_lock" in sql:
            free = params[0] not in self.held
            if free:
                assert not self.mine, "two advisory locks held at once"
                self.mine.add(params[0])
            self.result = (free,)
        elif "pg_advisory_unlock" in sql:
            self.mine.remove(params[0])
        elif "pg_advisory_lock" in sql:
            raise AssertionError("blocking advisory lock at start")
        return self

    def fetchone(self):
        return self.result

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        self.closed = True


def _control_pool():
    from smplcache.production import control_origin_names

    return control_origin_names(16384)[:4]


def test_start_takes_no_lock_when_the_table_and_the_pool_exist():
    """SUC-2: a held pool lock (every lock, here) cannot delay a start that
    has nothing to create."""
    from smplcache.production import CONTROL_INIT_LOCK_KEY, _origin_lock_key

    keys = {CONTROL_INIT_LOCK_KEY, *(_origin_lock_key(i) for i in range(4))}
    catalog = _ControlCatalog(origins=_control_pool(), held=keys)
    Authority(lambda: catalog, "ns", postgres=True)
    assert not any("advisory" in sql for sql, _ in catalog.log)


def test_start_creates_only_what_is_missing_each_under_its_own_lock():
    from smplcache.production import CONTROL_INIT_LOCK_KEY, _origin_lock_key

    pool = _control_pool()
    # Pool lock 1 is held elsewhere, and origin 1 exists: it is never asked for.
    catalog = _ControlCatalog(
        table=False, origins={pool[1]}, held={_origin_lock_key(1)}
    )
    Authority(lambda: catalog, "ns", postgres=True)
    assert catalog.table and catalog.origins == set(pool) and not catalog.mine
    locked = [p[0] for sql, p in catalog.log if "pg_try_advisory_lock" in sql]
    assert locked == [CONTROL_INIT_LOCK_KEY, *(_origin_lock_key(i) for i in (0, 2, 3))]


@pytest.mark.parametrize(
    "table, missing, reason",
    [
        (False, None, "control_init_lock_timeout"),
        (True, 2, "control_origin_lock_timeout"),
    ],
)
@pytest.mark.parametrize("persistent", [False, True])
def test_start_names_the_lock_it_could_not_get(
    monkeypatch, persistent, table, missing, reason
):
    import smplcache.production as production

    monkeypatch.setattr(production, "CONTROL_LOCK_WAIT_MS", 50)
    pool = _control_pool()
    held = (
        production.CONTROL_INIT_LOCK_KEY
        if missing is None
        else production._origin_lock_key(missing)
    )
    catalog = _ControlCatalog(
        table=table, origins=set(pool) - {pool[missing or 0]}, held={held}
    )
    with pytest.raises(ProductionError, match=f"^{reason}$"):
        Authority(lambda: catalog, "ns", postgres=True, persistent=persistent)
    # No lock is left held and no session is left open behind the refusal.
    assert not catalog.mine and catalog.closed
    assert (catalog.table, len(catalog.origins)) == (table, 3)


def test_a_missing_origin_another_session_creates_meanwhile_needs_no_lock():
    """The pool lock's holder is a writer, which creates its origin first: a
    start waiting for that lock stops waiting once the origin is there."""
    from smplcache.production import _origin_lock_key, ensure_control_origins

    pool = _control_pool()
    catalog = _ControlCatalog(origins=set(pool) - {pool[3]}, held={_origin_lock_key(3)})
    polls = []
    execute = catalog.execute

    def racing(sql, params=()):
        if "pg_try_advisory_lock" in sql:
            polls.append(sql)
            if len(polls) == 2:
                catalog.origins.add(pool[3])
        return execute(sql, params)

    catalog.execute = racing
    ensure_control_origins(catalog, pool, 5000)
    assert len(polls) == 2 and catalog.origins == set(pool) and not catalog.mine


def test_bootstrap_slot_claim_key_is_its_own_key_space():
    from smplcache.production import CONTROL_INIT_LOCK_KEY, _origin_lock_key
    from smplcache.production_postgres import bootstrap_slot_lock_key

    keys = {bootstrap_slot_lock_key(f"slot_{i}") for i in range(64)}
    assert len(keys) == 64
    assert not keys & {CONTROL_INIT_LOCK_KEY, *(_origin_lock_key(i) for i in range(4))}
    assert all(-(2**63) <= k < 2**63 for k in keys)
    assert bootstrap_slot_lock_key("slot_0") == bootstrap_slot_lock_key("slot_0")
