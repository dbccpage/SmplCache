# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Explicit native release gate: pytest tests/production_native.py (not unit CI)."""

from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
import uuid

import pytest

from smplcache import ReadContext, parse_sql
from smplcache.production import (
    POSTGRES_NOW_MS_SQL,
    Identity,
    Limits,
    PostCommitError,
    ProductionError,
    Publisher,
    Reader,
    RedisMirror,
    TokenAuthority,
    _postgres_epoch_ms_sql,
    binary_fingerprint,
    encode,
)
from smplcache.production_heads import (
    BoundedReader,
    HeadPolicy,
    HeadSigner,
    HeadVerifier,
    SignedMirror,
)
from smplcache.production_postgres import PostgresSource, PostgresWorker
from smplcache.production_runtime import Binding, RuntimeCatalog


@contextmanager
def native(*, cluster=False, limits=Limits(), prepare=None, bootstrap=True):
    if os.environ.get("REQUIRE_PRODUCTION_NATIVE") != "1":
        pytest.skip("Explicit production native services are not enabled")
    import psycopg
    import redis

    suffix = uuid.uuid4().hex[:12]
    schema, slot, namespace = (
        f"smplp_{suffix}",
        f"smplp_{suffix}",
        f"production-{suffix}",
    )
    dsn = os.environ["SMPL_TEST_PG_DSN"]
    conn = psycopg.connect(dsn, autocommit=True)
    client = (
        redis.RedisCluster(host="127.0.0.1", port=7000, socket_timeout=3)
        if cluster
        else redis.Redis.from_url(os.environ["SMPL_TEST_REDIS_URL"], socket_timeout=3)
    )
    conn.execute(f'CREATE SCHEMA "{schema}"')
    conn.execute(
        f'CREATE TABLE "{schema}".items (id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL, amount NUMERIC)'
    )
    conn.execute(f'ALTER TABLE "{schema}".items REPLICA IDENTITY FULL')
    conn.execute(f'INSERT INTO "{schema}".items VALUES (1,1,10), (2,2,20)')
    if prepare is not None:
        prepare(conn, schema)
    parsed = parse_sql(
        f"SELECT SUM(amount) FROM {schema}.items WHERE tenant_id = current_setting('app.tenant_id')::int",
        dialect="postgres",
    )
    assert parsed.is_supported and parsed.shape is not None
    contexts = [
        ReadContext(
            {"app.tenant_id": t}, source_id="pg", policy_version="native-grants-v1"
        )
        for t in (1, 2)
    ]
    catalog = RuntimeCatalog(
        [
            Binding(f"tenant-{t}", parsed.shape, context)
            for t, context in zip((1, 2), contexts)
        ]
    )
    source = PostgresSource(dsn, slot, catalog.relations, limits=limits)
    incarnation, schema_hash = source.inspect()
    identity = Identity(
        "pg",
        incarnation,
        slot,
        catalog.fingerprint,
        schema_hash,
        "native-grants-v1",
        binary_fingerprint(),
    )
    authority = source.authority(namespace)
    # The worker runs as the production CLI does: one persistent source session
    # and one persistent control session. Readers keep independent connections.
    worker_source = PostgresSource(
        dsn, slot, catalog.relations, limits=limits, persistent=True
    )
    worker_authority = worker_source.authority(namespace, persistent=True)
    lease = worker_authority.acquire(identity, "native-owner", 300_000)
    mirror = RedisMirror(client, namespace, limits=limits)
    publisher = Publisher(worker_authority, identity, lease, mirror)
    worker = PostgresWorker(worker_source, catalog, publisher)
    tokens = TokenAuthority(b"native-test-key-only" * 2, namespace)
    subject = conn.execute("SELECT current_user").fetchone()[0]
    grants = {subject: frozenset(c.digest for c in contexts)}
    reader = Reader(
        authority,
        identity,
        tokens,
        mirror,
        source.authorizer(identity, grants, authority, catalog),
    )
    started = time.monotonic()
    stack: dict = {}
    try:
        if bootstrap:
            worker.bootstrap()
        stack = {
            "schema": schema,
            "slot": slot,
            "namespace": namespace,
            "dsn": dsn,
            "conn": conn,
            "source": source,
            "identity": identity,
            "authority": authority,
            "publisher": publisher,
            "worker": worker,
            "catalog": catalog,
            "tokens": tokens,
            "contexts": contexts,
            "subject": subject,
            "reader": reader,
            "client": client,
        }
        yield stack
    finally:
        for release in stack.get("cleanup", []):
            release()
        worker_authority.close()
        worker_source.close()
        try:
            incident = authority.incident()
            incident["test_duration_ms"] = int((time.monotonic() - started) * 1000)
            directory = Path(".review-results/production-native")
            directory.mkdir(parents=True, exist_ok=True)
            (directory / f"{suffix}.json").write_text(
                json.dumps(incident, indent=2), encoding="utf-8"
            )
        finally:
            conn.close()
            # Only resources created with this test's fresh UUID are removed.
            with psycopg.connect(dsn, autocommit=True) as cleanup:
                if cleanup.execute(
                    "SELECT 1 FROM pg_replication_slots WHERE slot_name=%s", (slot,)
                ).fetchone():
                    cleanup.execute("SELECT pg_drop_replication_slot(%s)", (slot,))
                cleanup.execute(f'DROP SCHEMA "{schema}" CASCADE')
                cleanup.execute(
                    "DELETE FROM smplcache_control WHERE namespace=%s", (namespace,)
                )
            client.delete(mirror.prefix + "current")
            client.close()


def grant(stack, tenant=1, **changes):
    args = dict(
        subject=stack["subject"],
        context=stack["contexts"][tenant - 1].digest,
        policy_epoch=stack["authority"].view()[0]["policy_epoch"],
    )
    args.update(changes)
    return stack["tokens"].issue(stack["identity"], **args)


def catch_up(stack):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if not stack["worker"].poll():
            return
    pytest.fail("native source did not catch up within 30 seconds")


def assert_oracle(stack):
    manifest = stack["authority"].view()[0]["manifest"]
    for tenant in (1, 2):
        expected = (
            stack["conn"]
            .execute(
                f'SELECT SUM(amount) FROM "{stack["schema"]}".items WHERE tenant_id=%s',
                (tenant,),
            )
            .fetchone()[0]
        )
        result = stack["reader"].read(f"tenant-{tenant}", grant(stack, tenant))
        assert result.hit, result.reason
        assert result.value == {(): expected}
        assert result.generation == manifest["generation"]


@pytest.mark.parametrize(
    "operation",
    [
        "insert",
        "update",
        "delete",
        "upsert",
        "merge",
        "copy",
        "large_transaction",
        "savepoint",
        "rollback",
        "trigger",
        "cascade",
    ],
)
def test_production_native_dml_effects(operation):
    def prepare(conn, schema):
        if operation == "cascade":
            conn.execute(f'CREATE TABLE "{schema}".parents(id INTEGER PRIMARY KEY)')
            conn.execute(f'INSERT INTO "{schema}".parents VALUES(1),(2)')
            conn.execute(
                f'ALTER TABLE "{schema}".items ADD CONSTRAINT parent_fk FOREIGN KEY(tenant_id) REFERENCES "{schema}".parents(id) ON DELETE CASCADE'
            )

    with native(prepare=prepare) as s:
        conn, table = s["conn"], f'"{s["schema"]}".items'
        if operation == "insert":
            conn.execute(f"INSERT INTO {table} VALUES(3,1,30)")
        elif operation == "update":
            conn.execute(f"UPDATE {table} SET tenant_id=2, amount=99 WHERE id=1")
        elif operation == "delete":
            conn.execute(f"DELETE FROM {table} WHERE id=2")
        elif operation == "upsert":
            conn.execute(
                f"INSERT INTO {table} VALUES(1,2,44),(3,1,55) ON CONFLICT(id) DO UPDATE SET tenant_id=excluded.tenant_id,amount=excluded.amount"
            )
        elif operation == "merge":
            conn.execute(
                f"MERGE INTO {table} t USING (VALUES(1,2,70),(3,1,80)) s(id,tenant_id,amount) ON t.id=s.id WHEN MATCHED THEN UPDATE SET tenant_id=s.tenant_id,amount=s.amount WHEN NOT MATCHED THEN INSERT VALUES(s.id,s.tenant_id,s.amount)"
            )
        elif operation == "copy":
            with conn.cursor().copy(
                f"COPY {table}(id,tenant_id,amount) FROM STDIN"
            ) as copy:
                for i in range(3, 103):
                    copy.write_row((i, i % 2 + 1, Decimal(i)))
        elif operation == "large_transaction":
            with conn.transaction():
                for i in range(3, 259):
                    conn.execute(
                        f"INSERT INTO {table} VALUES(%s,%s,%s)", (i, i % 2 + 1, i)
                    )
                conn.execute(f"UPDATE {table} SET amount=amount+1")
        elif operation == "savepoint":
            with conn.transaction():
                conn.execute(f"INSERT INTO {table} VALUES(3,1,30)")
                conn.execute("SAVEPOINT a")
                conn.execute(f"DELETE FROM {table}")
                conn.execute("ROLLBACK TO SAVEPOINT a")
                conn.execute(f"UPDATE {table} SET amount=55 WHERE id=2")
        elif operation == "rollback":
            conn.execute("BEGIN")
            conn.execute(f"DELETE FROM {table}")
            conn.execute("ROLLBACK")
        elif operation == "trigger":
            # A trigger on an unrelated table writes a managed relation; its
            # physical effect must be observed even though the trigger table is
            # absent from the cache's relation filter.
            conn.execute(f'CREATE TABLE "{s["schema"]}".incoming(id INTEGER)')
            conn.execute(
                f'CREATE FUNCTION "{s["schema"]}".forward() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO {table} VALUES(NEW.id,1,77); RETURN NEW; END $$'
            )
            conn.execute(
                f'CREATE TRIGGER forward AFTER INSERT ON "{s["schema"]}".incoming FOR EACH ROW EXECUTE FUNCTION "{s["schema"]}".forward()'
            )
            conn.execute(f'INSERT INTO "{s["schema"]}".incoming VALUES(3)')
        else:
            conn.execute(f'DELETE FROM "{s["schema"]}".parents WHERE id=1')
        catch_up(s)
        assert_oracle(s)


@pytest.mark.parametrize(
    "operation",
    [
        "truncate",
        "schema_change",
        "drop_readd_column",
        "deferred_primary_key",
        "partition",
        "inheritance",
        "rls",
        "replica_identity",
    ],
)
def test_production_unobserved_effects_gate_reads(operation):
    with native() as s:
        table = f'"{s["schema"]}".items'
        if operation == "truncate":
            s["conn"].execute(f"TRUNCATE {table}")
        elif operation == "schema_change":
            s["conn"].execute(f"ALTER TABLE {table} ADD COLUMN extra INTEGER")
        elif operation == "drop_readd_column":
            with s["conn"].transaction():
                s["conn"].execute(f"ALTER TABLE {table} DROP COLUMN amount")
                s["conn"].execute(f"ALTER TABLE {table} ADD COLUMN amount NUMERIC")
        elif operation == "deferred_primary_key":
            s["conn"].execute(
                f"ALTER TABLE {table} DROP CONSTRAINT items_pkey, ADD PRIMARY KEY(id) DEFERRABLE INITIALLY DEFERRED"
            )
        elif operation == "partition":
            s["conn"].execute(
                f'CREATE TABLE "{s["schema"]}".parent (LIKE {table} INCLUDING ALL) PARTITION BY RANGE(id)'
            )
            s["conn"].execute(
                f'ALTER TABLE "{s["schema"]}".parent ATTACH PARTITION {table} FOR VALUES FROM (0) TO (100)'
            )
        elif operation == "inheritance":
            s["conn"].execute(
                f'CREATE TABLE "{s["schema"]}".child () INHERITS ({table})'
            )
            s["conn"].execute(f'INSERT INTO "{s["schema"]}".child VALUES(3,1,99)')
        elif operation == "rls":
            s["conn"].execute(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")
        else:
            s["conn"].execute(f"ALTER TABLE {table} REPLICA IDENTITY DEFAULT")
        assert not s["reader"].read("tenant-1", grant(s)).hit
        with pytest.raises(ProductionError):
            s["worker"].poll()
        assert s["authority"].view()[0]["status"] == "blocked"


def test_production_native_publication_ack_crash_and_restart():
    with native() as s:
        before = s["authority"].view()[0]["manifest"]["offset"]
        s["conn"].execute(
            f'UPDATE "{s["schema"]}".items SET tenant_id=3-tenant_id,amount=amount+7'
        )

        def crash(point):
            if point == "after_commit":
                raise ConnectionError("lost publication reply")

        s["publisher"].fault = crash
        with pytest.raises(ConnectionError):
            s["worker"].poll()
        durable = s["authority"].view()[0]["manifest"]
        assert durable["offset"] > before
        s["authority"].release(s["publisher"].lease)
        lease = s["authority"].acquire(s["identity"], "recovery-owner", 300_000)
        recovered = Publisher(
            s["source"].authority(s["namespace"]),
            s["identity"],
            lease,
            s["publisher"].mirror,
        )
        s["worker"] = PostgresWorker(s["source"], s["catalog"], recovered)
        s["worker"].recover()
        assert s["authority"].view()[0]["generation"] == durable["generation"]
        catch_up(s)
        assert_oracle(s)


@pytest.mark.parametrize("heal", ["recover", "poll"])
def test_production_mirror_readback_loss_after_commit_keeps_namespace_ready(heal):
    """RD-1: a disposable-Redis failure after commit must not block forever."""
    with native() as s:
        mirror = s["publisher"].mirror
        s["conn"].execute(f'UPDATE "{s["schema"]}".items SET amount=amount+5')
        original_get = mirror.client.get
        lost = {"once": False}

        def get_lost_once(key):
            if not lost["once"]:
                lost["once"] = True
                return None
            return original_get(key)

        mirror.client.get = get_lost_once
        try:
            with pytest.raises(PostCommitError, match="mirror_publication_unconfirmed"):
                s["worker"].poll()
        finally:
            mirror.client.get = original_get
        doc = s["authority"].view()[0]
        assert doc["status"] == "ready" and doc["reason"] == "", doc["reason"]
        assert doc["generation"] == 2
        if heal == "recover":
            s["worker"].recover()
        # Either path (explicit recover, or the next poll replaying the
        # unacknowledged committed transaction) repopulates Redis and acks.
        catch_up(s)
        assert _confirmed_flush(s) is not None
        s["conn"].execute(f'UPDATE "{s["schema"]}".items SET amount=amount+1')
        catch_up(s)
        assert s["authority"].view()[0]["generation"] >= 3
        assert_oracle(s)


def test_production_transient_slot_competition_does_not_block():
    with native() as s:
        source = s["worker"].source
        original = source.health
        calls = {"n": 0}

        def competing(identity, offset):
            calls["n"] += 1
            if calls["n"] == 1:
                raise ProductionError("source_slot_competing_consumer")
            return original(identity, offset)

        source.health = competing
        s["conn"].execute(f'UPDATE "{s["schema"]}".items SET amount=amount+2')
        with pytest.raises(ProductionError, match="source_slot_competing_consumer"):
            s["worker"].poll()
        assert s["authority"].view()[0]["status"] == "ready"
        catch_up(s)
        assert_oracle(s)


def _confirmed_flush(stack):
    return (
        stack["conn"]
        .execute(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=%s",
            (stack["slot"],),
        )
        .fetchone()[0]
    )


def test_production_native_control_session_killed_after_preflight():
    """The reuse probe succeeds, then PostgreSQL terminates that backend before
    the publication's first statement. The probe cannot close this window, so
    the call must fail without a commit or acknowledgement, and the worker's
    restart path (recover, then poll) must publish the transaction once."""
    with native() as s:
        import psycopg

        authority = s["publisher"].authority  # the worker's persistent session
        before = s["authority"].view()[0]
        slot_before = _confirmed_flush(s)
        s["conn"].execute(f'UPDATE "{s["schema"]}".items SET amount=amount+3')
        armed, killed = [], []

        def arm(point):
            if point == "before_commit":
                armed.append(True)

        probe = authority._alive

        def probe_then_terminate(conn):
            alive = probe(conn)
            if armed and alive:
                armed.clear()
                pid = conn.info.backend_pid
                killed.append(
                    s["conn"]
                    .execute("SELECT pg_terminate_backend(%s, 5000)", (pid,))
                    .fetchone()[0]
                )
            return alive

        s["publisher"].fault = arm
        authority._alive = probe_then_terminate
        with pytest.raises(psycopg.OperationalError):
            s["worker"].poll()
        assert killed == [True]
        after_failure = s["authority"].view()[0]
        assert after_failure["generation"] == before["generation"]
        assert after_failure["manifest"] == before["manifest"]
        assert _confirmed_flush(s) == slot_before  # nothing acknowledged

        s["publisher"].fault = lambda _: None
        s["worker"].recover()
        catch_up(s)
        recovered = s["authority"].view()[0]
        assert recovered["generation"] > before["generation"]
        assert_oracle(s)


@pytest.mark.parametrize("after", ["publish", "publish_and_revoke"])
def test_production_native_publication_races_a_strict_read(after):
    """A strict read views G and pauses before its Redis read; the real worker
    publishes G+1. The retry must re-check everything against G+1."""
    import threading

    with native() as s:
        reader, mirror = s["reader"], s["reader"].mirror
        token = grant(s, 1)
        before = s["authority"].view()[0]["generation"]
        at_redis, published = threading.Event(), threading.Event()
        original, outcomes, result = mirror.get, [], {}

        def paused(manifest):
            if not outcomes:
                outcomes.append(("viewed", manifest["generation"]))
                at_redis.set()
                assert published.wait(60)
            try:
                value = original(manifest)
                outcomes.append(("got", manifest["generation"]))
                return value
            except ProductionError as exc:
                outcomes.append((str(exc), manifest["generation"]))
                raise

        # Only this reader's lookups pause: Publisher writes via mirror.put.
        mirror.get = paused
        thread = threading.Thread(
            target=lambda: result.update(read=reader.read("tenant-1", token))
        )
        thread.start()
        try:
            assert at_redis.wait(30)
            s["conn"].execute(
                f'UPDATE "{s["schema"]}".items SET amount=amount+5 WHERE id=1'
            )
            catch_up(s)
            if after == "publish_and_revoke":
                s["authority"].revoke()
        finally:
            published.set()
            thread.join(60)
            del mirror.get
        assert outcomes[:2] == [("viewed", before), ("mirror_superseded", before)]
        read = result["read"]
        if after == "publish":
            assert read.hit and read.generation > before, read.reason
            assert read.value == {(): Decimal(15)}
        else:
            assert not read.hit and read.reason == "revoked_token"


def test_production_concurrent_control_sessions_and_owner_election():
    with native() as s:

        def view(_):
            return s["source"].authority(s["namespace"]).view()[0]["generation"]

        with ThreadPoolExecutor(max_workers=8) as pool:
            assert list(pool.map(view, range(24))) == [1] * 24
        s["authority"].release(s["publisher"].lease)

        def acquire(index):
            try:
                return (
                    s["source"]
                    .authority(s["namespace"])
                    .acquire(s["identity"], f"contender-{index}")
                )
            except ProductionError as exc:
                assert str(exc) == "owner_already_active"
                return None

        with ThreadPoolExecutor(max_workers=8) as pool:
            winners = [
                lease for lease in pool.map(acquire, range(8)) if lease is not None
            ]
        assert len(winners) == 1 and winners[0].fence > s["publisher"].lease.fence
        with pytest.raises(ProductionError, match="stale_or_expired_owner"):
            s["publisher"].recover()


def _percentile(samples, fraction):
    if not samples:
        return None
    ordered = sorted(samples)
    return ordered[min(len(ordered) - 1, int(fraction * len(ordered)))]


def _distribution_ms(samples):
    return {
        "count": len(samples),
        "p50_ms": _percentile(samples, 0.50),
        "p95_ms": _percentile(samples, 0.95),
        "p99_ms": _percentile(samples, 0.99),
        "max_ms": max(samples) if samples else None,
    }


def _source_activity(conn):
    conn.execute("SELECT pg_stat_clear_snapshot()")
    row = conn.execute(
        "SELECT xact_commit + xact_rollback, sessions FROM pg_stat_database WHERE datname = current_database()"
    ).fetchone()
    return int(row[0]), int(row[1])


HEAD_TEST_POLICY = HeadPolicy(head_ttl_ms=9_000, attest_ttl_ms=9_000)


def bounded(stack, grants=None, policy=HEAD_TEST_POLICY, *, recover=True):
    """Switch the stack's worker to signed heads; return (mirror, reader)."""
    import redis

    if grants is None:
        grants = {stack["subject"]: frozenset(c.digest for c in stack["contexts"])}
    signer = HeadSigner(uuid.uuid4().bytes * 2)
    namespace = stack["namespace"]
    mirror = SignedMirror(
        stack["client"],
        namespace,
        authority=stack["authority"],
        identity=stack["identity"],
        lease=stack["publisher"].lease,
        signer=signer,
        attest=stack["source"].attestation(stack["identity"], grants, stack["catalog"]),
        policy=policy,
    )
    stack["publisher"].mirror = mirror
    if recover:
        stack["publisher"].recover()
        assert mirror.last_withdrawal == ""
    # A separate client, as an application reader host would hold.
    if isinstance(stack["client"], redis.RedisCluster):
        client = redis.RedisCluster(host="127.0.0.1", port=7000, socket_timeout=3)
    else:
        client = redis.Redis.from_url(
            os.environ["SMPL_TEST_REDIS_URL"], socket_timeout=3
        )
    reader = BoundedReader(
        client,
        namespace,
        stack["identity"],
        stack["tokens"],
        HeadVerifier(signer.public_key),
    )
    stack.setdefault("cleanup", []).append(
        lambda: (client.delete(mirror.keys.head), client.close())
    )
    return mirror, reader


@pytest.mark.parametrize("mode", ["strict", "bounded"])
def test_production_read_contention_during_publication(mode):
    """Measure cache reads while the worker publishes, then origin at equal load.

    Correctness is asserted: every hit equals an origin value committed by the
    writer and each reader observes non-decreasing generations. Latency, hit
    rate, lag and source cost are recorded as evidence, not asserted as targets:
    shared runners are too noisy for a latency gate. Performance qualification
    is separate (scripts/qualify_read_contention.py on a controlled host; see
    docs/production_release_gates.md).
    """
    import threading

    import psycopg

    readers = int(os.environ.get("SMPL_CONTENTION_READERS", "8"))
    seconds = float(os.environ.get("SMPL_CONTENTION_SECONDS", "15"))
    write_interval = 0.05
    with native() as s:
        reader = s["reader"] if mode == "strict" else bounded(s)[1]
        table = f'"{s["schema"]}".items'
        token = grant(s, 1, ttl_seconds=300)
        stop = threading.Event()
        commits: list[tuple[int, float]] = []
        worker_errors: list[str] = []

        def write(halt=stop, log=commits):
            with psycopg.connect(s["dsn"], autocommit=True) as conn:
                k = 0
                while not halt.is_set():
                    k += 1
                    conn.execute(f"UPDATE {table} SET amount = amount + 1 WHERE id = 1")
                    log.append((k, time.monotonic()))
                    time.sleep(write_interval)

        def work(halt=stop):
            while not halt.is_set():
                try:
                    if not s["worker"].poll():
                        time.sleep(0.01)
                except ProductionError as exc:
                    worker_errors.append(str(exc))
                    return

        def read(_):
            latencies, reasons, observed = [], {}, []
            last_generation = -1
            while not stop.is_set():
                started = time.monotonic()
                result = reader.read("tenant-1", token)
                finished = time.monotonic()
                latencies.append((finished - started) * 1000)
                key = "hit" if result.hit else result.reason
                reasons[key] = reasons.get(key, 0) + 1
                if result.hit:
                    assert result.generation >= last_generation
                    last_generation = result.generation
                    observed.append((result.value[()], finished))
            return latencies, reasons, observed

        before = _source_activity(s["conn"])
        threads = [threading.Thread(target=write), threading.Thread(target=work)]
        for thread in threads:
            thread.start()
        with ThreadPoolExecutor(max_workers=readers) as pool:
            futures = [pool.submit(read, i) for i in range(readers)]
            time.sleep(seconds)
            stop.set()
            results = [future.result() for future in futures]
        for thread in threads:
            thread.join(timeout=30)
        after = _source_activity(s["conn"])

        latencies = [ms for result in results for ms in result[0]]
        reasons: dict[str, int] = {}
        for result in results:
            for key, count in result[1].items():
                reasons[key] = reasons.get(key, 0) + count
        committed = {Decimal(10 + k): at for k, at in commits}
        first_seen: dict[Decimal, float] = {}
        for result in results:
            for value, at in result[2]:
                # A hit must be a value the origin actually committed.
                assert value == Decimal(10) or value in committed, value
                first_seen[value] = min(at, first_seen.get(value, at))
        visible_lag = [
            (first_seen[value] - at) * 1000
            for value, at in committed.items()
            if value in first_seen
        ]
        reads = len(latencies)
        hits = reasons.get("hit", 0)

        # Origin at equal concurrency AND equal write load: the same writer
        # cadence and the worker keep running while origin SQL is measured.
        # Each origin reader holds one pooled connection.
        origin_stop = threading.Event()
        origin_commits: list[tuple[int, float]] = []
        background = [
            threading.Thread(target=write, args=(origin_stop, origin_commits)),
            threading.Thread(target=work, args=(origin_stop,)),
        ]

        def origin(_):
            samples = []
            with psycopg.connect(s["dsn"], autocommit=True) as conn:
                while not origin_stop.is_set():
                    started = time.monotonic()
                    conn.execute(
                        f"SELECT SUM(amount) FROM {table} WHERE tenant_id = %s", (1,)
                    ).fetchone()
                    samples.append((time.monotonic() - started) * 1000)
            return samples

        origin_before = _source_activity(s["conn"])
        for thread in background:
            thread.start()
        with ThreadPoolExecutor(max_workers=readers) as pool:
            futures = [pool.submit(origin, i) for i in range(readers)]
            time.sleep(seconds)
            origin_stop.set()
            origin_samples = [ms for f in futures for ms in f.result()]
        for thread in background:
            thread.join(timeout=30)
        origin_after = _source_activity(s["conn"])

        evidence = {
            "version": 1,
            "mode": mode,
            "readers": readers,
            "seconds": seconds,
            "write_interval_s": write_interval,
            "cache": {
                "reads": reads,
                "hits": hits,
                "hit_rate": hits / reads if reads else None,
                "reasons": dict(sorted(reasons.items())),
                "latency": _distribution_ms(latencies),
                "source_transactions_per_read": (
                    (after[0] - before[0]) / reads if reads else None
                ),
                "source_sessions_per_read": (
                    (after[1] - before[1]) / reads if reads else None
                ),
                "commits": len(commits),
                "commits_seen_by_a_hit": len(visible_lag),
                # Coalescing skips intermediate states on purpose, so
                # commit_to_visible covers only the commits a hit observed.
                "fraction_of_commits_observed": (
                    len(visible_lag) / len(commits) if commits else None
                ),
                "commit_to_visible": _distribution_ms(visible_lag),
                "worker_errors": worker_errors,
            },
            "origin": {
                "reads": len(origin_samples),
                "latency": _distribution_ms(origin_samples),
                "source_transactions_per_read": (
                    (origin_after[0] - origin_before[0]) / len(origin_samples)
                    if origin_samples
                    else None
                ),
            },
        }
        directory = Path(".review-results/production-native")
        directory.mkdir(parents=True, exist_ok=True)
        (directory / f"read-contention-{mode}.json").write_text(
            json.dumps(evidence, indent=2), encoding="utf-8"
        )
        print(json.dumps(evidence, indent=2))
        assert reads > 0 and origin_samples
        catch_up(s)
        assert_oracle(s)


def test_production_continuous_writes_keep_bounded_reads_fresh_past_max_lag():
    """RD-3: freshness must advance on publication, not only on idle polls.

    The idle path (advance_idle + caught_up heartbeat) is disabled, which is
    what a source with a commit in every poll looks like. Writes run at
    4 tx/s for 35 s, beyond ``max_lag_ms`` (30 s); bounded reads in the last
    5 s must still hit. Before the fix, ``updated`` froze at the last idle
    heartbeat and every read after 30 s missed with ``source_lag_limit``.
    """
    import threading

    import psycopg

    seconds, window, interval = 35.0, 5.0, 0.25
    with native() as s:
        _, reader = bounded(s)
        worker, publisher = s["worker"], s["publisher"]
        worker.catalog.advance_idle = lambda *a, **k: None
        publisher.authority.caught_up = lambda *a, **k: None
        table = f'"{s["schema"]}".items'
        token = grant(s, 1, ttl_seconds=300)
        stop = threading.Event()
        errors: list[str] = []

        def write():
            with psycopg.connect(s["dsn"], autocommit=True) as conn:
                while not stop.is_set():
                    conn.execute(f"UPDATE {table} SET amount = amount + 1 WHERE id = 1")
                    time.sleep(interval)

        def work():
            while not stop.is_set():
                try:
                    if not worker.poll():
                        time.sleep(0.01)
                except ProductionError as exc:
                    errors.append(str(exc))
                    return

        threads = [threading.Thread(target=write), threading.Thread(target=work)]
        started = time.monotonic()
        for thread in threads:
            thread.start()
        late: dict[str, int] = {}
        try:
            while (elapsed := time.monotonic() - started) < seconds:
                result = reader.read("tenant-1", token)
                if elapsed >= seconds - window:
                    key = "hit" if result.hit else result.reason
                    late[key] = late.get(key, 0) + 1
                time.sleep(0.005)
        finally:
            stop.set()
            for thread in threads:
                thread.join(timeout=30)
        reads = sum(late.values())
        rate = late.get("hit", 0) / reads if reads else 0.0
        _record_bound(
            "continuous-writes-freshness",
            {"window_s": [seconds - window, seconds], "reasons": late, "rate": rate},
        )
        assert not errors, errors
        assert reads > 100 and rate > 0.95, late
        catch_up(s)
        assert_oracle(s)


def test_production_coalesced_peek_decodes_a_bounded_wal_window():
    """Review P1-3: one poll decodes at most max_bytes of WAL past the offset."""
    limits = Limits(max_bytes=128 * 1024)
    with native(limits=limits) as s:
        table = f'"{s["schema"]}".items'
        for _ in range(3000):  # several max_bytes windows of WAL
            s["conn"].execute(f"UPDATE {table} SET amount = amount + 1 WHERE id = 1")
        source = s["worker"].source
        # A large coalesce cap, so the WAL window (not the count) binds; the
        # oversized generations it yields also exercise prefix publication.
        s["worker"].max_coalesce = 1024
        uptos: list[tuple[int, int]] = []
        original = source._peek_rows

        def recorded(conn, upto, count, origin):
            uptos.append((upto, count))
            return original(conn, upto, count, origin)

        source._peek_rows = recorded
        steps, windowed = [], 0
        for _ in range(400):
            before = s["authority"].view()[0]["manifest"]["offset"]
            uptos.clear()
            if not s["worker"].poll():
                break
            after = s["authority"].view()[0]["manifest"]["offset"]
            steps.append(after - before)
            coalesced = [upto for upto, count in uptos if count > 1]
            assert coalesced and coalesced[0] <= before + limits.max_bytes
            windowed += coalesced[0] == before + limits.max_bytes
            assert after <= before + limits.max_bytes or uptos[-1][1] == 1
        assert len(steps) > 1, steps  # the backlog took several bounded polls
        assert windowed, "the WAL window never bounded a peek"
        catch_up(s)
        assert_oracle(s)


def test_production_worker_phase_profile_under_backlog():
    """Attribute worker time per phase while draining a committed backlog.

    Evidence only: inclusive wall time and call counts per instrumented
    method, connections opened, and slot restart_lsn movement. Correctness is
    asserted against origin SQL after the drain.
    """
    import psycopg

    backlog = int(os.environ.get("SMPL_PROFILE_BACKLOG", "200"))
    with native() as s:
        table = f'"{s["schema"]}".items'
        for _ in range(backlog):
            s["conn"].execute(f"UPDATE {table} SET amount = amount + 1 WHERE id = 1")
        timings: dict[str, list[float]] = {}

        def timed(owner, name, label):
            original = getattr(owner, name)

            def wrapper(*args, **kwargs):
                started = time.perf_counter()
                try:
                    return original(*args, **kwargs)
                finally:
                    timings.setdefault(label, []).append(
                        (time.perf_counter() - started) * 1000
                    )

            setattr(owner, name, wrapper)

        # Instrument the objects the worker actually uses.
        source, authority = s["worker"].source, s["publisher"].authority
        publisher, catalog = s["publisher"], s["catalog"]
        for owner, name, label in (
            (source, "peek_many", "source.peek_many"),
            (source, "health", "source.health"),
            (source, "assert_identity", "source.assert_identity"),
            (source, "acknowledge", "source.acknowledge"),
            (authority, "view", "authority.view"),
            (authority, "publish", "authority.publish"),
            (catalog, "apply_many", "catalog.apply_many"),
            (publisher.mirror, "put", "mirror.put"),
        ):
            timed(owner, name, label)
        # Count committed transactions actually published, not polls: one
        # coalesced poll can publish up to max_coalesce transactions.
        applied = {"transactions": 0, "generations": 0}
        counted_apply_many = catalog.apply_many

        def counting_apply_many(publisher, transactions, *args, **kwargs):
            receipt = counted_apply_many(publisher, transactions, *args, **kwargs)
            if not receipt.get("duplicate"):
                applied["generations"] += 1
                applied["transactions"] += sum(
                    1 for _, offset in transactions if offset <= receipt["offset"]
                )
            return receipt

        catalog.apply_many = counting_apply_many
        connections = {"count": 0}
        original_connect = psycopg.connect

        def counting_connect(*args, **kwargs):
            connections["count"] += 1
            return original_connect(*args, **kwargs)

        # The authority's factory calls source.connect at call time, so this
        # counts control-row and source connections alike.
        source.connect = counting_connect

        def restart_lsn():
            return (
                s["conn"]
                .execute(
                    "SELECT restart_lsn::text, confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=%s",
                    (s["slot"],),
                )
                .fetchone()
            )

        slot_before = restart_lsn()
        started = time.monotonic()
        published = 0
        while time.monotonic() - started < 120:
            if not s["worker"].poll():
                break
            published += 1
        drain_s = time.monotonic() - started
        slot_after = restart_lsn()
        evidence = {
            "version": 1,
            "backlog_commits": backlog,
            "polls_with_work": published,
            "generations_published": applied["generations"],
            "transactions_published": applied["transactions"],
            "drain_s": drain_s,
            "transactions_per_s": (
                applied["transactions"] / drain_s if drain_s else None
            ),
            "generations_per_s": applied["generations"] / drain_s if drain_s else None,
            "connections_opened": connections["count"],
            "connections_per_transaction": (
                connections["count"] / applied["transactions"]
                if applied["transactions"]
                else None
            ),
            "slot_before": list(slot_before),
            "slot_after": list(slot_after),
            "phases_inclusive_ms": {
                label: {
                    "calls": len(samples),
                    "total_ms": sum(samples),
                    "mean_ms": sum(samples) / len(samples),
                    "p99_ms": _percentile(samples, 0.99),
                }
                for label, samples in sorted(timings.items())
            },
        }
        directory = Path(".review-results/production-native")
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "worker-phase-profile.json").write_text(
            json.dumps(evidence, indent=2), encoding="utf-8"
        )
        print(json.dumps(evidence, indent=2))
        assert published > 0
        catch_up(s)
        assert_oracle(s)


def _record_bound(name, evidence):
    directory = Path(".review-results/production-native")
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"bounded-{name}.json").write_text(
        json.dumps(evidence, indent=2), encoding="utf-8"
    )


@pytest.mark.parametrize("kind", ["direct", "inherited"])
def test_production_bounded_revocation_within_bound(kind):
    """No bounded hit survives longer than head_ttl + attest_ttl after REVOKE."""
    with native() as s:
        conn, schema = s["conn"], s["schema"]
        suffix = uuid.uuid4().hex[:10]
        role, group = f"smpl_role_{suffix}", f"smpl_group_{suffix}"
        holder = group if kind == "inherited" else role
        try:
            conn.execute(f'CREATE ROLE "{role}" INHERIT')
            if kind == "inherited":
                conn.execute(f'CREATE ROLE "{group}"')
                conn.execute(f'GRANT "{group}" TO "{role}"')
            conn.execute(f'GRANT USAGE ON SCHEMA "{schema}" TO "{holder}"')
            conn.execute(f'GRANT SELECT ON "{schema}".items TO "{holder}"')
            _, reader = bounded(s, grants={role: frozenset({s["contexts"][0].digest})})
            token = grant(s, 1, subject=role, ttl_seconds=300)
            first = reader.read("tenant-1", token)
            assert first.hit, first.reason
            assert first.value == {(): Decimal(10)}
            if kind == "inherited":
                conn.execute(f'REVOKE "{group}" FROM "{role}"')
            else:
                conn.execute(f'REVOKE SELECT ON "{schema}".items FROM "{role}"')
            revoked = time.monotonic()
            bound = (
                HEAD_TEST_POLICY.head_ttl_ms + HEAD_TEST_POLICY.attest_ttl_ms
            ) / 1000
            result = first
            while time.monotonic() - revoked <= bound + 2:
                s["worker"].poll()
                result = reader.read("tenant-1", token)
                if not result.hit:
                    break
                time.sleep(0.1)
            elapsed = time.monotonic() - revoked
            _record_bound(
                f"revocation-{kind}",
                {"elapsed_s": elapsed, "bound_s": bound, "reason": result.reason},
            )
            assert not result.hit, "revoked role still served after the bound"
            assert elapsed <= bound, elapsed
            assert result.reason in (
                "authorization_not_attested",
                "attestation_expired",
                "head_expired",
                "head_miss",
            ), result.reason
        finally:
            conn.execute(f'DROP OWNED BY "{role}"')
            conn.execute(f'DROP ROLE "{role}"')
            if kind == "inherited":
                conn.execute(f'DROP OWNED BY "{group}"')
                conn.execute(f'DROP ROLE "{group}"')


def test_production_bounded_bootstrap_signs_its_own_head():
    """RD-2A: bootstrap through SignedMirror must not refuse its own slot."""
    with native(bootstrap=False) as s:
        mirror, reader = bounded(s, recover=False)
        s["worker"].bootstrap()
        assert mirror.last_withdrawal == "", mirror.last_withdrawal
        result = reader.read("tenant-1", grant(s, 1, ttl_seconds=300))
        assert result.hit, result.reason
        assert result.value == {(): Decimal(10)} and result.generation == 1


@pytest.mark.parametrize("operation", ["truncate", "schema_change"])
def test_production_bounded_block_withdraws_head_at_once(operation):
    """RD-2B: a durable block stops bounded hits now, not head_ttl_ms later."""
    with native() as s:
        mirror, reader = bounded(s)
        token = grant(s, 1, ttl_seconds=300)
        assert reader.read("tenant-1", token).hit
        table = f'"{s["schema"]}".items'
        if operation == "truncate":
            s["conn"].execute(f"TRUNCATE {table}")
        else:
            s["conn"].execute(f"ALTER TABLE {table} ADD COLUMN extra INTEGER")
        with pytest.raises(ProductionError):
            s["worker"].poll()
        assert s["authority"].view()[0]["status"] == "blocked"
        result = reader.read("tenant-1", token)
        assert not result.hit and result.reason == "head_miss", result.reason
        assert s["client"].get(mirror.prefix + "current") is None


def test_production_bounded_worker_failure_stops_hits():
    with native() as s:
        _, reader = bounded(s)
        token = grant(s, 1, ttl_seconds=300)
        assert reader.read("tenant-1", token).hit
        stopped = time.monotonic()  # the worker is never polled again
        limit = HEAD_TEST_POLICY.head_ttl_ms / 1000
        result = reader.read("tenant-1", token)
        last_hit = time.monotonic()
        while result.hit and time.monotonic() - stopped <= limit + 2:
            time.sleep(0.05)
            result = reader.read("tenant-1", token)
            if result.hit:
                last_hit = time.monotonic()
        # The invariant concerns when hits stop, so measure the last hit's
        # completion, not when this polling loop noticed the first miss.
        served_for = last_hit - stopped
        _record_bound(
            "worker-failure",
            {
                "last_hit_after_stop_s": served_for,
                "first_miss_after_stop_s": time.monotonic() - stopped,
                "bound_s": limit,
                "reason": result.reason,
            },
        )
        assert not result.hit and result.reason == "head_expired", result.reason
        assert served_for <= limit, served_for


def test_production_bounded_reads_follow_publication_on_redis_cluster():
    with native(cluster=True) as s:
        _, reader = bounded(s)
        s["conn"].execute(f'UPDATE "{s["schema"]}".items SET amount = amount + 5')
        catch_up(s)
        for tenant in (1, 2):
            expected = (
                s["conn"]
                .execute(
                    f'SELECT SUM(amount) FROM "{s["schema"]}".items WHERE tenant_id=%s',
                    (tenant,),
                )
                .fetchone()[0]
            )
            result = reader.read(f"tenant-{tenant}", grant(s, tenant))
            assert result.hit, result.reason
            assert result.value == {(): expected}
        assert reader.read("tenant-2", grant(s, 1)).reason == "context_miss"


@pytest.mark.parametrize(
    "point",
    ["before_commit", "after_commit", "after_mirror", "before_ack", "after_ack"],
)
def test_production_native_worker_process_death(point):
    with native() as s:
        before = s["authority"].view()[0]["generation"]
        s["authority"].release(s["publisher"].lease)
        s["conn"].execute(
            f'UPDATE "{s["schema"]}".items SET amount=amount+17,tenant_id=3-tenant_id'
        )
        config = {
            "sql": f"SELECT SUM(amount) FROM {s['schema']}.items WHERE tenant_id = current_setting('app.tenant_id')::int",
            "dsn": s["dsn"],
            "slot": s["slot"],
            "namespace": s["namespace"],
            "identity": asdict(s["identity"]),
            "point": point,
            "redis_url": os.environ["SMPL_TEST_REDIS_URL"],
        }
        killed = subprocess.run(
            [sys.executable, "scripts/check_production_worker_crash.py"],
            input=json.dumps(config),
            text=True,
            encoding="utf-8",
            capture_output=True,
            timeout=20,
        )
        assert killed.returncode == 72, killed.stderr
        assert s["authority"].view()[0]["generation"] == before + (
            point != "before_commit"
        )
        deadline = time.monotonic() + 10
        while True:
            try:
                lease = s["authority"].acquire(
                    s["identity"], "post-crash-owner", 300_000
                )
                break
            except ProductionError:
                assert time.monotonic() < deadline
                time.sleep(0.1)
        publisher = Publisher(
            s["authority"], s["identity"], lease, s["publisher"].mirror
        )
        s["worker"] = PostgresWorker(s["source"], s["catalog"], publisher)
        s["worker"].recover()
        catch_up(s)
        assert_oracle(s)


def test_production_native_authorization_revocation():
    with native() as s:
        role = "smpl_role_" + uuid.uuid4().hex[:10]
        conn = s["conn"]
        try:
            conn.execute(f'CREATE ROLE "{role}"')
            conn.execute(f'GRANT USAGE ON SCHEMA "{s["schema"]}" TO "{role}"')
            conn.execute(f'GRANT SELECT ON "{s["schema"]}".items TO "{role}"')
            authorize = s["source"].authorizer(
                s["identity"],
                {role: frozenset({s["contexts"][0].digest})},
                s["authority"],
                s["catalog"],
            )
            reader = Reader(
                s["authority"],
                s["identity"],
                s["tokens"],
                s["publisher"].mirror,
                authorize,
            )
            token = grant(s, subject=role)
            assert reader.read("tenant-1", token).hit
            assert not reader.read("tenant-2", token).hit
            conn.execute(f'REVOKE USAGE ON SCHEMA "{s["schema"]}" FROM "{role}"')
            assert not reader.read("tenant-1", token).hit
            conn.execute(f'GRANT USAGE ON SCHEMA "{s["schema"]}" TO "{role}"')
            assert reader.read("tenant-1", token).hit
            conn.execute(f'REVOKE SELECT ON "{s["schema"]}".items FROM "{role}"')
            assert not reader.read("tenant-1", token).hit
            s["authority"].revoke()
            conn.execute(f'GRANT SELECT ON "{s["schema"]}".items TO "{role}"')
            assert not reader.read("tenant-1", token).hit
        finally:
            conn.execute(f'DROP OWNED BY "{role}"')
            conn.execute(f'DROP ROLE "{role}"')


def test_production_native_retention_gap_and_backpressure():
    with native(limits=replace(Limits(), max_events=3)) as s:
        before = s["authority"].view()[0]["manifest"]
        s["conn"].execute(
            f'INSERT INTO "{s["schema"]}".items SELECT i,1,i FROM generate_series(3,10) i'
        )
        with pytest.raises(ProductionError, match="transaction_event_limit"):
            s["worker"].poll()
        assert s["authority"].view()[0]["manifest"] == before
        assert not s["reader"].read("tenant-1", grant(s)).hit
    with native() as s:
        s["conn"].execute("SELECT pg_drop_replication_slot(%s)", (s["slot"],))
        assert not s["reader"].read("tenant-1", grant(s)).hit
        with pytest.raises(ProductionError, match="source_slot_lost"):
            s["worker"].poll()
        assert not s["reader"].read("tenant-1", grant(s)).hit


def test_production_native_exported_snapshot_alignment_and_fencing():
    with native() as s:
        source = PostgresSource(
            s["dsn"], s["slot"] + "_aligned", s["catalog"].relations
        )
        identity = replace(s["identity"], stream=source.slot)
        namespace = s["namespace"] + "-aligned"
        authority = source.authority(namespace)
        lease = authority.acquire(identity, "aligned-owner", 300_000)
        mirror = RedisMirror(s["client"], namespace)
        publisher = Publisher(authority, identity, lease, mirror)
        try:
            with source.snapshot(identity) as (tables, offset):
                # This commit occurs AFTER the exported snapshot. Reconstruction
                # must exclude it and subsequent native replay include it once.
                s["conn"].execute(f'UPDATE "{s["schema"]}".items SET amount=amount+33')
                s["catalog"].bootstrap(publisher, tables, offset, lambda _: None)
                assert authority.view()[0]["manifest"]["outputs"]["tenant-1"][
                    "value"
                ] == {(): Decimal(10)}
            source.acknowledge(authority, identity, offset)
            second = source.authority(namespace)
            with pytest.raises(ProductionError, match="owner_already_active"):
                second.acquire(identity, "competitor")
            worker = PostgresWorker(source, s["catalog"], publisher)
            for _ in range(20):
                if not worker.poll():
                    break
            assert authority.view()[0]["manifest"]["outputs"]["tenant-1"]["value"] == {
                (): Decimal(43)
            }
            authority.release(lease)
            newer = second.acquire(identity, "competitor", 300_000)
            with pytest.raises(ProductionError, match="stale_or_expired_owner"):
                publisher.recover()
            assert newer.fence > lease.fence
        finally:
            if (
                s["conn"]
                .execute(
                    "SELECT 1 FROM pg_replication_slots WHERE slot_name=%s",
                    (source.slot,),
                )
                .fetchone()
            ):
                s["conn"].execute("SELECT pg_drop_replication_slot(%s)", (source.slot,))
            s["conn"].execute(
                "DELETE FROM smplcache_control WHERE namespace=%s", (namespace,)
            )
            s["client"].delete(mirror.prefix + "current")


def test_production_native_external_slot_advance_gates_reads():
    with native() as s:
        s["conn"].execute(f'UPDATE "{s["schema"]}".items SET amount=amount+73')
        s["conn"].execute(
            "SELECT pg_replication_slot_advance(%s, pg_current_wal_lsn())", (s["slot"],)
        )
        assert not s["reader"].read("tenant-1", grant(s)).hit
        with pytest.raises(ProductionError, match="source_offset_gap"):
            s["worker"].poll()
        assert s["authority"].view()[0]["status"] == "blocked"


def test_production_native_idle_wal_advances_without_losing_open_transaction():
    import psycopg
    from smplcache.debezium import parse_postgres_lsn

    with native(limits=replace(Limits(), max_lag_ms=3000)) as s:
        initial = s["authority"].view()[0]["manifest"]
        with psycopg.connect(s["dsn"]) as pending:
            pending.execute(f'UPDATE "{s["schema"]}".items SET amount=amount+29')
            # The row transaction is still uncommitted. Only control WAL and
            # earlier eligible commits may be acknowledged by these idle peeks.
            for _ in range(2):
                before = s["authority"].view()[0]["manifest"]["offset"]
                time.sleep(1.05)
                s["authority"].renew(s["publisher"].lease)
                assert not s["worker"].poll()
                current = s["authority"].view()[0]["manifest"]
                assert current["offset"] > before
                assert current["outputs"] == initial["outputs"]
                confirmed = (
                    s["conn"]
                    .execute(
                        "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=%s",
                        (s["slot"],),
                    )
                    .fetchone()[0]
                )
                assert parse_postgres_lsn(confirmed) == current["offset"]
            pending.commit()
        catch_up(s)
        assert_oracle(s)
        assert s["authority"].view()[0]["manifest"]["outputs"]["tenant-1"]["value"] == {
            (): Decimal(39)
        }


def test_production_native_non_utf8_binary_order_is_refused():
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import make_conninfo

    if os.environ.get("REQUIRE_PRODUCTION_NATIVE") != "1":
        pytest.skip("Explicit production native services are not enabled")
    dsn = os.environ["SMPL_TEST_PG_DSN"]
    database = "smpl_encoding_" + uuid.uuid4().hex[:12]
    with psycopg.connect(dsn, autocommit=True) as admin:
        admin.execute(
            sql.SQL(
                "CREATE DATABASE {} TEMPLATE template0 ENCODING 'EUC_JP' LC_COLLATE 'C' LC_CTYPE 'C'"
            ).format(sql.Identifier(database))
        )
        try:
            foreign = make_conninfo(dsn, dbname=database)
            with psycopg.connect(foreign, autocommit=True) as conn:
                assert "α" < "あ"
                assert not conn.execute(
                    'SELECT %s::text COLLATE "C" < %s::text', ("α", "あ")
                ).fetchone()[0]
            with pytest.raises(ProductionError, match="utf8_source_required"):
                PostgresSource(foreign, "unused", {"public.items"}).inspect()
        finally:
            admin.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(database)))


def test_production_native_builtin_collation_identity_required():
    with native() as s:
        s["conn"].execute(
            f'CREATE COLLATION "{s["schema"]}"."C" (provider=icu, locale=\'und-u-ks-level2\', deterministic=false)'
        )
        assert (
            s["conn"]
            .execute(f'SELECT \'a\' COLLATE "{s["schema"]}"."C" = \'A\'')
            .fetchone()[0]
        )
        s["conn"].execute(
            f'ALTER TABLE "{s["schema"]}".items ADD COLUMN label TEXT COLLATE "{s["schema"]}"."C"'
        )
        with pytest.raises(ProductionError, match="source_collation_unverified"):
            s["source"].inspect()
        assert not s["reader"].read("tenant-1", grant(s)).hit
        s["conn"].execute(
            f'ALTER TABLE "{s["schema"]}".items ALTER COLUMN label TYPE TEXT COLLATE pg_catalog."C"'
        )
        # The actual built-in binary collation remains admitted.
        s["source"].inspect()


def test_production_native_avg_origin_required():
    from decimal import localcontext

    with native() as s:
        origin = (
            s["conn"]
            .execute("SELECT AVG(n) FROM (VALUES(1::numeric),(0),(0)) x(n)")
            .fetchone()[0]
        )
        with localcontext() as context:
            context.prec = 28
            assert origin != Decimal(1) / Decimal(3)
        parsed = parse_sql(f'SELECT AVG(amount) FROM {s["schema"]}.items')
        assert parsed.is_supported
        with pytest.raises(
            ProductionError, match="postgres_avg_rounding_profile_unverified"
        ):
            Binding("average", parsed.shape, s["contexts"][0])


@pytest.mark.parametrize("literal", ["1e-20000", "1e131072"])
def test_production_native_out_of_range_query_literal_refused(literal):
    import psycopg

    with native() as s:
        sql = f'SELECT COUNT(*) FROM {s["schema"]}.items WHERE amount > {literal}'
        s["conn"].execute(f'DELETE FROM "{s["schema"]}".items')
        with pytest.raises(psycopg.errors.NumericValueOutOfRange):
            s["conn"].execute(sql)
        parsed = parse_sql(sql)
        assert parsed.is_supported
        with pytest.raises(ProductionError, match="postgres_numeric_range_exceeded"):
            Binding("out", parsed.shape, s["contexts"][0])


def test_production_native_numeric_sum_overflow_refuses_without_ack():
    import psycopg

    with native() as s:
        before = s["authority"].view()[0]["manifest"]
        s["conn"].execute(
            f'UPDATE "{s["schema"]}".items SET tenant_id=1, amount=(\'9\' || repeat(\'0\',131071) || \'.1\')::numeric'
        )
        with pytest.raises(psycopg.errors.NumericValueOutOfRange):
            s["conn"].execute(f'SELECT SUM(amount) FROM "{s["schema"]}".items')
        confirmed_before = (
            s["conn"]
            .execute(
                "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=%s",
                (s["slot"],),
            )
            .fetchone()[0]
        )
        with pytest.raises(ProductionError, match="postgres_numeric_range_exceeded"):
            s["worker"].poll()
        assert s["authority"].view()[0]["manifest"] == before
        assert (
            s["conn"]
            .execute(
                "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=%s",
                (s["slot"],),
            )
            .fetchone()[0]
            == confirmed_before
        )
        assert not s["reader"].read("tenant-1", grant(s)).hit


def test_production_redis_cluster_failover_and_stale_copy():
    import redis

    with native(cluster=True) as s:
        assert_oracle(s)
        mirror = s["publisher"].mirror
        old = s["authority"].view()[0]["manifest"]
        s["conn"].execute(f'UPDATE "{s["schema"]}".items SET amount=amount+99')
        catch_up(s)
        current = s["authority"].view()[0]["manifest"]
        key = mirror.key(current)
        port = None
        control = redis.Redis(host="127.0.0.1", port=7000, socket_timeout=3)
        slot = control.execute_command("CLUSTER", "KEYSLOT", key)
        for record in control.execute_command("CLUSTER", "SLOTS"):
            if record[0] <= slot <= record[1]:
                assert len(record) > 3, "required cluster replica missing"
                port = record[3][1]
                break
        assert port is not None
        replica = redis.Redis(host="127.0.0.1", port=port, socket_timeout=3)
        replica.execute_command("CLUSTER", "FAILOVER")
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            try:
                if replica.execute_command("ROLE")[0] != b"master":
                    time.sleep(0.1)
                    continue
                owners = control.execute_command("CLUSTER", "SLOTS")
                if not any(
                    record[0] <= slot <= record[1] and record[2][1] == port
                    for record in owners
                ):
                    time.sleep(0.1)
                    continue
                s["publisher"].recover()
                if s["reader"].read("tenant-1", grant(s)).hit:
                    break
            except Exception:
                pass
            time.sleep(0.1)
        else:
            pytest.fail("Redis Cluster did not recover within 20 seconds")
        s["client"].set(key, encode(old))
        assert not s["reader"].read("tenant-1", grant(s)).hit
        s["publisher"].recover()
        assert_oracle(s)
        with redis.RedisCluster(
            host="127.0.0.1", port=7000, socket_timeout=3
        ) as topology:
            # KEYS defaults to a single node. Check the logical key union across
            # primaries and replicas after a confirmed promotion instead.
            assert set(
                topology.keys(
                    mirror.prefix + "*", target_nodes=redis.RedisCluster.ALL_NODES
                )
            ) == {key.encode()}
        control.close()
        replica.close()


def test_production_source_process_restart():
    if os.environ.get("SMPL_PRODUCTION_DISRUPTIVE") != "1":
        pytest.fail("Dedicated disposable PostgreSQL restart gate was not enabled")
    with native() as s:
        container = os.environ["SMPL_PRODUCTION_PG_CONTAINER"]
        assert container and container.isalnum()
        checked = subprocess.run(
            ["docker", "inspect", "--format", "{{.Config.Image}}", container],
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
        )
        assert checked.stdout.strip() == "postgres:16"
        before = s["authority"].view()[0]["generation"]
        s["conn"].close()
        subprocess.run(
            ["docker", "restart", container],
            capture_output=True,
            check=True,
            timeout=30,
        )
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                s["source"].assert_identity(s["identity"])
                break
            except Exception:
                time.sleep(0.2)
        else:
            pytest.fail("PostgreSQL did not recover within 30 seconds")
        import psycopg

        s["conn"] = psycopg.connect(s["dsn"], autocommit=True)
        s["worker"].recover()
        assert s["authority"].view()[0]["generation"] == before
        s["conn"].execute(f'UPDATE "{s["schema"]}".items SET amount=amount+2')
        catch_up(s)
        assert_oracle(s)
        s["conn"].close()


def test_production_bounded_nonroot_worker_container():
    with native(cluster=True) as s:
        config = {
            "namespace": s["namespace"],
            "source_id": "pg",
            "slot": s["slot"],
            "policy_version": "native-grants-v1",
            "postgres_dsn_env": "SMPL_TEST_PG_DSN",
            "redis_url_env": "SMPL_TEST_CLUSTER_URL",
            "redis_cluster": True,
            "bindings": [
                {
                    "key": f"tenant-{tenant}",
                    "sql": f"SELECT SUM(amount) FROM {s['schema']}.items WHERE tenant_id = current_setting('app.tenant_id')::int",
                    "context": {"app.tenant_id": tenant},
                }
                for tenant in (1, 2)
            ],
            "limits": {},
        }
        path = (
            Path(".review-results/production-native") / f"{s['namespace']}-worker.json"
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(config), encoding="utf-8")
        path.chmod(0o644)
        name = "smpl-worker-" + uuid.uuid4().hex[:10]
        env = {**os.environ, "SMPL_TEST_CLUSTER_URL": "redis://127.0.0.1:7000/0"}
        s["authority"].release(s["publisher"].lease)
        worker = subprocess.Popen(
            [
                "docker",
                "run",
                "--name",
                name,
                "--network",
                "host",
                "--memory",
                "512m",
                "--cpus",
                "1",
                "-e",
                "SMPL_TEST_PG_DSN",
                "-e",
                "SMPL_TEST_CLUSTER_URL",
                "-v",
                f"{path.resolve()}:/etc/smplcache.json:ro",
                "smplcache-production:ci",
                "run",
                "--config",
                "/etc/smplcache.json",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
            text=True,
        )
        try:
            s["conn"].execute(f'UPDATE "{s["schema"]}".items SET amount=amount+51')
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if worker.poll() is not None:
                    stdout, stderr = worker.communicate(timeout=5)
                    pytest.fail(f"production container exited: {stdout} {stderr}")
                try:
                    assert_oracle(s)
                    break
                except AssertionError:
                    time.sleep(0.2)
            else:
                pytest.fail("bounded production worker did not catch up in 30 seconds")
            configured = subprocess.run(
                [
                    "docker",
                    "inspect",
                    "--format",
                    "{{.HostConfig.Memory}} {{.State.OOMKilled}}",
                    name,
                ],
                capture_output=True,
                text=True,
                check=True,
                timeout=10,
            )
            assert configured.stdout.strip() == "536870912 false"
            measured = subprocess.run(
                ["docker", "stats", "--no-stream", "--format", "{{json .}}", name],
                capture_output=True,
                text=True,
                check=True,
                timeout=10,
            )
            (path.parent / f"{s['namespace']}-memory.json").write_text(
                measured.stdout, encoding="utf-8"
            )
        finally:
            subprocess.run(
                ["docker", "stop", "--time", "10", name],
                capture_output=True,
                timeout=20,
            )
            worker.communicate(timeout=15)
            subprocess.run(
                ["docker", "rm", name], capture_output=True, check=True, timeout=10
            )


@pytest.mark.parametrize(
    ("literal", "expected_ms"),
    [
        ("1969-12-31 23:59:58.9995+00", -1001),
        ("1969-12-31 23:59:59+00", -1000),
        ("1969-12-31 23:59:59.9995+00", -1),
        ("1970-01-01 00:00:00+00", 0),
        ("1970-01-01 00:00:00.0005+00", 0),
        ("1970-01-01 00:00:00.001+00", 1),
        ("2026-11-11 02:40:59.9995+00", 1794364859999),
    ],
)
def test_production_native_authority_clock_is_floor_bigint(literal, expected_ms):
    import psycopg

    if os.environ.get("REQUIRE_PRODUCTION_NATIVE") != "1":
        pytest.skip("Explicit production native services are not enabled")
    with psycopg.connect(os.environ["SMPL_TEST_PG_DSN"], autocommit=True) as conn:
        value, kind = conn.execute(
            f"SELECT {_postgres_epoch_ms_sql('%s::timestamptz')}, "
            f"pg_typeof({_postgres_epoch_ms_sql('%s::timestamptz')})::text",
            (literal, literal),
        ).fetchone()
        now = conn.execute(f"SELECT {POSTGRES_NOW_MS_SQL}").fetchone()[0]
    assert type(value) is int and value == expected_ms and kind == "bigint"
    assert type(now) is int


_BACKEND_SQL = (
    "SELECT pid, (extract(epoch FROM backend_start) * 1000000)::bigint, usesysid::bigint"
    " FROM pg_stat_activity WHERE pid = pg_backend_pid()"
)


def _role(stack, attributes=""):
    """A fresh login role and a DSN for it."""
    import psycopg

    name = "smpl_role_" + uuid.uuid4().hex[:10]
    stack["conn"].execute(f"CREATE ROLE \"{name}\" LOGIN {attributes} PASSWORD 'x'")
    info = psycopg.conninfo.conninfo_to_dict(stack["dsn"])
    info.update(user=name, password="x")
    return name, psycopg.conninfo.make_conninfo(**info)


def _claim(stack):
    """The recorded holder and its lock key, as any role can observe the key."""
    from smplcache.production_postgres import owner_lock_key

    stack["worker"].source.inspect()  # opens (and claims) the worker session
    holder = stack["authority"].view()[0]["holder"]
    key = owner_lock_key(stack["slot"], holder["nonce"])
    row = (
        stack["conn"]
        .execute(
            "SELECT pid, objsubid FROM pg_locks WHERE locktype='advisory' AND granted"
            " AND classid=%s::oid AND objid=%s::oid",
            key,
        )
        .fetchall()
    )
    # Held by the recorded backend, in the two-int key space (objsubid 2)
    # that a bigint control lock can never equal.
    assert row == [(holder["pid"], 2)]
    return holder, key


def _hold_slot(stack, application_name, *, dsn=None, lock=None):
    """A walsender that streams the slot (without acknowledging) under a name.

    With ``lock``, it first tries that two-int advisory lock on its own session
    and reports whether it got it as ``holder.locked``.
    """
    import psycopg
    from psycopg import ClientCursor

    holder = psycopg.connect(
        dsn or stack["dsn"],
        autocommit=True,
        replication="database",
        application_name=application_name,
        cursor_factory=ClientCursor,
    )
    holder.locked = None
    if lock is not None:
        holder.locked = holder.execute(
            "SELECT pg_try_advisory_lock(%s, %s)", lock
        ).fetchone()[0]
    pid, started_us, role = holder.execute(_BACKEND_SQL).fetchone()
    holder.backend = {"pid": int(pid), "started_us": int(started_us), "role": int(role)}
    holder.execute(f'START_REPLICATION SLOT {stack["slot"]} LOGICAL 0/0')
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        row = (
            stack["conn"]
            .execute(
                "SELECT active FROM pg_replication_slots WHERE slot_name=%s",
                (stack["slot"],),
            )
            .fetchone()
        )
        if row and row[0]:
            return holder
        time.sleep(0.05)
    holder.close()
    pytest.fail("the slot never became active")


def test_production_native_lease_owner_backend_is_not_a_competing_consumer():
    from smplcache.production_postgres import owner_lock_key

    with native() as s:
        offset = s["authority"].view()[0]["manifest"]["offset"]
        recorded, _ = _claim(s)
        assert recorded["pid"] == s["worker"].source._session.info.backend_pid
        # A backend that holds the slot is exempt exactly when it is the one
        # a holder record describes: pid, start time, role and claim lock.
        nonce = "5a" * 16
        holder = _hold_slot(s, "anything", lock=owner_lock_key(s["slot"], nonce))
        reader_role, reader_dsn = _role(s)
        s["conn"].execute(f'GRANT USAGE ON SCHEMA "{s["schema"]}" TO "{reader_role}"')
        s["conn"].execute(f'GRANT SELECT ON "{s["schema"]}".items TO "{reader_role}"')
        try:
            assert holder.locked is True
            record = {**holder.backend, "nonce": nonce}
            s["source"].health(s["identity"], offset, record)
            refused = [
                {**record, "pid": record["pid"] + 1},
                {**record, "started_us": record["started_us"] + 1},
                {**record, "role": record["role"] + 1},
                {**record, "nonce": "5b" * 16},
                recorded,  # the worker's own backend does not hold the slot
                None,
            ]
            for other in refused:
                with pytest.raises(
                    ProductionError, match="source_slot_competing_consumer"
                ):
                    s["source"].health(s["identity"], offset, other)
            assert not s["reader"].read("tenant-1", grant(s)).hit
            # A reader role without pg_read_all_stats cannot see another
            # role's backend_start, so it cannot rule out pid reuse: it
            # refuses the recorded backend by name, and one of another role
            # as a competing consumer. With pg_read_all_stats it exempts it.
            unprivileged = PostgresSource(reader_dsn, s["slot"], s["catalog"].relations)
            with unprivileged.connection(autocommit=True) as conn:
                assert conn.execute(
                    "SELECT backend_start IS NULL, usesysid FROM pg_stat_activity WHERE pid=%s",
                    (record["pid"],),
                ).fetchone() == (True, record["role"])
            with pytest.raises(
                ProductionError, match="^source_owner_backend_unverifiable$"
            ):
                unprivileged.health(s["identity"], offset, record)
            for other in ({**record, "role": record["role"] + 1}, None):
                with pytest.raises(
                    ProductionError, match="source_slot_competing_consumer"
                ):
                    unprivileged.health(s["identity"], offset, other)
            s["conn"].execute(f'GRANT pg_read_all_stats TO "{reader_role}"')
            unprivileged.health(s["identity"], offset, record)
        finally:
            holder.close()
            s["conn"].execute(f'DROP OWNED BY "{reader_role}"')
            s["conn"].execute(f'DROP ROLE "{reader_role}"')


def test_production_native_copied_lock_key_does_not_exempt_a_foreign_consumer():
    """A REPLICATION role cannot pass as the lease owner while it is alive."""
    with native() as s:
        rival, rival_dsn = _role(s, "REPLICATION")
        try:
            recorded, key = _claim(s)
            offset = s["authority"].view()[0]["manifest"]["offset"]
            assert s["reader"].read("tenant-1", grant(s)).hit
            holder = _hold_slot(s, "rival", dsn=rival_dsn, lock=key)
            try:
                # The lock is exclusive and the worker's session holds it.
                assert holder.locked is False
                with pytest.raises(
                    ProductionError, match="source_slot_competing_consumer"
                ):
                    s["source"].health(s["identity"], offset, recorded)
                result = s["reader"].read("tenant-1", grant(s))
                assert not result.hit
                assert result.reason == "source_slot_competing_consumer"
            finally:
                holder.close()
        finally:
            s["conn"].execute(f'DROP ROLE "{rival}"')


@pytest.mark.parametrize("drop", ["terminate", "close"])
def test_production_native_lock_taken_after_the_owner_session_dropped_exempts_nobody(
    drop,
):
    """The owner's session is gone and its lease still live.

    The key was public while the owner held it and is free now. A REPLICATION
    role takes it and streams the slot from that backend. It is not the
    recorded backend, so the strict reader refuses it.
    """
    with native() as s:
        rival, rival_dsn = _role(s, "REPLICATION")
        try:
            recorded, key = _claim(s)
            assert s["reader"].read("tenant-1", grant(s)).hit
            if drop == "terminate":
                # The server ends the worker's session (a crash, an admin
                # kill); the worker process and its lease live on.
                assert s["conn"].execute(
                    "SELECT pg_terminate_backend(%s, 10000)", (recorded["pid"],)
                ).fetchone() == (True,)
            else:
                s["worker"].source.close()  # a driver error; lease still live
            deadline = time.monotonic() + 10
            while s["conn"].execute(
                "SELECT count(*) FROM pg_locks WHERE locktype='advisory'"
                " AND classid=%s::oid AND objid=%s::oid",
                key,
            ).fetchone() != (0,):
                assert time.monotonic() < deadline, "the key was never released"
                time.sleep(0.05)
            now = s["authority"].view()
            assert now[0]["expires"] > now[1] and now[0]["holder"] == recorded
            holder = _hold_slot(s, "rival", dsn=rival_dsn, lock=key)
            try:
                assert holder.locked is True
                assert holder.backend["pid"] != recorded["pid"]
                result = s["reader"].read("tenant-1", grant(s))
                assert not result.hit
                assert result.reason == "source_slot_competing_consumer"
                # Not even with the recorded pid: the role and the start time
                # are the rival's own.
                forged = {**recorded, "pid": holder.backend["pid"]}
                with pytest.raises(
                    ProductionError, match="source_slot_competing_consumer"
                ):
                    s["source"].health(
                        s["identity"], now[0]["manifest"]["offset"], forged
                    )
            finally:
                holder.close()
        finally:
            s["conn"].execute(f'DROP ROLE "{rival}"')


def test_production_native_squatting_the_old_lock_key_cannot_stop_the_worker():
    """Any role can take the old key after a drop; a re-claim uses a new one."""
    import psycopg

    with native() as s:
        squatter, squatter_dsn = _role(s)
        try:
            recorded, key = _claim(s)
            with psycopg.connect(squatter_dsn, autocommit=True) as attacker:
                assert attacker.execute(
                    "SELECT count(*) FROM pg_locks WHERE locktype='advisory'"
                    " AND classid=%s::oid AND objid=%s::oid",
                    key,
                ).fetchone() == (1,)
                s["worker"].source.close()
                assert attacker.execute(
                    "SELECT pg_try_advisory_lock(%s, %s)", key
                ).fetchone()[0]
                s["conn"].execute(
                    f'INSERT INTO "{s["schema"]}".items VALUES (7001,1,1)'
                )
                started = time.monotonic()
                catch_up(s)
                assert time.monotonic() - started < 10
                again, new_key = _claim(s)
                # A new backend, recorded again under a fresh nonce.
                assert again["nonce"] != recorded["nonce"] and new_key != key
                assert (again["pid"], again["started_us"]) != (
                    recorded["pid"],
                    recorded["started_us"],
                )
                assert again["role"] == recorded["role"]
            assert_oracle(s)
            assert s["reader"].read("tenant-1", grant(s)).hit
        finally:
            s["conn"].execute(f'DROP ROLE "{squatter}"')


@pytest.mark.parametrize("identity", ["empty", "without_incarnation"])
def test_production_native_incident_reports_a_malformed_identity(identity):
    """A document fault on PostgreSQL too, not a KeyError and exit 1."""
    from smplcache.production import encode

    with native() as s:
        conn, authority = s["conn"], s["authority"]
        original = conn.execute(
            "SELECT document FROM smplcache_control WHERE namespace=%s",
            (s["namespace"],),
        ).fetchone()[0]
        doc, _ = authority.view()
        bad = dict(doc)
        bad["identity"] = (
            {}
            if identity == "empty"
            else {k: v for k, v in doc["identity"].items() if k != "incarnation"}
        )
        if identity != "empty":
            bad["manifest"] = None  # keep the manifest/identity digest check away
        stored = encode(bad, authority.limits)
        conn.execute(
            "UPDATE smplcache_control SET document=%s WHERE namespace=%s",
            (stored, s["namespace"]),
        )
        try:
            bundle = authority.incident()
        finally:
            conn.execute(
                "UPDATE smplcache_control SET document=%s WHERE namespace=%s",
                (original, s["namespace"]),
            )
        assert bundle["status"] == "unreadable"
        assert bundle["error"] == "invalid_authority_schema"
        assert bundle["document_bytes"] == len(stored.encode())
        assert bundle["document_sha256"] == hashlib.sha256(stored.encode()).hexdigest()
        assert bundle["oversized"] is False
        assert stored not in json.dumps(bundle)


def test_production_native_incident_hashes_an_oversized_document_in_place():
    """Only a hash and a length cross the wire for a huge stored document."""
    from smplcache.production import INCIDENT_DOCUMENT_CAP

    with native() as s:
        limits = Limits(max_bytes=4096)
        cap = INCIDENT_DOCUMENT_CAP * limits.max_bytes
        small = PostgresSource(
            s["dsn"], s["slot"], s["catalog"].relations, limits=limits
        ).authority(s["namespace"])
        fetched: list = []
        real = small.connect

        class Counting:
            def __init__(self, conn):
                self.conn = conn

            def __getattr__(self, name):
                return getattr(self.conn, name)

            def execute(self, *args):
                cursor = self.conn.execute(*args)

                class Rows:
                    def fetchone(self):
                        row = cursor.fetchone()
                        for value in row or ():
                            if isinstance(value, (str, bytes)):
                                fetched.append(len(value))
                        return row

                return Rows()

        small.connect = lambda: Counting(real())
        original = (
            s["conn"]
            .execute(
                "SELECT document FROM smplcache_control WHERE namespace=%s",
                (s["namespace"],),
            )
            .fetchone()[0]
        )
        stored = "SECRET" * (cap // 6 * 20)
        s["conn"].execute(
            "UPDATE smplcache_control SET document=%s WHERE namespace=%s",
            (stored, s["namespace"]),
        )
        try:
            bundle = small.incident()
        finally:
            s["conn"].execute(
                "UPDATE smplcache_control SET document=%s WHERE namespace=%s",
                (original, s["namespace"]),
            )
        assert bundle["status"] == "unreadable"
        assert bundle["error"] == "state_bytes_limit" and bundle["oversized"] is True
        assert bundle["document_bytes"] == len(stored) > 10 * cap
        assert bundle["document_sha256"] == hashlib.sha256(stored.encode()).hexdigest()
        assert fetched and max(fetched) <= cap
        assert "SECRET" not in json.dumps(bundle)


def test_production_native_reads_hit_while_the_owner_polls_continuously():
    """The worker's own peeks hold the slot; they must not refuse its readers."""
    with native() as s:
        stop = threading.Event()
        failures: list = []

        def poller():
            while not stop.is_set():
                try:
                    s["worker"].poll()
                except Exception as exc:  # reported below, not swallowed
                    failures.append(repr(exc))
                    return

        def writer():
            import psycopg

            with psycopg.connect(s["dsn"], autocommit=True) as conn:
                n = 1000
                while not stop.is_set():
                    conn.execute(
                        f'INSERT INTO "{s["schema"]}".items VALUES (%s,1,1)', (n,)
                    )
                    n += 1
                    time.sleep(0.02)

        threads = [threading.Thread(target=poller), threading.Thread(target=writer)]
        for thread in threads:
            thread.start()
        reasons: dict = {}
        try:
            token = grant(s)
            started = time.monotonic()
            # At least 4 s of contention; on a loaded host, up to 30 s for
            # one read to fit between two publications.
            while time.monotonic() - started < (30 if "hit" not in reasons else 4):
                result = s["reader"].read("tenant-1", token)
                reason = "hit" if result.hit else result.reason
                reasons[reason] = reasons.get(reason, 0) + 1
        finally:
            stop.set()
            for thread in threads:
                thread.join()
        assert failures == []
        assert "source_slot_competing_consumer" not in reasons, reasons
        assert reasons.get("hit", 0) >= 1, reasons


def test_production_native_worker_attestation_never_meets_its_own_peek():
    """Worker-side health checks run between the worker's peeks, never during.

    They pass no lease owner, so they would refuse an active slot. The worker
    is single-threaded: its peek has returned (and released the slot) before
    it attests or peeks again, so no publication withdraws a head for it.
    """
    with native() as s:
        mirror, reader = bounded(s)
        source, refusals, checks = s["source"], [], []
        real = source.health

        def recording(identity, offset, owner=None):
            checks.append(owner)
            try:
                real(identity, offset, owner)
            except ProductionError as exc:
                refusals.append(str(exc))
                raise

        source.health = recording
        worker_health = s["worker"].source.health

        def worker_recording(identity, offset, owner=None):
            checks.append(owner)
            try:
                worker_health(identity, offset, owner)
            except ProductionError as exc:
                refusals.append(str(exc))
                raise

        s["worker"].source.health = worker_recording
        withdrawals = []
        for n in range(60):
            s["conn"].execute(
                f'INSERT INTO "{s["schema"]}".items VALUES (%s,1,1)', (5000 + n,)
            )
            s["worker"].poll()
            withdrawals.append(mirror.last_withdrawal)
        catch_up(s)
        assert len(checks) >= 60 and set(checks) == {None}
        assert refusals == []
        assert set(withdrawals) == {""}
        assert reader.read("tenant-1", grant(s)).hit


def test_production_native_strict_read_uses_one_authority_snapshot():
    with native() as s:
        authority = s["authority"]
        token = grant(s)
        real, calls = authority.view, {"n": 0}

        def counting():
            calls["n"] += 1
            return real()

        authority.view = counting
        result = s["reader"].read("tenant-1", token)
        assert result.hit, result.reason
        assert calls["n"] == 1
