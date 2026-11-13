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
from smplcache.debezium import parse_postgres_lsn
from smplcache.production import (
    COMMIT_RECEIPT_FIELDS,
    POSTGRES_NOW_MS_SQL,
    Authority,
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
    decode,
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
from smplcache.production_runtime import (
    NULL_AMBIGUOUS_WARNING,
    OLD_IMAGE_NULL_WARNING,
    Binding,
    RuntimeCatalog,
    lsn_text,
)
from tests.redis_cluster_admission import admit_members

REPOSITORY = Path(__file__).resolve().parent.parent


def nonfinite_capable(*tables):
    """A ``prepare`` hook: ``amount`` NOT NULL, so that a WAL null there can
    only be a non-finite value (wal2json prints NaN/Infinity as null)."""

    def prepare(conn, schema):
        for table in tables:
            conn.execute(
                f'ALTER TABLE "{schema}".{table} ALTER COLUMN amount SET NOT NULL'
            )

    return prepare


# A run killed before its teardown (SIGKILL, a timeout) leaves its stack in the
# shared database. Sweeping such stacks is opt-in (``SMPL_TEST_SWEEP_ABANDONED=1``)
# and needs proof that the creating session is gone: every ``native()`` stack
# holds a session advisory lock on its own key, on a connection of the fixture
# kept open from before its schema exists until its teardown is over. The sweep
# drops a stack only while it holds that key itself (``pg_try_advisory_lock``
# succeeded, so no session holds it any more) and its slot is inactive. Slot
# inactivity and file times alone prove nothing: an idle worker's slot is
# inactive, and a table file's time moves at checkpoints, not at writes.
# Stacks made by a fixture without this lock (an older checkout) hold no key,
# so with the opt-in set they are swept: that is what opting in means.
SWEEP_ENV = "SMPL_TEST_SWEEP_ABANDONED"
_STACK_NAME = r"^smplp_[0-9a-f]{12}$"
_swept = False


def stack_lock_key(schema):
    """The session advisory lock a live ``native()`` stack holds: a hash
    domain of its own, apart from the product's control and slot locks."""
    digest_ = hashlib.sha256(f"smplcache.test.native-stack.v1:{schema}".encode())
    return int.from_bytes(digest_.digest()[:8], "big", signed=True)


def sweep_abandoned_stacks(conn, client=None, *, names=None, older_than_s=0):
    """Drop abandoned ``native()`` stacks (slot, schema, control row, mirror
    head) of this database; returns the schemas dropped. ``older_than_s`` is
    an extra condition on the table file's time only (0: none)."""
    rows = conn.execute(
        "SELECT n.nspname FROM pg_namespace n"
        " JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = 'items'"
        " WHERE n.nspname ~ %s"
        " AND (pg_stat_file(pg_relation_filepath(c.oid))).modification"
        "     <= now() - make_interval(secs => %s)"
        " ORDER BY 1",
        (_STACK_NAME, older_than_s),
    ).fetchall()
    dropped = []
    for (schema,) in rows:
        if names is not None and schema not in names:
            continue
        key = stack_lock_key(schema)
        if not conn.execute("SELECT pg_try_advisory_lock(%s)", (key,)).fetchone()[0]:
            continue  # its creating session is alive: never touched
        try:
            suffix = schema[len("smplp_") :]
            # The slot only while it is inactive; otherwise keep everything.
            conn.execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots"
                " WHERE slot_name = %s AND NOT active",
                (schema,),
            )
            if conn.execute(
                "SELECT 1 FROM pg_replication_slots WHERE slot_name = %s", (schema,)
            ).fetchone():
                continue
            conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            if conn.execute(
                "SELECT to_regclass('public.smplcache_control') IS NOT NULL"
            ).fetchone()[0]:
                conn.execute(
                    "DELETE FROM smplcache_control WHERE namespace = %s",
                    ("production-" + suffix,),
                )
            if client is not None:
                client.delete(
                    RedisMirror(client, "production-" + suffix).prefix + "current"
                )
            dropped.append(schema)
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (key,))
    return dropped


def sweep_if_enabled(conn, client=None, **kwargs):
    """The sweep, only with ``SMPL_TEST_SWEEP_ABANDONED=1``; ``None`` otherwise."""
    if os.environ.get(SWEEP_ENV) != "1":
        return None
    return sweep_abandoned_stacks(conn, client, **kwargs)


def _sweep_once():
    """Once per test process, before the first stack, if opted in: clear
    stacks of runs killed earlier, so they stop pinning WAL and piling up."""
    global _swept
    if _swept or os.environ.get(SWEEP_ENV) != "1":
        return
    _swept = True
    import psycopg
    import redis

    with psycopg.connect(os.environ["SMPL_TEST_PG_DSN"], autocommit=True) as conn:
        client = redis.Redis.from_url(
            os.environ["SMPL_TEST_REDIS_URL"], socket_timeout=3
        )
        try:
            dropped = sweep_if_enabled(conn, client)
        finally:
            client.close()
    if dropped:
        directory = Path(".review-results/production-native")
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "swept-stacks.json").write_text(
            json.dumps(dropped, indent=2), encoding="utf-8"
        )


@contextmanager
def native(
    *, cluster=False, limits=Limits(), prepare=None, bootstrap=True, with_other=False
):
    if os.environ.get("REQUIRE_PRODUCTION_NATIVE") != "1":
        pytest.skip("Explicit production native services are not enabled")
    import psycopg
    import redis

    _sweep_once()
    suffix = uuid.uuid4().hex[:12]
    schema, slot, namespace = (
        f"smplp_{suffix}",
        f"smplp_{suffix}",
        f"production-{suffix}",
    )
    dsn = os.environ["SMPL_TEST_PG_DSN"]
    # The stack's liveness proof for the opt-in sweep: held from before the
    # schema exists until the teardown is over, on a connection no test sees.
    guard = psycopg.connect(dsn, autocommit=True)
    guard.execute("SELECT pg_advisory_lock(%s)", (stack_lock_key(schema),))
    conn = psycopg.connect(dsn, autocommit=True)
    client = (
        redis.RedisCluster(host="127.0.0.1", port=7000, socket_timeout=3)
        if cluster
        else redis.Redis.from_url(os.environ["SMPL_TEST_REDIS_URL"], socket_timeout=3)
    )
    conn.execute(f'CREATE SCHEMA "{schema}"')
    # From here on the schema exists: whatever fails, even before the stack is
    # built, the teardown removes this test's own resources (only those named
    # with its fresh UUID), each step on its own, so a slot that cannot be
    # dropped no longer leaves its schema behind in a shared database.
    passed = False
    try:
        conn.execute(
            f'CREATE TABLE "{schema}".items (id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL, amount NUMERIC)'
        )
        conn.execute(f'ALTER TABLE "{schema}".items REPLICA IDENTITY FULL')
        conn.execute(f'INSERT INTO "{schema}".items VALUES (1,1,10), (2,2,20)')
        if with_other:
            conn.execute(
                f'CREATE TABLE "{schema}".other (id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL, amount NUMERIC)'
            )
            conn.execute(f'ALTER TABLE "{schema}".other REPLICA IDENTITY FULL')
            conn.execute(f'INSERT INTO "{schema}".other VALUES (1,1,5)')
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
        if with_other:
            other = parse_sql(
                f"SELECT SUM(amount) FROM {schema}.other WHERE tenant_id = current_setting('app.tenant_id')::int",
                dialect="postgres",
            )
            assert other.is_supported and other.shape is not None
            catalog = RuntimeCatalog(
                [*catalog.bindings, Binding("other", other.shape, contexts[0])]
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
        passed = True
    finally:
        try:
            _drop_own_resources(dsn, client, schema, slot, namespace, raise_=passed)
        finally:
            guard.close()


def _drop_own_resources(dsn, client, schema, slot, namespace, *, raise_):
    """Remove one ``native()`` stack's slot, schema, control row and mirror
    head, every step even if an earlier one fails (a slot still active, say);
    the first failure is raised only if the test itself did not fail."""
    import psycopg

    errors = []
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=5) as cleanup:
            for statement, args in (
                (
                    "SELECT pg_drop_replication_slot(slot_name)"
                    " FROM pg_replication_slots WHERE slot_name=%s",
                    (slot,),
                ),
                (f'DROP SCHEMA IF EXISTS "{schema}" CASCADE', ()),
                ("DELETE FROM smplcache_control WHERE namespace=%s", (namespace,)),
            ):
                try:
                    cleanup.execute(statement, args)
                except Exception as exc:  # noqa: BLE001 - every step runs
                    errors.append(exc)
    except Exception as exc:  # noqa: BLE001
        errors.append(exc)
    try:
        client.delete(RedisMirror(client, namespace).prefix + "current")
        client.close()
    except Exception as exc:  # noqa: BLE001
        errors.append(exc)
    if errors and raise_:
        raise errors[0]


def _schema_exists(conn, schema):
    return (
        conn.execute(
            "SELECT 1 FROM pg_namespace WHERE nspname=%s", (schema,)
        ).fetchone()
        is not None
    )


def test_production_native_setup_failure_drops_its_schema():
    """Test hygiene: a stack whose setup fails after its schema exists (a
    lease refused on a busy shared database, say) still removes the schema."""
    import psycopg

    made = []

    def prepare(conn, schema):
        made.append(schema)
        raise RuntimeError("setup failed")

    with pytest.raises(RuntimeError, match="^setup failed$"):
        with native(prepare=prepare):
            pass  # pragma: no cover - setup fails first
    with psycopg.connect(os.environ["SMPL_TEST_PG_DSN"], autocommit=True) as conn:
        assert made and not _schema_exists(conn, made[0])


def _leftover_stack(conn, name, *, lock=None):
    """What a ``native()`` stack leaves when its run dies: its schema with
    ``items``, an inactive slot of the same name and, if ``lock`` (a
    connection) is given, that connection holding the stack's key."""
    if lock is not None:
        lock.execute("SELECT pg_advisory_lock(%s)", (stack_lock_key(name),))
    conn.execute(f'CREATE SCHEMA "{name}"')
    conn.execute(f'CREATE TABLE "{name}".items (id INTEGER PRIMARY KEY)')
    conn.execute("SELECT pg_create_logical_replication_slot(%s, 'wal2json')", (name,))


def _remove_leftover(conn, name):
    conn.execute(
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots"
        " WHERE slot_name=%s",
        (name,),
    )
    conn.execute(f'DROP SCHEMA IF EXISTS "{name}" CASCADE')


def test_production_native_sweep_never_touches_a_live_stack(monkeypatch):
    """Review 1 of #63 (HIGH): a live stack, paused (a debugger, a slow step)
    with its slot inactive and its table file as old as one likes, is never
    swept, also with the sweep enabled: its fixture holds its key. The stack
    keeps working afterwards."""
    import psycopg

    monkeypatch.setenv(SWEEP_ENV, "1")
    with native() as s:
        catch_up(s)
        with psycopg.connect(s["dsn"], autocommit=True) as other:
            assert _slot_row(other, s["slot"])[0] is False
            assert (
                sweep_if_enabled(
                    other, s["client"], names={s["schema"]}, older_than_s=0
                )
                == []
            )
            assert _schema_exists(other, s["schema"]) and _slot_row(other, s["slot"])
        s["conn"].execute(f'INSERT INTO "{s["schema"]}".items VALUES (60, 1, 4)')
        catch_up(s)
        assert_oracle(s)
        assert s["reader"].read("tenant-1", grant(s, 1)).hit


@pytest.mark.parametrize("ended", ["closed", "terminated"])
def test_production_native_stack_whose_creator_is_gone_is_swept(monkeypatch, ended):
    """A stack whose creating session ended (closed, or killed with its
    process) holds no key any more: with the sweep enabled it is dropped at
    once, slot and schema; while that session lived it was kept."""
    import psycopg

    if os.environ.get("REQUIRE_PRODUCTION_NATIVE") != "1":
        pytest.skip("Explicit production native services are not enabled")
    monkeypatch.setenv(SWEEP_ENV, "1")
    dsn = os.environ["SMPL_TEST_PG_DSN"]
    name = "smplp_" + uuid.uuid4().hex[:12]
    with psycopg.connect(dsn, autocommit=True) as conn:
        creator = psycopg.connect(dsn, autocommit=True)
        try:
            _leftover_stack(conn, name, lock=creator)
            assert sweep_if_enabled(conn, names={name}) == []
            assert _schema_exists(conn, name)
            if ended == "closed":
                creator.close()
            else:
                pid = creator.info.backend_pid
                assert conn.execute(
                    "SELECT pg_terminate_backend(%s, 5000)", (pid,)
                ).fetchone()[0]
            deadline = time.monotonic() + 10
            while conn.execute(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory'"
                " AND granted AND ((classid::bigint << 32) | objid::bigint) = %s",
                (stack_lock_key(name),),
            ).fetchone()[0]:
                assert time.monotonic() < deadline, "the key outlived its session"
                time.sleep(0.05)
            assert sweep_if_enabled(conn, names={name}) == [name]
            assert not _schema_exists(conn, name) and _slot_row(conn, name) is None
            # The sweep let go of the key again.
            assert conn.execute(
                "SELECT pg_try_advisory_lock(%s)", (stack_lock_key(name),)
            ).fetchone()[0]
            conn.execute("SELECT pg_advisory_unlock(%s)", (stack_lock_key(name),))
        finally:
            creator.close()
            _remove_leftover(conn, name)


def test_production_native_sweep_is_off_by_default(monkeypatch):
    """Without ``SMPL_TEST_SWEEP_ABANDONED=1`` nothing is swept, not even a
    stack no session holds."""
    import psycopg

    if os.environ.get("REQUIRE_PRODUCTION_NATIVE") != "1":
        pytest.skip("Explicit production native services are not enabled")
    monkeypatch.delenv(SWEEP_ENV, raising=False)
    dsn = os.environ["SMPL_TEST_PG_DSN"]
    name = "smplp_" + uuid.uuid4().hex[:12]
    with psycopg.connect(dsn, autocommit=True) as conn:
        try:
            _leftover_stack(conn, name)
            assert sweep_if_enabled(conn, names={name}, older_than_s=0) is None
            # The once-per-process sweep: confined to this test's leftover,
            # so that even a sweep that ignored the opt-in could reach no
            # other stack of the shared database.
            module, calls = sys.modules[__name__], []
            real = module.sweep_abandoned_stacks

            def confined(conn_, client=None, **kwargs):
                calls.append(kwargs)
                return real(conn_, client, **dict(kwargs, names={name}))

            monkeypatch.setattr(module, "sweep_abandoned_stacks", confined)
            monkeypatch.setattr(module, "_swept", False)
            _sweep_once()
            assert calls == []
            assert _schema_exists(conn, name) and _slot_row(conn, name) is not None
        finally:
            _remove_leftover(conn, name)


def test_production_native_failed_teardown_step_still_drops_the_rest():
    """Test hygiene: a teardown step that fails (here a release hook; in the
    shared database, typically a slot still in use) no longer skips the
    slot, schema, control row and mirror head of the stack."""
    import psycopg

    def broken():
        raise RuntimeError("release failed")

    with pytest.raises(RuntimeError, match="^release failed$"):
        with native() as s:
            names = s["schema"], s["slot"], s["namespace"]
            s.setdefault("cleanup", []).append(broken)
    schema, slot, namespace = names
    with psycopg.connect(os.environ["SMPL_TEST_PG_DSN"], autocommit=True) as conn:
        assert not _schema_exists(conn, schema)
        assert _slot_row(conn, slot) is None
        assert (
            conn.execute(
                "SELECT 1 FROM smplcache_control WHERE namespace=%s", (namespace,)
            ).fetchone()
            is None
        )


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

        def competing(identity, offset, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise ProductionError("source_slot_competing_consumer")
            return original(identity, offset, **kwargs)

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


@pytest.mark.parametrize("background", [False, True])
def test_production_coalesced_peek_decodes_a_bounded_wal_window(
    monkeypatch, background
):
    """Review P1-3: one poll decodes only commits whose commit record starts
    within ``max_bytes`` of WAL past the offset.

    PostgreSQL stops decoding after the first WAL record that reaches the
    window's end (``upto_lsn``), so a commit record that crosses it is
    decoded too, and its row's LSN, which becomes the published offset, is
    that record's end. The offset can therefore pass ``offset + max_bytes``
    by less than one commit record, never by decoded data beyond it: only
    the last decoded commit may end past the window, and that record starts
    inside it (``pg_walinspect`` shows it). ``background`` runs ANALYZE
    while the backlog drains; its commit records carry catalog invalidations
    and are larger, which makes a crossing likely (a plain UPDATE's commit
    record is a few dozen bytes)."""
    import psycopg
    from smplcache.debezium import parse_postgres_lsn

    limits = Limits(max_bytes=128 * 1024)
    stop = threading.Event()
    with (
        scratch_database() as (dsn, _),
        _env(monkeypatch, dsn),
        native(limits=limits) as s,
    ):
        s["conn"].execute("CREATE EXTENSION pg_walinspect")

        def analyze():
            with psycopg.connect(dsn, autocommit=True) as other:
                while not stop.is_set():
                    other.execute("ANALYZE pg_catalog.pg_class")
                    time.sleep(0.01)

        churn = threading.Thread(target=analyze)
        if background:
            churn.start()
        try:
            table = f'"{s["schema"]}".items'
            for _ in range(3000):  # several max_bytes windows of WAL
                s["conn"].execute(
                    f"UPDATE {table} SET amount = amount + 1 WHERE id = 1"
                )
            # The backlog's end: with ANALYZE running the slot is never idle.
            backlog = parse_postgres_lsn(
                s["conn"].execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
            )
            source = s["worker"].source
            # A large coalesce cap, so the WAL window (not the count) binds;
            # the oversized generations it yields also exercise prefix
            # publication.
            s["worker"].max_coalesce = 1024
            peeks: list[tuple[int, int, list[int]]] = []
            original = source._peek_rows

            def recorded(conn, upto, count, origin):
                rows = original(conn, upto, count, origin)
                peeks.append((upto, count, [parse_postgres_lsn(r[0]) for r in rows]))
                return rows

            source._peek_rows = recorded
            steps, windowed, crossed = [], 0, 0
            for _ in range(400):
                before = s["authority"].view()[0]["manifest"]["offset"]
                peeks.clear()
                if before >= backlog or not s["worker"].poll():
                    break
                after = s["authority"].view()[0]["manifest"]["offset"]
                steps.append(after - before)
                coalesced = [(upto, lsns) for upto, count, lsns in peeks if count > 1]
                assert coalesced and coalesced[0][0] <= before + limits.max_bytes
                upto, lsns = coalesced[0]
                windowed += upto == before + limits.max_bytes
                # Only the last decoded commit may end past the window.
                assert all(lsn <= upto for lsn in lsns[:-1]), (upto, lsns[-3:])
                if after > before + limits.max_bytes and peeks[-1][1] != 1:
                    assert after == lsns[-1] > upto, (after, upto, lsns[-3:])
                    record = (
                        s["conn"]
                        .execute(
                            "SELECT start_lsn::text, resource_manager, record_type"
                            " FROM pg_get_wal_records_info(%s::pg_lsn, %s::pg_lsn)"
                            " WHERE end_lsn = %s::pg_lsn",
                            (lsn_text(before), lsn_text(after), lsn_text(after)),
                        )
                        .fetchone()
                    )
                    assert record is not None, (before, after)
                    assert record[1] == "Transaction" and record[2].startswith(
                        "COMMIT"
                    ), record
                    assert parse_postgres_lsn(record[0]) < upto, (record, upto)
                    crossed += 1
            assert len(steps) > 1, steps  # the backlog took several bounded polls
            assert windowed, "the WAL window never bounded a peek"
        finally:
            stop.set()
            if churn.is_alive():
                churn.join(30)
        _record_bound(
            f"coalesced-peek-window-{background}",
            {"background": background, "polls": len(steps), "crossed": crossed},
        )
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
            [
                sys.executable,
                str(REPOSITORY / "scripts" / "check_production_worker_crash.py"),
            ],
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


def poll_without_row_change(s):
    """One poll over a slot that holds no change to a bound relation.

    wal2json reports every committed transaction of the database, also one that
    touched no bound relation (``"change": []``). The catalog writes of
    autovacuum's analyze, which runs every ``autovacuum_naptime``, arrive that
    way at any moment. Such a poll is not idle: it returns True and publishes
    one generation for all of them, in which every decision must be
    ``empty_transaction``.
    """
    from collections import Counter

    applied = s["worker"].poll()
    if applied:
        manifest = s["authority"].view()[0]["manifest"]
        receipts = manifest["receipts"]
        # One decision per binding for every coalesced transaction: two
        # background commits in one poll window make one generation, whose
        # transaction id is "wal:<offset>:<first>..<last>:<count>".
        transaction_id = manifest["transaction_id"]
        assert transaction_id.startswith("wal:"), transaction_id
        coalesced = (
            int(transaction_id.rsplit(":", 1)[1]) if ".." in transaction_id else 1
        )
        per_key = Counter(r["key"] for r in receipts)
        assert per_key == {b.key: coalesced for b in s["catalog"].bindings}, (
            transaction_id,
            per_key,
        )
        assert all(r["reason"] == "empty_transaction" for r in receipts), receipts
    return applied


@contextmanager
def decoded_from_now(s):
    """What the worker's slot decodes from now on, read from a private slot.

    PostgreSQL promises no quiet database: autovacuum's ANALYZE of a catalog,
    any other client's DDL or writes, commit transactions with no change to a
    bound relation at any moment, and wal2json reports each of them
    (``"change": []``), which the worker publishes as a generation of
    ``empty_transaction`` decisions. A test that counts generations counts
    against these: ``read()`` returns ``{xid: changes}`` for every
    transaction committed since, up to now, decoded with the worker's
    options (its bound origin filter and its tables)."""
    slot = "smplprobe_" + uuid.uuid4().hex[:10]
    s["conn"].execute(
        "SELECT pg_create_logical_replication_slot(%s, 'wal2json')", (slot,)
    )

    def read():
        ids = s["authority"].view()[0]["origin_ids"]
        rows = (
            s["conn"]
            .execute(
                "SELECT data FROM pg_logical_slot_peek_changes(%s,"
                " pg_current_wal_lsn(), NULL, 'format-version', '1',"
                " 'include-xids', 'true', 'filter-origins', %s, 'add-tables', %s)",
                (
                    slot,
                    ",".join(map(str, sorted(ids.values()))),
                    ",".join(sorted(s["worker"].source.relations)),
                ),
            )
            .fetchall()
        )
        return {json.loads(data)["xid"]: json.loads(data)["change"] for (data,) in rows}

    try:
        yield read
    finally:
        s["conn"].execute(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots"
            " WHERE slot_name=%s",
            (slot,),
        )


def assert_background_generations(s, generation, decoded, ours=(), allowed=0):
    """Since ``generation`` the worker published only for transactions of
    others: none of ``ours`` was decoded, none decoded has a change of a
    bound relation, and there is at most one generation per decoded
    transaction (several decoded in one poll make one), plus ``allowed``."""
    assert not set(decoded) & set(ours), (sorted(ours), decoded)
    assert all(changes == [] for changes in decoded.values()), decoded
    published = s["authority"].view()[0]["generation"] - generation
    assert 0 <= published <= len(decoded) + allowed, (published, decoded)
    return published


def background_commit(conn):
    """What autovacuum's analyze of a catalog does: one xid-bearing commit
    that touches no bound relation. Returns its transaction id."""
    with conn.transaction():
        conn.execute("ANALYZE pg_catalog.pg_class")
        conn.execute("ANALYZE pg_catalog.pg_attribute")
        xid = conn.execute("SELECT pg_current_xact_id()::text").fetchone()[0]
    return int(xid) % 2**32


def test_production_native_idle_wal_advances_without_losing_open_transaction():
    import psycopg
    from smplcache.debezium import parse_postgres_lsn

    with native(limits=replace(Limits(), max_lag_ms=3000)) as s:
        initial = s["authority"].view()[0]["manifest"]
        with psycopg.connect(s["dsn"]) as pending:
            pending.execute(f'UPDATE "{s["schema"]}".items SET amount=amount+29')
            # The row transaction is still uncommitted. Only control WAL and
            # earlier eligible commits may be acknowledged by these idle peeks.
            for unrelated_commit in (False, False, True):
                before = s["authority"].view()[0]["manifest"]["offset"]
                time.sleep(1.05)
                s["authority"].renew(s["publisher"].lease)
                if unrelated_commit:
                    # What autovacuum's analyze does every naptime: xid-bearing
                    # commits that touch no bound relation. Two of them are
                    # coalesced into one generation by the next poll.
                    with psycopg.connect(s["dsn"], autocommit=True) as other:
                        other.execute("ANALYZE pg_catalog.pg_class")
                        other.execute("ANALYZE pg_catalog.pg_attribute")
                # Without a commit of ours the poll is idle, unless a background
                # commit landed in this second; with one it never is.
                assert poll_without_row_change(s) or not unrelated_commit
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


def _nan_read(s, key, tenant=1):
    return s["reader"].read(key, grant(s, tenant))


def test_production_native_nan_at_bootstrap_refuses_only_that_binding():
    def prepare(conn, schema):
        nonfinite_capable("items")(conn, schema)
        conn.execute(f"INSERT INTO \"{schema}\".items VALUES (3,1,'NaN')")

    with native(prepare=prepare, with_other=True) as s:
        manifest = s["authority"].view()[0]["manifest"]
        assert manifest["outputs"]["tenant-1"]["valid"] is False
        assert manifest["outputs"]["tenant-2"]["valid"] is False
        assert manifest["outputs"]["other"]["valid"] is True
        assert any(
            r.get("reason") == "source_numeric_nonfinite" for r in manifest["receipts"]
        )
        assert s["authority"].view()[0]["status"] == "ready"
        result = _nan_read(s, "other")
        assert result.hit and result.value == {(): 5}
        assert _nan_read(s, "tenant-1").reason == "output_invalidated"
        # WAL keeps flowing for the healthy binding.
        s["conn"].execute(f'INSERT INTO "{s["schema"]}".other VALUES (2,1,7)')
        catch_up(s)
        assert _nan_read(s, "other").value == {(): 12}


def test_production_native_nan_via_update_invalidates_binding_until_rebootstrap():
    with native(prepare=nonfinite_capable("items"), with_other=True) as s:
        conn, schema = s["conn"], s["schema"]
        conn.execute(f"UPDATE \"{schema}\".items SET amount='NaN' WHERE id=1")
        catch_up(s)
        outputs = s["authority"].view()[0]["manifest"]["outputs"]
        assert outputs["tenant-1"]["valid"] is False
        assert s["authority"].view()[0]["status"] == "ready"
        assert _nan_read(s, "tenant-1").reason == "output_invalidated"
        assert _nan_read(s, "other").value == {(): 5}
        # Removing the NaN does not heal it: recovery is a new bootstrap.
        conn.execute(f'UPDATE "{schema}".items SET amount=3 WHERE id=1')
        conn.execute(f'INSERT INTO "{schema}".other VALUES (2,1,1)')
        catch_up(s)
        assert _nan_read(s, "tenant-1").reason == "output_invalidated"
        assert _nan_read(s, "other").value == {(): 6}
        # Recovery is explicit: a new snapshot over the now-clean table (the
        # old slot is dropped first) admits the binding again.
        conn.execute("SELECT pg_drop_replication_slot(%s)", (s["slot"],))
        s["worker"].bootstrap()
        outputs = s["authority"].view()[0]["manifest"]["outputs"]
        assert all(o["valid"] for o in outputs.values())
        assert _nan_read(s, "tenant-1").value == {(): 3}
        assert _nan_read(s, "other").value == {(): 6}


def test_production_native_snapshot_renews_lease_longer_than_ttl(monkeypatch):
    import smplcache.production_postgres as pg

    def prepare(conn, schema):
        conn.execute(
            f'INSERT INTO "{schema}".items SELECT g, 1, 1 FROM generate_series(10, 3009) g'
        )

    with native(prepare=prepare, bootstrap=False) as s:
        worker = s["worker"]
        # A one second lease; the snapshot below takes about three.
        s["publisher"].authority.renew(s["publisher"].lease, 1000)
        original = pg.json.loads

        def slow(*args, **kwargs):
            time.sleep(0.001)
            return original(*args, **kwargs)

        monkeypatch.setattr(pg.json, "loads", slow)
        started = time.monotonic()
        worker.bootstrap()
        assert time.monotonic() - started > 1.0
        monkeypatch.undo()
        catch_up(s)
        result = _nan_read(s, "tenant-1")
        assert result.hit and result.value == {(): 3010}


def _cluster_node(host, port):
    import redis

    return redis.Redis(host=host, port=port, decode_responses=True, socket_timeout=3)


def test_production_redis_cluster_failover_and_stale_copy():
    import redis

    # CLUSTER FAILOVER changes the cluster's topology: only on a disposable
    # cluster whose every member is on loopback (refused, never skipped,
    # otherwise). No foreign-key rule here: the failover moves no data, and
    # this file's earlier cluster tests leave their own keys behind.
    if os.environ.get("REQUIRE_PRODUCTION_NATIVE") != "1":
        pytest.skip("Explicit production native services are not enabled")
    target = "redis://127.0.0.1:7000"
    with redis.RedisCluster(host="127.0.0.1", port=7000, socket_timeout=3) as probe:
        admit_members(probe, _cluster_node, target)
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
        # Again just before the topology change, on the client's view now.
        admit_members(s["client"], _cluster_node, target)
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


@pytest.mark.parametrize("literal", ["Infinity", "-Infinity"])
def test_production_native_infinite_numeric_is_refused_like_nan(literal):
    """Both infinities are non-finite too: in the snapshot (row_to_json spells
    them as strings) and in the WAL (wal2json prints null, which in a NOT
    NULL column can only be a non-finite value)."""

    def prepare(conn, schema):
        nonfinite_capable("items")(conn, schema)
        conn.execute(f"INSERT INTO \"{schema}\".items VALUES (3,1,'{literal}')")

    with native(prepare=prepare) as s:
        outputs = s["authority"].view()[0]["manifest"]["outputs"]
        assert outputs["tenant-1"]["valid"] is False
        assert s["authority"].view()[0]["status"] == "ready"
    with native(prepare=nonfinite_capable("items")) as s:
        s["conn"].execute(
            f"INSERT INTO \"{s['schema']}\".items VALUES (4,1,'{literal}')"
        )
        catch_up(s)
        outputs = s["authority"].view()[0]["manifest"]["outputs"]
        assert outputs["tenant-1"]["valid"] is False
        assert _nan_read(s, "tenant-1").reason == "output_invalidated"


def test_production_native_snapshot_cursor_batches_rows():
    import smplcache.production_postgres as pg

    assert pg.SNAPSHOT_ITERSIZE >= 2000


def test_production_native_nullable_numeric_without_proof_never_certifies_a_nan():
    """SUC-4 soundness: wal2json prints NaN as null. In a nullable column
    with no finiteness proof, a NaN committed and removed again before anyone
    could look at the table is indistinguishable from NULL, so a value the
    database never held (10 -> NaN -> 160, never 60) would be certified.
    The first such null refuses the binding instead; others keep working."""
    with native(with_other=True) as s:
        items = f'"{s["schema"]}".items'
        # Bootstrap and finite writes are exact on the plain nullable column.
        manifest = s["authority"].view()[0]["manifest"]
        assert all(o["valid"] for o in manifest["outputs"].values())
        assert _nan_read(s, "tenant-1").value == {(): Decimal(10)}
        # The reviewer's interleaving: T1 inserts NaN, T2 removes it.
        s["conn"].execute(f"INSERT INTO {items} VALUES (5, 1, 'NaN'), (7, 1, 50)")
        s["worker"].poll()
        mid = _nan_read(s, "tenant-1")
        manifest = s["authority"].view()[0]["manifest"]
        # The refusal carries its own clock: the commit offset of the
        # generation that refused the binding (this poll's one generation).
        refusal = {
            "reason": "source_numeric_null_ambiguous",
            "relation": f'{s["schema"]}.items',
            "column": "amount",
            "offset": manifest["offset"],
        }
        refused = {
            "context": manifest["outputs"]["tenant-1"]["context"],
            "valid": False,
            "value": None,
            "refusal": refusal,
        }
        assert manifest["outputs"]["tenant-1"] == refused
        assert {
            "key": "tenant-1",
            "kind": "unsupported",
            **refusal,
        } in manifest["receipts"]
        s["conn"].execute(f"DELETE FROM {items} WHERE id=5")
        s["conn"].execute(f"INSERT INTO {items} VALUES (6, 1, 100)")
        s["conn"].execute(f'INSERT INTO "{s["schema"]}".other VALUES (2, 1, 7)')
        catch_up(s)
        for result in (mid, _nan_read(s, "tenant-1")):
            assert not result.hit and result.reason == "output_invalidated"
            assert result.value is None
            # PR #61 review: the reader names the durable cause.
            assert result.detail == refusal
        doc = s["authority"].view()[0]
        assert doc["status"] == "ready"
        assert _nan_read(s, "other").value == {(): 12}
        # Generations later the cause is still with the output (at the
        # refusing transaction's offset, a published generation's commit
        # here) and in incident(). History entries stay commit receipts.
        assert doc["manifest"]["outputs"]["tenant-1"] == refused
        assert not [
            r for r in doc["manifest"]["receipts"] if r.get("kind") == "unsupported"
        ]
        cause = [*refusal.values(), 2]  # tenant-1 and tenant-2 read amount
        assert all(set(h) == set(COMMIT_RECEIPT_FIELDS) for h in doc["history"])
        assert refusal["offset"] in [h["offset"] for h in doc["history"]]
        assert s["authority"].incident()["refused_outputs"] == [cause]
        # Bounded readers get it from the signed record.
        _, bounded_reader = bounded(s)
        result = bounded_reader.read("tenant-1", grant(s, 1, ttl_seconds=300))
        assert (result.hit, result.reason) == (False, "output_invalidated")
        assert result.detail == refusal
        assert bounded_reader.read("other", grant(s, 1, ttl_seconds=300)).hit


def test_production_native_ambiguous_sql_null_refuses_until_rebootstrap():
    """A real SQL NULL is refused the same way (it cannot be told from NaN),
    and a new snapshot, which can tell, re-admits the binding exactly."""
    with native() as s:
        conn, items = s["conn"], f'"{s["schema"]}".items'
        conn.execute(f"INSERT INTO {items} VALUES (3, 1, NULL), (4, 1, 5)")
        catch_up(s)
        assert _nan_read(s, "tenant-1").reason == "output_invalidated"
        assert s["authority"].view()[0]["status"] == "ready"
        conn.execute("SELECT pg_drop_replication_slot(%s)", (s["slot"],))
        s["worker"].bootstrap()
        assert_oracle(s)
        assert _nan_read(s, "tenant-1").value == {(): Decimal(15)}


@pytest.mark.parametrize(
    "check",
    [
        "amount > '-Infinity' AND amount < 'Infinity'",
        "amount < 'Infinity' AND amount > '-Infinity'",
        "amount IS NULL OR (amount <> 'NaN' AND amount NOT IN ('Infinity','-Infinity'))",
    ],
)
def test_production_native_finite_check_admits_sql_null(check):
    """Each documented CHECK is recognised from PostgreSQL's own deparse,
    rejects every non-finite value at the source, and makes a WAL null an
    exact SQL NULL."""
    import psycopg

    def prepare(conn, schema):
        conn.execute(
            f'ALTER TABLE "{schema}".items ADD CONSTRAINT amount_ok CHECK ({check})'
        )

    with native(prepare=prepare) as s:
        conn, items = s["conn"], f'"{s["schema"]}".items'
        assert all(
            o["valid"] for o in s["authority"].view()[0]["manifest"]["outputs"].values()
        )
        for literal in ("NaN", "Infinity", "-Infinity"):
            with pytest.raises(psycopg.errors.CheckViolation):
                conn.execute(f"INSERT INTO {items} VALUES (9, 1, '{literal}')")
        conn.execute(f"INSERT INTO {items} VALUES (3, 1, NULL), (4, 1, 5)")
        catch_up(s)
        assert_oracle(s)
        assert _nan_read(s, "tenant-1").value == {(): Decimal(15)}
        conn.execute(f"INSERT INTO {items} VALUES (5, 2, NULL), (6, 1, 2)")
        catch_up(s)
        assert_oracle(s)
        assert _nan_read(s, "tenant-1").value == {(): Decimal(17)}


def test_production_native_unvalidated_finite_check_is_not_a_proof():
    def prepare(conn, schema):
        conn.execute(
            f'ALTER TABLE "{schema}".items ADD CONSTRAINT amount_ok'
            " CHECK (amount > '-Infinity' AND amount < 'Infinity') NOT VALID"
        )

    with native(prepare=prepare) as s:
        s["conn"].execute(f'INSERT INTO "{s["schema"]}".items VALUES (3, 1, NULL)')
        catch_up(s)
        manifest = s["authority"].view()[0]["manifest"]
        assert manifest["outputs"]["tenant-1"]["valid"] is False
        assert any(
            r.get("reason") == "source_numeric_null_ambiguous"
            for r in manifest["receipts"]
        )


def test_production_native_snapshot_renews_to_the_configured_lease_ttl(monkeypatch):
    """SUC-5: a snapshot that outlives a nearly expired lease renews it to the
    worker's configured TTL, not to whatever was left when it started."""
    import smplcache.production_postgres as pg

    def prepare(conn, schema):
        conn.execute(
            f'INSERT INTO "{schema}".items SELECT g, 1, 1 FROM generate_series(10, 2009) g'
        )

    with native(prepare=prepare, bootstrap=False) as s:
        worker, authority = s["worker"], s["publisher"].authority
        assert worker.lease_ttl_ms == 30_000
        authority.renew(s["publisher"].lease, 1000)
        original = pg.json.loads

        def slow(*args, **kwargs):
            time.sleep(0.001)
            return original(*args, **kwargs)

        monkeypatch.setattr(pg.json, "loads", slow)
        worker.bootstrap()
        monkeypatch.undo()
        doc, now = authority.view()
        # Renewed to 30 s during the (about 2 s) snapshot; a renewal to the
        # one second that was left would have at most a second remaining.
        assert 20_000 < doc["expires"] - now <= 30_000


@pytest.mark.parametrize("bad", [99, 300_001, 1.5, True, "30000"])
def test_production_native_worker_lease_ttl_is_validated(bad):
    with native(bootstrap=False) as s:
        with pytest.raises(ProductionError, match="invalid_lease_ttl"):
            PostgresWorker(
                s["worker"].source, s["catalog"], s["publisher"], lease_ttl_ms=bad
            )


def test_production_native_worker_refuses_a_schema_other_than_its_identity():
    """The numeric guard is derived from the live schema at construction; it
    must be the schema the identity (and every later peek) is checked
    against, or a constraint present only for that moment would be trusted."""
    with native(bootstrap=False) as s:
        s["conn"].execute(
            f'ALTER TABLE "{s["schema"]}".items ADD CONSTRAINT amount_ok'
            " CHECK (amount > '-Infinity' AND amount < 'Infinity')"
        )
        with pytest.raises(ProductionError, match="source_schema_changed"):
            PostgresWorker(s["worker"].source, s["catalog"], s["publisher"])


FINITE_CHECK_SQL = "CHECK (amount > '-Infinity' AND amount < 'Infinity')"


def _finite_checked(conn, schema):
    conn.execute(
        f'ALTER TABLE "{schema}".items ADD CONSTRAINT amount_ok {FINITE_CHECK_SQL}'
    )


def _check_dropped_nan_and_50(s):
    """T1: the finite CHECK is dropped and a NaN committed with a 50."""
    import psycopg

    items = f'"{s["schema"]}".items'
    with psycopg.connect(s["dsn"]) as writer:
        writer.execute(f"ALTER TABLE {items} DROP CONSTRAINT amount_ok")
        writer.execute(f"INSERT INTO {items} VALUES (5, 1, 'NaN'), (7, 1, 50)")
        writer.commit()


def _nan_removed_check_readded(s):
    """T2: the NaN is replaced by 100 and the identical CHECK re-added."""
    import psycopg

    items = f'"{s["schema"]}".items'
    with psycopg.connect(s["dsn"]) as writer:
        writer.execute(f"DELETE FROM {items} WHERE id=5")
        writer.execute(f"INSERT INTO {items} VALUES (6, 1, 100)")
        writer.execute(
            f"ALTER TABLE {items} ADD CONSTRAINT amount_ok {FINITE_CHECK_SQL}"
        )
        writer.commit()


def _slot_lsns(s, xids):
    """The commit LSN the slot itself reports for each transaction id, read
    with a peek that consumes nothing (independent of the worker)."""
    rows = (
        s["conn"]
        .execute(
            "SELECT lsn::text, xid::text FROM pg_logical_slot_peek_changes("
            "%s, NULL, NULL, 'format-version', '1')",
            (s["slot"],),
        )
        .fetchall()
    )
    found = {int(xid): parse_postgres_lsn(lsn) for lsn, xid in rows}
    return [found[xid] for xid in xids]


def _committed_xid(conn, sql):
    with conn.transaction():
        conn.execute(sql)
        xid8 = conn.execute("SELECT pg_current_xact_id()::text").fetchone()[0]
    return int(xid8) % (1 << 32)


@pytest.mark.parametrize("max_coalesce", [1, 64])
@pytest.mark.parametrize(
    "reason", ["source_numeric_nonfinite", "source_numeric_null_ambiguous"]
)
def test_production_native_real_refusal_receipt_exports_and_selects_by_offset(
    reason, max_coalesce
):
    """#57 x #61: a real generation manifest holding a real refused binding
    goes through ``audit.manifest_receipts`` -> export (JSONL and CSV) ->
    verify. The refused-binding receipt keeps the refusing transaction's own
    commit LSN, read independently from the slot, also when the generation
    that publishes it coalesces later transactions, and ``--since`` on the
    LSN axis selects it by exactly that offset."""
    import csv
    import io

    from smplcache import audit

    nonfinite = reason == "source_numeric_nonfinite"
    prepare = nonfinite_capable("items") if nonfinite else None
    with native(prepare=prepare, with_other=True) as s:
        conn, schema = s["conn"], s["schema"]
        items, other = f'"{schema}".items', f'"{schema}".other'
        s["worker"].max_coalesce = max_coalesce
        bad = "'NaN'" if nonfinite else "NULL"
        xids = [
            _committed_xid(conn, f"INSERT INTO {items} VALUES (51, 1, 3)"),
            _committed_xid(conn, f"INSERT INTO {items} VALUES (52, 1, {bad})"),
            _committed_xid(conn, f"INSERT INTO {other} VALUES (53, 2, 4)"),
        ]
        t1, t2, t3 = _slot_lsns(s, xids)
        assert t1 < t2 < t3
        start = s["authority"].view()[0]["generation"]
        manifests = []
        deadline = time.monotonic() + 30
        while s["worker"].poll():
            manifests.append(s["authority"].view()[0]["manifest"])
            assert time.monotonic() < deadline
        assert [m["generation"] for m in manifests] == list(
            range(start + 1, start + 1 + len(manifests))
        )
        [refusing] = [
            m
            for m in manifests
            if any(r.get("kind") == "unsupported" for r in m["receipts"])
        ]
        if max_coalesce == 1:
            assert refusing["offset"] == t2
        else:
            # T2 and T3 committed before the poll: one coalesced generation
            # publishes both, at T3's commit or later.
            assert refusing["offset"] >= t3 > t2
        relation = f"{schema}.items"
        expected = {
            (key, reason, relation, "amount", t2) for key in ("tenant-1", "tenant-2")
        }
        receipts = [r for m in manifests for r in audit.manifest_receipts(m)]
        assert {
            (r["key"], r["reason"], r["relation"], r["column"], r["offset"])
            for r in receipts
            if r.get("kind") == "unsupported"
        } == expected

        def unsupported(text, fmt):
            if fmt == "jsonl":
                blocks = [json.loads(line) for line in text.splitlines()]
                production = [
                    (b["receipt"]["cache_key"], b["receipt"]["production"])
                    for b in blocks
                    if b["type"] == "certificate" and "production" in b["receipt"]
                ]
            else:
                production = [
                    (json.loads(row["cache_key"]), json.loads(row["production"]))
                    for row in csv.DictReader(io.StringIO(text))
                    if row["type"] == '"certificate"' and row["production"]
                ]
            return {
                (key, p["reason"], p["relation"], p["column"], p["offset"])
                for key, p in production
                if p["kind"] == "unsupported"
            }

        for fmt in ("jsonl", "csv"):
            out = io.StringIO()
            exported = audit.export_certificates(receipts, out, format=fmt)
            assert exported["records"] == len(receipts)
            verified = audit.verify_certificates(
                io.StringIO(out.getvalue()), format=fmt
            )
            assert verified["head"] == exported["head"]
            assert unsupported(out.getvalue(), fmt) == expected
            for since, selected in ((t2, expected), (t2 + 1, set())):
                out = io.StringIO()
                exported = audit.export_certificates(
                    receipts, out, since=f"lsn:{lsn_text(since)}", format=fmt
                )
                verified = audit.verify_certificates(
                    io.StringIO(out.getvalue()), format=fmt
                )
                assert verified["head"] == exported["head"]
                assert unsupported(out.getvalue(), fmt) == selected
            # The retained history (commit receipts of the refusing
            # generation and its neighbours) exports and verifies too.
            history = s["authority"].view()[0]["history"]
            out = io.StringIO()
            exported = audit.export_certificates(history, out, format=fmt)
            assert exported["records"] == len(history)
            verified = audit.verify_certificates(
                io.StringIO(out.getvalue()), format=fmt
            )
            assert verified["head"] == exported["head"]


def _refused_at(s):
    """The distinct offsets at which the current generation's outputs were
    refused (callers bracket them with ``_wal_lsn`` taken around the
    refusing statement, an anchor independent of the producer)."""
    return sorted({cause[3] for cause in s["authority"].incident()["refused_outputs"]})


def _wal_lsn(conn):
    return parse_postgres_lsn(
        conn.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
    )


def _never_sixty(s, generation):
    """The database held 10 -> NaN -> 160. Nothing but 10 was ever
    published, and no read is served a value it never held."""
    doc = s["authority"].view()[0]
    assert doc["generation"] == generation
    assert doc["manifest"]["outputs"]["tenant-1"]["value"] == {(): Decimal(10)}
    result = _nan_read(s, "tenant-1")
    assert not result.hit and result.value is None, result


def test_production_native_finite_check_dropped_and_readded_in_the_backlog():
    """PR #61 review (HIGH): a finite CHECK dropped and re-added with the
    same text used to give back the same schema digest, so the WAL written
    while it was gone (a NaN, printed as null) was applied as SQL NULL and
    60, a value the database never held, was certified. The constraint oid
    is now part of the fingerprint: the schema has changed for good."""
    with native(prepare=_finite_checked) as s:
        worker = PostgresWorker(
            s["worker"].source, s["catalog"], s["publisher"], max_coalesce=1
        )
        generation = s["authority"].view()[0]["generation"]
        _check_dropped_nan_and_50(s)
        _nan_removed_check_readded(s)
        assert s["source"].inspect()[1] != s["identity"].schema
        with pytest.raises(ProductionError, match="^source_schema_changed$") as raised:
            worker.poll()
        assert not isinstance(raised.value, PostCommitError)
        _never_sixty(s, generation)
        doc = s["authority"].view()[0]
        assert (doc["status"], doc["reason"]) == ("blocked", "source_schema_changed")


def _check_dropped_and_updated_to_nan(s):
    """The owner's form: DROP CONSTRAINT and an UPDATE to NaN, one commit."""
    import psycopg

    items = f'"{s["schema"]}".items'
    with psycopg.connect(s["dsn"]) as writer:
        writer.execute(f"ALTER TABLE {items} DROP CONSTRAINT amount_ok")
        writer.execute(f"UPDATE {items} SET amount = 'NaN' WHERE id = 1")
        writer.commit()


def _nan_updated_check_readded(s):
    """The NaN is updated to a number and the identical CHECK re-added."""
    import psycopg

    items = f'"{s["schema"]}".items'
    with psycopg.connect(s["dsn"]) as writer:
        writer.execute(f"UPDATE {items} SET amount = 160 WHERE id = 1")
        writer.execute(
            f"ALTER TABLE {items} ADD CONSTRAINT amount_ok {FINITE_CHECK_SQL}"
        )
        writer.commit()


@pytest.mark.parametrize("write", ["insert", "update"])
def test_production_native_finite_check_dropped_while_a_peek_is_in_flight(write):
    """PR #61 review (HIGH) and owner review (P1), race form: right after the
    peek's ``health`` check, a concurrent backend drops the finite CHECK and
    commits a NaN (by INSERT with a 50, or by UPDATE), before the frontier is
    read. The identity is asserted again after the rows are read, so the
    batch is refused before anything is published or acknowledged (it used
    to commit a value the database never held and only then fail in
    acknowledge), and no read is served a certified value."""
    racing_write, restore = {
        "insert": (_check_dropped_nan_and_50, _nan_removed_check_readded),
        "update": (_check_dropped_and_updated_to_nan, _nan_updated_check_readded),
    }[write]
    with native(prepare=_finite_checked) as s:
        worker = s["worker"]
        generation = s["authority"].view()[0]["generation"]
        bound = dict(s["authority"].view()[0]["origin_ids"])
        confirmed = _confirmed_flush(s)
        real = worker.source.health
        fired = []

        def racing_health(identity, durable_offset, **kwargs):
            real(identity, durable_offset, **kwargs)
            if not fired:
                fired.append(True)
                racing_write(s)

        worker.source.health = racing_health
        try:
            with pytest.raises(
                ProductionError, match="^source_schema_changed$"
            ) as raised:
                worker.poll()
        finally:
            worker.source.health = real
        assert fired and not isinstance(raised.value, PostCommitError)
        # Nothing was published or acknowledged for the racing batch. #58's
        # origin checks (before and after the decode) passed: the origin
        # binding is intact, and the refusal is the schema witness's own.
        _never_sixty(s, generation)
        assert _confirmed_flush(s) == confirmed
        doc = s["authority"].view()[0]
        assert doc["origin_ids"] == bound
        assert (doc["status"], doc["reason"]) == ("blocked", "source_schema_changed")
        restore(s)
        _never_sixty(s, generation)
        with pytest.raises(ProductionError):
            worker.recover()
            worker.poll()
        _never_sixty(s, generation)


def test_production_native_finite_check_dropped_during_the_visibility_wait():
    """PR #61 review 4 (finding 1, mutant M03): the schema witness runs after
    the visibility wait, so a schema change made while the worker waits for
    its batch to become visible is seen. Here the wait itself is the window:
    during it a concurrent backend drops the finite CHECK and commits a NaN,
    then the batch becomes visible. The witness refuses the batch with
    ``source_schema_changed``; nothing is applied, published or
    acknowledged. Checking the schema before the wait passes it instead."""
    import psycopg

    with native(prepare=_finite_checked) as s:
        conn, items = s["conn"], f'"{s["schema"]}".items'
        worker = s["worker"]
        generation = s["authority"].view()[0]["generation"]
        before = s["authority"].view()[0]["manifest"]
        # The batch: a NULL that the finite CHECK makes an exact SQL NULL.
        conn.execute(f"INSERT INTO {items} VALUES (5, 1, NULL)")
        confirmed = _confirmed_flush(s)
        real = worker.source._await_visible
        waited = []

        def drop_during_wait(peek_conn, xids):
            if not waited:
                waited.append(list(xids))
                with psycopg.connect(s["dsn"]) as writer:
                    writer.execute("SET lock_timeout = '10s'")
                    writer.execute(f"ALTER TABLE {items} DROP CONSTRAINT amount_ok")
                    writer.execute(f"UPDATE {items} SET amount = 'NaN' WHERE id = 1")
                    writer.commit()
            real(peek_conn, xids)

        worker.source._await_visible = drop_during_wait
        try:
            with pytest.raises(
                ProductionError, match="^source_schema_changed$"
            ) as raised:
                worker.poll()
        finally:
            worker.source._await_visible = real
        assert waited and waited[0], "the wait was not reached with the batch"
        assert not isinstance(raised.value, PostCommitError)
        doc = s["authority"].view()[0]
        assert doc["generation"] == generation
        assert doc["manifest"] == before
        assert (doc["status"], doc["reason"]) == ("blocked", "source_schema_changed")
        assert _confirmed_flush(s) == confirmed
        result = _nan_read(s, "tenant-1")
        assert not result.hit and result.value is None, result


def test_production_native_null_in_an_unread_numeric_column_keeps_the_binding():
    """PR #61 review: SUM(amount) over a NOT NULL amount is not refused by a
    NULL in ``note_qty``, a nullable numeric column it never reads; in the
    new image or (REPLICA IDENTITY FULL) in the old image."""

    def prepare(conn, schema):
        conn.execute(f'ALTER TABLE "{schema}".items ALTER COLUMN amount SET NOT NULL')
        conn.execute(f'ALTER TABLE "{schema}".items ADD COLUMN note_qty NUMERIC')

    with native(prepare=prepare) as s:
        conn, items = s["conn"], f'"{s["schema"]}".items'
        relation = f'{s["schema"]}.items'
        report = s["catalog"].numeric_report()
        assert report["numeric_columns"] == {
            relation: {
                "not_null": ["amount"],
                "finite_check": [],
                "ambiguous": ["note_qty"],
            }
        }
        assert [w["rule"] for w in report["warnings"]] == ["old_image_null"] * 2
        # New image: a SQL NULL, then a NaN, in the unread column.
        conn.execute(f"INSERT INTO {items} VALUES (3, 1, 5, NULL), (4, 1, 1, 2)")
        conn.execute(f"UPDATE {items} SET note_qty = 'NaN' WHERE id = 4")
        catch_up(s)
        assert_oracle(s)
        # Old image: wal2json prints the NaN row's note_qty as null.
        conn.execute(f"UPDATE {items} SET amount = 3 WHERE id = 4")
        conn.execute(f"DELETE FROM {items} WHERE id = 1")
        catch_up(s)
        assert_oracle(s)
        manifest = s["authority"].view()[0]["manifest"]
        assert all(o["valid"] for o in manifest["outputs"].values())
        assert _nan_read(s, "tenant-1").value == {(): Decimal(8)}
        # The column it reads is still guarded.
        before = _wal_lsn(conn)
        conn.execute(f"UPDATE {items} SET amount = 'NaN' WHERE id = 4")
        after = _wal_lsn(conn)
        catch_up(s)
        result = _nan_read(s, "tenant-1")
        assert result.reason == "output_invalidated"
        [refused_at] = _refused_at(s)
        assert before < refused_at <= after
        assert result.detail == {
            "reason": "source_numeric_nonfinite",
            "relation": relation,
            "column": "amount",
            "offset": refused_at,
        }


def test_production_native_run_renews_to_the_configured_lease_ttl():
    """PR #61 review: ``run`` renewed to Authority.renew's 30 s whatever
    ``lease_ttl_ms`` said."""
    with native() as s:
        authority = s["publisher"].authority
        worker = PostgresWorker(
            s["worker"].source, s["catalog"], s["publisher"], lease_ttl_ms=120_000
        )
        authority.renew(s["publisher"].lease, 1000)
        polls = []
        worker.run(
            lambda: bool(polls) or polls.append(1) is not None, poll_seconds=0.01
        )
        doc, now = authority.view()
        assert 100_000 < doc["expires"] - now <= 120_000


def test_production_native_cli_check_and_bootstrap_report_ambiguous_columns(
    tmp_path, capsys
):
    """PR #61 review: operators see, before and at bootstrap, each binding a
    NULL can refuse; and the documented recovery (drop the slot, bootstrap
    again) works through the CLI."""
    import psycopg

    from smplcache import production_cli

    with native(bootstrap=False) as s:
        schema, namespace = s["schema"], s["namespace"] + "-cli"
        relation = f"{schema}.items"
        config = tmp_path / "worker.json"
        config.write_text(
            json.dumps(
                {
                    "namespace": namespace,
                    "source_id": "pg",
                    "slot": s["slot"],
                    "policy_version": "native-grants-v1",
                    "postgres_dsn_env": "SMPL_TEST_PG_DSN",
                    "redis_url_env": "SMPL_TEST_REDIS_URL",
                    "redis_cluster": False,
                    "limits": {},
                    "bindings": [
                        {
                            "key": "tenant-1",
                            "sql": f"SELECT SUM(amount) FROM {relation} WHERE tenant_id = current_setting('app.tenant_id')::int",
                            "context": {"app.tenant_id": 1},
                        },
                        {
                            "key": "rows",
                            "sql": f"SELECT COUNT(*) FROM {relation} WHERE tenant_id = current_setting('app.tenant_id')::int",
                            "context": {"app.tenant_id": 1},
                        },
                    ],
                }
            ),
            encoding="utf-8",
        )

        def cli(command):
            code = production_cli.main([command, "--config", str(config)])
            return code, json.loads(capsys.readouterr().out)

        warning = {
            "key": "tenant-1",
            "relation": relation,
            "column": "amount",
            "rule": "source_numeric_null_ambiguous",
            "warning": NULL_AMBIGUOUS_WARNING,
        }
        try:
            code, checked = cli("check")
            assert code == 0, checked
            assert checked["numeric_columns"] == {
                relation: {"not_null": [], "finite_check": [], "ambiguous": ["amount"]}
            }
            # COUNT(*) does not read ``amount``: only the SUM is warned
            # about the numeric rule. Both get the old-image warning.
            old_image = [
                {
                    "key": key,
                    "relation": relation,
                    "columns": ["amount"],
                    "rule": "old_image_null",
                    "warning": OLD_IMAGE_NULL_WARNING,
                }
                for key in ("rows", "tenant-1")
            ]
            assert checked["warnings"] == [warning, *old_image]
            code, receipt = cli("bootstrap")
            assert code == 0, receipt
            assert receipt["generation"] == 1
            assert receipt["warnings"] == [warning, *old_image]
            # A second bootstrap of the same namespace needs the slot gone.
            code, refused = cli("bootstrap")
            assert code == 1 and refused["status"] == "origin_required", refused
            s["conn"].execute("SELECT pg_drop_replication_slot(%s)", (s["slot"],))
            code, receipt = cli("bootstrap")
            assert code == 0 and receipt["generation"] == 2, receipt
            code, incident = cli("incident")
            assert code == 0 and incident["refused_outputs"] == []
        finally:
            with psycopg.connect(s["dsn"], autocommit=True) as cleanup:
                cleanup.execute(
                    "DELETE FROM smplcache_control WHERE namespace=%s", (namespace,)
                )
            s["client"].delete(RedisMirror(s["client"], namespace).prefix + "current")


def test_production_native_update_of_a_row_holding_null_is_refused_by_name():
    """PR #61 review (d): with a finite CHECK a NULL insert is exact, but
    wal2json omits a NULL column from the REPLICA IDENTITY FULL old image, so
    the UPDATE of that row is refused by the runtime (as before this
    change). The cause is now durable and reported, and ``check`` warns."""
    with native(prepare=_finite_checked) as s:
        conn, items = s["conn"], f'"{s["schema"]}".items'
        assert [w["rule"] for w in s["catalog"].numeric_report()["warnings"]] == [
            "old_image_null"
        ] * 2
        conn.execute(f"INSERT INTO {items} VALUES (3, 1, NULL), (4, 1, 5)")
        catch_up(s)
        assert_oracle(s)
        before = _wal_lsn(conn)
        conn.execute(f"UPDATE {items} SET amount = 7 WHERE id = 3")
        after = _wal_lsn(conn)
        catch_up(s)
        conn.execute(f"INSERT INTO {items} VALUES (8, 2, 1)")
        catch_up(s)
        result = _nan_read(s, "tenant-1")
        assert (result.hit, result.reason) == (False, "output_invalidated")
        reason = result.detail["reason"]
        [refused_at] = _refused_at(s)
        assert before < refused_at <= after
        assert result.detail == {"reason": reason, "offset": refused_at}
        assert reason in ("context_column_changed", "schema_evolution")
        assert reason in OLD_IMAGE_NULL_WARNING
        assert s["authority"].incident()["refused_outputs"] == [
            [reason, None, None, refused_at, 2]
        ]


def test_production_native_commit_visibility_wait_sees_an_open_transaction():
    """A transaction still in progress is not complete in a new snapshot; the
    wait refuses it by name once its bound passes, and admits it once it has
    committed. (A decoded commit is invisible like this while it waits for a
    synchronous standby.)"""
    import psycopg

    from smplcache.production_postgres import COMMIT_NOT_VISIBLE, xid_completed

    with native() as s:
        source = s["worker"].source
        with psycopg.connect(s["dsn"]) as holder:
            xid = holder.execute("SELECT pg_current_xact_id()::text").fetchone()[0]
            xid32 = int(xid) & 0xFFFFFFFF
            with source.connection(autocommit=True) as conn:
                snapshot = conn.execute(
                    "SELECT pg_current_snapshot()::text"
                ).fetchone()[0]
                assert not xid_completed(xid32, snapshot), (xid, snapshot)
                started = time.monotonic()
                with pytest.raises(ProductionError, match=f"^{COMMIT_NOT_VISIBLE}$"):
                    source._await_visible(conn, [xid32])
                assert time.monotonic() - started >= 0.9
                holder.commit()
                source._await_visible(conn, [xid32])


@pytest.mark.parametrize("transactions", [1, 4])
def test_production_native_peek_publishes_nothing_before_its_commits_are_visible(
    transactions,
):
    """The schema re-check after a peek only covers the decoded commits once
    they are visible; until then the poll refuses transiently: no
    publication, no acknowledgement, no block, and the next poll applies it."""
    from smplcache.production_postgres import COMMIT_NOT_VISIBLE

    with native() as s:
        worker, items = s["worker"], f'"{s["schema"]}".items'
        generation = s["authority"].view()[0]["generation"]
        confirmed = _confirmed_flush(s)
        expected_xids = []
        for row_id in range(3, 3 + transactions):
            xid = (
                s["conn"]
                .execute(
                    f"INSERT INTO {items} VALUES (%s, 1, 5)"
                    " RETURNING pg_current_xact_id()::text",
                    (row_id,),
                )
                .fetchone()[0]
            )
            expected_xids.append(int(xid) & 0xFFFFFFFF)
        seen = []

        def invisible(conn, xids):
            seen.append(list(xids))
            raise ProductionError(COMMIT_NOT_VISIBLE)

        worker.source._await_visible = invisible
        try:
            with pytest.raises(ProductionError, match=f"^{COMMIT_NOT_VISIBLE}$"):
                worker.poll()
        finally:
            del worker.source._await_visible
        # A peek can coalesce multiple commits, including empty transactions
        # from unrelated tables. Check that the visibility gate receives our
        # actual transaction IDs, not that the entire decoded batch has one ID.
        assert len(seen) == 1
        assert all(type(xid) is int for xid in seen[0])
        assert set(expected_xids).issubset(seen[0])
        doc = s["authority"].view()[0]
        assert doc["generation"] == generation and doc["status"] == "ready"
        assert _confirmed_flush(s) == confirmed
        catch_up(s)
        assert_oracle(s)
        assert s["authority"].view()[0]["generation"] > generation


def _count_fetches(monkeypatch):
    """Record, per server-side cursor fetch, (rows, payload bytes received):
    the payload is the first column, as the snapshot query returns it."""
    import psycopg

    real = psycopg.ServerCursor._fetch_gen
    fetches = []

    def counting(self, num):
        recs = yield from real(self, num)
        fetches.append(
            (len(recs), sum(len(r[0].encode()) for r in recs if r and r[0] is not None))
        )
        return recs

    monkeypatch.setattr(psycopg.ServerCursor, "_fetch_gen", counting)
    return fetches


def _with_note(conn, schema):
    _with_note_on(conn, schema, "items")


def _with_note_on(conn, schema, table):
    conn.execute(f'ALTER TABLE "{schema}".{table} ADD COLUMN note TEXT COLLATE "C"')


def test_production_native_snapshot_fetch_never_exceeds_the_byte_budget(monkeypatch):
    """PR #61 owner review (P1): a 2000-row fetch used to bring every row of
    the batch to the client before the cumulative byte check ran. Rows each
    far below ``max_bytes`` but together far above it are now cut by the
    server: the client receives at most the remaining budget, then refuses."""
    budget = 64 * 1024
    with native(
        prepare=_with_note, bootstrap=False, limits=Limits(max_bytes=budget)
    ) as s:
        s["conn"].execute(
            f'INSERT INTO "{s["schema"]}".items'
            " SELECT g, 1, g, repeat('x', 4000) FROM generate_series(3, 42) g"
        )
        fetches = _count_fetches(monkeypatch)
        with pytest.raises(ProductionError, match="^snapshot_bytes_limit$"):
            s["worker"].bootstrap()
        received = sum(size for _, size in fetches)
        # 40 rows of ~4 KB (160 KB) exist; no numeric below 1e-6, so the
        # envelope is the budget itself.
        assert 0 < received <= budget, fetches
        assert s["authority"].view()[0]["manifest"] is None
        # #58's failed-bootstrap path ran: the slot this attempt created is
        # dropped and its claim lock released, so a bootstrap within the
        # budget can follow at once under the same slot name.
        assert not _slot_exists(s)
        s["conn"].execute(f'DELETE FROM "{s["schema"]}".items WHERE id > 2')
        s["worker"].bootstrap()
        assert _slot_exists(s)
        assert_oracle(s)


def test_production_native_later_relation_fetches_only_the_remaining_budget(
    monkeypatch,
):
    """PR #61 review 4 (finding 3, mutant M13): with two bound relations in
    one snapshot, the server-side bound of the later relation is what the
    snapshot may still accept, not ``max_bytes`` again. ``items`` (read first)
    takes most of the budget; what ``other`` brings to the client stays
    within the rest, so all fetches together stay within the budget."""
    import psycopg

    budget = 64 * 1024

    def prepare(conn, schema):
        for table in ("items", "other"):
            _with_note_on(conn, schema, table)

    with native(
        prepare=prepare,
        bootstrap=False,
        limits=Limits(max_bytes=budget),
        with_other=True,
    ) as s:
        schema = s["schema"]
        s["conn"].execute(
            f'INSERT INTO "{schema}".items'
            " SELECT g, 1, g, repeat('x', 4000) FROM generate_series(3, 14) g"
        )
        s["conn"].execute(
            f'INSERT INTO "{schema}".other'
            " SELECT g, 1, g, repeat('y', 4000) FROM generate_series(2, 41) g"
        )
        real = psycopg.ServerCursor._fetch_gen
        per_cursor: dict = {}

        def counting(self, num):
            recs = yield from real(self, num)
            per_cursor.setdefault(id(self), []).append(
                sum(len(r[0].encode()) for r in recs if r and r[0] is not None)
            )
            return recs

        monkeypatch.setattr(psycopg.ServerCursor, "_fetch_gen", counting)
        with pytest.raises(ProductionError, match="^snapshot_bytes_limit$"):
            s["worker"].bootstrap()
        first, later = (sum(sizes) for sizes in per_cursor.values())
        # ``items`` alone (12 rows of ~4 KB) is within the budget and uses
        # most of it; ``other`` (40 rows of ~4 KB) alone would fill it again.
        assert budget // 2 < first <= budget
        assert 0 < later <= budget - first, (first, later)
        assert s["authority"].view()[0]["manifest"] is None
        assert not _slot_exists(s)


def test_production_native_lease_lost_during_snapshot_drops_the_slot():
    """A lease lost while the snapshot is read (the first renewal between
    fetched rows is refused) fails the bootstrap by the lease reason through
    #58's failed-bootstrap path: nothing published or acknowledged, the slot
    dropped, the claim lock released."""
    with native(bootstrap=False) as s:
        publisher = s["publisher"]
        publisher.authority.release(publisher.lease)
        with pytest.raises(ProductionError, match="^stale_or_expired_owner$"):
            s["worker"].bootstrap()
        assert s["authority"].view()[0]["manifest"] is None
        assert not _slot_exists(s)
        # The claim lock is free: another bootstrap of the slot can take it.
        claim = s["worker"].source._claim_slot()
        claim.close()


def test_production_native_origin_filter_runs_before_the_numeric_guard():
    """#58 with the numeric guard: a transaction under the namespace's bound
    control origin is filtered by identifier before the guard sees it, so a
    NULL it writes into the ambiguous nullable ``amount`` refuses nothing;
    the same NULL from a source session refuses the binding by name, with
    the origin binding unchanged."""
    from smplcache.production import control_origin_name

    with native() as s:
        conn, items = s["conn"], f'"{s["schema"]}".items'
        oid = conn.execute(
            "SELECT oid::text FROM pg_database WHERE datname=current_database()"
        ).fetchone()[0]
        bound = dict(s["authority"].view()[0]["origin_ids"])
        name = control_origin_name(oid, s["namespace"])
        assert name in bound
        _write_under_origin(s, name, f"UPDATE {items} SET amount=NULL WHERE id=1")
        conn.execute(f"UPDATE {items} SET amount=25 WHERE id=2")
        catch_up(s)
        manifest = s["authority"].view()[0]["manifest"]
        assert all(o["valid"] for o in manifest["outputs"].values()), manifest
        assert _nan_read(s, "tenant-1").value == {(): Decimal(10)}
        assert _nan_read(s, "tenant-2", tenant=2).value == {(): Decimal(25)}
        conn.execute(f"UPDATE {items} SET amount=NULL WHERE id=2")
        catch_up(s)
        doc = s["authority"].view()[0]
        result = _nan_read(s, "tenant-2", tenant=2)
        assert (result.hit, result.reason) == (False, "output_invalidated")
        assert result.detail["reason"] == "source_numeric_null_ambiguous"
        # Every binding reading ``amount`` is refused by that one source NULL
        # (the rule is per column read, whatever row it is in), by the same
        # cause; the namespace stays ready and the origin binding unchanged.
        assert doc["manifest"]["outputs"]["tenant-1"]["refusal"] == result.detail
        assert doc["origin_ids"] == bound and doc["status"] == "ready"


def test_production_native_small_snapshot_rows_come_in_few_round_trips(monkeypatch):
    with native(bootstrap=False) as s:
        s["conn"].execute(
            f'INSERT INTO "{s["schema"]}".items'
            " SELECT g, 1 + g % 2, g FROM generate_series(3, 4502) g"
        )
        fetches = _count_fetches(monkeypatch)
        s["worker"].bootstrap()
        # 4502 rows in batches of 2000 (2000 + 2000 + 502, and at most one
        # empty fetch that ends it), not one round trip per row.
        assert sum(rows for rows, _ in fetches) == 4502
        assert [rows for rows, _ in fetches][:3] == [2000, 2000, 502]
        assert len(fetches) <= 4
        assert_oracle(s)


def test_production_native_snapshot_byte_count_is_a_lower_bound_of_the_exact_one():
    """The server's running count never exceeds the client's exact
    accounting (``len(encode(row))``) at any prefix, so the server bound never
    refuses a snapshot that accounting (and main) accepts. Covers the one
    value whose exact encoding can be shorter than PostgreSQL's text: a
    numeric below 1e-6, which Python prints in exponent form."""
    import json as json_module

    from smplcache.production import encode
    from smplcache.production_postgres import snapshot_rows_sql

    values = [
        "10",
        "-7",
        "12.340",
        "0.000001",
        "0.0000001",
        "-0.00000000000000000001",
        "0.000000000000000000000000000001",
        "0." + "0" * 60,
        "0." + "0" * 80 + "1" + "0" * 40,
        "1" + "0" * 60,
        "NaN",
        "Infinity",
        "-Infinity",
        None,
    ]
    notes = ["plain", 'quote " and \\ backslash', "line\nbreak\ttab\x01", "é€😀", ""]

    with native(prepare=_with_note, bootstrap=False) as s:
        items = f'"{s["schema"]}".items'
        for i, amount in enumerate(values):
            s["conn"].execute(
                f"INSERT INTO {items} VALUES (%s, 1, %s::numeric, %s)",
                (100 + i, amount, notes[i % len(notes)] if i % 3 else None),
            )
        query = snapshot_rows_sql(f'{s["schema"]}.items', ["amount"])

        def run(budget):
            return (
                s["conn"]
                .execute(query, {"row_max": 1 << 20, "budget": budget})
                .fetchall()
            )

        exact = []
        for payload, big, over in run(1 << 40):
            assert not big and not over
            value = json_module.loads(payload, parse_float=Decimal)
            if value["amount"] in ("NaN", "Infinity", "-Infinity"):
                value["amount"] = None
            exact.append(len(encode(value).encode()))
        cumulative = [sum(exact[: i + 1]) for i in range(len(exact))]
        for i, allowed in enumerate(cumulative):
            # With the budget at exactly the exact total of the first i+1
            # rows, the server cuts none of them.
            assert not any(over for _, _, over in run(allowed)[: i + 1]), i
        # The plan is a running sum over the scan: no sort.
        plan = "\n".join(
            r[0]
            for r in s["conn"].execute(
                sql_explain(query), {"row_max": 1 << 20, "budget": 1}
            )
        )
        assert "WindowAgg" in plan and "Sort" not in plan, plan


def sql_explain(query):
    from psycopg import sql

    return sql.SQL("EXPLAIN ") + query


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

        def recording(identity, offset, owner=None, **kwargs):
            checks.append(owner)
            try:
                real(identity, offset, owner, **kwargs)
            except ProductionError as exc:
                refusals.append(str(exc))
                raise

        source.health = recording
        worker_health = s["worker"].source.health

        def worker_recording(identity, offset, owner=None, **kwargs):
            checks.append(owner)
            try:
                worker_health(identity, offset, owner, **kwargs)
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


@pytest.mark.parametrize(
    "query",
    [
        "SELECT flag, COUNT(*) FROM {items} GROUP BY flag",
        # The preflight sample row (id=0, flag=false) fails these predicates,
        # so only the declared column types can refuse the boolean key.
        "SELECT flag, COUNT(*) FROM {items} WHERE flag = true GROUP BY flag",
        "SELECT flag, COUNT(*) FROM {items} WHERE id > 0 GROUP BY flag",
        "SELECT COUNT(DISTINCT flag) FROM {items} WHERE id > 0",
    ],
)
def test_production_native_unsupported_shape_refused_before_slot_creation(query):
    def prepare(conn, schema):
        conn.execute(f'ALTER TABLE "{schema}".items ADD COLUMN flag BOOLEAN')
        conn.execute(f'UPDATE "{schema}".items SET flag = (id = 1)')

    with native(prepare=prepare, bootstrap=False) as s:
        parsed = parse_sql(
            query.format(items=s["schema"] + ".items"),
            dialect="postgres",
        )
        assert parsed.is_supported and parsed.shape is not None
        catalog = RuntimeCatalog(
            [Binding("flags", parsed.shape, ReadContext({}, source_id="pg"))]
        )
        slot = "smplp_pre_" + uuid.uuid4().hex[:12]
        namespace = "production-" + slot
        source = PostgresSource(s["dsn"], slot, catalog.relations)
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
        try:
            lease = authority.acquire(identity, "preflight-owner", 300_000)
            publisher = Publisher(
                authority, identity, lease, RedisMirror(s["client"], namespace)
            )
            with pytest.raises(
                ProductionError, match="query_source_type_or_column_mismatch"
            ):
                PostgresWorker(source, catalog, publisher).bootstrap()
            assert authority.view()[0]["manifest"] is None
            assert (
                s["conn"]
                .execute(
                    "SELECT count(*) FROM pg_replication_slots WHERE slot_name=%s",
                    (slot,),
                )
                .fetchone()[0]
                == 0
            )
        finally:
            authority.close()
            source.close()
            with __import__("psycopg").connect(s["dsn"], autocommit=True) as cleanup:
                cleanup.execute(
                    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=%s",
                    (slot,),
                )
                cleanup.execute(
                    "DELETE FROM smplcache_control WHERE namespace=%s", (namespace,)
                )


def test_production_native_c_collation_utf8_order_and_grouping_match_postgres():
    from smplcache import AggregateCache, TopKCache

    values = [
        "",
        " ",
        "abc",
        "abc ",
        "abc  ",
        "Abc",
        "café",
        "cafe",
        "café",
        "é",
        "z",
        "￿",
        "\U0001f600",
        "日本",
    ]

    def prepare(conn, schema):
        conn.execute(
            f'CREATE TABLE "{schema}".words (id INTEGER PRIMARY KEY, txt TEXT COLLATE "C")'
        )
        for index, value in enumerate(values + values[:5]):
            conn.execute(
                f'INSERT INTO "{schema}".words VALUES (%s, %s)', (index, value)
            )

    with native(prepare=prepare, bootstrap=False) as s:
        conn, schema = s["conn"], s["schema"]
        assert conn.execute("SHOW server_encoding").fetchone()[0] == "UTF8"
        rows = [
            {"id": i, "txt": t}
            for i, t in conn.execute(
                f'SELECT id, txt FROM "{schema}".words ORDER BY id'
            ).fetchall()
        ]
        for direction in ("ASC", "DESC"):
            native_order = [
                r[0]
                for r in conn.execute(
                    f'SELECT id FROM "{schema}".words ORDER BY txt COLLATE "C" {direction}, id ASC'
                ).fetchall()
            ]
            parsed = parse_sql(
                f"SELECT id, txt FROM {schema}.words ORDER BY txt {direction}, id ASC LIMIT {len(rows)}",
                dialect="postgres",
                unique_key=("id",),
                text_profile="postgres_c",
            )
            assert parsed.is_supported, parsed.reason
            cache = TopKCache.from_rows(parsed.shape, rows)
            assert [cache.values[i][0] for i in sorted(cache.values)] == native_order
        grouped = dict(
            conn.execute(
                f'SELECT txt, count(*) FROM "{schema}".words GROUP BY txt'
            ).fetchall()
        )
        parsed = parse_sql(
            f"SELECT txt, COUNT(*) FROM {schema}.words GROUP BY txt",
            dialect="postgres",
            text_profile="postgres_c",
        )
        assert parsed.is_supported, parsed.reason
        assert dict(AggregateCache.from_rows(parsed.shape, rows).values) == grouped
        assert grouped["abc"] == 2 and grouped["abc "] == 2 and grouped["café"] == 1
        distinct = parse_sql(
            f"SELECT COUNT(DISTINCT txt) FROM {schema}.words",
            dialect="postgres",
            text_profile="postgres_c",
        )
        assert AggregateCache.from_rows(distinct.shape, rows).values == {
            (): conn.execute(
                f'SELECT count(DISTINCT txt) FROM "{schema}".words'
            ).fetchone()[0]
        }


def test_production_native_cli_binds_c_collation_text_end_to_end():
    """The CLI path (config -> prepare -> worker) serves "C" text bindings."""
    from smplcache import production_cli

    values = ["café", "cafe", "café", "abc", "abc ", "abc  ", "", "é", "日本"]

    def prepare(conn, schema):
        conn.execute(
            f'CREATE TABLE "{schema}".words (id INTEGER PRIMARY KEY, txt TEXT COLLATE "C")'
        )
        conn.execute(f'ALTER TABLE "{schema}".words REPLICA IDENTITY FULL')
        for index, value in enumerate(values):
            conn.execute(
                f'INSERT INTO "{schema}".words VALUES (%s, %s)', (index, value)
            )

    with native(prepare=prepare, bootstrap=False) as s:
        conn, schema = s["conn"], s["schema"]
        slot = "smplp_cli_" + uuid.uuid4().hex[:12]
        namespace = "production-" + slot
        config = {
            "namespace": namespace,
            "source_id": "pg",
            "slot": slot,
            "policy_version": "native-grants-v1",
            "postgres_dsn_env": "SMPL_TEST_PG_DSN",
            "redis_url_env": "SMPL_TEST_REDIS_URL",
            "redis_cluster": False,
            "limits": {},
            "bindings": [
                {
                    "key": "distinct",
                    "sql": f"SELECT COUNT(DISTINCT txt) FROM {schema}.words",
                    "context": {},
                },
                {
                    "key": "grouped",
                    "sql": f"SELECT txt, COUNT(*) FROM {schema}.words GROUP BY txt",
                    "context": {},
                },
            ],
        }
        source, catalog, identity, authority, mirror = production_cli.prepare(config)
        try:
            # Only the binding that keys text values needs the "C" profile;
            # the grouped one keeps the shape (and fingerprint) it always had.
            assert [b.shape.distinct_text_profile for b in catalog.bindings] == [
                "postgres_c",
                None,
            ]
            lease = authority.acquire(identity, "cli-owner", 300_000)
            worker = PostgresWorker(
                source, catalog, Publisher(authority, identity, lease, mirror)
            )
            worker.bootstrap()
            context = catalog.bindings[0].context.digest
            reader = Reader(
                authority,
                identity,
                TokenAuthority(b"native-test-key-only" * 2, namespace),
                mirror,
                # The final catalog prepare bound: the identity was built
                # from it, so the scope check accepts exactly it.
                source.authorizer(
                    identity, {s["subject"]: frozenset({context})}, authority, catalog
                ),
            )

            def check():
                token = reader.tokens.issue(
                    identity,
                    subject=s["subject"],
                    context=context,
                    policy_epoch=authority.view()[0]["policy_epoch"],
                )
                distinct = reader.read("distinct", token)
                assert distinct.hit, distinct.reason
                assert distinct.value == {
                    (): conn.execute(
                        f'SELECT count(DISTINCT txt) FROM "{schema}".words'
                    ).fetchone()[0]
                }
                grouped = reader.read("grouped", token)
                assert grouped.hit, grouped.reason
                assert dict(grouped.value) == dict(
                    conn.execute(
                        f'SELECT txt, count(*) FROM "{schema}".words GROUP BY txt'
                    ).fetchall()
                )
                return grouped.value

            before = check()
            assert before["café"] == 2 and before["abc"] == 1 and before["abc "] == 1
            conn.execute(
                f"INSERT INTO \"{schema}\".words VALUES (100, 'abc '), (101, 'café')"
            )
            conn.execute(f"UPDATE \"{schema}\".words SET txt = 'abc  ' WHERE id = 3")
            conn.execute(f'DELETE FROM "{schema}".words WHERE id = 1')
            deadline = time.monotonic() + 30
            while worker.poll():
                assert time.monotonic() < deadline
            after = check()
            assert after["café"] == 3 and after["abc "] == 2 and after["abc  "] == 2
            assert "abc" not in after and "cafe" not in after
        finally:
            authority.close()
            source.close()
            mirror.client.delete(mirror.prefix + "current")
            mirror.client.close()
            with __import__("psycopg").connect(s["dsn"], autocommit=True) as cleanup:
                cleanup.execute(
                    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=%s",
                    (slot,),
                )
                cleanup.execute(
                    "DELETE FROM smplcache_control WHERE namespace=%s", (namespace,)
                )


def test_production_native_cli_identity_matches_bindings_bound_without_a_profile():
    """The CLI worker must be able to take over a namespace bound elsewhere.

    The worker container is started on a namespace this process bootstrapped
    from the same SQL through ``parse_sql``; a different catalog fingerprint is
    ``identity_mismatch_requires_new_namespace``.
    """
    from smplcache import production_cli

    with native() as s:
        config = {
            "namespace": s["namespace"],
            "source_id": "pg",
            "slot": s["slot"],
            "policy_version": "native-grants-v1",
            "postgres_dsn_env": "SMPL_TEST_PG_DSN",
            "redis_url_env": "SMPL_TEST_REDIS_URL",
            "redis_cluster": False,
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
        source, catalog, identity, authority, mirror = production_cli.prepare(config)
        try:
            assert catalog.fingerprint == s["catalog"].fingerprint
            assert identity == s["identity"]
            # The takeover the container performs: same namespace, new owner.
            s["authority"].release(s["publisher"].lease)
            lease = authority.acquire(identity, "cli-owner", 300_000)
            worker = PostgresWorker(
                source, catalog, Publisher(authority, identity, lease, mirror)
            )
            worker.recover()
            s["conn"].execute(f'UPDATE "{s["schema"]}".items SET amount=amount+51')
            deadline = time.monotonic() + 30
            while authority.view()[0]["manifest"]["outputs"]["tenant-1"]["value"] != {
                (): Decimal(61)
            }:
                worker.poll()
                assert time.monotonic() < deadline
        finally:
            authority.close()
            source.close()
            mirror.client.close()


def _slot_exists(stack):
    return (
        stack["conn"]
        .execute(
            "SELECT 1 FROM pg_replication_slots WHERE slot_name=%s", (stack["slot"],)
        )
        .fetchone()
        is not None
    )


def test_production_native_bootstrap_failure_after_slot_creation_drops_the_slot():
    """SUC-1: a refusal after CREATE_REPLICATION_SLOT must not pin WAL."""
    with native(bootstrap=False) as s:
        s["conn"].execute(f'ALTER TABLE "{s["schema"]}".items ADD COLUMN extra INT')
        with pytest.raises(ProductionError, match="snapshot_schema_changed"):
            s["worker"].bootstrap()
        assert not _slot_exists(s)


def test_production_native_bootstrap_publish_refusal_drops_the_slot():
    with native(bootstrap=False) as s:

        def refuse(*args, **kwargs):
            raise ProductionError("injected_publish_refusal")

        s["catalog"].bootstrap = refuse
        with pytest.raises(ProductionError, match="injected_publish_refusal"):
            s["worker"].bootstrap()
        assert not _slot_exists(s)
        # The next attempt starts clean and succeeds.
        del s["catalog"].bootstrap
        s["worker"].bootstrap()
        assert _slot_exists(s)
        assert_oracle(s)


def test_production_native_slot_taken_between_lookup_and_create_is_refused(
    monkeypatch, caplog
):
    """Review 1 of #63 (finding 4): a creator not under this database's
    claim lock (another database: the lock is per database, slot names are
    not) takes the name between the lookup and CREATE_REPLICATION_SLOT. The
    duplicate-object reply is definite (this command created nothing), so
    it is refused by name and the other creator's slot is kept, unreported."""
    import logging

    import psycopg
    from psycopg.conninfo import conninfo_to_dict

    admin = os.environ["SMPL_TEST_PG_DSN"]
    with (
        scratch_database() as (dsn, _),
        _env(monkeypatch, dsn),
        native(bootstrap=False) as s,
    ):
        source = s["worker"].source
        real = source._slot_exists
        calls = []

        def lookup_then_race():
            found = real()
            calls.append(found)
            if len(calls) == 1:
                with psycopg.connect(admin, autocommit=True) as other:
                    other.execute(
                        "SELECT pg_create_logical_replication_slot(%s, 'wal2json')",
                        (s["slot"],),
                    )
            return found

        monkeypatch.setattr(source, "_slot_exists", lookup_then_race)
        try:
            with caplog.at_level(logging.WARNING):
                with pytest.raises(ProductionError, match="^bootstrap_slot_exists$"):
                    s["worker"].bootstrap()
            assert calls[0] is False
            assert not [
                r for r in caplog.records if "bootstrap_slot_leaked" in r.getMessage()
            ]
            with psycopg.connect(admin, autocommit=True) as other:
                row = other.execute(
                    "SELECT database, active FROM pg_replication_slots"
                    " WHERE slot_name=%s",
                    (s["slot"],),
                ).fetchone()
            assert row is not None and row[1] is False
            assert row[0] == conninfo_to_dict(admin).get("dbname", "postgres")
            assert s["authority"].view()[0]["manifest"] is None
        finally:
            with psycopg.connect(admin, autocommit=True) as other:
                other.execute(
                    "SELECT pg_drop_replication_slot(slot_name)"
                    " FROM pg_replication_slots WHERE slot_name=%s",
                    (s["slot"],),
                )


def test_production_native_bootstrap_failure_keeps_a_preexisting_slot(caplog):
    """A slot already there when a bootstrap looks (under its claim lock) is
    never this attempt's: refused by name before CREATE, left alone, and not
    reported as a leak of this attempt. Every later attempt says the same,
    instead of a raw duplicate-object error."""
    import logging

    with native(bootstrap=False) as s:
        s["conn"].execute(
            "SELECT pg_create_logical_replication_slot(%s, 'wal2json')", (s["slot"],)
        )
        created = _slot_row(s["conn"], s["slot"])
        with caplog.at_level(logging.WARNING, "smplcache.production_postgres"):
            for _ in range(2):
                with pytest.raises(ProductionError, match="^bootstrap_slot_exists$"):
                    s["worker"].bootstrap()
        assert _slot_row(s["conn"], s["slot"]) == created
        assert caplog.records == []


def test_production_native_slot_lag_guard_refuses_with_a_named_reason():
    with native() as s:
        source = s["worker"].source
        assert source.max_slot_lag_bytes > 0
        s["conn"].execute(
            f'INSERT INTO "{s["schema"]}".items SELECT g, 1, 1 FROM generate_series(100, 400) g'
        )
        offset = s["authority"].view()[0]["manifest"]["offset"]
        source.health(s["identity"], offset)  # default bound holds
        source.max_slot_lag_bytes = 1
        with pytest.raises(ProductionError, match="source_slot_lag_exceeded"):
            source.health(s["identity"], offset)


def _pool_namespace(base, index):
    """A namespace derived from ``base`` that lands on pool origin ``index``."""
    from smplcache.production import control_origin_index

    return next(
        name
        for name in (f"{base}-pool{i}" for i in range(10_000))
        if control_origin_index(name) == index
    )


def _pool_origins(conn):
    oid = conn.execute(
        "SELECT oid::text FROM pg_database WHERE datname=current_database()"
    ).fetchone()[0]
    from smplcache.production import CONTROL_ORIGIN_PREFIX

    return oid, sorted(
        r[0]
        for r in conn.execute(
            "SELECT roname FROM pg_replication_origin WHERE roname LIKE %s",
            (CONTROL_ORIGIN_PREFIX + oid + "\\_p%",),
        ).fetchall()
    )


def test_production_native_lock_and_origin_follow_the_namespace_pool_position():
    """SUC-2: a namespace waits only for namespaces on its own pool origin,
    and the lock key covers exactly the origin its writes select."""
    import threading

    import psycopg

    from smplcache.production import (
        CONTROL_ORIGIN_POOL,
        advisory_lock_key,
        control_origin_index,
        control_origin_name,
    )

    with native() as s:
        index = control_origin_index(s["namespace"])
        elsewhere = _pool_namespace(s["namespace"], (index + 1) % CONTROL_ORIGIN_POOL)
        sharing = _pool_namespace(s["namespace"], index)
        other = s["source"].authority(elsewhere)
        same = s["source"].authority(sharing)
        try:
            key = advisory_lock_key(s["namespace"])
            assert key == advisory_lock_key(sharing) != advisory_lock_key(elsewhere)
            assert -(2**63) <= key < 2**63 and key != 734981206
            oid, _ = _pool_origins(s["conn"])
            assert (
                control_origin_name(oid, s["namespace"])
                == control_origin_name(oid, sharing)
                == f"smplcache_control_v1_{oid}_p{index}"
                != control_origin_name(oid, elsewhere)
            )
            done = []

            def write_other():
                with other._connection(True) as conn:
                    conn.execute("SELECT 1")
                done.append(True)

            with psycopg.connect(s["dsn"], autocommit=True) as holder:
                holder.execute("SELECT pg_advisory_lock(%s)", (key,))
                thread = threading.Thread(target=write_other)
                thread.start()
                thread.join(4)
                assert done == [True], "another pool origin must not wait"
                # The namespace itself and one sharing its origin do wait
                # (lock_timeout 5s): the origin admits one session at a time.
                for waiter in (s["authority"], same):
                    with pytest.raises(
                        (psycopg.errors.LockNotAvailable, psycopg.errors.QueryCanceled)
                    ):
                        with waiter._connection(True):
                            pass
                holder.execute("SELECT pg_advisory_unlock(%s)", (key,))
        finally:
            other.close()
            same.close()
            s["conn"].execute(
                "DELETE FROM smplcache_control WHERE namespace = ANY(%s)",
                ([elsewhere, sharing],),
            )


def test_production_native_control_origins_are_a_bounded_pool():
    """SUC-2 regression: an origin per namespace exhausted PostgreSQL's
    replication-origin states (``max_replication_slots``, cluster-wide) after
    a handful of namespaces and never released them. Any number of namespaces
    must be able to write, using at most ``CONTROL_ORIGIN_POOL`` origins."""
    import psycopg

    from smplcache.production import CONTROL_ORIGIN_POOL, control_origin_name

    with native() as s:
        limit = int(s["conn"].execute("SHOW max_replication_slots").fetchone()[0])
        names = [f'{s["namespace"]}-many-{i}' for i in range(limit + 6)]
        oid, _ = _pool_origins(s["conn"])
        try:
            for name in names:
                authority = s["source"].authority(name)
                # A write selects the namespace's origin in its session.
                with authority._connection(True) as conn:
                    conn.execute("SELECT 1")
                authority.close()
            oid, pool = _pool_origins(s["conn"])
            assert {control_origin_name(oid, name) for name in names} <= set(pool)
            assert len(pool) <= CONTROL_ORIGIN_POOL
            assert set(pool) <= {
                f"smplcache_control_v1_{oid}_p{i}" for i in range(CONTROL_ORIGIN_POOL)
            }
            # The worker's own namespace still publishes and filters its
            # control writes (no generation per control transaction).
            s["conn"].execute(f'INSERT INTO "{s["schema"]}".items VALUES (70, 1, 5)')
            catch_up(s)
            assert_oracle(s)
        finally:
            with psycopg.connect(s["dsn"], autocommit=True) as cleanup:
                cleanup.execute(
                    "DELETE FROM smplcache_control WHERE namespace = ANY(%s)",
                    (names,),
                )


def test_production_native_namespaces_sharing_a_pool_origin_write_concurrently():
    """Sessions of two namespaces on one pool origin never collide on it."""
    import threading

    from smplcache.production import control_origin_index

    with native() as s:
        index = control_origin_index(s["namespace"])
        names = [_pool_namespace(s["namespace"] + tag, index) for tag in "ab"]
        errors: list[BaseException] = []

        def writer(name):
            try:
                authority = s["source"].authority(name)
                for _ in range(25):
                    with authority._connection(True) as conn:
                        conn.execute("SELECT 1")
            except BaseException as exc:  # reported by the assertion below
                errors.append(exc)

        threads = [threading.Thread(target=writer, args=(n,)) for n in names]
        try:
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(60)
            assert errors == []
        finally:
            s["conn"].execute(
                "DELETE FROM smplcache_control WHERE namespace = ANY(%s)", (names,)
            )


def test_production_native_unbound_relation_writes_are_not_decoded():
    """SUC-2: ``add-tables`` limits decoding to the bound relations, so a busy
    unrelated table in the same database costs the worker no events and does
    not advance a generation per transaction: its 25 commits decode with no
    change and one poll publishes one generation for all of them. Only the
    exact bound relation names are passed. Other commits of the database
    (autovacuum, other clients) may add generations of their own, counted
    from a private slot (``decoded_from_now``)."""
    with native() as s:
        source = s["worker"].source
        s["conn"].execute(f'CREATE TABLE "{s["schema"]}".noise (id INT, v TEXT)')
        s["conn"].execute(f'ALTER TABLE "{s["schema"]}".noise REPLICA IDENTITY FULL')
        catch_up(s)
        generation = s["authority"].view()[0]["generation"]
        with decoded_from_now(s) as decoded_since:
            noise = {
                int(
                    s["conn"]
                    .execute(
                        f'INSERT INTO "{s["schema"]}".noise VALUES (%s, %s)'
                        " RETURNING pg_current_xact_id()::text",
                        (i, "x"),
                    )
                    .fetchone()[0]
                )
                % 2**32
                for i in range(25)
            }
            with source.connection(autocommit=True) as conn:
                rows = conn.execute(
                    "SELECT data FROM pg_logical_slot_peek_changes(%s, NULL, NULL,"
                    " 'format-version','1','add-tables',%s)",
                    (source.slot, ",".join(sorted(source.relations))),
                ).fetchall()
            decoded = [json.loads(r[0]) for r in rows]
            assert all(
                c["schema"] + "." + c["table"] in source.relations
                for d in decoded
                for c in d["change"]
            )
            # And the worker's own peek publishes one generation for the noise.
            for _ in range(10):
                poll_without_row_change(s)
            transactions = decoded_since()
        assert noise <= set(transactions), (sorted(noise), transactions)
        others = {xid: c for xid, c in transactions.items() if xid not in noise}
        assert (
            assert_background_generations(s, generation, others, allowed=1) >= 1
        ), "the noise commits are decoded as one generation"
        assert_oracle(s)


def _write_under_origin(stack, origin, sql):
    """Commit ``sql`` with ``origin`` as the session's replication origin."""
    import psycopg

    with psycopg.connect(stack["dsn"]) as writer:
        deadline = time.monotonic() + 10
        while True:
            try:
                writer.execute(
                    "SELECT pg_replication_origin_session_setup(%s)", (origin,)
                )
                break
            except psycopg.errors.ObjectInUse:
                # Another worker's control write holds the shared legacy origin.
                writer.rollback()
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.05)
        writer.execute(sql)
        writer.commit()
        writer.execute("SELECT pg_replication_origin_session_reset()")
        writer.commit()


def test_production_native_control_origin_filter_is_legacy_aware_and_database_exact():
    """SUC-2 upgrade path: control writes under the pre-upgrade per-database
    origin stay filtered; an origin of another database whose OID merely
    starts with this one's (``<oid>7_...``) is never filtered."""
    from smplcache.production import CONTROL_ORIGIN_PREFIX

    created = []
    names = []

    def prepare(conn, _schema):
        # An upgrade's legacy origin predates the namespace binding. Adding
        # it afterwards is deliberately refused by the separate added-origin
        # regression; it does not model an existing pre-upgrade origin.
        oid = conn.execute(
            "SELECT oid::text FROM pg_database WHERE datname=current_database()"
        ).fetchone()[0]
        legacy = CONTROL_ORIGIN_PREFIX + oid
        foreign = CONTROL_ORIGIN_PREFIX + oid + "7_" + "0" * 16
        names.extend((legacy, foreign))
        for name in (legacy, foreign):
            if not conn.execute(
                "SELECT 1 FROM pg_replication_origin WHERE roname=%s", (name,)
            ).fetchone():
                conn.execute("SELECT pg_replication_origin_create(%s)", (name,))
                created.append(name)

    with native(prepare=prepare) as s:
        conn, items = s["conn"], f'"{s["schema"]}".items'
        legacy, foreign = names
        try:
            _write_under_origin(s, legacy, f"UPDATE {items} SET amount=999 WHERE id=1")
            _write_under_origin(s, foreign, f"UPDATE {items} SET amount=777 WHERE id=2")
            catch_up(s)
            one = s["reader"].read("tenant-1", grant(s, 1))
            two = s["reader"].read("tenant-2", grant(s, 2))
            assert one.hit and one.value == {(): Decimal(10)}, one
            assert two.hit and two.value == {(): Decimal(777)}, two
        finally:
            for name in created:
                conn.execute("SELECT pg_replication_origin_drop(%s)", (name,))


def test_production_native_post_commit_bootstrap_failure_keeps_the_slot():
    """SUC-1: once the bootstrap generation is durable, its slot is in use."""
    from smplcache.production import PostCommitError

    with native(bootstrap=False) as s:

        def fault(point):
            if point == "after_mirror":
                raise ProductionError("injected_after_commit")

        s["publisher"].fault = fault
        with pytest.raises(PostCommitError, match="injected_after_commit"):
            s["worker"].bootstrap()
        assert s["authority"].view()[0]["manifest"] is not None
        assert _slot_exists(s)
        s["publisher"].fault = lambda _: None
        s["worker"].recover()
        assert_oracle(s)


@pytest.mark.parametrize("failure", ["mirror_driver_error", "after_commit_fault"])
def test_production_native_bootstrap_driver_failure_after_commit_keeps_the_slot(
    failure,
):
    """SUC-1: a raw driver error after the bootstrap commit is not a
    ``PostCommitError``, yet the generation is durable and needs its slot."""
    import redis

    with native(bootstrap=False) as s:
        client = s["publisher"].mirror.client
        real_set = client.set
        if failure == "mirror_driver_error":

            def down(*args, **kwargs):
                raise redis.exceptions.ConnectionError("redis restarting")

            client.set = down
            expected: type[BaseException] = redis.exceptions.ConnectionError
        else:

            def fault(point):
                if point == "after_commit":
                    raise RuntimeError("process fault after commit")

            s["publisher"].fault = fault
            expected = RuntimeError
        with pytest.raises(expected):
            s["worker"].bootstrap()
        client.set = real_set
        s["publisher"].fault = lambda _: None
        doc = s["authority"].view()[0]
        assert doc["manifest"] is not None and doc["status"] == "ready"
        assert _slot_exists(s)
        s["worker"].recover()
        s["conn"].execute(f'INSERT INTO "{s["schema"]}".items VALUES (60, 1, 5)')
        catch_up(s)
        assert_oracle(s)


def test_production_native_bootstrap_failure_with_unreadable_authority_keeps_the_slot():
    """Without proof that nothing committed, the slot is left for recovery."""
    with native(bootstrap=False) as s:
        authority = s["publisher"].authority

        def refuse(*args, **kwargs):
            def unreadable():
                raise RuntimeError("control database unreachable")

            authority.settled = unreadable
            raise ProductionError("injected_publish_refusal")

        s["catalog"].bootstrap = refuse
        with pytest.raises(ProductionError, match="injected_publish_refusal"):
            s["worker"].bootstrap()
        del authority.settled
        assert _slot_exists(s)


def test_production_native_snapshot_without_authority_never_drops_the_slot():
    """A direct caller that names no authority keeps the pre-cleanup contract."""
    with native(bootstrap=False) as s:
        source = s["worker"].source
        with pytest.raises(RuntimeError, match="caller failure"):
            with source.snapshot(s["identity"]):
                raise RuntimeError("caller failure")
        assert _slot_exists(s)


def test_production_native_slot_created_but_reply_unread_is_kept(caplog):
    """SUC-1: the slot exists as soon as CREATE_REPLICATION_SLOT succeeds,
    even if reading its reply then fails. Without the consistent point in
    that reply, a drop cannot be bound to the incarnation created, so the
    slot is kept and reported (``slot_incarnation_unknown``)."""
    import logging

    with native(bootstrap=False) as s:
        source = s["worker"].source
        real_connect = source.connect

        class Reply:
            def fetchone(self):
                raise RuntimeError("reply lost")

        class Replication:
            def __init__(self, conn):
                self._conn = conn

            def execute(self, query, *args, **kwargs):
                result = self._conn.execute(query, *args, **kwargs)
                if "CREATE_REPLICATION_SLOT" in getattr(
                    query, "as_string", lambda _: str(query)
                )(self._conn):
                    return Reply()
                return result

            def close(self):
                self._conn.close()

        def connect(dsn, **kwargs):
            conn = real_connect(dsn, **kwargs)
            return Replication(conn) if "replication" in kwargs else conn

        source.connect = connect
        try:
            with caplog.at_level(logging.WARNING, "smplcache.production_postgres"):
                with pytest.raises(RuntimeError, match="reply lost"):
                    s["worker"].bootstrap()
        finally:
            source.connect = real_connect
        assert _slot_exists(s)
        assert [r.getMessage() for r in caplog.records] == [
            f"bootstrap_slot_leaked slot={s['slot']}"
            " reason=slot_incarnation_unknown error=none"
        ]
        s["conn"].execute("SELECT pg_drop_replication_slot(%s)", (s["slot"],))
        s["worker"].bootstrap()
        assert_oracle(s)


def _unbound_wal(stack, conn=None):
    """About 1.3 MB of WAL on a table no binding reads."""
    (conn or stack["conn"]).execute(
        f"INSERT INTO \"{stack['schema']}\".unbound"
        " SELECT g, repeat('y', 200) FROM generate_series(1, 5000) g"
    )


def test_production_native_retained_wal_alone_never_refuses_a_caught_up_reader():
    """SUC-1: a long-running transaction anywhere holds ``restart_lsn`` back
    while the worker is fully caught up. That is disk retention, not
    staleness: it is reported, and reads keep hitting."""
    import psycopg

    with native() as s:
        source, items = s["worker"].source, f'"{s["schema"]}".items'
        limit = 256 * 1024
        s["source"].max_slot_lag_bytes = source.max_slot_lag_bytes = limit
        s["conn"].execute(f'CREATE TABLE "{s["schema"]}".unbound (id INT, pad TEXT)')
        other = psycopg.connect(s["dsn"])
        try:
            # An open transaction with an xid pins the slot's restart_lsn.
            other.execute(f"INSERT INTO \"{s['schema']}\".unbound VALUES (0, 'x')")
            _unbound_wal(s)
            s["conn"].execute(f"INSERT INTO {items} VALUES (50, 1, 5)")
            catch_up(s)
            lag = source.slot_lag()
            assert lag["retained_bytes"] > limit >= lag["unconfirmed_bytes"] >= 0, lag
            source.health(s["identity"], s["authority"].view()[0]["manifest"]["offset"])
            result = s["reader"].read("tenant-1", grant(s, 1))
            assert result.hit and result.value == {(): Decimal(15)}, result
        finally:
            other.close()


def test_production_native_stale_consumer_refuses_reads_until_the_worker_drains():
    """SUC-1: WAL the worker has not confirmed past the bound refuses reads
    with a named reason; the worker's own path is exempt, so it drains, the
    namespace stays ``ready`` and reads return by themselves."""
    with native() as s:
        source, items = s["worker"].source, f'"{s["schema"]}".items'
        limit = 256 * 1024
        s["source"].max_slot_lag_bytes = source.max_slot_lag_bytes = limit
        s["conn"].execute(f'CREATE TABLE "{s["schema"]}".unbound (id INT, pad TEXT)')
        catch_up(s)
        _unbound_wal(s)
        offset = s["authority"].view()[0]["manifest"]["offset"]
        assert source.slot_lag()["unconfirmed_bytes"] > limit
        with pytest.raises(ProductionError, match="source_slot_lag_exceeded"):
            source.health(s["identity"], offset)
        source.health(s["identity"], offset, enforce_lag=False)
        refused = s["reader"].read("tenant-1", grant(s, 1))
        assert not refused.hit and refused.reason == "source_slot_lag_exceeded"
        s["worker"].recover()  # recovery is not refused by the lag either
        s["conn"].execute(f"INSERT INTO {items} VALUES (50, 1, 5)")
        catch_up(s)
        assert s["authority"].view()[0]["status"] == "ready"
        assert source.slot_lag()["unconfirmed_bytes"] <= limit
        result = s["reader"].read("tenant-1", grant(s, 1))
        assert result.hit and result.value == {(): Decimal(15)}, result


def test_production_native_slot_lag_of_a_missing_slot_is_unknown():
    with native(bootstrap=False) as s:
        assert s["worker"].source.slot_lag() == {
            "unconfirmed_bytes": None,
            "retained_bytes": None,
        }


class _LostCommit:
    """A control connection whose publication COMMIT reply is lost: the
    client sees a dead connection at once, the server completes the commit
    (or aborts it) ``delay`` seconds later; its locks are held until then."""

    def __init__(self, conn, state):
        self._conn, self._state = conn, state
        self._wrote = self._dead = False

    def _lost(self):
        import psycopg

        raise psycopg.OperationalError("server closed the connection unexpectedly")

    def execute(self, query, *args, **kwargs):
        if self._dead:
            self._lost()
        if "UPDATE smplcache_control" in str(query):
            self._wrote = True
        return self._conn.execute(query, *args, **kwargs)

    def commit(self):
        if self._dead:
            self._lost()
        if self._wrote and self._state["armed"]:
            import threading

            self._state["armed"], self._dead = False, True

            def finish():
                time.sleep(self._state["delay"])
                getattr(self._conn, self._state["outcome"])()
                self._conn.close()

            self._state["thread"] = threading.Thread(target=finish)
            self._state["thread"].start()
            self._lost()
        self._wrote = False
        self._conn.commit()

    def rollback(self):
        if self._dead:
            self._lost()
        self._wrote = False
        self._conn.rollback()

    def close(self):
        if not self._dead:
            self._conn.close()


def _lose_the_bootstrap_commit(stack, delay, outcome="commit"):
    authority = stack["publisher"].authority
    state = {"armed": False, "delay": delay, "outcome": outcome}
    real_connect = authority.connect
    authority.close()
    authority.connect = lambda: _LostCommit(real_connect(), state)

    def fault(point):
        if point == "before_commit":
            state["armed"] = True

    stack["publisher"].fault = fault
    return state, real_connect


def test_production_native_commit_still_completing_on_the_server_keeps_the_slot():
    """SUC-1: after an ambiguous COMMIT the server may still be completing
    it. Reading the control row at once would see "not committed", drop the
    slot, and then the generation lands with no slot to follow it."""
    import psycopg

    with native(bootstrap=False) as s:
        authority = s["publisher"].authority
        state, real_connect = _lose_the_bootstrap_commit(s, 1.5)
        try:
            with pytest.raises(psycopg.OperationalError):
                s["worker"].bootstrap()
        finally:
            state["thread"].join(30)
            authority.close()
            authority.connect = real_connect
            s["publisher"].fault = lambda _: None
        doc = s["authority"].view()[0]
        assert doc["manifest"] is not None and doc["status"] == "ready"
        assert _slot_exists(s)
        s["worker"].recover()
        s["conn"].execute(f'INSERT INTO "{s["schema"]}".items VALUES (60, 1, 5)')
        catch_up(s)
        assert_oracle(s)


def test_production_native_unsettled_commit_keeps_the_slot_and_reports_it(caplog):
    """If the outcome is still unknown when the control lock times out, the
    slot is kept (an operator can drop it; a dropped slot cannot be undone)
    and the leak is reported by name."""
    import logging

    import psycopg

    with native(bootstrap=False) as s:
        authority = s["publisher"].authority
        state, real_connect = _lose_the_bootstrap_commit(s, 7)
        try:
            with caplog.at_level(logging.WARNING, "smplcache.production_postgres"):
                with pytest.raises(psycopg.OperationalError):
                    s["worker"].bootstrap()
            assert _slot_exists(s)
        finally:
            state["thread"].join(30)
            authority.close()
            authority.connect = real_connect
            s["publisher"].fault = lambda _: None
        # The 5 s lock and statement timeouts race; either names the cause.
        (message,) = [
            r.getMessage() for r in caplog.records if "bootstrap_slot_leaked" in r.msg
        ]
        prefix = (
            f"bootstrap_slot_leaked slot={s['slot']} reason=bootstrap_outcome_unknown"
        )
        assert message in (
            prefix + " error=LockNotAvailable",
            prefix + " error=QueryCanceled",
        )
        assert s["authority"].view()[0]["manifest"] is not None
        s["worker"].recover()
        assert_oracle(s)


class _Settled:
    """An authority stand-in whose settled document is given."""

    def __init__(self, doc):
        self.doc, self.reads = doc, 0

    def settled(self):
        self.reads += 1
        return self.doc, 0

    view = settled


def test_production_native_manifest_of_another_identity_does_not_keep_the_slot():
    """SUC-1: after a restore or promotion LSNs restart lower, so an old
    incarnation's manifest can sit far past a new slot's creation LSN. Only
    a manifest of this bootstrap's identity proves that it committed."""
    from dataclasses import asdict

    with native(bootstrap=False) as s:
        source = s["worker"].source
        foreign = replace(s["identity"], incarnation="1:1:1")
        stale = _Settled({"identity": asdict(foreign), "manifest": {"offset": 2**62}})
        with pytest.raises(RuntimeError, match="caller failure"):
            with source.snapshot(s["identity"], authority=stale):
                raise RuntimeError("caller failure")
        assert stale.reads == 1 and not _slot_exists(s)
        # The same manifest under this identity is this bootstrap's own.
        mine = _Settled(
            {"identity": asdict(s["identity"]), "manifest": {"offset": 2**62}}
        )
        with pytest.raises(RuntimeError, match="caller failure"):
            with source.snapshot(s["identity"], authority=mine):
                raise RuntimeError("caller failure")
        assert _slot_exists(s)
        s["conn"].execute("SELECT pg_drop_replication_slot(%s)", (s["slot"],))

        # The real authority refuses to read a row of another incarnation;
        # that refusal is itself the proof. Any other refusal proves nothing.
        class Refusing:
            def __init__(self, reason):
                self.reason = reason

            def settled(self):
                raise ProductionError(self.reason)

        for reason, kept in (
            ("source_failover_requires_new_snapshot", False),
            ("corrupt_generation", True),
        ):
            with pytest.raises(RuntimeError, match="caller failure"):
                with source.snapshot(s["identity"], authority=Refusing(reason)):
                    raise RuntimeError("caller failure")
            assert _slot_exists(s) is kept, reason


def test_production_native_interrupt_during_bootstrap_does_no_cleanup():
    """SUC-1: KeyboardInterrupt/SystemExit must propagate at once, not after
    up to five seconds of slot cleanup."""
    with native(bootstrap=False) as s:
        source = s["worker"].source
        untouched = _Settled({"identity": {}, "manifest": None})
        started = time.monotonic()
        with pytest.raises(KeyboardInterrupt):
            with source.snapshot(s["identity"], authority=untouched):
                raise KeyboardInterrupt
        assert untouched.reads == 0 and time.monotonic() - started < 3
        assert _slot_exists(s)


def test_production_native_failed_orphan_drop_is_reported_not_swallowed(caplog):
    import logging

    with native(bootstrap=False) as s:
        source = s["worker"].source
        orphan = _Settled({"identity": {}, "manifest": None})

        def unreachable(**kwargs):
            raise OSError("source unreachable")

        with caplog.at_level(logging.WARNING, "smplcache.production_postgres"):
            with pytest.raises(RuntimeError, match="caller failure"):
                with source.snapshot(s["identity"], authority=orphan):
                    source.connection = unreachable
                    raise RuntimeError("caller failure")
        del source.connection
        assert [r.getMessage() for r in caplog.records] == [
            f"bootstrap_slot_leaked slot={s['slot']} reason=drop_failed error=OSError"
        ]
        assert _slot_exists(s)


@contextmanager
def _env(monkeypatch, dsn):
    """Point ``native()`` at ``dsn`` (a scratch database)."""
    monkeypatch.setenv("SMPL_TEST_PG_DSN", dsn)
    yield


@contextmanager
def scratch_database():
    """A fresh database (no control table, no control origins) on the test
    cluster; yields its DSN and OID. Tests that create or drop control
    origins use it so they cannot disturb namespaces of the shared database."""
    if os.environ.get("REQUIRE_PRODUCTION_NATIVE") != "1":
        pytest.skip("Explicit production native services are not enabled")
    import psycopg
    from psycopg.conninfo import make_conninfo

    from smplcache.production import control_origin_names

    admin = os.environ["SMPL_TEST_PG_DSN"]
    name = "smplscratch_" + uuid.uuid4().hex[:12]
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(f'CREATE DATABASE "{name}"')
        oid = conn.execute(
            "SELECT oid::text FROM pg_database WHERE datname=%s", (name,)
        ).fetchone()[0]
    try:
        yield make_conninfo(admin, dbname=name), oid
    finally:
        with psycopg.connect(admin, autocommit=True) as conn:
            conn.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
            conn.execute(
                "SELECT pg_replication_origin_drop(roname)"
                " FROM pg_replication_origin WHERE roname = ANY(%s)",
                (control_origin_names(oid),),
            )


@pytest.mark.parametrize("indices", [(0,), (0, 1, 2, 3)])
def test_production_native_first_start_on_a_fresh_database_is_serialized(indices):
    """SUC-2: authorities that start together on a database with no control
    table and no origins (several workers deployed at once), on one pool
    position or on all of them, must all start. Per-origin lock keys alone
    do not serialize ``CREATE TABLE IF NOT EXISTS``."""
    import threading

    import psycopg

    from smplcache.production import control_origin_names

    with scratch_database() as (dsn, oid):
        errors: list[tuple[int, str]] = []
        pool = control_origin_names(oid)[:4]
        for round_ in range(6):
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute("DROP TABLE IF EXISTS public.smplcache_control")
                conn.execute(
                    "SELECT pg_replication_origin_drop(roname)"
                    " FROM pg_replication_origin WHERE roname = ANY(%s)",
                    (pool,),
                )
            names = [
                _pool_namespace(f"fresh-{round_}-{copy}", index)
                for index in indices
                for copy in range(8 // len(indices))
            ]
            barrier = threading.Barrier(len(names))

            def start(name):
                try:
                    barrier.wait(10)
                    Authority(
                        lambda: psycopg.connect(dsn, connect_timeout=5),
                        name,
                        postgres=True,
                    ).close()
                except BaseException as exc:  # reported by the assertion below
                    errors.append((round_, type(exc).__name__))

            threads = [threading.Thread(target=start, args=(n,)) for n in names]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(60)
            with psycopg.connect(dsn, autocommit=True) as conn:
                present = conn.execute(
                    "SELECT count(*) FROM pg_replication_origin WHERE roname = ANY(%s)",
                    (pool,),
                ).fetchone()[0]
                conn.execute("SELECT 1 FROM public.smplcache_control LIMIT 1")
            # The whole pool exists after any start: the source filters on it.
            assert present == 4
        assert errors == []


def _origin_present(conn, name):
    return (
        conn.execute(
            "SELECT 1 FROM pg_replication_origin WHERE roname=%s", (name,)
        ).fetchone()
        is not None
    )


@pytest.mark.parametrize("dropped", ["own", "other"])
def test_production_native_missing_pool_origin_is_refused_as_replaced(
    monkeypatch, dropped
):
    """SUC-2: with a bound pool origin missing, a control write under it
    could not be filtered, and the worker would decode each of its own
    publications and publish again without end. The source never peeks
    then and does not recreate the origin: it refuses by name and blocks
    until a new snapshot binds again. The block is a control write, so it
    recreates its own origin first if that was the one dropped."""
    from smplcache.production import control_origin_index, control_origin_names

    with scratch_database() as (dsn, oid):
        monkeypatch.setenv("SMPL_TEST_PG_DSN", dsn)
        with native() as s:
            conn = s["conn"]
            pool = control_origin_names(oid)[:4]
            own = control_origin_index(s["namespace"])
            target = pool[own if dropped == "own" else (own + 1) % 4]
            assert all(_origin_present(conn, name) for name in pool)
            catch_up(s)
            generation = s["authority"].view()[0]["generation"]
            conn.execute("SELECT pg_replication_origin_drop(%s)", (target,))
            conn.execute(f'INSERT INTO "{s["schema"]}".items VALUES (70, 1, 1)')
            with pytest.raises(ProductionError, match="^control_origin_replaced$"):
                s["worker"].poll()
            doc = s["authority"].view()[0]
            assert doc["generation"] == generation
            assert (doc["status"], doc["reason"]) == (
                "blocked",
                "control_origin_replaced",
            )
            # The block itself ran under the namespace's origin.
            assert _origin_present(conn, pool[own])
            assert _origin_present(conn, target) is (dropped == "own")


def test_production_native_start_does_not_wait_on_a_held_pool_lock():
    """SUC-2: a pool lock held for long (a writer hung mid-write) must stall
    only that pool position's writes. Starting an authority, on any pool
    position, takes no pool lock when the table and the pool exist."""
    import psycopg

    from smplcache.production import _origin_lock_key

    with scratch_database() as (dsn, _):

        def connect():
            return psycopg.connect(dsn, connect_timeout=5)

        Authority(connect, _pool_namespace("held-a", 0), postgres=True)
        with psycopg.connect(dsn, autocommit=True) as holder:
            holder.execute("SELECT pg_advisory_lock(%s)", (_origin_lock_key(1),))
            time.sleep(5.5)  # longer than the control lock timeout
            for index in (0, 1, 2):
                started = time.monotonic()
                authority = Authority(
                    connect, _pool_namespace("held-b", index), postgres=True
                )
                assert time.monotonic() - started < 2, index
                # Reads take no pool lock either.
                with pytest.raises(ProductionError, match="authority_uninitialized"):
                    authority.view()
            # A write on another pool position does not wait for the holder.
            started = time.monotonic()
            with Authority(
                connect, _pool_namespace("held-b", 0), postgres=True
            )._connection(True):
                pass
            assert time.monotonic() - started < 2


def test_production_native_start_names_a_lock_it_cannot_get(monkeypatch):
    """A start that must create a missing pool origin, or the control table,
    waits for that one lock only, and a lock it cannot get in time is a named
    refusal, not a raw statement cancellation."""
    import psycopg

    import smplcache.production as production

    monkeypatch.setattr(production, "CONTROL_LOCK_WAIT_MS", 600)
    with scratch_database() as (dsn, oid):

        def connect():
            return psycopg.connect(dsn, connect_timeout=5)

        pool = production.control_origin_names(oid)[:4]
        with psycopg.connect(dsn, autocommit=True) as holder:
            holder.execute(
                "SELECT pg_advisory_lock(%s)", (production.CONTROL_INIT_LOCK_KEY,)
            )
            with pytest.raises(ProductionError, match="^control_init_lock_timeout$"):
                Authority(connect, "named-a", postgres=True)
            holder.execute("SELECT pg_advisory_unlock_all()")
            Authority(connect, "named-a", postgres=True)
            assert all(_origin_present(holder, name) for name in pool)
            holder.execute("SELECT pg_replication_origin_drop(%s)", (pool[2],))
            holder.execute(
                "SELECT pg_advisory_lock(%s)", (production._origin_lock_key(2),)
            )
            started = time.monotonic()
            with pytest.raises(ProductionError, match="^control_origin_lock_timeout$"):
                Authority(connect, _pool_namespace("named-b", 0), postgres=True)
            assert time.monotonic() - started < 3
            holder.execute("SELECT pg_advisory_unlock_all()")
            # Only the missing origin is created, under its own lock.
            holder.execute(
                "SELECT pg_advisory_lock(%s)", (production._origin_lock_key(1),)
            )
            Authority(connect, _pool_namespace("named-b", 0), postgres=True)
            assert all(_origin_present(holder, name) for name in pool)


@pytest.mark.parametrize("background", [False, True])
def test_production_native_settled_read_is_not_decoded(monkeypatch, background):
    """A settled read is read-only for source data, not free of WAL: its row
    lock assigns a transaction id and writes a lock record, outside any
    control origin. PostgreSQL 16 decoding emits nothing for such a
    transaction (not even with no origin filter at all), so the worker does
    not see it and does not publish for it. Other commits of the database
    do decode, each with no change: ``background`` makes one (an ANALYZE, as
    autovacuum runs), which must decode and may publish, while no settled
    read ever does."""
    with scratch_database() as (dsn, _), _env(monkeypatch, dsn), native() as s:
        catch_up(s)
        generation = s["authority"].view()[0]["generation"]
        conn = s["conn"]
        settled_xids: set[int] = set()
        real_connect = s["authority"].connect
        with decoded_from_now(s) as decoded_since:
            before = conn.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
            s["authority"].connect = lambda: _XidProbe(real_connect(), settled_xids)
            try:
                for _ in range(3):
                    s["authority"].settled()
                    if background:
                        analyzed = background_commit(conn)
            finally:
                s["authority"].connect = real_connect
            assert len(settled_xids) == 3
            after = conn.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
            assert conn.execute(
                "SELECT %s::pg_lsn > %s::pg_lsn", (after, before)
            ).fetchone()[0]
            # With no origin filter, no settled read committed since
            # ``before`` decodes.
            unfiltered = {
                json.loads(data)["xid"]
                for (data,) in conn.execute(
                    "SELECT data FROM pg_logical_slot_peek_changes(%s, NULL, NULL,"
                    " 'format-version', '1', 'include-xids', 'true')"
                    " WHERE lsn > %s::pg_lsn",
                    (s["slot"], before),
                ).fetchall()
            }
            assert not unfiltered & settled_xids, (unfiltered, settled_xids)
            for _ in range(8):
                poll_without_row_change(s)
            transactions = decoded_since()
        published = assert_background_generations(
            s, generation, transactions, ours=settled_xids
        )
        if background:
            # The ANALYZE decodes as a transaction with no change, and the
            # worker publishes it.
            assert transactions[analyzed] == [] and published >= 1
        assert_oracle(s)


def _squat_origin_id(conn, ident):
    """Create throwaway origins until one is given identifier ``ident``
    (PostgreSQL gives the lowest free one); returns their names."""
    names = []
    for _ in range(256):
        name = "smplsquat_" + uuid.uuid4().hex[:12]
        names.append(name)
        conn.execute("SELECT pg_replication_origin_create(%s)", (name,))
        got = conn.execute(
            "SELECT roident FROM pg_replication_origin WHERE roname=%s", (name,)
        ).fetchone()[0]
        if got == ident:
            return names
        assert got < ident, (got, ident)
    pytest.fail("could not reoccupy the origin identifier")


def _drop_origins(conn, names):
    for name in names:
        conn.execute(
            "SELECT pg_replication_origin_drop(roname) FROM pg_replication_origin"
            " WHERE roname=%s",
            (name,),
        )


def test_production_native_recycled_origin_identifier_is_refused(monkeypatch):
    """SUC-2 (owner recurrence): a control transaction is committed under
    origin identifier r and not yet consumed; the origin is dropped, r is
    taken by another origin, and the original name is recreated (by the next
    control write, which never runs without its origin) as r'. Filtering by
    the current names would let the r transaction through as a source
    event; filtering r would drop the new owner of r's changes. The source
    refuses instead and the namespace stays blocked until a new snapshot."""
    from smplcache.production import control_origin_name

    with scratch_database() as (dsn, oid):
        monkeypatch.setenv("SMPL_TEST_PG_DSN", dsn)
        with native() as s:
            conn, authority = s["conn"], s["publisher"].authority
            name = control_origin_name(oid, s["namespace"])
            catch_up(s)
            doc = s["authority"].view()[0]
            generation, bound = doc["generation"], dict(doc["origin_ids"])
            r = bound[name]
            # Unchanged identifiers: no refusal.
            assert s["worker"].poll() is False
            authority.renew(s["publisher"].lease, 300_000)  # under r, unconsumed
            conn.execute("SELECT pg_replication_origin_drop(%s)", (name,))
            squatters = _squat_origin_id(conn, r)
            try:
                authority.renew(s["publisher"].lease, 300_000)  # recreates name
                recreated = conn.execute(
                    "SELECT roident FROM pg_replication_origin WHERE roname=%s",
                    (name,),
                ).fetchone()[0]
                assert recreated != r
                # What a filter by current names would decode: the control
                # transaction under r, as a (empty) source transaction.
                current = sorted(
                    ident
                    for (ident,) in conn.execute(
                        "SELECT roident FROM pg_replication_origin"
                        " WHERE roname = ANY(%s)",
                        (list(bound),),
                    ).fetchall()
                )
                leaked = conn.execute(
                    "SELECT data FROM pg_logical_slot_peek_changes(%s, NULL, NULL,"
                    " 'format-version', '1', 'filter-origins', %s, 'add-tables', %s)",
                    (
                        s["slot"],
                        ",".join(map(str, current)),
                        f"{s['schema']}.items",
                    ),
                ).fetchall()
                assert leaked and all(
                    json.loads(row[0])["change"] == [] for row in leaked
                ), leaked
                with pytest.raises(ProductionError, match="^control_origin_replaced$"):
                    s["worker"].poll()
                doc = s["authority"].view()[0]
                assert doc["generation"] == generation
                assert (doc["status"], doc["reason"]) == (
                    "blocked",
                    "control_origin_replaced",
                )
                assert doc["origin_ids"] == bound
            finally:
                _drop_origins(conn, squatters)


def test_production_native_settled_read_needs_neither_origin_nor_its_lock():
    """SUC-1: a backend that is going away releases its advisory lock before
    its origin session. Settling through the write path then failed with the
    origin "already active", and a slot whose outcome was knowable leaked."""
    import psycopg

    from smplcache.production import advisory_lock_key, control_origin_name

    with native() as s:
        oid, _ = _pool_origins(s["conn"])
        with psycopg.connect(s["dsn"], autocommit=True) as holder:
            # Another session holds both the pool lock and the origin.
            holder.execute(
                "SELECT pg_advisory_lock(%s)", (advisory_lock_key(s["namespace"]),)
            )
            holder.execute(
                "SELECT pg_replication_origin_session_setup(%s)",
                (control_origin_name(oid, s["namespace"]),),
            )
            started = time.monotonic()
            doc, _ = s["authority"].settled()
            assert time.monotonic() - started < 3
        assert doc == s["authority"].view()[0]


def test_production_native_lost_commit_that_rolls_back_drops_the_slot(caplog):
    """The server aborts the transaction whose COMMIT reply was lost: once
    that is settled nothing committed, so the slot is dropped, unreported."""
    import logging

    import psycopg

    with native(bootstrap=False) as s:
        authority = s["publisher"].authority
        state, real_connect = _lose_the_bootstrap_commit(s, 1.5, outcome="rollback")
        try:
            with caplog.at_level(logging.WARNING, "smplcache.production_postgres"):
                with pytest.raises(psycopg.OperationalError):
                    s["worker"].bootstrap()
        finally:
            state["thread"].join(30)
            authority.close()
            authority.connect = real_connect
            s["publisher"].fault = lambda _: None
        assert s["authority"].view()[0]["manifest"] is None
        assert not _slot_exists(s)
        assert [r.getMessage() for r in caplog.records] == []
        s["worker"].bootstrap()
        assert_oracle(s)


def _failing_create(source, before_raise=lambda: None, execute=True):
    """Make ``source``'s CREATE_REPLICATION_SLOT raise OperationalError, after
    running it (``execute``) and then ``before_raise``."""
    import psycopg

    real_connect = source.connect

    class Replication:
        def __init__(self, conn):
            self._conn = conn

        def execute(self, query, *args, **kwargs):
            text = getattr(query, "as_string", lambda _: str(query))(self._conn)
            if "CREATE_REPLICATION_SLOT" not in text:
                return self._conn.execute(query, *args, **kwargs)
            if execute:
                self._conn.execute(query, *args, **kwargs)
            before_raise()
            raise psycopg.OperationalError("connection lost")

        def close(self):
            self._conn.close()

    def connect(dsn, **kwargs):
        conn = real_connect(dsn, **kwargs)
        return Replication(conn) if "replication" in kwargs else conn

    source.connect = connect
    return real_connect


def _slot_row(conn, slot):
    return conn.execute(
        "SELECT active, confirmed_flush_lsn::text FROM pg_replication_slots"
        " WHERE slot_name=%s",
        (slot,),
    ).fetchone()


def test_production_native_slot_created_by_a_command_that_failed_is_kept(caplog):
    """SUC-1: the connection can fail after the server created the slot, so
    CREATE_REPLICATION_SLOT raises although the slot now exists. Whose slot
    it is cannot be told (see the competing-creator test), so it is kept
    and reported, never dropped."""
    import logging

    import psycopg

    with native(bootstrap=False) as s:
        source = s["worker"].source
        real_connect = _failing_create(source)
        try:
            with caplog.at_level(logging.WARNING, "smplcache.production_postgres"):
                with pytest.raises(psycopg.OperationalError, match="connection lost"):
                    s["worker"].bootstrap()
        finally:
            source.connect = real_connect
        assert _slot_exists(s)
        assert [r.getMessage() for r in caplog.records] == [
            f"bootstrap_slot_leaked slot={s['slot']}"
            " reason=slot_creation_unknown error=none"
        ]


def test_production_native_ambiguous_creation_never_drops_another_creators_slot(
    monkeypatch, caplog
):
    """SUC-1 (owner P1-1 a): B finds no slot, then A creates it, then B's
    CREATE_REPLICATION_SLOT fails with OperationalError (its duplicate-object
    reply lost) and B finds the slot present. B must not take A's slot for
    its own, and so must never drop it."""
    import logging

    import psycopg

    with scratch_database() as (dsn, _):
        monkeypatch.setenv("SMPL_TEST_PG_DSN", dsn)
        with native(bootstrap=False) as s:
            source = s["worker"].source

            def a_creates():
                with psycopg.connect(dsn, autocommit=True) as a:
                    a.execute(
                        "SELECT pg_create_logical_replication_slot(%s, 'wal2json')",
                        (s["slot"],),
                    )

            real_connect = _failing_create(source, a_creates, execute=False)
            try:
                with caplog.at_level(logging.WARNING, "smplcache.production_postgres"):
                    with pytest.raises(psycopg.OperationalError):
                        s["worker"].bootstrap()
            finally:
                source.connect = real_connect
            a_slot = _slot_row(s["conn"], s["slot"])
            time.sleep(0.6)  # past any cleanup wait
            assert _slot_row(s["conn"], s["slot"]) == a_slot is not None
            assert [r.getMessage() for r in caplog.records] == [
                f"bootstrap_slot_leaked slot={s['slot']}"
                " reason=slot_creation_unknown error=none"
            ]


@pytest.mark.parametrize("change", ["replaced", "advanced", "physical"])
def test_production_native_replaced_or_advanced_slot_is_never_dropped(
    monkeypatch, caplog, change
):
    """SUC-1 (owner P1-1 b): between this attempt's CREATE and its cleanup,
    the slot is dropped and recreated under the same name (another
    creation LSN), or advanced. The drop is bound to the consistent point
    this attempt created, so the slot found then is kept and reported."""
    import logging

    import psycopg

    with scratch_database() as (dsn, _):
        monkeypatch.setenv("SMPL_TEST_PG_DSN", dsn)
        with native(bootstrap=False) as s:
            source = s["worker"].source

            class Changer(_Settled):
                def settled(self):
                    with psycopg.connect(dsn, autocommit=True) as other:
                        other.execute(
                            f'INSERT INTO "{s["schema"]}".items VALUES (90, 1, 1)'
                        )
                        if change == "replaced":
                            other.execute(
                                "SELECT pg_drop_replication_slot(%s)", (s["slot"],)
                            )
                            other.execute(
                                "SELECT pg_create_logical_replication_slot(%s,"
                                " 'wal2json')",
                                (s["slot"],),
                            )
                        elif change == "physical":
                            # Same name, no confirmed_flush_lsn at all.
                            other.execute(
                                "SELECT pg_drop_replication_slot(%s)", (s["slot"],)
                            )
                            other.execute(
                                "SELECT pg_create_physical_replication_slot(%s)",
                                (s["slot"],),
                            )
                        else:
                            other.execute(
                                "SELECT pg_replication_slot_advance(%s,"
                                " pg_current_wal_lsn())",
                                (s["slot"],),
                            )
                        self.found = _slot_row(other, s["slot"])
                    return super().settled()

            changer = Changer({"identity": {}, "manifest": None})
            with caplog.at_level(logging.WARNING, "smplcache.production_postgres"):
                with pytest.raises(RuntimeError, match="caller failure"):
                    with source.snapshot(s["identity"], authority=changer) as (
                        _,
                        offset,
                    ):
                        created = offset
                        raise RuntimeError("caller failure")
            assert changer.reads == 1
            assert _slot_row(s["conn"], s["slot"]) == changer.found
            assert changer.found[1] != lsn_text(created)
            assert [r.getMessage() for r in caplog.records] == [
                f"bootstrap_slot_leaked slot={s['slot']}"
                " reason=slot_replaced error=none"
            ]


def test_production_native_bootstraps_of_one_slot_are_serialized(monkeypatch):
    """SUC-1 (owner P1-1 c): a bootstrap holds its slot's claim lock from
    before it looks for the slot until its cleanup is over. A second one of
    the same slot waits for it, and refuses by name, without touching the
    slot, when it cannot have it in time."""
    import threading

    import psycopg

    import smplcache.production_postgres as source_module

    with scratch_database() as (dsn, _):
        monkeypatch.setenv("SMPL_TEST_PG_DSN", dsn)
        with native(bootstrap=False) as s:
            inside, leave = threading.Event(), threading.Event()
            first = _Settled({"identity": {}, "manifest": None})

            def hold():
                with s["worker"].source.snapshot(s["identity"], authority=first):
                    inside.set()
                    leave.wait(30)

            holder = threading.Thread(target=hold)
            holder.start()
            try:
                assert inside.wait(30)
                created = _slot_row(s["conn"], s["slot"])
                replication = []

                def connect(dsn, **kwargs):
                    if "replication" in kwargs:
                        replication.append(kwargs)
                    return psycopg.connect(dsn, **kwargs)

                second = PostgresSource(
                    dsn, s["slot"], s["catalog"].relations, connect=connect
                )
                monkeypatch.setattr(source_module, "BOOTSTRAP_SLOT_LOCK_WAIT_MS", 300)
                started = time.monotonic()
                with pytest.raises(
                    ProductionError, match="^bootstrap_slot_lock_timeout$"
                ):
                    with second.snapshot(s["identity"], authority=first):
                        pass
                assert 0.25 < time.monotonic() - started < 3
                assert replication == []
                monkeypatch.setattr(
                    source_module, "BOOTSTRAP_SLOT_LOCK_WAIT_MS", 10_000
                )
                outcome = {}

                def wait_then_try():
                    started = time.monotonic()
                    try:
                        with second.snapshot(s["identity"], authority=first):
                            pass
                    except Exception as exc:
                        outcome["error"] = exc
                    outcome["waited"] = time.monotonic() - started

                waiter = threading.Thread(target=wait_then_try)
                waiter.start()
                time.sleep(0.6)
                assert replication == [] and "waited" not in outcome
                leave.set()
                holder.join(30)
                waiter.join(30)
            finally:
                leave.set()
                holder.join(30)
            # Only once the first was done did the second look: the slot was
            # there, so it refused by name before CREATE, and nothing was
            # dropped.
            assert outcome["waited"] >= 0.5
            assert isinstance(outcome["error"], ProductionError)
            assert str(outcome["error"]) == "bootstrap_slot_exists"
            assert first.reads == 0
            assert _slot_row(s["conn"], s["slot"]) == created


def test_production_native_slot_kept_without_an_authority_is_reported(caplog):
    import logging

    with native(bootstrap=False) as s:
        source = s["worker"].source
        with caplog.at_level(logging.WARNING, "smplcache.production_postgres"):
            with pytest.raises(RuntimeError, match="caller failure"):
                with source.snapshot(s["identity"]):
                    raise RuntimeError("caller failure")
        assert _slot_exists(s)
        assert [r.getMessage() for r in caplog.records] == [
            f"bootstrap_slot_leaked slot={s['slot']} reason=no_authority error=none"
        ]


def _old_release_document(identity, expires, **fields):
    """A control document as an older release writes it: no pool fields."""
    doc = {
        "version": 1,
        "identity": asdict(identity),
        "fence": 1,
        "owner": "old-worker",
        "expires": expires,
        "generation": 0,
        "policy_epoch": 1,
        "status": "uninitialized",
        "reason": "snapshot_required",
        "updated": 0,
        "manifest": None,
        "history": [],
    }
    doc.update(fields)
    return encode(doc)


def test_production_native_older_worker_fences_the_pool_cutover(monkeypatch):
    """SUC-2 (owner P2-3): a worker of an older release filters only the
    pre-pool origin. While one holds a live lease on the database, a worker
    of this release takes no lease, so it writes nothing under a pool
    origin that the older one would decode as a source transaction."""
    import psycopg

    from smplcache.production import postgres_incarnation

    with scratch_database() as (dsn, oid):

        def connect():
            return psycopg.connect(dsn, connect_timeout=5)

        new = Authority(connect, "new-release", postgres=True)
        slot = "smplfence_" + uuid.uuid4().hex[:8]
        with psycopg.connect(dsn, autocommit=True) as conn:
            identity = Identity(
                "pg",
                postgres_incarnation(conn),
                slot,
                "q",
                "s",
                "sec",
                binary_fingerprint(),
            )
            now = conn.execute(f"SELECT {POSTGRES_NOW_MS_SQL}").fetchone()[0]
            rows = {
                "old-live": _old_release_document(identity, now + 300_000),
                "old-expired": _old_release_document(identity, now - 1),
                "new-live": encode(
                    {
                        **decode(_old_release_document(identity, now + 300_000)),
                        "control_origins": "pool-v1",
                        "origin_ids": None,
                    }
                ),
                # A marker nested in data does not count.
                "old-live-nested": _old_release_document(
                    identity,
                    now + 300_000,
                    history=[{"control_origins": "pool-v1"}],
                ),
            }
            for namespace, document in rows.items():
                conn.execute(
                    "INSERT INTO smplcache_control VALUES (%s, %s)",
                    (namespace, document),
                )
            # The older worker's slot; it filters only the pre-pool origin,
            # which this database never had.
            conn.execute(
                "SELECT pg_create_logical_replication_slot(%s, 'wal2json')", (slot,)
            )

            def decoded():
                return conn.execute(
                    "SELECT count(*) FROM pg_logical_slot_get_changes(%s, NULL, NULL,"
                    " 'format-version', '1')",
                    (slot,),
                ).fetchone()[0]

            try:
                assert new.cutover_blockers() == ["old-live", "old-live-nested"]
                with pytest.raises(
                    ProductionError, match="^control_origin_cutover_incomplete$"
                ):
                    new.acquire(identity, "new-owner")
                assert decoded() == 0
                assert new.cutover_blockers() == ["old-live", "old-live-nested"]
                # Once the older workers have stopped (their leases lapsed),
                # the cutover proceeds; that control write is exactly what an
                # older worker would have decoded.
                for namespace in ("old-live", "old-live-nested"):
                    conn.execute(
                        "UPDATE smplcache_control SET document=%s WHERE namespace=%s",
                        (_old_release_document(identity, 0), namespace),
                    )
                decoded()
                assert new.cutover_blockers() == []
                new.acquire(identity, "new-owner")
                assert decoded() == 1
                doc, _ = new.view()
                assert (doc["control_origins"], doc["origin_ids"]) == ("pool-v1", None)
            finally:
                conn.execute("SELECT pg_drop_replication_slot(%s)", (slot,))


def test_production_native_namespace_of_an_older_release_is_bound_at_first_poll():
    """A namespace an older release bootstrapped has no origin binding; this
    release binds it once, at its first poll, and does not rebind it."""
    with native() as s:
        catch_up(s)
        doc = s["authority"].view()[0]
        bound, rows = dict(doc["origin_ids"]), dict(doc["origin_xmins"])
        legacy = {
            k: v
            for k, v in doc.items()
            if k not in ("control_origins", "origin_ids", "origin_xmins")
        }
        s["conn"].execute(
            "UPDATE smplcache_control SET document=%s WHERE namespace=%s",
            (encode(legacy), s["namespace"]),
        )
        assert set(s["authority"].view()[0]) == set(legacy)
        s["conn"].execute(f'INSERT INTO "{s["schema"]}".items VALUES (80, 1, 3)')
        catch_up(s)
        doc = s["authority"].view()[0]
        assert doc["control_origins"] == "pool-v1" and doc["origin_ids"] == bound
        assert doc["origin_xmins"] == rows
        assert_oracle(s)


class _XidProbe:
    """A control connection that records the transaction id of every
    transaction in which it locks a row (``FOR UPDATE``)."""

    def __init__(self, conn, xids):
        self._conn, self._xids = conn, xids

    def execute(self, query, *args, **kwargs):
        result = self._conn.execute(query, *args, **kwargs)
        if "FOR UPDATE" in str(query):
            xid = self._conn.execute(
                "SELECT pg_current_xact_id_if_assigned()::text"
            ).fetchone()[0]
            self._xids.add(int(xid) % 2**32)
        return result

    def __getattr__(self, name):
        return getattr(self._conn, name)


@pytest.mark.parametrize("background", [False, True])
def test_production_native_repeated_ambiguous_bootstraps_stay_bounded(
    monkeypatch, background
):
    """SUC-1 (owner P3-4): each failed bootstrap whose COMMIT reply was lost
    settles its outcome with a row-locking read outside any control origin.
    Five of them, on another namespace of the database, leave the running
    worker's recovery and drain bounded: none of their transactions is
    decoded, no generation is published for them and it stays ready.

    PostgreSQL promises no quiet database: any other commit (autovacuum's
    ANALYZE of a catalog, another client's DDL or writes) decodes as a
    transaction with no bound change and the worker publishes it. Exactly
    that made this test's former exact generation count fail on the shared
    ``postgres`` database. The count is now held against what a private slot
    decodes (``decoded_from_now``); ``background`` commits an ANALYZE between
    the bootstraps, which must decode and be published, while no settled
    read is."""
    import psycopg

    with scratch_database() as (dsn, _), _env(monkeypatch, dsn), native() as s:
        catch_up(s)
        generation = s["authority"].view()[0]["generation"]
        slot = "smplamb_" + uuid.uuid4().hex[:8]
        namespace = "ambiguous-" + slot
        other = PostgresSource(dsn, slot, s["catalog"].relations)
        identity = replace(s["identity"], stream=slot)
        authority = other.authority(namespace)
        lease = authority.acquire(identity, "ambiguous-owner", 300_000)
        mirror = RedisMirror(s["client"], namespace)
        stack = {"publisher": Publisher(authority, identity, lease, mirror)}
        worker = PostgresWorker(other, s["catalog"], stack["publisher"])
        settled_xids: set[int] = set()
        analyzed = None
        probe_connect = authority.connect
        try:
            with decoded_from_now(s) as decoded_since:
                for attempt in range(5):
                    authority.connect = lambda: _XidProbe(probe_connect(), settled_xids)
                    state, real_connect = _lose_the_bootstrap_commit(
                        stack, 0.3, outcome="rollback"
                    )
                    try:
                        with pytest.raises(psycopg.OperationalError):
                            worker.bootstrap()
                    finally:
                        state["thread"].join(30)
                        authority.close()
                        authority.connect = probe_connect
                        stack["publisher"].fault = lambda _: None
                    assert _slot_row(s["conn"], slot) is None
                    if background and attempt == 2:
                        analyzed = background_commit(s["conn"])
                assert len(settled_xids) >= 5
                s["worker"].recover()
                catch_up(s)
                doc = s["authority"].view()[0]
                assert doc["status"] == "ready"
                for _ in range(5):
                    poll_without_row_change(s)
                transactions = decoded_since()
            published = assert_background_generations(
                s, generation, transactions, ours=settled_xids
            )
            if background:
                assert transactions[analyzed] == [] and published >= 1
            assert s["authority"].view()[0]["status"] == "ready"
            assert_oracle(s)
        finally:
            s["conn"].execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots"
                " WHERE slot_name=%s",
                (slot,),
            )
            s["conn"].execute(
                "DELETE FROM smplcache_control WHERE namespace=%s", (namespace,)
            )


def _foreign_origin_write(dsn, origin, sql):
    """Commit ``sql`` as an unrelated replication origin would (a
    subscription's apply worker, say)."""
    import psycopg

    with psycopg.connect(dsn) as writer:
        writer.execute("SELECT pg_replication_origin_session_setup(%s)", (origin,))
        writer.execute(sql)
        writer.commit()
        writer.execute("SELECT pg_replication_origin_session_reset()")
        writer.commit()


def _origin_row(conn, name):
    return conn.execute(
        "SELECT roident, xmin::text FROM pg_replication_origin WHERE roname=%s",
        (name,),
    ).fetchone()


def _source_sum(s, tenant=1):
    return (
        s["conn"]
        .execute(
            f'SELECT SUM(amount) FROM "{s["schema"]}".items WHERE tenant_id=%s',
            (tenant,),
        )
        .fetchone()[0]
    )


@pytest.mark.parametrize("polling", [False, True])
def test_production_native_identifier_reused_by_a_foreign_origin_is_refused(
    monkeypatch, polling
):
    """SUC-2 (review 4, HIGH): the namespace's pool origin (identifier r) is
    dropped; an unrelated origin is given r, commits a source row and is
    dropped; an ordinary authority start recreates the pool origin, which is
    given r again. The identifiers are as bound, but the decode would filter
    r, and r also tags the unrelated origin's row: the cache would certify
    {(): 10} against a source SUM of 1010. The origin's catalog row is new,
    so the source refuses instead, whether or not the worker polled inside
    that window. The origin is another namespace's member of the pool: a
    polling worker that refuses records its block under its own origin and
    would recreate that one itself, at whichever identifier is free then."""
    import threading

    import psycopg

    from smplcache.production import control_origin_index, control_origin_names

    with scratch_database() as (dsn, oid), _env(monkeypatch, dsn), native() as s:
        conn = s["conn"]
        name = control_origin_names(oid)[(control_origin_index(s["namespace"]) + 1) % 4]
        catch_up(s)
        bound = s["authority"].view()[0]
        r, xmin = _origin_row(conn, name)
        assert (bound["origin_ids"][name], bound["origin_xmins"][name]) == (
            r,
            int(xmin),
        )
        stop, polls = threading.Event(), []

        def loop():
            while not stop.is_set():
                try:
                    polls.append(s["worker"].poll())
                except ProductionError as exc:
                    polls.append(str(exc))
                    return
                time.sleep(0.05)

        poller = threading.Thread(target=loop)
        if polling:
            poller.start()
        squatters = []
        try:
            conn.execute("SELECT pg_replication_origin_drop(%s)", (name,))
            squatters = _squat_origin_id(conn, r)
            _foreign_origin_write(
                dsn,
                squatters[-1],
                f'INSERT INTO "{s["schema"]}".items VALUES (90, 1, 1000)',
            )
            _drop_origins(conn, squatters)
            squatters = []
            Authority(
                lambda: psycopg.connect(dsn, connect_timeout=5),
                "restart-" + uuid.uuid4().hex[:6],
                postgres=True,
            )
        finally:
            _drop_origins(conn, squatters)
            stop.set()
            if polling:
                poller.join(30)
        recreated = _origin_row(conn, name)
        assert recreated[0] == r and recreated[1] != xmin
        with pytest.raises(ProductionError, match="^control_origin_replaced$"):
            catch_up(s)
        doc = s["authority"].view()[0]
        assert (doc["status"], doc["reason"]) == ("blocked", "control_origin_replaced")
        assert _source_sum(s) == 1010
        result = s["reader"].read("tenant-1", grant(s, 1))
        assert not result.hit, result


def test_production_native_origin_replaced_during_bootstrap_is_refused(monkeypatch):
    """SUC-2 (review 4, M8): a pool origin replaced while the slot is new (here
    inside the bootstrap's own construction, with its identifier kept) may
    leave control writes of the old one in the slot's WAL. The bootstrap
    compares the binding it published with the origins read before the slot
    existed, and blocks."""
    from smplcache.production import control_origin_index, control_origin_names

    with (
        scratch_database() as (dsn, oid),
        _env(monkeypatch, dsn),
        native(bootstrap=False) as s,
    ):
        conn = s["conn"]
        other = control_origin_names(oid)[
            (control_origin_index(s["namespace"]) + 1) % 4
        ]
        before = _origin_row(conn, other)
        real = s["catalog"].bootstrap

        def bootstrap(*args, **kwargs):
            conn.execute("SELECT pg_replication_origin_drop(%s)", (other,))
            conn.execute("SELECT pg_replication_origin_create(%s)", (other,))
            return real(*args, **kwargs)

        s["catalog"].bootstrap = bootstrap
        with pytest.raises(ProductionError, match="^control_origin_replaced$"):
            s["worker"].bootstrap()
        after = _origin_row(conn, other)
        assert after[1] != before[1]
        doc = s["authority"].view()[0]
        assert (doc["status"], doc["reason"]) == ("blocked", "control_origin_replaced")
        assert doc["origin_xmins"][other] == int(after[1])
        assert _slot_exists(s)


def test_production_native_origin_replaced_during_the_decode_is_refused(monkeypatch):
    """SUC-2 (review 4, M6): an origin replaced after the pre-decode check
    and before the decode reads its WAL: the check after the decode refuses
    the rows the decode produced."""
    from smplcache.production import control_origin_index, control_origin_names

    with scratch_database() as (dsn, oid), _env(monkeypatch, dsn), native() as s:
        conn, source = s["conn"], s["worker"].source
        other = control_origin_names(oid)[
            (control_origin_index(s["namespace"]) + 1) % 4
        ]
        catch_up(s)
        generation = s["authority"].view()[0]["generation"]
        conn.execute(f'INSERT INTO "{s["schema"]}".items VALUES (91, 1, 5)')
        real = source._peek_rows

        def peek_rows(*args, **kwargs):
            conn.execute("SELECT pg_replication_origin_drop(%s)", (other,))
            conn.execute("SELECT pg_replication_origin_create(%s)", (other,))
            source._peek_rows = real
            return real(*args, **kwargs)

        source._peek_rows = peek_rows
        with pytest.raises(ProductionError, match="^control_origin_replaced$"):
            s["worker"].poll()
        doc = s["authority"].view()[0]
        assert doc["generation"] == generation
        assert (doc["status"], doc["reason"]) == ("blocked", "control_origin_replaced")


def test_production_native_control_origin_added_after_binding_is_refused(monkeypatch):
    """SUC-2 (review 4, M7): a control origin that appears after the binding
    (one start of an older release creates the pre-pool origin) is not in
    the slot's filter; its control writes would decode as source
    transactions. The bound set must equal the current one, not just be
    contained in it."""
    from smplcache.production import CONTROL_ORIGIN_PREFIX

    with scratch_database() as (dsn, oid), _env(monkeypatch, dsn), native() as s:
        conn = s["conn"]
        catch_up(s)
        legacy = CONTROL_ORIGIN_PREFIX + oid
        assert legacy not in s["authority"].view()[0]["origin_ids"]
        conn.execute("SELECT pg_replication_origin_create(%s)", (legacy,))
        _write_under_origin(s, legacy, f'UPDATE "{s["schema"]}".items SET amount=1')
        with pytest.raises(ProductionError, match="^control_origin_replaced$"):
            s["worker"].poll()
        doc = s["authority"].view()[0]
        assert (doc["status"], doc["reason"]) == ("blocked", "control_origin_replaced")


def test_production_native_origin_rows_are_stable_and_identify_each_incarnation(
    monkeypatch,
):
    """The bound ``xmin`` of an origin's catalog row: readable by a role with
    no privileges beyond PUBLIC's, unchanged by VACUUM (FREEZE) of the
    catalog (the raw xmin is kept; freezing only sets hint bits), and
    different after every drop and recreate, also when the identifier is
    the same."""
    from smplcache.production import control_origin_index, control_origin_names

    with scratch_database() as (dsn, oid), _env(monkeypatch, dsn), native() as s:
        conn = s["conn"]
        catch_up(s)
        doc = s["authority"].view()[0]
        pool = control_origin_names(oid)[:4]
        rows = {name: _origin_row(conn, name) for name in pool}
        assert {n: (r[0], int(r[1])) for n, r in rows.items()} == {
            n: (doc["origin_ids"][n], doc["origin_xmins"][n]) for n in pool
        }
        conn.execute("VACUUM (FREEZE) pg_catalog.pg_replication_origin")
        assert {name: _origin_row(conn, name) for name in pool} == rows
        assert s["worker"].poll() is False
        with conn.transaction():
            role = "smplrole_" + uuid.uuid4().hex[:8]
            conn.execute(f'CREATE ROLE "{role}" NOLOGIN')
            conn.execute(f'SET LOCAL ROLE "{role}"')
            assert {name: _origin_row(conn, name) for name in pool} == rows
            conn.execute("RESET ROLE")
            conn.execute(f'DROP ROLE "{role}"')
        # Another namespace's pool origin, so no control write of this
        # worker recreates it. PostgreSQL gives the lowest free identifier:
        # once recreated, each drop and recreate gets the one it just freed
        # (the first may take a lower one another database freed earlier).
        target = pool[(control_origin_index(s["namespace"]) + 1) % 4]
        previous, seen = rows[target][0], {rows[target][1]}
        same = 0
        for _ in range(20):
            conn.execute("SELECT pg_replication_origin_drop(%s)", (target,))
            conn.execute("SELECT pg_replication_origin_create(%s)", (target,))
            ident, xmin = _origin_row(conn, target)
            same += ident == previous
            assert xmin not in seen, "every incarnation has a new row"
            previous, seen = ident, seen | {xmin}
        assert same >= 19, same
        with pytest.raises(ProductionError, match="^control_origin_replaced$"):
            s["worker"].poll()


def _as_main_wrote(s):
    """Rewrite the namespace's stored document in the exact form main
    (f77cab4) writes it: the same canonical JSON text, without the
    ``origin_xmins`` pair (main has no such key and refuses it)."""
    from smplcache.production import canonical

    conn = s["conn"]
    raw = conn.execute(
        "SELECT document FROM smplcache_control WHERE namespace=%s",
        (s["namespace"],),
    ).fetchone()[0]
    tagged = json.loads(raw)
    assert tagged[0] == "dict"
    pairs = [pair for pair in tagged[1] if pair[0] != ["str", "origin_xmins"]]
    assert len(pairs) == len(tagged[1]) - 1
    assert ["str", "origin_ids"] in [pair[0] for pair in pairs]
    text = canonical(["dict", pairs])
    conn.execute(
        "UPDATE smplcache_control SET document=%s WHERE namespace=%s",
        (text, s["namespace"]),
    )
    return text


def _relet(s):
    authority = s["publisher"].authority
    authority.release(s["publisher"].lease)
    s["publisher"].lease = authority.acquire(s["identity"], "native-owner", 300_000)


def test_production_native_rows_are_bound_only_at_lease_acquisition(monkeypatch):
    """A document main wrote has identifiers and no rows. Only a lease
    acquisition of this release binds its rows, as they are then, when
    every identifier still matches: trust on first use, as the identifier
    binding itself was (nothing in the catalog shows a same-identifier
    recreation made before that). A poll never binds them (the next test:
    it refuses)."""
    from smplcache.production import ORIGIN_ROW_FIELD, control_origin_name

    with scratch_database() as (dsn, oid), _env(monkeypatch, dsn), native() as s:
        conn = s["conn"]
        name = control_origin_name(oid, s["namespace"])
        catch_up(s)
        _as_main_wrote(s)
        assert ORIGIN_ROW_FIELD not in s["authority"].view()[0]
        _relet(s)
        doc = s["authority"].view()[0]
        assert doc["status"] == "ready"
        assert doc[ORIGIN_ROW_FIELD] == {
            n: int(_origin_row(conn, n)[1]) for n in doc["origin_ids"]
        }
        assert doc[ORIGIN_ROW_FIELD][name] == int(_origin_row(conn, name)[1])
        s["conn"].execute(f'INSERT INTO "{s["schema"]}".items VALUES (61, 1, 2)')
        catch_up(s)
        assert_oracle(s)


def test_production_native_a_peek_without_rows_refuses(monkeypatch):
    """Identifiers without rows at a poll (a lease taken before this
    release, kept across the upgrade): the poll does not bind them and the
    peek refuses with ``control_origin_replaced``, which blocks."""
    from smplcache.production import ORIGIN_ROW_FIELD

    with scratch_database() as (dsn, _), _env(monkeypatch, dsn), native() as s:
        catch_up(s)
        _as_main_wrote(s)
        s["conn"].execute(f'INSERT INTO "{s["schema"]}".items VALUES (62, 1, 2)')
        with pytest.raises(ProductionError, match="^control_origin_replaced$"):
            s["worker"].poll()
        doc = s["authority"].view()[0]
        assert ORIGIN_ROW_FIELD not in doc or doc[ORIGIN_ROW_FIELD] is None
        assert (doc["status"], doc["reason"]) == ("blocked", "control_origin_replaced")
        assert not s["reader"].read("tenant-1", grant(s, 1)).hit


def test_production_native_identifier_mismatch_at_acquisition_blocks(monkeypatch):
    """Review 1 of #63: a lease acquisition that finds a main-written
    document's identifiers no longer matching records it at once (blocked,
    ``control_origin_replaced``) and binds nothing. A same-identifier
    recreation before the first poll (a foreign origin used the identifier
    to commit a source row meanwhile) then cannot turn the observed
    mismatch into a trusted binding: the source SUM is 1010 and nothing
    serves 10."""
    import psycopg

    from smplcache.production import (
        ORIGIN_ROW_FIELD,
        control_origin_index,
        control_origin_names,
    )

    with scratch_database() as (dsn, oid), _env(monkeypatch, dsn), native() as s:
        conn = s["conn"]
        name = control_origin_names(oid)[(control_origin_index(s["namespace"]) + 1) % 4]
        catch_up(s)
        _as_main_wrote(s)
        r = s["authority"].view()[0]["origin_ids"][name]
        s["publisher"].authority.release(s["publisher"].lease)
        conn.execute("SELECT pg_replication_origin_drop(%s)", (name,))
        s["publisher"].lease = s["publisher"].authority.acquire(
            s["identity"], "native-owner", 300_000
        )
        doc = s["authority"].view()[0]
        assert (doc["status"], doc["reason"]) == ("blocked", "control_origin_replaced")
        assert doc.get(ORIGIN_ROW_FIELD) is None
        squatters = _squat_origin_id(conn, r)
        try:
            _foreign_origin_write(
                dsn,
                squatters[-1],
                f'INSERT INTO "{s["schema"]}".items VALUES (90, 1, 1000)',
            )
        finally:
            _drop_origins(conn, squatters)
        Authority(
            lambda: psycopg.connect(dsn, connect_timeout=5),
            "restart-" + uuid.uuid4().hex[:6],
            postgres=True,
        ).close()
        assert _origin_row(conn, name)[0] == r
        with pytest.raises(ProductionError, match="^control_origin_replaced$"):
            catch_up(s)
        # Another lease does not bind either: the block stands.
        _relet(s)
        doc = s["authority"].view()[0]
        assert (doc["status"], doc["reason"]) == ("blocked", "control_origin_replaced")
        assert doc.get(ORIGIN_ROW_FIELD) is None
        assert _source_sum(s) == 1010
        assert not s["reader"].read("tenant-1", grant(s, 1)).hit


def test_production_native_a_new_lease_never_rebinds_rows(monkeypatch):
    """Review 1 of #63 (F8): rows once bound are never rebound. A same-
    identifier recreation (with a foreign source row under the identifier)
    followed by a worker restart's new lease still refuses."""
    import psycopg

    from smplcache.production import (
        ORIGIN_ROW_FIELD,
        control_origin_index,
        control_origin_names,
    )

    with scratch_database() as (dsn, oid), _env(monkeypatch, dsn), native() as s:
        conn, authority = s["conn"], s["publisher"].authority
        name = control_origin_names(oid)[(control_origin_index(s["namespace"]) + 1) % 4]
        catch_up(s)
        bound = dict(s["authority"].view()[0][ORIGIN_ROW_FIELD])
        r, _ = _origin_row(conn, name)
        authority.release(s["publisher"].lease)
        conn.execute("SELECT pg_replication_origin_drop(%s)", (name,))
        squatters = _squat_origin_id(conn, r)
        try:
            _foreign_origin_write(
                dsn,
                squatters[-1],
                f'INSERT INTO "{s["schema"]}".items VALUES (90, 1, 1000)',
            )
        finally:
            _drop_origins(conn, squatters)
        Authority(
            lambda: psycopg.connect(dsn, connect_timeout=5),
            "restart-" + uuid.uuid4().hex[:6],
            postgres=True,
        ).close()
        assert _origin_row(conn, name)[0] == r
        s["publisher"].lease = authority.acquire(s["identity"], "native-owner", 300_000)
        assert s["authority"].view()[0][ORIGIN_ROW_FIELD] == bound
        with pytest.raises(ProductionError, match="^control_origin_replaced$"):
            catch_up(s)
        assert _source_sum(s) == 1010
        assert not s["reader"].read("tenant-1", grant(s, 1)).hit


def test_production_native_cutover_fence_lease_boundary(monkeypatch):
    """A lease is live while ``expires`` is past the server time and over at
    ``expires`` itself (``acquire`` takes over a lease at exactly that
    instant), so an older worker's lease blocks the cutover up to, not at,
    its expiry."""
    import psycopg

    from smplcache.production import postgres_incarnation

    with scratch_database() as (dsn, _):
        new = Authority(
            lambda: psycopg.connect(dsn, connect_timeout=5), "boundary", postgres=True
        )
        with psycopg.connect(dsn, autocommit=True) as conn:
            identity = Identity(
                "pg", postgres_incarnation(conn), "s", "q", "s", "sec", "b"
            )
            conn.execute(
                "INSERT INTO smplcache_control VALUES (%s, %s)",
                ("old", _old_release_document(identity, 5_000)),
            )
            assert new._cutover_blockers(conn, 4_999) == ["old"]
            assert new._cutover_blockers(conn, 5_000) == []
            assert new._cutover_blockers(conn, 5_001) == []


def test_production_native_a_new_lease_keeps_the_origin_binding():
    """A worker restart re-acquires the lease; the origin binding made at
    bootstrap survives it, so a replaced control origin is still refused
    rather than silently rebound to the current identifiers."""
    with native() as s:
        authority, lease = s["publisher"].authority, s["publisher"].lease
        bound = dict(s["authority"].view()[0]["origin_ids"])
        rows = dict(s["authority"].view()[0]["origin_xmins"])
        assert bound and set(rows) == set(bound)
        authority.release(lease)
        authority.acquire(s["identity"], "restarted-owner", 300_000)
        doc = s["authority"].view()[0]
        assert doc["control_origins"] == "pool-v1" and doc["origin_ids"] == bound
        assert doc["origin_xmins"] == rows


def test_production_native_a_63_byte_relation_name_is_the_name_used():
    """PR #61 review 4 (finding 7): a 63-byte relation name (PostgreSQL's
    identifier limit) is bound and read as itself; one byte more is refused
    before any query, instead of PostgreSQL truncating it to another name."""
    with native(bootstrap=False) as s:
        schema, name = s["schema"], "t" * 63
        s["conn"].execute(
            f'CREATE TABLE "{schema}".{name} (id INTEGER PRIMARY KEY, amount NUMERIC)'
        )
        s["conn"].execute(f'ALTER TABLE "{schema}".{name} REPLICA IDENTITY FULL')
        relation = f"{schema}.{name}"
        metadata = PostgresSource(s["dsn"], s["slot"], {relation}).metadata()
        assert set(metadata) == {relation}
        assert [c[0] for c in metadata[relation]["columns"]] == ["id", "amount"]
        with pytest.raises(
            ProductionError, match="^schema_qualified_relations_required$"
        ):
            PostgresSource(s["dsn"], s["slot"], {relation + "t"})
