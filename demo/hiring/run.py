# License: Proprietary — All Rights Reserved.
# Copyright 2026 Jeremy Carroll
"""A bounded, real-database walkthrough. Never run against customer databases.

PostgreSQL uses the actual production WAL worker and Redis mirror. SQL Server
uses real SQL and explicitly labelled before/after replay, not a CDC connector.
Only generated schemas/keys belonging to this invocation are removed.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
import secrets
import time
import traceback
from typing import Any
import uuid

from smplcache import ReadContext, parse_sql
from smplcache.production import (
    Identity,
    Publisher,
    Reader,
    RedisMirror,
    TokenAuthority,
    binary_fingerprint,
)
from smplcache.production_postgres import PostgresSource, PostgresWorker
from smplcache.production_runtime import Binding, RuntimeCatalog, lsn_text
from smplcache.smplcache import AggregateCache, WriteEvent, process_event


def amount_value(raw: str) -> Decimal:
    try:
        value = Decimal(raw)
    except InvalidOperation as exc:
        raise ValueError("Amount must be a decimal") from exc
    if not value.is_finite() or not Decimal("0") <= value <= Decimal("10000"):
        raise ValueError("Amount must be between 0 and 10000")
    if value != value.quantize(Decimal("0.01")):
        raise ValueError("Amount must have at most two decimal places")
    return value


class DemoCheckError(RuntimeError):
    """A fixed, credential-free assertion message owned by the walkthrough."""


def check(condition: bool, message: str) -> None:
    if not condition:
        raise DemoCheckError(message)


def scalar(cursor: Any) -> Any:
    row = cursor.fetchone()
    if row is None:
        raise RuntimeError("Expected one database result")
    return row[0]


class Evidence:
    def __init__(self, output: Path, amount: Decimal) -> None:
        output.mkdir(parents=True, exist_ok=False)
        self.output = output
        self.started = time.monotonic()
        self.data: dict[str, Any] = {
            "version": 1,
            "run_id": uuid.uuid4().hex,
            "started_at": datetime.now(timezone.utc).isoformat(),
            "commit": os.environ.get("SMPLCACHE_COMMIT", "unrecorded"),
            "amount": str(amount),
            "status": "running",
            "capture": {
                "postgres": "Native PostgreSQL WAL via wal2json; production worker",
                "sqlserver": "Real T-SQL and SQL oracle; scripted before/after replay",
                "redis": "Real Redis mirror of PostgreSQL durable generations",
            },
            "steps": [],
            "services": {},
            "limits": [
                "Synthetic demonstration data; no customer workload or speed claim.",
                "Strict authenticated reader; PostgreSQL metadata checks still occur.",
                "SQL Server event replay is not native SQL Server CDC capture.",
                "Injected publication failure is not an operating-system crash.",
            ],
        }
        image_receipt = os.environ.get("SMPL_DEMO_IMAGE_RECEIPT")
        if image_receipt:
            images = Path(image_receipt).read_text(encoding="utf-8")
            check(len(images) <= 4096, "Image receipt exceeds size bound")
            self.data["image_receipt"] = images.splitlines()
        self.save()

    def save(self) -> None:
        temporary = self.output / "report.tmp"
        temporary.write_text(json.dumps(self.data, indent=2), encoding="utf-8")
        temporary.replace(self.output / "report.json")

    def step(self, database: str, title: str, **facts: Any) -> None:
        entry = {
            "index": len(self.data["steps"]) + 1,
            "elapsed_s": round(time.monotonic() - self.started, 3),
            "database": database,
            "title": title,
            **facts,
        }
        self.data["steps"].append(entry)
        self.save()
        print(json.dumps(entry), flush=True)


def postgres_demo(evidence: Evidence, amount: Decimal) -> None:
    import psycopg
    import redis

    check(
        os.environ.get("SMPL_DEMO_DISPOSABLE") == "1", "Disposable demo host required"
    )
    dsn = os.environ["SMPL_DEMO_PG_DSN"]
    client = redis.Redis.from_url(os.environ["SMPL_DEMO_REDIS_URL"], socket_timeout=5)
    conn = psycopg.connect(dsn, autocommit=True, connect_timeout=5)
    suffix = uuid.uuid4().hex[:12]
    schema = "hiring_" + suffix
    namespace = "hiring-" + suffix
    source = worker_source = authority = worker_authority = None
    publisher = worker = reader = None
    slot = schema
    table = f'"{schema}".orders'
    schema_created = False
    try:
        # Explicit launcher opt-in, not an assertion that an arbitrary DSN is safe.
        check(
            os.environ.get("SMPL_DEMO_DISPOSABLE") == "1",
            "Disposable demo host required",
        )
        evidence.data["services"]["postgres"] = scalar(conn.execute("SELECT version()"))
        evidence.data["services"]["redis"] = client.info("server")["redis_version"]
        conn.execute(f'CREATE SCHEMA "{schema}"')
        schema_created = True
        conn.execute(
            f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL, "
            "amount NUMERIC NOT NULL, note_version INTEGER NOT NULL DEFAULT 0)"
        )
        conn.execute(f"ALTER TABLE {table} REPLICA IDENTITY FULL")
        conn.execute(f"INSERT INTO {table} VALUES (1,1,120,0),(2,1,80,0),(3,2,150,0)")
        sql = f"SELECT SUM(amount) FROM {schema}.orders WHERE tenant_id = current_setting('app.tenant_id')::int"
        parsed = parse_sql(sql, dialect="postgres")
        if not parsed.is_supported or parsed.shape is None:
            raise RuntimeError("Demo SQL was not admitted")
        contexts = [
            ReadContext(
                {"app.tenant_id": t}, source_id="pg-demo", policy_version="demo-v1"
            )
            for t in (1, 2)
        ]
        catalog = RuntimeCatalog(
            [Binding(f"tenant-{t}", parsed.shape, c) for t, c in zip((1, 2), contexts)]
        )
        source = PostgresSource(dsn, slot, catalog.relations)
        incarnation, schema_hash = source.inspect()
        identity = Identity(
            "pg-demo",
            incarnation,
            slot,
            catalog.fingerprint,
            schema_hash,
            "demo-v1",
            binary_fingerprint(),
        )
        authority = source.authority(namespace)
        worker_source = PostgresSource(dsn, slot, catalog.relations, persistent=True)
        worker_authority = worker_source.authority(namespace, persistent=True)
        lease = worker_authority.acquire(identity, "demo-worker", 300_000)
        mirror = RedisMirror(client, namespace)
        publisher = Publisher(worker_authority, identity, lease, mirror)
        worker = PostgresWorker(worker_source, catalog, publisher, max_coalesce=1)
        tokens = TokenAuthority(secrets.token_bytes(32), namespace)
        subject = scalar(conn.execute("SELECT current_user"))
        grants = {subject: frozenset(c.digest for c in contexts)}
        reader = Reader(
            authority,
            identity,
            tokens,
            mirror,
            source.authorizer(identity, grants, authority, catalog),
        )

        def grant(tenant: int = 1) -> str:
            return tokens.issue(
                identity,
                subject=subject,
                context=contexts[tenant - 1].digest,
                policy_epoch=authority.view()[0]["policy_epoch"],
            )

        def drain() -> None:
            assert worker is not None
            until = time.monotonic() + 30
            while time.monotonic() < until:
                if not worker.poll():
                    return
            raise RuntimeError("WAL catch-up timed out")

        def observed(
            title: str, statement: str, expected_kind: str | None = None
        ) -> dict[str, Any]:
            manifest = authority.view()[0]["manifest"]
            receipts = [
                {"key": r.get("key"), "kind": r.get("kind"), "reason": r.get("reason")}
                for r in manifest["receipts"]
            ]
            values = []
            for tenant in (1, 2):
                result = reader.read(f"tenant-{tenant}", grant(tenant))
                origin = scalar(
                    conn.execute(
                        f"SELECT SUM(amount) FROM {table} WHERE tenant_id=%s", (tenant,)
                    )
                )
                check(
                    result.hit and result.value == {(): origin},
                    "Cache and origin disagree",
                )
                values.append(
                    {
                        "tenant": tenant,
                        "cache": str(result.value[()]),
                        "origin": str(origin),
                        "matches": True,
                    }
                )
            if expected_kind:
                check(
                    any(r["kind"] == expected_kind for r in receipts),
                    "Expected maintenance decision absent",
                )
            evidence.step(
                "PostgreSQL + Redis",
                title,
                sql=statement,
                decision=expected_kind or "verified",
                generation=manifest["generation"],
                offset=lsn_text(manifest["offset"]),
                receipts=receipts,
                values=values,
                oracle_queries=2,
            )
            return manifest

        worker.bootstrap()
        observed("Aligned snapshot and first Redis generation", sql)
        conn.execute(f"UPDATE {table} SET note_version=note_version+1 WHERE id=2")
        drain()
        observed(
            "An unrelated column preserves the aggregate",
            "UPDATE orders SET note_version=note_version+1 WHERE id=2",
            "preserve",
        )
        conn.execute(f"UPDATE {table} SET amount=%s WHERE id=2", (amount,))
        drain()
        before_rollback = observed(
            (
                "A committed amount change repairs the aggregate"
                if amount != 80
                else "Writing the same amount preserves the aggregate"
            ),
            f"UPDATE orders SET amount={amount} WHERE id=2",
            "repair" if amount != 80 else "preserve",
        )
        conn.execute("BEGIN")
        conn.execute(f"UPDATE {table} SET amount=9999 WHERE id=2")
        conn.execute("ROLLBACK")
        drain()
        after_rollback = observed(
            "Rollback leaves the committed answer unchanged",
            "BEGIN; UPDATE orders SET amount=9999 WHERE id=2; ROLLBACK",
        )
        check(
            after_rollback["outputs"] == before_rollback["outputs"],
            "Rollback leaked into output",
        )
        denied = reader.read("tenant-2", grant(1))
        check(
            not denied.hit and denied.value is None,
            "Cross-tenant cache read was not refused",
        )
        evidence.step(
            "PostgreSQL + Redis",
            "Tenant 1 grant cannot read tenant 2",
            decision="refuse",
            reason=denied.reason,
            cached_value=None,
        )
        client.delete(mirror.prefix + "current")
        missing = reader.read("tenant-1", grant())
        check(
            not missing.hit and missing.value is None,
            "Missing Redis evidence was served",
        )
        fallback = scalar(
            conn.execute(f"SELECT SUM(amount) FROM {table} WHERE tenant_id=1")
        )
        evidence.step(
            "PostgreSQL + Redis",
            "Missing mirror causes a miss, then explicit origin fallback",
            decision="refuse",
            reason=missing.reason,
            cached_value=None,
            authorized_origin_value=str(fallback),
            oracle_queries=1,
        )
        worker.recover()
        observed(
            "Durable authority reconstructs the Redis mirror",
            "PostgresWorker.recover()",
        )

        conn.execute(f"UPDATE {table} SET amount=amount+1 WHERE id=2")

        def interrupt(point: str) -> None:
            if point == "after_commit":
                raise ConnectionError("Injected publication acknowledgement loss")

        publisher.fault = interrupt
        interrupted = False
        try:
            worker.poll()
        except ConnectionError:
            interrupted = True
        check(interrupted, "Publication fault injection did not execute")
        committed_generation = authority.view()[0]["generation"]
        evidence.step(
            "PostgreSQL + Redis",
            "Injected reply loss after durable commit",
            decision="interrupted",
            generation=committed_generation,
            fault="after_commit; injected exception, not OS process loss",
        )
        worker_authority.release(publisher.lease)
        worker_authority.close()
        worker_source.close()
        worker_source = PostgresSource(dsn, slot, catalog.relations, persistent=True)
        worker_authority = worker_source.authority(namespace, persistent=True)
        lease = worker_authority.acquire(identity, "demo-recovery-worker", 300_000)
        publisher = Publisher(worker_authority, identity, lease, mirror)
        worker = PostgresWorker(worker_source, catalog, publisher, max_coalesce=1)
        worker.recover()
        check(
            authority.view()[0]["generation"] == committed_generation,
            "Recovery duplicated the committed generation",
        )
        drain()
        observed(
            "New worker session recovers without applying the delta twice",
            "Acquire new fence; recover; resume WAL",
        )
    finally:
        # Close sessions first; only this invocation's generated names are touched.
        for resource in (worker_authority, worker_source, authority, source):
            if resource is not None:
                resource.close()
        try:
            if schema_created:
                conn.execute(
                    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=%s AND NOT active",
                    (slot,),
                )
                conn.execute(f'DROP SCHEMA "{schema}" CASCADE')
                if scalar(
                    conn.execute("SELECT to_regclass('public.smplcache_control')")
                ):
                    conn.execute(
                        "DELETE FROM smplcache_control WHERE namespace=%s", (namespace,)
                    )
                client.delete(RedisMirror(client, namespace).prefix + "current")
        finally:
            conn.close()
            client.close()


def sqlserver_demo(evidence: Evidence, amount: Decimal) -> None:
    import pymssql

    check(
        os.environ.get("SMPL_DEMO_DISPOSABLE") == "1", "Disposable demo host required"
    )
    conn = pymssql.connect(
        server=os.environ["SMPL_DEMO_MSSQL_HOST"],
        user="sa",
        password=os.environ["SMPL_DEMO_MSSQL_PASSWORD"],
        database="tempdb",
        autocommit=True,
        login_timeout=10,
        timeout=20,
    )
    table = "hiring_" + uuid.uuid4().hex[:12]
    created = False
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT @@VERSION")
            evidence.data["services"]["sqlserver"] = cur.fetchone()[0]
            cur.execute(
                f"CREATE TABLE [{table}] (id INT PRIMARY KEY, amount DECIMAL(12,2) NOT NULL, note_version INT NOT NULL)"
            )
            created = True
            cur.execute(f"INSERT INTO [{table}] VALUES (1,120,0),(2,80,0)")
            shape = parse_sql(f"SELECT SUM(amount) FROM {table}", dialect="tsql").shape
            if shape is None:
                raise RuntimeError("SQL Server demo shape not admitted")
            rows = [
                {"id": 1, "amount": Decimal(120), "note_version": 0},
                {"id": 2, "amount": Decimal(80), "note_version": 0},
            ]
            cache = AggregateCache.from_rows(shape, rows)

            def oracle() -> Decimal:
                cur.execute(f"SELECT SUM(amount) FROM [{table}]")
                return Decimal(str(cur.fetchone()[0]))

            def record(title: str, decision: Any, statement: str) -> None:
                expected = oracle()
                valid = decision.kind.value in ("preserve", "repair")
                if valid:
                    check(cache.values == {(): expected}, "SQL Server oracle mismatch")
                evidence.step(
                    "SQL Server",
                    title,
                    capture="Scripted before/after event replay after real T-SQL",
                    sql=statement,
                    decision=decision.kind.value,
                    reason=decision.reason,
                    cache_value=str(cache.values[()]) if valid else None,
                    origin_value=str(expected),
                    oracle_queries=1,
                    matches=valid,
                )

            cur.execute(f"UPDATE [{table}] SET note_version=1 WHERE id=2")
            d = process_event(
                shape,
                cache,
                WriteEvent(
                    relation=table,
                    old=rows[1],
                    new={**rows[1], "note_version": 1},
                    changed_cols={"note_version"},
                    explicit_operation="UPDATE",
                ),
            )
            check(d.kind.value == "preserve", "SQL Server preserve absent")
            record(
                "Real T-SQL update; irrelevant-column replay preserves",
                d,
                "UPDATE orders SET note_version=1 WHERE id=2",
            )
            cur.execute(f"UPDATE [{table}] SET amount=%s WHERE id=2", (amount,))
            d = process_event(
                shape,
                cache,
                WriteEvent(
                    relation=table,
                    old={**rows[1], "note_version": 1},
                    new={**rows[1], "note_version": 1, "amount": amount},
                    changed_cols={"amount"} if amount != 80 else set(),
                    explicit_operation="UPDATE",
                ),
            )
            check(
                d.kind.value == ("repair" if amount != 80 else "preserve"),
                "SQL Server maintenance decision absent",
            )
            record(
                (
                    "Real T-SQL amount update; explicit replay repairs"
                    if amount != 80
                    else "Real T-SQL no-op; accurate replay preserves"
                ),
                d,
                f"UPDATE orders SET amount={amount} WHERE id=2",
            )
            cur.execute(f"UPDATE [{table}] SET amount=amount+1 WHERE id=2")
            d = process_event(
                shape,
                cache,
                WriteEvent(
                    relation=table,
                    old={"id": 2},
                    new={"id": 2, "amount": amount + 1},
                    changed_cols={"amount"},
                    explicit_operation="UPDATE",
                ),
            )
            check(
                d.kind.value in ("invalidate", "unsupported"),
                "Missing before-image was not refused",
            )
            record(
                "Deliberately incomplete replay withholds the cached answer",
                d,
                "UPDATE orders SET amount=amount+1 WHERE id=2; omit old amount in replay",
            )
            cur.execute(f"SELECT id,amount,note_version FROM [{table}]")
            rebuilt = [
                {"id": r[0], "amount": Decimal(str(r[1])), "note_version": r[2]}
                for r in cur.fetchall()
            ]
            cache = AggregateCache.from_rows(shape, rebuilt)
            expected = oracle()
            check(cache.values == {(): expected}, "SQL Server rebuild mismatch")
            evidence.step(
                "SQL Server",
                "Quiescent SQL snapshot rebuild restores the answer",
                decision="rebuild",
                capture="Single-owner scripted demo; no concurrent source writers",
                cache_value=str(cache.values[()]),
                origin_value=str(expected),
                matches=True,
                oracle_queries=1,
            )
    finally:
        try:
            if created:
                with conn.cursor() as cur:
                    cur.execute(f"DROP TABLE [{table}]")
        finally:
            conn.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--backend", choices=("all", "postgres", "sqlserver"), default="all"
    )
    parser.add_argument("--amount", default="140.00")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    amount = amount_value(args.amount)
    evidence = Evidence(args.output, amount)
    try:
        if args.backend in ("all", "postgres"):
            postgres_demo(evidence, amount)
        if args.backend in ("all", "sqlserver"):
            sqlserver_demo(evidence, amount)
        evidence.data["status"] = "passed"
        return 0
    except Exception as exc:
        # Driver exceptions may contain connection details; keep public evidence redacted.
        evidence.data["status"] = "failed"
        evidence.data["error_type"] = type(exc).__name__
        frames = traceback.extract_tb(exc.__traceback__)
        evidence.data["error_location"] = [
            f"{Path(frame.filename).name}:{frame.lineno}" for frame in frames[-5:]
        ]
        if isinstance(exc, DemoCheckError):
            evidence.data["error_check"] = str(exc)
        print("Demo failed: " + type(exc).__name__, flush=True)
        return 1
    finally:
        evidence.data["finished_at"] = datetime.now(timezone.utc).isoformat()
        evidence.data["duration_s"] = round(time.monotonic() - evidence.started, 3)
        evidence.save()


if __name__ == "__main__":
    raise SystemExit(main())
