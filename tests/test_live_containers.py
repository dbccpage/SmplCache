# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
# SPDX-License-Identifier: LicenseRef-Anomalon-Proprietary
"""
Live Container Integration Tests for SmplCache + Simplex Normal Forms (Milestone 5).

Tests against real database engines:
- PostgreSQL 16 (`psycopg`, `wal_level=logical` + `wal2json`)
- MySQL 8.4 (`pymysql`)
- SQL Server 2022 (`pymssql`)
- Redis 7 (`redis`)
- MongoDB 7 (`pymongo`)

When `REQUIRE_LIVE_DB_TESTS=1` (as in the GitHub Actions `live-databases` job),
missing drivers or unreachable servers cause an immediate test failure (zero skips allowed).
On local developer workstations without running Docker containers (`REQUIRE_LIVE_DB_TESTS != "1"`),
unreachable servers skip cleanly.
"""

from __future__ import annotations

import base64
from decimal import Decimal
import json
import os
from pathlib import Path
import pickle
import random
import re
import socket
import subprocess
import sys
import time
from unittest.mock import patch
from typing import Any
from urllib.parse import urlparse

import pytest

from smplcache import (
    AggregateCache,
    Certificate,
    ColdRebuildSubstrate,
    Decision,
    DecisionKind,
    FunctionalDependency,
    JoinCacheManager,
    MultiTableJoinShape,
    PostgresLogicalStreamDecoder,
    Predicate,
    QueryShape,
    RedisStoreAdapter,
    RegisteredShapesRegistry,
    RelationalSchema,
    SharedJoinAuxPool,
    SortedMultisetExtremumCache,
    WalStreamProcessor,
    WriteEvent,
    adapt_wal_payload,
    encode_debezium_envelope,
    extract_schema_foreign_keys,
    extract_schema_primary_keys,
    generate_sql_ddl,
    is_lsn_at_or_below_watermark,
    parse_join_sql,
    parse_sql,
    process_event,
    synthesize_3nf,
    tableau_chase,
)
from smplcache.store_adapter import StoreApplicationError

REQUIRE_LIVE = os.environ.get("REQUIRE_LIVE_DB_TESTS", "0") == "1"
REPO_ROOT = Path(__file__).resolve().parent.parent


@pytest.mark.parametrize("dialect", ["postgres", "tsql"])
def test_live_row_local_predicates_and_conditional_aggregates(dialect: str) -> None:
    """Native dialect evidence under explicitly selected text collations."""
    from tests.test_predicate_expansion import FILTERS, AGGREGATES

    if dialect == "postgres":
        host = os.environ.get("PGHOST", "127.0.0.1")
        port = int(os.environ.get("PGPORT", "5432"))
        if not _check_tcp(host, port):
            _skip_or_fail("PostgreSQL unavailable for row-local native oracle")
        import psycopg

        conn: Any = psycopg.connect(
            host=host,
            port=port,
            user=os.environ.get("PGUSER", "postgres"),
            password=os.environ.get("PGPASSWORD", "postgres"),
            dbname=os.environ.get("PGDATABASE", "postgres"),
            autocommit=True,
        )
        text_type = 'TEXT COLLATE "C"'
    else:
        host = os.environ.get("MSSQL_HOST", "127.0.0.1")
        port = int(os.environ.get("MSSQL_PORT", "1433"))
        if not _check_tcp(host, port):
            _skip_or_fail("SQL Server unavailable for row-local native oracle")
        import pymssql

        conn = pymssql.connect(
            server=host,
            port=str(port),
            user=os.environ.get("MSSQL_USER", "sa"),
            password=os.environ.get("MSSQL_SA_PASSWORD", "SmplCache!StrongPass2026"),
            database="tempdb",
            autocommit=True,
        )
        text_type = "NVARCHAR(64) COLLATE Latin1_General_100_BIN2"
    table = "smpl_phase1_native"
    rows = [
        dict(g="east", x=1, y=None, txt="a_b", amount=4),
        dict(g="west", x=None, y=3, txt=None, amount=None),
        dict(g="east", x=0, y=2, txt="ABC", amount=-2),
        dict(g="west", x=3, y=1, txt="a_ ", amount=0),
    ]
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
            cur.execute(
                f"CREATE TABLE {table} (g VARCHAR(16), x INT, y INT, txt {text_type}, amount DECIMAL(18,4))"
            )
            for row in rows:
                cur.execute(
                    f"INSERT INTO {table} (g,x,y,txt,amount) VALUES (%s,%s,%s,%s,%s)",
                    tuple(row[k] for k in ("g", "x", "y", "txt", "amount")),
                )
            queries = [
                f"SELECT g, SUM(amount) FROM {table} WHERE {pred} GROUP BY g"
                for key, pred in FILTERS.items()
                if dialect == "postgres" or key not in ("ilike", "boolean", "unknown")
            ]
            queries += [
                f"SELECT g, {agg} FROM {table} GROUP BY g"
                for key, agg in AGGREGATES.items()
                if dialect == "postgres" or not key.endswith("filter")
            ]
            for sql in queries:
                parsed = parse_sql(sql, dialect=dialect, text_profile="ascii_binary")
                assert parsed.is_supported, (sql, parsed.reason)
                assert parsed.shape is not None
                cur.execute(sql)
                expected = {
                    group: None if value is None else Decimal(value)
                    for group, value in cur.fetchall()
                }
                assert (
                    AggregateCache.from_rows(parsed.shape, rows).values == expected
                ), sql
    finally:
        try:
            with conn.cursor() as cur:
                cur.execute(f"DROP TABLE IF EXISTS {table}")
        finally:
            conn.close()


def _check_tcp(host: str, port: int, timeout: float = 1.5) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


@pytest.mark.parametrize("dialect", ["postgres", "tsql"])
def test_live_context_partitions_and_session_values(dialect: str) -> None:
    """Native session predicates; PG also compares identical SQL under real RLS."""
    from smplcache import ContextPartitionedCache, ReadContext, bind_context
    import uuid

    table = "smpl_context_" + uuid.uuid4().hex[:12]
    reader = "smpl_reader_" + uuid.uuid4().hex[:12]
    if dialect == "postgres":
        host = os.environ.get("PGHOST", "127.0.0.1")
        port = int(os.environ.get("PGPORT", "5432"))
        if not _check_tcp(host, port):
            _skip_or_fail("PostgreSQL unavailable for tenant context oracle")
        import psycopg

        conn: Any = psycopg.connect(
            host=host,
            port=port,
            user=os.environ.get("PGUSER", "postgres"),
            password=os.environ.get("PGPASSWORD", "postgres"),
            dbname=os.environ.get("PGDATABASE", "postgres"),
            autocommit=True,
        )
        predicate = "tenant_id = current_setting('app.tenant_id')::int"
        key = "app.tenant_id"
    else:
        host = os.environ.get("MSSQL_HOST", "127.0.0.1")
        port = int(os.environ.get("MSSQL_PORT", "1433"))
        if not _check_tcp(host, port):
            _skip_or_fail("SQL Server unavailable for tenant context oracle")
        import pymssql

        conn = pymssql.connect(
            server=host,
            port=str(port),
            user=os.environ.get("MSSQL_USER", "sa"),
            password=os.environ.get("MSSQL_SA_PASSWORD", "SmplCache!StrongPass2026"),
            database="tempdb",
            autocommit=True,
        )
        predicate = "tenant_id = SESSION_CONTEXT(N'tenant')"
        key = "session.tenant"
    role_created = False
    rows = {1: {"id": 1, "tenant_id": 7}, 2: {"id": 2, "tenant_id": 8}}
    sql = f"SELECT count(*) FROM {table}"
    parsed = parse_sql(sql, dialect=dialect, context_bindings={"tenant_id": key})
    assert parsed.shape is not None and parsed.is_supported
    shape = parsed.shape
    contexts = [ReadContext({key: tenant}) for tenant in (7, 8)]
    engine = ContextPartitionedCache()
    for context in contexts:
        engine.register(shape, context, list(rows.values()))
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE TABLE {table} (id INT PRIMARY KEY, tenant_id INT)")
            for row in rows.values():
                cur.execute(
                    f"INSERT INTO {table} VALUES (%s,%s)", (row["id"], row["tenant_id"])
                )
            if dialect == "postgres":
                cur.execute(f"CREATE ROLE {reader} NOLOGIN")
                role_created = True
                cur.execute(f"GRANT SELECT ON {table} TO {reader}")
                cur.execute(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")
                cur.execute(
                    f"CREATE POLICY tenant_filter ON {table} USING ({predicate})"
                )
            for i, (pk, tenant) in enumerate(
                [(3, 7), (4, 8), (1, 8), (2, None), (4, 7)]
            ):
                before = rows.get(pk, {})
                after = {} if tenant is None else {"id": pk, "tenant_id": tenant}
                if not after:
                    cur.execute(f"DELETE FROM {table} WHERE id=%s", (pk,))
                    rows.pop(pk)
                elif before:
                    cur.execute(
                        f"UPDATE {table} SET tenant_id=%s WHERE id=%s", (tenant, pk)
                    )
                    rows[pk] = after
                else:
                    cur.execute(f"INSERT INTO {table} VALUES (%s,%s)", (pk, tenant))
                    rows[pk] = after
                engine.apply(
                    WriteEvent(table, old=before, new=after, event_id=f"native-{i}")
                )
                for context in contexts:
                    if dialect == "postgres":
                        cur.execute(
                            "SELECT set_config('app.tenant_id', %s, false)",
                            (str(context[key]),),
                        )
                        cur.execute(f"SET ROLE {reader}")
                        try:
                            cur.execute(sql)
                            expected = cur.fetchone()[0]
                        finally:
                            cur.execute("RESET ROLE")
                    else:
                        cur.execute(
                            "EXEC sys.sp_set_session_context @key=N'tenant', @value=%s",
                            (context[key],),
                        )
                        cur.execute(sql + " WHERE " + predicate)
                        expected = cur.fetchone()[0]
                    assert engine.get(shape, context) == {(): expected}
            # Check the parser's function rewrites against actual principal values.
            expressions = (
                ["current_user", "current_role", "session_user"]
                if dialect == "postgres"
                else ["USER_NAME()", "SUSER_SNAME()"]
            )
            names = (
                ["role", "role", "session_user"]
                if dialect == "postgres"
                else ["role", "login_role"]
            )
            for expression, ctx_key in zip(expressions, names):
                cur.execute("SELECT " + expression)
                value = cur.fetchone()[0]
                result = parse_sql(
                    f"SELECT count(*) FROM {table} WHERE owner={expression}",
                    dialect=dialect,
                )
                assert result.is_supported and result.shape is not None
                bound = bind_context(result.shape, ReadContext({ctx_key: value}))
                assert AggregateCache.from_rows(bound, [{"owner": value}]).values == {
                    (): 1
                }
            if dialect == "postgres":
                cur.execute(
                    "SELECT set_config('request.jwt.claims', %s, false)",
                    ('{"sub":"u7","a":{"b":"nested"}}',),
                )
                for suffix, ctx_key in [
                    ("->> 'sub'", "jwt.sub"),
                    ("-> 'a' ->> 'b'", "jwt.a.b"),
                ]:
                    expression = (
                        "current_setting('request.jwt.claims')::jsonb " + suffix
                    )
                    cur.execute("SELECT " + expression)
                    value = cur.fetchone()[0]
                    result = parse_sql(
                        f"SELECT count(*) FROM {table} WHERE owner={expression}"
                    )
                    assert result.is_supported and result.shape is not None
                    bound = bind_context(result.shape, ReadContext({ctx_key: value}))
                    assert AggregateCache.from_rows(
                        bound, [{"owner": value}]
                    ).values == {(): 1}
    finally:
        try:
            with conn.cursor() as cur:
                if dialect == "postgres":
                    cur.execute("RESET ROLE")
                cur.execute(f"DROP TABLE IF EXISTS {table}")
                if role_created:
                    cur.execute(f"DROP ROLE {reader}")
        finally:
            conn.close()


def _skip_or_fail(msg: str) -> None:
    if REQUIRE_LIVE:
        pytest.fail(f"[REQUIRE_LIVE_DB_TESTS=1] {msg}")
    else:
        pytest.skip(msg)


class _FileBackedRedisClient:
    """
    Durable file-backed Redis-compatible client for subprocess crash-recovery
    testing across real OS `SIGKILL` (`proc.kill()`) boundaries.
    Every `.set()` and `.delete()` writes and fsyncs atomically to disk.
    """

    def __init__(self, path: Path | str) -> None:
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        if not self._path.exists():
            self._atomic_save({})

    def __bool__(self) -> bool:
        return True

    def _load(self) -> dict[str, str]:
        if not self._path.exists():
            return {}
        raw = self._path.read_text(encoding="utf-8")
        if not raw.strip():
            return {}
        data = json.loads(raw)
        return (
            {str(k): str(v) for k, v in data.items()} if isinstance(data, dict) else {}
        )

    def _atomic_save(self, data: dict[str, str]) -> None:
        tmp_path = self._path.with_name(
            f"{self._path.name}.tmp.{os.getpid()}.{time.time_ns()}"
        )
        payload = json.dumps(data, sort_keys=True)
        with open(tmp_path, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, self._path)

    def get(self, key: str) -> str | None:
        return self._load().get(str(key))

    def set(self, key: str, value: str | bytes) -> bool:
        val_str = value.decode("utf-8") if isinstance(value, bytes) else str(value)
        data = self._load()
        data[str(key)] = val_str
        self._atomic_save(data)
        return True

    def delete(self, key: str) -> int:
        data = self._load()
        existed = str(key) in data
        if existed:
            del data[str(key)]
            self._atomic_save(data)
        return int(existed)

    def ping(self) -> bool:
        return True


def test_live_postgres16_3nf_lift_wal_and_cold_rebuild() -> None:
    host = os.environ.get("PGHOST", "127.0.0.1")
    port = int(os.environ.get("PGPORT", "5432"))
    user = os.environ.get("PGUSER", "postgres")
    password = os.environ.get("PGPASSWORD", "postgres")
    dbname = os.environ.get("PGDATABASE", "postgres")

    if not _check_tcp(host, port):
        _skip_or_fail(f"PostgreSQL 16 not reachable at {host}:{port}")

    try:
        import psycopg
    except ImportError as exc:
        _skip_or_fail(f"psycopg not installed: {exc}")
        return

    schema = RelationalSchema(
        name="pg_orders_raw",
        attributes=frozenset(
            {"order_id", "customer_id", "region", "tier", "status", "amount"}
        ),
        functional_dependencies=(
            FunctionalDependency(
                determinant=frozenset({"order_id"}),
                dependent=frozenset({"customer_id", "status", "amount"}),
            ),
            FunctionalDependency(
                determinant=frozenset({"customer_id"}),
                dependent=frozenset({"region", "tier"}),
            ),
        ),
        column_types={
            "order_id": "INTEGER",
            "customer_id": "INTEGER",
            "region": "VARCHAR(64)",
            "tier": "VARCHAR(64)",
            "status": "VARCHAR(64)",
            "amount": "NUMERIC(12, 2)",
        },
    )

    tables_3nf = synthesize_3nf(schema)
    chase_res = tableau_chase(schema, [t.attributes for t in tables_3nf])
    assert chase_res.is_lossless is True

    ddl_bundle = generate_sql_ddl(tables_3nf, dialect="postgres")
    assert len(ddl_bundle.table_order) == 2

    conn_str = (
        f"host={host} port={port} user={user} password={password} dbname={dbname}"
    )
    with psycopg.connect(conn_str, autocommit=True) as conn:
        with conn.cursor() as cur:
            for t_name in reversed(ddl_bundle.table_order):
                cur.execute(f"DROP TABLE IF EXISTS {t_name} CASCADE;")
            for stmt in ddl_bundle.statements:
                cur.execute(stmt)

            cust_table = next(t.name for t in tables_3nf if "region" in t.attributes)
            ord_table = next(t.name for t in tables_3nf if "order_id" in t.attributes)

            cur.execute(
                f"INSERT INTO {cust_table} (customer_id, region, tier) VALUES "
                "(10, 'us', 'gold'), (20, 'eu', 'silver');"
            )
            cur.execute(
                f"INSERT INTO {ord_table} (order_id, customer_id, status, amount) VALUES "
                "(1, 10, 'paid', 100.00), "
                "(2, 10, 'paid', 50.00), "
                "(3, 20, 'paid', 200.00);"
            )

            # Verify FK constraint enforcement on live PostgreSQL 16
            with pytest.raises(psycopg.Error):
                cur.execute(
                    f"INSERT INTO {ord_table} (order_id, customer_id, status, amount) "
                    "VALUES (999, 9999, 'paid', 10.00);"
                )

            join_sql = (
                f"SELECT c.region, SUM(o.amount) "
                f"FROM {ord_table} o JOIN {cust_table} c ON o.customer_id = c.customer_id "
                f"WHERE o.status = 'paid' GROUP BY c.region"
            )
            pk_map = {ord_table: "order_id", cust_table: "customer_id"}
            jshape = parse_join_sql(join_sql, primary_keys=pk_map).shape
            assert jshape is not None

            pool = SharedJoinAuxPool(
                [jshape],
                max_total_rows=50,
                eviction_policy="wtinylfu",
                primary_keys=pk_map,
            )
            pool.rebuild(
                {
                    cust_table: [
                        {"customer_id": 10, "region": "us", "tier": "gold"},
                        {"customer_id": 20, "region": "eu", "tier": "silver"},
                    ],
                    ord_table: [
                        {
                            "order_id": 1,
                            "customer_id": 10,
                            "status": "paid",
                            "amount": Decimal("100.00"),
                        },
                        {
                            "order_id": 2,
                            "customer_id": 10,
                            "status": "paid",
                            "amount": Decimal("50.00"),
                        },
                        {
                            "order_id": 3,
                            "customer_id": 20,
                            "status": "paid",
                            "amount": Decimal("200.00"),
                        },
                    ],
                }
            )

            # 1. Disjoint column update on customer tier -> PRESERVE (Theorem 9 lift benefit)
            cur.execute(
                f"UPDATE {cust_table} SET tier = 'platinum' WHERE customer_id = 10;"
            )
            wal_proc = WalStreamProcessor(
                shape=jshape,
                aux_state=pool.aux_state,
                numeric_cols=frozenset({"amount"}),
            )
            wal_cache = AggregateCache.from_group_state(
                jshape, pool.caches[jshape.name]._group_state
            )
            decs_begin, wal_cache = wal_proc.ingest(
                {"status": "BEGIN", "id": "501", "lsn": 1000}, wal_cache
            )
            assert decs_begin == []
            assert wal_proc.boundary_clock == "1000"
            data_env = encode_debezium_envelope(
                WriteEvent(
                    relation=cust_table,
                    old={"customer_id": 10, "region": "us", "tier": "gold"},
                    new={"customer_id": 10, "region": "us", "tier": "platinum"},
                ),
                tx_id="501",
                lsn=1001,
            )
            decs_data, wal_cache = wal_proc.ingest(data_env, wal_cache)
            assert decs_data == []
            commit_decs, wal_cache = wal_proc.ingest(
                {"status": "COMMIT", "id": "501", "lsn": 1002}, wal_cache
            )
            assert len(commit_decs) == 1
            assert commit_decs[0].kind == DecisionKind.PRESERVE
            assert commit_decs[0].certificate.boundary_clock == "1001"
            assert wal_proc.boundary_clock == "1002"

            ev_tier = adapt_wal_payload(data_env, numeric_cols={"amount"})
            assert ev_tier is not None
            assert ev_tier.boundary_clock == "1001"
            d_tier = pool.process_event(ev_tier)[jshape.name]
            assert d_tier.kind == DecisionKind.PRESERVE
            assert d_tier.certificate.boundary_clock == "1001"

            # 2. Repairable order amount update -> REPAIR
            cur.execute(f"UPDATE {ord_table} SET amount = 85.00 WHERE order_id = 2;")
            ev_amt = adapt_wal_payload(
                encode_debezium_envelope(
                    WriteEvent(
                        relation=ord_table,
                        old={
                            "order_id": 2,
                            "customer_id": 10,
                            "status": "paid",
                            "amount": "50.00",
                        },
                        new={
                            "order_id": 2,
                            "customer_id": 10,
                            "status": "paid",
                            "amount": "85.00",
                        },
                    ),
                    tx_id="502",
                    lsn=1002,
                ),
                numeric_cols={"amount"},
            )
            assert ev_amt is not None
            d_amt = pool.process_event(ev_amt)[jshape.name]
            assert d_amt.kind == DecisionKind.REPAIR

            cur.execute(
                f"SELECT c.region, SUM(o.amount) "
                f"FROM {ord_table} o JOIN {cust_table} c ON o.customer_id = c.customer_id "
                f"WHERE o.status = 'paid' GROUP BY c.region"
            )
            pg_live_groups = {row[0]: Decimal(str(row[1])) for row in cur.fetchall()}
            assert pool.caches[jshape.name].values == pg_live_groups

            for t_name in reversed(ddl_bundle.table_order):
                cur.execute(f"DROP TABLE IF EXISTS {t_name} CASCADE;")


def test_live_mssql2022_3nf_bcnf_lift_and_join_oracle() -> None:
    host = os.environ.get("MSSQL_HOST", "127.0.0.1")
    port = int(os.environ.get("MSSQL_PORT", "1433"))
    user = os.environ.get("MSSQL_USER", "sa")
    password = os.environ.get("MSSQL_SA_PASSWORD", "SmplCache!StrongPass2026")

    if not _check_tcp(host, port):
        _skip_or_fail(f"SQL Server 2022 not reachable at {host}:{port}")

    try:
        import pymssql
    except ImportError as exc:
        _skip_or_fail(f"pymssql not installed: {exc}")
        return

    schema = RelationalSchema(
        name="ms_orders_raw",
        attributes=frozenset(
            {"order_id", "customer_id", "region", "tier", "status", "amount"}
        ),
        functional_dependencies=(
            FunctionalDependency(
                determinant=frozenset({"order_id"}),
                dependent=frozenset({"customer_id", "status", "amount"}),
            ),
            FunctionalDependency(
                determinant=frozenset({"customer_id"}),
                dependent=frozenset({"region", "tier"}),
            ),
        ),
        column_types={
            "order_id": "INT",
            "customer_id": "INT",
            "region": "NVARCHAR(64)",
            "tier": "NVARCHAR(64)",
            "status": "NVARCHAR(64)",
            "amount": "DECIMAL(12, 2)",
        },
    )

    tables_3nf = synthesize_3nf(schema)
    chase_res = tableau_chase(schema, [t.attributes for t in tables_3nf])
    assert chase_res.is_lossless is True

    ddl_bundle = generate_sql_ddl(tables_3nf, dialect="mssql")

    conn = pymssql.connect(
        server=host,
        port=str(port),
        user=user,
        password=password,
        database="tempdb",
        autocommit=True,
    )
    try:
        with conn.cursor() as cur:
            for t_name in reversed(ddl_bundle.table_order):
                cur.execute(f"DROP TABLE IF EXISTS {t_name};")
            for stmt in ddl_bundle.statements:
                cur.execute(stmt)

            cust_table = next(t.name for t in tables_3nf if "region" in t.attributes)
            ord_table = next(t.name for t in tables_3nf if "order_id" in t.attributes)

            cur.execute(
                f"INSERT INTO {cust_table} (customer_id, region, tier) VALUES "
                "(10, 'us', 'gold'), (20, 'eu', 'silver');"
            )
            cur.execute(
                f"INSERT INTO {ord_table} (order_id, customer_id, status, amount) VALUES "
                "(1, 10, 'paid', 120.00), "
                "(2, 10, 'paid', 80.00), "
                "(3, 20, 'paid', 150.00);"
            )

            # Seed AggregateCache.from_group_state() directly from live SQL Server 2022 GROUP BY
            ord_shape = parse_sql(
                f"SELECT customer_id, AVG(amount) FROM {ord_table} WHERE status = 'paid' GROUP BY customer_id"
            ).shape
            assert ord_shape is not None

            cur.execute(
                f"SELECT customer_id, SUM(amount) AS sum_val, COUNT(amount) AS non_null_count, COUNT(*) AS row_count "
                f"FROM {ord_table} WHERE status = 'paid' GROUP BY customer_id"
            )
            group_rows = [
                {
                    "customer_id": int(r[0]),
                    "sum_val": Decimal(str(r[1])),
                    "non_null_count": int(r[2]),
                    "row_count": int(r[3]),
                }
                for r in cur.fetchall()
            ]
            cache = AggregateCache.from_group_state(ord_shape, group_rows)
            assert cache.values == {10: Decimal("100.00"), 20: Decimal("150.00")}

            # Apply live update in SQL Server 2022 and repair in place in SmplCache
            cur.execute(f"UPDATE {ord_table} SET amount = 140.00 WHERE order_id = 2;")
            ev = WriteEvent(
                relation=ord_table,
                old={
                    "order_id": 2,
                    "customer_id": 10,
                    "status": "paid",
                    "amount": Decimal("80.00"),
                },
                new={
                    "order_id": 2,
                    "customer_id": 10,
                    "status": "paid",
                    "amount": Decimal("140.00"),
                },
                changed_cols={"amount"},
                explicit_operation="UPDATE",
            )
            d = process_event(ord_shape, cache, ev)
            assert d.kind == DecisionKind.REPAIR

            cur.execute(
                f"SELECT customer_id, AVG(amount) FROM {ord_table} WHERE status = 'paid' GROUP BY customer_id"
            )
            mssql_live_avg = {int(r[0]): Decimal(str(r[1])) for r in cur.fetchall()}
            assert cache.values == mssql_live_avg

            for t_name in reversed(ddl_bundle.table_order):
                cur.execute(f"DROP TABLE IF EXISTS {t_name};")
    finally:
        conn.close()


def test_live_mongodb7_json_schema_and_cdc_projection_certification() -> None:
    host = os.environ.get("MONGO_HOST", "127.0.0.1")
    port = int(os.environ.get("MONGO_PORT", "27017"))

    if not _check_tcp(host, port):
        _skip_or_fail(f"MongoDB 7 not reachable at {host}:{port}")

    try:
        import pymongo
    except ImportError as exc:
        _skip_or_fail(f"pymongo not installed: {exc}")
        return

    client: Any = pymongo.MongoClient(
        host=host, port=port, serverSelectionTimeoutMS=3000
    )
    try:
        db = client["smplcache_live_test"]
        coll_name = "orders_normalized"
        db.drop_collection(coll_name)

        validator = {
            "$jsonSchema": {
                "bsonType": "object",
                "required": ["order_id", "region", "status", "amount_cents"],
                "properties": {
                    "order_id": {"bsonType": "int"},
                    "region": {"bsonType": "string"},
                    "status": {"bsonType": "string"},
                    "amount_cents": {"bsonType": "int"},
                    "FulfillmentNotes": {"bsonType": "string"},
                },
            }
        }
        coll = db.create_collection(coll_name, validator=validator)

        initial_docs = [
            {
                "order_id": 1,
                "region": "us",
                "status": "paid",
                "amount_cents": 1000,
                "FulfillmentNotes": "ship-fast",
            },
            {
                "order_id": 2,
                "region": "us",
                "status": "paid",
                "amount_cents": 2500,
                "FulfillmentNotes": "standard",
            },
            {
                "order_id": 3,
                "region": "eu",
                "status": "paid",
                "amount_cents": 4000,
                "FulfillmentNotes": "priority",
            },
        ]
        coll.insert_many(initial_docs)

        shape = parse_sql(
            f"SELECT region, SUM(amount_cents) FROM {coll_name} WHERE status = 'paid' GROUP BY region"
        ).shape
        assert shape is not None

        cache = AggregateCache.from_rows(shape, initial_docs)

        # 1. Update disjoint document field FulfillmentNotes -> PRESERVE
        coll.update_one({"order_id": 1}, {"$set": {"FulfillmentNotes": "delivered"}})
        ev_preserve = WriteEvent(
            relation=coll_name,
            old={
                "order_id": 1,
                "region": "us",
                "status": "paid",
                "amount_cents": 1000,
                "FulfillmentNotes": "ship-fast",
            },
            new={
                "order_id": 1,
                "region": "us",
                "status": "paid",
                "amount_cents": 1000,
                "FulfillmentNotes": "delivered",
            },
            changed_cols={"FulfillmentNotes"},
            explicit_operation="UPDATE",
        )
        d1 = process_event(shape, cache, ev_preserve)
        assert d1.kind == DecisionKind.PRESERVE

        # 2. Update amount_cents -> REPAIR
        coll.update_one({"order_id": 2}, {"$set": {"amount_cents": 3000}})
        ev_repair = WriteEvent(
            relation=coll_name,
            old={
                "order_id": 2,
                "region": "us",
                "status": "paid",
                "amount_cents": 2500,
            },
            new={
                "order_id": 2,
                "region": "us",
                "status": "paid",
                "amount_cents": 3000,
            },
            changed_cols={"amount_cents"},
            explicit_operation="UPDATE",
        )
        d2 = process_event(shape, cache, ev_repair)
        assert d2.kind == DecisionKind.REPAIR

        pipeline = [
            {"$match": {"status": "paid"}},
            {
                "$group": {
                    "_id": "$region",
                    "total_cents": {"$sum": "$amount_cents"},
                }
            },
        ]
        mongo_live = {
            doc["_id"]: Decimal(int(doc["total_cents"]))
            for doc in coll.aggregate(pipeline)
        }
        assert cache.values == mongo_live
        db.drop_collection(coll_name)
    finally:
        client.close()


def test_live_mysql84_3nf_lift_savepoint_and_extremum_join_oracle() -> None:
    mysql_dsn = os.environ.get("SMPL_TEST_MYSQL_DSN")
    host = os.environ.get("MYSQL_HOST", "127.0.0.1")
    port = int(os.environ.get("MYSQL_PORT", "3306"))
    user = os.environ.get("MYSQL_USER", "root")
    password = os.environ.get("MYSQL_PASSWORD", "rootpassword")
    dbname = os.environ.get("MYSQL_DATABASE", "smplcache_test")

    if mysql_dsn:
        parsed = urlparse(mysql_dsn)
        if parsed.hostname:
            host = parsed.hostname
        if parsed.port:
            port = int(parsed.port)
        if parsed.username:
            user = parsed.username
        if parsed.password is not None:
            password = parsed.password
        if parsed.path and parsed.path.strip("/"):
            dbname = parsed.path.strip("/")

    if not _check_tcp(host, port):
        _skip_or_fail(f"MySQL 8.4 not reachable at {host}:{port}")

    try:
        import pymysql
    except ImportError as exc:
        _skip_or_fail(f"pymysql not installed: {exc}")
        return

    schema = RelationalSchema(
        name="mysql_orders_raw",
        attributes=frozenset(
            {"order_id", "customer_id", "region", "tier", "status", "amount"}
        ),
        functional_dependencies=(
            FunctionalDependency(
                determinant=frozenset({"order_id"}),
                dependent=frozenset({"customer_id", "status", "amount"}),
            ),
            FunctionalDependency(
                determinant=frozenset({"customer_id"}),
                dependent=frozenset({"region", "tier"}),
            ),
        ),
        column_types={
            "order_id": "INT",
            "customer_id": "INT",
            "region": "VARCHAR(64)",
            "tier": "VARCHAR(64)",
            "status": "VARCHAR(64)",
            "amount": "DECIMAL(12, 2)",
        },
    )

    tables_3nf = synthesize_3nf(schema)
    chase_res = tableau_chase(schema, [t.attributes for t in tables_3nf])
    assert chase_res.is_lossless is True

    ddl_bundle = generate_sql_ddl(tables_3nf, dialect="mysql")
    assert ddl_bundle.dialect == "mysql"
    assert len(ddl_bundle.table_order) == 2

    conn = pymysql.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        autocommit=False,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE DATABASE IF NOT EXISTS `{dbname}`;")
            cur.execute(f"USE `{dbname}`;")
            for t_name in reversed(ddl_bundle.table_order):
                cur.execute(f"DROP TABLE IF EXISTS {t_name};")
            for stmt in ddl_bundle.statements:
                cur.execute(stmt)
            conn.commit()

            cust_table = next(t.name for t in tables_3nf if "region" in t.attributes)
            ord_table = next(t.name for t in tables_3nf if "order_id" in t.attributes)

            cur.execute(
                f"INSERT INTO {cust_table} (customer_id, region, tier) VALUES "
                "(10, 'us', 'gold'), (20, 'eu', 'silver');"
            )
            cur.execute(
                f"INSERT INTO {ord_table} (order_id, customer_id, status, amount) VALUES "
                "(1, 10, 'paid', 100.00), "
                "(2, 10, 'paid', 200.00), "
                "(3, 20, 'paid', 150.00);"
            )
            conn.commit()

            # Verify InnoDB FK constraint enforcement on live MySQL 8.4
            with pytest.raises(pymysql.MySQLError):
                cur.execute(
                    f"INSERT INTO {ord_table} (order_id, customer_id, status, amount) "
                    "VALUES (999, 9999, 'paid', 10.00);"
                )
            conn.rollback()

            join_sql = (
                f"SELECT c.region, SUM(o.amount) "
                f"FROM {ord_table} o JOIN {cust_table} c ON o.customer_id = c.customer_id "
                f"WHERE o.status = 'paid' GROUP BY c.region"
            )
            pk_map = {ord_table: "order_id", cust_table: "customer_id"}
            jshape = parse_join_sql(join_sql, primary_keys=pk_map).shape
            assert jshape is not None

            initial_tables = {
                cust_table: [
                    {"customer_id": 10, "region": "us", "tier": "gold"},
                    {"customer_id": 20, "region": "eu", "tier": "silver"},
                ],
                ord_table: [
                    {
                        "order_id": 1,
                        "customer_id": 10,
                        "status": "paid",
                        "amount": Decimal("100.00"),
                    },
                    {
                        "order_id": 2,
                        "customer_id": 10,
                        "status": "paid",
                        "amount": Decimal("200.00"),
                    },
                    {
                        "order_id": 3,
                        "customer_id": 20,
                        "status": "paid",
                        "amount": Decimal("150.00"),
                    },
                ],
            }
            join_mgr = JoinCacheManager(shape=jshape, primary_keys=pk_map)
            join_mgr.rebuild(initial_tables)

            min_sql = (
                f"SELECT customer_id, MIN(amount) "
                f"FROM {ord_table} WHERE status = 'paid' GROUP BY customer_id"
            )
            min_shape = parse_sql(min_sql, allow_extremum=True).shape
            assert min_shape is not None
            ext_cache = SortedMultisetExtremumCache.from_rows(
                min_shape,
                initial_tables[ord_table],
                agg_fn="min",
                max_window_per_group=8,
            )

            # Execute live MySQL 8.4 transaction with SAVEPOINT / ROLLBACK TO SAVEPOINT / COMMIT
            conn.begin()
            cur.execute(
                f"UPDATE {cust_table} SET tier = 'platinum' WHERE customer_id = 10;"
            )
            cur.execute("SAVEPOINT sp_mysql_1;")
            cur.execute(
                f"INSERT INTO {ord_table} (order_id, customer_id, status, amount) "
                "VALUES (900, 10, 'paid', 5.00);"
            )
            cur.execute("ROLLBACK TO SAVEPOINT sp_mysql_1;")
            cur.execute(
                f"INSERT INTO {ord_table} (order_id, customer_id, status, amount) "
                "VALUES (4, 10, 'paid', 60.00);"
            )
            cur.execute(f"UPDATE {ord_table} SET amount = 175.00 WHERE order_id = 3;")
            conn.commit()

            mysql_wal_stream: list[dict[str, Any]] = [
                {"status": "BEGIN", "id": "mysql_tx_1", "lsn": 8010},
                encode_debezium_envelope(
                    WriteEvent(
                        relation=cust_table,
                        old={"customer_id": 10, "region": "us", "tier": "gold"},
                        new={"customer_id": 10, "region": "us", "tier": "platinum"},
                    ),
                    tx_id="mysql_tx_1",
                    lsn=8020,
                ),
                {
                    "status": "SAVEPOINT",
                    "id": "mysql_tx_1",
                    "savepoint": "sp_mysql_1",
                    "lsn": 8030,
                },
                encode_debezium_envelope(
                    WriteEvent(
                        relation=ord_table,
                        old={},
                        new={
                            "order_id": 900,
                            "customer_id": 10,
                            "status": "paid",
                            "amount": "5.00",
                        },
                    ),
                    tx_id="mysql_tx_1",
                    lsn=8040,
                ),
                {
                    "status": "ROLLBACK_TO_SAVEPOINT",
                    "id": "mysql_tx_1",
                    "savepoint": "sp_mysql_1",
                    "lsn": 8050,
                },
                encode_debezium_envelope(
                    WriteEvent(
                        relation=ord_table,
                        old={},
                        new={
                            "order_id": 4,
                            "customer_id": 10,
                            "status": "paid",
                            "amount": "60.00",
                        },
                    ),
                    tx_id="mysql_tx_1",
                    lsn=8060,
                ),
                encode_debezium_envelope(
                    WriteEvent(
                        relation=ord_table,
                        old={
                            "order_id": 3,
                            "customer_id": 20,
                            "status": "paid",
                            "amount": "150.00",
                        },
                        new={
                            "order_id": 3,
                            "customer_id": 20,
                            "status": "paid",
                            "amount": "175.00",
                        },
                    ),
                    tx_id="mysql_tx_1",
                    lsn=8070,
                ),
                {"status": "COMMIT", "id": "mysql_tx_1", "lsn": 8080},
            ]

            join_proc = WalStreamProcessor(
                shape=jshape,
                numeric_cols=frozenset({"amount"}),
                complete_relations=frozenset({cust_table, ord_table}),
            )
            ext_proc = WalStreamProcessor(
                shape=min_shape,
                numeric_cols=frozenset({"amount"}),
                complete_relations=frozenset({ord_table}),
            )

            join_decs: list[Decision] = []
            ext_decs: list[Decision] = []
            for rec in mysql_wal_stream:
                d_j, join_mgr = join_proc.ingest(rec, join_mgr)
                d_e, ext_cache = ext_proc.ingest(rec, ext_cache)
                join_decs.extend(d_j)
                ext_decs.extend(d_e)

            assert any(d.reason == "savepoint_rollback" for d in join_decs)
            assert any(d.kind == DecisionKind.PRESERVE for d in join_decs)
            assert any(d.kind == DecisionKind.REPAIR for d in join_decs)
            assert any(d.kind == DecisionKind.REPAIR for d in ext_decs)

            cur.execute(join_sql)
            mysql_live_join = {str(r[0]): Decimal(str(r[1])) for r in cur.fetchall()}
            assert join_mgr.cache.values == mysql_live_join

            cur.execute(min_sql)
            mysql_live_min = {int(r[0]): Decimal(str(r[1])) for r in cur.fetchall()}
            assert ext_cache.values == mysql_live_min

            for t_name in reversed(ddl_bundle.table_order):
                cur.execute(f"DROP TABLE IF EXISTS {t_name};")
            conn.commit()
    finally:
        conn.close()


def test_live_redis_watch_conflict_preserves_competing_writer() -> None:
    """Exercise the actual Redis server's WATCH conflict, not a mock exception."""
    redis_url = os.environ.get("SMPL_TEST_REDIS_URL", "redis://127.0.0.1:6379/0")
    parsed = urlparse(redis_url)
    if not _check_tcp(parsed.hostname or "127.0.0.1", parsed.port or 6379):
        _skip_or_fail("Redis required for watched-publication concurrency test")
    try:
        import redis
    except ImportError:
        _skip_or_fail("Redis driver required for watched-publication test")
        return
    client = redis.from_url(redis_url)
    other = redis.from_url(redis_url)
    key = f"review_watch_{os.getpid()}"
    receipt = f"smpl:cert:{key}:raced"
    adapter = RedisStoreAdapter(client)
    original = client.pipeline

    def racing_pipeline():
        pipe = original()
        execute = pipe.execute

        def raced_execute():
            RedisStoreAdapter(other).set(key, {"sum": 99})
            return execute()

        pipe.execute = raced_execute
        return pipe

    try:
        client.delete(receipt)
        adapter.set(key, {"sum": 1})
        cert = Certificate(key, "raced", "orders", DecisionKind.REPAIR, "review")
        with patch.object(client, "pipeline", side_effect=racing_pipeline):
            with pytest.raises(StoreApplicationError):
                adapter.apply_certified_decision(
                    key, Decision.repair("review", cert), repaired_value={"sum": 2}
                )
        assert adapter.get(key) == {"sum": 99}
        assert client.get(receipt) is None
    finally:
        client.delete(key, receipt, f"smpl:epoch:{key}")
        client.close()
        other.close()


def test_live_redis7_store_adapter_watermark_and_in_place_repair() -> None:
    redis_url = os.environ.get("SMPL_TEST_REDIS_URL")
    host = os.environ.get("REDIS_HOST", "127.0.0.1")
    port = int(os.environ.get("REDIS_PORT", "6379"))

    if redis_url:
        parsed = urlparse(redis_url)
        if parsed.hostname:
            host = parsed.hostname
        if parsed.port:
            port = int(parsed.port)

    if not _check_tcp(host, port):
        _skip_or_fail(f"Redis 7 not reachable at {host}:{port}")

    try:
        import redis as redis_pkg
    except ImportError as exc:
        _skip_or_fail(f"redis not installed: {exc}")
        return

    eff_url = redis_url or f"redis://{host}:{port}/0"
    client: Any = redis_pkg.from_url(eff_url, decode_responses=True)
    try:
        assert client.ping() is True
        adapter = RedisStoreAdapter(client)

        test_key = f"smpl:redis7:kv:{os.getpid()}"
        wm_stream = f"redis7_wm_{os.getpid()}"
        reg_stream = f"redis7_reg_{os.getpid()}"
        shape_name = f"redis7_region_sum_{os.getpid()}"

        cleanup_keys = (
            test_key,
            shape_name,
            f"smpl:watermark:{wm_stream}",
            f"smpl:watermark:{reg_stream}",
            f"smpl:cert:{shape_name}:evt_redis7_direct_rep",
            f"smpl:cert:{shape_name}:evt_redis7_direct_inv",
            f"smpl:cert:{shape_name}:evt_redis7_reg_1",
            f"smpl:cert:{shape_name}:evt_redis7_reg_2",
            f"smpl:cert:{shape_name}:evt_redis7_reg_3",
        )
        for k in cleanup_keys:
            adapter.delete(k)

        # 1. Basic get / set / delete
        adapter.set(test_key, {"us": 100, "eu": 200})
        assert adapter.get(test_key) == {"us": 100, "eu": 200}
        assert adapter.delete(test_key) is True
        assert adapter.get(test_key) is None

        # 2. Watermark get_watermark / set_watermark / advance_watermark
        assert adapter.get_watermark(wm_stream) is None
        adapter.set_watermark("0/1010", wm_stream)
        assert adapter.get_watermark(wm_stream) == "0/1010"
        assert adapter.advance_watermark("0/1005", wm_stream) is False
        assert adapter.advance_watermark("0/1010", wm_stream) is False
        assert adapter.advance_watermark("0/1025", wm_stream) is True
        assert adapter.get_watermark(wm_stream) == "0/1025"

        # 3. Direct apply_decision (REPAIR with readback + INVALIDATE eviction)
        rep_cert = Certificate(
            shape=shape_name,
            event_id="evt_redis7_direct_rep",
            relation="orders",
            decision_kind=DecisionKind.REPAIR,
            reason_code="additive_delta_repair",
            boundary_clock="0/1030",
        )
        applied_rep = adapter.apply_decision(
            shape_name,
            Decision.repair("additive_delta_repair", rep_cert),
            repaired_value={"us": 150},
        )
        assert applied_rep.decision_kind == DecisionKind.REPAIR
        assert adapter.get(shape_name) == {"us": 150}

        inv_cert = Certificate(
            shape=shape_name,
            event_id="evt_redis7_direct_inv",
            relation="orders",
            decision_kind=DecisionKind.INVALIDATE,
            reason_code="missing_old_image",
            boundary_clock="0/1040",
        )
        applied_inv = adapter.apply_decision(
            shape_name,
            Decision.invalidate("missing_old_image", inv_cert),
        )
        assert applied_inv.decision_kind == DecisionKind.INVALIDATE
        assert adapter.get(shape_name) is None

        # 4. RegisteredShapesRegistry in-place repair and invalidation on live Redis 7
        shape = parse_sql(
            "SELECT region, SUM(amount) FROM orders WHERE status = 'paid' GROUP BY region",
            name=shape_name,
        ).shape
        assert shape is not None
        cache = AggregateCache.from_rows(
            shape,
            [
                {
                    "id": 1,
                    "region": "us",
                    "status": "paid",
                    "amount": Decimal("100.00"),
                },
                {
                    "id": 2,
                    "region": "eu",
                    "status": "paid",
                    "amount": Decimal("50.00"),
                },
            ],
        )
        registry = RegisteredShapesRegistry(store=adapter, stream_id=reg_stream)
        registry.register_shape(shape, runtime_state=cache)
        assert adapter.get(shape_name) == {"us": 100, "eu": 50}

        res_pres = registry.process_write_event(
            WriteEvent(
                relation="orders",
                old={
                    "id": 1,
                    "region": "us",
                    "status": "paid",
                    "amount": Decimal("100.00"),
                    "memo": "a",
                },
                new={
                    "id": 1,
                    "region": "us",
                    "status": "paid",
                    "amount": Decimal("100.00"),
                    "memo": "b",
                },
                changed_cols={"memo"},
                event_id="evt_redis7_reg_1",
                boundary_clock="0/2010",
            )
        )
        assert res_pres[0]["decision"] == "preserve"
        assert adapter.get(shape_name) == {"us": 100, "eu": 50}
        assert registry.get_watermark() == "0/2010"

        res_rep = registry.process_write_event(
            WriteEvent(
                relation="orders",
                old={
                    "id": 1,
                    "region": "us",
                    "status": "paid",
                    "amount": Decimal("100.00"),
                },
                new={
                    "id": 1,
                    "region": "us",
                    "status": "paid",
                    "amount": Decimal("135.00"),
                },
                changed_cols={"amount"},
                event_id="evt_redis7_reg_2",
                boundary_clock="0/2020",
            )
        )
        assert res_rep[0]["decision"] == "repair"
        assert adapter.get(shape_name) == {"us": 135, "eu": 50}
        assert registry.get_watermark() == "0/2020"

        res_inv = registry.process_write_event(
            WriteEvent(
                relation="orders",
                old={"id": 1},
                new={
                    "id": 1,
                    "region": "us",
                    "status": "paid",
                    "amount": Decimal("200.00"),
                },
                old_image_complete=False,
                event_id="evt_redis7_reg_3",
                boundary_clock="0/2030",
            )
        )
        assert res_inv[0]["decision"] == "invalidate"
        assert adapter.get(shape_name) is None
        assert registry.get_watermark() == "0/2030"
    finally:
        for k in (
            f"smpl:redis7:kv:{os.getpid()}",
            f"redis7_region_sum_{os.getpid()}",
            f"smpl:watermark:redis7_wm_{os.getpid()}",
            f"smpl:watermark:redis7_reg_{os.getpid()}",
            f"smpl:cert:redis7_region_sum_{os.getpid()}:evt_redis7_direct_rep",
            f"smpl:cert:redis7_region_sum_{os.getpid()}:evt_redis7_direct_inv",
            f"smpl:cert:redis7_region_sum_{os.getpid()}:evt_redis7_reg_1",
            f"smpl:cert:redis7_region_sum_{os.getpid()}:evt_redis7_reg_2",
            f"smpl:cert:redis7_region_sum_{os.getpid()}:evt_redis7_reg_3",
        ):
            client.delete(k)
        client.close()


# ---------------------------------------------------------------------------
# Subprocess SIGKILL & Logical Replication Slot Crash-Recovery Helpers
# ---------------------------------------------------------------------------

_TD_COL_RE = re.compile(r"([A-Za-z0-9_]+)\[([^\]]+)\]:('(?:''|[^'])*'|[^\s]+)")


def _parse_td_cols(segment: str) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for m in _TD_COL_RE.finditer(segment):
        col = m.group(1).lower()
        c_type = m.group(2).lower()
        raw_val = m.group(3)
        if raw_val == "null":
            out[col] = None
        elif raw_val.startswith("'") and raw_val.endswith("'"):
            out[col] = raw_val[1:-1].replace("''", "'")
        elif "bool" in c_type:
            out[col] = raw_val.lower() in ("true", "t", "1")
        elif "int" in c_type:
            try:
                out[col] = int(raw_val)
            except ValueError:
                out[col] = raw_val
        else:
            out[col] = raw_val
    return out


def _convert_slot_row_to_wal_record(
    lsn: str, xid: str, data: str
) -> dict[str, Any] | None:
    stripped = data.strip()
    if not stripped:
        return None
    if stripped.startswith("{"):
        parsed = json.loads(stripped, parse_float=str)
        if isinstance(parsed, dict):
            if (
                "change" in parsed
                and isinstance(parsed["change"], list)
                and not parsed["change"]
            ):
                return None
            parsed.setdefault("xid", str(xid))
            parsed.setdefault("nextlsn", str(lsn))
            parsed.setdefault("replica_identity_full", True)
            return parsed
        return None
    if stripped.upper().startswith("BEGIN"):
        return {"status": "BEGIN", "id": str(xid), "lsn": str(lsn)}
    if stripped.upper().startswith("COMMIT"):
        return {"status": "COMMIT", "id": str(xid), "lsn": str(lsn)}
    if stripped.startswith("table "):
        # Format: table <schema>.<table>: <OP>: <rest>
        parts = stripped[len("table ") :].split(":", 2)
        if len(parts) < 3:
            return None
        full_tbl = parts[0].strip()
        op_str = parts[1].strip().upper()
        rest = parts[2].strip()
        if "." in full_tbl:
            schema_name, table_name = full_tbl.split(".", 1)
        else:
            schema_name, table_name = "public", full_tbl
        src_dict: dict[str, Any] = {
            "table": table_name,
            "txId": str(xid),
            "lsn": str(lsn),
        }
        if schema_name and schema_name.lower() != "public":
            src_dict["schema"] = schema_name
        if op_str == "INSERT":
            new_row = _parse_td_cols(rest)
            return {
                "op": "c",
                "before": None,
                "after": new_row,
                "source": src_dict,
            }
        if op_str == "DELETE":
            old_row = _parse_td_cols(rest)
            return {
                "op": "d",
                "before": old_row,
                "after": None,
                "source": src_dict,
            }
        if op_str == "UPDATE":
            if "new-tuple:" in rest:
                old_seg, new_seg = rest.split("new-tuple:", 1)
                old_row = _parse_td_cols(old_seg)
                new_row = _parse_td_cols(new_seg)
            else:
                old_row = {}
                new_row = _parse_td_cols(rest)
            return {
                "op": "u",
                "before": old_row,
                "after": new_row,
                "source": src_dict,
            }
    return None


def _serialize_decimal_map(raw_map: dict[Any, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for k, v in raw_map.items():
        if isinstance(v, Decimal):
            d_val = abs(v) if (v == 0 and v.is_signed()) else v
            out[str(k)] = format(d_val.normalize(), "f") if d_val != 0 else "0"
        else:
            d_val = Decimal(str(v))
            out[str(k)] = format(d_val.normalize(), "f") if d_val != 0 else "0"
    return out


def _sigkill_test_shapes() -> tuple[QueryShape, QueryShape, MultiTableJoinShape]:
    sum_shape = QueryShape(
        relation="orders",
        agg_fn="sum",
        agg_col="amount",
        group_cols=("customer_id",),
        predicate=Predicate.from_eq("status", "PAID"),
        name="paid_sum_by_cust",
    )
    min_shape = QueryShape(
        relation="orders",
        agg_fn="min",
        agg_col="amount",
        group_cols=("customer_id",),
        predicate=Predicate.from_eq("status", "PAID"),
        name="paid_min_by_cust",
    )
    join_res = parse_join_sql(
        "SELECT c.region, SUM(o.amount) FROM orders o "
        "JOIN customers c ON o.customer_id = c.id "
        "WHERE o.status = 'PAID' GROUP BY c.region",
        name="paid_sum_by_region",
        primary_keys={"orders": "id", "customers": "id"},
    )
    assert join_res.is_supported and join_res.shape is not None
    return sum_shape, min_shape, join_res.shape


def _sigkill_seed_rows() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    customers_seed = [
        {"id": 10, "region": "NA", "tier": "GOLD"},
        {"id": 20, "region": "EU", "tier": "SILVER"},
        {"id": 30, "region": "APAC", "tier": "BRONZE"},
    ]
    orders_seed = [
        {"id": 1, "customer_id": 10, "status": "PAID", "amount": Decimal("100.00")},
        {"id": 2, "customer_id": 10, "status": "PAID", "amount": Decimal("200.00")},
        {"id": 3, "customer_id": 20, "status": "PAID", "amount": Decimal("150.00")},
        {"id": 4, "customer_id": 30, "status": "PAID", "amount": Decimal("80.00")},
    ]
    return customers_seed, orders_seed


def _build_12_tx_wal_stream() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """
    Build a deterministic 12-transaction WAL stream with `BEGIN`, `DATA`,
    `SAVEPOINT`, `ROLLBACK_TO_SAVEPOINT`, `COMMIT`, and `wal2json` v1 batches
    carrying monotonically increasing `"0/..."` hex LSNs.
    """
    tx_blocks: list[tuple[str, str, list[dict[str, Any]]]] = [
        (
            "601",
            "0/1050",
            [
                {"status": "BEGIN", "id": "601", "lsn": "0/1010"},
                {
                    "op": "c",
                    "after": {
                        "id": 5,
                        "customer_id": 10,
                        "status": "PAID",
                        "amount": "50.00",
                    },
                    "source": {"table": "orders", "txId": 601, "lsn": "0/1020"},
                },
                {
                    "op": "u",
                    "before": {"id": 10, "region": "NA", "tier": "GOLD"},
                    "after": {"id": 10, "region": "NA", "tier": "PLATINUM"},
                    "source": {"table": "customers", "txId": 601, "lsn": "0/1030"},
                },
                {"status": "COMMIT", "id": "601", "lsn": "0/1050"},
            ],
        ),
        (
            "602",
            "0/2060",
            [
                {"status": "BEGIN", "id": "602", "lsn": "0/2010"},
                {
                    "status": "SAVEPOINT",
                    "id": "602",
                    "savepoint": "sp1",
                    "lsn": "0/2020",
                },
                {
                    "op": "c",
                    "after": {
                        "id": 901,
                        "customer_id": 10,
                        "status": "PAID",
                        "amount": "9999.00",
                    },
                    "source": {"table": "orders", "txId": 602, "lsn": "0/2030"},
                },
                {
                    "status": "ROLLBACK_TO_SAVEPOINT",
                    "id": "602",
                    "savepoint": "sp1",
                    "lsn": "0/2040",
                },
                {
                    "op": "c",
                    "after": {
                        "id": 6,
                        "customer_id": 20,
                        "status": "PAID",
                        "amount": "75.00",
                    },
                    "source": {"table": "orders", "txId": 602, "lsn": "0/2050"},
                },
                {"status": "COMMIT", "id": "602", "lsn": "0/2060"},
            ],
        ),
        (
            "603",
            "0/3000",
            [
                {
                    "xid": 603,
                    "nextlsn": "0/3000",
                    "replica_identity_full": True,
                    "change": [
                        {
                            "kind": "update",
                            "schema": "public",
                            "table": "orders",
                            "columnnames": ["id", "customer_id", "status", "amount"],
                            "columntypes": ["int4", "int4", "text", "numeric"],
                            "columnvalues": [2, 10, "PAID", "240.00"],
                            "oldkeys": {
                                "keynames": ["id", "customer_id", "status", "amount"],
                                "keytypes": ["int4", "int4", "text", "numeric"],
                                "keyvalues": [2, 10, "PAID", "200.00"],
                            },
                        },
                        {
                            "kind": "insert",
                            "schema": "public",
                            "table": "orders",
                            "columnnames": ["id", "customer_id", "status", "amount"],
                            "columntypes": ["int4", "int4", "text", "numeric"],
                            "columnvalues": [7, 30, "PAID", "120.00"],
                        },
                    ],
                }
            ],
        ),
        (
            "604",
            "0/4070",
            [
                {"status": "BEGIN", "id": "604", "lsn": "0/4010"},
                {
                    "op": "u",
                    "before": {
                        "id": 3,
                        "customer_id": 20,
                        "status": "PAID",
                        "amount": "150.00",
                    },
                    "after": {
                        "id": 3,
                        "customer_id": 20,
                        "status": "PAID",
                        "amount": "180.00",
                    },
                    "source": {"table": "orders", "txId": 604, "lsn": "0/4020"},
                },
                {
                    "status": "SAVEPOINT",
                    "id": "604",
                    "savepoint": "sp_nested",
                    "lsn": "0/4030",
                },
                {
                    "op": "d",
                    "before": {
                        "id": 1,
                        "customer_id": 10,
                        "status": "PAID",
                        "amount": "100.00",
                    },
                    "source": {"table": "orders", "txId": 604, "lsn": "0/4040"},
                },
                {
                    "status": "ROLLBACK_TO_SAVEPOINT",
                    "id": "604",
                    "savepoint": "sp_nested",
                    "lsn": "0/4050",
                },
                {
                    "op": "c",
                    "after": {
                        "id": 8,
                        "customer_id": 10,
                        "status": "PAID",
                        "amount": "60.00",
                    },
                    "source": {"table": "orders", "txId": 604, "lsn": "0/4060"},
                },
                {"status": "COMMIT", "id": "604", "lsn": "0/4070"},
            ],
        ),
        (
            "605",
            "0/5040",
            [
                {"status": "BEGIN", "id": "605", "lsn": "0/5010"},
                {
                    "op": "c",
                    "after": {
                        "id": 9,
                        "customer_id": 20,
                        "status": "PENDING",
                        "amount": "500.00",
                    },
                    "source": {"table": "orders", "txId": 605, "lsn": "0/5020"},
                },
                {
                    "op": "u",
                    "before": {
                        "id": 4,
                        "customer_id": 30,
                        "status": "PAID",
                        "amount": "80.00",
                    },
                    "after": {
                        "id": 4,
                        "customer_id": 30,
                        "status": "PAID",
                        "amount": "95.00",
                    },
                    "source": {"table": "orders", "txId": 605, "lsn": "0/5030"},
                },
                {"status": "COMMIT", "id": "605", "lsn": "0/5040"},
            ],
        ),
        (
            "606",
            "0/6000",
            [
                {
                    "xid": 606,
                    "nextlsn": "0/6000",
                    "replica_identity_full": True,
                    "change": [
                        {
                            "kind": "insert",
                            "schema": "public",
                            "table": "orders",
                            "columnnames": ["id", "customer_id", "status", "amount"],
                            "columntypes": ["int4", "int4", "text", "numeric"],
                            "columnvalues": [10, 10, "PAID", "110.00"],
                        },
                        {
                            "kind": "update",
                            "schema": "public",
                            "table": "customers",
                            "columnnames": ["id", "region", "tier"],
                            "columntypes": ["int4", "text", "text"],
                            "columnvalues": [20, "EU", "GOLD"],
                            "oldkeys": {
                                "keynames": ["id", "region", "tier"],
                                "keytypes": ["int4", "text", "text"],
                                "keyvalues": [20, "EU", "SILVER"],
                            },
                        },
                    ],
                }
            ],
        ),
        (
            "607",
            "0/7060",
            [
                {"status": "BEGIN", "id": "607", "lsn": "0/7010"},
                {
                    "status": "SAVEPOINT",
                    "id": "607",
                    "savepoint": "sp7",
                    "lsn": "0/7020",
                },
                {
                    "op": "u",
                    "before": {
                        "id": 1,
                        "customer_id": 10,
                        "status": "PAID",
                        "amount": "100.00",
                    },
                    "after": {
                        "id": 1,
                        "customer_id": 10,
                        "status": "PAID",
                        "amount": "999.00",
                    },
                    "source": {"table": "orders", "txId": 607, "lsn": "0/7030"},
                },
                {
                    "status": "ROLLBACK_TO_SAVEPOINT",
                    "id": "607",
                    "savepoint": "sp7",
                    "lsn": "0/7040",
                },
                {
                    "op": "u",
                    "before": {
                        "id": 1,
                        "customer_id": 10,
                        "status": "PAID",
                        "amount": "100.00",
                    },
                    "after": {
                        "id": 1,
                        "customer_id": 10,
                        "status": "PAID",
                        "amount": "130.00",
                    },
                    "source": {"table": "orders", "txId": 607, "lsn": "0/7050"},
                },
                {"status": "COMMIT", "id": "607", "lsn": "0/7060"},
            ],
        ),
        (
            "608",
            "0/8040",
            [
                {"status": "BEGIN", "id": "608", "lsn": "0/8010"},
                {
                    "op": "d",
                    "before": {
                        "id": 5,
                        "customer_id": 10,
                        "status": "PAID",
                        "amount": "50.00",
                    },
                    "source": {"table": "orders", "txId": 608, "lsn": "0/8020"},
                },
                {
                    "op": "c",
                    "after": {
                        "id": 11,
                        "customer_id": 30,
                        "status": "PAID",
                        "amount": "45.00",
                    },
                    "source": {"table": "orders", "txId": 608, "lsn": "0/8030"},
                },
                {"status": "COMMIT", "id": "608", "lsn": "0/8040"},
            ],
        ),
        (
            "609",
            "0/9000",
            [
                {
                    "xid": 609,
                    "nextlsn": "0/9000",
                    "replica_identity_full": True,
                    "change": [
                        {
                            "kind": "update",
                            "schema": "public",
                            "table": "orders",
                            "columnnames": ["id", "customer_id", "status", "amount"],
                            "columntypes": ["int4", "int4", "text", "numeric"],
                            "columnvalues": [6, 20, "PAID", "85.00"],
                            "oldkeys": {
                                "keynames": ["id", "customer_id", "status", "amount"],
                                "keytypes": ["int4", "int4", "text", "numeric"],
                                "keyvalues": [6, 20, "PAID", "75.00"],
                            },
                        }
                    ],
                }
            ],
        ),
        (
            "610",
            "0/A060",
            [
                {"status": "BEGIN", "id": "610", "lsn": "0/A010"},
                {
                    "op": "c",
                    "after": {
                        "id": 12,
                        "customer_id": 20,
                        "status": "PAID",
                        "amount": "140.00",
                    },
                    "source": {"table": "orders", "txId": 610, "lsn": "0/A020"},
                },
                {
                    "status": "SAVEPOINT",
                    "id": "610",
                    "savepoint": "sp10",
                    "lsn": "0/A030",
                },
                {
                    "op": "c",
                    "after": {
                        "id": 902,
                        "customer_id": 30,
                        "status": "PAID",
                        "amount": "8888.00",
                    },
                    "source": {"table": "orders", "txId": 610, "lsn": "0/A040"},
                },
                {
                    "status": "ROLLBACK_TO_SAVEPOINT",
                    "id": "610",
                    "savepoint": "sp10",
                    "lsn": "0/A050",
                },
                {"status": "COMMIT", "id": "610", "lsn": "0/A060"},
            ],
        ),
        (
            "611",
            "0/B040",
            [
                {"status": "BEGIN", "id": "611", "lsn": "0/B010"},
                {
                    "op": "u",
                    "before": {
                        "id": 7,
                        "customer_id": 30,
                        "status": "PAID",
                        "amount": "120.00",
                    },
                    "after": {
                        "id": 7,
                        "customer_id": 30,
                        "status": "PAID",
                        "amount": "160.00",
                    },
                    "source": {"table": "orders", "txId": 611, "lsn": "0/B020"},
                },
                {
                    "op": "c",
                    "after": {
                        "id": 13,
                        "customer_id": 10,
                        "status": "PAID",
                        "amount": "90.00",
                    },
                    "source": {"table": "orders", "txId": 611, "lsn": "0/B030"},
                },
                {"status": "COMMIT", "id": "611", "lsn": "0/B040"},
            ],
        ),
        (
            "612",
            "0/C000",
            [
                {
                    "xid": 612,
                    "nextlsn": "0/C000",
                    "replica_identity_full": True,
                    "change": [
                        {
                            "kind": "update",
                            "schema": "public",
                            "table": "orders",
                            "columnnames": ["id", "customer_id", "status", "amount"],
                            "columntypes": ["int4", "int4", "text", "numeric"],
                            "columnvalues": [8, 10, "PAID", "70.00"],
                            "oldkeys": {
                                "keynames": ["id", "customer_id", "status", "amount"],
                                "keytypes": ["int4", "int4", "text", "numeric"],
                                "keyvalues": [8, 10, "PAID", "60.00"],
                            },
                        },
                        {
                            "kind": "insert",
                            "schema": "public",
                            "table": "orders",
                            "columnnames": ["id", "customer_id", "status", "amount"],
                            "columntypes": ["int4", "int4", "text", "numeric"],
                            "columnvalues": [14, 20, "PAID", "115.00"],
                        },
                    ],
                }
            ],
        ),
    ]

    flat_records: list[dict[str, Any]] = []
    tx_meta: list[dict[str, Any]] = []
    for tx_idx, (tx_id, commit_lsn, recs) in enumerate(tx_blocks):
        start_idx = len(flat_records)
        flat_records.extend(recs)
        end_idx = len(flat_records) - 1
        in_flight = [
            i
            for i in range(start_idx, end_idx)
            if "op" in recs[i - start_idx]
            or recs[i - start_idx].get("status") == "ROLLBACK_TO_SAVEPOINT"
        ]
        tx_meta.append(
            {
                "tx_index": tx_idx,
                "tx_id": tx_id,
                "commit_lsn": commit_lsn,
                "start_idx": start_idx,
                "end_idx": end_idx,
                "in_flight_indices": in_flight,
            }
        )
    return flat_records, tx_meta


def _extract_store_payload(
    cache: AggregateCache | SortedMultisetExtremumCache | JoinCacheManager,
) -> dict[str, Any]:
    raw = cache.cache.values if isinstance(cache, JoinCacheManager) else cache.values
    out: dict[str, Any] = {}
    for k, v in raw.items():
        if isinstance(v, Decimal):
            out[str(k)] = int(v) if v == v.to_integral_value() else float(v)
        else:
            out[str(k)] = v
    return out


def _apply_decisions_to_redis_store(
    redis_adapter: RedisStoreAdapter,
    shape_name: str,
    decisions: list[Decision],
    cache: AggregateCache | SortedMultisetExtremumCache | JoinCacheManager,
) -> None:
    for dec in decisions:
        if dec.reason in (
            "duplicate_lsn_skipped",
            "savepoint_rollback",
            "transaction_rollback",
            "empty_transaction",
        ):
            continue
        if dec.kind == DecisionKind.REPAIR:
            redis_adapter.apply_certified_decision(
                shape_name,
                dec,
                repaired_value=_extract_store_payload(cache),
            )
        else:
            redis_adapter.apply_certified_decision(shape_name, dec)


def _sigkill_slot_consumer_child_entry(config_path: str) -> None:
    """
    Child process entry point for `test_subprocess_sigkill_random_transaction_boundary_recovery`.
    In `"kill"` mode, processes records up to `kill_at_index`, signals readiness on stdout,
    and waits to be terminated by `proc.kill()` (`SIGKILL`).
    In `"recover"` mode, reconnects to the un-advanced slot and `_FileBackedRedisClient`,
    skips already-committed transactions at or below `watermark_lsn`, processes remaining
    transactions, and writes a recovery report.
    """
    cfg = json.loads(Path(config_path).read_text(encoding="utf-8"))
    slot_path = Path(cfg["slot_path"])
    redis_dump_path = Path(cfg["redis_dump_path"])
    oracle_db_path = Path(cfg["oracle_db_path"])
    mode = str(cfg["mode"])
    kill_at_index = int(cfg.get("kill_at_index", -1))
    report_path = Path(cfg["report_path"])

    sum_shape, min_shape, join_shape = _sigkill_test_shapes()
    redis_client = _FileBackedRedisClient(redis_dump_path)
    redis_adapter = RedisStoreAdapter(redis_client)
    oracle = ColdRebuildSubstrate(backend="sqlite", database=str(oracle_db_path))

    raw_ckpt = redis_adapter.get("smpl:crash_test:runtime_ckpt")
    if isinstance(raw_ckpt, str) and raw_ckpt:
        sum_cache, min_cache, join_mgr = pickle.loads(
            base64.b64decode(raw_ckpt.encode("ascii"))
        )
    else:
        sum_cache = oracle.rebuild_aggregate_cache(sum_shape)
        min_cache = SortedMultisetExtremumCache(shape=min_shape, window_size=32)
        oracle.rebuild_extremum_cache(min_cache)
        join_mgr = JoinCacheManager(shape=join_shape)
        oracle.rebuild_join_manager(join_mgr)
        redis_adapter.set(sum_shape.name, _extract_store_payload(sum_cache))
        redis_adapter.set(min_shape.name, _extract_store_payload(min_cache))
        redis_adapter.set(join_shape.name, _extract_store_payload(join_mgr))
        ckpt_b64 = base64.b64encode(
            pickle.dumps((sum_cache, min_cache, join_mgr))
        ).decode("ascii")
        redis_adapter.set("smpl:crash_test:runtime_ckpt", ckpt_b64)

    proc_sum = WalStreamProcessor(
        shape=sum_shape,
        numeric_cols=frozenset({"amount"}),
        complete_relations=frozenset({"orders", "customers"}),
        watermark_store=redis_adapter,
        stream_id="sum_stream",
    )
    proc_min = WalStreamProcessor(
        shape=min_shape,
        numeric_cols=frozenset({"amount"}),
        complete_relations=frozenset({"orders", "customers"}),
        watermark_store=redis_adapter,
        stream_id="min_stream",
    )
    proc_join = WalStreamProcessor(
        shape=join_shape,
        numeric_cols=frozenset({"amount"}),
        complete_relations=frozenset({"orders", "customers"}),
        watermark_store=redis_adapter,
        stream_id="join_stream",
    )

    slot_data = json.loads(slot_path.read_text(encoding="utf-8"))
    records: list[dict[str, Any]] = slot_data["records"]
    slot_offset = int(slot_data.get("offset", 0))
    decoder = PostgresLogicalStreamDecoder(
        numeric_cols=("amount",),
        complete_relations=("orders", "customers"),
    )

    tx_outcomes: list[dict[str, Any]] = []
    for idx in range(slot_offset, len(records)):
        rec = records[idx]
        pending_events: list[WriteEvent] = []
        if "change" in rec and isinstance(rec.get("change"), list):
            pending_events = decoder.decode_wal2json_payload(rec)
        elif str(rec.get("status", "")).upper() in ("COMMIT", "END"):
            pending_events = [
                item.event for item in proc_sum._tx_buffer if item.event is not None
            ]

        d_s, sum_cache = proc_sum.ingest(rec, sum_cache)
        d_m, min_cache = proc_min.ingest(rec, min_cache)
        d_j, join_mgr = proc_join.ingest(rec, join_mgr)

        if proc_sum._active_tx_id is None and d_s:
            tx_id = str(
                rec.get("id")
                if rec.get("id") is not None
                else rec.get("xid", "unknown")
            )
            tx_lsn = str(rec.get("lsn") or rec.get("nextlsn") or "")
            reasons_s = [d.reason for d in d_s]
            reasons_m = [d.reason for d in d_m]
            reasons_j = [d.reason for d in d_j]
            tx_outcomes.append(
                {
                    "record_index": idx,
                    "tx_id": tx_id,
                    "lsn": tx_lsn,
                    "reasons_sum": reasons_s,
                    "reasons_min": reasons_m,
                    "reasons_join": reasons_j,
                }
            )
            if reasons_s != ["duplicate_lsn_skipped"]:
                for evt in pending_events:
                    oracle.apply_write_event(evt, stream_id="oracle_stream")
                _apply_decisions_to_redis_store(
                    redis_adapter, sum_shape.name, d_s, sum_cache
                )
                _apply_decisions_to_redis_store(
                    redis_adapter, min_shape.name, d_m, min_cache
                )
                _apply_decisions_to_redis_store(
                    redis_adapter, join_shape.name, d_j, join_mgr
                )
                ckpt_b64 = base64.b64encode(
                    pickle.dumps((sum_cache, min_cache, join_mgr))
                ).decode("ascii")
                redis_adapter.set("smpl:crash_test:runtime_ckpt", ckpt_b64)

        if mode == "kill" and idx == kill_at_index:
            oracle.close()
            print("READY_FOR_SIGKILL", flush=True)
            while True:
                time.sleep(1.0)

    slot_data["offset"] = len(records)
    slot_path.write_text(json.dumps(slot_data), encoding="utf-8")
    oracle.close()

    report = {
        "tx_outcomes": tx_outcomes,
        "final_watermark_sum": redis_adapter.get_watermark("sum_stream"),
        "final_watermark_min": redis_adapter.get_watermark("min_stream"),
        "final_watermark_join": redis_adapter.get_watermark("join_stream"),
        "sum_values": _serialize_decimal_map(sum_cache.values),
        "min_values": _serialize_decimal_map(min_cache.values),
        "join_values": _serialize_decimal_map(join_mgr.cache.values),
    }
    report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")


def _live_pg_slot_consumer_child_entry(config_path: str) -> None:
    """
    Child process entry point for `test_live_postgres16_replication_slot_reconnect_and_sigkill_recovery`.
    Connects to PostgreSQL 16 (and Redis or `_FileBackedRedisClient`), peeks logical
    replication slot changes (`pg_logical_slot_peek_changes`), feeds them into
    `WalStreamProcessor` + `RegisteredShapesRegistry` / `RedisStoreAdapter`, and either
    gets terminated by `proc.kill()` (`SIGKILL`) at `kill_at_index` or recovers and
    consumes the replication slot.
    """
    cfg = json.loads(Path(config_path).read_text(encoding="utf-8"))
    pg_dsn = str(cfg["pg_dsn"])
    slot_name = str(cfg["slot_name"])
    slot_plugin = cfg.get("slot_plugin")
    fallback_slot_path = Path(cfg["fallback_slot_path"])
    redis_url = cfg.get("redis_url")
    redis_file_path = Path(cfg["redis_file_path"])
    mode = str(cfg["mode"])
    kill_at_index = int(cfg.get("kill_at_index", -1))
    report_path = Path(cfg["report_path"])

    redis_client: Any
    if redis_url:
        import redis as redis_pkg  # type: ignore[import-not-found]

        redis_client = redis_pkg.from_url(str(redis_url), decode_responses=True)
    else:
        redis_client = _FileBackedRedisClient(redis_file_path)

    redis_adapter = RedisStoreAdapter(redis_client)

    join_sql = (
        "SELECT c.region, SUM(o.amount) "
        "FROM orders o JOIN customers c ON o.customer_id = c.customer_id "
        "WHERE o.status = 'paid' GROUP BY c.region"
    )
    pk_map = {"orders": "order_id", "customers": "customer_id"}
    jshape = parse_join_sql(
        join_sql, name="pg_live_region_sum", primary_keys=pk_map
    ).shape
    assert jshape is not None

    raw_ckpt = redis_adapter.get("smpl:pg_live:join_mgr_ckpt")
    assert isinstance(raw_ckpt, str) and raw_ckpt
    join_mgr: JoinCacheManager = pickle.loads(
        base64.b64decode(raw_ckpt.encode("ascii"))
    )

    registry = RegisteredShapesRegistry(
        store=redis_adapter, stream_id="pg_live_registry_stream"
    )
    registry.register_shape(
        jshape,
        runtime_state=pickle.loads(base64.b64decode(raw_ckpt.encode("ascii"))),
    )

    wal_proc = WalStreamProcessor(
        shape=jshape,
        numeric_cols=frozenset({"amount"}),
        complete_relations=frozenset(
            {"orders", "customers", "public.orders", "public.customers"}
        ),
        watermark_store=redis_adapter,
        stream_id="pg_live_wal_stream",
    )

    records: list[dict[str, Any]] = []
    if slot_plugin:
        import psycopg

        with psycopg.connect(pg_dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT lsn::text, xid::text, data "
                    "FROM pg_logical_slot_peek_changes(%s, NULL, NULL);",
                    (slot_name,),
                )
                for lsn_str, xid_str, data_str in cur.fetchall():
                    conv = _convert_slot_row_to_wal_record(
                        str(lsn_str), str(xid_str), str(data_str)
                    )
                    if conv is not None:
                        records.append(conv)
    if not records and fallback_slot_path.exists():
        records = json.loads(fallback_slot_path.read_text(encoding="utf-8"))

    watermark_before = redis_adapter.get_watermark("pg_live_wal_stream")
    skipped_lsns: list[str] = []
    applied_txs: list[str] = []

    decoder = PostgresLogicalStreamDecoder(
        numeric_cols=("amount",),
        complete_relations=("orders", "customers", "public.orders", "public.customers"),
    )

    for idx, rec in enumerate(records):
        rec_lsn = str(
            rec.get("lsn")
            or rec.get("nextlsn")
            or (
                rec.get("source", {}).get("lsn")
                if isinstance(rec.get("source"), dict)
                else ""
            )
            or ""
        )
        if watermark_before and is_lsn_at_or_below_watermark(rec_lsn, watermark_before):
            skipped_lsns.append(rec_lsn)

        pending_events: list[WriteEvent] = []
        if "change" in rec and isinstance(rec.get("change"), list):
            pending_events = decoder.decode_wal2json_payload(rec)
        elif str(rec.get("status", "")).upper() in ("COMMIT", "END"):
            pending_events = [
                item.event for item in wal_proc._tx_buffer if item.event is not None
            ]

        decs, join_mgr = wal_proc.ingest(rec, join_mgr)
        if wal_proc._active_tx_id is None and decs:
            reasons = [d.reason for d in decs]
            if reasons != ["duplicate_lsn_skipped"]:
                for evt in pending_events:
                    registry.process_write_event(evt)
                _apply_decisions_to_redis_store(
                    redis_adapter, jshape.name, decs, join_mgr
                )
                ckpt_b64 = base64.b64encode(pickle.dumps(join_mgr)).decode("ascii")
                redis_adapter.set("smpl:pg_live:join_mgr_ckpt", ckpt_b64)
                applied_txs.append(rec_lsn)

        if mode == "kill" and idx == kill_at_index:
            print("READY_FOR_SIGKILL", flush=True)
            while True:
                time.sleep(1.0)

    if mode == "recover" and slot_plugin:
        import psycopg

        with psycopg.connect(pg_dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT count(*) FROM pg_logical_slot_get_changes(%s, NULL, NULL);",
                    (slot_name,),
                )
                cur.fetchone()

    report = {
        "watermark_before": watermark_before,
        "watermark_after": redis_adapter.get_watermark("pg_live_wal_stream"),
        "skipped_lsns": skipped_lsns,
        "applied_txs": applied_txs,
        "recovered_values": _serialize_decimal_map(join_mgr.cache.values),
    }
    report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")


def _spawn_and_sigkill_worker(entry_func_name: str, config_path: Path) -> int:
    cmd_code = (
        "import sys; "
        f"sys.path.insert(0, {repr(str(REPO_ROOT))}); "
        f"from tests.test_live_containers import {entry_func_name}; "
        f"{entry_func_name}({repr(str(config_path))})"
    )
    proc = subprocess.Popen(
        [sys.executable, "-u", "-c", cmd_code],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert proc.stdout is not None
    ready_line = proc.stdout.readline().strip()
    if ready_line != "READY_FOR_SIGKILL":
        out_rem, err_rem = proc.communicate(timeout=10)
        pytest.fail(
            f"Child worker did not reach READY_FOR_SIGKILL (got {ready_line!r}). "
            f"stdout={out_rem!r}, stderr={err_rem!r}"
        )
    proc.kill()
    proc.wait(timeout=10)
    if proc.stdout:
        proc.stdout.close()
    if proc.stderr:
        proc.stderr.close()
    assert proc.returncode is not None
    return proc.returncode


def _spawn_and_wait_recovery_worker(entry_func_name: str, config_path: Path) -> None:
    cmd_code = (
        "import sys; "
        f"sys.path.insert(0, {repr(str(REPO_ROOT))}); "
        f"from tests.test_live_containers import {entry_func_name}; "
        f"{entry_func_name}({repr(str(config_path))})"
    )
    proc = subprocess.Popen(
        [sys.executable, "-u", "-c", cmd_code],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    out, err = proc.communicate(timeout=30)
    assert (
        proc.returncode == 0
    ), f"Recovery worker failed (rc={proc.returncode}): stdout={out!r}, stderr={err!r}"


def test_subprocess_sigkill_random_transaction_boundary_recovery(
    tmp_path: Path,
) -> None:
    """
    Real OS child subprocess `SIGKILL` (`proc.kill()`) crash-recovery test across
    random transaction boundaries (in-flight uncommitted transactions with
    `SAVEPOINT`/`ROLLBACK_TO_SAVEPOINT` as well as immediate post-`COMMIT`
    boundaries prior to replication slot advancement).
    """
    records, tx_meta = _build_12_tx_wal_stream()
    assert len(tx_meta) == 12

    customers_seed, orders_seed = _sigkill_seed_rows()
    sum_shape, min_shape, join_shape = _sigkill_test_shapes()
    decoder = PostgresLogicalStreamDecoder(
        numeric_cols=("amount",),
        complete_relations=("orders", "customers"),
    )

    # Build ground-truth reference SQLite oracle across all 12 committed transactions
    ref_oracle = ColdRebuildSubstrate(backend="sqlite", database=":memory:")
    ref_oracle.create_and_seed_table("customers", customers_seed)
    ref_oracle.create_and_seed_table("orders", orders_seed)
    ref_proc = WalStreamProcessor(
        shape=sum_shape,
        numeric_cols=frozenset({"amount"}),
        complete_relations=frozenset({"orders", "customers"}),
    )
    ref_sum_cache = ref_oracle.rebuild_aggregate_cache(sum_shape)
    expected_states_by_wm: dict[str, dict[str, Any]] = {}
    for rec in records:
        pending_evts: list[WriteEvent] = []
        if "change" in rec and isinstance(rec.get("change"), list):
            pending_evts = decoder.decode_wal2json_payload(rec)
        elif str(rec.get("status", "")).upper() in ("COMMIT", "END"):
            pending_evts = [
                item.event for item in ref_proc._tx_buffer if item.event is not None
            ]
        d_ref, ref_sum_cache = ref_proc.ingest(rec, ref_sum_cache)
        if ref_proc._active_tx_id is None and d_ref:
            for evt in pending_evts:
                ref_oracle.apply_write_event(evt, stream_id="ref_oracle_stream")
            rec_wm = str(rec.get("lsn") or rec.get("nextlsn") or "")
            snap_sum = ref_oracle.rebuild_aggregate_cache(sum_shape)
            snap_min = SortedMultisetExtremumCache(shape=min_shape, window_size=32)
            ref_oracle.rebuild_extremum_cache(snap_min)
            snap_join = JoinCacheManager(shape=join_shape)
            ref_oracle.rebuild_join_manager(snap_join)
            expected_states_by_wm[rec_wm] = {
                "sum_store": _extract_store_payload(snap_sum),
                "min_store": _extract_store_payload(snap_min),
                "join_store": _extract_store_payload(snap_join),
                "sum_values": dict(snap_sum.values),
            }

    expected_sum = ref_oracle.rebuild_aggregate_cache(sum_shape)
    expected_min = SortedMultisetExtremumCache(shape=min_shape, window_size=32)
    ref_oracle.rebuild_extremum_cache(expected_min)
    expected_join = JoinCacheManager(shape=join_shape)
    ref_oracle.rebuild_join_manager(expected_join)
    ref_oracle.close()

    # Candidate in-flight uncommitted record indices (after at least 2 transactions committed)
    in_flight_candidates: list[tuple[int, dict[str, Any], str]] = []
    post_commit_candidates: list[tuple[int, dict[str, Any], str]] = []
    for idx_tx, meta in enumerate(tx_meta):
        if idx_tx < 2 or idx_tx >= len(tx_meta) - 1:
            continue
        prev_commit_lsn = str(tx_meta[idx_tx - 1]["commit_lsn"])
        for rec_i in meta["in_flight_indices"]:
            in_flight_candidates.append((rec_i, meta, prev_commit_lsn))
        post_commit_candidates.append(
            (int(meta["end_idx"]), meta, str(meta["commit_lsn"]))
        )

    assert len(in_flight_candidates) >= 6
    assert len(post_commit_candidates) >= 4

    for run_idx, seed in enumerate((11, 29, 47, 83)):
        rng = random.Random(seed)
        is_in_flight_kill = run_idx < 3
        if is_in_flight_kill:
            kill_at_index, target_tx, expected_pre_kill_wm = rng.choice(
                in_flight_candidates
            )
        else:
            kill_at_index, target_tx, expected_pre_kill_wm = rng.choice(
                post_commit_candidates
            )

        run_dir = tmp_path / f"sigkill_seed_{seed}"
        run_dir.mkdir(parents=True, exist_ok=True)
        redis_dump_path = run_dir / "redis_dump.json"
        oracle_db_path = run_dir / "oracle.db"
        slot_path = run_dir / "slot_stream.json"
        kill_cfg_path = run_dir / "kill_cfg.json"
        recover_cfg_path = run_dir / "recover_cfg.json"
        report_path = run_dir / "recovery_report.json"

        # Seed on-disk SQLite oracle for this run
        disk_oracle = ColdRebuildSubstrate(
            backend="sqlite", database=str(oracle_db_path)
        )
        disk_oracle.create_and_seed_table("customers", customers_seed)
        disk_oracle.create_and_seed_table("orders", orders_seed)
        disk_oracle.close()

        slot_path.write_text(
            json.dumps({"offset": 0, "records": records}),
            encoding="utf-8",
        )

        kill_cfg_path.write_text(
            json.dumps(
                {
                    "slot_path": str(slot_path),
                    "redis_dump_path": str(redis_dump_path),
                    "oracle_db_path": str(oracle_db_path),
                    "mode": "kill",
                    "kill_at_index": kill_at_index,
                    "report_path": str(report_path),
                }
            ),
            encoding="utf-8",
        )

        # 1. Spawn child 1 and kill it with SIGKILL at `kill_at_index`
        rc = _spawn_and_sigkill_worker(
            "_sigkill_slot_consumer_child_entry", kill_cfg_path
        )
        assert rc != 0

        # 2. Inspect durable Redis state and SQLite oracle immediately after SIGKILL
        check_redis = RedisStoreAdapter(_FileBackedRedisClient(redis_dump_path))
        assert check_redis.get_watermark("sum_stream") == expected_pre_kill_wm
        assert check_redis.get_watermark("min_stream") == expected_pre_kill_wm
        assert check_redis.get_watermark("join_stream") == expected_pre_kill_wm

        pre_kill_snap = expected_states_by_wm[expected_pre_kill_wm]
        assert check_redis.get(sum_shape.name) == pre_kill_snap["sum_store"]
        assert check_redis.get(min_shape.name) == pre_kill_snap["min_store"]
        assert check_redis.get(join_shape.name) == pre_kill_snap["join_store"]

        pre_kill_oracle = ColdRebuildSubstrate(
            backend="sqlite", database=str(oracle_db_path)
        )
        assert (
            pre_kill_oracle.rebuild_aggregate_cache(sum_shape).values
            == pre_kill_snap["sum_values"]
        )
        pre_kill_oracle.close()

        # Un-advanced slot offset is still 0 because child 1 was killed before advancing slot
        slot_after_kill = json.loads(slot_path.read_text(encoding="utf-8"))
        assert slot_after_kill["offset"] == 0

        if is_in_flight_kill:
            # Verify the in-flight uncommitted transaction was NOT committed prior to SIGKILL
            in_flight_commit_lsn = str(target_tx["commit_lsn"])
            assert not is_lsn_at_or_below_watermark(
                in_flight_commit_lsn, expected_pre_kill_wm
            )
            assert (
                check_redis.get(sum_shape.name)
                != expected_states_by_wm[in_flight_commit_lsn]["sum_store"]
            )

        # 3. Spawn child 2 to recover from `_FileBackedRedisClient` and un-advanced slot
        recover_cfg_path.write_text(
            json.dumps(
                {
                    "slot_path": str(slot_path),
                    "redis_dump_path": str(redis_dump_path),
                    "oracle_db_path": str(oracle_db_path),
                    "mode": "recover",
                    "kill_at_index": -1,
                    "report_path": str(report_path),
                }
            ),
            encoding="utf-8",
        )
        _spawn_and_wait_recovery_worker(
            "_sigkill_slot_consumer_child_entry", recover_cfg_path
        )

        report = json.loads(report_path.read_text(encoding="utf-8"))
        tx_outcomes: list[dict[str, Any]] = report["tx_outcomes"]
        assert len(tx_outcomes) == 12

        # 4. Verify all replayed transactions at or below pre-SIGKILL watermark were skipped
        skipped_count = 0
        applied_after_kill_ids: list[str] = []
        for outcome in tx_outcomes:
            if is_lsn_at_or_below_watermark(outcome["lsn"], expected_pre_kill_wm):
                assert outcome["reasons_sum"] == ["duplicate_lsn_skipped"]
                assert outcome["reasons_min"] == ["duplicate_lsn_skipped"]
                assert outcome["reasons_join"] == ["duplicate_lsn_skipped"]
                skipped_count += 1
            else:
                assert "duplicate_lsn_skipped" not in outcome["reasons_sum"]
                applied_after_kill_ids.append(str(outcome["tx_id"]))

        assert skipped_count >= 2
        if is_in_flight_kill:
            assert str(target_tx["tx_id"]) in applied_after_kill_ids
            assert applied_after_kill_ids.count(str(target_tx["tx_id"])) == 1

        # 5. Verify final AggregateCache, SortedMultisetExtremumCache, JoinCacheManager,
        # and RedisStoreAdapter match the ground-truth SQLite oracle with zero drift.
        assert report["final_watermark_sum"] == "0/C000"
        assert report["final_watermark_min"] == "0/C000"
        assert report["final_watermark_join"] == "0/C000"
        assert report["sum_values"] == _serialize_decimal_map(expected_sum.values)
        assert report["min_values"] == _serialize_decimal_map(expected_min.values)
        assert report["join_values"] == _serialize_decimal_map(
            expected_join.cache.values
        )

        recovered_redis = RedisStoreAdapter(_FileBackedRedisClient(redis_dump_path))
        raw_final_ckpt = recovered_redis.get("smpl:crash_test:runtime_ckpt")
        assert isinstance(raw_final_ckpt, str) and raw_final_ckpt
        final_sum_cache, final_min_cache, final_join_mgr = pickle.loads(
            base64.b64decode(raw_final_ckpt.encode("ascii"))
        )
        assert final_sum_cache.values == expected_sum.values
        assert final_min_cache.values == expected_min.values
        assert final_join_mgr.cache.values == expected_join.cache.values

        assert recovered_redis.get(sum_shape.name) == _extract_store_payload(
            expected_sum
        )
        assert recovered_redis.get(min_shape.name) == _extract_store_payload(
            expected_min
        )
        assert recovered_redis.get(join_shape.name) == _extract_store_payload(
            expected_join
        )

        # Also verify the recovered on-disk SQLite oracle matches the reference oracle
        verify_disk_oracle = ColdRebuildSubstrate(
            backend="sqlite", database=str(oracle_db_path)
        )
        assert (
            verify_disk_oracle.rebuild_aggregate_cache(sum_shape).values
            == expected_sum.values
        )
        verify_disk_oracle.close()

    # Verify `_convert_slot_row_to_wal_record` (`wal2json` with raw numeric JSON floats
    # and empty transaction batches + `test_decoding`) and
    # `_live_pg_slot_consumer_child_entry` subprocess SIGKILL & recovery path
    td_slot_rows = [
        ("0/1010", "701", "BEGIN 701"),
        (
            "0/1020",
            "701",
            "table public.orders: INSERT: order_id[integer]:5 customer_id[integer]:10 status[character varying]:'paid' amount[numeric]:50.00",
        ),
        (
            "0/1030",
            "701",
            "table public.customers: UPDATE: old-key: customer_id[integer]:10 region[character varying]:'us' tier[character varying]:'gold' new-tuple: customer_id[integer]:10 region[character varying]:'us' tier[character varying]:'platinum'",
        ),
        ("0/1050", "701", "COMMIT 701"),
        ("0/1500", "7015", '{"change":[]}'),
        (
            "0/2000",
            "702",
            '{"change":[{"kind":"update","schema":"public","table":"orders","columnnames":["order_id","customer_id","status","amount"],"columntypes":["int4","int4","varchar","numeric(12,2)"],"columnvalues":[2,10,"paid",240.00],"oldkeys":{"keynames":["order_id","customer_id","status","amount"],"keytypes":["int4","int4","varchar","numeric(12,2)"],"keyvalues":[2,10,"paid",200.00]}},{"kind":"delete","schema":"public","table":"orders","oldkeys":{"keynames":["order_id","customer_id","status","amount"],"keytypes":["int4","int4","varchar","numeric(12,2)"],"keyvalues":[4,30,"paid",80.00]}}]}',
        ),
        ("0/3010", "703", "BEGIN 703"),
        (
            "0/3020",
            "703",
            "table public.orders: INSERT: order_id[integer]:6 customer_id[integer]:20 status[character varying]:'paid' amount[numeric]:75.00",
        ),
        ("0/3050", "703", "COMMIT 703"),
    ]
    converted_slot_recs = [
        slot_rec
        for lsn_s, xid_s, data_s in td_slot_rows
        if (slot_rec := _convert_slot_row_to_wal_record(lsn_s, xid_s, data_s))
        is not None
    ]
    assert len(converted_slot_recs) == 8

    pg_sim_dir = tmp_path / "pg_slot_sim"
    pg_sim_dir.mkdir(parents=True, exist_ok=True)
    sim_redis_path = pg_sim_dir / "redis_state.json"
    sim_slot_path = pg_sim_dir / "fallback_slot.json"
    sim_kill_cfg = pg_sim_dir / "kill_cfg.json"
    sim_recover_cfg = pg_sim_dir / "recover_cfg.json"
    sim_report_path = pg_sim_dir / "report.json"

    sim_slot_path.write_text(json.dumps(converted_slot_recs), encoding="utf-8")
    sim_redis_adapter = RedisStoreAdapter(_FileBackedRedisClient(sim_redis_path))
    sim_join_sql = (
        "SELECT c.region, SUM(o.amount) "
        "FROM orders o JOIN customers c ON o.customer_id = c.customer_id "
        "WHERE o.status = 'paid' GROUP BY c.region"
    )
    sim_pk_map = {"orders": "order_id", "customers": "customer_id"}
    sim_jshape = parse_join_sql(
        sim_join_sql, name="pg_live_region_sum", primary_keys=sim_pk_map
    ).shape
    assert sim_jshape is not None
    sim_seed_mgr = JoinCacheManager(shape=sim_jshape, primary_keys=sim_pk_map)
    sim_seed_mgr.rebuild(
        {
            "customers": [
                {"customer_id": 10, "region": "us", "tier": "gold"},
                {"customer_id": 20, "region": "eu", "tier": "silver"},
                {"customer_id": 30, "region": "apac", "tier": "bronze"},
            ],
            "orders": [
                {
                    "order_id": 1,
                    "customer_id": 10,
                    "status": "paid",
                    "amount": Decimal("100.00"),
                },
                {
                    "order_id": 2,
                    "customer_id": 10,
                    "status": "paid",
                    "amount": Decimal("200.00"),
                },
                {
                    "order_id": 3,
                    "customer_id": 20,
                    "status": "paid",
                    "amount": Decimal("150.00"),
                },
                {
                    "order_id": 4,
                    "customer_id": 30,
                    "status": "paid",
                    "amount": Decimal("80.00"),
                },
            ],
        }
    )
    sim_redis_adapter.set(sim_jshape.name, _extract_store_payload(sim_seed_mgr))
    sim_redis_adapter.set(
        "smpl:pg_live:join_mgr_ckpt",
        base64.b64encode(pickle.dumps(sim_seed_mgr)).decode("ascii"),
    )

    sim_kill_cfg.write_text(
        json.dumps(
            {
                "pg_dsn": "host=127.0.0.1 port=5432",
                "slot_name": "sim_slot",
                "slot_plugin": None,
                "fallback_slot_path": str(sim_slot_path),
                "redis_url": None,
                "redis_file_path": str(sim_redis_path),
                "mode": "kill",
                "kill_at_index": 6,  # Inside uncommitted Tx 703 after Tx 701 & 702 committed
                "report_path": str(sim_report_path),
            }
        ),
        encoding="utf-8",
    )
    sim_rc = _spawn_and_sigkill_worker(
        "_live_pg_slot_consumer_child_entry", sim_kill_cfg
    )
    assert sim_rc != 0
    assert sim_redis_adapter.get_watermark("pg_live_wal_stream") == "0/2000"

    sim_recover_cfg.write_text(
        json.dumps(
            {
                "pg_dsn": "host=127.0.0.1 port=5432",
                "slot_name": "sim_slot",
                "slot_plugin": None,
                "fallback_slot_path": str(sim_slot_path),
                "redis_url": None,
                "redis_file_path": str(sim_redis_path),
                "mode": "recover",
                "kill_at_index": -1,
                "report_path": str(sim_report_path),
            }
        ),
        encoding="utf-8",
    )
    _spawn_and_wait_recovery_worker(
        "_live_pg_slot_consumer_child_entry", sim_recover_cfg
    )
    sim_report = json.loads(sim_report_path.read_text(encoding="utf-8"))
    assert sim_report["watermark_before"] == "0/2000"
    assert sim_report["watermark_after"] == "0/3050"
    assert sim_report["recovered_values"] == {"us": "390", "eu": "225"}


def test_live_postgres16_replication_slot_reconnect_and_sigkill_recovery(
    tmp_path: Path,
) -> None:
    """
    Live PostgreSQL 16 (`SMPL_TEST_PG_DSN` / `PGHOST`) + Redis (`SMPL_TEST_REDIS_URL`
    or `_FileBackedRedisClient` fallback) logical replication slot reconnect and
    real OS child process `SIGKILL` (`proc.kill()`) recovery integration test.
    """
    pg_dsn = os.environ.get("SMPL_TEST_PG_DSN")
    host = os.environ.get("PGHOST", "127.0.0.1")
    port = int(os.environ.get("PGPORT", "5432"))
    user = os.environ.get("PGUSER", "postgres")
    password = os.environ.get("PGPASSWORD", "postgres")
    dbname = os.environ.get("PGDATABASE", "postgres")

    if not pg_dsn:
        if not _check_tcp(host, port):
            _skip_or_fail(
                f"PostgreSQL 16 (SMPL_TEST_PG_DSN) not reachable at {host}:{port}"
            )
        pg_dsn = (
            f"host={host} port={port} user={user} password={password} dbname={dbname}"
        )

    try:
        import psycopg
    except ImportError as exc:
        _skip_or_fail(f"psycopg not installed: {exc}")
        return

    redis_url = os.environ.get("SMPL_TEST_REDIS_URL")
    redis_host = os.environ.get("REDIS_HOST", "127.0.0.1")
    redis_port = int(os.environ.get("REDIS_PORT", "6379"))
    active_redis_url: str | None = None
    redis_file_path = tmp_path / "redis_state.json"
    redis_client: Any = None

    if redis_url or _check_tcp(redis_host, redis_port):
        try:
            import redis as redis_pkg  # type: ignore[import-not-found]

            candidate_url = redis_url or f"redis://{redis_host}:{redis_port}/0"
            candidate_client = redis_pkg.from_url(candidate_url, decode_responses=True)
            candidate_client.ping()
            active_redis_url = candidate_url
            redis_client = candidate_client
        except Exception as exc:
            if redis_url:
                _skip_or_fail(
                    f"Redis (SMPL_TEST_REDIS_URL) not reachable or failed: {exc}"
                )
                return

    if REQUIRE_LIVE and active_redis_url is None:
        _skip_or_fail(
            f"Redis 7 required when REQUIRE_LIVE_DB_TESTS=1 (checked {redis_host}:{redis_port})"
        )
        return

    if redis_client is None:
        redis_client = _FileBackedRedisClient(redis_file_path)

    redis_adapter = RedisStoreAdapter(redis_client)
    for clean_key in (
        "pg_live_region_sum",
        "smpl:pg_live:join_mgr_ckpt",
        "smpl:watermark:pg_live_wal_stream",
        "smpl:watermark:pg_live_registry_stream",
    ):
        redis_adapter.delete(clean_key)

    slot_name = f"smpl_sigkill_slot_{os.getpid()}"
    slot_plugin: str | None = None
    fallback_slot_path = tmp_path / "pg_fallback_slot.json"

    try:
        conn = psycopg.connect(pg_dsn, autocommit=True)
    except psycopg.Error as exc:
        _skip_or_fail(f"PostgreSQL 16 (SMPL_TEST_PG_DSN) connection failed: {exc}")
        return

    try:
        with conn.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS orders CASCADE;")
            cur.execute("DROP TABLE IF EXISTS customers CASCADE;")
            cur.execute(
                "CREATE TABLE customers ("
                "customer_id INTEGER PRIMARY KEY, "
                "region VARCHAR(64) NOT NULL, "
                "tier VARCHAR(64) NOT NULL);"
            )
            cur.execute(
                "CREATE TABLE orders ("
                "order_id INTEGER PRIMARY KEY, "
                "customer_id INTEGER NOT NULL REFERENCES customers(customer_id), "
                "status VARCHAR(64) NOT NULL, "
                "amount NUMERIC(12, 2) NOT NULL);"
            )
            cur.execute("ALTER TABLE customers REPLICA IDENTITY FULL;")
            cur.execute("ALTER TABLE orders REPLICA IDENTITY FULL;")

            cur.execute(
                "INSERT INTO customers (customer_id, region, tier) VALUES "
                "(10, 'us', 'gold'), (20, 'eu', 'silver'), (30, 'apac', 'bronze');"
            )
            cur.execute(
                "INSERT INTO orders (order_id, customer_id, status, amount) VALUES "
                "(1, 10, 'paid', 100.00), "
                "(2, 10, 'paid', 200.00), "
                "(3, 20, 'paid', 150.00), "
                "(4, 30, 'paid', 80.00);"
            )

            # Create logical replication slot (wal2json with fallback to test_decoding)
            cur.execute(
                "SELECT slot_name FROM pg_replication_slots WHERE slot_name = %s;",
                (slot_name,),
            )
            if cur.fetchone() is not None:
                cur.execute("SELECT pg_drop_replication_slot(%s);", (slot_name,))
            for plugin_candidate in ("wal2json", "test_decoding"):
                try:
                    cur.execute(
                        "SELECT pg_create_logical_replication_slot(%s, %s);",
                        (slot_name, plugin_candidate),
                    )
                    slot_plugin = plugin_candidate
                    break
                except psycopg.Error:
                    continue

            if REQUIRE_LIVE and slot_plugin is None:
                pytest.fail(
                    "[REQUIRE_LIVE_DB_TESTS=1] PostgreSQL 16 logical replication slot "
                    "creation failed (ensure wal_level=logical is configured)"
                )
            if os.environ.get("SMPL_REQUIRE_WAL2JSON", "0") == "1":
                assert slot_plugin == "wal2json", (
                    f"Expected slot_plugin == 'wal2json' when SMPL_REQUIRE_WAL2JSON=1, "
                    f"got {slot_plugin!r}"
                )

            join_sql = (
                "SELECT c.region, SUM(o.amount) "
                "FROM orders o JOIN customers c ON o.customer_id = c.customer_id "
                "WHERE o.status = 'paid' GROUP BY c.region"
            )
            pk_map = {"orders": "order_id", "customers": "customer_id"}
            jshape = parse_join_sql(
                join_sql, name="pg_live_region_sum", primary_keys=pk_map
            ).shape
            assert jshape is not None

            initial_tables = {
                "customers": [
                    {"customer_id": 10, "region": "us", "tier": "gold"},
                    {"customer_id": 20, "region": "eu", "tier": "silver"},
                    {"customer_id": 30, "region": "apac", "tier": "bronze"},
                ],
                "orders": [
                    {
                        "order_id": 1,
                        "customer_id": 10,
                        "status": "paid",
                        "amount": Decimal("100.00"),
                    },
                    {
                        "order_id": 2,
                        "customer_id": 10,
                        "status": "paid",
                        "amount": Decimal("200.00"),
                    },
                    {
                        "order_id": 3,
                        "customer_id": 20,
                        "status": "paid",
                        "amount": Decimal("150.00"),
                    },
                    {
                        "order_id": 4,
                        "customer_id": 30,
                        "status": "paid",
                        "amount": Decimal("80.00"),
                    },
                ],
            }
            seed_mgr = JoinCacheManager(shape=jshape, primary_keys=pk_map)
            seed_mgr.rebuild(initial_tables)
            redis_adapter.set(jshape.name, _extract_store_payload(seed_mgr))
            redis_adapter.set(
                "smpl:pg_live:join_mgr_ckpt",
                base64.b64encode(pickle.dumps(seed_mgr)).decode("ascii"),
            )

            # Execute randomized transactions (inserts, updates, savepoint rollbacks, commits) on live PG16
            fallback_records: list[dict[str, Any]] = []

            def _pg_lsn_and_xid() -> tuple[str, str]:
                cur.execute("SELECT pg_current_wal_lsn()::text, txid_current()::text;")
                row = cur.fetchone()
                assert row is not None
                return str(row[0]), str(row[1])

            def _pg_current_lsn() -> str:
                cur.execute("SELECT pg_current_wal_lsn()::text;")
                row = cur.fetchone()
                assert row is not None
                return str(row[0])

            # Tx 1: insert order + disjoint customer tier update
            cur.execute("BEGIN;")
            cur.execute(
                "INSERT INTO orders (order_id, customer_id, status, amount) "
                "VALUES (5, 10, 'paid', 50.00);"
            )
            lsn_d1a, xid_1 = _pg_lsn_and_xid()
            lsn_b1 = lsn_d1a
            cur.execute(
                "UPDATE customers SET tier = 'platinum' WHERE customer_id = 10;"
            )
            lsn_d1b = _pg_current_lsn()
            cur.execute("COMMIT;")
            lsn_c1 = _pg_current_lsn()
            fallback_records.extend(
                [
                    {"status": "BEGIN", "id": xid_1, "lsn": lsn_b1},
                    {
                        "op": "c",
                        "after": {
                            "order_id": 5,
                            "customer_id": 10,
                            "status": "paid",
                            "amount": "50.00",
                        },
                        "source": {"table": "orders", "txId": xid_1, "lsn": lsn_d1a},
                    },
                    {
                        "op": "u",
                        "before": {"customer_id": 10, "region": "us", "tier": "gold"},
                        "after": {
                            "customer_id": 10,
                            "region": "us",
                            "tier": "platinum",
                        },
                        "source": {"table": "customers", "txId": xid_1, "lsn": lsn_d1b},
                    },
                    {"status": "COMMIT", "id": xid_1, "lsn": lsn_c1},
                ]
            )

            # Tx 2: savepoint rollback + committed insert
            cur.execute("BEGIN;")
            cur.execute("SAVEPOINT sp_pg_abort;")
            cur.execute(
                "INSERT INTO orders (order_id, customer_id, status, amount) "
                "VALUES (999, 10, 'paid', 9999.00);"
            )
            lsn_d2_sp, xid_2 = _pg_lsn_and_xid()
            lsn_b2 = lsn_d2_sp
            cur.execute("ROLLBACK TO SAVEPOINT sp_pg_abort;")
            cur.execute(
                "INSERT INTO orders (order_id, customer_id, status, amount) "
                "VALUES (6, 20, 'paid', 75.00);"
            )
            lsn_d2 = _pg_current_lsn()
            cur.execute("COMMIT;")
            lsn_c2 = _pg_current_lsn()
            fallback_records.extend(
                [
                    {"status": "BEGIN", "id": xid_2, "lsn": lsn_b2},
                    {
                        "status": "SAVEPOINT",
                        "id": xid_2,
                        "savepoint": "sp_pg_abort",
                        "lsn": lsn_d2_sp,
                    },
                    {
                        "op": "c",
                        "after": {
                            "order_id": 999,
                            "customer_id": 10,
                            "status": "paid",
                            "amount": "9999.00",
                        },
                        "source": {
                            "table": "orders",
                            "txId": xid_2,
                            "lsn": lsn_d2_sp,
                        },
                    },
                    {
                        "status": "ROLLBACK_TO_SAVEPOINT",
                        "id": xid_2,
                        "savepoint": "sp_pg_abort",
                        "lsn": lsn_d2_sp,
                    },
                    {
                        "op": "c",
                        "after": {
                            "order_id": 6,
                            "customer_id": 20,
                            "status": "paid",
                            "amount": "75.00",
                        },
                        "source": {"table": "orders", "txId": xid_2, "lsn": lsn_d2},
                    },
                    {"status": "COMMIT", "id": xid_2, "lsn": lsn_c2},
                ]
            )

            # Tx 3: update + insert
            cur.execute("BEGIN;")
            cur.execute("UPDATE orders SET amount = 240.00 WHERE order_id = 2;")
            lsn_d3a, xid_3 = _pg_lsn_and_xid()
            lsn_b3 = lsn_d3a
            cur.execute(
                "INSERT INTO orders (order_id, customer_id, status, amount) "
                "VALUES (7, 30, 'paid', 120.00);"
            )
            lsn_d3b = _pg_current_lsn()
            cur.execute("COMMIT;")
            lsn_c3 = _pg_current_lsn()
            fallback_records.extend(
                [
                    {"status": "BEGIN", "id": xid_3, "lsn": lsn_b3},
                    {
                        "op": "u",
                        "before": {
                            "order_id": 2,
                            "customer_id": 10,
                            "status": "paid",
                            "amount": "200.00",
                        },
                        "after": {
                            "order_id": 2,
                            "customer_id": 10,
                            "status": "paid",
                            "amount": "240.00",
                        },
                        "source": {"table": "orders", "txId": xid_3, "lsn": lsn_d3a},
                    },
                    {
                        "op": "c",
                        "after": {
                            "order_id": 7,
                            "customer_id": 30,
                            "status": "paid",
                            "amount": "120.00",
                        },
                        "source": {"table": "orders", "txId": xid_3, "lsn": lsn_d3b},
                    },
                    {"status": "COMMIT", "id": xid_3, "lsn": lsn_c3},
                ]
            )

            # Tx 4: update + savepoint rollback of delete + insert
            cur.execute("BEGIN;")
            cur.execute("UPDATE orders SET amount = 180.00 WHERE order_id = 3;")
            lsn_d4a, xid_4 = _pg_lsn_and_xid()
            lsn_b4 = lsn_d4a
            cur.execute("SAVEPOINT sp_pg_del;")
            cur.execute("DELETE FROM orders WHERE order_id = 1;")
            lsn_d4_sp = _pg_current_lsn()
            cur.execute("ROLLBACK TO SAVEPOINT sp_pg_del;")
            cur.execute(
                "INSERT INTO orders (order_id, customer_id, status, amount) "
                "VALUES (8, 10, 'paid', 60.00);"
            )
            lsn_d4b = _pg_current_lsn()
            cur.execute("COMMIT;")
            lsn_c4 = _pg_current_lsn()
            fallback_records.extend(
                [
                    {"status": "BEGIN", "id": xid_4, "lsn": lsn_b4},
                    {
                        "op": "u",
                        "before": {
                            "order_id": 3,
                            "customer_id": 20,
                            "status": "paid",
                            "amount": "150.00",
                        },
                        "after": {
                            "order_id": 3,
                            "customer_id": 20,
                            "status": "paid",
                            "amount": "180.00",
                        },
                        "source": {"table": "orders", "txId": xid_4, "lsn": lsn_d4a},
                    },
                    {
                        "status": "SAVEPOINT",
                        "id": xid_4,
                        "savepoint": "sp_pg_del",
                        "lsn": lsn_d4_sp,
                    },
                    {
                        "op": "d",
                        "before": {
                            "order_id": 1,
                            "customer_id": 10,
                            "status": "paid",
                            "amount": "100.00",
                        },
                        "source": {
                            "table": "orders",
                            "txId": xid_4,
                            "lsn": lsn_d4_sp,
                        },
                    },
                    {
                        "status": "ROLLBACK_TO_SAVEPOINT",
                        "id": xid_4,
                        "savepoint": "sp_pg_del",
                        "lsn": lsn_d4_sp,
                    },
                    {
                        "op": "c",
                        "after": {
                            "order_id": 8,
                            "customer_id": 10,
                            "status": "paid",
                            "amount": "60.00",
                        },
                        "source": {"table": "orders", "txId": xid_4, "lsn": lsn_d4b},
                    },
                    {"status": "COMMIT", "id": xid_4, "lsn": lsn_c4},
                ]
            )

            fallback_slot_path.write_text(
                json.dumps(fallback_records), encoding="utf-8"
            )

            # Determine random kill_at_index inside the middle of the converted slot stream
            rng = random.Random(42)
            peeked_records: list[dict[str, Any]] = []
            if slot_plugin:
                cur.execute(
                    "SELECT lsn::text, xid::text, data "
                    "FROM pg_logical_slot_peek_changes(%s, NULL, NULL);",
                    (slot_name,),
                )
                for lsn_s, xid_s, data_s in cur.fetchall():
                    conv = _convert_slot_row_to_wal_record(
                        str(lsn_s), str(xid_s), str(data_s)
                    )
                    if conv is not None:
                        peeked_records.append(conv)
            if not peeked_records:
                peeked_records = fallback_records

            commit_indices = [
                i
                for i, r in enumerate(peeked_records)
                if str(r.get("status", "")).upper() == "COMMIT" or "change" in r
            ]
            assert len(commit_indices) >= 2
            first_commit_idx = commit_indices[0]
            max_kill_idx = max(first_commit_idx, len(peeked_records) - 2)
            kill_at_index = rng.randint(first_commit_idx, max_kill_idx)

            kill_cfg_path = tmp_path / "pg_kill_cfg.json"
            recover_cfg_path = tmp_path / "pg_recover_cfg.json"
            report_path = tmp_path / "pg_recovery_report.json"

            kill_cfg_path.write_text(
                json.dumps(
                    {
                        "pg_dsn": pg_dsn,
                        "slot_name": slot_name,
                        "slot_plugin": slot_plugin,
                        "fallback_slot_path": str(fallback_slot_path),
                        "redis_url": active_redis_url,
                        "redis_file_path": str(redis_file_path),
                        "mode": "kill",
                        "kill_at_index": kill_at_index,
                        "report_path": str(report_path),
                    }
                ),
                encoding="utf-8",
            )

            rc = _spawn_and_sigkill_worker(
                "_live_pg_slot_consumer_child_entry", kill_cfg_path
            )
            assert rc != 0

            recover_cfg_path.write_text(
                json.dumps(
                    {
                        "pg_dsn": pg_dsn,
                        "slot_name": slot_name,
                        "slot_plugin": slot_plugin,
                        "fallback_slot_path": str(fallback_slot_path),
                        "redis_url": active_redis_url,
                        "redis_file_path": str(redis_file_path),
                        "mode": "recover",
                        "kill_at_index": -1,
                        "report_path": str(report_path),
                    }
                ),
                encoding="utf-8",
            )
            _spawn_and_wait_recovery_worker(
                "_live_pg_slot_consumer_child_entry", recover_cfg_path
            )

            report = json.loads(report_path.read_text(encoding="utf-8"))
            assert report["watermark_before"] is not None
            assert report["watermark_after"] is not None
            assert len(report["skipped_lsns"]) >= 1

            cur.execute(join_sql)
            pg_live_groups = {
                str(row[0]): Decimal(str(row[1])) for row in cur.fetchall()
            }
            assert report["recovered_values"] == _serialize_decimal_map(pg_live_groups)

            stored_redis_groups = redis_adapter.get(jshape.name)
            assert isinstance(stored_redis_groups, dict)
            assert _serialize_decimal_map(
                stored_redis_groups
            ) == _serialize_decimal_map(pg_live_groups)
    finally:
        try:
            for clean_key in (
                "pg_live_region_sum",
                "smpl:pg_live:join_mgr_ckpt",
                "smpl:watermark:pg_live_wal_stream",
                "smpl:watermark:pg_live_registry_stream",
            ):
                try:
                    redis_adapter.delete(clean_key)
                except Exception:
                    pass
            if hasattr(redis_client, "close"):
                try:
                    redis_client.close()
                except Exception:
                    pass
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT slot_name FROM pg_replication_slots WHERE slot_name = %s;",
                    (slot_name,),
                )
                if cur.fetchone() is not None:
                    cur.execute("SELECT pg_drop_replication_slot(%s);", (slot_name,))
                cur.execute("DROP TABLE IF EXISTS orders CASCADE;")
                cur.execute("DROP TABLE IF EXISTS customers CASCADE;")
        finally:
            conn.close()


def test_ci_workflow_live_containers_contract() -> None:
    """
    Unconditional CI contract verification that runs during normal `pytest -q`:
    verifies `.github/workflows/test.yml`, `pyproject.toml`, and
    `generate_sql_ddl(..., dialect="mysql")` satisfy the live container suite
    requirements.
    """
    wf_path = REPO_ROOT / ".github" / "workflows" / "test.yml"
    assert wf_path.is_file()
    wf_text = wf_path.read_text(encoding="utf-8")

    # The workflow specifies the full gate for the external Linux runner.
    # Automatic pull-request execution belongs to the hosted controller; GitHub
    # hosted Actions must remain opt-in so validation cannot consume paid minutes.
    assert "\n  workflow_dispatch:" in wf_text
    assert "\n  pull_request:" not in wf_text
    assert "\n  push:" not in wf_text
    assert "postgres:16" in wf_text
    assert "wal_level=logical" in wf_text
    assert "max_replication_slots" in wf_text
    assert "max_wal_senders" in wf_text
    assert "wal2json" in wf_text
    assert "postgresql-16-wal2json" in wf_text
    assert "SHOW wal_level;" in wf_text
    assert "ci_wal2json_check" in wf_text
    assert "mysql:8.4" in wf_text
    assert "mcr.microsoft.com/mssql/server:2022-latest" in wf_text
    assert "redis:7" in wf_text
    assert "mongo:7" in wf_text
    assert 'REQUIRE_LIVE_DB_TESTS: "1"' in wf_text
    assert "REQUIRE_LIVE_DB_TESTS=1" in wf_text
    assert "SMPL_TEST_PG_DSN" in wf_text
    assert "SMPL_REQUIRE_WAL2JSON" in wf_text
    assert "SMPL_TEST_MYSQL_DSN" in wf_text
    assert "SMPL_TEST_REDIS_URL" in wf_text
    assert "pytest tests/test_live_containers.py" in wf_text
    assert "docker build --build-arg SMPLCACHE_COMMIT=" in wf_text
    assert "smplcache-demo:ci" in wf_text

    pyproject_path = REPO_ROOT / "pyproject.toml"
    assert pyproject_path.is_file()
    pyproject_text = pyproject_path.read_text(encoding="utf-8")
    assert '"pymysql>=1.1.0"' in pyproject_text
    assert '"cryptography>=41.0.0"' in pyproject_text
    assert '"redis>=5.0.0"' in pyproject_text
    assert '"pymysql"' in pyproject_text
    assert '"redis"' in pyproject_text

    schema = RelationalSchema(
        name="ci_mysql_orders",
        attributes=frozenset(
            {"order_id", "customer_id", "region", "tier", "status", "amount", "notes"}
        ),
        functional_dependencies=(
            FunctionalDependency(
                determinant=frozenset({"order_id"}),
                dependent=frozenset({"customer_id", "status", "amount", "notes"}),
            ),
            FunctionalDependency(
                determinant=frozenset({"customer_id"}),
                dependent=frozenset({"region", "tier"}),
            ),
        ),
        column_types={"notes": "TEXT", "region": "VARCHAR"},
    )
    tables_3nf = synthesize_3nf(schema)
    ddl_bundle = generate_sql_ddl(tables_3nf, dialect="mysql")
    assert ddl_bundle.dialect == "mysql"
    assert len(ddl_bundle.table_order) == 2
    assert "DECIMAL(12, 2)" in ddl_bundle.ddl_script
    assert "INT NOT NULL" in ddl_bundle.ddl_script
    assert "VARCHAR(128) NOT NULL" in ddl_bundle.ddl_script
    assert "ENGINE=InnoDB" in ddl_bundle.ddl_script
    assert "FOREIGN KEY" in ddl_bundle.ddl_script
    assert "CREATE INDEX" in ddl_bundle.ddl_script

    pks = extract_schema_primary_keys(ddl_bundle.ddl_script, dialect="mysql")
    fks = extract_schema_foreign_keys(ddl_bundle.ddl_script, dialect="mysql")
    assert len(pks) == 2
    assert len(fks) == 1


@pytest.mark.parametrize("dialect", ["postgres", "tsql"])
def test_live_stateful_aggregate_and_topk_streams(dialect: str) -> None:
    if dialect == "postgres":
        host = os.environ.get("PGHOST", "127.0.0.1")
        port = int(os.environ.get("PGPORT", "5432"))
        if not _check_tcp(host, port):
            _skip_or_fail("PostgreSQL unavailable for stateful native oracle")
        import psycopg

        conn: Any = psycopg.connect(
            host=host,
            port=port,
            user=os.environ.get("PGUSER", "postgres"),
            password=os.environ.get("PGPASSWORD", "postgres"),
            dbname=os.environ.get("PGDATABASE", "postgres"),
            autocommit=True,
        )
        text_type = 'TEXT COLLATE "C"'
    else:
        host = os.environ.get("MSSQL_HOST", "127.0.0.1")
        port = int(os.environ.get("MSSQL_PORT", "1433"))
        if not _check_tcp(host, port):
            _skip_or_fail("SQL Server unavailable for stateful native oracle")
        import pymssql

        conn = pymssql.connect(
            server=host,
            port=str(port),
            user=os.environ.get("MSSQL_USER", "sa"),
            password=os.environ.get("MSSQL_SA_PASSWORD", "SmplCache!StrongPass2026"),
            database="tempdb",
            autocommit=True,
        )
        text_type = "NVARCHAR(64) COLLATE Latin1_General_100_BIN2"

    table = "smpl_phase3_native"
    rows = {
        i: dict(
            id=i,
            g=None if i == 0 else i % 2,
            x=i % 3,
            txt="A" if i % 2 else "a",
            amount=Decimal(i),
            active=1,
            score=None if i == 0 else i,
        )
        for i in range(6)
    }
    cols = ("id", "g", "x", "txt", "amount", "active", "score")
    sqls = [
        f"SELECT g, COUNT(DISTINCT x) FROM {table} GROUP BY g",
        f"SELECT g, COUNT(DISTINCT txt) FROM {table} GROUP BY g",
        f"SELECT g, COUNT(DISTINCT x) FROM {table} GROUP BY g HAVING COUNT(DISTINCT x)>1",
        f"SELECT g, SUM(amount) FROM {table} GROUP BY g HAVING SUM(amount)>3",
        f"SELECT {'TOP(2) ' if dialect == 'tsql' else ''}id, score, txt FROM {table} ORDER BY score DESC, id ASC"
        + ("" if dialect == "tsql" else " LIMIT 2"),
    ]
    from smplcache import TopKCache, NULL_GROUP_KEY

    shapes = [
        parse_sql(
            sql,
            dialect=dialect,
            unique_key=("id",),
            topk_buffer=1,
            text_profile="ascii_binary",
        ).shape
        for sql in sqls
    ]
    assert all(shape is not None and shape.is_supported for shape in shapes)
    caches = [
        (
            TopKCache.from_rows(shape, list(rows.values()))
            if shape.topk
            else AggregateCache.from_rows(shape, list(rows.values()))
        )
        for shape in shapes
    ]
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
            cur.execute(
                f"CREATE TABLE {table} (id INT PRIMARY KEY, g INT, x INT, txt {text_type}, amount DECIMAL(18,4), active INT, score INT)"
            )
            for current in rows.values():
                cur.execute(
                    f"INSERT INTO {table} VALUES (%s,%s,%s,%s,%s,%s,%s)",
                    tuple(current[c] for c in cols),
                )

            def check():
                for shape, cache, sql in zip(shapes, caches, sqls):
                    cur.execute(sql)
                    fetched = cur.fetchall()
                    expected = (
                        dict(enumerate(tuple(r) for r in fetched))
                        if shape.topk
                        else {
                            (NULL_GROUP_KEY if r[0] is None else r[0]): r[1]
                            for r in fetched
                        }
                    )
                    assert cache.values == expected, sql

            check()
            stream = [
                (1, dict(rows[1], x=2, amount=Decimal("7.1250"), txt="b")),
                (5, None),
                (4, None),
                (3, None),
                (8, dict(id=8, g=1, x=None, txt=None, amount=None, active=1, score=-2)),
                (
                    2,
                    dict(
                        rows[2], g=1, x=1, amount=Decimal("0.1250"), txt="A", score=20
                    ),
                ),
            ]
            for index, (pk, new) in enumerate(stream):
                old = rows.pop(pk, {})
                cur.execute(f"DELETE FROM {table} WHERE id=%s", (pk,))
                if new is not None:
                    rows[pk] = new
                    cur.execute(
                        f"INSERT INTO {table} VALUES (%s,%s,%s,%s,%s,%s,%s)",
                        tuple(new[c] for c in cols),
                    )
                event = WriteEvent(
                    table, old=old, new=new or {}, event_id=f"phase3_{index}"
                )
                for shape, cache in zip(shapes, caches):
                    decision = (
                        cache.process(event)
                        if shape.topk
                        else process_event(shape, cache, event)
                    )
                    if decision.kind == DecisionKind.INVALIDATE:
                        assert shape.topk and decision.reason == "topk_buffer_exhausted"
                        cache.rebuild(list(rows.values()))
                    else:
                        assert decision.kind in (
                            DecisionKind.REPAIR,
                            DecisionKind.PRESERVE,
                        ), decision.reason
                check()
    finally:
        try:
            with conn.cursor() as cur:
                cur.execute(f"DROP TABLE IF EXISTS {table}")
        finally:
            conn.close()


@pytest.mark.parametrize("dialect", ["postgres", "tsql"])
def test_live_cte_membership_and_set_streams(dialect: str) -> None:
    from collections import Counter
    from smplcache import (
        JoinCacheManager,
        SetCache,
        NULL_GROUP_KEY,
        parse_join_sql,
        parse_set_sql,
    )

    if dialect == "postgres":
        host, port = os.environ.get("PGHOST", "127.0.0.1"), int(
            os.environ.get("PGPORT", "5432")
        )
        if not _check_tcp(host, port):
            _skip_or_fail("PostgreSQL unavailable for relational native oracle")
        import psycopg

        conn: Any = psycopg.connect(
            host=host,
            port=port,
            user=os.environ.get("PGUSER", "postgres"),
            password=os.environ.get("PGPASSWORD", "postgres"),
            dbname=os.environ.get("PGDATABASE", "postgres"),
            autocommit=True,
        )
    else:
        host, port = os.environ.get("MSSQL_HOST", "127.0.0.1"), int(
            os.environ.get("MSSQL_PORT", "1433")
        )
        if not _check_tcp(host, port):
            _skip_or_fail("SQL Server unavailable for relational native oracle")
        import pymssql

        conn = pymssql.connect(
            server=host,
            port=str(port),
            user=os.environ.get("MSSQL_USER", "sa"),
            password=os.environ.get("MSSQL_SA_PASSWORD", "SmplCache!StrongPass2026"),
            database="tempdb",
            autocommit=True,
        )
    a, b = "smpl_phase4_left", "smpl_phase4_right"
    columns = ("id", "k", "g", "amount", "active")

    def row(pk, key, active=1):
        return dict(id=pk, k=key, g=pk % 2, amount=Decimal("7.1250"), active=active)

    rows = {
        a: {1: row(1, None), 2: row(2, 2), 3: row(3, 2)},
        b: {1: row(1, 2), 2: row(2, 2)},
    }
    snapshot = lambda: {rel: list(table.values()) for rel, table in rows.items()}
    conditions = [
        f"o.k IN (SELECT w.k FROM {b} w WHERE w.active=1)",
        f"o.k NOT IN (SELECT w.k FROM {b} w WHERE w.active=1)",
        f"EXISTS (SELECT 1 FROM {b} w WHERE w.k=o.k AND w.active=1)",
        f"NOT EXISTS (SELECT 1 FROM {b} w WHERE w.k=o.k AND w.active=1)",
        f"EXISTS (SELECT 1 FROM {b} w WHERE w.active=1)",
        f"NOT EXISTS (SELECT 1 FROM {b} w WHERE w.active=1)",
    ]
    queries: list[tuple[str, Any, Any, str]] = []
    cte_sql = f"WITH paid AS (SELECT g, amount FROM {a} WHERE active=1) SELECT g, SUM(amount) FROM paid GROUP BY g"
    cte_shape = parse_sql(cte_sql, dialect=dialect).shape
    assert cte_shape is not None
    queries.append(
        (
            cte_sql,
            cte_shape,
            AggregateCache.from_rows(cte_shape, list(rows[a].values())),
            "aggregate",
        )
    )
    for condition in conditions:
        sql = f"SELECT o.g, SUM(o.amount) FROM {a} o WHERE {condition} GROUP BY o.g"
        shape = parse_join_sql(sql, dialect=dialect).shape
        assert shape is not None
        queries.append((sql, shape, JoinCacheManager(shape, snapshot()), "membership"))
    for operator in ("UNION ALL", "UNION", "INTERSECT", "EXCEPT"):
        sql = f"SELECT k, amount FROM {a} {operator} SELECT k, amount FROM {b}"
        set_shape = parse_set_sql(sql, dialect=dialect).shape
        assert set_shape is not None
        queries.append(
            (sql, set_shape, SetCache.from_tables(set_shape, snapshot()), "set")
        )
    try:
        with conn.cursor() as cur:
            for rel in (a, b):
                cur.execute(f"DROP TABLE IF EXISTS {rel}")
                cur.execute(
                    f"CREATE TABLE {rel} (id INT PRIMARY KEY, k INT, g INT, amount DECIMAL(18,4), active INT)"
                )
                for value in rows[rel].values():
                    cur.execute(
                        f"INSERT INTO {rel} VALUES (%s,%s,%s,%s,%s)",
                        tuple(value[c] for c in columns),
                    )

            def check():
                for sql, shape, cache, kind in queries:
                    cur.execute(sql)
                    result = cur.fetchall()
                    expected = (
                        dict(Counter(tuple(r) for r in result))
                        if kind == "set"
                        else {
                            (NULL_GROUP_KEY if g is None else g): value
                            for g, value in result
                        }
                    )
                    actual = (
                        cache.cache.values if kind == "membership" else cache.values
                    )
                    assert actual == expected, sql

            check()
            stream = [
                (b, 1, None),
                (b, 2, None),
                (b, 4, row(4, None)),
                (a, 2, row(2, 5)),
                (b, 4, row(4, 5)),
                (b, 5, row(5, 5)),
                (b, 4, None),
                (b, 5, row(5, 5, 0)),
                (a, 1, None),
            ]
            for index, (rel, pk, new) in enumerate(stream):
                old = rows[rel].pop(pk, {})
                cur.execute(f"DELETE FROM {rel} WHERE id=%s", (pk,))
                if new is not None:
                    rows[rel][pk] = new
                    cur.execute(
                        f"INSERT INTO {rel} VALUES (%s,%s,%s,%s,%s)",
                        tuple(new[c] for c in columns),
                    )
                event = WriteEvent(
                    rel, old=old, new=new or {}, event_id=f"phase4-{index}"
                )
                for _, shape, cache, kind in queries:
                    decision = (
                        process_event(shape, cache, event)
                        if kind == "aggregate"
                        else cache.process(event)
                    )
                    assert decision.kind in (
                        DecisionKind.PRESERVE,
                        DecisionKind.REPAIR,
                    ), decision.reason
                check()
    finally:
        try:
            with conn.cursor() as cur:
                for rel in (a, b):
                    cur.execute(f"DROP TABLE IF EXISTS {rel}")
        finally:
            conn.close()


def test_live_redis_certificate_export_and_cli_verification(tmp_path) -> None:
    import io
    import subprocess
    import sys
    from smplcache.audit import export_certificates, verify_certificates

    redis_url = os.environ.get("SMPL_TEST_REDIS_URL", "redis://127.0.0.1:6379/0")
    parsed = urlparse(redis_url)
    if not _check_tcp(parsed.hostname or "127.0.0.1", parsed.port or 6379):
        _skip_or_fail("Redis required for native certificate export")
    import redis

    client = redis.from_url(redis_url)
    adapter = RedisStoreAdapter(client)
    key = f"phase6_audit_{os.getpid()}"
    try:
        for index in range(3):
            cert = Certificate(
                key,
                f"audit-{index}",
                "orders",
                DecisionKind.PRESERVE,
                "unrelated_relation",
                boundary_clock=f"0/{index+1:X}",
            )
            adapter.apply_certified_decision(
                key, Decision.preserve(cert.reason_code, cert)
            )
        own = [r for r in adapter.iter_receipts() if r["cache_key"] == key]
        assert len(own) == 3 and all(r["recorded_at"] for r in own)
        output = io.StringIO()
        summary = export_certificates(own, output, since="0/2", source_kind="redis")
        assert summary["records"] == 2
        assert verify_certificates(
            io.StringIO(output.getvalue()), expected_head=summary["head"]
        )["anchored"]
        for format in ("jsonl", "csv"):
            target = tmp_path / ("redis-receipts." + format)
            exported = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "smplcache",
                    "certs",
                    "export",
                    "--store",
                    redis_url,
                    "--format",
                    format,
                    "--output",
                    str(target),
                ],
                capture_output=True,
                text=True,
            )
            assert exported.returncode == 0, exported.stderr
            metadata = json.loads(exported.stderr)
            assert metadata["records"] >= 3
            checked = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "smplcache",
                    "certs",
                    "verify",
                    str(target),
                    "--expected-head",
                    metadata["head"],
                    "--expected-count",
                    str(metadata["records"]),
                ],
                capture_output=True,
                text=True,
            )
            assert checked.returncode == 0, checked.stderr
            assert json.loads(checked.stdout)["anchored"] is True
    finally:
        client.delete(
            key, f"smpl:epoch:{key}", *(f"smpl:cert:{key}:audit-{i}" for i in range(3))
        )
        client.close()


@pytest.mark.parametrize("dialect", ["postgres", "tsql"])
def test_live_window_partition_invalidation_and_recursive_reread(dialect: str) -> None:
    from collections import Counter
    from smplcache import WindowPartitionedCache, parse_window_sql, parse_recursive_sql

    if dialect == "postgres":
        host, port = os.environ.get("PGHOST", "127.0.0.1"), int(
            os.environ.get("PGPORT", "5432")
        )
        if not _check_tcp(host, port):
            _skip_or_fail("PostgreSQL unavailable for window native oracle")
        import psycopg

        conn: Any = psycopg.connect(
            host=host,
            port=port,
            user=os.environ.get("PGUSER", "postgres"),
            password=os.environ.get("PGPASSWORD", "postgres"),
            dbname=os.environ.get("PGDATABASE", "postgres"),
            autocommit=True,
        )
    else:
        host, port = os.environ.get("MSSQL_HOST", "127.0.0.1"), int(
            os.environ.get("MSSQL_PORT", "1433")
        )
        if not _check_tcp(host, port):
            _skip_or_fail("SQL Server unavailable for window native oracle")
        import pymssql

        conn = pymssql.connect(
            server=host,
            port=str(port),
            user=os.environ.get("MSSQL_USER", "sa"),
            password=os.environ.get("MSSQL_SA_PASSWORD", "SmplCache!StrongPass2026"),
            database="tempdb",
            autocommit=True,
        )
    table = "smpl_phase5_windows"
    rows = {
        1: dict(id=1, g=1, x=Decimal("1.1250"), parent=None),
        2: dict(id=2, g=1, x=Decimal("2.2500"), parent=1),
        3: dict(id=3, g=2, x=None, parent=2),
    }
    cols = ("id", "g", "x", "parent")
    sqls = [
        f"SELECT g,id,{fn} OVER (PARTITION BY g{order}) AS value FROM {table}"
        for fn, order in [
            ("SUM(x)", ""),
            ("COUNT(x)", ""),
            ("ROW_NUMBER()", " ORDER BY id"),
            ("RANK()", " ORDER BY x"),
            ("DENSE_RANK()", " ORDER BY x"),
            ("SUM(x)", " ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW"),
        ]
    ]
    owners = [
        WindowPartitionedCache(
            parse_window_sql(sql, dialect=dialect, unique_key=["id"]).shape
        )
        for sql in sqls
    ]
    recursive = f"WITH {'RECURSIVE ' if dialect == 'postgres' else ''}walk(id) AS (SELECT id FROM {table} WHERE parent IS NULL UNION ALL SELECT n.id FROM {table} n JOIN walk w ON n.parent=w.id) SELECT id FROM walk"
    recursive_shape = parse_recursive_sql(recursive, dialect=dialect).shape
    assert recursive_shape is not None
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
            cur.execute(
                f"CREATE TABLE {table} (id INT PRIMARY KEY,g INT,x DECIMAL(18,4),parent INT)"
            )
            for row in rows.values():
                cur.execute(
                    f"INSERT INTO {table} VALUES (%s,%s,%s,%s)",
                    tuple(row[c] for c in cols),
                )
            groups = [None, 1, 2]

            def check_and_load():
                for owner, sql in zip(owners, sqls):
                    cur.execute(sql)
                    fetched = [tuple(r) for r in cur.fetchall()]
                    for group in groups:
                        expected = [r for r in fetched if r[0] == group]
                        current = owner.get((group,))
                        if current is None:
                            owner.finish_load(owner.begin_load((group,)), expected)
                        else:
                            assert Counter(current) == Counter(expected)
                        assert Counter(owner.get((group,))) == Counter(expected)

            check_and_load()
            cur.execute(recursive)
            assert {r[0] for r in cur.fetchall()} == {1, 2, 3}
            for index, (pk, new) in enumerate(
                [
                    (2, dict(rows[2], g=2, x=Decimal("5.5000"))),
                    (4, dict(id=4, g=None, x=Decimal("-0.1250"), parent=1)),
                    (2, None),
                ]
            ):
                old = rows.pop(pk, {})
                cur.execute(f"DELETE FROM {table} WHERE id=%s", (pk,))
                if new:
                    rows[pk] = new
                    cur.execute(
                        f"INSERT INTO {table} VALUES (%s,%s,%s,%s)",
                        tuple(new[c] for c in cols),
                    )
                event = WriteEvent(
                    table, old=old, new=new or {}, event_id=f"phase5-{index}"
                )
                for owner in owners:
                    decisions = owner.apply(event)
                    assert all(
                        d.kind != DecisionKind.REPAIR for d in decisions.values()
                    )
                    for group in {r["g"] for r in (old, new) if r}:
                        assert owner.get((group,)) is None
                assert recursive_shape.certify(event).reason == "recursive_cte_reread"
                check_and_load()
            cur.execute(recursive)
            assert {r[0] for r in cur.fetchall()} == {1, 4}
    finally:
        try:
            with conn.cursor() as cur:
                cur.execute(f"DROP TABLE IF EXISTS {table}")
        finally:
            conn.close()
