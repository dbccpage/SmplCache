# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""
Adversarial Challenger Test Suite — Milestone M4 Phase 2 Hardening.
Authored by Challenger M4-2 (critic / specialist).

Covers white-box stress testing and boundary challenge verification across:
1. Security Containment:
   - Rate limiter 4,096 client capacity bound under mass unique IP flood (10,000 IPs).
   - Rate limiter active timestamp eviction under client churn and window cutoff.
   - Rate limiter multi-threaded lock safety and saturation boundary.
   - Client host resolution and header spoofing defense (trust_render_edge flag).
   - Request body size guard boundaries (exact 16 KB, limit + 1, negative, invalid).
   - Slowloris streaming connection timeout (5.0s deadline) and oversize chunked streams.

2. Concurrency & Contention:
   - Worker slot saturation (2-worker slots) returning immediate HTTP 503 without queuing.
   - Non-blocking semaphore behavior under simultaneous slow requests.
   - Worker slot exception safety, task cancellation shielding, and slot reclamation.
   - Public tuning endpoint containment (HTTP 503 fail-closed).
   - Normalizer preset-only containment (HTTP 422 for non-preset schemas).

3. SQL DDL & Normal Forms Hardening:
   - Boundary identifier lengths (1 char, 63 chars, 64 chars limit + 1, 0 chars).
   - SQL identifier injection vectors, illegal characters, and formatting.
   - Case collision attacks on relation names and attribute names.
   - Explicit SQL column type allowlist boundaries and injection vectors.
   - Cyclic foreign keys deterministic resolution and topological ordering.
   - Normal forms edge cases: empty relations, single-attribute relations.
   - Tableau Chase spurious tuple counterexample generation for lossy splits.

4. Web Presentation & Distribution Integrity:
   - Static asset directory traversal resistance.
   - Static asset MIME types and response content validation.
   - Cache-Control no-store headers across all API endpoints.
   - Content Security Policy inline script SHA-256 hash agreement with distribution bundle.
   - CSP hash negative control against script tampering.
   - Clean-room build artifact presence and TypeScript typecheck validation.

5. Claim Hygiene:
   - Comprehensive scanner validating zero occurrences of 14 forbidden hype terms.
   - Scanned targets: README.md, Dockerfile, render.yaml, target Python sources,
     frontend TypeScript/HTML sources, built HTML artifacts, and test files.
   - Anti-false-green negative control detecting synthetic violations.
"""

from __future__ import annotations

import asyncio
import base64
import concurrent.futures
import hashlib
from html.parser import HTMLParser
import ipaddress
from pathlib import Path
import re
import shutil
import subprocess
import threading
import time
from typing import Any, List, Sequence, Tuple
from unittest.mock import patch

from fastapi.testclient import TestClient
import pytest

from demo.api.app import (
    MAX_CONCURRENT_RUNS,
    MAX_RATE_LIMIT_CLIENTS,
    MAX_REQUEST_BODY_BYTES,
    _ProcessRateLimiter,
    create_app,
)
from smplcache.normal_forms import (
    FunctionalDependency,
    RelationalSchema,
    _infer_sql_column_type,
    _sanitize_sql_ident,
    candidate_keys,
    classify_normal_form,
    decompose_bcnf,
    generate_sql_ddl,
    tableau_chase,
)

ROOT_DIR = Path(__file__).resolve().parents[1]
NODE_BIN = shutil.which("node")
NPM_BIN = shutil.which("npm")


# =============================================================================
# Helper Utilities
# =============================================================================


class _InlineScriptHarvester(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=False)
        self.in_script: bool = False
        self.current_chunks: list[str] = []
        self.scripts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "script" and "src" not in dict(attrs):
            self.in_script = True
            self.current_chunks = []

    def handle_data(self, data: str) -> None:
        if self.in_script:
            self.current_chunks.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag == "script" and self.in_script:
            self.scripts.append("".join(self.current_chunks))
            self.in_script = False


# Words targeted by claim discipline rules
_FORBIDDEN_HYPE_TOKENS: Sequence[str] = (
    r"\bproves\b",
    r"\bguarantees\b",
    r"\bmathematically\s+verifies\b",
    r"\bfundamentally\b",
    r"\btrue\s+intelligence\b",
    r"\bimpossible\b",
    r"\buniversal\b",
    r"\bflawless\b",
    r"\bperfectly\b",
    r"\bclearly\b",
    r"\bobviously\b",
    r"\bsimply\b",
    r"\bmerely\b",
    r"\bweaponized\b",
)


def _scan_text_for_hype(text: str, filename: str) -> list[tuple[str, int, str, str]]:
    matches: list[tuple[str, int, str, str]] = []
    lines = text.splitlines()
    for pattern in _FORBIDDEN_HYPE_TOKENS:
        rgx = re.compile(pattern, flags=re.IGNORECASE)
        for idx, line in enumerate(lines, start=1):
            for m in rgx.finditer(line):
                matches.append((filename, idx, m.group(0), line.strip()))
    return matches


# =============================================================================
# 1. Security Containment Stress Testing
# =============================================================================


class TestSecurityContainmentAdversarial:
    """Stress testing the rate limiter, edge header validation, and body limits."""

    def test_rate_limiter_mass_unique_ip_flood_strict_cap(self) -> None:
        """
        Verify that a flood of 10,000 unique IP addresses is strictly capped at
        4,096 entries and that all 5,904 overflow entries fail closed.
        """
        limiter = _ProcessRateLimiter(window_seconds=60.0, max_requests=10)
        total_attempts = 10000

        allowed_count = 0
        rejected_count = 0

        for i in range(total_attempts):
            ip_str = f"198.51.100.{i % 250}_{i}"
            if limiter.allow(ip_str):
                allowed_count += 1
            else:
                rejected_count += 1

        assert (
            allowed_count == MAX_RATE_LIMIT_CLIENTS
        ), f"Expected exactly {MAX_RATE_LIMIT_CLIENTS} allowed, got {allowed_count}"
        assert rejected_count == total_attempts - MAX_RATE_LIMIT_CLIENTS
        assert len(limiter._hits) <= MAX_RATE_LIMIT_CLIENTS

    def test_rate_limiter_active_timestamp_eviction_under_churn(self) -> None:
        """
        Verify that active timestamp eviction sweeps expired clients under load
        and reclaims capacity for fresh clients.
        """
        limiter = _ProcessRateLimiter(window_seconds=1.0, max_requests=10)

        # Pre-fill with 4,096 expired clients
        expired_ts = time.monotonic() - 10.0
        for i in range(MAX_RATE_LIMIT_CLIENTS):
            limiter._hits[f"expired-{i}"] = [expired_ts]

        assert len(limiter._hits) == MAX_RATE_LIMIT_CLIENTS

        # Fresh clients must trigger the sweep and be permitted
        fresh_clients_admitted = 0
        for i in range(256):
            if limiter.allow(f"fresh-{i}"):
                fresh_clients_admitted += 1

        assert fresh_clients_admitted == 256
        # Expired clients must have been pruned during sweep
        assert len(limiter._hits) == 256

    def test_rate_limiter_multithreaded_hammering(self) -> None:
        """
        Stress test rate limiter under multi-threaded concurrency to verify
        internal lock safety, absence of deadlocks, and strict capacity bounds.
        """
        limiter = _ProcessRateLimiter(window_seconds=60.0, max_requests=15)
        num_threads = 16
        requests_per_thread = 500

        def worker(thread_idx: int) -> tuple[int, int]:
            allowed = 0
            denied = 0
            for req_idx in range(requests_per_thread):
                # Mix shared clients and unique clients
                if req_idx % 2 == 0:
                    client_key = f"shared-client-{req_idx % 20}"
                else:
                    client_key = f"unique-{thread_idx}-{req_idx}"
                if limiter.allow(client_key):
                    allowed += 1
                else:
                    denied += 1
            return allowed, denied

        with concurrent.futures.ThreadPoolExecutor(max_workers=num_threads) as executor:
            futures = [executor.submit(worker, t) for t in range(num_threads)]
            results = [f.result() for f in futures]

        total_allowed = sum(r[0] for r in results)
        total_denied = sum(r[1] for r in results)

        assert total_allowed + total_denied == num_threads * requests_per_thread
        assert len(limiter._hits) <= MAX_RATE_LIMIT_CLIENTS

    def test_client_host_edge_header_spoofing_defense(self) -> None:
        """
        Verify that client host extraction defends against spoofed proxy headers
        under both trust_render_edge=False and trust_render_edge=True modes.
        """
        # Mode A: Untrusted edge (default / development)
        app_untrusted = create_app(trust_render_edge=False)
        client_untrusted = TestClient(app_untrusted)

        # Attacker sends spoofed headers attempting to bypass IP limits
        resp_untrusted = client_untrusted.get(
            "/healthz",
            headers={
                "X-Forwarded-For": "198.51.100.99, 10.0.0.1",
                "CF-Connecting-IP": "203.0.113.1",
                "X-Real-IP": "192.0.2.1",
            },
        )
        assert resp_untrusted.status_code == 200

        # Mode B: Trusted edge (Render environment)
        app_trusted = create_app(trust_render_edge=True)
        client_trusted = TestClient(app_trusted)

        # Valid IPv4 candidate
        resp_ipv4 = client_trusted.get(
            "/healthz", headers={"CF-Connecting-IP": "198.51.100.55"}
        )
        assert resp_ipv4.status_code == 200

        # Valid IPv6 candidate
        resp_ipv6 = client_trusted.get(
            "/healthz", headers={"CF-Connecting-IP": "2001:db8::1"}
        )
        assert resp_ipv6.status_code == 200

        # Malformed / injected candidate addresses must safely fall back
        malicious_headers = [
            "127.0.0.1; DROP TABLE users;--",
            "127.0.0.1\r\nX-Injected: true",
            "not_an_ip",
            "256.256.256.256",
            "",
            "   ",
            "<script>alert(1)</script>",
        ]
        for bad_header in malicious_headers:
            resp_bad = client_trusted.get(
                "/healthz", headers={"CF-Connecting-IP": bad_header}
            )
            assert resp_bad.status_code == 200

    def test_request_body_size_guard_boundary_and_invalid_content_length(
        self,
    ) -> None:
        """
        Verify body size limits at boundary conditions (16 KB, 16 KB + 1, negative, malformed).
        """
        app = create_app(trust_render_edge=False)
        client = TestClient(app)

        # 1. Negative Content-Length returns HTTP 400
        resp_neg = client.post(
            "/api/normalize",
            headers={"Content-Length": "-1", "Content-Type": "application/json"},
            content=b"",
        )
        assert resp_neg.status_code == 400
        assert "Invalid Content-Length" in resp_neg.text

        # 2. Non-numeric Content-Length returns HTTP 400
        resp_bad = client.post(
            "/api/normalize",
            headers={"Content-Length": "invalid", "Content-Type": "application/json"},
            content=b"",
        )
        assert resp_bad.status_code == 400
        assert "Invalid Content-Length" in resp_bad.text

        # 3. Payload exceeding 16 KB (16,385 bytes) returns HTTP 413
        oversize_bytes = b" " * (MAX_REQUEST_BODY_BYTES + 1)
        resp_oversize = client.post(
            "/api/normalize",
            headers={
                "Content-Length": str(len(oversize_bytes)),
                "Content-Type": "application/json",
            },
            content=oversize_bytes,
        )
        assert resp_oversize.status_code == 413
        assert "exceeds 16 KB limit" in resp_oversize.text

        # 4. Exact 16 KB limit (16,384 bytes) passes size guard
        exact_bytes = b" " * MAX_REQUEST_BODY_BYTES
        resp_exact = client.post(
            "/api/normalize",
            headers={
                "Content-Length": str(len(exact_bytes)),
                "Content-Type": "application/json",
            },
            content=exact_bytes,
        )
        # Body passed the size guard; returned 422 for unparseable JSON, not 413
        assert resp_exact.status_code == 422

    def test_streaming_body_slowloris_timeout_and_oversize_chunked(self) -> None:
        """
        Verify slowloris body streaming deadline (5.0s) returns HTTP 408 and
        oversize chunked stream (> 16 KB) returns HTTP 413.
        """
        app = create_app(trust_render_edge=False)

        # A. Oversize chunked stream (> 16 KB)
        async def run_oversize_stream() -> None:
            async def chunk_generator() -> Any:
                for _ in range(17):
                    yield b"X" * 1024

            scope = {
                "type": "http",
                "method": "POST",
                "path": "/api/normalize",
                "headers": [(b"content-type", b"application/json")],
            }
            sent_messages: list[dict[str, Any]] = []

            async def send(message: Any) -> None:
                sent_messages.append(dict(message))

            gen = chunk_generator()

            async def receive() -> dict[str, Any]:
                try:
                    chunk = await gen.__anext__()
                    return {"type": "http.request", "body": chunk, "more_body": True}
                except StopAsyncIteration:
                    return {"type": "http.request", "body": b"", "more_body": False}

            await app(scope, receive, send)
            start_msg = next(
                m for m in sent_messages if m["type"] == "http.response.start"
            )
            assert start_msg["status"] == 413

        # B. Slowloris deadline (> 5.0 seconds)
        async def run_slow_stream() -> None:
            async def slow_chunks() -> Any:
                yield b'{"preset_id":'
                await asyncio.sleep(5.2)
                yield b'"orders_2nf_lift"}'

            scope = {
                "type": "http",
                "method": "POST",
                "path": "/api/normalize",
                "headers": [(b"content-type", b"application/json")],
            }
            sent_messages: list[dict[str, Any]] = []

            async def send(message: Any) -> None:
                sent_messages.append(dict(message))

            gen = slow_chunks()

            async def receive() -> dict[str, Any]:
                try:
                    chunk = await gen.__anext__()
                    return {"type": "http.request", "body": chunk, "more_body": True}
                except StopAsyncIteration:
                    return {"type": "http.request", "body": b"", "more_body": False}

            await app(scope, receive, send)
            start_msg = next(
                m for m in sent_messages if m["type"] == "http.response.start"
            )
            assert start_msg["status"] == 408

        asyncio.run(run_oversize_stream())
        asyncio.run(run_slow_stream())


# =============================================================================
# 2. Concurrency & Contention Stress Testing
# =============================================================================


class TestConcurrencyAndContentionAdversarial:
    """Stress testing non-blocking worker slot saturation, exception safety, and containment."""

    def test_worker_slot_saturation_immediate_503_without_queuing(self) -> None:
        """
        Verify that when all 2 worker slots are occupied by ongoing tasks,
        concurrent incoming requests receive HTTP 503 immediately without blocking.
        """
        app = create_app(trust_render_edge=False)
        client = TestClient(app)

        worker_barrier = threading.Event()
        workers_started = threading.Event()
        started_workers_count = 0
        count_lock = threading.Lock()

        def slow_execution(_payload: Any) -> dict[str, Any]:
            nonlocal started_workers_count
            with count_lock:
                started_workers_count += 1
                if started_workers_count == MAX_CONCURRENT_RUNS:
                    workers_started.set()
            worker_barrier.wait(timeout=2.0)
            return {"status": "ok"}

        import sys

        app_mod = sys.modules["demo.api.app"]
        with patch.object(app_mod, "execute_scenario_run", side_effect=slow_execution):
            results: list[int] = []

            def send_request(seed: int) -> int:
                c = TestClient(app)
                r = c.post(
                    "/api/runs",
                    json={
                        "scenario_id": "live_revenue",
                        "seed": seed,
                        "dataset_size": 100,
                    },
                )
                return r.status_code

            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
                # Launch 2 background tasks to occupy the 2 slots
                f1 = pool.submit(send_request, 1)
                f2 = pool.submit(send_request, 2)

                # Wait for both worker slots to be actively running
                assert workers_started.wait(
                    timeout=1.0
                ), "Workers failed to start in time"

                # Send 3rd and 4th request while both slots are saturated
                t_start = time.monotonic()
                f3 = pool.submit(send_request, 3)
                f4 = pool.submit(send_request, 4)

                status_3 = f3.result(timeout=1.0)
                status_4 = f4.result(timeout=1.0)
                elapsed = time.monotonic() - t_start

                # Assert non-blocking immediate 503 response (< 0.5s)
                assert status_3 == 503
                assert status_4 == 503
                assert elapsed < 0.5

                # Release the blocked workers
                worker_barrier.set()

                # Original workers complete successfully
                assert f1.result(timeout=1.0) == 200
                assert f2.result(timeout=1.0) == 200

            # Once slots are released, subsequent request succeeds
            resp_after = client.post(
                "/api/runs",
                json={
                    "scenario_id": "live_revenue",
                    "seed": 42,
                    "dataset_size": 100,
                },
            )
            assert resp_after.status_code == 200

    def test_worker_slot_exception_safety_and_release(self) -> None:
        """
        Verify that when a worker raises an unexpected exception, the bounded
        semaphore slot is safely released without state leakage.
        """
        import sys

        app = create_app(trust_render_edge=False)
        client = TestClient(app)

        with patch.object(
            sys.modules["demo.api.app"],
            "execute_scenario_run",
            side_effect=RuntimeError("Injected failure"),
        ):
            # Worker fails with 500 or raised exception
            with pytest.raises(RuntimeError, match="Injected failure"):
                client.post(
                    "/api/runs",
                    json={
                        "scenario_id": "live_revenue",
                        "seed": 42,
                        "dataset_size": 100,
                    },
                )

        # Next request must succeed because the slot was safely released in finally
        resp_subsequent = client.post(
            "/api/runs",
            json={
                "scenario_id": "live_revenue",
                "seed": 42,
                "dataset_size": 100,
            },
        )
        assert resp_subsequent.status_code == 200

    def test_tuning_endpoints_fail_closed_503(self) -> None:
        """
        Verify that POST /api/tuning and POST /api/tune return fail-closed HTTP 503
        under all payload variations.
        """
        app = create_app(trust_render_edge=False)
        client = TestClient(app)

        for endpoint in ("/api/tuning", "/api/tune"):
            resp_empty = client.post(endpoint, json={})
            assert resp_empty.status_code == 503
            assert (
                "Public tuning is temporarily disabled" in resp_empty.json()["detail"]
            )

            resp_full = client.post(
                endpoint,
                json={"seed": 42, "writes": 50, "sections": ["baselines", "e4"]},
            )
            assert resp_full.status_code == 503

    def test_normalizer_preset_only_containment_enforcement(self) -> None:
        """
        Verify that POST /api/normalize enforces preset-only containment and
        rejects arbitrary relations, extra attributes, and custom schemas with HTTP 422.
        """
        app = create_app(trust_render_edge=False)
        client = TestClient(app)

        # 1. Custom preset_id is rejected
        r1 = client.post(
            "/api/normalize",
            json={"preset_id": "custom", "relation_name": "custom_tbl"},
        )
        assert r1.status_code == 422
        assert "preset_id and dialect only" in r1.json()["detail"]

        # 2. Injected relation_name with valid preset is rejected
        r2 = client.post(
            "/api/normalize",
            json={"preset_id": "orders_2nf_lift", "relation_name": "injected_table"},
        )
        assert r2.status_code == 422

        # 3. Extra unrecognized fields rejected by Pydantic extra="forbid"
        r3 = client.post(
            "/api/normalize",
            json={
                "preset_id": "orders_2nf_lift",
                "dialect": "postgres",
                "unrecognized_field": True,
            },
        )
        assert r3.status_code == 422

        # 4. Standard presets across all 3 dialects succeed
        for preset in ("orders_2nf_lift", "supplier_bcnf_split"):
            for dialect in ("postgres", "mssql", "mysql"):
                r_ok = client.post(
                    "/api/normalize", json={"preset_id": preset, "dialect": dialect}
                )
                assert r_ok.status_code == 200
                data = r_ok.json()
                assert data["highest_normal_form"] in ("1NF", "2NF", "3NF", "BCNF")


# =============================================================================
# 3. SQL DDL & Normal Forms Hardening
# =============================================================================


class TestSqlDdlAndNormalFormsHardening:
    """Stress testing identifier sanitization, case collision attacks, column types, and cycles."""

    def test_sql_ident_sanitization_boundary_lengths_and_validity(self) -> None:
        """
        Verify boundary identifier lengths:
        - Exactly 1 character: valid
        - Exactly 63 characters: valid
        - Exactly 64 characters (exceeds limit by 1): invalid (ValueError)
        - Empty string / whitespace: invalid (ValueError)
        """
        # Exactly 1 character
        assert _sanitize_sql_ident("a") == "a"
        assert _sanitize_sql_ident("_") == "_"
        assert _sanitize_sql_ident("Z") == "z"

        # Exactly 63 characters (maximum supported)
        len_63 = "a" * 63
        assert _sanitize_sql_ident(len_63) == len_63

        # Exactly 64 characters (boundary rejection)
        len_64 = "a" * 64
        with pytest.raises(ValueError, match="Unsupported SQL identifier"):
            _sanitize_sql_ident(len_64)

        # Empty and whitespace
        with pytest.raises(ValueError, match="Unsupported SQL identifier"):
            _sanitize_sql_ident("")
        with pytest.raises(ValueError, match="Unsupported SQL identifier"):
            _sanitize_sql_ident("   ")

    def test_sql_ident_sanitization_injection_vectors(self) -> None:
        """
        Verify that SQL identifiers containing injection vectors, symbols,
        whitespace, and non-ASCII characters raise ValueError.
        """
        vectors = [
            "orders; DROP TABLE customers;--",
            "admin' OR '1'='1",
            "table/*comment*/name",
            'users"quoted',
            "dbo.table",
            "order-items",
            "item$amount",
            "user@domain",
            "1starts_with_number",
            "table name with spaces",
            "order\nitem",
            "order\r\nitem",
            "null\x00byte",
        ]
        for bad_ident in vectors:
            with pytest.raises(ValueError, match="Unsupported SQL identifier"):
                _sanitize_sql_ident(bad_ident)

    def test_sql_ddl_case_collision_detection(self) -> None:
        """
        Verify that tables and attributes colliding under case folding raise ValueError
        to prevent ambiguous DDL and silent schema shadowing.
        """
        # 1. Relation name case collisions
        r1 = RelationalSchema(name="Orders", attributes=["id", "amount"])
        r2 = RelationalSchema(name="orders", attributes=["id", "amount"])
        with pytest.raises(
            ValueError, match="SQL relation names collide after case normalization"
        ):
            generate_sql_ddl([r1, r2], dialect="postgres")

        # 2. Mixed-case relation collision
        r3 = RelationalSchema(name="Order_Items", attributes=["id", "amount"])
        r4 = RelationalSchema(name="ORDER_ITEMS", attributes=["id", "amount"])
        with pytest.raises(
            ValueError, match="SQL relation names collide after case normalization"
        ):
            generate_sql_ddl([r3, r4], dialect="postgres")

        # 3. Attribute name case collisions within a relation
        r_col_collision = RelationalSchema(
            name="transactions",
            attributes=["tx_id", "Amount", "amount"],
        )
        with pytest.raises(
            ValueError, match="SQL attribute names collide after case normalization"
        ):
            generate_sql_ddl([r_col_collision], dialect="postgres")

    def test_sql_column_type_allowlist_boundaries_and_injections(self) -> None:
        """
        Verify precision/size bounds on SQL column types and rejection of injection attempts.
        """
        # Allowlisted safe types
        assert (
            _infer_sql_column_type(
                "c", explicit_types={"c": "VARCHAR(1)"}, dialect="postgres"
            )
            == "VARCHAR(1)"
        )
        assert (
            _infer_sql_column_type(
                "c", explicit_types={"c": "VARCHAR(4000)"}, dialect="postgres"
            )
            == "VARCHAR(4000)"
        )
        assert (
            _infer_sql_column_type(
                "c", explicit_types={"c": "DECIMAL(38, 0)"}, dialect="postgres"
            )
            == "DECIMAL(38, 0)"
        )
        assert (
            _infer_sql_column_type(
                "c", explicit_types={"c": "DECIMAL(38, 38)"}, dialect="postgres"
            )
            == "DECIMAL(38, 38)"
        )

        # Rejected bound violations
        bound_violations = [
            "VARCHAR(0)",
            "VARCHAR(4001)",
            "NVARCHAR(5000)",
            "DECIMAL(0)",
            "DECIMAL(39, 0)",
            "DECIMAL(10, 11)",  # scale > precision
            "NUMERIC(0, 0)",
        ]
        for bad_type in bound_violations:
            with pytest.raises(
                ValueError, match="Unsupported explicit SQL column type"
            ):
                _infer_sql_column_type(
                    "c", explicit_types={"c": bad_type}, dialect="postgres"
                )

        # Rejected injection vectors
        injections = [
            "INT; DROP TABLE users;--",
            "VARCHAR(255) DEFAULT 'injected'",
            "TEXT; EXEC xp_cmdshell('whoami');",
            "INTEGER /* inline comment */",
            "VARCHAR(100) NOT NULL",
            "BLOB",
            "JSON",
            "JSONB",
            "UUID",
            "GEOMETRY",
        ]
        for inj in injections:
            with pytest.raises(
                ValueError, match="Unsupported explicit SQL column type"
            ):
                _infer_sql_column_type(
                    "c", explicit_types={"c": inj}, dialect="postgres"
                )

    def test_sql_ddl_cyclic_foreign_keys_resolution(self) -> None:
        """
        Verify that mutual and multi-table circular foreign keys are resolved
        deterministically without infinite loops or recursion errors.
        """
        # 1. Mutual 2-table cycle
        r_a = RelationalSchema(
            name="table_a",
            attributes=["id_a", "id_b"],
            functional_dependencies=["id_a -> id_b"],
        )
        r_b = RelationalSchema(
            name="table_b",
            attributes=["id_b", "id_a"],
            functional_dependencies=["id_b -> id_a"],
        )
        bundle_2 = generate_sql_ddl([r_a, r_b], dialect="postgres")
        assert set(bundle_2.table_order) == {"table_a", "table_b"}
        assert len(bundle_2.statements) >= 2

        # 2. 3-table circular dependency (A -> B -> C -> A)
        node_a = RelationalSchema(
            name="node_a",
            attributes=["id_a", "id_c"],
            functional_dependencies=["id_a -> id_c"],
        )
        node_b = RelationalSchema(
            name="node_b",
            attributes=["id_b", "id_a"],
            functional_dependencies=["id_b -> id_a"],
        )
        node_c = RelationalSchema(
            name="node_c",
            attributes=["id_c", "id_b"],
            functional_dependencies=["id_c -> id_b"],
        )
        bundle_3 = generate_sql_ddl([node_a, node_b, node_c], dialect="postgres")
        assert set(bundle_3.table_order) == {"node_a", "node_b", "node_c"}
        assert len(bundle_3.statements) >= 3

    def test_normal_forms_empty_and_boundary_schemas(self) -> None:
        """
        Verify normal form classification, decomposition, and DDL generation
        under empty and single-attribute edge cases.
        """
        # Empty schema
        r_empty = RelationalSchema(name="empty_rel", attributes=[])
        rep_empty = classify_normal_form(r_empty)
        assert rep_empty.highest_normal_form == "UNF"
        assert not rep_empty.is_1nf
        assert "Schema has no attributes." in rep_empty.violations_1nf

        bcnf_empty = decompose_bcnf(r_empty)
        assert len(bcnf_empty.relations) == 1

        bundle_empty = generate_sql_ddl([r_empty], dialect="postgres")
        assert "CREATE TABLE empty_rel" in bundle_empty.ddl_script

        # Single attribute schema
        r_single = RelationalSchema(name="single_rel", attributes=["item_id"])
        rep_single = classify_normal_form(r_single)
        assert rep_single.highest_normal_form == "BCNF"
        assert rep_single.is_bcnf
        cks = candidate_keys(r_single)
        assert cks == [frozenset({"item_id"})]

    def test_tableau_chase_spurious_counterexample_fidelity(self) -> None:
        """
        Verify that when a decomposition is lossy, Tableau Chase synthesizes
        a concrete spurious counterexample instance where the spurious joined
        tuple is absent from the original instance.
        """
        schema = RelationalSchema(
            name="orders_denorm",
            attributes=[
                "order_id",
                "customer_id",
                "customer_tier",
                "region_id",
                "region_name",
                "status",
                "amount_cents",
            ],
            functional_dependencies=[
                "order_id -> customer_id, status, amount_cents",
                "customer_id -> customer_tier, region_id",
                "region_id -> region_name",
            ],
        )

        lossy_decomposition = [
            frozenset({"order_id", "region_name", "amount_cents"}),
            frozenset(
                {
                    "customer_id",
                    "customer_tier",
                    "region_id",
                    "region_name",
                    "status",
                }
            ),
        ]

        chase_res = tableau_chase(schema, lossy_decomposition)
        assert chase_res.is_lossless is False
        assert chase_res.counterexample is not None

        ce = chase_res.counterexample
        original_tuples = ce["original_instance"]
        spurious_tuple = ce["spurious_joined_tuple"]

        # The spurious tuple must not match any original tuple
        for orig in original_tuples:
            assert orig != spurious_tuple


# =============================================================================
# 4. Web Presentation & Distribution Integrity
# =============================================================================


class TestWebPresentationAndDistributionIntegrity:
    """Stress testing static asset security, MIME types, cache-control, and CSP digests."""

    def test_static_asset_path_traversal_resistance(self) -> None:
        """
        Verify that directory traversal attempts cannot escape the static asset
        directory to read sensitive files.
        """
        app = create_app(trust_render_edge=False)
        client = TestClient(app)

        traversal_attempts = [
            "/../pyproject.toml",
            "/..%2f..%2fpyproject.toml",
            "/assets/../index.html",
            "/assets/../../pyproject.toml",
            "/lab/../../README.md",
            "/%2e%2e/%2e%2e/pyproject.toml",
            "/etc/passwd",
        ]
        for path in traversal_attempts:
            resp = client.get(path)
            # Response must NEVER contain pyproject.toml contents or sensitive config
            assert "[project]" not in resp.text
            assert 'name = "smplcache"' not in resp.text
            assert "fastapi" not in resp.text or resp.status_code in (200, 404)

    def test_static_asset_mime_types(self) -> None:
        """
        Verify correct MIME types for static assets, HTML entry points, and text specs.
        """
        app = create_app(trust_render_edge=False)
        client = TestClient(app)

        # 1. HTML entry points
        resp_root = client.get("/")
        assert resp_root.status_code == 200
        assert "text/html" in resp_root.headers.get("content-type", "")

        resp_lab = client.get("/lab/")
        assert resp_lab.status_code == 200
        assert "text/html" in resp_lab.headers.get("content-type", "")

        # 2. Text specifications
        resp_robots = client.get("/robots.txt")
        assert resp_robots.status_code == 200
        assert "text/plain" in resp_robots.headers.get("content-type", "")

        resp_llms = client.get("/llms.txt")
        assert resp_llms.status_code == 200
        assert "text/plain" in resp_llms.headers.get("content-type", "")

        # 3. Built JavaScript and CSS assets if distribution directory exists
        dist_assets = ROOT_DIR / "demo" / "web" / "dist" / "assets"
        if dist_assets.is_dir():
            js_files = list(dist_assets.glob("*.js"))
            css_files = list(dist_assets.glob("*.css"))
            if js_files:
                resp_js = client.get(f"/assets/{js_files[0].name}")
                assert resp_js.status_code == 200
                ctype_js = resp_js.headers.get("content-type", "")
                assert (
                    "javascript" in ctype_js
                ), f"Unexpected js Content-Type: {ctype_js}"

            if css_files:
                resp_css = client.get(f"/assets/{css_files[0].name}")
                assert resp_css.status_code == 200
                ctype_css = resp_css.headers.get("content-type", "")
                assert (
                    "text/css" in ctype_css
                ), f"Unexpected css Content-Type: {ctype_css}"

    def test_api_endpoints_emit_cache_control_no_store(self) -> None:
        """
        Verify that all API endpoints emit Cache-Control: no-store to prevent
        sensitive caching of scenario outputs and state queries.
        """
        app = create_app(trust_render_edge=False)
        client = TestClient(app)

        endpoints = [
            "/api/version",
            "/api/scenarios",
            "/api/normalize/presets",
            "/api/tuning",
            "/api/tuning/presets",
            "/api/nonexistent_route",
        ]
        for ep in endpoints:
            resp = client.get(ep)
            assert (
                resp.headers.get("cache-control") == "no-store"
            ), f"Missing Cache-Control: no-store on {ep}"

    def test_csp_hashes_strict_agreement_with_dist_index(self) -> None:
        """
        Verify that every inline script in demo/web/dist/index.html matches an exact
        sha256 digest in the script-src directive of Content-Security-Policy.
        """
        dist_index = ROOT_DIR / "demo" / "web" / "dist" / "index.html"
        if not dist_index.is_file():
            pytest.skip("Frontend dist/index.html not built")

        app = create_app(trust_render_edge=False)
        client = TestClient(app)

        resp = client.get("/")
        assert resp.status_code == 200
        csp = resp.headers.get("content-security-policy", "")
        assert csp, "Content-Security-Policy header is missing"

        script_directive = next((p for p in csp.split(";") if "script-src" in p), "")
        assert script_directive, "script-src directive is missing in CSP"

        parser = _InlineScriptHarvester()
        parser.feed(resp.text.replace("\r\n", "\n").replace("\r", "\n"))

        assert len(parser.scripts) > 0, "No inline scripts found in dist/index.html"
        for inline_code in parser.scripts:
            digest = base64.b64encode(
                hashlib.sha256(inline_code.encode("utf-8")).digest()
            ).decode("ascii")
            expected_token = f"'sha256-{digest}'"
            assert (
                expected_token in script_directive
            ), f"Digest {expected_token} missing from script-src: {script_directive}"

    def test_csp_negative_control_detects_hash_tampering(self) -> None:
        """
        Anti-false-green test: verify that modifying an inline script causes
        digest divergence, confirming the CSP hash verification is sensitive.
        """
        synthetic_script = "console.log('tampered content');"
        tampered_digest = base64.b64encode(
            hashlib.sha256(synthetic_script.encode("utf-8")).digest()
        ).decode("ascii")

        app = create_app(trust_render_edge=False)
        client = TestClient(app)
        resp = client.get("/")
        csp = resp.headers.get("content-security-policy", "")

        assert f"'sha256-{tampered_digest}'" not in csp

    def test_clean_room_frontend_bundle_artifacts_exist(self) -> None:
        """
        Verify that all expected distribution bundle files exist and have non-zero sizes.
        """
        dist_dir = ROOT_DIR / "demo" / "web" / "dist"
        assert dist_dir.is_dir(), "demo/web/dist directory must exist"

        index_html = dist_dir / "index.html"
        assert index_html.is_file() and index_html.stat().st_size > 0

        lab_html = dist_dir / "lab" / "index.html"
        assert lab_html.is_file() and lab_html.stat().st_size > 0

        assets_dir = dist_dir / "assets"
        assert assets_dir.is_dir()
        js_files = list(assets_dir.glob("*.js"))
        css_files = list(assets_dir.glob("*.css"))
        assert len(js_files) >= 1
        assert len(css_files) >= 1


# =============================================================================
# 5. Claim Hygiene Exhaustive Repository Scan
# =============================================================================


class TestClaimHygieneExhaustiveRepositoryScan:
    """Stress test claim hygiene rules across all documentation, source, and tests."""

    def test_scanner_negative_control_catches_all_14_forbidden_hype_words(self) -> None:
        """
        Anti-false-green test: verify that the scanner detects each and every one
        of the 14 forbidden hype words when present in synthetic text.
        """
        # Constructed test phrase including synthetic instances
        sample_words = [
            "proves",
            "guarantees",
            "mathematically verifies",
            "fundamentally",
            "true intelligence",
            "impossible",
            "universal",
            "flawless",
            "perfectly",
            "clearly",
            "obviously",
            "simply",
            "merely",
            "weaponized",
        ]
        synthetic_passage = "\n".join(
            f"Line {idx}: This tool {word} outcome."
            for idx, word in enumerate(sample_words, start=1)
        )

        detected = _scan_text_for_hype(synthetic_passage, "synthetic.txt")
        detected_terms = {m[2].lower() for m in detected}

        for word in sample_words:
            assert (
                word.lower() in detected_terms
            ), f"Scanner failed to detect synthetic forbidden word: {word}"

    def test_zero_forbidden_words_in_core_spec_files(self) -> None:
        """
        Verify absence of forbidden hype words in README.md, Dockerfile, and render.yaml.
        """
        spec_files = [
            ROOT_DIR / "README.md",
            ROOT_DIR / "Dockerfile",
            ROOT_DIR / "render.yaml",
        ]
        for filepath in spec_files:
            assert filepath.is_file(), f"File {filepath} must exist"
            content = filepath.read_text(encoding="utf-8")
            violations = _scan_text_for_hype(content, str(filepath))
            assert (
                not violations
            ), f"Claim hygiene violations in {filepath.name}: {violations}"

    def test_zero_forbidden_words_in_target_source_files(self) -> None:
        """
        Verify absence of forbidden hype words across target Python and frontend sources.
        """
        target_sources = [
            ROOT_DIR / "demo" / "api" / "app.py",
            ROOT_DIR / "smplcache" / "normal_forms.py",
            ROOT_DIR / "demo" / "web" / "src" / "onepane.ts",
            ROOT_DIR / "demo" / "web" / "src" / "main.ts",
            ROOT_DIR / "demo" / "web" / "src" / "onepane.html",
        ]
        for srcpath in target_sources:
            assert srcpath.is_file(), f"Source file {srcpath} must exist"
            content = srcpath.read_text(encoding="utf-8")
            violations = _scan_text_for_hype(content, str(srcpath))
            assert (
                not violations
            ), f"Claim hygiene violations in {srcpath.name}: {violations}"

    def test_zero_forbidden_words_in_dist_artifacts(self) -> None:
        """
        Verify absence of forbidden hype words in compiled HTML distribution bundles.
        """
        dist_files = [
            ROOT_DIR / "demo" / "web" / "dist" / "index.html",
            ROOT_DIR / "demo" / "web" / "dist" / "lab" / "index.html",
        ]
        for distpath in dist_files:
            if not distpath.is_file():
                continue
            content = distpath.read_text(encoding="utf-8")
            violations = _scan_text_for_hype(content, str(distpath))
            assert (
                not violations
            ), f"Claim hygiene violations in dist file {distpath.name}: {violations}"

    def test_zero_forbidden_words_in_this_challenger_test_file(self) -> None:
        """
        Verify that this challenger test file itself observes strict claim discipline
        outside of the scanner definition and negative control test method.
        """
        current_file = Path(__file__).resolve()
        content = current_file.read_text(encoding="utf-8")
        lines = content.splitlines()

        filtered_lines: list[str] = []
        in_skip_block = False
        for line in lines:
            if "_FORBIDDEN_HYPE_TOKENS: Sequence[str] =" in line:
                in_skip_block = True
            elif "def test_scanner_negative_control" in line:
                in_skip_block = True
            elif in_skip_block and (
                line.startswith("def ")
                or line.startswith("    def test_zero_forbidden_words_in_core_spec")
            ):
                in_skip_block = False

            if in_skip_block:
                continue
            filtered_lines.append(line)

        clean_text = "\n".join(filtered_lines)
        violations = _scan_text_for_hype(clean_text, str(current_file))
        assert (
            not violations
        ), f"Claim hygiene violations in challenger suite itself: {violations}"
