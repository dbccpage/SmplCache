"""
Adversarial Challenge Verification Suite — Milestone M1 Public API Containment & Hardening
Authored by Challenger M1-1 (critic / specialist)

Adversarial Stress Dimensions:
1. Concurrency slot exhaustion (2 slots max, 3rd fails fast with HTTP 503).
2. Rate limiter memory cap (5000 client IPs, verify max dict size <= 4096 and fail-closed).
3. Slow-body timeout (exceeding 5s returns HTTP 408).
4. Input containment (preset_id custom or extra fields return HTTP 422).
5. Disabled tuning (/api/tuning returns HTTP 503).
6. SQL DDL injection, identifier sanitization, and schema collision rejections.
"""

from __future__ import annotations

import asyncio
import threading
import time
from typing import Any
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from demo.api.app import (
    NORMALIZE_PRESETS,
    MAX_RATE_LIMIT_CLIENTS,
    _ProcessRateLimiter,
    create_app,
)
from smplcache.normal_forms import (
    FunctionalDependency,
    RelationalSchema,
    _infer_sql_column_type,
    _sanitize_sql_ident,
    generate_sql_ddl,
)

# =============================================================================
# 1. Concurrency Slot Exhaustion
# =============================================================================


def test_concurrency_slots_fail_fast_503_and_no_slot_leak() -> None:
    """
    Empirically verify that when 2 worker slots are occupied:
    - 3rd, 4th, ... requests immediately fail with HTTP 503 ("Demo busy; retry later.").
    - Failures happen immediately (fail-fast, no queueing).
    - Releasing active slots allows subsequent requests to succeed (no slot leaks).
    """
    app = create_app(trust_render_edge=False)

    barrier_entered = threading.Barrier(3)  # 2 workers + 1 orchestrator thread
    release_workers = threading.Event()

    def slow_worker(argument: Any) -> dict[str, Any]:
        barrier_entered.wait(timeout=5.0)
        assert release_workers.wait(timeout=5.0)
        return {"status": "finished"}

    import sys

    app_mod = sys.modules["demo.api.app"]
    with patch.object(app_mod, "execute_scenario_run", side_effect=slow_worker):
        worker_statuses: list[int] = []

        def client_worker() -> None:
            with TestClient(app) as c:
                resp = c.post(
                    "/api/runs",
                    json={
                        "scenario_id": "customers_and_regions",
                        "seed": 42,
                        "dataset_size": 100,
                    },
                )
                worker_statuses.append(resp.status_code)

        threads = [threading.Thread(target=client_worker) for _ in range(2)]
        for t in threads:
            t.start()

        # Wait until both workers have entered the critical section and acquired slots
        barrier_entered.wait(timeout=5.0)

        # Slots are now saturated (2/2 occupied).
        # A 3rd request MUST fail fast with HTTP 503 immediately without queueing.
        t0 = time.monotonic()
        with TestClient(app) as c:
            rejected_runs = c.post(
                "/api/runs",
                json={
                    "scenario_id": "customers_and_regions",
                    "seed": 42,
                    "dataset_size": 100,
                },
            )
            elapsed_runs = time.monotonic() - t0
            assert rejected_runs.status_code == 503
            assert rejected_runs.json()["detail"] == "Demo busy; retry later."
            assert elapsed_runs < 0.2, f"Failed fast took too long: {elapsed_runs}s"

            # Cross-endpoint exhaustion: /api/normalize also uses run_bounded!
            t1 = time.monotonic()
            rejected_norm = c.post(
                "/api/normalize",
                json={"preset_id": "orders_2nf_lift", "dialect": "postgres"},
            )
            elapsed_norm = time.monotonic() - t1
            assert rejected_norm.status_code == 503
            assert rejected_norm.json()["detail"] == "Demo busy; retry later."
            assert elapsed_norm < 0.2, f"Failed fast took too long: {elapsed_norm}s"

        # Now release the workers
        release_workers.set()
        for t in threads:
            t.join(timeout=5.0)

        assert worker_statuses == [200, 200]

    # After workers complete, slots MUST be fully recovered
    with patch.object(
        app_mod,
        "execute_scenario_run",
        return_value={"status": "verified", "summary": {"mismatch_count": 0}},
    ):
        with TestClient(app) as c:
            post_resp = c.post(
                "/api/runs",
                json={
                    "scenario_id": "customers_and_regions",
                    "seed": 42,
                    "dataset_size": 100,
                },
            )
            assert post_resp.status_code == 200


def test_concurrency_slots_release_on_internal_exception() -> None:
    """
    Empirically verify that if a worker raises an unhandled exception inside
    run_bounded, the slot is guaranteed to be released in finally block.
    """
    import sys

    app_mod = sys.modules["demo.api.app"]
    app = create_app(trust_render_edge=False)

    def crashing_worker(argument: Any) -> Any:
        raise RuntimeError("Simulated unhandled engine crash")

    with patch.object(app_mod, "execute_scenario_run", side_effect=crashing_worker):
        with TestClient(app, raise_server_exceptions=False) as c:
            # First crashing call
            resp1 = c.post(
                "/api/runs",
                json={"scenario_id": "customers_and_regions", "seed": 42},
            )
            assert resp1.status_code == 500

            # Second crashing call
            resp2 = c.post(
                "/api/runs",
                json={"scenario_id": "customers_and_regions", "seed": 42},
            )
            assert resp2.status_code == 500

    # Slots must NOT be leaked; normal call must succeed
    with patch.object(
        app_mod,
        "execute_scenario_run",
        return_value={"status": "verified", "summary": {"mismatch_count": 0}},
    ):
        with TestClient(app) as c:
            resp3 = c.post(
                "/api/runs",
                json={"scenario_id": "customers_and_regions", "seed": 42},
            )
            assert resp3.status_code == 200


# =============================================================================
# 2. Rate Limiter Memory Cap (5000 client IPs)
# =============================================================================


def test_rate_limiter_5000_distinct_clients_memory_cap() -> None:
    """
    Adversarial generation of 5,000 distinct client IPs.
    Empirically verify:
    - Exactly 4,096 distinct client keys are tracked in _hits.
    - Dict size NEVER exceeds 4,096 at any time.
    - Beyond 4,096, new clients are strictly rejected (fail-closed, returns False).
    - Existing admitted clients can continue making requests within their quota.
    """
    limiter = _ProcessRateLimiter(window_seconds=60.0, max_requests=30)

    # 1. Add exactly MAX_RATE_LIMIT_CLIENTS (4096)
    for i in range(MAX_RATE_LIMIT_CLIENTS):
        ip = f"10.{(i >> 16) & 255}.{(i >> 8) & 255}.{i & 255}"
        allowed = limiter.allow(ip)
        assert allowed is True, f"IP {ip} (index {i}) should be allowed"

    assert len(limiter._hits) == 4096

    # 2. Add 904 more distinct IPs (total 5,000)
    for i in range(MAX_RATE_LIMIT_CLIENTS, 5000):
        ip = f"10.{(i >> 16) & 255}.{(i >> 8) & 255}.{i & 255}"
        allowed = limiter.allow(ip)
        assert allowed is False, f"IP {ip} (index {i}) must fail closed"
        assert len(limiter._hits) <= 4096, "Memory cap violated!"

    assert len(limiter._hits) == 4096

    # 3. Existing client within quota can still make calls
    first_ip = "10.0.0.0"
    for _ in range(29):  # 1 used earlier, 29 remaining out of 30
        assert limiter.allow(first_ip) is True
    # 31st request from first_ip must be rejected
    assert limiter.allow(first_ip) is False


def test_rate_limiter_multithreaded_concurrent_saturation_never_exceeds_cap() -> None:
    """
    Concurrently flood the rate limiter from 25 threads with 200 distinct keys each
    (5,000 total unique keys).
    Verify thread safety under heavy contention:
    - len(limiter._hits) never exceeds 4,096.
    - Fail-closed behavior holds without data corruption or deadlocks.
    """
    limiter = _ProcessRateLimiter(window_seconds=60.0, max_requests=30)
    num_threads = 25
    keys_per_thread = 200

    max_observed_size = 0
    size_lock = threading.Lock()

    def worker(thread_idx: int) -> None:
        nonlocal max_observed_size
        for k in range(keys_per_thread):
            key = f"t-{thread_idx}-key-{k}"
            limiter.allow(key)
            current_size = len(limiter._hits)
            with size_lock:
                if current_size > max_observed_size:
                    max_observed_size = current_size

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10.0)

    assert max_observed_size <= 4096, f"Observed size {max_observed_size} > 4096"
    assert len(limiter._hits) == 4096


def test_rate_limiter_expiration_sweep_reclaims_memory() -> None:
    """
    Verify that when window_seconds expires, a new client trigger sweeps the
    expired entries and successfully admits the new client.
    """
    limiter = _ProcessRateLimiter(window_seconds=0.05, max_requests=10)

    # Fill to capacity
    for i in range(MAX_RATE_LIMIT_CLIENTS):
        limiter.allow(f"client-{i}")
    assert len(limiter._hits) == 4096

    # Wait for window to expire
    time.sleep(0.06)

    # New client arrives
    admitted = limiter.allow("fresh-client-after-expiry")
    assert admitted is True
    # The sweep pruned all 4,096 expired clients; only the fresh client remains
    assert len(limiter._hits) == 1
    assert "fresh-client-after-expiry" in limiter._hits


# =============================================================================
# 3. Slow-body Timeout (Exceeding 5s Returns HTTP 408)
# =============================================================================


def test_slow_body_timeout_returns_408() -> None:
    """
    Simulate a Slowloris attack streaming body chunks with delays exceeding
    the 5.0-second deadline. Empirically verify HTTP 408 is returned.
    """
    app = create_app(trust_render_edge=False)

    async def run_slow_probe() -> None:
        messages: list[dict[str, Any]] = []

        # Yield chunks slowly: 3s + 3s = 6s total (> 5s limit)
        chunk_count = 0

        async def receive() -> dict[str, Any]:
            nonlocal chunk_count
            chunk_count += 1
            if chunk_count <= 2:
                await asyncio.sleep(2.7)
                return {
                    "type": "http.request",
                    "body": b'{"preset_id":',
                    "more_body": True,
                }
            return {
                "type": "http.request",
                "body": b'"orders_2nf_lift"}',
                "more_body": False,
            }

        from collections.abc import MutableMapping

        async def send(message: MutableMapping[str, Any]) -> None:
            messages.append(dict(message))

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/api/normalize",
            "raw_path": b"/api/normalize",
            "query_string": b"",
            "headers": [(b"content-type", b"application/json")],
            "client": ("127.0.0.1", 1234),
            "server": ("test", 80),
        }

        # App body timeout should abort at ~5.0s
        t0 = time.monotonic()
        await app(scope, receive, send)
        elapsed = time.monotonic() - t0

        assert 4.8 <= elapsed <= 6.5, f"Unexpected elapsed time: {elapsed}s"
        assert any(
            m.get("status") == 408 for m in messages
        ), f"Expected HTTP 408 in messages: {messages}"

    asyncio.run(run_slow_probe())


def test_fast_body_under_5s_succeeds() -> None:
    """
    Verify that body streaming completed within 5.0s succeeds normally without 408.
    """
    app = create_app(trust_render_edge=False)

    async def run_fast_probe() -> None:
        messages: list[dict[str, Any]] = []

        async def receive() -> dict[str, Any]:
            await asyncio.sleep(0.05)
            return {
                "type": "http.request",
                "body": b'{"preset_id": "orders_2nf_lift", "dialect": "postgres"}',
                "more_body": False,
            }

        from collections.abc import MutableMapping

        async def send(message: MutableMapping[str, Any]) -> None:
            messages.append(dict(message))

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/api/normalize",
            "raw_path": b"/api/normalize",
            "query_string": b"",
            "headers": [(b"content-type", b"application/json")],
            "client": ("127.0.0.1", 1234),
            "server": ("test", 80),
        }

        await app(scope, receive, send)
        assert any(
            m.get("status") == 200 for m in messages
        ), f"Expected HTTP 200 in messages: {messages}"

    asyncio.run(run_fast_probe())


# =============================================================================
# 4. Input Containment (preset_id custom or extra fields return HTTP 422)
# =============================================================================


@pytest.mark.parametrize(
    "payload,expected_detail_fragment",
    [
        (
            {"preset_id": "custom", "attributes": ["a", "b"]},
            "Public normalizer currently accepts preset_id and dialect only",
        ),
        (
            {"preset_id": "custom"},
            "Public normalizer currently accepts preset_id and dialect only",
        ),
        (
            {"preset_id": "orders_2nf_lift", "query_sql": "SELECT * FROM orders"},
            "Public normalizer currently accepts preset_id and dialect only",
        ),
        (
            {"preset_id": "orders_2nf_lift", "attributes": ["order_id"]},
            "Public normalizer currently accepts preset_id and dialect only",
        ),
        (
            {
                "preset_id": "orders_2nf_lift",
                "functional_dependencies": ["order_id -> customer_id"],
            },
            "Public normalizer currently accepts preset_id and dialect only",
        ),
        (
            {"preset_id": "orders_2nf_lift", "relation_name": "arbitrary_table"},
            "Public normalizer currently accepts preset_id and dialect only",
        ),
        (
            {"preset_id": "orders_2nf_lift", "lossy_split": [["order_id"]]},
            "Public normalizer currently accepts preset_id and dialect only",
        ),
    ],
)
def test_input_containment_rejects_custom_and_extra_fields(
    payload: dict[str, Any], expected_detail_fragment: str
) -> None:
    """
    Verify that any attempt to supply custom schemas, caller-defined FDs,
    SQL queries, or extra fields to /api/normalize is strictly rejected with HTTP 422.
    """
    client = TestClient(create_app(trust_render_edge=False))
    resp = client.post("/api/normalize", json=payload)
    assert (
        resp.status_code == 422
    ), f"Expected 422 for {payload}, got {resp.status_code}"
    assert expected_detail_fragment in resp.text


def test_input_containment_rejects_unrecognized_extra_keys() -> None:
    """
    Verify that Pydantic extra='forbid' rejects unrecognized keys with HTTP 422.
    """
    client = TestClient(create_app(trust_render_edge=False))
    resp = client.post(
        "/api/normalize",
        json={"preset_id": "orders_2nf_lift", "unexpected_exploit_key": True},
    )
    assert resp.status_code == 422
    assert "extra_forbidden" in resp.text or "extra" in resp.text.lower()


def test_input_containment_rejects_invalid_preset_and_dialect() -> None:
    """
    Verify that Literal constraints reject illegal preset_ids or dialects with HTTP 422.
    """
    client = TestClient(create_app(trust_render_edge=False))
    resp1 = client.post(
        "/api/normalize",
        json={"preset_id": "malicious_preset", "dialect": "postgres"},
    )
    assert resp1.status_code == 422

    resp2 = client.post(
        "/api/normalize",
        json={"preset_id": "orders_2nf_lift", "dialect": "sqlite"},
    )
    assert resp2.status_code == 422


def test_input_containment_accepts_clean_presets() -> None:
    """
    Verify that legitimate preset_ids and supported dialects succeed with HTTP 200.
    """
    client = TestClient(create_app(trust_render_edge=False))
    for preset_id in NORMALIZE_PRESETS:
        for dialect in ("postgres", "mysql", "mssql"):
            resp = client.post(
                "/api/normalize",
                json={"preset_id": preset_id, "dialect": dialect},
            )
            assert resp.status_code == 200
            data = resp.json()
            assert data["preset_id"] == preset_id
            assert data["dialect"] == dialect
            assert "synthesis_3nf" in data
            assert "decomposition_bcnf" in data


# =============================================================================
# 5. Disabled Tuning (/api/tuning & /api/tune return HTTP 503)
# =============================================================================


@pytest.mark.parametrize("endpoint", ["/api/tuning", "/api/tune"])
@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"seed": 42},
        {"seed": 1, "writes": 500, "sections": ["baselines", "e1", "e2"]},
        {"seed": 99, "writes": 200, "sections": ["e4", "e5"], "min_max_window_k": 32},
    ],
)
def test_tuning_endpoints_strictly_return_503_and_never_execute_engine(
    endpoint: str, payload: dict[str, Any]
) -> None:
    """
    Empirically verify:
    - Both /api/tuning and /api/tune consistently return HTTP 503.
    - Expected detail message is returned.
    - _execute_tuning engine function is NEVER executed.
    """
    client = TestClient(create_app(trust_render_edge=False))

    import sys

    with patch.object(
        sys.modules["demo.api.app"],
        "_execute_tuning",
        side_effect=AssertionError("Engine tuning must NEVER be called by public API!"),
    ):
        resp = client.post(endpoint, json=payload)
        assert resp.status_code == 503
        assert (
            resp.json()["detail"]
            == "Public tuning is temporarily disabled; run smplcache tune locally."
        )


def test_tuning_metadata_get_still_works() -> None:
    """
    Verify that GET /api/tuning and GET /api/tuning/presets return 200 metadata
    for UI inspection without executing tuning computations.
    """
    client = TestClient(create_app(trust_render_edge=False))
    for ep in ("/api/tuning", "/api/tuning/presets"):
        resp = client.get(ep)
        assert resp.status_code == 200
        data = resp.json()
        assert "available_sections" in data
        assert "defaults" in data


# =============================================================================
# 6. SQL DDL Hardening & Schema Injection Rejection
# =============================================================================


def test_sql_ident_sanitization_strict_regex() -> None:
    """
    Verify that _sanitize_sql_ident strictly rejects injection strings and punctuation.
    """
    valid = ["orders", "customer_id", "A1", "_secret", "col_name_123"]
    for v in valid:
        assert _sanitize_sql_ident(v) == v.lower()

    invalid = [
        "orders; DROP TABLE users;",
        "col--comment",
        "orders denorm",
        "123order",  # starts with digit
        "orders$",
        "a" * 64,  # length > 63
        "",
        "   ",
        "table\nname",
    ]
    for inv in invalid:
        with pytest.raises(ValueError, match="Unsupported SQL identifier"):
            _sanitize_sql_ident(inv)


def test_sql_column_type_allowlist_and_injection_defense() -> None:
    """
    Verify that _infer_sql_column_type strictly rejects arbitrary text and SQL injections.
    """
    # Valid types
    assert _infer_sql_column_type("col", "postgres", {"col": "INTEGER"}) == "INTEGER"
    assert (
        _infer_sql_column_type("col", "postgres", {"col": "VARCHAR(255)"})
        == "VARCHAR(255)"
    )
    assert (
        _infer_sql_column_type("col", "postgres", {"col": "NUMERIC(10, 2)"})
        == "NUMERIC(10, 2)"
    )

    # Injections and invalid types
    injections = [
        "INTEGER; DROP TABLE users; --",
        "VARCHAR(5000)",  # exceeds 4000
        "NUMERIC(40, 2)",  # exceeds 38
        "NUMERIC(10, 15)",  # scale > precision
        "EXEC xp_cmdshell('dir')",
        "UNKNOWN_TYPE",
    ]
    for inj in injections:
        with pytest.raises(ValueError, match="Unsupported explicit SQL column type"):
            _infer_sql_column_type("col", "postgres", {"col": inj})


def test_generate_sql_ddl_rejects_case_collisions_and_unknown_fds() -> None:
    """
    Verify case collisions and unknown FD attributes are caught before DDL generation.
    """
    # 1. Relation case collision: "Orders" and "orders"
    rel1 = RelationalSchema("Orders", frozenset(["id", "amt"]), ())
    rel2 = RelationalSchema("orders", frozenset(["id", "amt"]), ())
    with pytest.raises(
        ValueError, match="SQL relation names collide after case normalization"
    ):
        generate_sql_ddl([rel1, rel2])

    # 2. Attribute case collision: "Id" and "id"
    rel_attr_collision = RelationalSchema("orders", frozenset(["Id", "id", "amt"]), ())
    with pytest.raises(
        ValueError, match="SQL attribute names collide after case normalization"
    ):
        generate_sql_ddl([rel_attr_collision])

    # 3. FD referencing unknown attribute
    fd_unknown = FunctionalDependency(frozenset(["id"]), frozenset(["ghost_col"]))
    rel_fd_unknown = RelationalSchema("orders", frozenset(["id", "amt"]), (fd_unknown,))
    with pytest.raises(
        ValueError, match="Functional dependency references unknown attributes"
    ):
        generate_sql_ddl([rel_fd_unknown])
