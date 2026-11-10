# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""
Opaque-box E2E test suite covering Tiers 1–4 of the SmplCache executive review implementation.

Methodology: Category-Partition + Boundary Value Analysis + Pairwise Combinatorial + Real-World Workload Testing.

- Tier 1: Smoke & Primary Happy Path (Features F1 through F12).
- Tier 2: Boundary Values & Negative Exception Cases.
- Tier 3: Pairwise Combinatorial Configurations.
- Tier 4: Real-World Multi-Step Application Scenarios.
"""

from __future__ import annotations

import asyncio
from copy import deepcopy
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import time
from typing import Any
from unittest.mock import patch

from fastapi.testclient import TestClient
import pytest

from demo.api.app import (
    MAX_RATE_LIMIT_CLIENTS,
    MAX_REQUEST_BODY_BYTES,
    _ProcessRateLimiter,
    create_app,
)
from smplcache import (
    AggregateCache,
    Certificate,
    Decision,
    DecisionKind,
    JoinAuxState,
    MultiTableJoinShape,
    QueryShape,
    WriteEvent,
    certify_event,
    certify_join_event,
    parse_join_sql,
    parse_sql,
    process_event,
    process_join_event,
    rebuild_join_cache,
)
from smplcache.normal_forms import (
    FunctionalDependency,
    RelationalSchema,
    _infer_sql_column_type,
    _sanitize_sql_ident,
    classify_normal_form,
    decompose_bcnf,
    generate_sql_ddl,
    synthesize_3nf,
)
from smplcache.store_adapter import (
    InMemoryStoreAdapter,
    StoreApplicationError,
)

ROOT_DIR = Path(__file__).resolve().parents[2]


# =====================================================================
# TIER 1: Smoke & Primary Happy Path (>= 5 cases per feature group)
# =====================================================================


class TestTier1SmokeAndHappyPath:
    """Tier 1: Core verification across F1-F12 primary paths."""

    # F1: Exact Output Codec
    def test_t1_f1_decimal_exact_string_preservation(self) -> None:
        dec = Decimal("123456789.9876543210123456789")
        store = InMemoryStoreAdapter()
        store.set("key_dec", {"amount": str(dec)})
        out = store.get("key_dec")
        assert out is not None
        assert Decimal(out["amount"]) == dec

    def test_t1_f1_distinct_int_and_string_keys(self) -> None:
        store = InMemoryStoreAdapter()
        store.set("mixed_keys", {42: "int_key", "42": "str_key"})
        out = store.get("mixed_keys")
        assert out is not None
        assert out[42] == "int_key"
        assert out["42"] == "str_key"

    def test_t1_f1_compound_tuple_keys(self) -> None:
        store = InMemoryStoreAdapter()
        tuple_key = ("US", "enterprise", 2026)
        store.set("tuple_shape", {tuple_key: 5000})
        out = store.get("tuple_shape")
        assert out is not None
        assert out[tuple_key] == 5000

    def test_t1_f1_null_key_and_value_support(self) -> None:
        store = InMemoryStoreAdapter()
        store.set("null_shape", {None: None, "empty": None})
        out = store.get("null_shape")
        assert out is not None
        assert out[None] is None
        assert out["empty"] is None

    def test_t1_f1_negative_numeric_precision(self) -> None:
        dec = Decimal("-987654.321000")
        store = InMemoryStoreAdapter()
        store.set("neg_shape", {"neg": str(dec)})
        out = store.get("neg_shape")
        assert out is not None
        assert Decimal(out["neg"]) == dec

    # F2: Staged Publication & Atomic Store CAS
    def test_t1_f2_atomic_commit_updates_store(self) -> None:
        store = InMemoryStoreAdapter()
        decision = Decision(
            kind=DecisionKind.REPAIR,
            reason="repaired",
            certificate=Certificate(
                "shape_s1", "e1", "orders", DecisionKind.REPAIR, "repaired"
            ),
        )
        cert = store.apply_certified_decision(
            "shape_s1", decision, repaired_value={"orders": 100}
        )
        assert cert.decision_kind == DecisionKind.REPAIR
        assert store.get("shape_s1") == {"orders": 100}

    def test_t1_f2_store_refusal_on_exceeded_certificates(self) -> None:
        store = InMemoryStoreAdapter(max_certificates=1)
        d1 = Decision(
            kind=DecisionKind.PRESERVE,
            reason="preserve_1",
            certificate=Certificate(
                "s1", "e1", "orders", DecisionKind.PRESERVE, "preserve_1"
            ),
        )
        store.apply_certified_decision("k1", d1)
        d2 = Decision(
            kind=DecisionKind.PRESERVE,
            reason="preserve_2",
            certificate=Certificate(
                "s1", "e2", "orders", DecisionKind.PRESERVE, "preserve_2"
            ),
        )
        with pytest.raises(StoreApplicationError):
            store.apply_certified_decision("k2", d2)

    def test_t1_f2_watermark_advancement_monotonic(self) -> None:
        store = InMemoryStoreAdapter()
        assert store.advance_watermark("0/10") is True
        assert store.advance_watermark("0/20") is True
        assert store.advance_watermark("0/15") is False
        assert store.get_watermark() == "0/20"

    def test_t1_f2_detached_certificate_immutability(self) -> None:
        store = InMemoryStoreAdapter()
        d = Decision(
            kind=DecisionKind.PRESERVE,
            reason="preserve",
            certificate=Certificate(
                "s",
                "e",
                "rel",
                DecisionKind.PRESERVE,
                "preserve",
                required_evidence=["c1"],
            ),
        )
        cert = store.apply_certified_decision("k", d)
        cert.required_evidence.append("mutated")
        assert "mutated" not in store._certificates[-1].required_evidence

    def test_t1_f2_delete_evicts_from_store(self) -> None:
        store = InMemoryStoreAdapter()
        store.set("key_to_del", 123)
        assert store.delete("key_to_del") is True
        assert store.get("key_to_del") is None

    # F5: Bounded Tombstone Envelope
    def test_t1_f5_join_aux_state_tracks_tombstones(self) -> None:
        shape = parse_join_sql(
            "SELECT c.region, SUM(o.amount) FROM orders o JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
        ).shape
        assert shape is not None
        aux = JoinAuxState.from_tables(
            shape,
            {
                "orders": [{"id": 1, "customer_id": 1, "amount": 10}],
                "customers": [{"id": 1, "region": "us"}],
            },
            max_tombstones=5,
        )
        assert aux.total_tombstones() == 0
        aux.evict_row("orders", 1)
        assert (
            aux.total_tombstones() == 2
        )  # 1 PK tombstone (orders: 1) + 1 FK bucket tombstone (orders.customer_id: 1)
        assert aux.is_pk_evicted("orders", 1) is True

    def test_t1_f5_tombstone_overflow_latches_true(self) -> None:
        shape = parse_join_sql(
            "SELECT c.region, SUM(o.amount) FROM orders o JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
        ).shape
        assert shape is not None
        empty_tables: dict[str, list[dict[str, Any]]] = {"orders": [], "customers": []}
        aux = JoinAuxState.from_tables(shape, empty_tables, max_tombstones=1)
        aux._record_tombstone("orders", 1)
        assert aux.tombstone_overflowed is False
        aux._record_tombstone("orders", 2)
        assert aux.tombstone_overflowed is True

    def test_t1_f5_fail_closed_posture_on_overflow(self) -> None:
        shape = parse_join_sql(
            "SELECT c.region, SUM(o.amount) FROM orders o JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
        ).shape
        assert shape is not None
        empty_tables: dict[str, list[dict[str, Any]]] = {"orders": [], "customers": []}
        aux = JoinAuxState.from_tables(shape, empty_tables, max_tombstones=1)
        aux.tombstone_overflowed = True
        assert aux.is_pk_evicted("orders", "any_id") is True
        assert aux.is_pk_evicted("customers", 999) is True

    # F6 & F8: Public Service Containment & Response Headers
    def test_t1_f6_tuning_disabled_returns_503(self) -> None:
        app = create_app(trust_render_edge=False)
        client = TestClient(app)
        resp = client.post("/api/tuning", json={})
        assert resp.status_code == 503
        assert "Public tuning is temporarily disabled" in resp.json().get("detail", "")

    def test_t1_f6_normalize_preset_only_rejects_custom_422(self) -> None:
        app = create_app(trust_render_edge=False)
        client = TestClient(app)
        resp = client.post(
            "/api/normalize", json={"preset_id": "custom", "attributes": ["id"]}
        )
        assert resp.status_code == 422

    def test_t1_f6_supported_presets_succeed_200(self) -> None:
        app = create_app(trust_render_edge=False)
        client = TestClient(app)
        resp = client.post(
            "/api/normalize",
            json={"preset_id": "orders_2nf_lift", "dialect": "postgres"},
        )
        assert resp.status_code == 200
        assert "synthesis_3nf" in resp.json()

    def test_t1_f8_hardened_security_headers_present(self) -> None:
        app = create_app(trust_render_edge=False)
        client = TestClient(app)
        resp = client.get("/")
        assert resp.status_code == 200
        headers = resp.headers
        assert "content-security-policy" in headers
        assert headers.get("strict-transport-security") == "max-age=31536000"
        assert headers.get("cross-origin-opener-policy") == "same-origin"
        assert headers.get("x-content-type-options") == "nosniff"
        assert headers.get("x-frame-options") == "DENY"

    # F7: SQL DDL & Normal Forms Hardening
    def test_t1_f7_sanitize_sql_ident_valid(self) -> None:
        assert _sanitize_sql_ident("valid_name_1") == "valid_name_1"
        assert _sanitize_sql_ident("Customers") == "customers"

    def test_t1_f7_sanitize_sql_ident_rejects_symbols(self) -> None:
        with pytest.raises(ValueError, match="Unsupported SQL identifier"):
            _sanitize_sql_ident("drop table users;")

    def test_t1_f7_sql_column_type_allowlist_valid(self) -> None:
        assert (
            _infer_sql_column_type(
                "col", explicit_types={"col": "BIGINT"}, dialect="postgres"
            )
            == "BIGINT"
        )
        assert (
            _infer_sql_column_type(
                "col", explicit_types={"col": "VARCHAR(128)"}, dialect="postgres"
            )
            == "VARCHAR(128)"
        )

    def test_t1_f7_sql_column_type_allowlist_rejects_injection(self) -> None:
        with pytest.raises(ValueError, match="Unsupported explicit SQL column type"):
            _infer_sql_column_type(
                "col", explicit_types={"col": "INT; DROP TABLE x;"}, dialect="postgres"
            )

    def test_t1_f7_ddl_generation_rejects_case_collision(self) -> None:
        rel1 = RelationalSchema("Orders", attributes=frozenset({"id"}))
        rel2 = RelationalSchema("orders", attributes=frozenset({"id"}))
        with pytest.raises(ValueError, match="collide after case normalization"):
            generate_sql_ddl([rel1, rel2], dialect="postgres")

    # F9-F12: Product & Documentation Integrity
    def test_t1_f12_readme_licensed_evaluation_statement(self) -> None:
        readme_path = ROOT_DIR / "README.md"
        assert readme_path.is_file()
        content = readme_path.read_text(encoding="utf-8")
        assert "pip install -e" in content
        assert "Proprietary" in content or "Evaluation Only" in content


# =====================================================================
# TIER 2: Boundary Values & Negative Exception Cases (>= 5 cases)
# =====================================================================


class TestTier2BoundaryValuesAndNegatives:
    """Tier 2: Boundary condition limits and negative failure paths."""

    def test_t2_identifier_length_boundary_63_vs_64(self) -> None:
        # Max length is 63 characters
        valid_63 = "a" * 63
        assert _sanitize_sql_ident(valid_63) == valid_63

        invalid_64 = "a" * 64
        with pytest.raises(ValueError, match="Unsupported SQL identifier"):
            _sanitize_sql_ident(invalid_64)

    def test_t2_single_character_identifier(self) -> None:
        assert _sanitize_sql_ident("a") == "a"
        assert _sanitize_sql_ident("_") == "_"

    def test_t2_varchar_length_boundary_4000_vs_4001(self) -> None:
        assert (
            _infer_sql_column_type(
                "col", explicit_types={"col": "VARCHAR(4000)"}, dialect="postgres"
            )
            == "VARCHAR(4000)"
        )
        with pytest.raises(ValueError, match="Unsupported explicit SQL column type"):
            _infer_sql_column_type(
                "col", explicit_types={"col": "VARCHAR(4001)"}, dialect="postgres"
            )

    def test_t2_numeric_precision_boundary_38_vs_39(self) -> None:
        assert (
            _infer_sql_column_type(
                "col", explicit_types={"col": "NUMERIC(38, 2)"}, dialect="postgres"
            )
            == "NUMERIC(38, 2)"
        )
        with pytest.raises(ValueError, match="Unsupported explicit SQL column type"):
            _infer_sql_column_type(
                "col", explicit_types={"col": "NUMERIC(39, 2)"}, dialect="postgres"
            )

    def test_t2_request_payload_size_boundary_16kb(self) -> None:
        app = create_app(trust_render_edge=False)
        client = TestClient(app)

        # Body exceeding 16 KB (16,384 bytes) returns HTTP 413
        oversized = {
            "preset_id": "orders_2nf_lift",
            "dialect": "postgres",
            "extra": "x" * (MAX_REQUEST_BODY_BYTES + 10),
        }
        resp = client.post("/api/normalize", json=oversized)
        assert resp.status_code == 413
        assert "exceeds 16 KB limit" in resp.json().get("detail", "")

    def test_t2_zero_tombstone_budget_latches_immediately(self) -> None:
        shape = parse_join_sql(
            "SELECT c.region, SUM(o.amount) FROM orders o JOIN customers c ON o.customer_id = c.id GROUP BY c.region"
        ).shape
        assert shape is not None
        aux = JoinAuxState.from_tables(
            shape,
            {
                "orders": [{"id": 1, "customer_id": 1, "amount": 10}],
                "customers": [{"id": 1, "region": "us"}],
            },
            max_tombstones=0,
        )
        aux.evict_row("orders", 1)
        assert aux.tombstone_overflowed is True
        assert aux.is_pk_evicted("orders", 1) is True


# =====================================================================
# TIER 3: Pairwise Combinatorial Combinations
# =====================================================================


class TestTier3PairwiseCombinations:
    """Tier 3: Pairwise combinatorial combinations across dialects, presets, and mutations."""

    @pytest.mark.parametrize("preset", ["orders_2nf_lift", "supplier_bcnf_split"])
    @pytest.mark.parametrize("dialect", ["postgres", "mssql", "mysql"])
    def test_t3_pairwise_presets_cross_dialects(
        self, preset: str, dialect: str
    ) -> None:
        app = create_app(trust_render_edge=False)
        client = TestClient(app)

        resp = client.post(
            "/api/normalize", json={"preset_id": preset, "dialect": dialect}
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["preset_id"] == preset
        assert data["dialect"] == dialect
        assert "synthesis_3nf" in data
        assert "decomposition_bcnf" in data
        assert data["synthesis_3nf"]["ddl"]
        assert data["decomposition_bcnf"]["ddl"]

    @pytest.mark.parametrize("op", ["INSERT", "UPDATE", "DELETE"])
    @pytest.mark.parametrize("rel", ["orders", "customers", "regions"])
    def test_t3_pairwise_join_mutation_operations(self, op: str, rel: str) -> None:
        shape = parse_join_sql(
            "SELECT r.name, SUM(o.amount) FROM orders o "
            "JOIN customers c ON o.customer_id = c.id "
            "JOIN regions r ON c.region_id = r.id "
            "GROUP BY r.name"
        ).shape
        assert shape is not None
        aux = JoinAuxState.from_tables(
            shape,
            {
                "orders": [{"id": 1, "customer_id": 1, "amount": 10}],
                "customers": [{"id": 1, "region_id": 1}],
                "regions": [{"id": 1, "name": "North"}],
            },
        )
        if op == "INSERT":
            old, new = {}, {
                "id": 2,
                "customer_id": 1,
                "amount": 20,
                "region_id": 1,
                "name": "South",
            }
        elif op == "DELETE":
            old, new = {
                "id": 1,
                "customer_id": 1,
                "amount": 10,
                "region_id": 1,
                "name": "North",
            }, {}
        else:
            old = {
                "id": 1,
                "customer_id": 1,
                "amount": 10,
                "region_id": 1,
                "name": "North",
            }
            new = {
                "id": 1,
                "customer_id": 1,
                "amount": 25,
                "region_id": 1,
                "name": "North",
            }

        evt = WriteEvent(rel, old=old, new=new, explicit_operation=op)
        decision = certify_join_event(shape, evt, aux)
        assert decision.kind in (
            DecisionKind.PRESERVE,
            DecisionKind.REPAIR,
            DecisionKind.INVALIDATE,
        )


# =====================================================================
# TIER 4: Real-World Application Workload Scenarios
# =====================================================================


class TestTier4AppScenarios:
    """Tier 4: Realistic end-to-end multi-step system scenarios."""

    def test_t4_scenario_public_api_client_lifecycle(self) -> None:
        """Client navigates the public demo API lifecycle: inspects scenarios, runs execution,

        attempts tuning (503), requests normalization presets, and checks security headers.
        """
        app = create_app(trust_render_edge=False)
        client = TestClient(app)

        # 1. Fetch metadata & scenarios catalog
        scenarios_resp = client.get("/api/scenarios")
        assert scenarios_resp.status_code == 200
        scenarios = scenarios_resp.json()
        assert len(scenarios) >= 3

        # 2. Execute a live scenario run (e.g. live_revenue)
        run_resp = client.post(
            "/api/runs",
            json={"scenario_id": "live_revenue", "seed": 42, "dataset_size": 100},
        )
        assert run_resp.status_code == 200
        run_data = run_resp.json()
        assert run_data["summary"]["mismatch_count"] == 0
        assert len(run_data["boundaries"]) > 0

        # 3. Attempt public tuning (must receive 503)
        tune_resp = client.post("/api/tuning", json={"seed": 42})
        assert tune_resp.status_code == 503

        # 4. Request relational normalizer preset
        norm_resp = client.post(
            "/api/normalize",
            json={"preset_id": "orders_2nf_lift", "dialect": "postgres"},
        )
        assert norm_resp.status_code == 200
        norm_data = norm_resp.json()
        assert norm_data["is_2nf"] is True or norm_data["is_3nf"] is False

        # 5. Verify security headers were enforced throughout
        assert norm_resp.headers.get("x-content-type-options") == "nosniff"
        assert norm_resp.headers.get("strict-transport-security") == "max-age=31536000"

    def test_t4_scenario_multi_table_join_eviction_and_overflow(self) -> None:
        """Simulates high-volume join stream exceeding tombstone bounds, proving fail-closed

        safety without corrupted cache states.
        """
        shape = parse_join_sql(
            "SELECT c.region, SUM(o.amount) FROM orders o "
            "JOIN customers c ON o.customer_id = c.id "
            "GROUP BY c.region"
        ).shape
        assert shape is not None
        initial_tables: dict[str, list[dict[str, Any]]] = {
            "orders": [{"id": i, "customer_id": i, "amount": 10} for i in range(1, 11)],
            "customers": [{"id": i, "region": f"reg_{i % 3}"} for i in range(1, 11)],
        }
        aux = JoinAuxState.from_tables(
            shape, initial_tables, max_total_rows=5, max_tombstones=3
        )
        cache = rebuild_join_cache(shape, initial_tables, aux_state=aux)

        # Evict multiple rows beyond max_tombstones
        for i in range(1, 8):
            aux.evict_row("orders", i)

        # State must be safely latched in overflow
        assert aux.tombstone_overflowed is True

        # Process a subsequent mutation touching an evicted PK
        evt = WriteEvent(
            "orders",
            old={"id": 1, "customer_id": 1, "amount": 10},
            new={"id": 1, "customer_id": 1, "amount": 25},
            explicit_operation="UPDATE",
        )
        decision = process_join_event(shape, cache, evt, aux)
        # Because aux is in tombstone_overflowed, decision must fail-closed to INVALIDATE
        assert decision.kind == DecisionKind.INVALIDATE

    def test_t4_scenario_end_to_end_normal_forms_and_ddl_synthesis(self) -> None:
        """Pipeline from denormalized schema through 3NF synthesis to multi-dialect DDL."""
        schema = RelationalSchema(
            name="orders_denorm",
            attributes=frozenset(
                {"order_id", "customer_id", "customer_name", "region_id", "region_name"}
            ),
            functional_dependencies=frozenset(
                {
                    FunctionalDependency(
                        frozenset({"order_id"}), frozenset({"customer_id"})
                    ),
                    FunctionalDependency(
                        frozenset({"customer_id"}),
                        frozenset({"customer_name", "region_id"}),
                    ),
                    FunctionalDependency(
                        frozenset({"region_id"}), frozenset({"region_name"})
                    ),
                }
            ),
        )

        # 1. Classification
        report = classify_normal_form(schema)
        assert report.is_1nf is True
        assert report.is_3nf is False

        # 2. 3NF Synthesis
        tables_3nf = synthesize_3nf(schema)
        assert len(tables_3nf) >= 2

        # 3. DDL Generation across dialects
        for dialect in ("postgres", "mssql", "mysql"):
            ddl_res = generate_sql_ddl(tables_3nf, dialect=dialect)
            assert ddl_res.ddl_script
            assert len(ddl_res.table_order) == len(tables_3nf)
            assert "CREATE TABLE" in ddl_res.ddl_script
