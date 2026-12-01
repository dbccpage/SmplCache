# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""
FastAPI application exposing bounded, self-contained SmplCache Live scenario runs
and serving the compiled frontend bundle.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import re
from dataclasses import asdict
import ipaddress
import os
from pathlib import Path
import threading
import time
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import (
    FileResponse,
    HTMLResponse,
    JSONResponse,
    PlainTextResponse,
)
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, field_validator

from demo.hiring.api import router as hiring_router

from demo.scenarios.runner import (
    ALLOWED_AUX_CAPACITIES,
    ALLOWED_DATASET_SIZES,
    SCENARIO_CATALOG,
    ScenarioConfig,
    execute_scenario_run,
    get_scenarios_metadata,
    get_version_metadata,
)
from smplcache.cli import _inspect_sql_ast_doctor, _parse_fds_from_raw, _shape_from_dict
from smplcache.normal_forms import (
    RelationalSchema,
    candidate_keys,
    classify_normal_form,
    decompose_bcnf,
    detect_fd_redundant_group_cols,
    extract_schema_foreign_keys,
    extract_schema_primary_keys,
    generate_sql_ddl,
    minimal_cover,
    synthesize_3nf,
    tableau_chase,
)
from smplcache.smplcache import normalize_relation
from smplcache.tuning import vendored_engine_sha256
from smplcache.tuning.experiments import (
    HAS_NUMPY,
    generate_day,
    run_baselines,
    run_e1,
    run_e2,
    run_e3,
    run_e4,
    run_e5,
)

MAX_REQUEST_BODY_BYTES = 16 * 1024
MAX_CONCURRENT_RUNS = 2
RATE_LIMIT_WINDOW_SECONDS = 60.0
RATE_LIMIT_MAX_REQUESTS = 30
MAX_RATE_LIMIT_CLIENTS = 4096

NORMALIZE_PRESETS: dict[str, dict[str, Any]] = {
    "orders_2nf_lift": {
        "preset_id": "orders_2nf_lift",
        "label": "2NF Transitive Dependency (Orders -> Customers -> Regions)",
        "relation_name": "orders_denorm",
        "attributes": [
            "order_id",
            "customer_id",
            "customer_tier",
            "region_id",
            "region_name",
            "status",
            "amount_cents",
        ],
        "functional_dependencies": [
            "order_id -> customer_id, status, amount_cents",
            "customer_id -> customer_tier, region_id",
            "region_id -> region_name",
        ],
        "query_sql": (
            "SELECT customer_id, customer_tier, SUM(amount_cents) "
            "FROM orders_denorm WHERE LOWER(status) = 'paid' "
            "GROUP BY customer_id, customer_tier"
        ),
        "lossy_split": [
            ["order_id", "region_name", "amount_cents"],
            ["customer_id", "customer_tier", "region_id", "region_name", "status"],
        ],
    },
    "supplier_bcnf_split": {
        "preset_id": "supplier_bcnf_split",
        "label": "3NF vs. BCNF Overlapping Candidate Keys (Supplier Parts)",
        "relation_name": "supplier_parts",
        "attributes": ["supplier_id", "supplier_name", "part_id", "quantity"],
        "functional_dependencies": [
            "supplier_id, part_id -> quantity, supplier_name",
            "supplier_name, part_id -> quantity, supplier_id",
            "supplier_name -> supplier_id",
        ],
        "query_sql": (
            "SELECT supplier_name, supplier_id, SUM(quantity) "
            "FROM supplier_parts GROUP BY supplier_name, supplier_id"
        ),
        "lossy_split": [
            ["supplier_id", "quantity"],
            ["supplier_name", "part_id", "quantity"],
        ],
    },
}


class NormalizeRequestPayload(BaseModel):
    """
    Bounded request payload for `POST /api/normalize`.
    """

    model_config = ConfigDict(extra="forbid")

    preset_id: Literal["orders_2nf_lift", "supplier_bcnf_split", "custom"] = (
        "orders_2nf_lift"
    )
    dialect: Literal["postgres", "mssql", "mysql"] = "postgres"
    relation_name: str = Field(default="orders_denorm", min_length=1, max_length=64)
    attributes: list[str] = Field(default_factory=list, max_length=24)
    functional_dependencies: list[str] = Field(default_factory=list, max_length=32)
    query_sql: str | None = Field(default=None, max_length=1024)
    lossy_split: list[list[str]] | None = Field(default=None, max_length=8)


def _execute_normalize(payload: NormalizeRequestPayload) -> dict[str, Any]:
    preset = NORMALIZE_PRESETS.get(payload.preset_id)
    if payload.preset_id != "custom" and preset is not None and not payload.attributes:
        rel_name = normalize_relation(preset["relation_name"])
        raw_attrs = list(preset["attributes"])
        raw_fds = list(preset["functional_dependencies"])
        query_sql = payload.query_sql or preset.get("query_sql")
        lossy_split = payload.lossy_split or preset.get("lossy_split")
    else:
        rel_name = normalize_relation(payload.relation_name)
        raw_attrs = [
            str(a).strip().lower() for a in payload.attributes if str(a).strip()
        ]
        raw_fds = list(payload.functional_dependencies)
        query_sql = payload.query_sql
        lossy_split = payload.lossy_split

    for raw_fd in raw_fds:
        if isinstance(raw_fd, str) and raw_fd.strip():
            if "->" not in raw_fd:
                raise ValueError(
                    f"Invalid functional dependency {raw_fd!r}: must contain '->'."
                )
            lhs_part, rhs_part = raw_fd.split("->", 1)
            lhs_cols = [c.strip() for c in lhs_part.split(",") if c.strip()]
            rhs_cols = [c.strip() for c in rhs_part.split(",") if c.strip()]
            if not lhs_cols or not rhs_cols:
                raise ValueError(
                    f"Invalid functional dependency {raw_fd!r}: determinant and dependent must be non-empty."
                )

    fds = _parse_fds_from_raw(raw_fds)
    attr_set = {a.strip().lower() for a in raw_attrs if a.strip()}
    for fd in fds:
        attr_set.update(fd.determinant | fd.dependent)

    if not attr_set:
        raise ValueError("At least one attribute is required for normalization.")

    schema = RelationalSchema(
        name=rel_name or "relation",
        attributes=frozenset(attr_set),
        functional_dependencies=tuple(fds),
    )

    min_cov = minimal_cover(schema.functional_dependencies)
    cks = candidate_keys(schema)
    nf_rep = classify_normal_form(schema)
    tables_3nf = synthesize_3nf(schema)
    bcnf_res = decompose_bcnf(schema)
    chase_3nf = tableau_chase(schema, [t.attributes for t in tables_3nf])
    chase_bcnf = tableau_chase(schema, [t.attributes for t in bcnf_res.tables])
    ddl_3nf = generate_sql_ddl(tables_3nf, dialect=payload.dialect).ddl_script
    ddl_bcnf = generate_sql_ddl(bcnf_res.tables, dialect=payload.dialect).ddl_script

    lossy_chase_info: dict[str, Any] | None = None
    if lossy_split:
        lossy_sets = [
            frozenset(str(c).strip().lower() for c in sub if str(c).strip())
            for sub in lossy_split
            if sub
        ]
        if lossy_sets and frozenset().union(*lossy_sets) == schema.attributes:
            lossy_chase = tableau_chase(schema, lossy_sets)
            lossy_chase_info = {
                "sub_relations": [sorted(s) for s in lossy_sets],
                "is_lossless": lossy_chase.is_lossless,
                "counterexample": lossy_chase.counterexample,
            }

    doctor_info: dict[str, Any] = {
        "query_sql": query_sql,
        "non_sargable": [],
        "implicit_conversions": [],
        "fd_redundant_group_cols": [],
        "reduced_group_cols": [],
    }
    if isinstance(query_sql, str) and query_sql.strip():
        shape_obj = _shape_from_dict(
            {"name": "inspector_query", "relation": schema.name, "query": query_sql}
        )
        ns_list, ic_list = _inspect_sql_ast_doctor(
            query_sql, "inspector_query", schema.name, {}
        )
        doctor_info["non_sargable"] = ns_list
        doctor_info["implicit_conversions"] = ic_list
        if shape_obj.group_cols and schema.functional_dependencies:
            red_rep = detect_fd_redundant_group_cols(
                shape_obj, schema.functional_dependencies
            )
            doctor_info["fd_redundant_group_cols"] = list(red_rep.redundant_group_cols)
            doctor_info["reduced_group_cols"] = list(red_rep.minimal_group_cols)

    return {
        "preset_id": payload.preset_id,
        "dialect": payload.dialect,
        "relation": schema.name,
        "attributes": sorted(schema.attributes),
        "minimal_cover": [fd.format() for fd in min_cov],
        "candidate_keys": [sorted(k) for k in cks],
        "highest_normal_form": nf_rep.highest_normal_form,
        "is_1nf": nf_rep.is_1nf,
        "is_2nf": nf_rep.is_2nf,
        "is_3nf": nf_rep.is_3nf,
        "is_eknf": nf_rep.is_eknf,
        "is_bcnf": nf_rep.is_bcnf,
        "violations": list(nf_rep.violations),
        "synthesis_3nf": {
            "tables": [
                {
                    "name": t.name,
                    "attributes": sorted(t.attributes),
                    "candidate_keys": [sorted(k) for k in candidate_keys(t)],
                }
                for t in tables_3nf
            ],
            "is_lossless": chase_3nf.is_lossless,
            "chase_steps": len(chase_3nf.steps),
            "counterexample": chase_3nf.counterexample,
            "ddl": ddl_3nf,
            "primary_keys": extract_schema_primary_keys(
                ddl_3nf, dialect=payload.dialect
            ),
            "foreign_keys": [
                asdict(fk)
                for fk in extract_schema_foreign_keys(ddl_3nf, dialect=payload.dialect)
            ],
        },
        "decomposition_bcnf": {
            "tables": [
                {
                    "name": t.name,
                    "attributes": sorted(t.attributes),
                    "candidate_keys": [sorted(k) for k in candidate_keys(t)],
                }
                for t in bcnf_res.tables
            ],
            "is_lossless": chase_bcnf.is_lossless,
            "is_dependency_preserving": bcnf_res.is_dependency_preserving,
            "lost_dependencies": [fd.format() for fd in bcnf_res.lost_dependencies],
            "chase_steps": len(chase_bcnf.steps),
            "counterexample": chase_bcnf.counterexample,
            "ddl": ddl_bcnf,
            "primary_keys": extract_schema_primary_keys(
                ddl_bcnf, dialect=payload.dialect
            ),
            "foreign_keys": [
                asdict(fk)
                for fk in extract_schema_foreign_keys(ddl_bcnf, dialect=payload.dialect)
            ],
        },
        "lossy_comparison": lossy_chase_info,
        "doctor": doctor_info,
    }


class TuningRequestPayload(BaseModel):
    """
    Bounded request payload for `POST /api/tuning` and `POST /api/tune`.
    """

    model_config = ConfigDict(extra="forbid")

    seed: int = Field(default=1, ge=1, le=999999)
    writes: int = Field(default=200, ge=20, le=2000)
    sections: list[Literal["baselines", "e1", "e2", "e3", "e4", "e5"]] = Field(
        default=["baselines", "e4", "e5"], max_length=6
    )
    min_max_window_k: int = Field(default=16, ge=1, le=256)
    ddl_sql: str | None = Field(default=None, max_length=8192)


def _execute_tuning(payload: TuningRequestPayload) -> dict[str, Any]:
    wanted = set(payload.sections or ["baselines", "e4", "e5"])
    rows_per_tbl = min(100, max(20, payload.writes // 2))
    day = generate_day(
        seed=payload.seed,
        writes=payload.writes,
        rows_per_table=rows_per_tbl,
    )
    base = run_baselines(day)
    plain = base.pop("_plain")

    sections_out: dict[str, Any] = {}
    total_oracle_mismatches = int(plain.oracle_mismatches)
    all_receipt_chains_intact = True

    if "baselines" in wanted:
        sections_out["baselines"] = base
    if "e1" in wanted and HAS_NUMPY:
        e1_res = run_e1(day, plain, window_ops=max(50, payload.writes // 2))
        sections_out["e1"] = e1_res
        all_receipt_chains_intact = all_receipt_chains_intact and bool(
            e1_res.get("receipt_chain_intact", True)
        )
        total_oracle_mismatches += sum(
            int(r.get("oracle_mismatches", 0)) for r in e1_res.get("static_rows", [])
        )
    if "e2" in wanted:
        e2_res = run_e2(day, budget=6)
        sections_out["e2"] = e2_res
        all_receipt_chains_intact = all_receipt_chains_intact and bool(
            e2_res.get("receipt_chain_intact", True)
        )
        total_oracle_mismatches += sum(
            int(r.get("oracle_mismatches", 0)) for r in e2_res.get("rows", [])
        )
    if "e3" in wanted:
        e3_res = run_e3(day, cap=5)
        sections_out["e3"] = e3_res
        all_receipt_chains_intact = all_receipt_chains_intact and bool(
            e3_res.get("receipt_chain_intact", True)
        )
        total_oracle_mismatches += sum(
            int(r.get("oracle_mismatches", 0)) for r in e3_res.get("rows", [])
        )
    if "e4" in wanted:
        e4_res = run_e4(day, plain, min_max_window_k=payload.min_max_window_k)
        sections_out["e4"] = e4_res
        all_receipt_chains_intact = all_receipt_chains_intact and bool(
            e4_res.get("receipt_chain_intact", True)
        )
        for sug in e4_res.get("suggestions", []):
            ev = sug.get("verdict", {}).get("evidence", {})
            total_oracle_mismatches += int(ev.get("oracle_mismatches", 0))
    if "e5" in wanted:
        sections_out["e5"] = run_e5(day, plain, cap=5)

    ddl_meta: dict[str, Any] | None = None
    if isinstance(payload.ddl_sql, str) and payload.ddl_sql.strip():
        ddl_meta = {
            "primary_keys": extract_schema_primary_keys(payload.ddl_sql),
            "foreign_keys": [
                asdict(fk) for fk in extract_schema_foreign_keys(payload.ddl_sql)
            ],
        }

    result: dict[str, Any] = {
        "seed": payload.seed,
        "writes": day.writes,
        "reads": day.reads,
        "min_max_window_k": payload.min_max_window_k,
        "engine_sha256": vendored_engine_sha256(),
        "total_oracle_mismatches": total_oracle_mismatches,
        "all_receipt_chains_intact": all_receipt_chains_intact,
        "sections": sections_out,
        "ddl_metadata": ddl_meta,
    }
    result.update(sections_out)
    return result


class RunRequestPayload(BaseModel):
    """
    Strictly allowlisted request payload for `POST /api/runs`.
    Rejects unknown fields, arbitrary SQL, or out-of-range parameters.
    """

    model_config = ConfigDict(extra="forbid")

    scenario_id: Literal[
        "live_revenue", "customers_and_regions", "missing_evidence"
    ] = "live_revenue"
    seed: int = Field(default=42, ge=1, le=999999)
    dataset_size: int = Field(default=1000)
    aux_max_total_rows: int | None = Field(default=None)
    max_steps: int | None = Field(default=None, ge=1, le=10)
    evidence_mode: Literal["standard", "remove_required_evidence"] = "standard"
    defer_rebuild: bool = False

    @field_validator("dataset_size")
    @classmethod
    def _validate_dataset_size(cls, v: int) -> int:
        if v not in ALLOWED_DATASET_SIZES:
            raise ValueError(
                f"dataset_size must be one of {list(ALLOWED_DATASET_SIZES)}, got {v}"
            )
        return v

    @field_validator("aux_max_total_rows")
    @classmethod
    def _validate_aux_cap(cls, v: int | None) -> int | None:
        if v not in ALLOWED_AUX_CAPACITIES:
            raise ValueError(
                f"aux_max_total_rows must be one of {list(ALLOWED_AUX_CAPACITIES)}, got {v}"
            )
        return v


class _ProcessRateLimiter:
    """
    Lightweight process-local rate limiter per client IP.
    """

    def __init__(self, window_seconds: float, max_requests: int) -> None:
        self.window_seconds = window_seconds
        self.max_requests = max_requests
        self._lock = threading.Lock()
        self._hits: dict[str, list[float]] = {}

    def allow(self, client_key: str) -> bool:
        now = time.monotonic()
        cutoff = now - self.window_seconds
        with self._lock:
            if (
                client_key not in self._hits
                and len(self._hits) >= MAX_RATE_LIMIT_CLIENTS
            ):
                self._hits = {
                    key: hits
                    for key, hits in self._hits.items()
                    if hits and hits[-1] >= cutoff
                }
                if len(self._hits) >= MAX_RATE_LIMIT_CLIENTS:
                    return False  # Saturation is fail-closed, with bounded memory.
            bucket = [t for t in self._hits.get(client_key, []) if t >= cutoff]
            if len(bucket) >= self.max_requests:
                self._hits[client_key] = bucket
                return False
            bucket.append(now)
            self._hits[client_key] = bucket
            return True


def create_app(
    web_dist_dir: Path | None = None, *, trust_render_edge: bool | None = None
) -> FastAPI:
    if trust_render_edge is None:
        trust_render_edge = os.environ.get("SMPLCACHE_TRUST_RENDER_EDGE") == "true"
    application = FastAPI(
        title="SmplCache Live API",
        description=(
            "Keep dashboards correct without rerunning every query after every write. "
            "Self-contained deterministic execution and independent SQLite verification."
        ),
        version="1.0.0",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )

    application.include_router(hiring_router())

    # Submit at most two workers; requests do not queue behind a semaphore.
    run_slots = threading.BoundedSemaphore(MAX_CONCURRENT_RUNS)

    async def run_bounded(function: Any, argument: Any) -> Any:
        if not run_slots.acquire(blocking=False):
            raise HTTPException(status_code=503, detail="Demo busy; retry later.")

        def worker() -> Any:
            try:
                return function(argument)
            finally:
                # Cancellation of the HTTP request must not release a running job's slot.
                run_slots.release()

        try:
            future = asyncio.get_running_loop().run_in_executor(None, worker)
        except BaseException:
            run_slots.release()
            raise
        return await asyncio.shield(future)

    rate_limiter = _ProcessRateLimiter(
        window_seconds=RATE_LIMIT_WINDOW_SECONDS,
        max_requests=RATE_LIMIT_MAX_REQUESTS,
    )

    resolved_dist = (
        web_dist_dir
        if web_dist_dir is not None
        else Path(__file__).resolve().parent.parent / "web" / "dist"
    )

    @application.middleware("http")
    async def _security_and_size_guard(request: Request, call_next: Any) -> Any:
        content_length = request.headers.get("content-length")
        if content_length is not None:
            try:
                length = int(content_length)
                if length < 0:
                    raise ValueError("negative content length")
                if length > MAX_REQUEST_BODY_BYTES:
                    return JSONResponse(
                        status_code=413,
                        content={"detail": "Request payload exceeds 16 KB limit."},
                    )
            except ValueError:
                return JSONResponse(
                    status_code=400,
                    content={"detail": "Invalid Content-Length header."},
                )

        async def bounded_body() -> bytes:
            chunks: list[bytes] = []
            size = 0
            async for chunk in request.stream():
                size += len(chunk)
                if size > MAX_REQUEST_BODY_BYTES:
                    raise ValueError("Request payload exceeds 16 KB limit.")
                chunks.append(chunk)
            return b"".join(chunks)

        try:
            request._body = await asyncio.wait_for(bounded_body(), timeout=5.0)
        except asyncio.TimeoutError:
            return JSONResponse(
                status_code=408, content={"detail": "Request body deadline exceeded."}
            )
        except ValueError as exc:
            return JSONResponse(status_code=413, content={"detail": str(exc)})
        response = await call_next(request)
        if request.url.path.startswith("/api/"):
            response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        return response

    @application.get("/healthz")
    async def healthz() -> dict[str, Any]:
        ver = get_version_metadata()
        return {
            "status": "ok",
            "service": "smplcache-live",
            "api_version": ver["api_version"],
            "app_commit": ver["app_commit"],
            "engine_commit": ver["engine_commit"],
        }

    @application.get("/api/version")
    async def api_version() -> dict[str, Any]:
        return get_version_metadata()

    @application.get("/api/scenarios")
    async def api_scenarios() -> dict[str, Any]:
        return get_scenarios_metadata()

    @application.get("/api/normalize/presets")
    async def api_normalize_presets() -> dict[str, Any]:
        return {"presets": list(NORMALIZE_PRESETS.values())}

    @application.post("/api/normalize")
    async def api_normalize(
        payload: NormalizeRequestPayload, request: Request
    ) -> dict[str, Any]:
        client_host = request.client.host if request.client else "local"
        if trust_render_edge:
            candidate = request.headers.get("cf-connecting-ip", "")
            try:
                client_host = str(ipaddress.ip_address(candidate))
            except ValueError:
                client_host = "render-unknown-client"
        if not rate_limiter.allow(client_host):
            raise HTTPException(
                status_code=429,
                detail="Rate limit exceeded for /api/normalize; please wait briefly.",
            )
        # Emergency public containment: no caller-defined FD graphs or SQL parsing.
        if payload.preset_id == "custom" or payload.model_fields_set - {
            "preset_id",
            "dialect",
        }:
            raise HTTPException(
                status_code=422,
                detail="Public normalizer currently accepts preset_id and dialect only; use the local CLI for custom schemas.",
            )
        try:
            return await run_bounded(_execute_normalize, payload)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    @application.get("/api/tuning")
    @application.get("/api/tuning/presets")
    async def api_tuning_metadata() -> dict[str, Any]:
        return {
            "available_sections": ["baselines", "e1", "e2", "e3", "e4", "e5"],
            "defaults": {
                "seed": 1,
                "writes": 200,
                "sections": ["baselines", "e4", "e5"],
                "min_max_window_k": 16,
            },
            "engine_sha256": vendored_engine_sha256(),
        }

    @application.post("/api/tuning")
    @application.post("/api/tune")
    async def api_tuning_run(
        payload: TuningRequestPayload, request: Request
    ) -> dict[str, Any]:
        raise HTTPException(
            status_code=503,
            detail="Public tuning is temporarily disabled; run smplcache tune locally.",
        )

    @application.post("/api/runs")
    async def api_runs(payload: RunRequestPayload, request: Request) -> dict[str, Any]:
        client_host = request.client.host if request.client else "local"
        if trust_render_edge:
            # Render's public Cloudflare edge replaces this header. Never use
            # X-Forwarded-For: it can contain caller-supplied addresses.
            candidate = request.headers.get("cf-connecting-ip", "")
            try:
                client_host = str(ipaddress.ip_address(candidate))
            except ValueError:
                client_host = "render-unknown-client"
        if not rate_limiter.allow(client_host):
            raise HTTPException(
                status_code=429,
                detail="Rate limit exceeded for /api/runs; please wait briefly.",
            )

        if payload.scenario_id not in SCENARIO_CATALOG:
            raise HTTPException(status_code=422, detail="Unsupported scenario_id")

        cfg = ScenarioConfig(
            scenario_id=payload.scenario_id,
            seed=payload.seed,
            dataset_size=payload.dataset_size,
            aux_max_total_rows=payload.aux_max_total_rows,
            max_steps=payload.max_steps,
            evidence_mode=payload.evidence_mode,
            defer_rebuild=payload.defer_rebuild,
        )
        return await run_bounded(execute_scenario_run, cfg)

    @application.api_route(
        "/api/{unmatched_path:path}",
        methods=["GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"],
        include_in_schema=False,
    )
    async def api_not_found(unmatched_path: str) -> JSONResponse:
        return JSONResponse(
            status_code=404,
            content={"detail": f"API endpoint '/api/{unmatched_path}' not found."},
        )

    @application.get("/robots.txt", include_in_schema=False)
    async def robots_txt() -> PlainTextResponse:
        return PlainTextResponse(
            content="User-agent: *\nAllow: /\nAllow: /lab/\nDisallow: /api/\n",
            status_code=200,
        )

    @application.get("/llms.txt", include_in_schema=False)
    async def llms_txt() -> PlainTextResponse:
        return PlainTextResponse(
            content=(
                "# SmplCache Live\n\n"
                "> Deterministic, fail-closed incremental SQL cache maintenance and "
                "relational schema normalizer (1NF/2NF/3NF/BCNF + Tableau Chase).\n\n"
                "- [Overview](https://smplcache.anomalon.com/): Interactive 3-move SQL cache maintenance overview.\n"
                "- [Full Lab](https://smplcache.anomalon.com/lab/): Multi-scenario walkthrough, AST allowlist inspector, and 3NF/BCNF Schema Normalizer.\n"
                "- [Source Repository](https://github.com/dbccpage/smplcache): Source-available Python implementation and test suite.\n"
            ),
            status_code=200,
        )

    assets_dir = resolved_dist / "assets"
    if assets_dir.is_dir():
        application.mount(
            "/assets",
            StaticFiles(directory=str(assets_dir)),
            name="static_assets",
        )

    @application.get("/{full_path:path}", include_in_schema=False)
    async def serve_spa(full_path: str) -> Any:
        if full_path.startswith("api/"):
            return JSONResponse(
                status_code=404,
                content={"detail": f"API endpoint '/{full_path}' not found."},
            )
        if resolved_dist.is_dir():
            if full_path:
                candidate = (resolved_dist / full_path).resolve()
                if candidate.is_relative_to(resolved_dist.resolve()):
                    if candidate.is_file():
                        return FileResponse(str(candidate))
                    if (candidate / "index.html").is_file():
                        return FileResponse(str(candidate / "index.html"))
            index_file = resolved_dist / "index.html"
            if index_file.is_file():
                return FileResponse(str(index_file))

        return HTMLResponse(
            content=(
                "<!doctype html><html lang='en'><head><meta charset='utf-8'>"
                "<title>SmplCache Live</title></head><body>"
                "<h1>SmplCache Live</h1>"
                "<p>Keep dashboards correct without rerunning every query after every write.</p>"
                "<p>API is active at <a href='/api/scenarios'>/api/scenarios</a> "
                "and <a href='/healthz'>/healthz</a>.</p>"
                "</body></html>"
            ),
            status_code=200,
        )

    hashes: list[str] = []
    home = resolved_dist / "index.html"
    if home.is_file():
        html = home.read_text(encoding="utf-8")
        for inline in re.findall(r"<script(?:\s[^>]*)?>([\s\S]*?)</script>", html):
            digest = base64.b64encode(
                hashlib.sha256(inline.encode("utf-8")).digest()
            ).decode("ascii")
            hashes.append(f"'sha256-{digest}'")
    csp = (
        "default-src 'self'; script-src 'self' " + " ".join(hashes) + "; "
        "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; "
        "font-src 'self' https://fonts.gstatic.com; img-src 'self' data:; "
        "connect-src 'self'; object-src 'none'; base-uri 'none'; "
        "frame-ancestors 'none'; form-action 'self'"
    )
    application.add_middleware(_SecurityHeadersMiddleware, csp=csp)
    return application


class _SecurityHeadersMiddleware:
    def __init__(self, app: Any, csp: str) -> None:
        self.app = app
        self.headers = {
            "content-security-policy": csp,
            "strict-transport-security": "max-age=31536000",
            "permissions-policy": "camera=(), microphone=(), geolocation=()",
            "cross-origin-opener-policy": "same-origin",
            "referrer-policy": "strict-origin-when-cross-origin",
            "x-content-type-options": "nosniff",
            "x-frame-options": "DENY",
        }

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        async def secured_send(message: Any) -> None:
            if message["type"] == "http.response.start":
                headers = list(message.get("headers", []))
                names = set(self.headers)
                headers = [
                    (key, value)
                    for key, value in headers
                    if key.decode("latin-1").lower() not in names
                ]
                headers.extend(
                    (key.encode("ascii"), value.encode("ascii"))
                    for key, value in self.headers.items()
                )
                message = {**message, "headers": headers}
            await send(message)

        await self.app(scope, receive, secured_send)


app = create_app()
