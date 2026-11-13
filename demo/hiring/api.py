"""Bounded Render proxy. Cloud credentials never enter this app or the browser."""

from __future__ import annotations

import asyncio
import hmac
import os
from pathlib import Path
import time
from typing import Any, Literal

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
import httpx
from pydantic import BaseModel, ConfigDict, Field

CONTROLLER = "https://smplcache-ci-controller.vercel.app/api/demo"
WEB = Path(__file__).parent / "web"


class DemoCommand(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["start", "run", "stop"]
    id: str = Field(pattern=r"^[a-f0-9]{16}$")
    amount: str = Field(default="140.00", pattern=r"^\d{1,5}(\.\d{1,2})?$")


def router() -> APIRouter:
    routes = APIRouter()
    cached: dict[str, Any] = {}
    fetched_at = 0.0
    lock = asyncio.Lock()

    async def upstream(method: str, payload: dict[str, Any] | None = None) -> Any:
        token = os.environ.get("SMPLCACHE_DEMO_PROXY_TOKEN")
        if not token:
            raise HTTPException(503, "Hosted database demo is not configured.")
        try:
            async with httpx.AsyncClient(timeout=20, follow_redirects=False) as client:
                response = await client.request(
                    method,
                    CONTROLLER,
                    headers={"Authorization": f"Bearer {token}"},
                    json=payload,
                )
            if response.status_code == 409:
                raise HTTPException(
                    409, "Worker busy or unavailable; refresh its status."
                )
            if response.status_code not in (200, 202):
                raise HTTPException(503, "Hosted controller unavailable.")
            if len(response.content) > 300 * 1024:
                raise HTTPException(503, "Hosted report exceeds its size bound.")
            return response.json()
        except (httpx.HTTPError, ValueError):
            raise HTTPException(503, "Hosted controller unavailable.") from None

    @routes.get("/api/hiring")
    async def status() -> Any:
        nonlocal cached, fetched_at
        async with lock:
            if time.monotonic() - fetched_at >= 10 or not cached:
                cached = await upstream("GET")
                fetched_at = time.monotonic()
        return JSONResponse(cached, headers={"Cache-Control": "no-store"})

    @routes.post("/api/hiring")
    async def control(payload: DemoCommand, request: Request) -> Any:
        nonlocal fetched_at
        expected = os.environ.get("SMPLCACHE_DEMO_PRESENTER_TOKEN", "")
        supplied = request.headers.get("authorization", "").removeprefix("Bearer ")
        if not expected or not hmac.compare_digest(
            supplied.encode(), expected.encode()
        ):
            raise HTTPException(401, "Presenter key required.")
        if float(payload.amount) > 10000:
            raise HTTPException(422, "Amount must be between 0 and 10000.")
        result = await upstream("POST", payload.model_dump())
        fetched_at = 0
        return JSONResponse(
            result, status_code=202, headers={"Cache-Control": "no-store"}
        )

    @routes.get("/hiring", include_in_schema=False)
    @routes.get("/hiring/", include_in_schema=False)
    async def page() -> Any:
        return FileResponse(WEB / "index.html")

    @routes.get("/hiring/app.js", include_in_schema=False)
    async def script() -> Any:
        return FileResponse(WEB / "app.js", media_type="text/javascript")

    @routes.get("/hiring/style.css", include_in_schema=False)
    async def style() -> Any:
        return FileResponse(WEB / "style.css", media_type="text/css")

    return routes
