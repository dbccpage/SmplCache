"""Generate review-only patches against the audited checkout; never edit sources."""

from pathlib import Path
import difflib

ROOT = Path(__file__).resolve().parents[3]
OUT = Path(__file__).resolve().parent
changes = {}

p = ROOT / "demo/api/app.py"
old = p.read_text(encoding="utf-8")
s = old.replace(
    "import asyncio\n", "import asyncio\nimport base64\nimport hashlib\nimport re\n"
)
s = s.replace("MAX_CONCURRENT_RUNS = 8", "MAX_CONCURRENT_RUNS = 2")
s = s.replace(
    "RATE_LIMIT_MAX_REQUESTS = 120",
    "RATE_LIMIT_MAX_REQUESTS = 30\nMAX_RATE_LIMIT_CLIENTS = 4096",
)
s = s.replace(
    '        docs_url="/api/docs",\n        openapi_url="/api/openapi.json",',
    "        docs_url=None,\n        redoc_url=None,\n        openapi_url=None,",
)
s = s.replace(
    '        trust_render_edge = os.environ.get("RENDER") == "true"',
    '        trust_render_edge = os.environ.get("SMPLCACHE_TRUST_RENDER_EDGE") == "true"',
)
s = s.replace(
    "    run_semaphore = asyncio.Semaphore(MAX_CONCURRENT_RUNS)",
    """    # Submit at most two workers; requests do not queue behind a semaphore.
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
        return await asyncio.shield(future)""",
)
s = s.replace(
    """            bucket = [t for t in self._hits.get(client_key, []) if t >= cutoff]""",
    """            if client_key not in self._hits and len(self._hits) >= MAX_RATE_LIMIT_CLIENTS:
                self._hits = {
                    key: hits
                    for key, hits in self._hits.items()
                    if hits and hits[-1] >= cutoff
                }
                if len(self._hits) >= MAX_RATE_LIMIT_CLIENTS:
                    return False  # Saturation is fail-closed, with bounded memory.
            bucket = [t for t in self._hits.get(client_key, []) if t >= cutoff]""",
)
s = s.replace(
    """        try:
            async with run_semaphore:
                return await asyncio.to_thread(_execute_normalize, payload)""",
    """        # Emergency public containment: no caller-defined FD graphs or SQL parsing.
        if payload.preset_id == "custom" or payload.model_fields_set - {"preset_id", "dialect"}:
            raise HTTPException(
                status_code=422,
                detail="Public normalizer currently accepts preset_id and dialect only; use the local CLI for custom schemas.",
            )
        try:
            return await run_bounded(_execute_normalize, payload)""",
)
s = s.replace(
    """        client_host = request.client.host if request.client else "local"
        if trust_render_edge:
            candidate = request.headers.get("cf-connecting-ip", "")""",
    """        client_host = request.client.host if request.client else "local"
        if trust_render_edge:
            candidate = request.headers.get("cf-connecting-ip", "")""",
)
# Disable rather than pretending a to_thread timeout kills Python CPU work.
start = s.index(
    "        client_host = request.client.host",
    s.index("    async def api_tuning_run("),
)
end = s.index('\n    @application.post("/api/runs")', start)
s = s[:start] + """        raise HTTPException(
            status_code=503,
            detail="Public tuning is temporarily disabled; run smplcache tune locally.",
        )
""" + s[end:]
s = s.replace(
    """        async with run_semaphore:
            result = await asyncio.to_thread(execute_scenario_run, cfg)
        return result""",
    """        return await run_bounded(execute_scenario_run, cfg)""",
)
s = s.replace(
    """        chunks: list[bytes] = []
        size = 0
        async for chunk in request.stream():
            size += len(chunk)
            if size > MAX_REQUEST_BODY_BYTES:
                return JSONResponse(
                    status_code=413,
                    content={"detail": "Request payload exceeds 16 KB limit."},
                )
            chunks.append(chunk)
        # Starlette's cached request replays this bounded body to downstream code.
        request._body = b"".join(chunks)""",
    """        async def bounded_body() -> bytes:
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
            return JSONResponse(status_code=408, content={"detail": "Request body deadline exceeded."})
        except ValueError as exc:
            return JSONResponse(status_code=413, content={"detail": str(exc)})""",
)
# Hash current inline script bytes; no unsafe-inline scripts, preserving the one-pane build.
s = s.replace(
    """    return application


app = create_app()""",
    """    hashes: list[str] = []
    home = resolved_dist / "index.html"
    if home.is_file():
        html = home.read_text(encoding="utf-8")
        for inline in re.findall(r"<script(?:\\s[^>]*)?>([\\s\\S]*?)</script>", html):
            digest = base64.b64encode(hashlib.sha256(inline.encode("utf-8")).digest()).decode("ascii")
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
                headers = [(key, value) for key, value in headers if key.decode("latin-1").lower() not in names]
                headers.extend((key.encode("ascii"), value.encode("ascii")) for key, value in self.headers.items())
                message = {**message, "headers": headers}
            await send(message)
        await self.app(scope, receive, secured_send)


app = create_app()""",
)
assert s != old and "run_semaphore" not in s
changes["demo/api/app.py"] = (old, s)

p = ROOT / "smplcache/normal_forms.py"
old = p.read_text(encoding="utf-8")
s = old.replace(
    """    cleaned = re.sub(r"[^A-Za-z0-9_]", "_", str(name).strip())
    if not cleaned:
        return "col"
    if cleaned[0].isdigit():
        return f"t_{cleaned}"
    return cleaned.lower()""",
    """    cleaned = str(name).strip()
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", cleaned):
        raise ValueError(f"Unsupported SQL identifier: {name!r}; use 1-63 ASCII identifier characters")
    return cleaned.lower()""",
)
s = s.replace(
    """        raw_t = explicit_types[col_name].upper().strip()
        if dialect""",
    """        raw_t = explicit_types[col_name].upper().strip()
        # Types are SQL syntax, not bindable values. Never concatenate arbitrary text.
        simple = {"INT", "INTEGER", "BIGINT", "SMALLINT", "TEXT", "BOOLEAN", "BOOL", "DATE", "TIMESTAMP", "DATETIME2", "REAL", "FLOAT", "DOUBLE PRECISION", "VARCHAR", "CHARACTER VARYING", "CHAR VARYING"}
        sized = re.fullmatch(r"(N?VARCHAR|N?CHAR)\\(([1-9][0-9]{0,3})\\)", raw_t)
        numeric = re.fullmatch(r"(NUMERIC|DECIMAL)\\(([1-9][0-9]?),\\s*([0-9]{1,2})\\)", raw_t)
        if raw_t not in simple and not (sized and int(sized[2]) <= 4000) and not (numeric and 1 <= int(numeric[2]) <= 38 and int(numeric[3]) <= int(numeric[2])):
            raise ValueError(f"Unsupported explicit SQL column type: {raw_t!r}")
        if dialect""",
)
s = s.replace(
    """        return explicit_types[col_name]""", """        return raw_t""", 1
)
s = s.replace(
    """    table_meta: list[dict[str, Any]] = []
    for rel in relations:""",
    """    table_names = [_sanitize_sql_ident(rel.name) for rel in relations]
    if len(set(table_names)) != len(table_names):
        raise ValueError("SQL relation names collide after case normalization")
    for rel in relations:
        columns = [_sanitize_sql_ident(col) for col in rel.attributes]
        if len(set(columns)) != len(columns):
            raise ValueError("SQL attribute names collide after case normalization")
        if any(not (fd.determinant | fd.dependent) <= rel.attributes for fd in rel.functional_dependencies):
            raise ValueError("Functional dependency references unknown attributes")
    table_meta: list[dict[str, Any]] = []
    for rel in relations:""",
)
assert s != old
changes["smplcache/normal_forms.py"] = (old, s)

p = ROOT / "Dockerfile"
old = p.read_text(encoding="utf-8")
s = old.replace("RUN npm install", "RUN npm ci")
s = s.replace(
    "EXPOSE 8000",
    """RUN groupadd --system smplcache && useradd --system --gid smplcache --home-dir /app smplcache
USER smplcache
EXPOSE 8000""",
)
s = s.replace(
    '"uvicorn demo.api.app:app --host 0.0.0.0 --port ${PORT:-8000}"',
    '"exec uvicorn demo.api.app:app --host 0.0.0.0 --port ${PORT:-8000} --workers 1 --no-proxy-headers --limit-concurrency 32 --timeout-keep-alive 5 --timeout-graceful-shutdown 15"',
)
changes["Dockerfile"] = (old, s)

p = ROOT / "render.yaml"
old = p.read_text(encoding="utf-8")
s = old.replace("plan: free", "plan: 0.5c-512mb").replace(
    "autoDeploy: true", "autoDeployTrigger: checksPass"
)
s = s.replace(
    "startCommand: uvicorn demo.api.app:app --host 0.0.0.0 --port $PORT",
    "startCommand: uvicorn demo.api.app:app --host 0.0.0.0 --port $PORT --workers 1 --no-proxy-headers --limit-concurrency 32 --timeout-keep-alive 5 --timeout-graceful-shutdown 15",
)
s += """      # Fail closed to transport peer identity until edge-header overwrite is verified.
      - key: SMPLCACHE_TRUST_RENDER_EDGE
        value: "false"
"""
changes["render.yaml"] = (old, s)

whole = []
for name, (old, new) in changes.items():
    patch = "".join(
        difflib.unified_diff(
            old.splitlines(True),
            new.splitlines(True),
            fromfile="a/" + name,
            tofile="b/" + name,
        )
    )
    (OUT / (name.replace("/", "__") + ".patch")).write_text(
        patch, encoding="utf-8", newline="\n"
    )
    whole.append(patch)
(OUT / "containment.patch").write_text("".join(whole), encoding="utf-8", newline="\n")
print("Wrote review patches for", ", ".join(changes))
