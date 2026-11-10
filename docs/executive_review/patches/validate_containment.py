"""Apply review patches to a disposable copy and test containment contracts."""

from pathlib import Path
import json
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[3]
PATCH = Path(__file__).with_name("containment.patch")
PROBES = r"""
import importlib, json, threading
from pathlib import Path
from fastapi.testclient import TestClient
from smplcache.normal_forms import RelationalSchema, generate_sql_ddl
api = importlib.import_module("demo.api.app")
print("imports ready", file=__import__("sys").stderr, flush=True)
limiter = api._ProcessRateLimiter(60, 30)
for i in range(5000): limiter.allow(str(i))
assert len(limiter._hits) == 4096
assert not limiter.allow("new-client")
client = TestClient(api.create_app(trust_render_edge=False))
assert client.post("/api/normalize", json={"preset_id":"custom", "attributes":["a"]}).status_code == 422
assert client.post("/api/normalize", json={"preset_id":"orders_2nf_lift", "query_sql":"SELECT 1"}).status_code == 422
print("normalizer rejection probes ready", file=__import__("sys").stderr, flush=True)
for preset in api.NORMALIZE_PRESETS:
 for dialect in ("postgres", "mysql", "mssql"):
  print(preset, dialect, file=__import__("sys").stderr, flush=True)
  response = client.post("/api/normalize", json={"preset_id":preset,"dialect":dialect})
  assert response.status_code == 200, response.text
assert client.post("/api/tuning", json={}).status_code == 503
for path in ("/", "/api/not-found"):
 response = client.get(path)
 for header in ("content-security-policy","strict-transport-security","permissions-policy","cross-origin-opener-policy"):
  assert header in response.headers
assert client.post("/api/runs", content=b"x"*17000).status_code == 413
for schema in (
 RelationalSchema("x", ["id"], column_types={"id":"INTEGER); DROP TABLE victim; --"}),
 RelationalSchema("a-b", ["id"]),
 RelationalSchema("x", ["A", "a"]),
):
 try: generate_sql_ddl([schema])
 except ValueError: pass
 else: raise AssertionError("unsafe DDL accepted")
try: generate_sql_ddl([RelationalSchema("x", ["id"]),RelationalSchema("X", ["id"])])
except ValueError: pass
else: raise AssertionError("table collision accepted")
assert "NUMERIC(12, 2)" in generate_sql_ddl([RelationalSchema("x", ["amount"], column_types={"amount":"NUMERIC(12, 2)"})]).ddl_script
# Exercise shared capacity; the third request must not wait in a queue.
started = threading.Barrier(3)
release = threading.Event()
def fake_run(cfg):
 started.wait(timeout=5)
 assert release.wait(timeout=5)
 return {}
api.execute_scenario_run = fake_run
app = api.create_app(trust_render_edge=False)
results = []
def request():
 with TestClient(app) as c: results.append(c.post("/api/runs",json={}).status_code)
threads = [threading.Thread(target=request) for _ in range(2)]
for thread in threads: thread.start()
started.wait(timeout=5)
with TestClient(app) as c: assert c.post("/api/runs",json={}).status_code == 503
release.set()
for thread in threads: thread.join(timeout=5)
assert results == [200,200], results
import asyncio
async def slow_body_probe():
 messages = []
 async def receive():
  await asyncio.sleep(10)
  return {"type":"http.request", "body":b"", "more_body":False}
 async def send(message): messages.append(message)
 scope = {"type":"http", "asgi":{"version":"3.0"}, "http_version":"1.1", "method":"POST", "scheme":"http", "path":"/api/runs", "raw_path":b"/api/runs", "query_string":b"", "headers":[], "client":("127.0.0.1",1234), "server":("test",80)}
 await asyncio.wait_for(api.create_app(trust_render_edge=False)(scope,receive,send),7)
 assert any(message.get("status") == 408 for message in messages)
asyncio.run(slow_body_probe())
print(json.dumps({"containment_probes":"passed","preset_dialect_combinations":6,"rate_client_cap":4096,"work_slot_rejection":"passed","ddl_rejection_cases":4,"slow_body_deadline":"passed"}))
"""

subprocess.run(["git", "apply", "--check", str(PATCH)], cwd=ROOT, check=True)
with tempfile.TemporaryDirectory(
    prefix="smplcache-security-review-", dir=ROOT.parent
) as scratch:
    copied = Path(scratch).resolve()
    assert copied.parent == ROOT.parent.resolve() and copied.name.startswith(
        "smplcache-security-review-"
    )
    shutil.copytree(
        ROOT / "smplcache",
        copied / "smplcache",
        ignore=shutil.ignore_patterns("__pycache__"),
    )
    shutil.copytree(
        ROOT / "demo",
        copied / "demo",
        ignore=shutil.ignore_patterns("node_modules", "__pycache__"),
    )
    for name in ("Dockerfile", "render.yaml"):
        shutil.copyfile(ROOT / name, copied / name)
    subprocess.run(["git", "apply", str(PATCH)], cwd=copied, check=True)
    result = subprocess.run(
        [sys.executable, "-u", "-c", PROBES],
        cwd=copied,
        check=True,
        stdout=subprocess.PIPE,
        text=True,
        timeout=90,
    )
    print(result.stdout.strip())
    evidence = {
        "source_commit": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
        ).strip(),
        "git_apply_check": "passed",
        "probes": json.loads(result.stdout),
        "limits": [
            "not deployed",
            "no Docker build available",
            "no browser CSP execution test",
            "no distributed rate limiting or atomic recovery claim",
        ],
    }
    (ROOT / "docs/executive_review/evidence/security-patch-validation.json").write_text(
        json.dumps(evidence, indent=2) + "\n", encoding="utf-8"
    )
