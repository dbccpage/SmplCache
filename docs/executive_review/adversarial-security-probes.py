"""Independent smoke of proposed security patch in a verified disposable copy.

No production requests; no implementation files in the checkout are changed.
Run from the audited repository with its existing Python environment.
"""

from pathlib import Path
import hashlib
import json
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
PATCH = ROOT / "docs/executive_review/patches/containment.patch"
PROBE = r"""
import base64
import hashlib
import importlib
import json
from html.parser import HTMLParser
from pathlib import Path
from fastapi.testclient import TestClient

api = importlib.import_module("demo.api.app")
app = api.create_app(trust_render_edge=False)
client = TestClient(app)
observed = {}
for scenario in ("live_revenue", "customers_and_regions", "missing_evidence"):
    response = client.post("/api/runs", json={"scenario_id":scenario,"seed":42,"dataset_size":100})
    assert response.status_code == 200, (scenario,response.text)
    run = response.json()
    assert run["summary"]["mismatch_count"] == 0, run["summary"]
    assert run["boundaries"], scenario
    observed[scenario] = {"status":response.status_code,"boundaries":len(run["boundaries"]),"mismatches":0}
response = client.post("/api/runs", json={"scenario_id":"customers_and_regions","seed":42,"dataset_size":1000,"aux_max_total_rows":60})
assert response.status_code == 200, response.text
assert response.json()["summary"]["mismatch_count"] == 0
observed["join_1000_cap60"] = {"status":200,"mismatches":0}
for preset in ("orders_2nf_lift","supplier_bcnf_split"):
    for dialect in ("postgres","mssql"):
        response = client.post("/api/normalize",json={"preset_id":preset,"dialect":dialect})
        assert response.status_code == 200, response.text
        observed[preset+"/"+dialect] = response.status_code

class InlineScriptReader(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=False)
        self.in_script=False
        self.current=[]
        self.scripts=[]
    def handle_starttag(self,tag,attrs):
        if tag == "script" and "src" not in dict(attrs): self.in_script=True; self.current=[]
    def handle_data(self,data):
        if self.in_script: self.current.append(data)
    def handle_endtag(self,tag):
        if tag == "script" and self.in_script:
            self.scripts.append("".join(self.current)); self.in_script=False

response = client.get("/")
assert response.status_code == 200
csp = response.headers["content-security-policy"]
script_policy = next(part for part in csp.split(";") if "script-src" in part)
assert "'unsafe-inline'" not in script_policy
parser=InlineScriptReader(); parser.feed(response.text.replace("\r\n","\n").replace("\r","\n"))
assert parser.scripts
for script in parser.scripts:
    digest=base64.b64encode(hashlib.sha256(script.encode("utf-8")).digest()).decode("ascii")
    assert "'sha256-"+digest+"'" in script_policy, digest
for path in ("/lab/","/api/scenarios","/healthz","/api/version"):
    response=client.get(path)
    assert response.status_code == 200, (path,response.status_code)
    assert response.headers.get("content-security-policy") == csp
for path in ("/api/docs","/redoc","/api/openapi.json"):
    # Catch-all routes may return the root HTML for non-api paths; no Swagger/Redoc remains.
    response=client.get(path)
    assert "swagger-ui" not in response.text.lower()
    assert "redoc@" not in response.text.lower()
for path in ("/api/tuning","/api/tune"):
    assert client.post(path,json={}).status_code == 503
assert client.post("/api/normalize",json={"preset_id":"custom","attributes":["a"]}).status_code == 422
assert client.post("/api/normalize",json={"preset_id":"orders_2nf_lift","query_sql":"SELECT 1"}).status_code == 422
observed["root_inline_csp_hashes"]=len(parser.scripts)
def fail_run(cfg):
    raise RuntimeError("adversary-local-fault")
api.execute_scenario_run=fail_run
error_client=TestClient(app,raise_server_exceptions=False)
error_response=error_client.post("/api/runs",json={})
assert error_response.status_code == 500
observed["unhandled500_has_csp"]="content-security-policy" in error_response.headers
observed["scope"]="TestClient preserved public scenarios/preset payloads and CSP hash agreement; no browser CSP execution or live deployment"
print(json.dumps(observed))
"""

subprocess.run(["git", "apply", "--check", str(PATCH)], cwd=ROOT, check=True)
patch_digest = hashlib.sha256(PATCH.read_bytes()).hexdigest()
with tempfile.TemporaryDirectory(
    prefix="smplcache-adversary-", dir=ROOT.parent
) as temporary:
    scratch = Path(temporary).resolve()
    assert scratch.parent == ROOT.parent.resolve()
    assert scratch.name.startswith("smplcache-adversary-")
    for folder in ("smplcache", "demo"):
        shutil.copytree(
            ROOT / folder,
            scratch / folder,
            ignore=shutil.ignore_patterns("node_modules", "__pycache__"),
        )
    for filename in ("Dockerfile", "render.yaml"):
        shutil.copyfile(ROOT / filename, scratch / filename)
    subprocess.run(["git", "apply", str(PATCH)], cwd=scratch, check=True)
    result = subprocess.run(
        [sys.executable, "-c", PROBE],
        cwd=scratch,
        capture_output=True,
        text=True,
        timeout=90,
    )
    if result.returncode:
        print(result.stdout)
        print(result.stderr, file=sys.stderr)
        raise SystemExit(result.returncode)
    assert (
        hashlib.sha256(PATCH.read_bytes()).hexdigest() == patch_digest
    ), "Patch changed during validation; rerun."
    evidence = {
        "audited_head": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
        ).strip(),
        "patch_sha256": patch_digest,
        "probes": json.loads(result.stdout),
    }
    output = ROOT / "docs/executive_review/evidence/adversarial-security-probes.json"
    output.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(evidence, indent=2))
