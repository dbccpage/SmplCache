"""Check delivery structure, concrete citations, source immutability and arithmetic.

This is artifact QA, not a security/correctness verifier for the engine.
"""

import hashlib
import json
from pathlib import Path
import re
import runpy
import subprocess

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
BASELINE = "2b8e97ae48a277488c37d71cac59d198bed0e5a0"
errors = []
roles = sorted(HERE.glob("0[1-4]-*.md"))
assert len(roles) == 4
required = [
    "README.md",
    "executive-review.md",
    "validation.md",
    "completion-audit.md",
    "adversarial-engineering.md",
    "adversarial-product.md",
    "adversarial-security.md",
    "adversarial-finance.md",
    "adversarial-panel.md",
    "product-upgrades.css",
    "product-markup.html",
    "financial-model.json",
    "engineering-probes.json",
    "patches/containment.patch",
    "patches/demo__api__app.py.patch",
    "patches/smplcache__normal_forms.py.patch",
    "patches/Dockerfile.patch",
    "patches/render.yaml.patch",
    "evidence/ci-jobs.json",
    "evidence/source-inventory.json",
    "evidence/frontend-build.json",
    "evidence/security-patch-validation.json",
    "evidence/adversarial-security-probes.json",
    "evidence/live-security-observations.json",
]
for relative in required:
    if not (HERE / relative).is_file() or not (HERE / relative).stat().st_size:
        errors.append("Missing/empty artifact: " + relative)

head = subprocess.check_output(
    ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
).strip()
assert head == BASELINE
subprocess.run(["git", "diff", "--exit-code"], cwd=ROOT, check=True)
inventory = json.loads(
    (HERE / "evidence/source-inventory.json").read_text(encoding="utf-8")
)
for entry in inventory["entries"]:
    if (
        hashlib.sha256((ROOT / entry["path"]).read_bytes()).hexdigest()
        != entry["sha256"]
    ):
        errors.append("Inventory drift: " + entry["path"])

pattern = re.compile(
    r"(?P<p>(?:smplcache|demo|tests|docs|\.github)/[A-Za-z0-9_./-]+\.(?:py|ts|css|html|mjs|md|yml)|pyproject\.toml|render\.yaml|Dockerfile|README\.md|LICENSE):"
    r"(?P<r>[0-9]+(?:[–-][0-9]+)?(?:,[0-9]+(?:[–-][0-9]+)?)*)"
)
explicit_citations = 0
for source in roles:
    for match in pattern.finditer(source.read_text(encoding="utf-8")):
        target = ROOT / match["p"]
        if not target.exists():
            errors.append(f"Missing citation in {source.name}: {match.group()}")
            continue
        explicit_citations += 1
        count = len(target.read_text(encoding="utf-8").splitlines())
        if max(map(int, re.findall(r"\d+", match["r"]))) > count:
            errors.append(
                f"Citation exceeds file length in {source.name}: {match.group()}"
            )

links_checked = 0
for source in HERE.glob("*.md"):
    for target in re.findall(
        r"\[[^\]]*\]\(([^)]+)\)", source.read_text(encoding="utf-8")
    ):
        if re.match(r"[a-zA-Z]+:", target) or target.startswith("#"):
            continue
        target = target.split("#")[0].strip("<>")
        if target and not (source.parent / target).exists():
            errors.append(f"Broken relative link {source.name}: {target}")
        links_checked += 1

model = runpy.run_path(str(HERE / "financial_model.py"))["model"]()
saved = json.loads((HERE / "financial-model.json").read_text(encoding="utf-8"))
assert json.loads(json.dumps(model)) == saved
finance = (HERE / "04-finance.md").read_text(encoding="utf-8")
for row in saved["rows"]:
    label = f"| {row['scenario'].capitalize()} / {row['day']} |"
    table_row = next(line for line in finance.splitlines() if line.startswith(label))
    actual = [
        int(value.strip().replace("$", "").replace(",", ""))
        for value in table_row.split("|")[2:-1]
    ]
    expected = [
        row[key]
        for key in (
            "partners",
            "qualified",
            "audits",
            "licenses",
            "cash_collected",
            "recognized_revenue",
            "contracted_arr",
        )
    ]
    assert actual == expected, (label, actual, expected)

patch = HERE / "patches/containment.patch"
subprocess.run(["git", "apply", "--check", str(patch)], cwd=ROOT, check=True)
digest = hashlib.sha256(patch.read_bytes()).hexdigest()
independent = json.loads(
    (HERE / "evidence/adversarial-security-probes.json").read_text(encoding="utf-8")
)
assert digest == independent["patch_sha256"]
ci = json.loads((HERE / "evidence/ci-jobs.json").read_text(encoding="utf-8"))
assert ci["head_sha"] == BASELINE and len(ci["jobs"]) == 5
assert all(
    job["status"] == "completed" and job["conclusion"] == "success"
    for job in ci["jobs"]
)

result = {
    "baseline": BASELINE,
    "required_artifacts": len(required),
    "source_inventory_entries_verified": len(inventory["entries"]),
    "explicit_full_path_citations_bounds_checked": explicit_citations,
    "relative_links_checked": links_checked,
    "financial_scenario_rows_checked": len(saved["rows"]),
    "financial_model_json_parity": True,
    "patch_apply_check": "passed",
    "patch_sha256": digest,
    "tracked_sources_unchanged": True,
    "five_exact_head_ci_jobs": "passed",
    "errors": errors,
    "limits": [
        "Citation bounds/link checks do not establish semantic support; specialist and adversarial source review supply that evidence",
        "This audits report delivery, not closure of production findings",
    ],
}
(HERE / "evidence/final-checks.json").write_text(
    json.dumps(result, indent=2) + "\n", encoding="utf-8"
)
print(json.dumps(result, indent=2))
if errors:
    raise SystemExit(1)
