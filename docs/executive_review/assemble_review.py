"""Assemble the four role reports and inventory the reviewed source baseline."""

import hashlib
import json
from pathlib import Path
import re
import subprocess

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
BASELINE = "2b8e97ae48a277488c37d71cac59d198bed0e5a0"
ROLES = ["01-engineering.md", "02-product.md", "03-security.md", "04-finance.md"]

header = """# SmplCache executive review

November 9, 2026 · Engineering, Product & Marketing, CISO, CFO & Venture Advisor

Baseline: `2b8e97ae48a277488c37d71cac59d198bed0e5a0`. Source inspection, local counterexamples, exact-head CI receipts, live browser/HTTP observations, specialist authors and independent adversaries underpin this review. [Evidence ledger](validation.md), [delivery audit](completion-audit.md), [navigation and artifacts](README.md).

The review recommends preserving the explicit evidence/refusal boundary while prioritizing durable state publication, exact output encoding, current-source recovery and public-service containment. Marketing should distinguish the illustrated landing example from the engine-backed seeded lab. Commercialization requires a business owner paired with Jeremy; prices, revenue and financing figures below are assumptions rather than current results.

The adjacent patches are proposed containment, checked in disposable copies. Product source and live deployment are unchanged. They do not close every production high/medium risk; the CISO section identifies remaining blockers and required evidence. CSS/browser acceptance, Docker image execution and Render deployment validation remain future gates.

"""
parts = [header]
for filename in ROLES:
    source = (HERE / filename).read_text(encoding="utf-8")
    parts.append(re.sub(r"^(#{1,5}) ", r"#\1 ", source, flags=re.MULTILINE))
    parts.append("\n\n---\n\n")
(HERE / "executive-review.md").write_text(
    "".join(parts).rstrip() + "\n", encoding="utf-8"
)

paths = subprocess.check_output(
    [
        "git",
        "ls-files",
        "smplcache",
        "demo",
        "tests",
        ".github",
        "pyproject.toml",
        "Dockerfile",
        "render.yaml",
        "README.md",
        "LICENSE",
        "docs/wiki",
        "docs/SMPLCACHE_PRODUCT_DESIGN_AND_EXIT_PLAN.md",
        "docs/ACQUIRER_DUE_DILIGENCE_DATA_ROOM.md",
    ],
    cwd=ROOT,
    text=True,
).splitlines()
entries = []
for relative in paths:
    data = (ROOT / relative).read_bytes()
    try:
        lines = len(data.decode("utf-8").splitlines())
    except UnicodeDecodeError:
        lines = None
    entries.append(
        {
            "path": relative,
            "bytes": len(data),
            "lines": lines,
            "sha256": hashlib.sha256(data).hexdigest(),
        }
    )
inventory = {
    "baseline": BASELINE,
    "inventory_scope": "Tracked audit inputs; inventory is not a claim that every line or execution path was proven. Direct review coverage is described in each role report.",
    "entries": entries,
    "prompt_path_corrections": {
        "smplcache/tuning.py": "absent; current implementation in smplcache/tuning/",
        "docs/STRATEGIC_ARCHITECTURE_REVIEW.md": "absent at audited revision; no content inferred",
    },
}
(HERE / "evidence" / "source-inventory.json").write_text(
    json.dumps(inventory, indent=2) + "\n", encoding="utf-8"
)
print(
    json.dumps(
        {
            "role_sections": ROLES,
            "source_inventory_entries": len(entries),
            "assembled_bytes": (HERE / "executive-review.md").stat().st_size,
        }
    )
)
