"""Check the existing frontend build in a disposable copy; leave dist untouched."""

import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]
WEB = ROOT / "demo" / "web"


def hashes(root):
    return {
        str(p.relative_to(root))
        .replace("\\", "/"): hashlib.sha256(p.read_bytes())
        .hexdigest()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


before = hashes(WEB / "dist")
normalized_before = {
    key: hashlib.sha256(
        (WEB / "dist" / key).read_bytes().replace(b"\r\n", b"\n")
    ).hexdigest()
    for key in before
}
node = shutil.which("node")
if not node:
    raise RuntimeError("Node is not installed")
if not (WEB / "node_modules" / "typescript").is_dir():
    raise RuntimeError("Existing TypeScript installation required; no network install")
with tempfile.TemporaryDirectory(prefix="smplcache-review-frontend-") as tmp:
    copied = Path(tmp) / "web"
    shutil.copytree(WEB, copied, ignore=shutil.ignore_patterns("dist", ".tsbuild"))
    check = subprocess.run(
        [node, str(copied / "node_modules" / "typescript" / "bin" / "tsc"), "--noEmit"],
        cwd=copied,
        capture_output=True,
        text=True,
        timeout=90,
    )
    build = subprocess.run(
        [node, "build.mjs"],
        cwd=copied,
        capture_output=True,
        text=True,
        timeout=90,
    )
    generated = hashes(copied / "dist")
    evidence = {
        "source_commit": "2b8e97ae48a277488c37d71cac59d198bed0e5a0",
        "node": subprocess.check_output([node, "--version"], text=True).strip(),
        "typecheck_exit": check.returncode,
        "typecheck_output": check.stdout + check.stderr,
        "build_exit": build.returncode,
        "build_output": build.stdout + build.stderr,
        "original_dist_unchanged": hashes(WEB / "dist") == before,
        "generated_matches_checkout_dist_bytes": generated == before,
        "generated_matches_checkout_dist_after_lf_normalization": generated
        == normalized_before,
        "generated_files": generated,
        "limits": [
            "No browser E2E, mobile/AT/CSP execution, or upgrade CSS rendering verified by this build check"
        ],
    }
    destination = Path(__file__).with_name("evidence") / "frontend-build.json"
    destination.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(evidence, indent=2))
    if check.returncode or build.returncode or not evidence["original_dist_unchanged"]:
        raise SystemExit(1)
