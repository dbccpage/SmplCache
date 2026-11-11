# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Strict-read performance qualification. Deliberately NOT part of CI.

Evaluates ``read-contention-strict.json`` files written by
``test_production_read_contention_during_publication`` against the acceptance
target in docs/production_release_gates.md. Shared CI runners are too noisy
for a latency gate, so CI only records the evidence; run this on a controlled
host (see the protocol in that document) and pass every run's file:

    python scripts/qualify_read_contention.py run1.json run2.json run3.json

Exit status 0 means every run met every target; 1 means at least one did not.
"""

from __future__ import annotations

import json
from pathlib import Path
import sys

# The acceptance target. Change it only together with the release-gates doc.
TARGET = {
    "min_runs": 3,
    "min_hit_rate": 0.90,
    # Strict-cache latency must not exceed origin SQL at equal load.
    "max_p50_ratio_to_origin": 1.0,
    "max_p99_ratio_to_origin": 1.0,
}


def evaluate(evidence: dict) -> list[str]:
    failures = []
    if evidence.get("mode") != "strict":
        return [f"mode is {evidence.get('mode')!r}, not 'strict'"]
    cache, origin = evidence["cache"], evidence["origin"]
    if cache["worker_errors"]:
        failures.append(f"worker errors: {cache['worker_errors']}")
    rate = cache["hit_rate"] or 0.0
    if rate < TARGET["min_hit_rate"]:
        failures.append(f"hit rate {rate:.3f} < {TARGET['min_hit_rate']}")
    for pct in ("p50", "p99"):
        mine, theirs = cache["latency"][f"{pct}_ms"], origin["latency"][f"{pct}_ms"]
        limit = TARGET[f"max_{pct}_ratio_to_origin"]
        if mine is None or theirs is None or mine > limit * theirs:
            failures.append(f"{pct} {mine} ms > {limit} x origin {theirs} ms")
    return failures


def main(paths: list[str]) -> int:
    if len(paths) < TARGET["min_runs"]:
        print(f"need at least {TARGET['min_runs']} independent runs, got {len(paths)}")
        return 1
    ok = True
    for path in paths:
        failures = evaluate(json.loads(Path(path).read_text(encoding="utf-8")))
        print(f"{path}: {'QUALIFIED' if not failures else 'NOT QUALIFIED'}")
        for failure in failures:
            print(f"  - {failure}")
        ok = ok and not failures
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
