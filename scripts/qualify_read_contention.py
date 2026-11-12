# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Strict-read performance qualification. Deliberately NOT part of CI.

Evaluates ``read-contention-strict.json`` files written by
``test_production_read_contention_during_publication`` against the acceptance
target in docs/production_release_gates.md. Shared CI runners are too noisy
for a latency gate, so CI only records the evidence; run this on a controlled
host (see the protocol in that document) and pass every run's file:

    python scripts/qualify_read_contention.py run1.json run2.json run3.json

Exit status 0 means distinct, structurally valid reports met every target;
1 means invalid/missing/repeated evidence or a failed target. This checks supplied
measurements, not their authenticity or the independence of the experiments.
"""

from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
import sys
from typing import Any

# The acceptance target. Change it only together with the release-gates doc.
TARGET = {
    "min_runs": 3,
    "readers": 8,
    "min_seconds": 15,
    "write_interval_s": 0.05,
    "min_hit_rate": 0.90,
    # Strict-cache latency must not exceed origin SQL at equal load.
    "max_p50_ratio_to_origin": 1.0,
    "max_p99_ratio_to_origin": 1.0,
}


class EvidenceError(ValueError):
    """The report cannot establish the performance target."""


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise EvidenceError(message)


def _number(value: Any, name: str) -> float:
    _require(type(value) in (int, float), f"{name} must be a finite number")
    try:
        result = float(value)
    except OverflowError as exc:
        raise EvidenceError(f"{name} must be a finite number") from exc
    _require(math.isfinite(result), f"{name} must be a finite number")
    return result


def _count(value: Any, name: str, *, positive: bool = False) -> int:
    _require(
        type(value) is int and value >= (1 if positive else 0),
        f"{name} must be a {'positive' if positive else 'nonnegative'} integer",
    )
    return value


def _validate(evidence: Any) -> None:
    _require(type(evidence) is dict, "report must be an object")
    _require(
        type(evidence["version"]) is int and evidence["version"] == 1,
        "unsupported report version",
    )
    _require(evidence["mode"] == "strict", "mode must be 'strict'")
    _require(
        _count(evidence["readers"], "readers") == TARGET["readers"],
        f"requires {TARGET['readers']} readers",
    )
    _require(
        _number(evidence["seconds"], "seconds") >= TARGET["min_seconds"],
        f"requires at least {TARGET['min_seconds']} seconds per phase",
    )
    _require(
        _number(evidence["write_interval_s"], "write_interval_s")
        == TARGET["write_interval_s"],
        f"requires write_interval_s={TARGET['write_interval_s']}",
    )
    for name in ("cache", "origin"):
        section = evidence[name]
        _require(type(section) is dict, f"{name} must be an object")
        reads = _count(section["reads"], f"{name}.reads", positive=True)
        latency = section["latency"]
        _require(type(latency) is dict, f"{name}.latency must be an object")
        _require(
            _count(latency["count"], f"{name}.latency.count") == reads,
            f"{name} latency count does not match reads",
        )
        values = [
            _number(latency[key], f"{name}.latency.{key}")
            for key in ("p50_ms", "p95_ms", "p99_ms", "max_ms")
        ]
        _require(
            0 <= values[0] <= values[1] <= values[2] <= values[3],
            f"{name} latency must be nonnegative and ordered",
        )
        if name == "origin":
            _require(values[0] > 0, "origin latency baseline must be positive")
    cache = evidence["cache"]
    hits = _count(cache["hits"], "cache.hits")
    _require(hits <= cache["reads"], "hits exceed reads")
    rate = _number(cache["hit_rate"], "cache.hit_rate")
    _require(
        0 <= rate <= 1
        and math.isclose(rate, hits / cache["reads"], rel_tol=1e-12, abs_tol=1e-12),
        "hit rate does not match hit/read counts",
    )
    reasons = cache["reasons"]
    _require(type(reasons) is dict, "cache.reasons must be an object")
    total = sum(_count(count, "reason count") for count in reasons.values())
    _require(
        total == cache["reads"] and reasons.get("hit", 0) == hits,
        "reason counts do not match reads/hits",
    )
    _count(cache["commits"], "cache.commits", positive=True)
    _require(type(cache["worker_errors"]) is list, "worker_errors must be a list")


def evaluate(evidence: Any) -> list[str]:
    try:
        _validate(evidence)
    except (EvidenceError, KeyError) as exc:
        return [f"invalid evidence: {exc}"]
    failures = []
    cache, origin = evidence["cache"], evidence["origin"]
    if cache["worker_errors"]:
        failures.append(f"worker errors: {cache['worker_errors']}")
    rate = cache["hits"] / cache["reads"]
    if rate < TARGET["min_hit_rate"]:
        failures.append(f"hit rate {rate:.3f} < {TARGET['min_hit_rate']}")
    for pct in ("p50", "p99"):
        mine, theirs = cache["latency"][f"{pct}_ms"], origin["latency"][f"{pct}_ms"]
        limit = TARGET[f"max_{pct}_ratio_to_origin"]
        if mine > limit * theirs:
            failures.append(f"{pct} {mine} ms > {limit} x origin {theirs} ms")
    return failures


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        _require(key not in result, f"duplicate JSON field: {key}")
        result[key] = value
    return result


def _reject_constant(value: str) -> Any:
    raise EvidenceError(f"nonfinite JSON number: {value}")


def main(paths: list[str]) -> int:
    if len(paths) < TARGET["min_runs"]:
        print(f"need at least {TARGET['min_runs']} independent runs, got {len(paths)}")
        return 1
    ok = True
    seen: set[str] = set()
    for path in paths:
        try:
            evidence = json.loads(
                Path(path).read_text(encoding="utf-8"),
                object_pairs_hook=_unique_fields,
                parse_constant=_reject_constant,
            )
            # Formatting or copying a report does not create an independent run.
            canonical = json.dumps(
                evidence, sort_keys=True, separators=(",", ":"), allow_nan=False
            )
            fingerprint = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            failures = evaluate(evidence)
            if fingerprint in seen:
                failures.append("duplicate report is not an independent run")
            seen.add(fingerprint)
        except (OSError, ValueError, RecursionError) as exc:
            failures = [f"cannot use evidence: {exc}"]
        print(f"{path}: {'MEETS TARGETS' if not failures else 'NOT QUALIFIED'}")
        for failure in failures:
            print(f"  - {failure}")
        ok = ok and not failures
    print("QUALIFIED (supplied measurements only)" if ok else "NOT QUALIFIED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
