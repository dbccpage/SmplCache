# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Performance qualification must not turn absent/invalid evidence into a win."""

from copy import deepcopy
import json

import pytest

from scripts import qualify_read_contention as qualification


@pytest.fixture
def evidence():
    return {
        "version": 1,
        "mode": "strict",
        "readers": 8,
        "seconds": 15.0,
        "write_interval_s": 0.05,
        "cache": {
            "reads": 100,
            "hits": 95,
            "hit_rate": 0.95,
            "reasons": {"hit": 95, "generation_changed": 5},
            "commits": 290,
            "worker_errors": [],
            "latency": {
                "count": 100,
                "p50_ms": 1.0,
                "p95_ms": 1.5,
                "p99_ms": 2.0,
                "max_ms": 3.0,
            },
        },
        "origin": {
            "reads": 200,
            "latency": {
                "count": 200,
                "p50_ms": 2.0,
                "p95_ms": 2.5,
                "p99_ms": 3.0,
                "max_ms": 4.0,
            },
        },
    }


def test_valid_measurements_meet_targets(evidence):
    assert qualification.evaluate(evidence) == []


@pytest.mark.parametrize("hits,passes", [(89, False), (90, True)])
def test_hit_rate_target_uses_observed_counts(evidence, hits, passes):
    evidence["cache"].update(
        hits=hits,
        hit_rate=hits / 100,
        reasons={"hit": hits, "generation_changed": 100 - hits},
    )
    assert (qualification.evaluate(evidence) == []) is passes


@pytest.mark.parametrize("pct", ["p50_ms", "p99_ms"])
def test_slower_cache_fails_the_latency_target(evidence, pct):
    evidence["origin"]["latency"][pct] = evidence["cache"]["latency"][pct] - 0.1
    if pct == "p99_ms":
        evidence["origin"]["latency"]["p50_ms"] = 0.5
        evidence["origin"]["latency"]["p95_ms"] = 1.0
    assert any(pct[:3] in failure for failure in qualification.evaluate(evidence))


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -1, True, "1", None])
@pytest.mark.parametrize("section,field", [("cache", "p50_ms"), ("origin", "p99_ms")])
def test_invalid_latency_never_qualifies(evidence, section, field, value):
    evidence[section]["latency"][field] = value
    assert qualification.evaluate(evidence)


@pytest.mark.parametrize("value", [float("nan"), float("inf"), 1.1, True, "1", None])
def test_invalid_hit_rate_never_qualifies(evidence, value):
    evidence["cache"]["hit_rate"] = value
    assert qualification.evaluate(evidence)


@pytest.mark.parametrize(
    "path,value",
    [
        (("version",), 2),
        (("version",), True),
        (("mode",), "bounded"),
        (("readers",), 1),
        (("seconds",), 0.01),
        (("write_interval_s",), 1.0),
        (("cache", "reads"), 0),
        (("cache", "reads"), True),
        (("cache", "hits"), 101),
        (("cache", "hit_rate"), 0.99),
        (("cache", "commits"), 0),
        (("cache", "worker_errors"), None),
        (("cache", "worker_errors"), ["worker_failed"]),
        (("cache", "reasons", "hit"), 94),
        (("cache", "latency", "count"), 99),
        (("cache", "latency", "p95_ms"), 0.5),
        (("origin", "reads"), 0),
        (("origin", "latency", "p50_ms"), 0.0),
        (("cache",), []),
    ],
)
def test_inconsistent_or_wrong_workload_is_refused(evidence, path, value):
    target = evidence
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    assert qualification.evaluate(evidence)


@pytest.mark.parametrize("value", [None, [], {}, {"mode": "strict"}])
def test_incomplete_evidence_is_a_refusal(value):
    assert qualification.evaluate(value)


def test_duplicate_files_do_not_count_as_independent_runs(evidence, tmp_path, capsys):
    paths = []
    for i in range(3):
        path = tmp_path / f"run{i}.json"
        path.write_text(json.dumps(evidence, indent=i), encoding="utf-8")
        paths.append(str(path))
    assert qualification.main(paths) == 1
    assert "duplicate" in capsys.readouterr().out.lower()
    assert qualification.main([paths[0]] * 3) == 1


def test_distinct_runs_must_all_pass(evidence, tmp_path):
    paths = []
    for i in range(3):
        run = deepcopy(evidence)
        run["cache"]["latency"]["p50_ms"] += i / 10
        path = tmp_path / f"run{i}.json"
        path.write_text(json.dumps(run), encoding="utf-8")
        paths.append(str(path))
    assert qualification.main(paths) == 0
    assert qualification.main(paths[:2]) == 1
    run["cache"]["worker_errors"] = ["poll_failed"]
    path.write_text(json.dumps(run), encoding="utf-8")
    assert qualification.main(paths) == 1


@pytest.mark.parametrize(
    "content",
    [
        "{",
        "[]",
        '{"mode":"bounded","mode":"strict"}',
        '{"x":NaN}',
        '{"x":Infinity}',
        b"\xff",
    ],
)
def test_malformed_json_fails_without_crashing(content, tmp_path, capsys):
    path = tmp_path / "bad.json"
    path.write_bytes(content if isinstance(content, bytes) else content.encode())
    assert qualification.main([str(path)] * 3) == 1
    assert "NOT QUALIFIED" in capsys.readouterr().out


def test_missing_file_fails_without_crashing(tmp_path):
    assert qualification.main([str(tmp_path / "missing.json")] * 3) == 1
