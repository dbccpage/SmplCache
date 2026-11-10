# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Coverage claims fail closed when admission, tests or documentation drift."""

from copy import deepcopy
import importlib
import subprocess
import sys

from hypothesis import Phase, settings
import pytest

from scripts import check_sql_coverage as coverage


@pytest.fixture
def manifest():
    return coverage.load_manifest()


@pytest.fixture
def small_manifest(manifest):
    row = deepcopy(manifest["features"][0])
    row["evidence"] = ["additive"]
    return {
        "version": 1,
        "evidence": {"additive": deepcopy(manifest["evidence"]["additive"])},
        "features": [row],
    }


def evidence_function(spec):
    filename, name = spec["nodeid"].split("::")
    module = importlib.import_module(filename[:-3].replace("/", "."))
    return module, getattr(module, name)


def test_declared_sql_coverage_matches_code_and_markdown(manifest):
    result = coverage.check_manifest(manifest)
    assert result["features"] == len(manifest["features"])
    assert result["admission_cases"] > 0
    coverage.sync_markdown(manifest)


@pytest.mark.parametrize(
    "field,value,message",
    [
        ("nodeid", "tests/test_oracle_props.py::test_missing", "unresolved test"),
        ("nodeid", None, "nodeid"),
        ("nodeid", "tests/test_oracle_props.py", "file::test_function"),
        ("nodeid", "tests/../smplcache/smplcache.py::test_missing", "invalid path"),
        ("examples", 100, "example budget drift"),
        ("variants", 2, "variant count drift"),
        ("kind", "unit", "property budgets require property evidence"),
    ],
)
def test_evidence_metadata_cannot_invent_coverage(
    small_manifest, field, value, message
):
    small_manifest["evidence"]["additive"][field] = value
    with pytest.raises(coverage.CoverageError, match=message):
        coverage.check_manifest(small_manifest)


def test_runtime_budget_drift_is_detected(small_manifest, monkeypatch):
    _, function = evidence_function(small_manifest["evidence"]["additive"])
    monkeypatch.setattr(
        function, "_hypothesis_internal_use_settings", settings(max_examples=10)
    )
    with pytest.raises(coverage.CoverageError, match="example budget drift"):
        coverage.check_manifest(small_manifest)
    small_manifest["features"][0]["phase"] = 7
    small_manifest["evidence"]["additive"]["examples"] = 10
    with pytest.raises(coverage.CoverageError, match="1,000-example"):
        coverage.check_manifest(small_manifest)


@pytest.mark.parametrize("phases", [(), (Phase.explicit,), (Phase.reuse,)])
def test_generation_disabled_property_is_not_coverage(manifest, monkeypatch, phases):
    spec = manifest["evidence"]["additive"]
    _, function = evidence_function(spec)
    monkeypatch.setattr(
        function,
        "_hypothesis_internal_use_settings",
        settings(max_examples=spec["examples"], phases=phases),
    )
    with pytest.raises(coverage.CoverageError, match="property generation disabled"):
        coverage.check_evidence(coverage.ROOT, spec)


def test_generation_without_reuse_remains_valid_evidence(manifest, monkeypatch):
    spec = manifest["evidence"]["additive"]
    _, function = evidence_function(spec)
    monkeypatch.setattr(
        function,
        "_hypothesis_internal_use_settings",
        settings(max_examples=spec["examples"], phases=(Phase.generate,)),
    )
    coverage.check_evidence(coverage.ROOT, spec)


@pytest.mark.parametrize("level", ["module", "function"])
def test_disabled_test_is_not_coverage(small_manifest, monkeypatch, level):
    module, function = evidence_function(small_manifest["evidence"]["additive"])
    monkeypatch.setattr(
        module if level == "module" else function, "__test__", False, raising=False
    )
    with pytest.raises(coverage.CoverageError, match="disabled test"):
        coverage.check_manifest(small_manifest)


def test_module_parametrization_counts_toward_variants(small_manifest, monkeypatch):
    module, _ = evidence_function(small_manifest["evidence"]["additive"])
    monkeypatch.setattr(
        module, "pytestmark", pytest.mark.parametrize("unused", [1, 2]), raising=False
    )
    with pytest.raises(coverage.CoverageError, match="variant count drift"):
        coverage.check_manifest(small_manifest)
    small_manifest["evidence"]["additive"]["variants"] = 2
    coverage.check_manifest(small_manifest)


@pytest.mark.parametrize("kind", ["skip", "skipif", "xfail"])
@pytest.mark.parametrize("level", ["function", "module", "parameter"])
def test_marked_evidence_cannot_support_a_claim(
    small_manifest, monkeypatch, kind, level
):
    module, function = evidence_function(small_manifest["evidence"]["additive"])
    mark = getattr(pytest.mark, kind)(True, reason="coverage refusal test")
    if level == "parameter":
        mark = pytest.mark.parametrize("unused", [pytest.param(1, marks=mark)])
    target = module if level == "module" else function
    monkeypatch.setattr(target, "pytestmark", [mark], raising=False)
    with pytest.raises(coverage.CoverageError, match="marked test"):
        coverage.check_manifest(small_manifest)


def test_property_claim_requires_real_hypothesis_test(manifest):
    spec = deepcopy(manifest["evidence"]["recursive_oracle"])
    spec.update(kind="property", examples=1000)
    with pytest.raises(coverage.CoverageError, match="not a Hypothesis property"):
        coverage.check_evidence(coverage.ROOT, spec)


def test_repair_cannot_be_justified_by_native_smoke(manifest, small_manifest):
    small_manifest["evidence"]["additive"] = manifest["evidence"]["native_predicates"]
    with pytest.raises(
        coverage.CoverageError, match="REPAIR requires property evidence"
    ):
        coverage.check_manifest(small_manifest)


@pytest.mark.parametrize(
    "mutation,message",
    [
        (
            lambda m: m["features"][0]["reasons"][0].update(code="invented_reason"),
            "reason code drift",
        ),
        (
            lambda m: m["features"][0].update(contract="../outside.md"),
            "path outside repository",
        ),
        (
            lambda m: m["features"][0].update(evidence=["missing"]),
            "unresolved evidence",
        ),
        (
            lambda m: m["features"].append(deepcopy(m["features"][0])),
            "duplicate feature",
        ),
        (
            lambda m: m["features"][0].update(extract="rejected"),
            "rejected syntax cannot claim maintenance",
        ),
        (
            lambda m: m["features"][0].update(dialects=["postgres", "tsql", "sqlite"]),
            "dialect coverage",
        ),
        (lambda m: m["features"][0]["cases"].pop(), "refusal neighbor"),
        (
            lambda m: m["features"][0]["cases"][-1].update(supported=True, reason=""),
            "admission drift",
        ),
        (
            lambda m: m["features"][0]["cases"][-1].update(reason="wrong_reason"),
            "admission drift",
        ),
        (
            lambda m: m["evidence"].update(unused=deepcopy(m["evidence"]["additive"])),
            "unused evidence",
        ),
    ],
)
def test_claim_drift_is_rejected(small_manifest, mutation, message):
    mutation(small_manifest)
    with pytest.raises(coverage.CoverageError, match=message):
        coverage.check_manifest(small_manifest)


@pytest.mark.parametrize(
    "document,message",
    [
        ('{"version":1,"version":2}', "duplicate JSON field"),
        ('{"version":NaN}', "non-finite JSON"),
        ('{"version":Infinity}', "non-finite JSON"),
    ],
)
def test_ambiguous_json_is_rejected(tmp_path, document, message):
    (tmp_path / "docs").mkdir()
    (tmp_path / "docs/sql_coverage.json").write_text(document, encoding="utf-8")
    with pytest.raises(coverage.CoverageError, match=message):
        coverage.load_manifest(tmp_path)


def test_generator_preserves_historical_evidence_outside_table(
    tmp_path, small_manifest
):
    (tmp_path / "docs").mkdir()
    path = tmp_path / "docs/sql_coverage.md"
    before, after = "Historical baseline.\n\n", "\n\nPrior campaign evidence.\n"
    path.write_text(
        before + coverage.START + "\nstale\n" + coverage.END + after, encoding="utf-8"
    )
    with pytest.raises(coverage.CoverageError, match="Markdown drift"):
        coverage.sync_markdown(small_manifest, tmp_path)
    coverage.sync_markdown(small_manifest, tmp_path, write=True)
    assert (
        path.read_text(encoding="utf-8")
        == before + coverage.render_table(small_manifest) + after
    )
    coverage.sync_markdown(small_manifest, tmp_path)


@pytest.mark.parametrize(
    "text",
    ["no markers", coverage.END + coverage.START, coverage.START * 2 + coverage.END],
)
def test_generator_refuses_ambiguous_table_boundaries(tmp_path, small_manifest, text):
    (tmp_path / "docs").mkdir()
    path = tmp_path / "docs/sql_coverage.md"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(coverage.CoverageError, match="markers"):
        coverage.sync_markdown(small_manifest, tmp_path, write=True)
    assert path.read_text(encoding="utf-8") == text


def test_cli_checks_from_another_working_directory(tmp_path):
    result = subprocess.run(
        [sys.executable, "-B", str(coverage.ROOT / "scripts/check_sql_coverage.py")],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert "SQL coverage checked" in result.stdout
    assert "were not executed by this command" in result.stdout


def test_cli_returns_failure_without_rewriting_invalid_claim(monkeypatch, capsys):
    def invalid_manifest():
        raise coverage.CoverageError("deliberately invalid claim")

    monkeypatch.setattr(coverage, "load_manifest", invalid_manifest)
    monkeypatch.setattr(
        coverage,
        "sync_markdown",
        lambda *a, **k: pytest.fail("must validate before writing"),
    )
    assert coverage.main(["--write"]) == 1
    assert "deliberately invalid claim" in capsys.readouterr().err
