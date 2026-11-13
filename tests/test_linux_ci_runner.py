"""Failure-admission tests for the standalone Linux release runner."""

import importlib.util
import sys
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location(
    "linux_ci_runner", Path(__file__).parents[1] / "scripts/ci/run_linux.py"
)
runner = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = runner
spec.loader.exec_module(runner)


def report(tmp_path, contents):
    path = tmp_path / "junit.xml"
    path.write_text(f"<testsuite>{contents}</testsuite>")
    return path


@pytest.mark.parametrize(
    "contents",
    [
        "",
        '<testcase classname="x" name="required"><failure/></testcase>',
        '<testcase classname="x" name="required"><error/></testcase>',
        '<testcase classname="x" name="required"><skipped message="missing Docker"/></testcase>',
        '<testcase classname="x" name="other"/>',
        '<testcase classname="x" name="required"/>' * 2,
    ],
)
def test_bad_evidence_cannot_pass(tmp_path, contents):
    with pytest.raises(ValueError):
        runner.validate_junit(report(tmp_path, contents), {}, {"required"})


def test_expected_skip_does_not_satisfy_required_case(tmp_path):
    path = report(
        tmp_path,
        '<testcase classname="x" name="required"><skipped message="expected"/></testcase>',
    )
    with pytest.raises(ValueError, match="Required tests"):
        runner.validate_junit(path, {"x::required": "expected"}, {"required"})


def test_skip_requires_identity_and_reason(tmp_path):
    path = report(
        tmp_path,
        '<testcase classname="x" name="optional"><skipped message="unexpected"/></testcase>',
    )
    with pytest.raises(ValueError, match="Unexpected skip"):
        runner.validate_junit(path, {"x::optional": "expected"})


def test_valid_evidence_retains_skip_boundaries(tmp_path):
    path = report(
        tmp_path,
        '<testcase classname="x" name="required"/>'
        '<testcase classname="x" name="optional"><skipped message="expected"/></testcase>',
    )
    assert runner.validate_junit(path, {"x::optional": "expected"}, {"required"}) == {
        "passed": 1,
        "skipped": ["x::optional"],
    }


def test_new_workflow_job_cannot_be_silently_omitted():
    with pytest.raises(ValueError, match="every workflow job"):
        runner.validate_workflow(
            {"jobs": {"build": {}, "live-databases": {}, "new-gate": {}}}
        )


@pytest.mark.parametrize("remaining", ["smpl-ci-postgres", "orphaned-test-worker"])
def test_failed_cleanup_cannot_be_reported_as_success(tmp_path, monkeypatch, remaining):
    instance = object.__new__(runner.Runner)
    instance.out = tmp_path
    instance.work = tmp_path / "work"
    instance.work.mkdir()
    instance.workflow = {"jobs": {"live-databases": {"services": {"postgres": {}}}}}
    monkeypatch.setattr(runner.subprocess, "run", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        runner.subprocess, "check_output", lambda *args, **kwargs: remaining + "\n"
    )
    with pytest.raises(RuntimeError, match="Containers remain"):
        instance.cleanup()
    assert instance.work.exists()
