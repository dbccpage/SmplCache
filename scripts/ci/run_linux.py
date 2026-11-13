"""Run the repository's release gates on an exclusively owned disposable Linux VM.

The checked-in GitHub workflow remains the command specification. GitHub Actions
is not invoked. Every shell step runs locally; unsupported workflow constructs
fail closed so a workflow edit cannot silently remove coverage.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import xml.etree.ElementTree as ET

import yaml

VERSIONS = ("3.10", "3.11", "3.12", "3.13")
NATIVE_REQUIRED = {
    "test_production_bounded_nonroot_worker_container",
    "test_bounded_reads_survive_live_slot_migration",
}


def write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n")
    temporary.replace(path)


def validate_junit(path: Path, allowed: dict[str, str], required=()) -> dict:
    cases = list(ET.parse(path).iter("testcase"))
    if not cases:
        raise ValueError(f"No tests recorded: {path}")
    seen, passed, skips = set(), set(), []
    for case in cases:
        key = f"{case.get('classname')}::{case.get('name')}"
        if key in seen:
            raise ValueError(f"Duplicate test evidence: {key}")
        seen.add(key)
        if any(case.find(tag) is not None for tag in ("failure", "error")):
            raise ValueError(f"Failed test: {key}")
        skipped = case.find("skipped")
        if skipped is not None:
            if key not in allowed or skipped.get("message") != allowed[key]:
                raise ValueError(f"Unexpected skip: {key}: {skipped.get('message')}")
            skips.append(key)
        else:
            passed.add(case.get("name"))
    if set(required) - passed:
        raise ValueError(f"Required tests did not pass: {set(required) - passed}")
    return {"passed": len(cases) - len(skips), "skipped": skips}


def validate_workflow(workflow: dict) -> None:
    jobs = workflow["jobs"]
    if set(jobs) != {"build", "live-databases"}:
        raise ValueError("Update the runner to execute every workflow job")
    versions = jobs["build"]["strategy"]["matrix"]["python-version"]
    if tuple(versions) != VERSIONS:
        raise ValueError("Unsupported Python matrix")
    for job in jobs.values():
        if set(job) - {"name", "runs-on", "strategy", "steps", "services"}:
            raise ValueError("Unsupported workflow job fields")
        for step in job["steps"]:
            if "uses" in step:
                if step["uses"] not in {
                    "actions/checkout@v4",
                    "actions/setup-python@v5",
                    "actions/upload-artifact@v4",
                }:
                    raise ValueError(f"Unsupported action: {step['uses']}")
            elif "run" in step:
                if set(step) - {"name", "run", "env", "if"}:
                    raise ValueError(f"Unsupported shell step: {step['name']}")
                if "if" in step and step["if"] != "matrix.python-version == '3.12'":
                    raise ValueError("Unsupported step condition")
                if "${{" in step["run"] or "${{" in str(step.get("env", {})):
                    raise ValueError("Unsupported expression in shell step")
            else:
                raise ValueError("Unknown workflow step")


class Runner:
    def __init__(self, source: Path, out: Path, timeout: int):
        self.source, self.out, self.timeout = source, out, timeout
        self.head = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=source, text=True
        ).strip()
        self.env = {
            **os.environ,
            "OPENBLAS_NUM_THREADS": "1",
            "OMP_NUM_THREADS": "1",
        }
        self.work = Path(tempfile.mkdtemp(prefix="smplcache-ci-"))
        self.workflow = yaml.safe_load(
            (source / ".github/workflows/test.yml").read_text()
        )
        validate_workflow(self.workflow)
        self.allowed = json.loads(
            (source / "scripts/ci/expected-skips.json").read_text()
        )

    def run(self, name, command, cwd=None, env=None):
        target = self.out / name
        target.parent.mkdir(parents=True, exist_ok=True)
        started = time.monotonic()
        status = {"head": self.head, "command": command, "exit": None}
        print(f"START {name}", flush=True)
        try:
            with target.with_suffix(".log").open("w") as log:
                process = subprocess.Popen(
                    ["bash", "-euo", "pipefail", "-c", command],
                    cwd=cwd or self.source,
                    env={**self.env, **(env or {})},
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                )
                try:
                    status["exit"] = process.wait(timeout=self.timeout)
                except BaseException:
                    os.killpg(process.pid, signal.SIGTERM)
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        os.killpg(process.pid, signal.SIGKILL)
                        process.wait()
                    raise
            if status["exit"]:
                raise RuntimeError(f"{name} failed; see {target.with_suffix('.log')}")
        except BaseException as error:
            status["error"] = str(error)
            raise
        finally:
            status["seconds"] = round(time.monotonic() - started, 3)
            write_json(target.with_suffix(".json"), status)
            print(f"END {name}: {status['exit']}", flush=True)

    def checkout(self, name):
        path = self.work / name
        self.run(
            f"{name}/checkout",
            f"git clone --no-hardlinks {shlex.quote(str(self.source))} {shlex.quote(str(path))}"
            f" && git -C {shlex.quote(str(path))} checkout --detach {self.head}",
        )
        return path

    def steps(self, job, path, prefix, env, version=None):
        for index, step in enumerate(job["steps"]):
            if "run" not in step:
                continue  # Checkout, Python and artifact handling are explicit here.
            if "if" in step and version != "3.12":
                continue
            command = step["run"]
            # The workflow's absolute smoke path would race across matrix jobs.
            command = command.replace("/tmp/smoke_venv", str(path / ".smoke-venv"))
            self.run(
                f"{prefix}/step-{index:02d}",
                command,
                path,
                {**env, **step.get("env", {})},
            )
            environment = Path(env["GITHUB_ENV"])
            if environment.exists():
                for line in environment.read_text().splitlines():
                    if "=" not in line:
                        raise ValueError("Unsupported GITHUB_ENV syntax")
                    key, value = line.split("=", 1)
                    env[key] = value

    def job(self, name, version):
        path = self.checkout(name)
        target = self.out / name
        env = {
            "PATH": f"{path}/.venv/bin:{self.env['PATH']}",
            "GITHUB_SHA": self.head,
            "GITHUB_WORKSPACE": str(path),
            "GITHUB_ENV": str(target / "github-env"),
            "PYTEST_ADDOPTS": f"--junitxml={target}/junit.xml -ra",
        }
        self.run(f"{name}/venv", f"uv venv --seed --python {version} .venv", path)
        try:
            job = self.workflow["jobs"][
                "build" if name.startswith("matrix") else "live-databases"
            ]
            if name == "native":
                for service_name, service in job["services"].items():
                    if set(service) - {"image", "env", "ports", "options"}:
                        raise ValueError("Unsupported service configuration")
                    args = ["docker", "run", "-d", "--name", f"smpl-ci-{service_name}"]
                    for key, value in service.get("env", {}).items():
                        args.extend(["-e", f"{key}={value}"])
                    for port in service.get("ports", []):
                        args.extend(["-p", str(port)])
                    args += shlex.split(service.get("options", "")) + [service["image"]]
                    self.run(f"{name}/service-{service_name}", shlex.join(args), path)
                    self.run(
                        f"{name}/ready-{service_name}",
                        "for i in $(seq 1 120); do "
                        f"test \"$(docker inspect --format '{{{{.State.Health.Status}}}}' smpl-ci-{service_name})\" = healthy && exit 0; "
                        "sleep 1; done; exit 1",
                    )
            self.steps(job, path, name, env, version)
            self.run(f"{name}/dependencies", "python -m pip freeze", path, env)
            self.run(f"{name}/source-clean", "git diff --exit-code HEAD", path, env)
            if name == "native":
                result = {
                    "live": validate_junit(target / "junit.xml", {}),
                    "production": validate_junit(
                        path / ".review-results/production-native/junit.xml",
                        self.allowed["native"],
                        NATIVE_REQUIRED,
                    ),
                }
            else:
                result = validate_junit(target / "junit.xml", self.allowed[version])
            return result
        finally:
            evidence = path / ".review-results"
            if evidence.exists():
                shutil.copytree(evidence, target / "artifacts", dirs_exist_ok=True)

    def cleanup(self):
        # Only fixed service names created by this runner on the admitted empty daemon.
        names = [
            f"smpl-ci-{x}" for x in self.workflow["jobs"]["live-databases"]["services"]
        ]
        names += ["mssql2022", "smplcache-demo-ci"]
        names += [f"smpl-prod-redis-{p}" for p in range(7000, 7006)]
        with (self.out / "cleanup.log").open("w") as log:
            subprocess.run(
                ["docker", "rm", "-fv", *names], stdout=log, stderr=log, timeout=60
            )
        remaining = set(
            subprocess.check_output(
                ["docker", "ps", "-a", "--format", "{{.Names}}"],
                text=True,
                timeout=30,
            ).splitlines()
        ).intersection(names)
        if remaining:
            raise RuntimeError(
                f"Owned containers were not cleaned up: {sorted(remaining)}"
            )
        shutil.rmtree(self.work)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disposable-host", action="store_true", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--jobs", type=int, choices=range(1, 5), default=4)
    parser.add_argument("--step-timeout", type=int, default=3600)
    parser.add_argument("--probe-only", action="store_true")
    args = parser.parse_args()
    if sys.platform != "linux" or os.geteuid() != 0:
        parser.error("Use root in a fresh disposable Linux VM (see docs/linux_ci.md)")
    if args.step_timeout < 1:
        parser.error("--step-timeout must be positive")
    source = Path(__file__).resolve().parents[2]
    if subprocess.check_output(
        ["git", "status", "--porcelain"], cwd=source, text=True
    ).strip():
        parser.error(
            "Commit changes first; validation must use an immutable clean checkout"
        )
    if subprocess.check_output(["docker", "ps", "-aq"], text=True).strip():
        parser.error("Refusing a Docker daemon with existing containers")
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    runner = Runner(source, out, args.step_timeout)
    summary = {
        "head": runner.head,
        "passed": False,
        "scope": "probe" if args.probe_only else "release",
        "results": {},
    }
    workflow = source / ".github/workflows/test.yml"
    summary["workflow_sha256"] = hashlib.sha256(workflow.read_bytes()).hexdigest()
    try:
        runner.run("capabilities", "bash scripts/ci/probe.sh")
        if not args.probe_only:
            with concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs) as pool:
                pending = {
                    pool.submit(runner.job, "matrix-" + v, v): v for v in VERSIONS
                }
                errors = []
                for future in concurrent.futures.as_completed(pending):
                    version = pending[future]
                    try:
                        summary["results"][version] = future.result()
                    except Exception as error:
                        errors.append(f"{version}: {error}")
                if errors:
                    raise RuntimeError("; ".join(errors))
            summary["results"]["native"] = runner.job("native", "3.12")
            runner.run("images", "docker image inspect $(docker image ls -q | sort -u)")
        summary["passed"] = True
    except BaseException as error:
        summary["error"] = str(error)
        raise
    finally:
        try:
            runner.cleanup()
        except Exception as error:
            summary["passed"] = False
            summary["cleanup_error"] = str(error)
            raise
        finally:
            write_json(out / "summary.json", summary)
            manifest = {
                str(p.relative_to(out)): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in sorted(out.rglob("*"))
                if p.is_file()
            }
            write_json(out / "sha256.json", manifest)


if __name__ == "__main__":
    main()
