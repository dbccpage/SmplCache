"""Bounded mutation campaign for publication/recovery and SQL regressions.

This is a named, curated campaign, not a whole-project mutation score. A mutant
counts as killed only by a test assertion/error-free pytest run with exit 1;
collection failures, timeouts, skipped tests and broken tooling fail the campaign.
The checked-out sources are never modified. Each mutant gets an isolated copy.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
MUTANTS = [
    (
        "production-fence-unchecked",
        "production.py",
        'and doc["fence"] == lease.fence',
        "and True",
    ),
    (
        "production-generation-unchecked",
        "production.py",
        'doc["generation"] == expected_generation',
        "True",
    ),
    (
        "production-source-gap-unchecked",
        "production.py",
        "previous_offset == actual_offset",
        "True",
    ),
    (
        "production-token-signature-unchecked",
        "production.py",
        "hmac.compare_digest(signature, expected)",
        "True",
    ),
    (
        "production-token-revocation-unchecked",
        "production.py",
        'data["epoch"] == epoch',
        "True",
    ),
    (
        "production-mirror-unchecked",
        "production.py",
        "type(value) is dict and raw == encode(manifest, self.limits)",
        "type(value) is dict",
    ),
    (
        "production-snapshot-digest-unchecked",
        "production.py",
        'manifest.get("digest") == expected_digest',
        "True",
    ),
    (
        "production-read-your-writes-unchecked",
        "production.py",
        'manifest["offset"] >= grant["minimum_offset"]',
        "True",
    ),
    (
        "audit-hash-unchecked",
        "audit.py",
        '_hash({k: v for k, v in block.items() if k != "hash"}, schema) != digest',
        "False",
    ),
    (
        "audit-links-unchecked",
        "audit.py",
        'or block["previous"] != previous',
        "or False",
    ),
    ("audit-footer-optional", "audit.py", "if not ended:", "if False:"),
    (
        "audit-lsn-boundary-exclusive",
        "audit.py",
        "return current >= threshold",
        "return current > threshold",
    ),
    (
        "audit-unknown-time-skipped",
        "audit.py",
        'raise AuditError("audit_time_unavailable")',
        "return False",
    ),
    (
        "audit-receipt-not-rolled-back",
        "store_adapter.py",
        "self._audit_receipts = snap_audit_receipts",
        "pass",
    ),
    (
        "window-old-partition-ignored",
        "windows.py",
        "images = [r for r in (old, new) if r]",
        "images = [r for r in (new,) if r] or [old]",
    ),
    (
        "window-other-partitions-evicted",
        "windows.py",
        "if affected is None or atom in affected:",
        "if True:",
    ),
    (
        "window-stale-reread-accepted",
        "windows.py",
        "self._epoch += 1\n                self._loads.clear()\n                self._load_parts.clear()",
        "pass",
    ),
    (
        "window-failed-owner-readable",
        "windows.py",
        "if self._failed:",
        "if False:",
    ),
    (
        "window-partition-evidence-preserved",
        "windows.py",
        'Decision.invalidate("window_partition_evidence_missing", cert)',
        'Decision.preserve("window_partition_evidence_missing", cert)',
    ),
    (
        "recursive-reread-preserved",
        "recursion.py",
        'Decision.invalidate("recursive_cte_reread", cert)',
        'Decision.preserve("recursive_cte_reread", cert)',
    ),
    (
        "membership-empty-left-predicate-unchecked",
        "join.py",
        "membership_predicate.matches(row)",
        "pass",
    ),
    (
        "set-invalid-seed-published",
        "store_adapter.py",
        "if isinstance(runtime_state, SetCache) and runtime_state.is_invalidated:",
        "if False:",
    ),
    (
        "membership-invalid-seed-published",
        "store_adapter.py",
        "runtime_state.aux_state.is_invalidated\n                or not runtime_state.cache._from_rows",
        "False",
    ),
    (
        "cte-filter-lost",
        "rewrites.py",
        "inherited = cte_input.predicate if cte_input else None",
        "inherited = None",
    ),
    ("membership-null-poison-ignored", "membership.py", "nulls == 0", "True"),
    (
        "membership-count-overwritten",
        "membership.py",
        "self.counts.get(key, 0) + weight",
        "weight",
    ),
    (
        "membership-anti-inverted",
        "membership.py",
        "return not present",
        "return present",
    ),
    (
        "membership-checkpoint-identity-forgotten",
        "membership.py",
        'raise ValueError("membership_checkpoint_identity_mismatch")',
        "pass",
    ),
    (
        "set-union-all-deduplicated",
        "setops.py",
        "return left + right",
        "return int(left + right > 0)",
    ),
    (
        "set-intersect-becomes-union",
        "setops.py",
        "return int(left > 0 and right > 0)",
        "return int(left > 0 or right > 0)",
    ),
    (
        "set-except-right-ignored",
        "setops.py",
        "return int(left > 0 and right == 0)",
        "return int(left > 0)",
    ),
    (
        "set-delete-sign-inverted",
        "setops.py",
        "self._delta(rel, old[1], -1)",
        "self._delta(rel, old[1], 1)",
    ),
    (
        "set-checkpoint-identity-forgotten",
        "setops.py",
        'raise ValueError("set_checkpoint_identity_mismatch")',
        "pass",
    ),
    (
        "distinct-value-update-classified-noop",
        "smplcache.py",
        "and not shape.count_distinct",
        "and True",
    ),
    (
        "distinct-count-uses-multiplicity",
        "smplcache.py",
        "len(self._distinct_counts.get(g_key, {}))",
        "sum(self._distinct_counts.get(g_key, {}).values())",
    ),
    (
        "having-membership-filter-removed",
        "smplcache.py",
        "if self._having is not None:\n            for key",
        "if False:\n            for key",
    ),
    (
        "topk-frontier-forgotten",
        "topk.py",
        "self._frontier is not None and self._compare(row, self._frontier) >= 0",
        "False",
    ),
    (
        "topk-exhaustion-ignored",
        "topk.py",
        "len(self._rows) < self.spec.limit",
        "False",
    ),
    (
        "topk-null-order-inverted",
        "topk.py",
        "(-1 if term.nulls_first else 1)",
        "(1 if term.nulls_first else -1)",
    ),
    (
        "topk-restore-identity-forgotten",
        "topk.py",
        'raise ValueError("checkpoint topk identity mismatch")',
        "pass",
    ),
    (
        "topk-alias-shadowing-accepted",
        "extractor.py",
        "if any(type(expr) is exp.Alias for expr in stmt.expressions):",
        "if False:",
    ),
    (
        "context-owner-reservation-skipped",
        "context_cache.py",
        "if not self.store.reserve_context_key(key):",
        "if False:",
    ),
    ("watermark-watch-removed", "store_adapter.py", "pipe.watch(wm_key)", "pass"),
    (
        "old-receipt-reapplied",
        "store_adapter.py",
        "return _clone_certificate(cert)\n\n            # 3. Snapshot values",
        "pass\n\n            # 3. Snapshot values",
    ),
    ("redis-watch-removed", "store_adapter.py", "pipe.watch(*keys)", "pass"),
    ("decimal-rounded", "store_adapter.py", '"v": str(val)', '"v": str(float(val))'),
    (
        "null-group-stringified",
        "store_adapter.py",
        '"t": "null_group", "v": None',
        '"t": "str", "v": "NULL"',
    ),
    (
        "foreign-stream-accepted",
        "debezium.py",
        'if state.get("stream_id", self.stream_id) != self.stream_id:',
        "if False:",
    ),
    (
        "restore-publishes-before-validation",
        "debezium.py",
        "staged = copy(self)",
        "staged = self",
    ),
    (
        "sqlite-snapshot-not-opened",
        "substrate.py",
        'self.conn.execute("BEGIN DEFERRED")',
        "pass",
    ),
    (
        "snapshot-commit-not-checked",
        "substrate.py",
        'self.conn.execute("COMMIT")',
        "pass",
    ),
    (
        "metadata-namespace-unprotected",
        "store_adapter.py",
        'if key.startswith("smpl:"):',
        "if False:",
    ),
    (
        "wrong-checkpoint-type-accepted",
        "debezium.py",
        'if cache_state.get("type") != type(target_cache).__name__:',
        "if False:",
    ),
    (
        "sql-not-loses-unknown",
        "predicates.py",
        "return None if value is None else not value",
        "return not value",
    ),
    (
        "sql-or-becomes-and",
        "predicates.py",
        "return sql_or(self.left.evaluate(row), self.right.evaluate(row))",
        "return sql_and(self.left.evaluate(row), self.right.evaluate(row))",
    ),
    (
        "sql-dependency-dropped",
        "predicates.py",
        "return self.left.columns | self.right.columns",
        "return self.left.columns",
    ),
    (
        "aggregate-filter-becomes-where",
        "smplcache.py",
        "matches = shape.predicate.matches(row)",
        "matches = shape.predicate.matches(row) and (shape.aggregate_filter is None or shape.aggregate_filter.predicate.matches(row))",
    ),
    (
        "case-zero-becomes-null",
        "predicates.py",
        "return 0 if self.else_zero else None",
        "return None",
    ),
    ("like-profile-not-checked", "predicates.py", "not value.isascii()", "False"),
    (
        "is-not-null-negation-lost",
        "extractor.py",
        '(IsNotNull if node.args.get("negate") else IsNull)',
        "IsNull",
    ),
    ("context-hash-omitted", "context.py", "{context.digest}", "{'omitted'}"),
    (
        "context-int-string-collision",
        "context.py",
        'return ["int", str(value)]',
        'return ["str", str(value)]',
    ),
    (
        "context-raw-key-guard-removed",
        "context.py",
        'if key.startswith("smplctx:") and not isinstance(key, ScopedCacheKey):',
        "if False:",
    ),
    (
        "context-receipt-guard-removed",
        "store_adapter.py",
        "if decision.certificate.context_cache_key != expected:",
        "if False:",
    ),
    (
        "context-policy-inverted",
        "smplcache.py",
        'Cmp(str(col).lower(), "=", ContextParam(key))',
        'Cmp(str(col).lower(), "!=", ContextParam(key))',
    ),
    (
        "context-old-image-preserved",
        "smplcache.py",
        'return Decision.invalidate("context_column_changed", cert)',
        'return Decision.preserve("context_column_changed", cert)',
    ),
    (
        "context-login-user-conflated",
        "context.py",
        'return ContextParam("login_role", "text")',
        'return ContextParam("role", "text")',
    ),
    (
        "heads-signature-unchecked",
        "production_heads.py",
        'self.verifier.verify(envelope["head"].encode(), envelope["signature"])',
        "None",
    ),
    (
        "heads-expiry-unchecked",
        "production_heads.py",
        'require(now < head["expires_ms"], "head_expired")',
        "None",
    ),
    (
        "heads-attestation-expiry-unchecked",
        "production_heads.py",
        'require(now < head["attest_expires_ms"], "attestation_expired")',
        "None",
    ),
    (
        "heads-record-digest-unchecked",
        "production_heads.py",
        '_blob_digest(blob) == head["outputs"][key]',
        "True",
    ),
    (
        "heads-attestation-unchecked",
        "production_heads.py",
        'grant["context"] in head["subjects"].get(grant["subject"], [])',
        "True",
    ),
    (
        "heads-signer-fence-unchecked",
        "production_heads.py",
        "self.authority._owns(doc, self.lease, authority_now)",
        "None",
    ),
    (
        "heads-manifest-python-equality",
        "production_heads.py",
        'encode(doc["manifest"], self.limits) == encode(manifest, self.limits)',
        'doc["manifest"] == manifest',
    ),
    (
        "heads-deadline-after-view",
        "production_heads.py",
        "        now = t0\n",
        "        now = _now_ms(self.clock)\n",
    ),
    (
        "heads-generation-regression-accepted",
        "production_heads.py",
        'require(head["generation"] >= self._floor, "generation_regressed")\n',
        "\n",
    ),
    (
        "heads-superseded-generation-signed",
        "production_heads.py",
        'and encode(doc["manifest"], self.limits) == encode(manifest, self.limits),',
        "and True,",
    ),
]


def main() -> int:
    output = ROOT / ".review-results" / "mutation"
    output.mkdir(parents=True, exist_ok=True)
    rows = []
    for name, filename, old, new in [("baseline", "", "", ""), *MUTANTS]:
        with tempfile.TemporaryDirectory(prefix="smpl-mutation-") as directory:
            sandbox = Path(directory)
            shutil.copytree(
                ROOT / "smplcache",
                sandbox / "smplcache",
                ignore=shutil.ignore_patterns("__pycache__"),
            )
            shutil.copyfile(
                ROOT / "tests/test_review_publication.py",
                sandbox / "test_review_publication.py",
            )
            (sandbox / "tests").mkdir()
            (sandbox / "tests" / "__init__.py").touch()
            for test_file in (
                "oracle.py",
                "test_predicate_expansion.py",
                "test_tenant_context.py",
                "test_stateful_aggregates.py",
                "test_topk.py",
                "test_cte_rewrites.py",
                "test_membership.py",
                "test_setops.py",
                "test_relational_integration.py",
                "test_windows_recursion.py",
                "test_audit_export.py",
                "test_production_protocol.py",
                "test_production_heads.py",
            ):
                shutil.copyfile(
                    ROOT / "tests" / test_file, sandbox / "tests" / test_file
                )
            shutil.copytree(ROOT / "tests" / "corpus", sandbox / "tests" / "corpus")
            if filename:
                source = sandbox / "smplcache" / filename
                original = source.read_text(encoding="utf-8")
                if old not in original:
                    raise RuntimeError(f"{name}: mutation anchor missing")
                source.write_text(original.replace(old, new), encoding="utf-8")
            env = dict(os.environ)
            # Avoid importing the installed editable checkout instead of the mutant.
            env["PYTHONPATH"] = str(sandbox) + os.pathsep + str(ROOT / ".review-deps")
            env["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] = "1"
            report = sandbox / "junit.xml"
            try:
                run = subprocess.run(
                    [
                        sys.executable,
                        "-m",
                        "pytest",
                        "-p",
                        "no:cacheprovider",
                        "-q",
                        "--tb=short",
                        f"--junitxml={report}",
                        "test_review_publication.py",
                        "tests/test_predicate_expansion.py",
                        "tests/test_tenant_context.py",
                        "tests/test_stateful_aggregates.py",
                        "tests/test_topk.py",
                        "tests/test_cte_rewrites.py",
                        "tests/test_membership.py",
                        "tests/test_setops.py",
                        "tests/test_relational_integration.py",
                        "tests/test_windows_recursion.py",
                        "tests/test_audit_export.py",
                        "tests/test_production_protocol.py",
                        "tests/test_production_heads.py",
                        "-k",
                        "not operator_stream and not context_partition_stream and not stream_oracle and not near_cancellation and not transport_roundtrip_property",
                    ],
                    cwd=sandbox,
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=90,
                )
                (output / f"{name}.log").write_text(
                    run.stdout + run.stderr, encoding="utf-8"
                )
                suites = ET.parse(report).getroot().findall("testsuite")
                errors = sum(int(s.get("errors", 0)) for s in suites)
                failures = sum(int(s.get("failures", 0)) for s in suites)
                skipped = sum(int(s.get("skipped", 0)) for s in suites)
                tests = sum(int(s.get("tests", 0)) for s in suites)
                valid = tests > 0 and errors == 0 and skipped == 0
                status = (
                    (
                        "pass"
                        if run.returncode == 0 and failures == 0 and valid
                        else "invalid"
                    )
                    if name == "baseline"
                    else (
                        "killed"
                        if run.returncode == 1 and failures > 0 and valid
                        else "survived" if run.returncode == 0 and valid else "invalid"
                    )
                )
                row = {
                    "name": name,
                    "status": status,
                    "tests": tests,
                    "failures": failures,
                    "errors": errors,
                    "exit": run.returncode,
                }
            except (subprocess.TimeoutExpired, OSError, ET.ParseError) as exc:
                row = {"name": name, "status": "invalid", "error": str(exc)}
            rows.append(row)
            print(json.dumps(row), flush=True)
            if name == "baseline" and row["status"] != "pass":
                break
    evidence = {
        "scope": "curated publication/recovery and SQL boundaries only; property streams run separately",
        "source_sha256": {
            p: hashlib.sha256((ROOT / "smplcache" / p).read_bytes()).hexdigest()
            for p in sorted({m[1] for m in MUTANTS})
        },
        "results": rows,
    }
    (output / "results.json").write_text(
        json.dumps(evidence, indent=2) + "\n", encoding="utf-8"
    )
    return (
        0
        if len(rows) == len(MUTANTS) + 1
        and rows[0]["status"] == "pass"
        and all(r["status"] == "killed" for r in rows[1:])
        else 1
    )


if __name__ == "__main__":
    raise SystemExit(main())
