# Issue #28 status and evidence repairs

Assessment date: 2026-11-12. Source baseline: `4bb5eb1e9ad0e884ecc7d19e42152c207d173fde`.
This is a dated assessment of [issue #28](https://github.com/dbccpage/smplcache/issues/28),
not a release approval or a replacement for its acceptance criteria.

## Already merged

The first-parent history contains all seven ordered SQL phase PRs. Phase 0's
baseline is retained in [SQL coverage](../sql_coverage.md).

| Phase | Merged implementation |
| --- | --- |
| 1: predicates and conditional aggregates | [#29](https://github.com/dbccpage/smplcache/pull/29) |
| 2: tenant, role and session context | [#31](https://github.com/dbccpage/smplcache/pull/31) |
| 3: stateful aggregates and ordered results | [#32](https://github.com/dbccpage/smplcache/pull/32) |
| 4: CTEs, membership and set operations | [#33](https://github.com/dbccpage/smplcache/pull/33) |
| 5: windows and recursive-query fallback | [#34](https://github.com/dbccpage/smplcache/pull/34) |
| 6: certificate exports and verification | [#35](https://github.com/dbccpage/smplcache/pull/35) |
| 7: executable coverage and comparison | [#36](https://github.com/dbccpage/smplcache/pull/36) |

PR #37 and subsequent production changes implement a bounded PostgreSQL 16 /
Redis 7 profile. Merged code and test definitions do not establish all of the
epic's release or comparative-performance obligations.

## Reproduced defect and repair

The strict-read qualification script returned no failures for a report with
`NaN` hit rate and latencies. It also counted the same report three times as
three independent runs. Neither is valid evidence for the epic's measured
performance requirement.

The repair validates the report version and workload settings, finite ordered
statistics, sample/hit/reason consistency and worker status before comparing
performance. It refuses unreadable/malformed JSON and repeated reports,
including copies with different whitespace or key ordering. Regression tests
cover both valid measurements and these refusal boundaries, plus the actual
hit-rate and latency thresholds.

The checker still cannot authenticate reports or infer independent experiments
from distinct contents. The version-1 format also lacks enough measurements to
verify matched achieved write rates. These limits are explicit in the
[qualification protocol](../production_release_gates.md#strict-read-performance-unqualified).

The full-suite run also exposed an existing invalid SQLite trigger fixture in
`tests/test_write_provenance_r5.py`. SQLite rejected its schema-qualified UPDATE
targets before the provenance assertions could execute. The fixture now uses
valid unqualified targets in the trigger body, retaining the `main.other`
trigger binding and both fail-closed assertions.

Linux matrix validation subsequently exposed two older-Python test assumptions.
The transaction rollback test now exercises an explicitly opened transaction on
every supported Python and additionally tests `autocommit=False` when that API
exists (Python 3.12+). The BLOB test asserts the unavailable-API boundary on
Python 3.10 and retains its actual incremental-write assertions on Python 3.11+.
No case is relabeled as having executed an unavailable API.

## Local validation

On Windows with Python 3.14.2:

- The initial qualification regressions reproduced 37 failures before the fix.
  The final qualification suite passes all 55 cases.
- The full non-container run reported **3,871 passed, 4 failed, 1 skipped** in
  28 minutes 32 seconds. One failure was the invalid SQLite fixture corrected
  above. After that correction, both affected suites passed **108 tests**.
- The remaining three failures are unchanged Linux-specific cluster helpers:
  two require `signal.SIGSTOP` / `signal.SIGCONT`, and one discovers a socket's
  process through `/proc`. All three were reproduced separately on Windows.
  No skip, xfail or weakened assertion was introduced for them.
- Final Black checks passed for 164 files and mypy for 51 source files. The
  SQL coverage checker passed 21 features, 38 evidence references and 57
  admission cases; the workload-report CLI smoke passed.

The final full suite was not rerun after the fixture-only correction; its
affected suite was rerun as described above. No new native-service, controlled
performance, competitor or remote CI run is claimed by this change.

## Remaining completion gates

- **Current-head release evidence:** the five checks in baseline
  [CI run 43256637760](https://github.com/dbccpage/smplcache/actions/runs/43256637760)
  were marked failed with no recorded job steps when inspected. Job logs were
  unavailable; the underlying cause was not established. This does not establish
  a code regression, and it does not supply passing native or multi-version
  evidence. Required checks must pass on the eventual review head.
- **Strict-read qualification:** no new native performance experiment was run
  for this repair. Strict mode remains performance-unqualified.
- **Competitive evaluation:** the pinned, repeated, equivalent-freshness and
  equivalent-authorization comparisons required by the epic remain necessary.
  Validating a report is not a competitor benchmark or a market superiority result.
- **Production scope:** use the [release gates](../production_release_gates.md)
  and [production profile](../production_profile.md) for supported boundaries,
  outstanding operational evidence and origin-fallback requirements.
- **Research:** compression and quantum-inspired candidates remain experiments
  subject to the epic's exactness, total-cost and stop criteria. This repair
  implements no new operator, codec or research speedup.

Issue #28 should remain open; this change repairs the qualification gate and
restores execution of an existing provenance regression.
