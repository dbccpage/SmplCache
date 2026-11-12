# Production release gates and evaluation protocol

The seven SQL phases of [issue #28](https://github.com/dbccpage/smplcache/issues/28)
extend a bounded maintenance library. They do not complete a general cache
service. All obligations below remain **open release blockers** until the named
end-to-end evidence exists. Passing a local fixture establishes only that fixture.
The [PR 27 review](reviews/pr27-publication-and-testing.md) remains the baseline
publication/recovery contract; the [SQL matrix](sql_coverage.md) describes the
implemented operator profiles.

| Gate | Existing bounded behavior | Evidence still required before closing |
| --- | --- | --- |
| Identity and durable ownership | Explicit relation identities, context keys and serialized-owner assumption | Versioned source/query/schema/security/codec/binary identities; durable fencing lease tested against stale or competing writers |
| Transaction publication and acknowledgement | A watched standalone-Redis transaction can publish one value and its receipt/epoch/default watermark | One atomic transaction generation for every affected output, auxiliary-state/snapshot reference, receipts and source offset; upstream acknowledgement only after publication; multi-output crash tests |
| Aligned reconstruction and replay | SQLite/DuckDB substrate and WAL/recovery fixtures within declared profiles | Snapshot-to-log alignment, replay deduplication, unknown EXEC outcome recovery, retention gaps, incompatible versions and source/store restart on real services |
| Reader freshness and authorization | Supplied trusted context/policy binding and partitioned maintenance | Read-your-writes token or origin fallback, isolation contract, privilege/policy revocation, authenticated context custody and no cross-tenant reuse through restart/failover |
| Native DML contract | Decoded row INSERT/UPDATE/DELETE and selected native examples | Complete effects matrix for UPSERT/MERGE, COPY/bulk, TRUNCATE, large/multi-statement transactions, savepoints/rollback, triggers/cascades, partitions and schema changes; unobserved effects must gate dependent reads |
| Operational recovery and limits | Deterministic refusal, rollback and mutation fixtures | Faults at every publication/ack boundary; duplicate/reordered/gapped CDC; failover, disk-full, corrupt snapshots, bounded total memory, lag/backpressure, recovery duration and reproducible incident bundles |
| Redis Cluster | Standalone watched Redis publication only | Hash-slot/manifest design and multi-node tests for the complete transaction-generation protocol |

The native suite and historical successful CI runs do not close these gates as a
group. Operator tests also do not establish unrestricted precision or implicit
type coercion: retain the refusal boundaries and exact admitted profiles in each
phase contract. Every repaired regression must be rerun on the eventual review
head, followed by Black, mypy, the full non-container suite, required native CI
and applicable browser/mutation checks. A test definition alone is not a receipt.

## First deployment profile under validation

The requested first profile is [PostgreSQL 16 with Redis 7, including Redis
Cluster](production_profile.md). It now has a dedicated generation protocol,
native source worker, reader authorization boundary, bounded container and native
release suite. The legacy diagnostic API retains the bounded behavior in the
table above. The production implementation does not expand the SQL admission
matrix or certify other databases.

| Gate | Implementation and executable checks |
| --- | --- |
| Identity and ownership | `production.Authority`; identity mismatch, durable lease/fence, stale owner and concurrent native control-session tests |
| Publication and ack | Whole-generation SQL transaction; five process-death boundaries, unknown commit reply and retained replay tests |
| Reconstruction and replay | `PostgresSource.snapshot`; exported-snapshot alignment, native slot/retention checks, process restart and independent SQL oracle |
| Readers and authorization | Signed grants, minimum LSN, bounded-lag clock, native SELECT/schema USAGE revocation, context isolation and epoch tests |
| Native DML | `tests/production_native.py`; eleven committed/aborted DML scenarios plus explicit TRUNCATE/DDL/partition/inheritance/RLS/replica-identity refusal |
| Recovery and limits | Fault and mutation campaigns, bounded codec/state, backpressure, disk-full/corruption, non-root 512 MiB container, redacted incident artifacts |
| Redis Cluster | One generation key per namespace, six-node native cluster, failover recovery and stale-copy refusal; bounded reads through a live slot migration (CI). Down-cluster classification and unreachable-owner failover of bounded reads are tested locally only, not in CI |

These implementations remain **pending release evidence** until the required
checks pass on their review head. Native receipts are retained as the
`production-native-results` Actions artifact; mutation evidence is separate.
PostgreSQL primary promotion requires origin fallback and a new aligned
namespace; transparent promotion is outside this first profile.

## Strict-read performance: unqualified

The strict `Reader` is **performance-unqualified**. Its correctness gates pass,
but no run has met the acceptance target below, and the CI evidence shows it is
far slower than origin SQL under write load. Do not choose strict mode for
latency or origin offload until a qualification run passes. The bounded
`BoundedReader` has the stronger performance case, with the weaker freshness
and revocation guarantees stated in the [production profile](production_profile.md).

Latest recorded evidence (CI run
[42956256217](https://github.com/dbccpage/smplcache/actions/runs/42956256217),
PR #43 head `4b0fe3d`, shared GitHub runner, 8 readers, about 20 source
writes/s, 15 s per phase):

| Metric | Strict cache | Bounded cache | Origin SQL |
| --- | ---: | ---: | ---: |
| Reads | 294 | 58,764 | 87,997 |
| Hit rate | 28.6% | 99.4% | n/a |
| p50 latency | 434 ms | 1.74 ms | 1.02 ms |
| p99 latency | 605 ms | 6.41 ms | 7.92 ms |

The 48.15 source transactions per completed strict read in that artifact is a
whole-workload ratio that includes the writer and worker, not a per-read count.

**Separation from CI.** `test_production_read_contention_during_publication`
asserts correctness only (every hit equals a committed origin value; generations
never regress per reader). It records latency and hit rate as evidence and is
not a latency gate: shared runners are too noisy for a merge blocker.

**Qualification.** Run the contention test on a controlled host (dedicated
machine, no other load, PostgreSQL 16 and Redis 7 on the same LAN, versions and
hardware recorded in the run manifest), at least three independent times, then:

```sh
python scripts/qualify_read_contention.py run1/read-contention-strict.json run2/... run3/...
```

**Acceptance target** (proposed, encoded in that script): in every run, at 8
readers and about 20 writes/s, a strict hit rate of at least 90%, and strict
p50 and p99 latency no higher than origin SQL at the same load, with no worker
errors. Strict mode stays unqualified until this passes on the review head.

The checker requires version-1 strict reports configured for 8 readers, at least
15 seconds per phase and a 0.05-second write interval. It checks finite,
nonnegative, ordered latency statistics, positive sample counts, matching
hit/read/reason counts, at least one cache-phase commit and an explicit empty
worker-error list. Missing, malformed or duplicated JSON fields and repeated
reports (including copies with different formatting) fail qualification. Tests
in `tests/test_read_contention_qualification.py` pin these refusal boundaries.

Exit status 0 qualifies only the supplied measurements. Distinct report contents
do not prove independent runs, correct answers, a controlled host or a particular
revision. The version-1 report records the configured writer cadence and
cache-phase commit count, but not the origin-phase commit count or actual phase
durations. Consequently this checker cannot verify matched achieved write rates.
Retain the native correctness-test result and run manifest, and verify the
measured write load and experiment independence separately before making a
performance claim. These checks do not close issue #28's competitive benchmark
or production release gates.

## Reproducible competitive comparison

No competitive result is claimed by Phase 7. Use the current
[primary-source comparison](current_comparison.md) to choose comparable modes:
PgCache, Readyset deep/shallow separately, tuned origin SQL, an explicit
application/Redis policy, and an appropriate maintained-view/IVM baseline.
Do not label a hand-written “Redis-style” illustration a benchmark of Redis.

Before measuring, publish a run manifest containing exact software versions,
container digests, hardware, source schema/indexes, configuration, source data
and random seeds. Match freshness, transaction isolation and tenant-policy
requirements. Record unsupported queries separately from the supported-query
intersection; exclude stale or unauthorized answers from “successful” throughput.

Run cold/warm workloads, varied read/write mixes, deletion-heavy streams, skew
and phase shifts, large joins, memory pressure, restarts and failover. Check every
retained result against origin SQL at the declared committed boundary. Retain
failures, minimized streams and raw traces, including losses against a baseline.

Report distributions of p50/p95/p99 read latency, sustained throughput, origin
CPU/reads, maintenance lag, commit-to-visible latency, total cache **and auxiliary**
memory/peak RSS, network bytes, recovery time and cost per correct fresh query.
Use repeated independent runs and confidence intervals. The proposed launch
target is a material improvement on at least three representative workloads at
equivalent correctness/freshness, without unexplained held-out regressions. It is
a target, not a result or a universal market ranking.

## Optimization and research boundaries

The operator contracts state their delta/state invariants; the independent SQL
oracle tests establish bounded executable evidence. A mathematical model, native
database check and Python implementation remain separate verification subjects.

Delta consolidation, shared/factorized state, columnar/dictionary/run-end formats,
compressed indexes, cold-snapshot dictionaries, per-group publication and
cost-based admission remain candidates from issue #28. None is shipped or shown
to improve performance by this documentation phase. Each experiment must include
exact round-trip/differential tests, delete-heavy/high-entropy counterexamples,
metadata/loading/reconstruction costs, peak RSS, CPU, network and recovery costs.
The suggested 2× state-size reduction with at most 5% p99 latency regression is
a threshold for a named experiment, not a promise.

Quantum-inspired sampling or low-rank representations belong only in planning
research until measured against ordinary randomized linear algebra and simple
admission/cost policies. Include encoding, preparation, updates, memory/access
assumptions, readout, precision, failure/repetition costs and hardware in that
evaluation. No quantum advantage or exact SQL codec is established here. Stop
candidates whose assumptions or total cost fail the workload; do not introduce
approximation or floating arithmetic into an exact REPAIR claim.
