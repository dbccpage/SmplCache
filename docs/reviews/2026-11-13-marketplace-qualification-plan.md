# Qualification plan for the first paid smplcache offer

Prepared November 13, 2026 against `ddbf10d02e7507953fc8c869746df9e1219e9555`. This is an experiment specification, not completed performance evidence. Related [readiness review](2026-11-13-aws-marketplace-readiness.md).

## First decision: is there a useful workload?

Select an expensive, repeated aggregate that the current production runtime admits. Obtain sanitized schema, indexes, query/context shape, row count, group cardinality, read/write rates and acceptable freshness/revocation bounds. Record refusals before benchmarking. Start with a synthetic reproduction if customer data is unavailable; label it synthetic and do not infer willingness to pay from it.

Use three workloads: (1) repeated expensive tenant aggregate, (2) a skewed/delete-heavy version near the supported state bound, and (3) a cheap indexed query as a negative control. Do not enlarge state budgets until memory, recovery and refusal behavior are measured at the proposed limits. SQL outside the fragment is an unsupported case, not a zero-latency win.

## Isolation and spending

- Use a fresh disposable Linux worker exclusively owned by the experiment. Do not modify or benchmark on a worker executing release CI.
- No production credentials or databases. Native fixtures can delete test resources. Pin source, dependency versions and container digests.
- Use the existing Brev provisioning/deletion controls, an explicit experiment deadline and retained failure artifacts. Do not silently extend the CI runner lifetime. Verify deletion afterward.
- Start with a one-hour feasibility allocation at the quoted worker rate (previous quote $0.1608/hour; recheck before provisioning). This is not approval for a different provider, an always-on service or unlimited repeated trials. Keep the existing monthly admission budget intact.

## Measurements needed before a commercial claim

For each mode, keep the same schema/indexes, payload, tenant rules, connection-pool policy, resource constraints and freshness requirement. Run tuned origin SQL, an explicitly described application/Redis cache policy, and smplcache bounded mode. Strict mode is a separate profile with stronger authorization freshness; do not compare different guarantees as equivalent. Add a competitor only with a reproducible configuration and matched supported-query intersection.

1. Record cold start/bootstrap time and initial database load.
2. Warm each phase; randomize phase order. Perform at least three independently initialized runs. Retain every result, including losses.
3. Record actual phase start/end, submitted/completed requests, achieved reads and commits per second, queueing, errors and cache refusal reasons. Configured sleeps are not achieved load.
4. Measure the entire application request: cache attempt plus authorized origin fallback when needed. Report p50/p95/p99, successful throughput and error/refusal rates. Do not count stale, wrong or unauthorized responses as successful throughput.
5. Compare results against an origin oracle at a valid transaction boundary. Log source offsets and served generations. Sample freshness without implying that only the commits observed by readers represent every commit.
6. Measure source CPU/queries/WAL growth, worker and Redis CPU, peak RSS including auxiliary state, network bytes, maintenance lag and recovery time. Keep an origin-only phase without the worker to establish total operating-cost baseline, separately from equal-background-load contention experiments.
7. Inject worker restart, Redis loss, exhausted state budget, expired grants and source interruption. Require named misses and authorized origin fallback; record time to recovery and any manual work.
8. Record private-network/TLS/credential setup and verify least privilege on the actual supported AWS database profile before calling it RDS/Aurora compatible.

The current `tests/production_native.py::test_production_read_contention_during_publication` remains useful for correctness and overhead diagnostics. Its two-row fixture and version-1 report do not meet this commercial experiment specification. `scripts/qualify_read_contention.py` is the existing strict-mode target checker; do not change its thresholds or feed it copies of one run to claim qualification.

## Acceptance before a paid pilot

- All required hosted correctness/resource/security checks pass on the release revision, with skips disclosed.
- The chosen workload has repeatable useful benefit under the buyer's required freshness and tenant rules. Agree on a concrete benefit before testing; report total costs and negative controls rather than selecting only wins.
- A buyer or independent operator can install, obtain a valid entitlement, get a correct result, trigger a safe miss, upgrade/rollback and uninstall from the supplied instructions.
- No untrusted reader receives a token-minting key. Key expiry, rotation and license-service failure do not cause stale or unauthorized data to be returned.
- Deployment health and WAL retention can be monitored; support scope and escalation procedure are stated.
- The commercial license permits the purchased use. Marketplace-specific lifecycle testing is complete before calling the offer Marketplace-ready.

## Evidence manifest fields

Retain one manifest per independent run with: run ID; exact Git SHA and dirty-tree status; start/end UTC; provider instance ID/type and location; CPU/RAM/disk/cgroup limits; software versions and image digests; configuration and schema hashes; dataset size/seed/distribution; indexes; admitted query and tenant-policy identifiers; freshness and revocation limits; phase order and warmup; actual phase durations and achieved load; complete metrics and raw-log hashes; correctness/refusal results; fault timeline; cost estimate assumptions; cleanup outcome.

Store secrets separately. Include no row payloads, credentials or customer identifiers in public benchmark artifacts. Preserve redacted incident evidence sufficient to reproduce failures.
