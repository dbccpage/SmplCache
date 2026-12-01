# Hiring-manager demonstration plan

Status: planned, not implemented by this document. Baseline: `ddbf10d02e7507953fc8c869746df9e1219e9555`. Prepared November 13, 2026.
Tracking epic: [#75 — hiring-manager Docker demo](https://github.com/dbccpage/smplcache/issues/75). Related commercial epic: [#68](https://github.com/dbccpage/smplcache/issues/68).

## Outcome and priority

Build a concrete, reproducible demonstration for a hiring manager and engineering team: **real PostgreSQL, Redis and SQL Server containers, real database changes, visible cache decisions, correct results and honest failure handling**. The audience should be able to assess Jeremy's database and full-stack engineering judgment.

This is a separate, earlier exit from the commercial roadmap. It can be prioritized while seeking employment and reused later for customer discussions. It does not depend on winning a benchmark, finding a paying customer, completing every item in #28 or building a managed service. Present the work as one concrete example from the broader period of independent work; verify dates and personal contribution rather than asserting unsupported chronology or authorship.

## What already exists

- `tests/production_native.py`: PostgreSQL native source/publication/recovery scenarios, authenticated readers and Redis integration.
- `tests/test_live_containers.py`: actual PostgreSQL, Redis and SQL Server checks. In the inspected SQL Server aggregate test at line 606, real DML is followed by a harness-constructed `WriteEvent`; this is not native SQL Server CDC capture.
- `demo/scenarios/runner.py`: seeded SQLite-oracle demonstration. Useful for explanation, but not evidence that the current web lab is wired to PostgreSQL/SQL Server/Redis.
- `docs/linux_ci.md` and the hosted runner: full release verification on exclusively owned disposable Linux. Reuse provisioning knowledge, not destructive full-suite behavior on a shared Docker daemon.
- Existing exact-revision CI receipts, source, tests and failure/recovery contracts.

## The interview story

| Segment | What the audience sees | Engineering skill demonstrated |
| --- | --- | --- |
| 0:00–0:45 | The problem: repeated aggregate reads, changing source data and the danger of incorrect invalidation | Problem definition and scope |
| 0:45–1:30 | Containers, schema, architecture and one source SQL result | Database design and deployability |
| 1:30–3:30 | Irrelevant-column change → KEEP; relevant amount change → REPAIR; cache and SQL values shown together | Dependency analysis, exact arithmetic and incremental state |
| 3:30–5:00 | Insufficient evidence → refused cache answer; explicit fallback/rebuild | Correctness boundaries and defensive design |
| 5:00–6:30 | PostgreSQL transaction/restart behavior; concise separate SQL Server native-SQL/replay example | Transactions, recovery, adapter design and cross-dialect testing |
| 6:30–8:00 | One regression, evidence receipt, current limitation and next experiment | Testing, debugging, operational judgment and honest communication |

The story can be shortened to five minutes. Keep detailed tenant, failover and schema-normalization cases in a deeper technical session. Do not cram the entire repository into the first demonstration.

Show the distinction between the application's origin query, control/metadata checks, cache maintenance and the independent verification query. “No rebuild needed” must not be presented as “zero database calls” unless instrumented evidence actually establishes that claim.

## Delivery stages and timing

| Stage | Engineering hours | Usable result |
| --- | ---: | --- |
| 1. Build a repeatable hosted Docker lab | 6–10 | PostgreSQL 16 + Redis 7 + SQL Server 2022 Developer running in an disposable Brev Linux VM, with a short verified scenario and reset/stop commands. |
| 2. Show live preserve, repair, refusal and recovery | 10–18 | A five-to-eight-minute demonstration with real DML, cache decisions and independently checked SQL results. |
| 3. Package and rehearse the hiring-manager walkthrough | 4–8 | A private presentation kit, a reproducible demo and a short fallback recording, ready for a hiring manager and engineers. |

**Total estimate: 20–36 implementation/review hours**, plus approximately **1–2 hours of Jeremy's rehearsal**. These are estimates from reusing the existing integrations, not a delivery guarantee. At 8–12 execution hours/week, roughly 2–5 weeks; at only 2–4 hours/week and no other executor, roughly 5–18 weeks. Execution uses Brev and the existing Render site; Docker on the laptop is excluded. No assumed hire or extra cloud spend.

The first terminal-only lab is a useful intermediate deliverable after stage 1. A new native SQL Server CDC connector, a polished new UI, ARM emulation support and broad performance optimization are outside the initial estimate.

## Stage 1 — Build a repeatable hosted Docker lab

Tracking issue: [#76](https://github.com/dbccpage/smplcache/issues/76).

Dependencies: No dependency on commercial epic #68, a customer, or a performance win.
Estimate: 6–10 engineering hours. Owner: Codex implementation; Jeremy provides targeted database review.

### Tasks

- [x] Confirm hosted-only execution. Do not install or run Docker/WSL workloads on the laptop.
- [ ] Use an exclusively owned disposable Brev CPU VM, with Vercel lifecycle control and independent automatic deletion.
- [ ] Pin/record images and application revision; build PostgreSQL wal2json configuration ahead of the interview and use SQL Server Developer only for development/demonstration under its terms.
- [ ] Add readiness checks, unique project resources, isolated demo databases, loopback-only database access and generated throwaway credentials kept out of output. Bound each service appropriately; the worker's 512 MiB gate is not SQL Server's memory budget.
- [ ] Provide start, verify, reset and stop entry points with useful diagnostics; remove only owned demo resources and preserve evidence before reset.
- [ ] Capture a real native SQL query and cache result from the running lab; keep this terminal-only version usable before adding presentation polish.

### Acceptance

- [ ] Start from a clean owned environment, reach service readiness and capture actual server versions, Git SHA and results.
- [ ] Reset/re-run twice and stop cleanly without touching unrelated containers, databases or volumes.
- [ ] Existing Brev/Vercel/Render accounts support hosted execution; no production data, AI service or paid GitHub Actions is required.

## Stage 2 — Show live preserve, repair, refusal and recovery

Tracking issue: [#77](https://github.com/dbccpage/smplcache/issues/77).

Dependencies: Hiring demo stage 1.
Estimate: 10–18 engineering hours. Owner: Codex implementation; Jeremy provides targeted database review.

### Tasks

- [ ] Use a small orders/revenue workload, fixed reproducible seed and exact Decimal values. Display source database, change source, committed boundary, decision/reason, cache value and independent SQL result.
- [ ] Demonstrate KEEP on an irrelevant-column update and REPAIR on a supported aggregate update; count full-result rebuilds separately from metadata/source checks and oracle queries.
- [ ] Demonstrate missing required evidence or an unsupported change producing an explicit refusal/no cached answer, followed by a verified aligned rebuild or authorized origin fallback.
- [ ] Use the existing PostgreSQL production worker for native WAL-to-Redis behavior; show commit versus rollback and one controlled worker-stop/restart scenario if reliable within the timebox.
- [ ] Add a visibly separate SQL Server scenario: actual T-SQL writes and native SQL oracle, with explicitly labeled scripted before/after event replay unless native SQL Server CDC capture is implemented and separately verified. Do not imply the PostgreSQL production worker supports SQL Server.
- [ ] Use terminal panes first or a thin hosted Render view backed by actual lab data. The current seeded SQLite web lab can explain concepts, but it must not be relabeled as connected to the three real database containers.
- [ ] Include one tenant-isolation or policy-boundary example, with exact trust assumptions, if it fits the walkthrough; keep extra scenarios in the deep-dive appendix.
- [ ] Retain machine-readable results, failures and a deterministic replay. Timings are local diagnostics, not a competitive speed claim.

### Acceptance

- [ ] A viewer can change an input and observe actual database/cache behavior rather than a prerecorded animation or hardcoded success indicator.
- [ ] Every served demonstration value agrees with its declared source boundary; missing evidence is visibly withheld/refused.
- [ ] PostgreSQL native capture, SQL Server harness replay and any SQLite illustration are unmistakably distinguished.
- [ ] Focused regressions and appropriate hosted release checks pass on the demo implementation revision; existing gates are preserved.

## Stage 3 — Package and rehearse the hiring-manager walkthrough

Tracking issue: [#78](https://github.com/dbccpage/smplcache/issues/78).

Dependencies: Hiring demo stages 1–2, with implementation limits recorded.
Estimate: 4–8 engineering hours. Owner: Codex implementation; Jeremy provides targeted database review.

### Tasks

- [ ] Write a 60-second explanation of the problem and your contribution, a five-to-eight-minute runbook and a 20-minute architecture/code deep dive.
- [ ] Map the work to database/full-stack engineering evidence: SQL semantics, transactions/CDC, state and cache design, APIs, debugging, Docker, tests, security boundaries and delivery tradeoffs.
- [ ] Prepare one architecture diagram and direct code/test pointers, including one concrete bug/failure and its regression evidence. Explain a limitation and the next experiment candidly.
- [ ] State which parts Jeremy designed/reviewed/implemented and how tools assisted. Verify chronology and resume claims; do not label this single repository a year-long production deployment or invent users/savings.
- [ ] Record a short real run with commit/date and preserve a sample incident/evidence bundle. Label recording and live execution clearly.
- [ ] Rehearse once from a cold clean environment and twice from the prepared state. Proposed targets after images are cached: ready within ten minutes, presentation under eight; measure actual timings.
- [ ] Prepare private screen-share or owner-approved limited access; keep the repository private and secrets/customer data out of the presentation. Any external sharing is a separate owner decision.
- [ ] Write a fallback: if the local lab fails in an interview, show the clearly dated recording and evidence, then explain the failure rather than pretending it was live.

### Acceptance

- [ ] A second person can follow the runbook, understand why each result occurred and find its source/test evidence.
- [ ] Jeremy can explain architecture, one failure mode, the tradeoffs and next steps without relying on an agent during the presentation.
- [ ] The kit is usable before commercial readiness: no customer contract, fundraising, universal performance win or public repository is required.
- [ ] Record achieved demo startup/presentation times and remaining known limitations.

## Local runtime and resource boundary

Use a dedicated disposable WSL2 Linux environment on the Windows laptop, or an equivalent exclusively owned Linux Docker host. Docker Desktop/another existing engine may be used for a demo-specific non-destructive harness after preflight; do not send the existing full release runner at a shared engine. The Windows PATH check found `wsl.exe` and no `docker` command; Docker availability inside WSL, daemon readiness and actual laptop capacity remain unverified.

SQL Server's documented Linux container support is x86-64, with at least 2 GB RAM for SQL Server itself. The whole stack requires more. Start planning around an **8 GB Linux-environment budget and 16 GB host RAM**, then measure; these are proposed lab allowances, not verified minimums or observations of this laptop. Sequential database scenarios can reduce contention. [Microsoft container guidance](https://learn.microsoft.com/sql/linux/quickstart-install-connect-docker?view=sql-server-ver16).

Use a unique Compose project name, owned volumes/networks and explicit local bindings. Verify ownership before reset/removal; never use blanket Docker prune or stop unrelated services. Compose project names group resources but are not a security boundary. [Docker project naming](https://docs.docker.com/compose/how-tos/project-name/).

SQL Server Developer is for this development/demo use, not a proposed production license. Follow its terms during actual setup. Keep throwaway credentials out of screenshots, shell history, evidence and the repo. Pre-fetch/build images before an interview; explain that initial downloads need network access.

A disposable hosted Linux worker is an optional fallback if the laptop cannot support the lab, within the existing budget and cleanup rules. It is not required to stay running for interviews. Local demonstration does not move production CI back onto the laptop.

## Intended artifacts, not yet created

- Demo-specific Compose/configuration and scoped start/verify/reset/stop entry points.
- A deterministic scenario driver with native PostgreSQL capture and clearly labeled SQL Server event replay.
- A concise live view or terminal layout showing DML, decisions, values, offsets and oracle agreement.
- A README with prerequisites and troubleshooting; a short architecture diagram and five-to-eight-minute speaking script.
- A manifest tied to the demonstrated revision, result log, selected source/test links and a short dated recording.
- Draft resume/project description checked against actual contributions and evidence; no fabricated production adoption or business impact.

Reuse one set of lab code/evidence with the commercial roadmap. Track shared changes in both plans without counting the same engineering hours twice.

## Completion and pause

Done means the actual supported local setup is documented, the real three-service demonstration passes its declared assertions, reset/recovery and evidence are checked, and Jeremy has rehearsed the technical explanation. It does not mean commercial performance or production readiness is established.

If time disappears, preserve the working stage, exact revision, last result, next command/task and cleanup status. A recorded genuine run and a technical walkthrough remain usable while later polish is parked. No recruiting messages, source sharing, publication, new services or spending are authorized by the creation of this plan.

