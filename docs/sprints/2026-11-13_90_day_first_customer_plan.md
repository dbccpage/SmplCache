# SmplCache 90-day epic: first paid customer or outside investment

Planning window: **November 13, 2026–February 10, 2027** (90 calendar days, inclusive).
Status: **planned; no execution commitment or commercial outcome assumed**.
Technical baseline: `ddbf10d02e7507953fc8c869746df9e1219e9555`.
Parent GitHub epic: [#68 — first paid production customer or outside investment](https://github.com/dbccpage/smplcache/issues/68).

## Purpose and outcomes

**Earlier job-search outcome:** [hiring-demo epic #75](https://github.com/dbccpage/smplcache/issues/75) and the [separate local demonstration plan](2026-11-13_hiring_manager_demo_plan.md) define a reproducible PostgreSQL/Redis/SQL Server walkthrough for hiring managers. That track can take priority without waiting for commercial viability. Shift the commercial calendar when necessary; reuse shared work rather than adding its hours twice.

Preserve the existing software asset while fitting work around a job search and limited founder attention. The primary target is **one customer deploying the supported product in production and making the first payment**, with **$200/month** an acceptable initial price hypothesis. External investment or a paid strategic agreement is an optional alternative, not a prerequisite for progress. Customer revenue and investment remain distinct.

An honest negative result is useful: if the workload advantage or demand is absent, stop spending, preserve the evidence and leave a clear resume point. No deadline justifies weakening correctness, making unsupported superiority claims or promising unavailable support.

This commercialization epic coordinates with [technical epic #28](https://github.com/dbccpage/smplcache/issues/28); it does not reopen completed SQL phases or require all research ideas in #28 before the first narrow customer. Marketplace, a general managed service, new database families, a native rewrite and speculative research are deferred unless a measured bottleneck or buyer requirement makes one necessary.

## Existing assets — retain, do not rebuild

- Implemented evidence-based cache maintenance, SQL admission, typed values, DuckDB/SQLite rebuild integration and relational analysis.
- Opt-in PostgreSQL 16 / Redis 7 production profile with publication, authorization and recovery checks.
- Full hosted Linux validation of the baseline: Python 3.10–3.13, native database and production checks; documented skips remain explicit. Required checks passed and the disposable worker was deleted on November 13.
- Reusable Vercel-controller/Brev-worker CI independent of the laptop, with no paid GitHub Actions.
- Existing source/evidence dossier and dated reviews. These are technical assets, not buyer demand or a valuation.

## Capacity, money and operating rules

**Founder attention target: 2–4 hours/week**, allocated to one technical review, one commercial decision/conversation when relevant, and a short handoff. This is a planning constraint, not a request for an immediate commitment. Engineering execution is separate: **160–300 hours total** for the proof and one narrow supported pilot, approximately 12–23 hours/week over this window, plus commercial effort. The six sprint estimates below sum to that range.

If Jeremy performs all implementation, those execution hours are his workload. If only the 2–4 weekly hours exist, complete a smaller scoping/feasibility slice and move the remaining dates; do not pretend agents remove all human engineering review. Another engineer/operator is an option, not an assumed hire or a condition for preserving the project.

- One active engineering task at a time; tasks should leave a resumable checkpoint after a short work session. Only Sprint 1 is ready to start; later sprints are gated backlog.
- Commercial work starts early in small increments, not after all coding. Allow roughly 40–60 hours across the window for qualification, coordination and proposals if pursuing a transaction; owner currently unassigned.
- Keep existing CI near the previously agreed $20/month ceiling. New experiments must fit the shared budget or receive a concrete revised budget decision. No always-on worker, paid GitHub Actions, new paid service, hiring or legal engagement is authorized by this plan.
- Prior review cash scenarios are estimates, not this epic's approved budget. Request quotes only when a gate requires external help.
- Run destructive database checks only on fresh disposable hosts; retain evidence, cap runtime and verify cleanup.
- Release changes require the appropriate exact-revision checks. A changed claim or workload needs new evidence; unchanged evidence need not be regenerated for planning paperwork.
- Outreach, customer access, production deployment, legal terms, equity and spending remain specific owner decisions. No automatic outreach or recurring agent work is scheduled.
- Progress states: Backlog → Ready → In progress → Evidence review → Done, or Parked with a reason. A sprint is not Done merely because its calendar window ended.

## Sprint overview

| Sprint | Window | Engineering hours | Result |
| --- | --- | ---: | --- |
| 1 | November 13–26, 2026 | 6–10 | A one-page product boundary and a reproducible baseline, sufficient to resume after an interruption. |
| 2 | November 27–December 10, 2026 | 25–40 | A reproducible comparison report including losses and a go/no-go decision. |
| 3 | December 11–24, 2026 | 35–65 | A narrow release candidate another engineer can install and exercise. |
| 4 | December 25, 2026–January 7, 2027 | 10–20 | A named pilot sponsor, deployment scope, acceptance criteria and reviewable commercial terms. |
| 5 | January 8–21, 2027 | 60–115 | A measured, safely operated pilot with a production go/no-go record. |
| 6 | January 22–February 4, 2027 | 24–50 | A verified commercial outcome and a maintain/pause/expand decision. |

Dates are provisional planning windows, not promised delivery. December 25–January 7 is intentionally a lighter preparation period. The pilot sprint in particular may need to span additional weeks if execution capacity is limited. Missing a gate shifts downstream dates rather than lowering the bar.

## Sprint 1 — Select one customer problem and preserve the working baseline

Tracking issue: [#69](https://github.com/dbccpage/smplcache/issues/69).

Window: November 13–26, 2026. Engineering estimate: 6–10 hours.
Dependencies: None. Start here.
Execution owner: unassigned; Jeremy retains product/architecture and commercial decisions.

### Tasks

- [ ] Record the tested revision, hosted CI receipt, skips and worker cleanup; link existing evidence rather than rerunning unchanged checks.
- [ ] Choose one expensive admitted PostgreSQL aggregate workload and one buyer profile. Use the current PostgreSQL/Redis profile unless a concrete DuckDB opportunity justifies switching; do not build both.
- [ ] Record acceptable freshness, tenant rules, resource limits and the tuned origin/cache alternatives. Label synthetic workloads as synthetic.
- [ ] Inventory the earlier Apache-licensed releases and later proprietary additions; record questions for counsel without asserting exclusive ownership of previously granted rights.
- [ ] Prepare a short technical-fit brief and a small prospect shortlist. Jeremy reviews any actual recipient/message before outreach; no outreach is authorized by this planning issue.

### Acceptance

- [ ] One workload specification, one integration route and one measurable benefit hypothesis are recorded.
- [ ] Baseline evidence is retrievable and its scope is explicit; no paid GitHub Actions or idle worker is needed.
- [ ] Next task can be resumed from written inputs without reconstructing the chat.

**Continue/park decision:** If no execution capacity is available, park the project here with the baseline intact. A synthetic workload permits engineering exploration, not a claim of buyer demand.

## Sprint 2 — Prove or reject the workload advantage

Tracking issue: [#70](https://github.com/dbccpage/smplcache/issues/70).

Window: November 27–December 10, 2026. Engineering estimate: 25–40 hours.
Dependencies: Sprint 1 workload and constraints.
Execution owner: unassigned; Jeremy retains product/architecture and commercial decisions.

### Tasks

- [ ] Build a complete-request benchmark: cache attempt plus authorized origin fallback, maintenance and recovery costs.
- [ ] Compare tuned origin SQL, an explicit application/cache policy and the selected smplcache mode; add the relevant competing product where its supported-query intersection permits a fair comparison.
- [ ] Use two expensive workload variants and one cheap-query negative control, at least three independently initialized runs, pinned revisions/images and actual achieved load.
- [ ] Check results at a declared origin boundary; record p50/p95/p99, source CPU/work, total memory, lag, errors and refusal reasons.
- [ ] Agree the success threshold before running. A candidate screen is 3× lower p95 or 50% lower total compute at equal throughput/freshness; use a documented buyer-specific criterion if more appropriate.
- [ ] Run only on an exclusively owned disposable Linux host under the existing spending controls; retain failed evidence and verify deletion.

### Acceptance

- [ ] Raw evidence, manifests, negative results and reproduction commands exist.
- [ ] The report distinguishes CI correctness measurements from commercial performance evidence.
- [ ] A named workload passes the agreed economic/technical threshold, or the loss is recorded and the product hypothesis is revised.

**Continue/park decision:** If there is no useful advantage, stop packaging. Allow one bounded investigation of the measured bottleneck, then re-evaluate. Do not start a broad rewrite or weaken correctness gates to manufacture a win.

## Sprint 3 — Package one safe and usable integration

Tracking issue: [#71](https://github.com/dbccpage/smplcache/issues/71).

Window: December 11–24, 2026. Engineering estimate: 35–65 hours.
Dependencies: Sprint 2 benefit demonstrated, or an explicit justified exception for a paid evaluation.
Execution owner: unassigned; Jeremy retains product/architecture and commercial decisions.

### Tasks

- [ ] Package the reader mode that demonstrated benefit. If bounded mode wins, add supported worker configuration, key provisioning/rotation, trusted-reader grants and an application fallback example.
- [ ] Publish exact supported SQL, source/Redis versions, freshness/revocation behavior, capacity limits and the application changes required.
- [ ] Use an immutable release image and a locked build path; retain dependency inventory and review vulnerability findings.
- [ ] Exercise tenant separation, expired/replayed grants, resource exhaustion, restart/replay and invalidated reads without bypassing existing gates.
- [ ] Provide install, health/lag monitoring, incident bundle, upgrade, rollback and uninstall instructions.
- [ ] Qualify RDS/Aurora only if the target customer requires it; otherwise state the exclusion. Do not infer managed-service support from Docker PostgreSQL.

### Acceptance

- [ ] An independent operator can obtain a correct result and trigger a safe origin fallback from the supplied instructions.
- [ ] Required hosted Linux checks pass on the release revision, with skips and limitations disclosed.
- [ ] No reader outside the trusted application boundary receives a grant-minting key; failed licensing or cache operation cannot produce unauthorized/stale hits.

**Continue/park decision:** If implementation exceeds the estimate or needs a new architecture/connector, re-scope and extend dates. Do not sell a general production capability on a narrow test result.

## Sprint 4 — Secure a scoped pilot and prepare commercial terms

Tracking issue: [#72](https://github.com/dbccpage/smplcache/issues/72).

Window: December 25, 2026–January 7, 2027. Engineering estimate: 10–20 hours.
Dependencies: Sprint 1 discovery can begin early; committing a production pilot requires Sprints 2–3 evidence.
Execution owner: unassigned; Jeremy retains product/architecture and commercial decisions.

### Tasks

- [ ] Treat the holiday window as a low-capacity interval: prepare asynchronous materials and move meetings around actual availability.
- [ ] Prepare a concise demonstration and benchmark brief; approved outreach and follow-up can run alongside earlier sprints rather than waiting for this window.
- [ ] Find one sponsor with a suitable workload, authority to evaluate, a next meeting and an identified budget/decision owner.
- [ ] Draft an evaluation/production license, price, limited support obligations, data handling, stop/rollback conditions and acceptance criteria for owner and legal review.
- [ ] Use $200/month as an initial price hypothesis for one supported customer-hosted deployment, with infrastructure separate; change it only through an explicit commercial decision.
- [ ] Maintain a separate optional investor/strategic-buyer brief; do not count an introduction, LOI or verbal interest as money.

### Acceptance

- [ ] A named sponsor and deployment environment are recorded, or the absence of demand is explicitly recorded.
- [ ] Pilot scope, price, obligations, acceptance and payment trigger are concrete and reviewed before commitment.
- [ ] No broad exclusivity, equity, license change or customer promise is made by an agent without owner authorization.

**Continue/park decision:** Without a suitable sponsor, continue only limited discovery and preservation work. Do not build speculative features or assume production support obligations.

## Sprint 5 — Validate the pilot in the customer's intended environment

Tracking issue: [#73](https://github.com/dbccpage/smplcache/issues/73).

Window: January 8–21, 2027. Engineering estimate: 60–115 hours.
Dependencies: Sprints 2–4; approved access, terms and customer change process.
Execution owner: unassigned; Jeremy retains product/architecture and commercial decisions.

### Tasks

- [ ] Start in isolated nonproduction or shadow operation using customer-approved data; do not point destructive repository tests at customer databases.
- [ ] Establish actual privileges, TLS/key custody, source identity, CDC/snapshot alignment, capacity and the acceptable freshness contract.
- [ ] Measure sustained workload benefit and total operating effort; choose a soak duration from observed workload cycles, including a peak cycle.
- [ ] Exercise recovery, lag/WAL growth alerts, resource limits, upgrade/rollback and origin fallback in a safe test environment.
- [ ] Keep a redacted incident log and a small support runbook; budget the support obligation rather than assuming founder availability around the clock.
- [ ] Promote only the qualified scope through the customer's approved production change process; retain exact release and acceptance evidence.

### Acceptance

- [ ] Customer acceptance includes measured benefit, correct results, operational ownership and explicit limitations.
- [ ] Required release checks and relevant environment-specific tests pass; failure evidence is retained.
- [ ] Production use, if approved, has a rollback path, monitoring and an accountable support owner.

**Continue/park decision:** If the environment or economics fails, remain nonproduction or roll back through the approved process. A two-week window is provisional: this sprint's 60–115 hours needs sufficient execution capacity or a later completion date.

## Sprint 6 — Collect first revenue or close a concrete funding decision

Tracking issue: [#74](https://github.com/dbccpage/smplcache/issues/74).

Window: January 22–February 4, 2027. Engineering estimate: 24–50 hours.
Dependencies: Sprint 5 for paid production; funding discussions can proceed earlier using accurately scoped evidence.
Execution owner: unassigned; Jeremy retains product/architecture and commercial decisions.

### Tasks

- [ ] For the customer route, confirm the agreed production acceptance, execute approved terms, issue the agreed invoice and record actual payment when received.
- [ ] Capture the customer's value and support burden; obtain permission before using names, quotes or metrics publicly.
- [ ] For a strategic/investment route, prepare the evidence and ownership dossier plus use of funds, accountable team, rights and deliverables for review; retain counsel-reviewed executed documents and actual funds receipt.
- [ ] Keep paid pilot fees, recurring software revenue, investment proceeds and acquisition/license proceeds separate.
- [ ] Review unit economics and ongoing support capacity. A first $200/month customer is a valid outcome; it does not establish product-market fit.
- [ ] Prepare a release handoff and a bounded next backlog. Do not automatically add a managed service or further database platforms.

### Acceptance

- [ ] Record one of: paid production customer; paid evaluation; completed external financing/strategic transaction; evaluation in progress; no commercial result.
- [ ] For the primary success case, a real customer is running the supported production scope under agreed terms and the first payment has been received.
- [ ] For financing success, executed terms and funds received are recorded; an LOI or milestone commitment alone is not cash received.

**Continue/park decision:** If there is no payment or credible sponsor, preserve the assets and pause expansion. Do not incur hiring or recurring infrastructure costs against hoped-for funding.

## Closing review — February 5–10

Record the actual commercial outcome, ongoing customer obligations, spend, remaining risks and one next action. An active paid customer must continue receiving agreed support even if new development is parked. A funded company must meet its actual commitments. Otherwise, remove idle resources, preserve the dossier and stop expansion without deleting source or evidence.

## Resume packet and pause protocol

Every task handoff records: tested commit; branch/PR/issue; inputs; last command/result; evidence location and hashes where applicable; current blocker; next concrete action and rough duration; outstanding costs/resources; needed owner decision. Store no credentials in the packet.

When capacity disappears, mark the work Parked, preserve dirty work safely, stop disposable infrastructure, note any customer obligations and leave the next action. Resume by checking current code/CI/resource state, not by rerunning the entire original plan. Job-search time has priority over this speculative schedule.

## Definition of epic completion

Close as **achieved** only when either (a) the first customer is operating the explicitly supported scope in production under agreed terms and the first payment is received, or (b) external financing/a paid strategic transaction is executed and funds are received. State which outcome occurred and any continuing obligations.

A paid nonproduction evaluation is an intermediate commercial win, recorded separately. If February 10 arrives without either completion outcome, retain the epic as Parked or explicitly close it as not achieved with evidence and rationale; never mark the investment/customer target fulfilled by a plan, demo, unpaid pilot or LOI.

## Source material

- [Strategic assessment and estimated effort](../reviews/2026-11-13-strategic-funding-milestones.md)
- [Technical readiness review and latest CI measurements](../reviews/2026-11-13-aws-marketplace-readiness.md) — Marketplace work is deferred.
- [Benchmark qualification protocol](../reviews/2026-11-13-marketplace-qualification-plan.md)
- [Original product and exit plan](../SMPLCACHE_PRODUCT_DESIGN_AND_EXIT_PLAN.md) — historical hypotheses, not buyer commitments.
- [Finance review](../executive_review/04-finance.md) — scenario assumptions, not approved spending.

