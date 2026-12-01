# SmplCache: milestones for a $250,000 strategic discussion

**Priority update:** the owner subsequently selected a capacity-aware 90-day plan, accepting a first paying production customer as a valid outcome. Use [epic #68](https://github.com/dbccpage/smplcache/issues/68) and the [90-day sprint plan](../sprints/2026-11-13_90_day_first_customer_plan.md) for execution. The estimates and 30-day analysis below are retained as historical decision context.

November 13, 2026. Technical baseline: `ddbf10d02e7507953fc8c869746df9e1219e9555`. Thirty-day target: December 13, 2026. Assessment and estimates, not a financing forecast or authorization to spend, contact buyers, issue equity or grant rights.

## Recommendation

Pitch a narrowly defined database-engine capability to a strategic engineering sponsor, while testing whether a technical investor wants to fund its development. Do not spend this month building AWS Marketplace billing or a general managed service. The immediate deliverable is a reproducible demonstration of an economically useful advantage, an integration that another engineer can run, and an honest ownership/evidence dossier.

The project is pitchable now as implemented technology seeking a paid evaluation. A $250,000 check within 30 days is possible in principle, but there is no buyer, offer or verified pipeline in the reviewed material to make it an expected outcome. Engineering completion cannot guarantee a buying decision. A small software subscription, strategic license, acquisition and equity investment are different transactions.

## What exists and what remains uncertain

| Asset today | Supported interpretation | Missing evidence |
| --- | --- | --- |
| Evidence-based KEEP / REPAIR / REREAD engine, SQL admission and exact typed arithmetic | An implemented decision and incremental-maintenance engine with explicit refusal boundaries | Superiority to relevant products on a buyer workload; novelty or patentability |
| Operator state, transaction handling, SQL-oracle and adversarial tests | Substantial engineering and regression evidence, not just a presentation | Production workload history and independent integration experience |
| PostgreSQL 16 / Redis 7 production profile, fencing, recovery and authenticated reads | A narrow operational foundation; full hosted main checks passed November 13 | Usable packaged bounded mode, managed database compatibility where required, demonstrated cost/latency benefit |
| DuckDB/SQLite cold-rebuild adapter (`smplcache/substrate.py`) and differential tests | Existing embedded analytics integration work | A supported DuckDB extension or turnkey MotherDuck product; independent value demonstration |
| Functional-dependency, normalization and losslessness tools | Useful diagnostic and design capability | A buyer who values this enough to buy; automatic safe schema migration in a customer's environment |
| Historical strategy and data room | An organized starting point for diligence | Buyer bids, verified replacement cost, IP title audit and commercial valuation |

The strongest candidate position is: **an embeddable engine that decides when repeated SQL results can be preserved or repaired under a declared evidence and resource contract, and explicitly refuses when they cannot.** The value to prove is less database work or integration effort while meeting the buyer's correctness, freshness and security requirements.

Redis is a potential storage component, PostgreSQL an authoritative source, and DuckDB a possible rebuild/analytics engine. SmplCache need not replace these systems to be useful to their users. For the shortest path, start from the current PostgreSQL/Redis profile unless a real DuckDB buyer supplies a stronger integration opportunity. Do not attempt both product lines in one month.

## Corrections to the existing strategy

Read alongside, without deleting historical material:

- `docs/SMPLCACHE_PRODUCT_DESIGN_AND_EXIT_PLAN.md` proposes $150k–$250k strategic evaluations and assertions about saved engineering effort. These are deal hypotheses. Its own final claim-boundary section qualifies predetermined outcomes.
- `docs/executive_review/04-finance.md` explicitly states that no contracts, pipeline, valuation evidence or buyer bids were supplied. Its scenario budgets are assumptions, not necessary spending for this narrower experiment.
- Several old engineering milestones already have implementations and tests: normal forms, substrate, live database validation and the diagnostic surfaces. They should not be rebuilt from that historical task list. This review does not certify that every old performance target was achieved.
- The current full Linux run supplies correctness evidence, but today's tiny contention workload did not establish a latency advantage. See the adjacent [readiness review](2026-11-13-aws-marketplace-readiness.md) for numbers and experiment limits.

The existing slogan that a few demonstrations cause a vendor to cut a particular check is not supported. A demonstration can earn technical diligence; a sponsor, budget, rights agreement and decision process are still needed.

## Competitive claim to earn

Incremental query caching and bounded/partial materialization already exist. Readyset documents incremental dataflows and eviction under memory pressure; PgCache documents CDC-driven caching, selective invalidation and materialized results. Their documentation is not independent performance evidence, but it rules out positioning the broad category itself as unique. [Readyset](https://readyset.io/docs/concepts/deep-caching), [PgCache](https://www.pgcache.com/docs/how-caching-works/).

Replace “better than everything” with a falsifiable statement: for workload W, at freshness F, tenant policy P and resource budget R, the tested revision achieves benefit B versus named, fairly configured alternatives, including all maintenance and fallback costs. Show the refusal/recovery behavior under adverse changes. The tested alternatives define the comparison boundary; no finite suite establishes superiority over every market offering.

Proposed screening threshold, to agree before measurement: at least 3× lower end-to-end p95 latency **or** 50% less total compute at the same throughput, correctness and freshness, on two representative expensive workload variants, with a cheap-query negative control. These are deliberately demanding selection criteria, not achieved results or market requirements. Use a buyer-defined alternative if their bottleneck differs. Preserve losses and unsupported cases. A small difference may be technically interesting without overcoming adoption cost.

## Five milestones

Effort below is a rough engineering estimate for the current implementation, assuming no major architectural rewrite. Hours include implementation, debugging and human review; agent output is not a substitute for those checks. Calendar work overlaps with commercial work. Re-estimate after milestone 2.

| Milestone | Deliverable and acceptance | Engineering effort | Calendar target |
| --- | --- | ---: | --- |
| 1. One buyer problem and accurate claims | One integration path, admissible workload, defined freshness/resource constraints, named alternative, and preliminary license-history inventory. A technical sponsor confirms the problem or it remains explicitly synthetic. | 6–10 hours | Days 1–3 |
| 2. A measurable advantage | At least three independently initialized runs per selected workload; origin correctness oracle; complete request and maintenance costs; raw data; negative control; pre-agreed benefit threshold. Stop or change the hypothesis if it loses. | 25–40 hours | Days 3–10 |
| 3. A buyer can operate the narrow path | Worker/reader configuration, key handling, origin fallback, restart/replay, memory exhaustion and tenant-boundary behavior. Second engineer runs it from the supplied package. Existing gates stay intact. | 20–35 hours | Days 8–18 |
| 4. A sponsor can evaluate in their stack | Small integration example and buyer-approved data/trace; measured setup time; explicit unsupported cases; reproducible failure report. Target first useful result within one working day, then shorten onboarding. | 15–25 hours | Days 15–23 |
| 5. A reviewable deal package | Technical brief, two-minute demonstration, benchmark report, reproduction instructions, known limits, ownership/dependency inventory and a scoped evaluation proposal with acceptance and payment terms for review. | 10–20 hours | Days 21–30 |

Sum: 76–130 engineering hours; reserve approximately **80–140 hours** for planning. Separately allocate **40–60 hours** over the month to identifying relevant sponsors, scheduling, qualification, follow-up and preparing commercial discussions. This is a workload allowance, not a promise that buyer procurement finishes within it. Counsel time is separately quoted.

Possible operational pilot after the proof package: another **80–160 engineering hours** for the chosen customer's integration, sustained-load and recovery work, deployment/upgrade support and remaining security findings. That gives an initial planning range of **160–300 engineering hours** for proof plus one narrow pilot, not a broad database product. A need to redesign the hot path, support new SQL, implement a new connector or meet an enterprise compliance requirement invalidates these ranges.

## Commercial work must start in week one

| Mechanism | What $250,000 buys | What must be true for a 30-day close |
| --- | --- | --- |
| Strategic paid evaluation / development agreement | Defined engineering deliverables, access and possibly negotiated license/option rights | An engineering sponsor with an immediate roadmap need; budget authority; an evaluation plan; acceptable IP terms and a purchasing process that can meet the deadline |
| Angel/seed investment | Equity or a financing instrument funding the company and its future execution | An investor convinced by the technology, market and credible accountable operating team; diligence and approved financing documents |
| Technology/IP acquisition or broad license | Specified assets and rights, potentially transition services | Identified acquirer, clean ownership/history disclosure, transfer scope and diligence; do not assume all previously published code is exclusive |
| Ordinary product subscriptions | Access to a functioning supported product | Distribution and enough paying customers; at $200/month, $250,000 equals 1,250 customer-months, so this is not a plausible near-term cash mechanism without an existing pipeline |

Recommended working hypothesis: a scoped strategic evaluation is closest to the existing asset and the owner's desire to stay focused on technical work. Equity financing is a parallel option only with a credible plan for who owns ongoing execution. Do not invent investor interest or claim the full $250k is a normal evaluation price. A smaller paid evaluation can be useful validation while still falling short of the user's cash target.

Count success precisely: a meeting is not a buyer; an LOI is not a binding purchase; a milestone contract is not $250k received upfront; a financing commitment is not a completed wire. Investment into a company is not automatically personal sale proceeds.

Commercial checkpoints, proposed rather than predicted:

- By day 7: three substantive fit conversations or clearly identified routes to relevant sponsors; at least one real workload request.
- By day 14: one sponsor actively evaluating the evidence and identifying a budget owner, decision process and next dated step. If absent, a 30-day check should not remain the planning assumption.
- By day 21: written scope and commercial terms under discussion, with named legal/procurement steps and decision date. A completed benchmark without this is technical progress, not financing progress.
- By day 30: record actual outcome: cash received, executed agreement, evaluation in progress, or no transaction. Preserve that distinction.

No outreach has been authorized or sent by this assessment.

## Time, attention and cash

To finish the proof package in four weeks, someone must own roughly **20–35 engineering hours/week**, with a commercial owner covering roughly **10–15 hours/week**. If Jeremy is the primary engineer, those technical hours are his, with agents assisting. If an engineer owns execution, Jeremy can aim for **4–6 focused hours/week** for architecture, review and technical buyer calls; that is not a zero-involvement arrangement. Establish two protected technical review blocks, one buyer block and one short weekly decision. With only scattered spare hours and no accountable replacement, the 30-day package is not a credible commitment.

Illustrative proof-package budget, not supplier quotes:

| Item | Planning allowance | Assumption |
| --- | ---: | --- |
| Disposable benchmarks and CI | $50–$250 | Scheduled experiments, cleanup verified; not a managed production fleet |
| Engineering if contracted | $8,000–$24,500 | 80–140 hours at assumed $100–$175/hour |
| Contract/IP review | $2,000–$5,000 | Narrow initial review; litigation/patent prosecution/acquisition diligence excluded |
| Commercial coordination | $1,000–$4,000 | Small trial engagement; availability and scope require a quote |
| **With contracted engineering** | **approximately $11,000–$34,000** | Before contingency, founder living costs, taxes and unmeasured model/API usage |
| **Founder supplies engineering** | **approximately $3,000–$9,500 cash plus 80–140 engineering hours** | Same other allowances; commercial hours still need an owner |

These are optional resource scenarios, not a request to spend this money. Begin with the 6–10 hour scoping task and a bounded benchmark allocation. Do not hire against an assumed $250k receipt. An existing operator or counsel arrangement changes the cash need. An additional pilot would add engineering cost at the actual agreed rate; do not hide it inside the proof-package budget.

## License history and defensibility

Verified locally: `git show 07d77d5:LICENSE` and `git show 76d04c0:LICENSE` contain Apache License 2.0. Commit `d92bea1` changed the repository license on November 8, 2026. This establishes source history; it does not by itself establish which revisions were downloaded by whom or complete contribution ownership.

Apache 2.0 section 2 grants an irrevocable copyright license subject to its terms. Making the repository private does not retract grants already made for distributed versions. Later additions and ownership of the underlying work still matter, but do not offer exclusivity over previously granted rights without legal review. [Apache license](https://www.apache.org/licenses/LICENSE-2.0). GitHub also states that existing forks/local copies remain when visibility changes. [GitHub documentation](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/licensing-a-repository).

Prepare a dated inventory of prior releases/licenses, later additions, external contributions and assignments, dependencies, any employer obligations and any actual patent filings. Preserve history. Do not claim a clean exclusive IP asset merely because the current LICENSE says proprietary. Defensibility may instead rest on continuing engineering, reliable integration, workload evidence, accumulated failure cases, customer relationships and technical knowledge; which of those a buyer values is an empirical question.

## Immediate next work

Select one expensive admitted PostgreSQL aggregate workload and build its end-to-end comparative experiment using the existing [qualification plan](2026-11-13-marketplace-qualification-plan.md). Defer Marketplace, broad SQL expansion, a rewrite and another polished demo until this experiment establishes a useful advantage. Prepare a short technical evaluation brief in parallel; do not wait for universal superiority before talking with a qualified sponsor. Sending that brief to any specific person requires the owner's authorization.
