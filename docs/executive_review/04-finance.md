# 4. CFO & Venture Advisor — finance and founder operating model

Review basis: repository `2b8e97ae48a277488c37d71cac59d198bed0e5a0`, reviewed November 9, 2026 (America/New_York). USD throughout. **Every sales count, price, cost allowance, financing amount, valuation and return below is a planning assumption unless identified as an externally published term.** No customer contracts, accounts, bank records, cap table, IP filing receipts, or actual pipeline were supplied. Repository technical evidence cannot establish willingness to pay.

The recommended first investment is a bounded commercialization experiment with a business owner paired with Jeremy. Jeremy owns architecture, correctness and R&D. The CEO/CRO or studio operator owns prospect qualification, follow-ups, contracting, finance, fundraising and negotiations. Hiring a business partner does not eliminate Jeremy's technical discovery conversations or approval of commitments; schedule these as two short sessions each week. Do not build the plan around Jeremy becoming an outbound salesperson.

## Existing strategy: separate aspiration from valuation evidence

`docs/SMPLCACHE_PRODUCT_DESIGN_AND_EXIT_PLAN.md:5–8,17–38,43–63` targets $250k cash by January 2027 and $5m after-tax exit proceeds. Its claims that a vendor will pay $150k–$250k, that engineering duplication costs $1.5m+, or that audits cut database load in half are hypotheses. There is no buyer bid or customer measurement in these files. Its target must not appear as forecast revenue, committed funding or appraised IP value.

The plan's roughly 97% founder retention example (`:50`) excludes a meaningful business co-founder, option pool, later dilution and SAFE interactions. A $250k post-money SAFE at an $8m cap alone represents 3.125% before later financing dilution; that calculation is not the eventual founder cap table. The suggested gross-to-net exit range also needs entity, basis, consideration, taxes and transaction structure that have not been supplied. Do not promise a net exit amount.

The data room is useful organization, not third-party diligence. `docs/ACQUIRER_DUE_DILIGENCE_DATA_ROOM.md:44–85` lists tests and a scoped claim boundary; the engineering and CISO reviews qualify its claims about exact persistence and recovery. `docs/STRATEGIC_ARCHITECTURE_REVIEW.md` is absent at this revision, so it supplies no evidence. Preserve existing historical strategy; attach this review as a dated correction.

## 30–180-day spending plan

Hosting source check: Render's current docs call legacy Starter `0.5c-512mb` and Standard `1c-2g`; old names remain referenced in the prompt. Their public search-index pricing shows $7 and $25/month respectively, but the fetched pricing page omitted its dynamic price table. **$7/$25 are budget allowances pending a dashboard quote**, not a verified account bill. Free is an evaluation choice with sleep/usage limits, not an SLA. [Compute plans](https://render.com/docs/compute-plans), [pricing](https://render.com/pricing), [free service limitations](https://render.com/docs/free).

`render.yaml:1–16` declares one free SmplCache service. It does not establish the live billing plan, DNS bill, parent Anomalon hosting, or total spend. A subdomain does not itself require purchasing a second domain. Domain/DNS figures below allocate renewals and assume no new purchase. Public-repository CI can have a low cash bill, but Linux database minutes and paid build capacity are still operational dependencies.

| Monthly cash allowance | Lean bootstrap | Funded experiment | Basis and limit |
|---|---:|---:|---|
| SmplCache hosting | $7 | $50 | One small instance vs two $25 allowances; add gateway/storage separately if selected |
| Domain / DNS allocation | $2 | $5 | Existing domain; no claim about registrar invoice |
| CI/CD overage reserve | $25 | $150 | Container suite and artifact retention; enforce spend caps |
| Benchmark instances | $100 | $1,000 | Shut down after scheduled runs; no long-lived database fleet |
| Monitoring / logs | $25 | $150 | Retention and redaction policy required |
| Legal / IP reserve | $300 | $2,000 | Contract review / prior-art advice; not a promise this buys patent prosecution |
| Books / insurance / administration | $150 | $600 | Outsourced basics; quote E&O/cyber policies before customer SLA |
| Commercial operator | $1,000 | $7,000 | Fractional screening experiment vs substantial operator commitment |
| Founder draw / living runway | $3,000 | $8,000 | Explicit cash allowance, no assertion about Jeremy's finances |
| Engineering contractor | $0 | $12,000 | Funded: one scoped systems contractor; loaded cost assumption |
| **Monthly burn** | **$4,609** | **$30,955** | Before receipts and taxes |
| **One-time setup** | **$4,000** | **$15,000** | Counsel/entity/IP/title review, contracts, initial evaluation setup |

Without founder draw, lean recurring business cash is $1,609/month; that does not make founder labor free. Delivery-cost allocations used below are included within personnel/compute budgets, not added a second time. Taxes, relocation, patent prosecution and contingent acquisition legal costs require a separate quote/reserve. Managed customer infrastructure is excluded until the product exists; charge it separately at cost plus margin.

| Horizon, 30-day model months | Lean cumulative spend including setup | Funded cumulative spend including setup |
|---|---:|---:|
| Day 30 | $8,609 | $45,955 |
| Day 60 | $13,218 | $76,910 |
| Day 90 | $17,827 | $107,865 |
| Day 180 | $31,654 | $200,730 |

These are steady monthly envelopes for comparison, not a recommendation to spend the funded envelope before money arrives. A $40k lean reserve covers the six-month $31,654 envelope plus approximately 26% buffer, assuming no revenue. A $250k funded reserve covers $200,730 plus approximately 24.5% buffer. Releasing all funded hiring on day one would be premature; use the milestone gates below.

## License-compatible packaging and prices to test

`LICENSE:18–45` permits narrowly defined personal/academic/pre-acquisition inspection and test execution for at most 30 days; it prohibits commercial/staging/internal operational use and derivatives without a signed license. It does **not** currently grant a general free commercial CLI, indefinite single-node evaluation, or open-source distribution right. `pyproject.toml:5–20` identifies v0.1.0 and proprietary licensing. Product review found the public PyPI project URL returned 404. Do not sell the nonexistent hosted tier or advertise `pip install smplcache` as available today.

| Offer | Proposed price / unit | Deliverable / buyer | Prerequisite |
|---|---:|---|---|
| Today: source inspection and included tests | $0, existing narrow 30-day grant | Individual evaluator | Existing LICENSE; no expanded rights implied |
| Proposed local doctor / normalizer wedge | $0 | Offline JSON schema/workload diagnostics; no production connection | Owner-approved separate CLI license permitting intended business evaluation/distribution; documented FD/DDL limits |
| Signed design evaluation | $0 for 30 days or credited fixed fee | One nonproduction workload, named technical sponsor | Written enterprise evaluation grant, no uptime promise |
| Fixed-scope workload/schema audit | $5,000 | Up to 20 queries, declared FDs, redacted trace, admission report and recommendations | Written services agreement; customer reviews DDL, no savings guarantee |
| Production commercial license | $12,000/year per logical source cluster | Up to 3 HA nodes, one CDC ownership domain, business-hours support | Recovery, correctness and security gates passed; written terms |
| Enterprise | $30,000/year floor | Up to 3 clusters, security review and negotiated response targets | Quote additional clusters; incident coverage budgeted; no unstaffed 24/7 SLA |
| Future managed sidecar | $1,500/month base plus provisioned compute/storage and excess workload | Dedicated tenant deployment and operational ownership | Prototype, tenancy, metering, SRE coverage, backup/restore and DPA; no current availability |

Choose cluster-based rather than per-core pricing initially so autoscaling and standby nodes do not create billing ambiguity. Define a cluster as one logical authoritative source and a contracted write/query budget; additional regions/independent sources are separately scoped. Do not charge solely per repaired event: penalizing successful repair makes buyer incentives worse. Prices are interview anchors, not market-clearing evidence. Anomalon should separately account SmplCache revenue, costs and IP; no assumption that unrelated research funds it.

## Pipeline, revenue and expected return

Model inputs: audit $5k cash on completed delivery; license $12k annual cash paid at activation, no renewals/churn within 180 days; no cloud revenue, grant award, SAFE, acquisition or exclusivity fee. A qualified opportunity has a named sponsor, admissible workload, budget owner, and a next evaluation date. Design partners are a subset of relationship activity; partner and opportunity counts are cumulative and not additive leads. New licenses activate at the horizon endpoint; earlier active licenses accrue $1k recognized revenue/month in intervening months. This deliberately distinguishes cash, service delivery, recognized revenue and contracted ARR.

| Scenario / day | Design partners | Qualified opportunities | Delivered audits | Active annual licenses | Cumulative cash collected | Cumulative recognized revenue | Contracted ARR |
|---|---:|---:|---:|---:|---:|---:|---:|
| Conservative / 30 | 1 | 2 | 0 | 0 | $0 | $0 | $0 |
| Conservative / 60 | 2 | 4 | 0 | 0 | $0 | $0 | $0 |
| Conservative / 90 | 3 | 6 | 1 | 0 | $5,000 | $5,000 | $0 |
| Conservative / 180 | 4 | 10 | 2 | 1 | $22,000 | $10,000 | $12,000 |
| Base / 30 | 2 | 3 | 0 | 0 | $0 | $0 | $0 |
| Base / 60 | 4 | 6 | 1 | 0 | $5,000 | $5,000 | $0 |
| Base / 90 | 6 | 9 | 2 | 0 | $10,000 | $10,000 | $0 |
| Base / 180 | 10 | 15 | 5 | 3 | $61,000 | $25,000 | $36,000 |
| Upside / 30 | 3 | 4 | 1 | 0 | $5,000 | $5,000 | $0 |
| Upside / 60 | 6 | 8 | 2 | 1 | $22,000 | $10,000 | $12,000 |
| Upside / 90 | 10 | 16 | 4 | 2 | $44,000 | $21,000 | $24,000 |
| Upside / 180 | 20 | 32 | 8 | 8 | $136,000 | $47,000 | $96,000 |

License conversion from qualified opportunities at day 180 is 10% / 20% / 25%. Audit conversion is 20% / 33.3% / 25%; audits can precede a license and are not an independent funnel. Require a fully paid invoice for cash and a signed recurring contract for ARR. Base has no production licenses at day 90, consistent with the recommended week-18 production pilot. The coarse model places base activations at the day-180 endpoint; actual week-18 activations would recognize some additional revenue. Upside's day-60/day-90 activations require an accelerated team that completes all recovery/security/soak gates earlier than the recommended 24-week plan; they are not the base roadmap. If production gates slip, set license counts to zero rather than renaming advisory revenue ARR. Upside needs more operator/delivery capacity than lean; its cash surplus below is a sensitivity, not an executable solo-founder promise.

| Scenario | Day-180 cash minus lean spend | Day-180 cash minus funded spend | Lean cash-on-spend ratio | Interpretation |
|---|---:|---:|---:|---|
| Conservative | -$9,654 | -$178,730 | -30.5% | Continue only if buyer evidence improving |
| Base | $29,346 | -$139,730 | 92.7% | Prepaid support obligations remain outstanding |
| Upside | $104,346 | -$64,730 | 329.6% | Capacity-sensitive; not expected investor return |

Cash-on-spend = (collections − spending)/spending. It includes annual prepayments and is **not profit, founder take-home, or investment IRR**. At day 180, deferred license revenue under the model is $12k / $36k / $89k respectively; retain delivery reserves. The business has no evidence-based probability distribution, so do not blend scenarios into a purported expected value. Illustrative decision sensitivity at 50% conservative / 40% base / 10% upside weights gives $49k cash and $17,346 lean cash surplus; those weights are arbitrary assumptions and are not a forecast.

Audit unit economics assumption: 24 delivery hours × $100 loaded hourly allocation = $2,400 cost, $2,600 contribution (52%). License assumption: 12 support hours × $150 + $600 infrastructure/testing allocation = $2,400/year cost, 80% contribution before acquisition and fixed R&D. If customer support doubles to 24 hours, margin drops to 65%; no 24/7 incident promise fits this budget. At $12k ACV and $9.6k annual contribution, $3k fully loaded CAC pays back in 3.75 months of contribution; $8k CAC takes 10 months. Until churn is measured, no defensible LTV/CAC ratio exists.

Base lean direct GTM cash is operator $6k plus CI/demo/event allocation; treat $7.5k / 3 license wins = $2.5k cash CAC sensitivity. Add 60 founder discovery hours × $150 = $9k opportunity cost: fully loaded CAC becomes $5.5k. Funded $42k commercial operator / 3 wins alone is $14k, already above a $12k first-year license; the funded model needs more wins/higher ACV or a lower burn. Do not label founder-led selling free.

Reproduce the 30–180-day horizon tables with `python docs/executive_review/financial_model.py`; [financial-model.json](financial-model.json) contains those collections, recognized revenue, ARR and cash-burn calculations. The later phase, unit-economics and exit sensitivities show their arithmetic in the text and are separately reviewed. Timing is an explicit simplification, not GAAP advice or an audited forecast.

## Months 1–18: staged investment rather than a guaranteed exit date

| Phase | Capital envelope and use of funds (sums shown) | People / Jeremy's role | Evidence needed to release next tranche |
|---|---|---|---|
| M1–6: validate and pair a business owner | Lean $40k reserve, or funded **$250k**: $200,730 operating/setup + $49,270 contingency | Jeremy technical lead; fractional operator → CEO/CRO trial; scoped systems contractor only after funded | 10 qualified interviews, 3 measured pilots, 1 paid audit by M3, 3 recurring licenses by M6 base; source and recovery threat model closed before any production promise |
| M7–12: harden and reach first $100k–$250k ARR | Incremental **$500k**: systems $210k, CEO/GTM $75k, founder $60k, independent security/chaos $40k, infra $25k, legal/compliance $25k, reserve $65k | Two systems engineers/contractors plus CEO; Jeremy architecture/R&D; native core only after profiling | 9–21 customers at $12k ACV (=$108k–$252k ARR), low incident burden, documented recovery RPO/RTO, support costs and 2 referenceable renewals/expansions where due |
| M13–18: scale or strategic process | Incremental **$750k**: engineering/SRE $300k, GTM/CEO $120k, founder $60k, infra $40k, counsel/security/diligence $50k, reserve $180k | Add SRE/support only with demand; CEO manages sale or financing; Jeremy technical diligence | Scale only with retained cohorts and contribution margin; strategic process needs signed interest, buyer sponsor and clean title; no exit assumed |

Total funded envelopes $1.5m across 18 months; later phases are optional financing decisions, not money already available. Nonreserve spending averages $72,500/month in phase 2 ($435k/6) and $95,000/month in phase 3 ($570k/6), including project fees as well as recurring payroll. These are maximum funded envelopes, substantially above the initial experiment, and require fresh financing and hiring quotes. At day 60, stop adding growth spend without 5 budget-qualified interviews. At day 90, reduce to lean if no paid scope or independent buyer sponsor. At month 6, absence of recurring demand means focus on paid diagnostics/IP licensing or end the experiment without adding a team. Do not undertake a Rust/PyO3 rewrite merely to satisfy an investor story: use measured hot-path bottlenecks, parity/fault gates and buyer throughput targets.

Valuation is a negotiation, not a technical test score. Proposed fundraising sensitivity: $250k at a $5m post-money cap implies 5% before future dilution; at $10m it implies 2.5%. A later $500k priced round at a $4m pre-money valuation gives new investors 11.11%, before option-pool adjustments; at $8m pre-money, 5.88%. These are illustrative scenarios and no market valuation recommendation. A signed production reference and recurring revenue can justify opening that discussion, not a preassigned multiple.

Illustrative exit waterfall, separate from a forecast: $5m equity sale with $200k fees, no debt/preferences and 60% founder ownership yields $2.88m founder gross proceeds before tax/escrow, not $5m net. A $250k investor with an undiluted 5% stake would receive $240k after those fees (0.96× gross multiple), or $490k (1.96×) at a $10m sale with the same fee assumption. Liquidation preference, SAFE liquidity rights, option pool, earnouts, debt, taxes and dilution change those numbers. Early venture financing can conflict with a modest walk-away sale; discuss outcome expectations with the partner before issuing securities. No transaction or tax structure is selected here.

## Path A: recruit a business co-founder who can sell technical infrastructure

Screen for an ex-solutions architect, product/GTM lead or early enterprise operator from data infrastructure businesses (for example Cockroach Labs, Materialize, Supabase, Confluent, Redis, pganalyze or Timescale). Employer logos are search filters, not evidence of personal ability. Ask for two references, an example of closing a $10k–$50k infrastructure contract, comfort explaining stale-read boundaries, and willingness to personally run early pipeline and bookkeeping. Reject a candidate who proposes broad correctness guarantees or expects Jeremy to do every sales call.

| Recruiting channel | Exact next action | Cost / selection / fit |
|---|---|---|
| [YC Co-Founder Matching](https://www.ycombinator.com/cofounder-matching) | Create a profile seeking full-time CEO/CRO; filter data infrastructure and review 10 people | Published free, no equity to use matching; not accelerator acceptance |
| [South Park Commons](https://www.southparkcommons.com/faq) | Apply for residency and explicitly request a commercialization counterpart | Residency has no membership fee; regular in-person participation in SF/NYC/Bangalore; funding is a separate application |
| [On Deck / ODF](https://apply.beondeck.com/) | Ask current fellowship about operator matching, fees, location and time commitment | Current index lists a future cohort; fetched application gave no readable terms. Do not assume funding or a remote format |
| [Entrepreneurs First](https://www.joinef.com/faqs/) | Apply through the program's local-hub route; discuss existing IP and CEO pairing | Full-time in-person program; investment conditional on committee/program terms, up to $250k stated; relocation burden may outweigh fit |
| Postgres/data-infra operator networks | Business operator asks 5 trusted maintainers/founders for 2 introductions each; attend one technical user group | Recommendation, no promise of warm access; do not mass-message maintainers |

Run a four-week paid collaboration: candidate owns 10 discovery calls, a written ICP, 3 budget-qualified evaluations, one draft paid scope and a weekly pipeline ledger; Jeremy contributes two 30-minute technical sessions/week. Assess listening, claim discipline, execution and reference quality, not just signed LOIs. Revenue is not guaranteed within four weeks. No automatic equity transfer for introductions.

Illustrative founding split for two essential full-time founders: 55% Jeremy / 35% CEO / 10% hiring pool before financing, subject to title/contribution negotiation. This is a proposal, not a rule or an executed cap table; a true equal-risk co-founder may warrant a closer split. Use counsel-drafted four-year vesting with one-year cliff and monthly vesting thereafter, company repurchase of unvested shares, IP assignment, confidentiality, decision rights and deadlock/dispute provisions. Vesting structure is consistent with [YC's discussion](https://www.ycombinator.com/library/5x-how-to-split-equity-among-co-founders); it is not an off-the-shelf legal agreement. Treat four-week and 90-day milestones as continuation/role decisions; any extra performance equity should be separately approved, objective and capped, with credit and vesting documented. Existing Jeremy-owned IP is inventoried before any assignment; do not imply a public repository established patentability or unencumbered title.

| Responsibility | Accountable owner | Jeremy's bounded involvement |
|---|---|---|
| Pipeline, pricing, outbound, renewal | CEO/CRO | Technical qualification twice weekly |
| Finance, contracts, fundraising, negotiation | CEO + outsourced accountant/counsel | Approve budget, equity and commitments as owner/director |
| Correctness, admitted SQL, benchmarks, native engine | Jeremy | Primary work |
| Customer pilot operations / support | Systems engineer, escalating to Jeremy | Review architecture and incident lessons; no unstaffed pager |

## Path B: incubator, studio or investor with named operating help

Do not substitute mentoring for a person accountable for sales/operations. Require the program to name that operator, their weekly commitment, authority, fees/equity, deliverables, background-IP terms and termination rights. Do not imply any listed fund has expressed interest.

| Target and current source | Application mechanic | Published capital/terms and practical caveat |
|---|---|---|
| [Y Combinator](https://www.ycombinator.com/apply), [deal](https://www.ycombinator.com/deal) | Company application, founder video and interviews; current batch dates checked at submission | $500k: $125k for fixed 7% + $375k uncapped MFN SAFE; additional equity is not zero. No program fee. Does not appoint a CEO for Jeremy |
| [Techstars](https://www.techstars.com/accelerators), [terms](https://www.techstars.com/investment-terms) | Select enterprise-relevant program and apply; confirm local schedule | $220k: $20k CEA for 5% + $200k uncapped MFN SAFE. APAC exception $120k total. Confirm side-letter obligations; mentoring is not a substitute for commercial ownership |
| [Alchemist](https://www.alchemist.vc/faq) | Founder form linked from FAQ; no warm intro required | Current firm says it is no longer a fixed-length accelerator; $60k–$1m stated range, company/program dependent. No fixed equity percentage verified. Enterprise commercialization support aligns with need; ask who executes versus coaches |
| [NSF SBIR/STTR 26-510](https://www.nsf.gov/funding/opportunities/small-business-innovation-research-small-business-technology/nsf26-510/solicitation) | Project Pitch → invitation → eligible small-business full proposal through Research.gov; check ownership, PI employment and registrations | Phase I up to $305k, Phase II up to $1.25m under current solicitation; Phase II requires prior Phase I. No equity, restricted R&D purpose. Nov 4, 2026 full-proposal deadline has passed; next listed March 4, 2027. Not January bridge cash |
| [Heavybit](https://www.heavybit.com/faq) | Year-round venture application linked from FAQ; propose data-infra thesis and request operator support | Published typical initial $500k–$10m; negotiated equity/instrument, not standard accelerator deal. Technical GTM coaching is relevant but not a guaranteed CEO |
| [Amplify Partners](https://www.amplifypartners.com/) | Approach a named relevant team member via official site / trusted introduction with artifact and buyer evidence | Current site emphasizes first checks for technical founders; no fixed check/equity or open cohort terms verified. Avoid similarly named .org/.co organizations |
| [Essence VC](https://essencevc.fund/) | Use official contact route when accessible or trusted operator introduction; verify recipient/domain first | Official page returned no readable content; check size, current application mechanism and terms remain unverified. Treat as research lead, not committed capital |
| [Sutter Hill Ventures](https://www.shv.com/) | Warm partner-level introduction for company-building discussion | Official site inaccessible in this research tool; no verified open application or standard terms. Lower priority until a trusted route exists; do not invent contact details |

NSF research question suggestion: bounded incremental maintenance with formally stated evidence requirements and fault-recoverable state, evaluated against adversarial CDC and source oracles. A routine rewrite or marketing project is not a research thesis. The business operator/grants specialist owns eligibility, proposal and compliance; Jeremy writes the technical aims. Confirm SBIR eligibility and rights obligations before budgeting funds; grant approval is not forecast income. The cited NSF page also lists a distinct Fast-Track mechanism; its component ceilings differ from ordinary Phase I/II, so do not mix them into the budget.

## Path C: paid design partnership first, optional strategic acquisition later

Use `docs/ACQUIRER_DUE_DILIGENCE_DATA_ROOM.md:23–85` as an index. Add immutable commit and CI links, workload/admission limits, dependency/license bill of materials, contributor/IP assignments, benchmark raw data, the recovery gaps in this review, customer permissions and a deployment threat model. A proprietary LICENSE notice is a claim of ownership, not proof of chain of title or freedom to operate.

| Candidate | Specific integration hypothesis, not stated buyer intent | First ask and route |
|---|---|---|
| [Supabase](https://supabase.com/partners) | Measured aggregate-cache workload for Postgres users | Integration-partner form; 30-minute technical fit review, then $5k fixed audit |
| [Neon](https://neon.com/blog/neon-and-databricks) | Repeated analytics reads and branch/snapshot boundary alignment | Product/integration sponsor; corporate ownership is Databricks per official announcement, so validate acquisition authority rather than treating Neon as independent buyer |
| [PlanetScale](https://planetscale.com/) | A narrowly admitted query/cache evaluation on their supported source environment | Official contact/team referral; verify current engine and CDC access rather than infer compatibility from MySQL tests |
| [Upstash](https://upstash.com/docs/redis/help/integration) | Typed exact cache values and atomic decision/checkpoint publishing | Official integration/partnership route; start by solving demonstrated store-contract gaps |
| [Redis](https://redis.io/partners/) | CDC correctness layer integrated with Redis storage | Partner-network route and named engineering sponsor; no claim Redis alone is defective |
| [MotherDuck](https://motherduck.com/) | Cold analytics rebuild plus bounded incremental front end | Official business contact or known operator introduction; DuckDB local adapter is not a verified MotherDuck connector |
| [pganalyze](https://pganalyze.com/) | Offline workload diagnostic report as an adjunct to query analysis | Official contact/technical introduction; no claim of existing integration |

The route recommendation is our inference about product adjacency, not a report of interest or application eligibility. Operator sends a one-page technical brief only after Jeremy approves a concrete recipient and text. Nothing has been sent. Suggested brief: “We can evaluate 20 aggregate queries and a redacted CDC trace under a fixed $5k scope, deliver admission boundaries and a measured oracle replay, and identify where the system must reread. We are seeking a design partner; production recovery gaps are disclosed.”

Paid pilot acceptance: customer-approved redacted dataset, source snapshot/CDC position contract, explicit unsupported cases, source-query and end-to-end p95 measurements, oracle mismatch count, restart/replay test, measured resource cap, and written stop/rollback conditions. Do not grant exclusivity by default. If a strategic party requests it, price the opportunity cost, scope field/term, obtain a nonrefundable fee, agree milestones, data/IP rights and expiry, and separate any future acquisition credit from license revenue. A 90-day option can delay every other buyer; a $250k fee is a negotiation target with no buyer evidence here. Counsel/CEO manage acquisition diligence, holdbacks, earnouts, employment obligations and walk-away conditions so Jeremy's technical role remains bounded.

## Exactly five actions for Jeremy over the next four weeks

| Action | Week / Jeremy time box | Concrete output | Business execution owner |
|---|---|---|---|
| 1. Approve one-page product and claim boundary | Week 1, 45 min | Accepted ICP, current license wording, admitted query sample, three release blockers; no projected sale price in external brief | Operator drafts from this review |
| 2. Publish a co-founder profile and shortlist | Week 1, 45 min | YC matching profile, 10 reviewed operator candidates, 3 conversations booked | Operator coordinates; Jeremy approves profile and finalists |
| 3. Run two technical fit sessions | Week 2, two 30-min calls | Two redacted workload samples and signed 30-day evaluation scope if fit; operator handles pricing/follow-up | CEO candidate/operator |
| 4. Select the four-week commercial trial | Week 3, 60 min | Reference-checked candidate, written trial deliverables, counsel-reviewed IP/confidentiality terms and spend cap | Operator/counsel prepares, Jeremy selects |
| 5. Make one evidence-based funding decision | Week 4, 60 min | Review pipeline, paid-scope evidence and burn; choose lean continuation, one Alchemist/Heavybit/YC application, or strategic pilot track | Operator prepares applications, budget and follow-ups |

No equity issuance, program submission, buyer outreach, publication or spending is executed by this review. The five actions minimize Jeremy's business administration while preserving the decisions only he can make.
