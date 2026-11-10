# 2. Product & Marketing Manager

Reviewed 9 November 2026 (America/New_York), against checkout `2b8e97ae48a277488c37d71cac59d198bed0e5a0`. Findings describe inspected code and observed screens; proposed CSS and copy have not been deployed or published.

Source coverage for this role: complete `onepane.html`, `onepane.ts`, `moves.ts`, `main.ts`, `anomalon.css`, `styles.css`, `build.mjs`, frontend entry/package manifest, README, LICENSE, both existing named strategy/data-room documents, and all five `docs/wiki/` pages; relevant API request/normalization code and frontend acceptance assertions were cross-checked. The requested `docs/STRATEGIC_ARCHITECTURE_REVIEW.md` is absent at this checkout. The exit-plan document is a plan containing historical targets and proposed demonstrations, not evidence that those outcomes or performance figures exist today.

## Product decision and immediate adopter

Lead with **“See which writes force a SQL-cache reread—and why.”** The distinctive product is an inspectable decision boundary and recovery path for a deliberately limited SQL fragment, paired with a static workload/schema diagnostic. “Zero-guesswork incremental SQL cache” is too broad until ordered ingestion, crash recovery, isolation, and deployment integration are complete. `README.md:83–101,159–190,232–238` already states several of these obligations more accurately than its comparison matrix.

The immediate adopter is a staff/principal backend engineer responsible for a repeated dashboard aggregation over Postgres, with an identified query and measured read pressure, integer/Decimal inputs, and the ability to supply consistent CDC evidence. The economic buyer is their engineering manager/CTO. Start with one database, one application, one admitted query family and a shadow comparison; SQL Server and MySQL are follow-on segments after testing their actual capture/ordering contracts. Data platform teams are useful evaluators, but asking them to replace a mature streaming platform is a much larger sale. MongoDB projection adapters are not evidence of a generic document-query cache.

The wedge is two entry points: an immediate browser demonstration requiring no customer data, then a **licensed**, local static `doctor`/`normalize` assessment over redacted workload files. It is lower access risk than installing a CDC consumer; it is not zero risk, a migration executor, or proof that declared FDs hold in production. In this audit, `python -m smplcache.cli doctor examples/workload.common.json` and `python -m smplcache.cli normalize examples/ecommerce_before.json --dialect postgres --format markdown` both completed in the existing virtual environment. Doctor produced skew/conversion/index suggestions; normalize produced 3NF/BCNF tables, chase results and DDL. These commands do not demonstrate a live database performance gain.

**Distribution blocker:** [the PyPI project URL](https://pypi.org/project/smplcache/) returned 404 during this audit. The checked-in quickstart installs the repository editable, rather than from PyPI (`README.md:49–77`; project version/entry point in `pyproject.toml:5–31`). Do not advertise `pip install smplcache` as a working public install until a release and clean-environment install are verified. More fundamentally, `LICENSE:18–46` grants a personal, thirty-day inspection/test-suite evaluation and prohibits commercial/internal-business use, modification and redistribution without a separate agreement. A permanently free CLI, developer modification rights, or unrestricted commercial evaluation are **proposed offers**, not current rights. Choose and document a separate CLI grant/evaluation agreement before that funnel launches; this report does not change the license.

## Live observations and trust defects

Read-only browser inspection visited [the live landing page](https://smplcache.anomalon.com/), [the walkthrough](https://smplcache.anomalon.com/lab/?scenario=customers_and_regions&seed=42&size=1000&step=2), and [Anomalon](https://anomalon.com/). One ordinary landing-page change button was exercised, followed by its walkthrough link. No customer data, hostile payloads, load test, purchase, or publication was submitted.

| Observation / source | What it proves | Product action |
| --- | --- | --- |
| First visit showed Render's application-loading/waking interstitial. A later reload loaded the page. `render.yaml:1–16` selects the free plan. | A cold-start interruption was observed once; no uptime percentage or exact spin-up duration is established. | Keep the brochure/intro static; move API compute to a service selected for the required availability. Explain pending states; do not lose the visitor to an unexplained interstitial. |
| Landing-page change 2 displayed old $100 → new $125, delta +$25, answer $27,092 → $27,117, and zero modeled SmplCache queries. | The client simulation is understandable and its arithmetic is visible. It does not prove a database query ran at that click. | Label it **“Illustrated example”** and link to the server trace, or render the server's actual cached result and oracle comparison. |
| Loaded `/lab/` step 2 displayed 3 oracle checks/3 verification queries, 0 mismatches, baseline 2 queries, SmplCache 0 queries, one KEEP and one FIX. Footer `commit: 2b8e97ae48a2`; hash `5a890354e82741ea9f18c2263a9df375022289eb70f5f5e5837f3e62c4b6851e`. | A seeded server trace at the expected commit was rendered, with policy and verifier work separated. This is one synthetic run, not a throughput benchmark or production guarantee. | Preserve the scope sentence and query log. Put the explanation before the counters. |
| While the trace was pending, `/lab/` showed green “0 mismatches in 1 checked boundaries,” $0 totals and `commit: unavailable`. It later loaded successfully. `main.ts:getActiveCounters:247–268`, `renderApp:463–499,578–607`. | The loading UI can assert a verification before a run exists. | Render “Loading verification…” with neutral styling, 0 checks and disabled run/download controls until a matching run exists. |
| Parent site already has a SmplCache card in Tools, separate from Research and programs. | Cross-promotion exists; a new brand hierarchy is unnecessary. | Improve the existing card and add a practical “Database tools” grouping if user demand supports it. |

Source corrections that matter more than cosmetic polish:

1. **The default `/` page does not call the engine at all.** `onepane.ts:160–165` computes `truth(s)` from fixed totals and flags; `apply:354–505` uses that result as the repaired cache; default initialization `750–764` stays local. Non-default seeds can fetch initial totals (`517–549`). In the remote path, `600–626` puts `oracle_result_cents` in both displayed answer columns and prints a checkmark. The landing claim “Every result is checked against the database” (`onepane.html:201`, `onepane.ts:321`) overstates both modes. Use explicit illustration labeling now; a subsequent engine-backed implementation must compare `smplcache_result_cents` with `oracle_result_cents` and respect `stale_value_withheld`/mismatch.
2. **Replay loses local click history.** Buttons can be used in arbitrary order (`onepane.ts:354–375,725–731`), but the URL stores only the last `step` (`509–514`). Reload applies only that one local step (`755–757`). Clicking 2 then 3 and reloading step 3 can therefore produce a different total. Choose one contract: cumulative sequential steps matching `/lab/`, or encode an ordered change list. Rename current “record” to “example snapshot” until replay fidelity is repaired and tested.
3. **The live competitor matrix overclaims.** `onepane.html:208–263`, `main.ts:1098–1155`, `README.md:38–45` equate all Redis use with unconditional flushes, call streaming state unbounded, and imply every IVM deployment requires a cluster. [Redis cache-aside documentation](https://redis.io/docs/latest/develop/use-cases/cache-aside/) describes an application-managed invalidation pattern; it is not a universal statement about all Redis integrations. [ReadySet's official configuration](https://readyset.io/docs/reference/config-options) documents standalone deployment and memory-limit eviction for partial materializations. Replace universal claims with the scoped matrix below. “O(1)” lookup/arithmetic does not describe dimension fanout, copy cost, total state, network latency, or a full rebuild.
4. **Copy acknowledgements can be false.** `onepane.ts:711–723` updates “Copied record” before clipboard completion and suppresses failure. `main.ts:335–344,431–439` similarly needs success/failure semantics. Await `navigator.clipboard.writeText`, show success only on resolution, and expose a selectable fallback on rejection.
5. **Requests can race and failed normalization can look like endless computation.** `main.ts:154–234` has no abort/request-generation check; `fetchNormalize` silently ignores non-2xx/error and leaves a previous result or the evaluating placeholder (`1011–1014`). Cancel older requests, bind a response to `{scenario,seed,size,cap}` or `{preset,dialect}`, clear obsolete results, and render a retryable error. Never label a previous result as the current selection.

## CSS audit and exact application route

The supplied prompt's `#f6f4ef / #12161c / #1e5f74` palette is not the current palette. `anomalon.css:10–26` and inline `onepane.html:12–19` use `#fbfbf9 / #15202c / #12706c`. Keep the established paper/teal design system. The live desktop layout is clean, restrained, and legible, with visible old/new arithmetic and a direct mutation choice. Its information density and promotional path need work.

All 224 lines of `anomalon.css` and 850 lines of `styles.css` were inspected. This contiguous coverage map identifies what to retain and what to change; a line range without a defect is not a claim of browser conformance.

| File / complete line coverage | Assessment and precise recommendation |
| --- | --- |
| `anomalon.css:1–46` | Shared tokens and font fallbacks are coherent; the Google Fonts import is a network/privacy/CSP dependency. Self-host licensed font files or keep system fallbacks; do not count external font availability as guaranteed. Root page duplicates palette tokens, creating drift. |
| `anomalon.css:47–89` | Semantic heading/reset and safe-area header are useful. `:focus-visible` relies on box-shadow; add an outline for forced-colors. Small navigation fonts and a hidden mobile nav require a working toggle on pages that use it. SmplCache uses the separate inline-nav override. |
| `anomalon.css:90–118` | Footer/container width and responsive two-to-one tool grid support the parent brand well. Existing card whole-link pattern is a suitable cross-promotion target. Retain it. |
| `anomalon.css:119–160` | Primary button contrast and coarse-pointer 44px height are good. Local `.btn` controls do not inherit that height. Chips convey a textual label as well as color; keep both. |
| `anomalon.css:161–176` | Scroll containers and tabular numerals are useful. Add visible keyboard focus to scroll regions through markup `tabindex="0"`; CSS cannot make a region focusable. Reduced-motion support exists. |
| `anomalon.css:177–224` | Research/docs structure belongs in documentation, not the first product interaction. Sticky sidebar/mobile details patterns are reasonable; full assistive-technology validation was not performed. |
| `styles.css:1–80` | Local token aliases preserve consistency. Global `overflow-x:hidden` can conceal layout defects; use contained table scroll and verify width rather than hiding evidence. |
| `styles.css:81–143` | Legacy header/brand selectors partly duplicate the actual shared-header markup. Remove only after a selector-use audit; a CSS file's existence is not proof every selector is active. |
| `styles.css:144–234` | Hero is clear but has seven competing actions in `main.ts:544–565`. Keep Run/Step as primary/secondary, move export/copy/SQL to inspector utilities. Increase touch targets and copy line height; preserve teal primary. |
| `styles.css:235–300` | Five equal-ish metric cards overload first use. Keep verifier scope prominent, then recomputations and source queries; explain that verifier reads are excluded from policy counts. Green must depend on a loaded run, not CSS alone. |
| `styles.css:301–407` | Flexible controls and state styling work; many pills remain small and the `role=tab` widgets need proper tabpanel/keyboard behavior in TS. CSS supplies targets/focus but cannot implement arrow/Home/End navigation or focus restoration. |
| `styles.css:408–483` | Responsive grid and minimum-width guards are good. Decision badges have useful labels; root KEEP/REREAD colors differ from lab. Unify meanings with explicit text and a stable color map. `badge-keep` at `main.ts:1005` is undefined; add it as an alias or fix that class. |
| `styles.css:484–546` | Diff boxes should preserve JSON whitespace (`main.ts:749–760` emits a div). Use `white-space:pre-wrap` and separate old/new headings. Increase metadata from 11–12px where it is essential. |
| `styles.css:547–655` | Side-by-side values/bar charts work; color alone cannot signal changed/withheld states. Keep readable values and reason text. Root `.wrap` also applies to `td.wrap`; scope the main wrapper or reset the table cell. |
| `styles.css:656–739` | Numeric metrics and sample rows are useful evidence. Tiny 10.9–11.2px headers/notes are dense. Increase important labels to at least 12px, retain horizontal scroll for genuine tables. |
| `styles.css:740–801` | Inspector supports progressive disclosure; move expert actions here. Add `aria-live="polite"` to a stable result-summary node, not the whole frequently replaced app. |
| `styles.css:802–850` | Reduced motion and grid collapse exist. Inline-nav comment says two links but live markup has three. Add wrapping/height allowance at narrow widths. Desktop screenshots were inspected; viewport override did not yield a reliable mobile SmplCache screenshot, so this review does not claim mobile QA passed. |
| `onepane.html:21–126` | The inline root stylesheet, not `styles.css`, controls `/`. Current 11–13px compact text and 7px section gap suit a dense lab but undersell a landing page. Add introductory CTA/install area, explain model vs engine, and contain the six-column matrix. `.done` opacity .55 reduces ordinary text contrast without setting `disabled`. |

Computed WCAG relative-luminance ratios from the actual hex colors: muted `#66717d` on `#fbfbf9` ≈4.80:1; white on accent `#12706c` ≈5.90:1; success `#1f7a4a` on `#e1f1e7` ≈4.55:1; warning `#8a5a00` on `#f7ecd2` ≈5.05:1. These individual pairs support normal-text contrast; they do not certify the page, opacity states, focus, or dark mode. Blending ink at .55 opacity over paper gives ≈3.71:1. Preserve text contrast for completed controls instead of dimming their entire subtree.

**Complete drop-in override:** [product-upgrades.css](product-upgrades.css) contains all rules for hero, move badges, diff/arithmetic, matrix, CTA, mobile wrapping, reduced motion and forced colors. No preprocessor or new dependency is required. For `/lab/`, append its contents after `styles.css` (or concatenate after local CSS in `build.mjs:45–52`). For `/`, append its contents at the end of the existing inline `<style>` in `onepane.html`, after line 126 and before `</style>`; putting it only in `styles.css` will not affect `/` (`build.mjs:89–108`). Do not replace the shared stylesheet. The new CTA/install selectors are paired with complete markup in [product-markup.html](product-markup.html); all other selectors correspond to existing markup. These are review artifacts, not applied production changes. Browser QA at 320/390/768/1280px, 200% zoom, keyboard, screen reader, forced colors and a slow/failed API is a release gate before calling the upgrade production-verified.

The CSS is not a fix for false evidence. The matching TS status change must use `state.loading || !run` as a neutral state before computing verified status. Set `run=null` at the start of a new configuration request or explicitly mark the previous run; use an `AbortController` plus request generation so late responses cannot overwrite a newer selection. Initialize fallback oracle counts to 0. Disable playback/copy/download until the selected run has loaded. Add API/error/loading browser tests, because successful-path screenshots cannot catch this defect reliably.

## Honest comparison matrix: replacement copy

Use this table in place of the current six-column universal-ranking matrix. The qualifier is part of the copy, not an optional footnote.

> Architecture choices for a repeated SQL result. These are patterns, not measured vendor benchmarks. Product behavior varies by query, configuration and deployment.

| Question | Application-managed cache-aside | Native materialized/indexed views | Streaming/incremental query systems | SmplCache today |
| --- | --- | --- | --- | --- |
| Who decides when a result changes? | Application invalidation and/or TTL policy | Database refresh/maintenance mechanism | Supported query dataflow/replication mechanism | Dependency/evidence checks for admitted shapes |
| Can this result change incrementally? | Possible with application-specific logic | Depends on database and view type | Yes for supported queries/configurations | Yes for supported aggregates/joins when evidence and state suffice |
| What state is retained? | Keys/values and application metadata | Database-managed structures | System-managed state; limits/eviction depend on product | Output groups plus auxiliary rows, indexes, tombstones and frequency metadata; auxiliary row cap is not a total RAM cap |
| What happens if required change evidence is missing? | Integration must define its policy | Database-specific | Source/product-specific | Refuse repair and invalidate; integration must withhold/rebuild at a consistent boundary |
| Schema advice | Separate tools or application work | Database tooling | Product-specific tooling | Declared-FD normalization, chase checks and advisory DDL |
| Best evaluation | Measure your app policy | Measure write/refresh cost and SQL coverage | Measure supported-query freshness/resource behavior | Replay the real workload, compare with source SQL, test refusal/recovery and memory |

## Ready-to-ship copy

### Landing page `/`: ship now after correcting illustration labeling

**Eyebrow:** SQL cache maintenance, with an explanation for each move.

**Headline:** See which writes need a reread. Repair the ones with enough evidence.

**Subheadline:** SmplCache is a Python library and CLI for a declared SQL fragment. It can keep an unaffected cached answer, apply a supported delta, or refuse repair when required change evidence is missing. Explore the example, then inspect a seeded engine trace checked against SQLite.

**Primary CTA:** Try the illustrated changes

**Secondary CTA:** Open the verified walkthrough → `/lab/`

**Disclosure beside the example:** This front-page example models four changes in your browser. The full walkthrough runs the Python engine on seeded data and shows separate SQLite verification queries. Neither is a production benchmark.

**Three move cards:**

- **KEEP — the answer is unaffected.** For example, the changed delivery-note column is outside this query's dependency set. No repair or database reread is needed for that event.
- **FIX IN PLACE — the evidence supports a delta.** For the demonstrated paid order, $125 − $100 = +$25. With the required row images and join state present, add that delta to the cached group.
- **REREAD — refuse an unsupported repair.** If the old amount or necessary join evidence is absent, invalidate the affected answer. A valid integration withholds it until a consistent source rebuild succeeds.

**CLI hook:** “Inspect a workload before connecting a change stream. `smplcache doctor` flags workload risks; `smplcache normalize` checks declared dependencies and emits reviewable decomposition DDL. Request a licensed evaluation to try the CLI on your own files.”

**Current install panel title:** “Explore the source and request a CLI evaluation.”

**Current install panel body:** “Source is available for inspection under a restricted proprietary license. Commercial/internal-business evaluation and CLI use require the appropriate written permission. The repository's example commands are shown below; installation and generated DDL need review before use.”

```sh
# In a licensed evaluation checkout, from the repository root:
python -m pip install -e .
smplcache doctor examples/workload.common.json
smplcache normalize examples/ecommerce_before.json --dialect postgres --format markdown
```

**Requested “Install in 30 seconds” release variant — HOLD until PyPI and license gates pass:**

Panel title: “Install the CLI. Start with the included examples.” Do not promise a thirty-second install without a measured clean-environment result. Publish these exact commands only when that distribution exists, its license grants the described use, and the example files are available in the instructed checkout/download:

```sh
python -m pip install smplcache
# From the downloaded examples directory's parent:
smplcache doctor examples/workload.common.json
smplcache normalize examples/ecommerce_before.json --dialect postgres --format markdown
```

`pip install smplcache` alone does not install repository example paths as a documented working directory. Either package a `smplcache init-example` command and verify it, or provide an examples archive and explicit path instructions before replacing the current block.

**Bottom CTA:** “Have one expensive query and a representative change sample? Start with a bounded workload assessment.” Button **Request a licensed evaluation** → `https://anomalon.com/contact/`; secondary **Inspect the source and tests** → `https://github.com/dbccpage/smplcache`. Supporting text: “Agree on query coverage, source semantics, verification and recovery criteria before a production pilot.”

### Interactive Lab `/lab/`

> **Start here:** Choose **Step through** to see one committed change at a time, or **Run the 60-second demo** to play the recorded boundaries. Watch the old/new row evidence, the move, and the arithmetic. Then choose **Missing evidence** or **Remove required evidence** to see when repair is refused.
>
> **What the SQLite counter means:** The server independently reruns the scenario SQL in SQLite to check the cached answer at each recorded boundary, including initialization. Those verification reads are shown separately and excluded from both policies' query counts. “0 mismatches” applies to this seeded scenario and checked boundaries; it is not a guarantee for your workload. A three-table rebuild can cost three source reads even when the baseline runs one SQL query.

Place this before the evidence strip (`main.ts:578`). After a failed API request: “We couldn't load a verified run. Retry, or explore the illustrated example. No verification result is available for this selection.” Keep the status neutral and the selected scenario visible.

### `anomalon.com` existing feature card

**Title:** SmplCache — inspectable SQL cache maintenance

**Two-sentence summary:** “See when a cached SQL answer can stay, change by a supported delta, or require a reread. Explore a seeded walkthrough with SQLite checks, then inspect the Python engine and its declared limits.”

**CTA:** Explore SmplCache → `https://smplcache.anomalon.com/`

Use the existing `.an-tool` card in Tools, retain the separate Research and programs section, and add a short “Prototype · restricted evaluation license” label. Link mathematical background from the product's evidence panel; do not require Theorem 7/topology vocabulary to understand the first click. The parent feature should lead to the practical demonstration, not imply the research program independently certifies deployments.

### Launch drafts (not posted)

These can promote the browser lab/source today after the trust-copy fixes. They deliberately omit a working PyPI install, open-source licensing, universal performance superiority, customer logos, revenue and production guarantees. Review each community's current self-promotion rules immediately before posting; eligibility and format are not established by this draft.

**Show HN title:** “Show HN: SmplCache — inspect why a SQL cache keeps, repairs, or rereads”

**Submission URL:** `https://smplcache.anomalon.com/`

**Maker comment:** “I'm building SmplCache, a Python cache-maintenance engine and schema/workload CLI. For its admitted SQL fragment, it checks query dependencies and change evidence before choosing KEEP, FIX IN PLACE or REREAD. The browser example makes the arithmetic visible; `/lab/` runs seeded Python scenarios and shows independent SQLite checks, refusal reasons and source-query counts. Missing evidence is an explicit reason to invalidate, not a reason to assume a delta. Source and tests are inspectable under a restricted proprietary evaluation license. Durable stream recovery and production concurrency remain integration work. I'd value examples of queries and change-stream constraints that make this boundary useful—or rule it out.”

**r/PostgreSQL title:** “A small SQL-cache maintenance lab: irrelevant writes, complete deltas, and missing old values”

**Body:** “Disclosure: I built SmplCache. I'm exploring repeated dashboard aggregations where invalidating on every table write does unnecessary work. The lab contrasts a table-flush baseline with dependency checks and evidence-dependent repairs, and shows the SQL oracle's verification reads separately. It does not claim arbitrary Postgres SQL or a ready-made production logical-replication service. The front page is an illustration; `/lab/` runs seeded engine scenarios. Which CDC/snapshot boundary failure would you require a pilot to demonstrate first? Demo: https://smplcache.anomalon.com/ · source/license: https://github.com/dbccpage/smplcache.”

**r/Python title:** “I built an inspectable Python SQL-cache engine with explicit refusal paths”

**Body:** “Disclosure: author here. SmplCache uses SQL-shape admission, before/after evidence, aggregate state and bounded join lookup rows to choose whether a cached result can be kept or changed—or must be reread. The public lab exposes the reason and arithmetic; the repository includes property/oracle tests and a schema-normalization CLI. This is restricted proprietary source-available software, not an open-source release. I'm seeking feedback on the proposed integration contract and developer ergonomics before production pilots. Demo and limits: https://smplcache.anomalon.com/ · https://github.com/dbccpage/smplcache.”

**r/Database title:** “Inspecting the boundary between incremental SQL-cache repair and safe invalidation”

**Body:** “Disclosure: I built the prototype. SmplCache is exploring an embedded alternative for a limited query fragment: check dependencies, retain auxiliary join rows within a row budget, repair supported changes, and refuse when evidence is absent or evicted. It also emits normalization/chase/DDL reports from declared functional dependencies. I'm looking for workload-level counterexamples and design-partner evaluation criteria, not claiming to replace mature IVM systems or automate safe migrations. The seeded lab and source are at https://smplcache.anomalon.com/ and https://github.com/dbccpage/smplcache; evaluation rights are restricted by the license.”

**LinkedIn post:** “Repeated dashboard queries can pay for rereads after writes that do not affect their answer. I'm building SmplCache to make that decision inspectable: KEEP an unaffected result, FIX IN PLACE when evidence supports a delta, or REREAD when it doesn't. The lab shows the row evidence, arithmetic and separate SQLite verification queries on seeded data. It is a bounded prototype with a restricted evaluation license; production recovery and concurrency need integration validation. I'm looking for a few teams willing to start with a scoped, licensed workload assessment. Explore: https://smplcache.anomalon.com/.”

**X thread, five posts:**

1. “I built SmplCache to inspect a SQL-cache decision: KEEP an unaffected answer, FIX IN PLACE with sufficient change evidence, or REREAD when repair isn't supported. Try the browser example: https://smplcache.anomalon.com/”
2. “The key example is small: old $100 → new $125, so +$25 to the supported cached group. If the old amount is missing, that arithmetic isn't justified. The integration must invalidate and rebuild.”
3. “The full /lab/ runs seeded Python scenarios and checks results with SQLite. Verification reads are counted separately. Demo query counts describe those scenarios, not a production speedup.”
4. “The Python source also includes bounded join lookup rows and a doctor/normalizer CLI. Supported SQL and recovery contracts are explicit. Source is inspectable under a restricted proprietary evaluation license: https://github.com/dbccpage/smplcache”
5. “Seeking a few scoped workload evaluations: one expensive query, representative changes, and agreed correctness/recovery criteria. Contact: https://anomalon.com/contact/ . I'd welcome examples that expose a limit before a deployment does.”

## Weeks 1–24: release plan with gates

Weeks are relative to approval of the plan, not claims that the dates or funding already exist. The commercial lead owns partner recruitment/contracts; Jeremy owns the technical evidence and joins only the calls needed to understand a workload. A gate failure moves the dependent release; it does not justify silently lowering the evidence bar.

| Week | Deliverable and owner | Gate / measurable evidence |
| --- | --- | --- |
| 1 | Product + Jeremy correct illustration, competitor, loading and replay claims; security owner bounds public compute. | Root/lab distinction and no-green-before-result browser tests; security release checklist passes. |
| 2 | Commercial lead + counsel define CLI/evaluation permissions and a one-page partner offer. | Written rights align with actual LICENSE; no “free/open-source” claims without the corresponding grant. |
| 3 | Jeremy + product ship local example/doctor workflow and show generated-DDL cautions. | New licensed evaluator completes from clean checkout; elapsed time and points of failure recorded. |
| 4 | Product updates existing Anomalon card and adds lab onboarding/one primary conversion CTA. | Five moderated user sessions: at least four correctly distinguish model, engine trace and production claim. |
| 5 | Commercial lead conducts ten discovery interviews from operator networks. | Named query/CDC/latency/pain budget recorded; no customer-data collection without agreement. |
| 6 | Technical lead defines replay intake, redaction, query-support report and benchmark protocol. | Reproduce one partner-like workload locally; explicit accepted/rejected SQL inventory. |
| 7 | Commercial lead signs two diagnostic evaluations under the defined terms. | Scope, owner, fixed deliverable, data permissions and success criteria signed. |
| 8 | Jeremy completes the first static assessments; commercial lead presents findings. | Advisor recommendations separated from measured gains; DDL remains review-only. |
| 9 | Engineering packages a versioned wheel/sdist and documented examples workflow. | Clean Windows/Linux environment install, CLI smoke and license-metadata checks pass. |
| 10 | Release owner publishes to the chosen registry after owner approval and changes install copy. | Verify `pip install smplcache` resolves the intended package/version and documented examples are obtainable. |
| 11 | Engineering supplies one source/store integration recipe and a shadow-only pilot harness. | Source SQL oracle comparison at agreed boundaries, error/rebuild behavior and secret handling tested. |
| 12 | Commercial lead starts one partner shadow pilot; Jeremy handles technical review. | No customer serving path depends on the prototype; telemetry contains no raw sensitive rows. |
| 13 | Engineering validates checkpoint, duplicate/out-of-order and source-restart handling. | Kill/reconnect/replay fault evidence for the supported pilot integration. |
| 14 | Engineering validates concurrent rebuild fencing and tenant/security key separation. | Race/isolation tests exercise the real chosen source and store. |
| 15 | Partner engineer + Jeremy run agreed load/soak/memory tests. | Publish actual workload, hardware, version, source semantics, tail latency and full-memory accounting. |
| 16 | Commercial lead quotes bounded production licensing/support to qualified partners. | No SLA until staffing, on-call and dependencies can support it; price tested by signed intent/payment. |
| 17 | Engineering expands only the highest-demand query/integration gap. | Extension has oracle and refusal tests; existing supported fragment unchanged unless explicitly versioned. |
| 18 | Commercial lead negotiates first limited production pilot with rollback. | Security/recovery/load gates plus partner approval; support window and termination criteria explicit. |
| 19 | Product documents one permitted case study. | Customer consent; before/after measurements and counterfactual policy disclosed. |
| 20 | Product runs the prepared community launch and release announcement. | Current rules checked; public install/license/support copy matches actual product. |
| 21 | Engineering + commercial lead assess repeatability across a second independent partner. | Integration time, support hours and paid conversion tracked; not just demo traffic. |
| 22 | Product tests a managed-sidecar/control-plane concept with explicit data boundaries. | At least three qualified buyer interviews and a cost/security design; no premature cloud SLA. |
| 23 | Finance/commercial lead review paid retention, support burden, pipeline and margin. | Document continue/pivot/partner criteria; compare paid production demand with assessment-only demand. |
| 24 | Founders select license business, funded hardening, managed pilot, or strategic partner path. | Commercial commitments plus production evidence justify the choice; a cloud offering ships only after its operational gates pass. |

The success metric is a paid, reproducible workload outcome with bounded support cost. Track funnel stages separately: visits → lab completed → licensed diagnostic → shadow pilot → production contract → retention. Do not count a GitHub star, downloaded wheel, a zero-mismatch demo or an unsigned strategic conversation as a paying customer.
