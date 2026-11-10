# SmplCache executive review

**Review date: November 9, 2026 (America/New_York). Source baseline: `2b8e97ae48a277488c37d71cac59d198bed0e5a0`.** This package executes the supplied four-role executive review prompt through parallel specialist authors, cross-role adversaries, an independent final panel adversary, and the root orchestrator. Reports cite the inspected source; proposals are distinguished from shipped behavior. Source and live deployment have not been changed.

Read the [complete four-section review](executive-review.md), or open an individual role:

1. [VP of Engineering](01-engineering.md): component strengths and limits, actual SQL support, integrity/recovery design, hot paths, SDK proposal, build/CI gaps, and prioritized remediation with effort estimates.
2. [Product & Marketing](02-product.md): ICP, live-site findings, complete stylesheet coverage, CSS/markup candidates, all requested channel copy, and each of weeks 1–24.
3. [CISO](03-security.md): adversarial integrity/availability/exposure findings, exact four-file containment patches, validation, and unresolved production release blockers.
4. [CFO & Venture Advisor](04-finance.md): 30–180-day scenarios, an 18-month staged investment model, founder/operator responsibilities, co-founder/incubator/fund/strategic paths, and exactly five actions for Jeremy over four weeks.

The most consequential findings are concrete:

- Redis serialization rounds fractional Decimals and can collapse distinct integer/string group keys; publication of values, receipts, runtime state and source positions is not atomic.
- The CLI can rebuild an invalidated stream result from its unchanged startup snapshot and report a stale value. Shared join caps do not bound all FK tombstone metadata or total RSS.
- Public schema/tuning operations need work containment. Reviewed patches restrict risky public functionality, bound admission and limiter state, harden DDL generation and response headers, and propose safer runtime/hosting settings.
- The landing page's local arithmetic is an illustration, separate from the lab's Python/SQLite oracle run. The loading UI and competitor claims need correction before stronger promotion.
- The current license does not grant a generally free commercial CLI. The public PyPI project URL returned 404 during review. Launch/install copy explicitly accounts for these limits.
- No revenue, buyer bid, investor interest, patent title, after-tax exit value or production performance advantage is established by the repository. Financial figures are explicit assumptions, with a business operator responsible for commercialization so Jeremy can focus on architecture/R&D.

`LEFT JOIN` and deeper acyclic joins already work in the admitted fragment. Core Certificates are machine-readable records, not a cryptographic chain. CI has two job definitions expanded into five executions. The requested `smplcache/tuning.py` is now the `smplcache/tuning/` package; `docs/STRATEGIC_ARCHITECTURE_REVIEW.md` is absent. These prompt assumptions were corrected rather than repeated.

## Reviewable artifacts

| Artifact | Use and evidence limit |
|---|---|
| [Combined containment patch](patches/containment.patch) and four individual diffs | Copy-pasteable/applicable against the baseline; clean apply-check and disposable-copy probes passed. Not applied or deployed. Custom public normalization/tuning/API docs are intentionally restricted; existing preset/scenario paths were checked. |
| [Complete CSS](product-upgrades.css) and [matching markup](product-markup.html) | Append to the correct root/lab stylesheet as explained in Product. Complete candidate snippets; responsive/AT/CSP browser QA remains a deployment gate. |
| [Financial model](financial_model.py) and [generated JSON](financial-model.json) | Reproduce all 30–180-day horizon rows. Later capital/equity/exit sensitivities state assumptions and arithmetic separately. No actual company accounts implied. |
| [Engineering probes](engineering-probes.py) and [output](engineering-probes.json) | Reproduce query admission, codec loss, FK metadata growth and stale CLI recovery locally. Mock Redis; no production attack traffic. |
| [Evidence ledger](validation.md), [input inventory](evidence/source-inventory.json), [requirement audit](completion-audit.md) | Separate execution receipts, source inspection and unverified production conditions. |
| [Panel adversary](adversarial-panel.md), [engineering adversary](adversarial-engineering.md), [security adversary](adversarial-security.md), [product adversary](adversarial-product.md), [finance adversary](adversarial-finance.md) | Independent challenge, corrections and final acceptance limits. Historical draft findings are retained with resolution notes. |

The completed deliverable is an executive review with tested proposed containment and concrete future work. It is **not a claim that every high/medium vulnerability is closed**: durable recovery, codec fidelity, stale CLI recovery, complete memory accounting and source/rebuild ownership remain production blockers. Closing those requires changes in their owning modules and failure-injection evidence; four small requested file patches cannot establish that outcome. No purchase, outreach, public post, license change, commit, push or deployment was executed.
