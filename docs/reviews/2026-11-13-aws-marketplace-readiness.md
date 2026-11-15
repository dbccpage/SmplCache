# AWS Marketplace readiness review — November 13, 2026

**Priority update:** the owner subsequently clarified that the immediate objective is a $250,000 strategic transaction or financing discussion within 30 days, not Marketplace distribution. Use [the strategic milestones](2026-11-13-strategic-funding-milestones.md) as the current commercial plan. The technical findings below remain useful; Marketplace work is deferred.

## Decision

**A $200/month product is a plausible offer to validate; the current repository is not ready for a general AWS Marketplace launch.** Target a narrowly scoped paid pilot by Friday, November 20, subject to the gates below. Public listing approval is a separate dependency. This review does not establish demand, production reliability, or a performance advantage.

Provisional recommendation: a customer-hosted software license for repeated, explicitly admitted PostgreSQL 16 aggregate queries, using Redis 7 and a documented freshness bound. Customer infrastructure is separate from the software price. This fits the current architecture better than committing to a fully managed, highly available database service at $200. Delivery model and seller-account status still need owner confirmation.

The potentially valuable distinction is explainable refusal and origin fallback when safe maintenance cannot be established. Buyers still need evidence that the complete system saves enough database work or engineering time to justify installing and operating it. AWS Marketplace is a procurement channel; a listing alone does not establish demand.

## Reviewed baseline and evidence

- Source: `ddbf10d02e7507953fc8c869746df9e1219e9555`, current `main` after PR #67. This review adds documentation only.
- Independently downloaded and verified the automatic main-run archive: SHA-256 `0a0f9b0648fd224bdbf708103a03acc4cff5cb17ed23a5752117de734c7fe6c8`, 408 files. Manifest digests, workflow identity, exact revision, release scope and successful exit were checked with the repository verifier.
- At 08:05 UTC, `smplcache/full-linux` and `Vercel CI` both reported success for this revision; the ledger was `passed` and the matching Brev workspace was absent. Automatic worker cleanup completed. No paid GitHub Actions were used.
- Local retained evidence: `.review-results/brev/full-evidence-ddbf10d.tar.gz`, `full-summary-ddbf10d.json`; extracted measurements: `.review-results/market-readiness-2026-11-13/main-contention.json`.
- Python 3.10: 3,832 passed / 62 documented skips; 3.11: 3,840 / 54; 3.12 and 3.13: 3,895 each / zero skips. Native live databases: 20 passed. Production native: 190 passed / two documented container-node process-loss skips. The archive also contains the required formatting, typing, mutation, controller, resource-limit and demo checks.
- This is bounded correctness and integration evidence. It does not qualify RDS/Aurora, arbitrary SQL, competitive performance, customer installation, Marketplace billing, or production service availability. The two skipped node-loss cases are not claimed as executed.
- Inspected README, production profile and release gates; worker CLI and image; typed codec and invalidated replay output; native contention test; license and onboarding; prior executive review; hosted evidence. This is a focused launch review, not a fresh line-by-line audit of every module or an external penetration test.

The November 9 executive review is historical evidence, not current defect status. Current `store_adapter.py:118` encodes Decimal values as strings with type tags and distinguishes typed keys. Current `cli.py:2488` refuses seed-based rebuilds and `cli.py:2537` emits null final values after invalidation. Those earlier findings should not be repeated as unchanged defects. The opt-in production profile now has durable authority, fencing and native recovery tests; the legacy integration boundary remains distinct.

## Latest performance evidence

The automatic main run retained the following **single CI experiment per mode**, from `tests/production_native.py:1010`. Eight readers, nominal 15-second phases, configured 50 ms writer sleep, PostgreSQL/Redis on the CI host:

| Mode | Cache attempt p50 / p99 | Origin p50 / p99 in that experiment | Cache hit rate |
| --- | --- | --- | --- |
| Strict | 353.74 / 685.77 ms | 1.25 / 9.32 ms | 86.64% |
| Bounded | 2.25 / 11.29 ms | 1.29 / 9.44 ms | 99.51% |

Neither mode beats its origin latency baseline here. Strict also misses the documented 90% hit target. This supports keeping strict mode performance-unqualified; it is not a universal ranking or proof that bounded caching cannot help an expensive query.

Important limits from the test implementation:

- The fixture seeds **two rows** (`tests/production_native.py:217`). This measures overhead and contention, not a realistic expensive dashboard workload.
- Latencies include cache misses but not the subsequent application origin-fallback request. These are not complete end-user response latencies.
- The worker remains running during the origin phase. That comparison is useful for contention but is not a clean no-cache total-cost baseline.
- The report records configured duration/cadence, not actual duration and achieved write rate for both phases. A sleep of 50 ms plus database work is not proof of 20 commits/s.
- Commit-to-visible samples cover only observed commits; coalescing intentionally skips intermediate states. Bounded readers observed 28 of 261 cache-phase commits. The reported lag distribution is not an all-commit freshness distribution.
- Whole-workload source transactions per read were lower in bounded mode (0.046 versus 1.056), but include background activity. This is an offload hypothesis, not measured CPU savings or a cost estimate.

The next experiment is specified in [the qualification plan](2026-11-13-marketplace-qualification-plan.md). Do not spend repeated runner hours on the same two-row test and present it as market validation.

## Launch blockers and acceptance gates

| Priority | Finding and owning source | Buyer consequence | Required evidence to close |
| --- | --- | --- | --- |
| P0 | No demonstrated customer-workload advantage; `docs/production_release_gates.md:55`, current measurements above | Paying for a cache can add latency and operating work | Repeated matched-freshness measurements on a named expensive workload, including fallback, maintenance, memory, source CPU and total cost; retain negative results |
| P0 | Bounded mode is library-only; `production_profile.md:477`, `production_cli.py:235` constructs the default publisher/mirror path | The promising mode is not delivered by the documented production worker command | Supported bounded configuration, key provisioning/rotation and trusted-reader integration; a clean-machine install that exercises hits, refusals and authorized origin fallback |
| P0 for Marketplace | No purchase/entitlement lifecycle found in scanned application, demo, script and test code; no Marketplace delivery manifest found | A purchase cannot automatically activate the correct paid entitlement | Chosen listing model, seller/product setup, entitlement integration, renewal/expiry/cancellation and outage tests in a limited listing |
| P0 for paid use | `LICENSE:33` requires a separate signed commercial agreement; current quickstart is source/developer oriented | Purchase terms and permitted production use are incomplete | Owner-approved commercial EULA, support/refund terms, clear scope, and installation/access entitlement consistent with the actual offer |
| P1 | `Dockerfile.production:1` uses a moving base tag; line 6 resolves dependency ranges through pip. `uv.lock` exists but is not used by this image build | Rebuilding a reviewed revision can produce different dependencies | Release image digest, a locked build path, dependency inventory/SBOM, vulnerability review and a documented patch/update process |
| P1 | Production uses replication origins/catalog checks and exported logical slots (`production.py:311,999`, `production_postgres.py:729`); CI is self-managed PostgreSQL | AWS-managed database support cannot be inferred from PostgreSQL version alone | Dedicated RDS/Aurora compatibility pilot with documented minimum grants and parameter changes, or explicit exclusion from the first offer |
| P1 | Readers share the HMAC grant key; `production_profile.md:465` | A verifier can mint grants; reader hosts must remain trusted | Keep the initial product inside trusted server boundaries, document custody and rotation, test tenant separation; asymmetric grants before supporting untrusted readers |
| P1 | Primary promotion needs origin fallback/new namespace; incident support exists but complete customer operations are not packaged | Customers need a reliable response to lag, failure, upgrade and rollback | Operator-run recovery and upgrade drills, lag/WAL growth alerts, redacted support bundle, safe uninstall and documented service expectations |
| P1 | Quickstart claims under-five-minute clean execution and lists 3.14; required hosted matrix covers 3.10–3.13 (`quickstart_15_minute_adoption.md:12,32,39`) | Buyers may follow a developer walkthrough as a supported product installation | Separate evaluation quickstart from production install; label historical timings; state tested matrix and fix standard clone path; reconcile legacy/profile messaging |

Existing strengths to retain: explicit SQL admission/refusal, exact typed encoding, native isolation/recovery tests, non-root production image, tested 512 MiB/1 CPU worker execution, signed bounded heads, redacted incident output, and hosted exact-revision checks independent of the laptop. None should be weakened to meet the date.

RDS is **unverified, not declared incompatible**. AWS documents logical decoding and wal2json support, but that does not prove all smplcache authority operations work with its managed roles. See [AWS RDS logical replication](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/PostgreSQL.Concepts.General.FeatureSupport.LogicalReplication.html).

## Marketplace route and economics

| Route | Integration consequence | Standard fee on a $200 public offer | Remaining before our operating costs |
| --- | --- | --- | --- |
| Customer-hosted container contract | AWS License Manager and a self-service deployment | 20% = $40 | $160 |
| SaaS contract | Customer registration, entitlement and subscription lifecycle plus an operated service | 3% = $6 | $194 |

AWS currently lists 3% for private offers below $1M. Regional/channel uplifts can apply; the arithmetic above excludes them, taxes, refunds and other costs. These are channel fees, not profit margins. [AWS listing fees](https://docs.aws.amazon.com/marketplace/latest/userguide/listing-fees.html).

Container contracts support a one-month term and optional renewals, so a genuine $200 monthly offer is possible. They require License Manager integration appropriate to the selected entitlement model. [Container contract integration](https://docs.aws.amazon.com/marketplace/latest/userguide/container-license-manager-integration.html).

A public container listing must be fully functional and self-service; AWS does not permit beta/prerelease evaluation products in that category. Images and delivery instructions must satisfy Marketplace policies. A paid pilot is not a shortcut around these rules. [Container requirements](https://docs.aws.amazon.com/marketplace/latest/userguide/container-product-policies.html).

For SaaS, complete seller registration, banking/tax information, customer token resolution, applicable entitlement/metering integration, lifecycle events and test billing. New seller event integrations use EventBridge with SQS under the current checklist. [SaaS checklist](https://docs.aws.amazon.com/marketplace/latest/userguide/aws-marketplace-integration-checklist.html). AWS says SaaS public visibility review takes **7–10 business days**, longer when errors are found, after the product is ready for submission. That already exceeds next week's five-business-day window. Do not generalize this timing to container approval. [SaaS creation and review](https://docs.aws.amazon.com/marketplace/latest/userguide/saas-create-product.html).

At $200, a public container sale leaves $160 before support and product costs. An illustrative 30 minutes of support at a fully loaded $75/hour leaves $122.50 before infrastructure, development, security updates, administration and taxes. These are planning assumptions, not actual accounting. Unlimited implementation help or a 24/7 SLA would need separate economics. The approximately $20/month CI target is separate from customer production hosting.

Readyset publicly offers a free self-hosted Community plan with production use up to 2 GB RAM, and custom-priced Private plans. Therefore, merely offering a small cache is not sufficient differentiation at $200. Compare supported workload, operating effort and measured benefit; do not invent a competitor price or performance ranking. [Readyset pricing](https://readyset.io/pricing).

## Proposed first offer — not published or approved terms

- Buyer: a backend team with repeated expensive PostgreSQL aggregate reads, willing to use the admitted SQL fragment and application integration.
- Deliverable: one customer-hosted deployment/namespace, registered queries within a measured capacity envelope, bounded freshness with documented revocation lag, origin fallback and diagnostic evidence.
- Commercial hypothesis: $200/month software license; infrastructure paid by the buyer; limited, stated support. No promise of unlimited data, arbitrary SQL, transparent database failover or instant revocation in bounded mode.
- Value gate: a buyer confirms a recurring problem worth paying to solve; measure the workload against tuned origin SQL and a sensible cache policy. A proposed target is at least $600/month of credible total value, but that 3× ratio is a planning criterion, not a market fact. Smaller verified benefits may support a different price or offer.
- Existing customer database compatibility is a first-order decision. Excluding RDS/Aurora narrows the AWS audience substantially; qualify the actual target before polishing a listing.

## November 13–20 execution sequence

| Date | Work | Exit evidence |
| --- | --- | --- |
| Fri 13 | Confirm delivery model, seller status and one target workload; retain current CI evidence and finish automatic worker deletion | Written product boundary, measurable buyer problem, no idle test worker |
| Sat–Sun 14–15 | Run the workload feasibility experiment; qualify managed-DB privileges if required | Independent raw runs with exact revision; explicit go/no-go on benefit and compatibility |
| Mon 16 | Package the selected reader mode, keys, configuration and application fallback example | Clean-machine install with no developer intervention; negative authorization and expiry tests |
| Tue 17 | Build immutable release artifact; prepare deployment, update/rollback and operator instructions | Digest, dependency/security evidence, resource envelope and recovery drill |
| Wed 18 | Integrate the chosen Marketplace entitlement flow in limited visibility, once seller/product setup is available | Purchase, activation, renewal/expiry/cancellation and license-service failure receipts |
| Thu 19 | Re-run full hosted checks on the release revision; independent install and workload acceptance | Complete release evidence plus performance and customer acceptance evidence, not just CI |
| Fri 20 | Gate decision | Narrow paid pilot only if its technical and commercial gates pass; submit for public Marketplace review when eligible |

This is a dependency-driven target, not a claim that all work fits one week. If benefit is absent, stop packaging and fix the economic proposition. If AWS registration/review is outstanding, distinguish pilot availability from Marketplace public availability. Do not remove correctness checks, conceal limitations or invent customer validation to hit the date.

## Boundaries and remaining decisions

No Marketplace listing, legal agreement, price, paid AWS resource or customer outreach was created by this review. Seller eligibility/account completion, first customer demand, RDS/Aurora behavior, vulnerability scan of a saleable image and external security review remain unverified. The owner must choose the initial delivery model and approve the commercial terms. The engineering work should then follow the acceptance gates above.
