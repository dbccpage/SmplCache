# Independent adversarial review of the CISO deliverable

Reviewer: Product agent acting as an independent adversary after completing Role 2. Source revision: `2b8e97ae48a277488c37d71cac59d198bed0e5a0`. Review date: 9 November 2026, America/New_York. The parent agent is the orchestrator. No product source or deployment was changed by these checks.

**Disposition: suitable as a bounded review and proposed public-demo containment patch. It is not approval to claim production safety, apply the patch, purchase hosting, or deploy.** The CISO deliverable explicitly identifies unresolved high-integrity work rather than asserting that four files can close every production issue. This distinction is necessary to answer the original request honestly.

## Independent checks and evidence

Read `03-security.md`, all four individual diffs, the combined diff, the patch generator/validator, and their evidence. Cross-checked the API body guard/route schemas/limiter/static serving, the actual lab request shape, DDL interpolation, Redis mutation/watermark sequence, WAL checkpoint/duplicate skipping, substrate row/watermark commits, and FK tombstone bookkeeping in the unchanged source.

Ran [adversarial-security-probes.py](adversarial-security-probes.py) in a checked disposable sibling directory using the existing Python environment. The script first runs `git apply --check`, copies the package/demo and two infrastructure files, applies the proposed combined patch to that copy, and executes real FastAPI/TestClient requests there. It does not modify the checkout's implementation or send attack traffic to the deployed site. [Recorded evidence](evidence/adversarial-security-probes.json) is tied to patch SHA-256 `333ec53a8c5e50e70e88296055d36d75fb77ad4cd29f3b8623b99bf08107187b`.

| Check | Observed result | Scope |
| --- | --- | --- |
| Patch applicability | `git apply --check` and apply in disposable copy succeeded. | Audited HEAD only; a future source change requires regeneration/check. |
| Preserved scenario execution | `live_revenue`, `customers_and_regions`, `missing_evidence`, each 100 rows, returned 200 with respectively 7, 7 and 6 boundaries and zero reported mismatches. | Actual scenario runner, not the capacity validator's mock. Bounded synthetic cases, not all inputs or production. |
| Capacity/refusal scenario | 1,000-row customers/regions scenario with auxiliary cap 60 returned 200 with zero reported mismatches. | One bounded eviction/rebuild case. |
| Lab normalizer compatibility | Both existing presets × PostgreSQL/MSSQL returned 200. | Actual frontend request payload is only `{preset_id,dialect}` (`main.ts:217–224`), so the tightened API preserves it. |
| Intentional API removals | Custom normalizer/SQL override returned 422; POST `/api/tuning` and `/api/tune` returned 503. Swagger/Redoc output is absent. | Explicit product contract change; not evidence that a job-isolated replacement has been implemented. |
| Ordinary static/metadata responses | `/`, `/lab/`, `/api/scenarios`, `/api/version`, `/healthz` returned 200 with the proposed CSP. | Header presence and app availability through TestClient. |
| Inline root script/CSP | One inline script's SHA-256 matched the `script-src` hash; script policy does not use `unsafe-inline`. | Checked after HTML input newline normalization, per [HTML parsing](https://html.spec.whatwg.org/multipage/parsing.html#preprocessing-the-input-stream) and [CSP inline hash semantics](https://www.w3.org/TR/CSP/#match-element-to-source-list). This is not a real-browser CSP execution check. Inline styles intentionally remain permitted. |
| Unhandled application exception | Synthetic runner exception yielded HTTP500 without CSP. | Confirms headers injected inside Starlette's outer server-error layer do not cover that response. The CISO report now states this limitation; ordinary tested error routes are different. |
| Hosting configuration | Paid ID `0.5c-512mb` and `autoDeployTrigger: checksPass` are documented in current official [compute plans](https://render.com/docs/compute-plans) and [Blueprint reference](https://render.com/docs/blueprint-spec). | Read-only documentation verification; no Render CLI/schema validation, account inspection or plan change. |

The author's separate [security-patch-validation.json](evidence/security-patch-validation.json) covers the 4,096-client cap, six preset/dialect combinations, oversized-body 413, slow-body 408, immediate third-job 503 and rejected DDL injection/collision cases. Those are the author's checks, not additional independent executions claimed here. The independent real-scenario smoke completed in approximately 2.8 seconds after escalation around a known sandbox/TestClient threading restriction. The successful run records its exact input revision and patch digest.

## Adversarial corrections incorporated

1. The initial CISO draft claimed existing lab preset requests carried extra fields and would break. Direct source inspection and real preset requests contradicted it. The author removed that claim and preserved the correct two-field contract in the application instructions.
2. Several initial `app.py` references used mixed offsets, including ranges beyond the 707-line baseline file. The author corrected them to baseline source ranges: request schemas `121–136` and `295–308`, tuning execution `311–388`, runs `599–630`, and static serving `672–689`.
3. A claim of universal header coverage was narrowed after the synthetic unhandled500 probe showed no CSP. Real browser checks remain a rollout gate.
4. Original prompt assumptions were rejected where contradicted by source: attribute/FD caps are 24/32 rather than 40/60; tuning writes reaches 2,000 rather than 500; the byte cap already handles streamed requests; identifier punctuation is sanitized rather than automatically being executable SQL injection; native Render hosting is not proof the live service uses Docker/root.
5. Exact serialization loss, stale CLI seed recovery, and FK marker budget gaps remain named release blockers alongside atomic Redis/WAL/substrate publication. A clean demo patch is not evidence those library paths are repaired.

## Remaining limits and production gates

- The patch deliberately contains expensive anonymous inputs by disabling them. Re-enabling custom FD/query work requires isolated killable jobs with real CPU/memory/output deadlines and a bounded queue. `asyncio` cancellation or a body-read deadline cannot terminate an already-running Python worker.
- One process, two execution slots and a bounded limiter constrain one instance. They do not provide distributed abuse control, fairness across shared NAT/Render peers, or defense against volumetric traffic. Defaulting to transport identity is conservative about forged headers but can throttle unrelated visitors sharing a peer.
- Identifier/type rejection reduces generator injection and collision hazards. It does not guarantee every allowed type/name forms valid DDL in every dialect, preserve arbitrary namespaced/quoted identifiers, establish the supplied FDs on customer data, or generate a safe migration. The substrate's lossy identifier mapping is a separate unresolved issue.
- Security headers are defense in depth. Known scenario-only interpolation is not a demonstrated attacker XSS path; accepting arbitrary backend data later would change that boundary. Anomalon parent-site fixes belong to its owning Vercel project and were not applied here.
- Atomic cache values/receipts/positions, ownership fencing, exact typed store codecs, consistent snapshot/rebuild publication, source ordering/lineage, retention and crash recovery are still production blockers. Source/test inspection is not an independent fault-injection run through all interruption points.
- The Docker image was not built, readonly/CPU/memory runtime policy was not exercised, Render config was not platform-validated, Python dependencies/images/Actions were not made reproducible, and a browser did not execute the proposed CSP. These omissions are explicit, rather than hidden behind the passing local probe.

All Role 3 subject areas are addressed in the revised deliverable: data integrity/recovery; public resource exposure; parser/DDL; headers/static serving; container/native-host distinction; dependencies/secrets; parent-site/telemetry scope; exact proposed four-file patches; a concrete mitigation checklist; and an unresolved architectural map. The original demand to close every high/medium issue immediately is not a guarantee this review can honestly make. The deliverable makes immediate containment reviewable and identifies the remaining owning code and acceptance criteria.
