# Adversarial review of CFO section

Reviewer role: independent challenge after authoring the VP Engineering section. Reviewed `04-finance.md`, `financial_model.py` and generated `financial-model.json`; no finance source was changed by this reviewer. Review date November 9, 2026. This checks internal consistency and scoped source claims, not actual company accounts or investment suitability.

## Actionable findings sent to the orchestrator

| Finding | Evidence in initial draft | Required correction | Severity |
|---|---|---|---|
| Later-phase monthly burn contradicts itemized uses of funds | `04-finance.md:103–106`: phase 2 allocates $435k before $65k reserve, but says $35k/month; phase 3 allocates $570k before $180k reserve, but says $55k/month. Dividing by six gives **$72.5k/month** and **$95k/month** respectively. | Correct the monthly figures to match the table or change and re-sum all budget allocations. The stated ceilings would otherwise understate the plan's resource commitment materially. | High financial consistency |
| Arithmetic reproducer scope overclaimed | Initial `04-finance.md:96` says “all table arithmetic,” but `financial_model.py:7–47` computes only 180-day operating costs and scenario revenue. It omits phase budgets, unit economics, weighted sensitivity, dilution and exit examples. | Add these calculations to the executable artifact, or limit that sentence to the 30–180-day tables and document independent arithmetic checks for the remaining assumptions. | Medium reproducibility |

These are review findings against the initial draft, not a statement that the final assembled review retains them. The orchestrator should record resolution and rerun the model before delivery.

## Checks that passed

- Independently called `model()` with `runpy.run_path` without executing its output-writing main block. Compared `json.loads(json.dumps(model()))` to the saved JSON (tuple/list normalization required): exact match.
- Recalculated monthly burn: lean $4,609; funded $30,955. Setup plus 1/2/3/6 months matches all eight cost cells.
- All 12 scenario rows reconcile audit cash at $5k, annual prepaid license cash at $12k, $12k ARR/license, and the explicitly stated endpoint activation convention. Day-180 recognized revenue is $10k/$28k/$47k; cash is $22k/$61k/$136k; remaining deferred license revenue is $12k/$33k/$89k.
- Cash-minus-spend rows and lean cash-on-spend ratios round correctly: -$9,654/-30.5%, $29,346/92.7%, $104,346/329.6%. The arbitrary 50%/40%/10% sensitivity gives $49k cash and $17,346 lean cash surplus; it is labeled non-predictive.
- Audit contribution 52%; license contribution 80%; doubled support cost produces 65%; $3k/$8k CAC contribution payback 3.75/10 months. The funded operator-only CAC concern is explicitly surfaced.
- Phase envelopes sum to $250k+$500k+$750k=$1.5m. The itemized phase 2 and 3 amounts individually sum to their envelopes. Nine to 21 contracts at $12k ACV equals $108k–$252k ARR, and is clearly a target rather than a current fact.
- SAFE/round arithmetic and the no-preference illustrative exit waterfall reconcile. The section does not represent a cap as a company valuation, hypothetical equity as an executed cap table, or cash surplus as investor IRR. Tax/entity/preference uncertainty is explicit.
- Read the repository LICENSE. The section accurately distinguishes the limited personal/academic/pre-acquisition test grant from a proposed free commercial CLI and proposed production offerings. No present permission to distribute a PyPI release or use the CLI operationally is inferred.
- Jeremy remains the technical owner; commercial execution, finance and negotiation have named CEO/operator/counsel owners. Exactly five time-boxed actions are provided. The action plan does not claim that an accelerator supplies a CEO or that outreach has been sent.

## Primary-source challenge

Independently reopened the official pages for [YC's deal](https://www.ycombinator.com/deal), [Techstars' terms](https://www.techstars.com/investment-terms), [Alchemist's FAQ](https://www.alchemist.vc/faq), and [NSF solicitation 26-510](https://www.nsf.gov/funding/opportunities/small-business-innovation-research-small-business-technology/nsf26-510/solicitation). Their current descriptions support the section's headline amounts and important caveats: YC's second SAFE adds equity; Techstars has a separate MFN instrument and APAC exception; Alchemist describes an ongoing venture-founder experience rather than the old fixed accelerator; NSF's ordinary Phase I/II ceilings differ from Fast-Track and the next listed full-proposal deadline after November 9 is March 4, 2027. No award, application acceptance or investor interest is established.

Other recruiting/strategic targets are recommendations with source links or explicitly marked unverified access/terms. No fixed terms are invented for inaccessible Sutter Hill/Essence pages. Hosting prices are marked budget allowances pending a quote. The actual current account bill, parent-site operating costs, sales pipeline, founder runway, IP title and investor appetite remain unverified and must not become statements of fact in the final synthesis.

## Requirement coverage verdict

The draft substantively covers all Role 4 requests: 30/60/90/180-day costs and three revenue scenarios, explicit ACV/conversion/CAC assumptions, proposed free/paid packaging compatible with the existing license boundary, 18-month capital/use-of-funds/hiring/milestone/valuation sensitivities, co-founder profile/channels/equity/responsibilities, all named accelerator/grant/fund leads, seven strategic partner candidates, and exactly five actions over four weeks. Accept after the two consistency corrections above are resolved and the final model artifact is regenerated. No recommendation here authorizes sending messages, spending, issuing equity, changing licensing or filing an application.

## Orchestrator resolution after this review

Both findings were corrected: phase 2/3 nonreserve averages are now $72.5k/$95k per month; reproducer scope is restricted to the 30–180-day horizon tables. A separate panel challenge also aligned the base case with the week-18 production gate: base licenses are now `[0,0,0,3]`, day-90 cash $10k/ARR $0, day-180 recognized revenue $25k and deferred license revenue $36k. The earlier $28k/$33k check above describes the superseded initial draft, not the final model. The orchestrator regenerated `financial-model.json`; final parity is checked by the independent panel/completion audit. Day-180 cash, ARR, cash-on-spend and all other scenario counts are unchanged.
