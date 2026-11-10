# Adversarial review of the VP Engineering section

Reviewer role: security/integrity adversary, separate from the engineering author. Source baseline: `2b8e97ae48a277488c37d71cac59d198bed0e5a0`; reviewed November 9, 2026. This review challenges the written audit and reproduces bounded claims; it does not certify the engine or implement the remediation.

## Result

The revised [engineering section](01-engineering.md) satisfies the requested Role1 coverage with explicit limits. It does not repeat the prompt's unsupported assumptions that LEFT JOIN is missing, the Certificate is a cryptographic chain, all retained state is bounded, all engines have complete CDC connectors, or the existing tests prove arbitrary-crash durability. Its native-core recommendation is contingent on profiles rather than an invented throughput ceiling. No additional blocking factual defect remains in the checked claims after the corrections below.

## Challenges performed and evidence

| Challenge | Independent check | Result |
|---|---|---|
| Are reported defects reproducible rather than inferred from generic Python concerns? | Re-ran `.venv\Scripts\python.exe docs/executive_review/engineering-probes.py` against unchanged source. Read the reproducer and output. | Matched all eight admission results, Decimal rounding, mixed typed-key collapse, FK taint growth, and CLI initial-snapshot recovery. Reproducer uses local mock Redis and no production traffic. |
| Does LEFT JOIN really work at parser level? | Inspected `extractor.py:599–625,705–738`; reran the sample SQL. | LEFT/OUTER recognized; right join key must match supplied PK or default `id`. Foreign-key declaration checking applies when metadata is supplied. Admission alone is not PK proof or complete LEFT JOIN semantic coverage. Wording corrected from “declared PK” to acknowledge default. |
| Are deeper graphs blanket-refused? | Source iterates joins and binds qualifiers; local two-hop join admitted. Inspected named snowflake test `tests/test_join_oracle_props.py:1911–2057`. | Two-hop support and budget recommendation are justified. Audit does not extend this to arbitrary cycles/non-PK graphs. |
| Is exact output storage actually lossy? | Inspected `_serialize_cache_values` (`store_adapter.py:88–105`) and JSON boundary (`:319–328`); independently executed probes. | Decimal `0.12345678901234567890123456789` becomes float `0.12345678901234568`; `{1:10,'1':20}` roundtrip loses one entry. High integrity rating is conditional on such admitted values/keys being used. |
| Is the tombstone finding a real cap violation? | Inspected `join.py:901–902,921–931,949–970`; reproduced bounded initialization. | Zero resident rows, one retained PK tombstone, overflow latch true, twenty FK markers at max_tombstones1. Finding correctly distinguishes configured PK cap from all safety metadata/RSS. |
| Does CLI fallback really publish an old value? | Read `cli.py:2448–2509` and reran100→150→incomplete200 example. | Final cache reports100 at0/20 after invalidate; source callbacks rebuild the unchanged seed. This proves stale file-replay output, not mutation/corruption of a live customer source DB. |
| Does recovery coverage negate atomicity concerns? | Inspected `debezium.py:900–1012`, Redis operations `store_adapter.py:354–427,664–731`, substrate commits `substrate.py:485–496`, and test-owned checkpointing `tests/test_live_containers.py:1797–1814,1881–1902`. | Separate commits/writes and planned kill points support the audit's distinction between bounded restart tests and arbitrary interruption atomicity. A supported durable runtime transaction is still absent. |
| Are pure-Python hot-path concerns concrete? | Inspected event dict rebuilds `smplcache.py:956–959`; `join.py:730–775` full candidate scan/recency sort; `debezium.py:2021–2030` JSON decode; `normal_forms.py:1833–1873` list insertion/removal. | Cost-driver analysis is supported. No measured events/sec, GIL-free speedup, Rust advantage or customer latency savings is asserted. |
| Are “five CI jobs” and frontend gaps accurately stated? | Read workflow definitions and package/build. | Two definitions expand to four Python-version jobs plus live DB job; CI has no Node/browser step. TypeScript compiler is real; regex module stripping is real. Workflow existence and successful run evidence remain distinct. |
| Is the proposed SDK an existing supported connector? | Read `adapt_wal_payload:debezium.py:814–839`, `RegisteredShapesRegistry` signatures (`store_adapter.py:436–475`), examples and exports. | Twelve-line illustration uses current functions but caller-owned feeds/snapshots/client; proposal marked incomplete. Proposed decorator/package explicitly not shipped. No invented full-stack boilerplate count. |
| Is documentation drift real? | Checked five wiki filenames, `SmplCacheStore` declaration, missing requested strategic-review path, missing `smplcache/tuning.py`. | Actual tuner is a package; requested architecture review is absent; abstract store class is `SmplCacheStore`. Audit treats missing files as missing evidence. |

## Corrections applied during adversarial review

Checked the cited source blocks before editing these bounds:

* `test_oracle_props.py:329–495` became329–481, ending at the actual extractor-soundness assertion.
* Evicted-partial-update regression84–452 became84–445, ending at its actual resident-FK synchronization assertion.
* Workflow8–47,49–212 became8–44,46–184, covering the build matrix and full live job.
* Blueprint1–18 became1–16, the complete actual service definition.
* Python dependency references now point to actual `sqlglot` lower bound21–22 and optional dependency block32–66, rather than nonexistent94 or unrelated NumPy-only33–35.
* Join PK wording explicitly includes the fallback `id`; a supplied name does not prove a database key constraint.

A regex-based citation-bound scan of engineering/security files then found no remaining explicit file reference exceeding the resolved file length. This is a bounds check, not proof that every sentence is supported by every cited line. The substantive source checks above provide the relevant support.

## Remaining practical limits

Engineering effort is an estimate, not a committed delivery date. No competitor benchmark, native-kernel implementation, live customer measurement, exhaustive path proof, or production failure-atomicity demonstration was produced. The audit's proposed publication protocol still needs executable implementation and adversarial failure injection. The orchestrator separately records current CI, baseline suite, frontend build, and live-site checks; this reviewer did not rerun the full suite or Docker/live databases.
