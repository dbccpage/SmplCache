# SQL maintenance coverage

Baseline: PR #27, tested head `ea068d6420f619e1b0a99f327bb7aa101a6d79db`.
Merged as `340f9c62faf3ecddb566a74b1f17114c4800c091`; the trees were compared
and are identical. Baseline dependencies: sqlglot 30.30.0, Hypothesis 6.170.15,
pytest 9.2.0, Black 26.10.1, mypy 2.4.1, DuckDB 2.0.0, NumPy 2.5.4 and
FastAPI 0.162.2 (isolated editable install with dev/demo/numpy/duckdb/browser extras).
Local Python 3.14.2: Black (84 files), mypy (32 source files), 1,262
non-container tests, CLI report smoke and 11/11 curated mutation probes passed.
CI checks Python 3.10–3.13, nine live-service tests, Docker and Chromium.
See [the review](reviews/pr27-publication-and-testing.md) for the ownership,
publication, recovery and test-scope limits. No exhaustive-testing claim is made.

PRESERVE always requires evidence that the result is unchanged. REPAIR requires
complete admitted evidence and auxiliary state; otherwise the runtime refuses or
invalidates. A parser accepting a syntax is not proof of a database's collation,
coercion, security policy or transaction semantics. PostgreSQL/T-SQL syntax tests
and the bounded SQLite oracle are different evidence.

| Feature | Extract | PRESERVE | REPAIR | INVALIDATE-only | Rejected / limits | Named evidence |
| --- | --- | --- | --- | --- | --- | --- |
| Column/literal comparisons, AND | yes | yes | yes with supported aggregate | no | no expression operands, floats or implicit coercion | `tests/test_oracle_props.py::test_oracle_soundness` (10,000 examples) |
| SUM, COUNT, COUNT(*), AVG; GROUP BY | yes | yes | yes | no | one aggregate; bounded Decimal arithmetic; complete row images | `tests/test_oracle_props.py::test_oracle_soundness` (10,000 examples) |
| Projection-only SELECT | yes | yes | no | affected result reread | no in-place row-bag cache | `tests/test_oracle_props.py::test_extractor_soundness` |
| FK INNER/LEFT JOIN aggregate | separate join extractor | yes | yes | no | qualified equijoin, declared keys and retained auxiliary state | `tests/test_join_oracle_props.py::test_join_stream_soundness_against_multi_table_oracle` |
| MIN/MAX | opt-in auxiliary extractor | yes | bounded window | exhaustion reread | ordinary AggregateCache refuses extrema | `tests/test_substrate_cold_rebuild.py::test_substrate_hypothesis_shared_join_pool_savepoints_and_extremum_window_exhaustion` |
| OR, NOT, IN/NOT IN, BETWEEN, IS NULL/IS NOT NULL | yes | yes | yes | no | compatible typed row-local operands only | `tests/test_predicate_expansion.py::test_operator_stream_oracle` (1,000 examples per variant) |
| LIKE/ILIKE | explicit ASCII profile | yes | yes within profile | no | locale/unverified collation refused; ILIKE not native T-SQL | `tests/test_predicate_expansion.py::test_operator_stream_oracle` (1,000 examples per variant) |
| Conditional SUM/COUNT; PostgreSQL FILTER | yes | yes | yes | no | one aggregate; bounded CASE; FILTER not native T-SQL | `tests/test_predicate_expansion.py::test_operator_stream_oracle` (1,000 examples per variant) |
| Supplied session/JWT/tenant policy context | bounded expressions | yes | supported single-table aggregates per context | incomplete old context reread | trusted supplied policy/authentication; no automatic RLS discovery or restart recovery | `tests/test_tenant_context.py::test_context_partition_stream_oracle` (1,000 examples per each of 13 variants) |
| HAVING over selected SUM/COUNT/COUNT(*) | yes | yes | yes | no | no other aggregate, grouping-column predicate, alias, AVG rounding or extrema HAVING | `tests/test_stateful_aggregates.py::test_stateful_aggregate_stream_oracle` (1,000 examples per variant) |
| COUNT(DISTINCT column) | yes | yes | exact refcounts | no | NULL ignored; exact numeric or explicit bounded binary text profile; no sketches | `tests/test_stateful_aggregates.py::test_stateful_aggregate_stream_oracle` (1,000 examples per variant) |
| Ordered top-k / T-SQL TOP(k) | declared unique total order | yes | k+B prefix and frontier | buffer exhaustion reread | no OFFSET/ties/percent/aliases/aggregate top-k; separate TopKCache required | `tests/test_topk.py::test_topk_stream_oracle` (1,000 examples per each of 8 variants) |
| Single-use pure CTE pipelines | bounded rewrite | yes | underlying aggregate | no | no repeated references, inner aggregation/materialization/nested scopes | `tests/test_cte_rewrites.py::test_cte_stream_oracle` (3 × 1,000) |
| IN/EXISTS and NOT IN/NOT EXISTS subqueries | separate join extractor | yes | exact witness counts | missing anti-state reread | one membership conjunct; complete unshared state; no context/composite correlation | `tests/test_membership.py::test_membership_stream_oracle` (9 × 1,000) |
| UNION ALL / UNION / INTERSECT / EXCEPT | separate set extractor | yes | signed branch counts | missing evidence reread | two projection/filter branches; declared common types; no nested operators or ALL intersection/difference | `tests/test_setops.py::test_setop_stream_oracle` (8 × 1,000); `tests/test_setops.py::test_setop_near_cancellation_oracle` (4 × 1,000) |
| Other subqueries / relational compositions | no | no | no | no | rejected at extraction | `tests/regressions/test_fail_open_rows.py::test_must_reject_corpus` |
| Partitioned windows | separate window extractor | unaffected partitions | no | affected partitions reread | single table, same projected partition columns, dedicated owner; no context or general frames | `tests/test_windows_recursion.py::test_window_partition_stream_oracle` (9 × 1,000) |
| Recursive CTEs | separate bounded read-only extractor | no | no | always reread | one anchor/recursive UNION ALL; no incremental recursion or termination claim | `tests/test_windows_recursion.py::test_recursive_original_sql_reread_oracle` |
| INSERT/UPDATE/DELETE CDC | event adapters | yes | admitted query fragment | incomplete evidence reread | not arbitrary DML/trigger/transaction compatibility | `tests/test_oracle_props.py::test_evidence_necessity` |
| TRUNCATE/schema change/unknown operation | event adapters | unrelated relations only | no | affected result reread | no repair claim | `tests/test_cdc_store_integration.py` |

Phase 0 has no separate PR. Subsequent phases update this matrix and record their
new operator-specific property tests and local example counts here.

Phase 1: [admission contract and limits](row_local_predicates.md). The new
property suite has 24 parameterized variants, each with 1,000 examples; native
queries and substrate/replay checks are additional, differently scoped evidence.

Phase 1 local final gate: 1,433 non-container tests passed (543.88 seconds),
Black checked 87 files, mypy checked 33 source files, the CLI report smoke and
Chromium E2E passed, and 18/18 curated mutants were killed against a passing
186-test baseline. Live database execution is recorded by the phase PR's CI;
local collection found all eleven live cases without running those services.
The final gate includes the dependency security fix from PR #30 and package
discovery for running the live test file in isolation.

Phase 2: [context binding, custody and production limits](tenant_context.md).
The property suite adds 13,000 context-oracle examples. Native CI adds PostgreSQL
restricted-role RLS and PostgreSQL/SQL Server session-value checks. The mutation
campaign adds context key, policy, receipt, ownership and principal-separation
faults. Final execution results are recorded in the phase PR; the definitions
alone do not establish that a particular CI run passed.

Phase 2 local final gate: 1,503 non-container tests passed (575.85 seconds),
Black checked 90 files, mypy checked 35 source files, and the CLI and executable
documentation example passed. All 26 curated mutants were killed against a
passing 243-test baseline. Thirteen native-service cases collect successfully;
their execution and the inherited Docker/Chromium checks are CI evidence.

Phase 3: [stateful aggregates, top-k and recovery limits](stateful_aggregates.md).
The new oracle campaigns comprise 18,000 examples. SQLite/DuckDB cold rebuild,
WAL transaction/rollback and checkpoint, registry receipt and mutation tests are
separate evidence. Native PostgreSQL/SQL Server execution and final suite totals
are reported in the phase PR.

Phase 4: [relational profiles, arithmetic and recovery limits](relational_rewrites.md).
The operator campaigns total 24,000 generated examples, plus deterministic
admission, recovery, owner and mutation cases. The ordinary single-table API
still refuses membership/set SQL; use the explicitly typed runtimes above.

Phase 5: [window ownership, reread fences and recursive boundaries](windows_and_recursion.md).
The 9,000 generated window examples check retained partitions against original
SQL. They introduce no repair rule. The ordinary aggregate extractor keeps its
window rejection; the original SQL is also retained verbatim as a positive fixture
for the explicitly separate window extractor.

Phase 6 adds [receipt export/verification](certificate_exports.md) and the
[terminal vocabulary](terminal_vocabulary.md), with no new SQL admission or
REPAIR claim. `tests/test_audit_export.py::test_audit_transport_roundtrip_property`
checks 1,000 cases per JSONL/CSV format. Hash-chain consistency, source evidence
and the mathematical correctness of a maintenance decision remain distinct claims.
