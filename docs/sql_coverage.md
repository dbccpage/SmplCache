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

The table below is generated from [`sql_coverage.json`](sql_coverage.json).
From a source checkout with the development dependencies installed, run
`python scripts/check_sql_coverage.py`. After reviewing a manifest change, run
`python scripts/check_sql_coverage.py --write` to regenerate only the table.
The checker also runs in CI and the ordinary test suite.

The check resolves named test functions in this checkout, rejects skip/xfail
marks, requires Hypothesis generation to be enabled, compares configured example
budgets and parameter counts, resolves reason strings
in their owning source files, executes the listed SQL admission/refusal examples,
and detects Markdown drift. Each new REPAIR row must cite a property configured
for at least 1,000 examples. The inherited extrema campaign retains its smaller
baseline budget; Phase 7 adds no maintenance operator.

These are **configured budgets, not execution receipts or a proof of coverage**.
The command does not execute property campaigns or connect to native services.
Test scope is recorded per reference in the JSON; parameterized and generated
examples need not all be distinct. Counts describe the entire named test, which
may cover several operators. Several rows can cite the same test: do not add
their repeated budgets together. Runtime correctness still requires the full
campaigns and native checks on the reviewed commit. Resolving a reason string
does not prove every path emits it. A test name or accepted example does not
establish general SQL, collation, precision, authorization or DML support.
See the [production release gates](production_release_gates.md) and
[current product comparison](current_comparison.md).

<!-- sql-coverage:begin -->
| Feature / API | Dialects and admitted profile | Extract | PRESERVE | REPAIR | INVALIDATE | Limits and evidence |
| --- | --- | --- | --- | --- | --- | --- |
| SUM / COUNT / COUNT(*) / AVG / GROUP BY<br>`parse_sql` | postgres, tsql: One aggregate; typed column/literal comparisons and AND. | admitted | yes | yes | yes | Complete row images and group statistics required. AVG division uses Decimal context. Numeric/backend limits remain part of the contract. [Contract](row_local_predicates.md).<br>`missing_evidence_for_repair`, `substrate_decimal_not_exactly_representable`.<br>[`test_oracle_soundness`](../tests/test_oracle_props.py) (10,000 × 1 configured); [`test_evidence_necessity`](../tests/test_oracle_props.py) (10,000 × 1 configured); [`test_sqlite_group_sum_does_not_round_at_active_decimal_precision`](../tests/regressions/test_phase1_rebuild_boundaries.py) (unit); [`test_substrate_refuses_decimal_source_rounding_before_seed`](../tests/regressions/test_phase1_rebuild_boundaries.py) (unit) |
| Projection-only SELECT<br>`parse_sql` | postgres, tsql: Single-table column projection. | admitted | yes | no | yes | Affected results require a source reread; no in-place row-bag repair through AggregateCache. [Contract](row_local_predicates.md).<br>`shape_intersected`.<br>[`test_extractor_soundness`](../tests/test_oracle_props.py) (10,000 × 1 configured) |
| Foreign-key INNER/LEFT JOIN aggregates<br>`parse_join_sql` | postgres, tsql: Qualified equijoin; declared right primary key and retained auxiliary rows. | separate API | yes | yes | yes | No arbitrary many-to-many join claim; evicted or incomplete evidence refuses repair. [Contract](wiki/Bounded-Join-Maintenance-and-W-TinyLFU.md).<br>`missing_evidence_for_repair`.<br>[`test_join_stream_soundness_against_multi_table_oracle`](../tests/test_join_oracle_props.py) (1,000 × 1 configured) |
| MIN/MAX retained window<br>`parse_sql` | postgres, tsql: Opt-in extraction and SortedMultisetExtremumCache. | admitted | yes | yes | yes | Ordinary AggregateCache refuses extrema; window exhaustion needs a reread. Existing property budget is 25 per backend. [Contract](stateful_aggregates.md).<br>`min_max_requires_auxiliary_state`.<br>[`test_substrate_hypothesis_shared_join_pool_savepoints_and_extremum_window_exhaustion`](../tests/test_substrate_cold_rebuild.py) (25 × 2 configured); [`test_filtered_extremum_rebuild_refuses_mixed_predicate_types`](../tests/regressions/test_phase1_rebuild_boundaries.py) (unit) |
| OR / NOT / IN / NOT IN / BETWEEN / NULL predicates<br>`parse_sql` | postgres, tsql: Typed row-local boolean tree, SQL UNKNOWN, literal IN lists. | admitted | yes | yes | yes | Unknown functions, implicit coercion and unsupported casts are refused. Numeric oracle domains are bounded; native semantics are separately tested. [Contract](row_local_predicates.md).<br>`old_image_incomplete`, `between_symmetric_not_admitted`.<br>[`test_operator_stream_oracle`](../tests/test_predicate_expansion.py) (1,000 × 24 configured); [`test_live_row_local_predicates_and_conditional_aggregates`](../tests/test_live_containers.py) (native); [`test_cold_rebuild_refuses_implicit_predicate_coercion`](../tests/regressions/test_phase1_rebuild_boundaries.py) (unit); [`test_cold_reconstruction_preserves_boolean_predicate_evidence`](../tests/regressions/test_cold_boolean_reconstruction.py) (unit); [`test_boolean_reconstruction_does_not_coerce_integer_evidence`](../tests/regressions/test_cold_boolean_reconstruction.py) (unit) |
| LIKE / NOT LIKE<br>`parse_sql` | postgres, tsql: Explicit ASCII binary or ASCII case-insensitive matching profile. | admitted | yes | yes | yes | Caller establishes source collation/type; escape rules differ by dialect; no bracket classes, NUL or non-ASCII data. [Contract](row_local_predicates.md).<br>`text_collation_unverified`.<br>[`test_operator_stream_oracle`](../tests/test_predicate_expansion.py) (1,000 × 24 configured); [`test_live_row_local_predicates_and_conditional_aggregates`](../tests/test_live_containers.py) (native) |
| PostgreSQL ILIKE<br>`parse_sql` | postgres: Explicit ASCII text profile, ASCII case folding. | admitted | yes | yes | yes | Not native T-SQL. No locale-dependent or non-ASCII matching claim. [Contract](row_local_predicates.md).<br>`ilike_not_native_tsql`.<br>[`test_operator_stream_oracle`](../tests/test_predicate_expansion.py) (1,000 × 24 configured); [`test_live_row_local_predicates_and_conditional_aggregates`](../tests/test_live_containers.py) (native) |
| Conditional SUM/COUNT<br>`parse_sql` | postgres, tsql: SUM CASE WHEN ... THEN column/exact literal ELSE 0; COUNT CASE THEN 1 ELSE NULL. | admitted | yes | yes | yes | Aggregate filter is separate from WHERE/group existence. No arbitrary CASE. Cold rebuild folds admitted rows exactly; source-storage rounding is refused before seed/write. [Contract](row_local_predicates.md).<br>`sum_case_requires_else_zero`, `substrate_decimal_not_exactly_representable`.<br>[`test_operator_stream_oracle`](../tests/test_predicate_expansion.py) (1,000 × 24 configured); [`test_live_row_local_predicates_and_conditional_aggregates`](../tests/test_live_containers.py) (native); [`test_sqlite_conditional_literal_rebuild_preserves_exact_decimal`](../tests/regressions/test_phase1_rebuild_boundaries.py) (unit); [`test_substrate_refuses_decimal_source_rounding_before_seed`](../tests/regressions/test_phase1_rebuild_boundaries.py) (unit); [`test_cold_reconstruction_preserves_boolean_predicate_evidence`](../tests/regressions/test_cold_boolean_reconstruction.py) (unit); [`test_boolean_reconstruction_does_not_coerce_integer_evidence`](../tests/regressions/test_cold_boolean_reconstruction.py) (unit) |
| PostgreSQL aggregate FILTER<br>`parse_sql` | postgres: Single SUM/COUNT/COUNT(*)/AVG with an aggregate-local row predicate. | admitted | yes | yes | yes | No outer-WHERE lowering; retains zero-contribution groups. Not native T-SQL; AVG retains its rounding boundary. [Contract](row_local_predicates.md).<br>`filter_not_native_tsql`, `filter_aggregate_not_admitted`.<br>[`test_operator_stream_oracle`](../tests/test_predicate_expansion.py) (1,000 × 24 configured); [`test_live_row_local_predicates_and_conditional_aggregates`](../tests/test_live_containers.py) (native) |
| Supplied tenant/role/session/JWT context<br>`parse_sql` | postgres, tsql: Immutable typed context plus trusted explicit policy binding; per-context additive aggregates. | admitted | yes | yes | yes | Hashing does not authenticate or enforce policy. Missing context refuses reads; restart needs a fresh aligned snapshot. No automatic RLS discovery. [Contract](tenant_context.md).<br>`context_column_changed`.<br>[`test_context_partition_stream_oracle`](../tests/test_tenant_context.py) (1,000 × 13 configured); [`test_live_context_partitions_and_session_values`](../tests/test_live_containers.py) (native); [`test_contextless_shape_cannot_alias_a_scoped_key`](../tests/regressions/test_phase2_context_guards.py) (unit); [`test_jwt_cast_modifiers_are_not_discarded`](../tests/regressions/test_phase2_context_guards.py) (unit); [`test_cold_context_requires_binding_before_reading_rows`](../tests/regressions/test_phase2_context_guards.py) (unit) |
| HAVING on maintained aggregates<br>`parse_sql` | postgres, tsql: Single selected SUM/COUNT/COUNT(*) expression, including bounded CASE/FILTER. | admitted | yes | yes | yes | Keeps hidden group state; no different aggregate, alias, AVG rounding or extrema HAVING. [Contract](stateful_aggregates.md).<br>`having_aggregate_not_maintained`, `having_avg_rounding_profile_unverified`.<br>[`test_stateful_aggregate_stream_oracle`](../tests/test_stateful_aggregates.py) (1,000 × 10 configured); [`test_live_stateful_aggregate_and_topk_streams`](../tests/test_live_containers.py) (native) |
| COUNT(DISTINCT column)<br>`parse_sql` | postgres, tsql: Exact positive multiplicities; NULL excluded; numeric or declared ASCII binary text domain. | admitted | yes | yes | yes | No sketches. State grows with distinct values. Group totals alone cannot rebuild refcounts; source collation/type remains a caller obligation. [Contract](stateful_aggregates.md).<br>`distinct_refcounts_required`, `distinct_aggregate_not_admitted`.<br>[`test_stateful_aggregate_stream_oracle`](../tests/test_stateful_aggregates.py) (1,000 × 10 configured); [`test_live_stateful_aggregate_and_topk_streams`](../tests/test_live_containers.py) (native); [`test_cold_stateful_rebuild_refuses_float_evidence`](../tests/regressions/test_stateful_cold_types.py) (unit); [`test_cold_stateful_rebuild_retains_boolean_predicate`](../tests/regressions/test_stateful_cold_types.py) (unit) |
| Ordered top-k / T-SQL TOP(k)<br>`parse_sql` | postgres, tsql: Declared source-enforced unique key in a total order; dedicated TopKCache. | admitted | yes | yes | yes | k+B prefix plus frontier; buffer exhaustion invalidates. No OFFSET, WITH TIES, PERCENT or aggregate top-k. [Contract](stateful_aggregates.md).<br>`topk_buffer_exhausted`, `topk_delta`.<br>[`test_topk_stream_oracle`](../tests/test_topk.py) (1,000 × 8 configured); [`test_live_stateful_aggregate_and_topk_streams`](../tests/test_live_containers.py) (native); [`test_cold_stateful_rebuild_refuses_float_evidence`](../tests/regressions/test_stateful_cold_types.py) (unit); [`test_cold_stateful_rebuild_retains_boolean_predicate`](../tests/regressions/test_stateful_cold_types.py) (unit); [`test_topk_type_preflight_failure_clears_existing_result`](../tests/regressions/test_stateful_cold_types.py) (unit) |
| Single-use non-recursive CTE pipelines<br>`parse_sql` | postgres, tsql: Pure single-table column projections/filters followed by admitted aggregate. | admitted | yes | yes | yes | No multiple references, inner aggregates, materialization, nested scopes or volatile functions. [Contract](relational_rewrites.md).<br>`missing_evidence_for_repair`.<br>[`test_cte_stream_oracle`](../tests/test_cte_rewrites.py) (1,000 × 3 configured); [`test_live_cte_membership_and_set_streams`](../tests/test_live_containers.py) (native) |
| Semijoins and counted anti-joins<br>`parse_join_sql` | postgres, tsql: One IN/NOT IN/EXISTS/NOT EXISTS conjunct with bounded equality correlation. | separate API | yes | yes | yes | Separate NULL/witness counts; NOT IN and NOT EXISTS differ. Complete unshared state only; no composite/context correlation. [Contract](relational_rewrites.md).<br>`antijoin_nonmonotone`.<br>[`test_membership_stream_oracle`](../tests/test_membership.py) (1,000 × 9 configured); [`test_live_cte_membership_and_set_streams`](../tests/test_live_containers.py) (native); [`test_relational_cold_refuses_float_source_evidence`](../tests/regressions/test_relational_cold_types.py) (unit); [`test_relational_cold_retains_boolean_predicates`](../tests/regressions/test_relational_cold_types.py) (unit) |
| UNION ALL / UNION / INTERSECT / EXCEPT<br>`parse_set_sql` | postgres, tsql: Two projection/filter branches; independent exact signed branch counts and SQL NULL bag semantics. | separate API | yes | yes | yes | Declared compatible column types; no nested set trees, aggregate branches, INTERSECT ALL or EXCEPT ALL. State grows with source rows. [Contract](relational_rewrites.md).<br>`set_signed_delta`, `set_multiplicity_state_required`.<br>[`test_setop_stream_oracle`](../tests/test_setops.py) (1,000 × 8 configured); [`test_setop_near_cancellation_oracle`](../tests/test_setops.py) (1,000 × 4 configured); [`test_live_cte_membership_and_set_streams`](../tests/test_live_containers.py) (native); [`test_relational_cold_refuses_float_source_evidence`](../tests/regressions/test_relational_cold_types.py) (unit); [`test_relational_cold_retains_boolean_predicates`](../tests/regressions/test_relational_cold_types.py) (unit) |
| Partitioned window results<br>`parse_window_sql` | postgres, tsql, sqlite: Single table; every window shares projected partition columns; dedicated owner. | separate API | yes | no | yes | Only unaffected partitions are preserved. Changed/unknown partitions require source reread; no in-place ranking or window repair. [Contract](windows_and_recursion.md).<br>`window_partition_changed`, `window_partition_evidence_missing`.<br>[`test_window_partition_stream_oracle`](../tests/test_windows_recursion.py) (1,000 × 9 configured); [`test_live_window_partition_invalidation_and_recursive_reread`](../tests/test_live_containers.py) (native) |
| Recursive CTE reread<br>`parse_recursive_sql` | postgres, tsql, sqlite: One read-only anchor/recursive UNION ALL and one self-reference. | separate API | no | no | yes | Always INVALIDATE/recursive_cte_reread, including unrelated events. Caller executes bounded rereads; no repair or termination claim. [Contract](windows_and_recursion.md).<br>`recursive_cte_reread`.<br>[`test_recursive_admission_always_rereads`](../tests/test_windows_recursion.py) (unit); [`test_recursive_original_sql_reread_oracle`](../tests/test_windows_recursion.py) (unit); [`test_live_window_partition_invalidation_and_recursive_reread`](../tests/test_live_containers.py) (native) |
| Other SQL compositions/functions<br>`parse_sql` | postgres, tsql: Default-deny single-table extractor. | rejected | no | no | no | Not every SQL program is supported. Specialized APIs admit only their separately documented profiles. [Contract](row_local_predicates.md).<br>`MultipleAggregates`.<br>[`test_must_reject_corpus`](../tests/regressions/test_fail_open_rows.py) (unit) |
| INSERT/UPDATE/DELETE decoded CDC<br>`decoded events` | decoded CDC: Complete committed row images and declared source/relation identity. | event adapter | yes | yes | yes | Not parsing raw DML or certifying triggers, bulk, rollback, schema changes or transaction-wide durable publication. [Contract](cdc_evidence_and_store_contracts.md).<br>`missing_evidence_for_repair`, `security_column_changed`.<br>[`test_oracle_soundness`](../tests/test_oracle_props.py) (10,000 × 1 configured); [`test_evidence_necessity`](../tests/test_oracle_props.py) (10,000 × 1 configured) |
| TRUNCATE / unknown or incomplete changes<br>`decoded events` | decoded CDC: Conservative dependent-result invalidation when the event reaches the owner. | event adapter | yes | no | yes | Unobserved writes cannot be gated by an absent event. The full native DML/source compatibility matrix remains a release blocker. [Contract](cdc_evidence_and_store_contracts.md).<br>`truncate_event`, `unknown_operation`.<br>[`test_hypothesis_join_and_extremum_completeness_and_deep_json_guards`](../tests/test_cdc_store_integration.py) (80 × 1 configured) |
<!-- sql-coverage:end -->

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
