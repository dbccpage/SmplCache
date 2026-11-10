# smplcache: Invalidation Rules & Incremental Aggregation

## Relational operator additions (phase 4)

See [relational profiles](relational_rewrites.md) for the source-schema contract.

| Reason / exception family | Boundary |
| --- | --- |
| `cte_requires_single_reference`, `cte_self_or_forward_reference`, `cte_nested_scope_not_admitted` | Refuse unsafe scope/reference rewrites |
| `cte_definition_not_pure_projection`, `cte_projection_must_be_column`, `cte_duplicate_source_projection`, `cte_materialization_or_modifier_not_admitted` | Refuse moving cardinality/evaluation boundaries |
| Other `cte_*` / `recursive_cte_not_admitted` | Named missing/ambiguous column, source, star, alias or unsupported recursive profile |
| `antijoin_nonmonotone`, `membership_counts_missing` | INVALIDATE without exact witness counts |
| `membership_shape_mismatch`, `membership_incomplete_state`, `membership_matching_runtime_required` | Refuse mismatched ownership or INVALIDATE foreign, evicted or invalid auxiliary state |
| `membership_primary_key_missing`, `membership_key_profile_mismatch`, `membership_negative_count` | Source identity/type/count evidence cannot certify maintenance |
| `membership_requires_complete_unshared_state`, `membership_requires_source_snapshot_rebuild` | Refuse shared/evicting or totals-only paths |
| `membership_context_requires_scoped_owner`, other `membership_*_not_admitted`, `membership_left:*`, `membership_right:*` | Explicit bounded extractor/profile refusal |
| `membership_checkpoint_*` | Refuse incomplete, foreign or internally inconsistent recovery material before publication |
| `membership_runtime_requires_snapshot`, `set_runtime_requires_snapshot` | Registration refuses invalid/unseeded counted runtimes before publishing a value |
| `set_signed_delta`, `set_output_unchanged` | REPAIR/PRESERVE after applying exact branch count changes |
| `set_multiplicity_state_required`, `set_state_invalidated`, `set_shape_mismatch` | INVALIDATE missing, invalid or foreign runtime state |
| `set_incomplete_evidence`, `set_old_image_disagrees`, `set_duplicate_primary_key`, `set_primary_key_missing`, `set_negative_multiplicity` | Seed refusal or INVALIDATE; retained source custody disagrees |
| `set_column_type_profile_mismatch`, `stateful_value_type_or_collation_unverified` | Refuse values outside the declared common comparison profile |
| `set_*_not_admitted`, `set_projection_arity_mismatch`, `set_primary_key_disagreement`, `set_branch:*` | Explicit bounded set extractor/profile refusal |
| `set_matching_runtime_required`, `set_complete_snapshot_required`, `set_checkpoint_*`, `set_invalid_checkpoint_retains_state` | Refuse mismatched runtime, incomplete snapshot or inconsistent staged recovery |

Existing schema/TRUNCATE, security, evidence and stale-join reasons remain in
force. Admission/application exceptions are not additional DecisionKind values.

## Stateful operator additions (phase 3)

The bounded [stateful admission contract](stateful_aggregates.md) extends the
historical rules below. HAVING over the maintained SUM/COUNT, exact COUNT DISTINCT
and a declared total-order top-k can now repair with their required auxiliary state.

| Reason | Outcome and recovery |
| --- | --- |
| `having_aggregate_not_maintained`, `having_requires_aggregate` | Extraction refused; no unmaintained aggregate, alias or raw grouping-column predicate |
| `having_avg_rounding_profile_unverified`, `having_extremum_not_admitted` | Extraction refused until the missing numeric/group-presence contract is supplied |
| `distinct_aggregate_not_admitted` | Only COUNT(DISTINCT one column) admitted |
| `distinct_refcounts_required`, `stateful_auxiliary_rows_required` | Totals-only seed/rebuild refused; fetch the necessary source rows |
| `stateful_shape_mismatch`, `missing_aggregate_state` | INVALIDATE; reseed the intended shape/context |
| `repair_type_error`, `stateful_value_type_or_collation_unverified` | Invalid exact evidence clears state; source/profile must be corrected before rebuild |
| `topk_total_order_required`, `topk_duplicate_order_column` | Extraction/profile refused; declare a source-enforced non-NULL unique ordering key |
| `topk_order_and_limit_required`, `topk_limit_not_positive_integer`, `topk_buffer_not_nonnegative_integer` | Extraction/profile refused |
| `topk_aggregate_not_admitted`, `topk_order_expression_not_admitted`, `topk_order_modifier`, `topk_limit_modifier`, `topk_projection_alias_not_admitted` | Extraction refused; no guessed alias, expression, aggregate or pagination semantics |
| `topk_limit_not_native_tsql`, `topk_null_order_not_native_tsql` | Non-native T-SQL syntax refused |
| `topk_requires_auxiliary_state` | Stateless/ordinary aggregate path refuses; use TopKCache |
| `topk_buffer_exhausted`, `topk_state_invalidated` | INVALIDATE; unknown rows may enter the top k, so read a fresh consistent snapshot |
| `topk_incomplete_evidence`, `topk_old_image_disagrees`, `topk_old_row_missing`, `topk_population_disagrees` | Seed refused or delta INVALIDATE; auxiliary evidence cannot certify the result |
| `topk_unique_key_null`, `topk_unique_key_duplicate`, `topk_mixed_order_types` | Seed refused or delta INVALIDATE; declared key/type contract violated |

Existing schema, transaction, security, unavailable-column and context rules apply
before a top-k repair. Invalid checkpoints raise before staged state is published;
they do not silently resume from visible results alone. A checkpoint hash/identity
is not source authentication or a proof of snapshot/log alignment.

Beyond basic dependency fingerprinting, distinguishing between **Dependency Classes** allows smplcache to not only avoid false invalidations but also incrementally update complex aggregates without executing the query again.

## 1. Join-Aware Invalidation Rules

Most cache products get joins wrong or wildly over-invalidate them. By classifying dependencies by their structural role, smplcache can implement exact invalidation:

| Query construct       | Dependency rule                                        |
| --------------------- | ------------------------------------------------------ |
| `SELECT col`          | invalidate when `col` changes                          |
| `WHERE col = x`       | invalidate when `col` changes                          |
| `GROUP BY col`        | invalidate when `col` changes                          |
| `SUM(col)`            | update/invalidate when `col` changes                   |
| `COUNT(*)`            | insert/delete changes count; unrelated update does not |
| `JOIN a.x = b.y`      | invalidate when either join key changes                |
| `ORDER BY col`        | invalidate when `col` changes                          |
| `LIMIT/OFFSET`        | dangerous: small changes can affect page membership    |
| `DISTINCT col`        | invalidate when `col` changes                          |
| `security policy col` | invalidate/remask when policy column changes           |

---

## 2. The Core Insight: Incremental Updates Instead of Invalidation

For aggregates, the dependency fingerprint can tell you when *not* to invalidate, but rather **incrementally update** the cached result directly from the CDC stream.

**Example Query Shape:**
```sql
SELECT customer_id, SUM(amount)
FROM orders
WHERE status = 'paid'
GROUP BY customer_id;
```

**Scenario 1: Amount Changes**
```sql
UPDATE orders SET amount = 150 WHERE id = 42;
```
If the old row was `amount = 100` and `status = 'paid'`, **do not invalidate**. Apply the delta directly to the cached map:
```text
revenue[customer_id] -= 100
revenue[customer_id] += 150
```

**Scenario 2: Predicate Changes (Entering the Result)**
```sql
UPDATE orders SET status = 'paid' WHERE id = 42;
```
If the old status was `pending`, the row is now valid. Apply the delta:
```text
revenue[customer_id] += amount
```

**Scenario 3: Predicate Changes (Leaving the Result)**
If `status` changes from `paid` to `cancelled`:
```text
revenue[customer_id] -= amount
```

This turns smplcache from a cache invalidator into a **streaming incremental materialized-view maintainer.**

---

## 3. The Cache Correctness Contract

For every cached shape $S$, smplcache stores:

1. Shape hash
2. Relation fingerprints
3. Dependency classes
4. Predicate support
5. Projection support
6. Aggregate support
7. Join support
8. Security/masking support
9. Last boundary clock
10. Validity certificate

**The Formal Contract:**
> A cached result is valid iff no committed boundary event since its boundary clock intersects its dependency fingerprint.

---

## 4. Premium Add-On: smplcache Shield (Masked CDC)

By categorizing `security policy col` dependencies, smplcache can offer safe data-change distribution streams. 

*   **Internal Stream**: sees full before/after.
*   **Analytics Stream**: sees `amount` bucketed, not raw amounts.
*   **Support Stream**: sees `status` and `customer_id`, but strips PII.
*   **Tenant Stream**: sees only tenant-owned rows based on policy filters.

---

## 5. Premium Add-On: smplcache Advisor

Because smplcache sees both query shapes and CDC invalidation streams, it can mathematically tell customers *why* their cache hit rate is bad. 

**Customer-Facing Output:**
> "Your cache is being destroyed by `orders.status`.\n> This column participates in:\n> - Recent Orders\n> - Revenue Dashboard\n> - Fulfillment Queue\n> \n> **Recommendation**: Split the frequently-changing `status` into a narrow relation or materialize status-specific shapes to improve global cache stability."

This shifts smplcache from a proxy into an automated Workload Advisor.


## Phase 1: executable row-local boundaries

The earlier product descriptions are not a complete implementation contract.
Use `sql_coverage.md` and `row_local_predicates.md` for tested admission scope.

| Reason | Boundary |
| --- | --- |
| `old_image_incomplete` | An extended predicate/aggregate filter may be affected and its before image lacks required predicate columns; invalidate. |
| `invalid_evidence_type` | Existing runtime refusal also covers floats/non-finite numbers, incompatible types and LIKE evidence outside the declared ASCII profile. |
| `text_collation_unverified` | No explicit supported LIKE text profile was supplied; extraction refuses. |
| `like_pattern_outside_profile` | Unverified pattern/type, including SQL Server bracket classes; extraction refuses. |
| `cast_semantics_unverified` | A cast is outside bounded integer-literal casts or overflows its target. |
| `conditional_aggregate_not_admitted` | The aggregate/CASE combination is outside the proved local-contribution fragment. |
| `sum_case_requires_else_zero` | SUM CASE must have exactly the admitted zero fallback. |
| `count_case_requires_one_and_null` | COUNT CASE must contribute one or NULL. |
| `case_value_not_exact_numeric` | A SUM CASE literal is not an admitted exact number. |
| `filter_not_native_tsql` / `ilike_not_native_tsql` | Syntax is not claimed as native SQL Server SQL. |
| `filter_not_where` / `filter_aggregate_not_admitted` | FILTER clause/aggregate is outside admission. |
| `in_subquery_not_admitted` / `between_symmetric_not_admitted` | These require semantics outside the row-local fragment. |
| `predicate_operand_not_column` / `is_operand_not_null` | An expression operand is outside the admitted shape. |
| `escape_operand_not_like` / `like_modifier_not_admitted` | Unverified pattern syntax is refused. |

Other pre-existing parser/node rejection reasons remain in force. Source schema,
collation and coercion contracts must be established separately from AST admission.

Review corrections to the phase-1 boundary:

- `substrate_decimal_not_exactly_representable`: cold-source seeding or a write
  is refused before a Decimal is rounded by the configured backend storage type.
  This is an adapter exception, not a new SQL DecisionKind.
- Failed filtered-extremum reconstruction clears readable state and latches
  `is_invalidated`; it cannot expose a partially rebuilt cache as valid.

## Phase 2: context boundaries

| Reason / exception | Boundary |
| --- | --- |
| `context_column_changed` | INVALIDATE when old context-bound columns or a complete before-image are unavailable for a possible move/delete. |
| `MissingReadContext` | Refuse absent/partial context, unbound evaluation, raw scoped keys, wrong-context rebinding or unsafe replacement of a bound shape. No unscoped fallback. |
| `UnboundParameter` | SQL bind placeholders outside the recognized session rewrite are not admitted. |
| `context_cast_unverified` / `context_cast_out_of_range_or_type` | Binding refuses unsupported casts or values; ordinary extractor cast refusal remains in force. |
| `decision_context_mismatch` | A receipt/decision belongs to another scoped key or is being applied unscoped. |
| `context_source_mismatch` | A registration/event identifies a different source from its owner. |
| `context_shape_not_admitted` | The reference partition owner accepts only its supported single-table additive aggregate shapes. |
| `context_event_identity_required` / `conflicting_context_event` | An event lacks replay identity or reuses an ID for different evidence; subsequent owner reads stop. |
| `context_registration_requires_fresh_snapshot` | Existing state or an already-started stream prevents registering/reseeding without a coordinated snapshot. |
| `context_registration_requires_recovery` | The store retains a prior partition ownership claim, including after eviction; restart is refused. |
| `context_store_reservation_unavailable` / `context_reservation_requires_scoped_key` | Store cannot reserve a fresh partition or key is not typed/scoped. |
| `context_publication_recovery_required` | A failed/ambiguous publication or invalid event stopped the owner; reads require recovery. |

Except `context_column_changed`, the named context boundaries above are admission
or application exceptions, not invented additional DecisionKind values. Existing
`security_column_changed` remains in force. See `tenant_context.md` for the
trusted caller, source identity and recovery obligations.

## Phase 5: partition invalidation and recursion

| Reason / exception | Boundary |
| --- | --- |
| `window_partition_changed` | Old and new partitions are invalidated; unaffected registered partitions receive PRESERVE/`window_other_partition`. |
| `window_partition_evidence_missing` | Missing, explicitly incomplete or unavailable partition images invalidate every registered partition. |
| `window_partition_type_unverified` | A partition key is outside the exact numeric/declared ASCII text domain; invalidate all. |
| `window_global_change` | Schema change, truncate, transaction violation or other non-row operation invalidates all. |
| `recursive_cte_reread` | Every event on an admitted recursive shape requires a source reread. No repair or termination claim. |
| `window_stale_or_foreign_load` | Reread ticket is outdated, already consumed, superseded or belongs to another owner. |
| `window_result_partition_mismatch` / `window_result_value_not_admitted` | Refuse malformed, cross-partition or inexact loaded results before publication. |
| `window_event_identity_required` / `window_conflicting_event` | Event identity cannot support replay custody; stop owner reads. |
| `window_publication_recovery_required` | Failed publication or invalid event custody latched the owner; a coordinated cold restart is required. |

The `window_*_not_admitted`, `window_*_required`, `recursive_*_not_admitted` and
`recursive_*_required` extraction reasons identify the bounded syntax described
in `windows_and_recursion.md`. `window_partition_arity` and
`window_partition_type_mismatch` refuse invalid caller keys. Existing
`ambiguous_relation`, `invalid_event_payload` and `security_column_changed` also
apply. Application/admission exceptions are not extra DecisionKind values.

## Phase 6: audit refusals

Audit failures are export/verification errors, not additional cache decisions.
`audit_hash_mismatch`, `audit_sequence_mismatch`, `audit_footer_mismatch`,
`audit_missing_footer` and `audit_trailing_records` reject damaged/incomplete
chains. `audit_anchor_mismatch` and `audit_count_mismatch` reject disagreement
with the caller's external references. Schema, selection and typed-receipt
validation have named `audit_*_invalid`, `audit_*_required` and
`audit_*_mismatch` refusals. Duplicate JSON fields and non-finite JSON numbers
are refused explicitly.

`audit_lsn_unavailable` and `audit_time_unavailable` refuse unknown filtering
evidence. `audit_receipt_disappeared_during_scan` and `audit_receipt_key_mismatch`
refuse inconsistent source custody. `audit_store_uri_not_admitted`,
`audit_file_uri_not_local`, `audit_absolute_file_uri_required`,
`audit_redis_dependency_unavailable` and `audit_source_unavailable` reject
unsupported/unavailable sources without echoing connection credentials.
`audit_output_would_replace_source` protects the input; `audit_io_or_format_error`
reports transport errors. `audit_temporary_cleanup_failed` reports an unsuccessful
temporary-file cleanup. See `certificate_exports.md` for exact scope and limits.
