# smplcache: Invalidation Rules & Incremental Aggregation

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
