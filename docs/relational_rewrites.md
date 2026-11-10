# Relational rewrites and exact counted results

These are bounded admission profiles, not general SQL optimizer support. Source
types/collations, trusted policy, source-enforced primary keys, and a consistent
snapshot followed by ordered complete CDC remain caller obligations. Parsing
does not introspect or prove them. No competitor advantage has been measured.

## CTE pipelines

`parse_sql` flattens single-use pipelines of non-recursive, one-table column
projections and row-local filters. Renamed columns resolve through each scope;
hidden filter dependencies survive. The final query still passes ordinary AST
and aggregate admission, including the previously admitted HAVING profile.

Repeated/unused references, self/forward references, inner aggregates, DISTINCT,
ordering/limits, joins, volatile functions, nested queries, materialization,
column alias lists and duplicate physical projections are refused. Final
unqualified stars can expand explicit CTE outputs; qualified stars are refused.
No cardinality or materialization boundary is moved. The broader native features
are described in [PostgreSQL WITH](https://www.postgresql.org/docs/current/queries-with.html)
and [Microsoft CTE documentation](https://learn.microsoft.com/en-us/sql/t-sql/queries/with-common-table-expression-transact-sql?view=sql-server-ver17).

## Membership through the existing join engine

`parse_join_sql` admits one IN/NOT IN or EXISTS/NOT EXISTS conjunct with row-local
predicates on both sides. EXISTS can be uncorrelated or have one qualified
equality correlation. IN has one left column and one right projection. Multiple
membership clauses, OR around membership, composite correlation, self-joins,
context parameters and arbitrary right SELECT expressions are refused. SUM,
COUNT, COUNT(*) and left projected bags are supported; other stateful aggregate
compositions remain separate profiles.

The `MultiTableJoinShape` carries a `MembershipSpec`. `JoinCacheManager` reuses
source custody, evidence validation, aggregate deltas and certificates. Right
keys may repeat in this profile; ordinary INNER/LEFT joins still require the
right primary key. Exact positive witness counts include a separate NULL count
and total. Duplicate witnesses never multiply the left result. Removing the
last qualifying witness changes ordinary membership. NOT EXISTS retains an
unmatched NULL left key. NOT IN admits any left key against an empty right
result; otherwise a NULL left key, or an unmatched key facing a right NULL,
cannot pass WHERE. See [PostgreSQL subquery semantics](https://www.postgresql.org/docs/current/functions-subquery.html).

Keys are exact integers/finite Decimal by default. `text_profile="ascii_binary"`
declares a uniform bounded ASCII text key domain. Floats, booleans, mixed key
domains, NUL and trailing-space text are refused. Uncorrelated EXISTS uses the
declared primary keys as counted identities, with the same key-domain limit.
Grouping and predicate columns retain their existing source type contracts.

Memory is O(retained source rows + distinct witness keys). A right event scans
all retained left rows and evaluates adjusted counts: O(left rows). A left
event consults counts directly. Shared join pools, configured eviction and
incomplete state are refused. Missing anti-join counts produce
`antijoin_nonmonotone`. No approximate sketch participates in the result.

Projection bags lower to COUNT(*) grouped by the ordered projected columns.
The cache maps group keys to multiplicities, retaining the existing scalar
single-group key and `NULL_GROUP_KEY` conventions; it is not an ordered list.

## Set operations

`parse_set_sql` admits two plain single-table projection/filter branches for
UNION ALL, UNION, INTERSECT and EXCEPT. Branches may share a source; projection
order and duplicate positions survive. Nested set trees, aggregate/DISTINCT
branches, stars, ordering/limits, context, INTERSECT ALL and EXCEPT ALL are refused.
The admitted syntax is covered in PostgreSQL and T-SQL.

`SetCache` retains source rows by primary key and exact integer row counts per
branch. INSERT adds one, DELETE subtracts one, and UPDATE removes the old and
adds the new contribution to every applicable branch. For branch counts L/R:

| Operator | Visible multiplicity |
| --- | --- |
| UNION ALL | L + R |
| UNION | 1 if L + R > 0, otherwise 0 |
| INTERSECT | 1 if L > 0 and R > 0, otherwise 0 |
| EXCEPT | 1 if L > 0 and R = 0, otherwise 0 |

Zero entries disappear; negative counts invalidate. NULLs compare as not
distinct in set operators, unlike equality membership joins. Results map tuples
to multiplicities without ordering. See [PostgreSQL set operations](https://www.postgresql.org/docs/current/queries-union.html)
and [Microsoft EXCEPT/INTERSECT](https://learn.microsoft.com/en-us/sql/t-sql/language-elements/set-operators-except-and-intersect-transact-sql?view=sql-server-ver17).

The caller must establish the same declared SQL type, precision/scale and
collation at corresponding branch positions. Implicit conversion, scale
reduction and collation precedence are outside the profile. Numeric positions
accept integers/finite Decimal; `text_positions` declares bounded ASCII binary
text positions. Numeric-looking strings stay text. These value checks do not
replace source schema validation.

```python
from smplcache import SetCache, WriteEvent, parse_set_sql

shape = parse_set_sql(
    "SELECT k FROM orders EXCEPT SELECT k FROM witnesses"
).shape
cache = SetCache.from_tables(shape, {
    "orders": [{"id": 1, "k": 7}], "witnesses": []
})
assert cache.values == {(7,): 1}
cache.process(WriteEvent("witnesses", new={"id": 9, "k": 7}))
assert cache.values == {}
```

Storage is O(source rows + distinct projected rows). A direct event changes at
most two keys per matching branch, with expected dictionary costs. Rebuilds
scan source state. Registry publication still stages a runtime copy; its cost
is not hidden by the delta kernel's complexity.

## Recovery and evidence limits

Both counted runtimes support `WalStreamProcessor` and
`RegisteredShapesRegistry`. Registration refuses invalid/unseeded runtimes
before publishing a result. Checkpoints bind complete shape identity and retain
typed source rows. Restore reconstructs counts and compares the visible result
and, for membership, aggregate state. Missing tables, duplicate keys, foreign
identity and inconsistent results are refused before staged publication.
Membership checkpoints require a full manager, not bare auxiliary state. Cold
rebuild uses a consistent source snapshot; ordinary grouped SQL rendering
refuses the new join kinds.

This does not authenticate snapshots, align a fresh snapshot with an external
log, provide a distributed lease, or atomically publish every cache key in one
transaction. PR27's publication limits remain. Direct callers must supply
ordered, gap-free, exactly-once CDC; WAL/registry owners supply their existing
bounded replay guards.

Original-SQL SQLite property campaigns are `test_cte_stream_oracle` (3 × 1,000),
`test_membership_stream_oracle` (9 × 1,000), `test_setop_stream_oracle`
(8 × 1,000), and `test_setop_near_cancellation_oracle` (4 × 1,000). Their bounded
integer/NULL domains keep SQLite arithmetic exact. Native PG/SQL Server tests
add Decimal and duplicate/NULL transitions. Recovery, transaction, registry,
replay and curated mutation tests are separate evidence. Passing is bounded
evidence, not exhaustive testing or proof of arbitrary SQL compatibility.
Execution totals and native CI outcomes are recorded in the phase PR.

### Reviewed cold snapshot types

Membership and set-operation cold rebuilds preserve source types for required
columns. They refuse unsupported floats and ambiguous mixed source types, restore
Boolean predicate evidence only from retained type metadata, and invalidate old
results before fetching. Source/type preflight failures therefore cannot leave
an old result marked as usable. Unrelated columns do not broaden the type gate.
