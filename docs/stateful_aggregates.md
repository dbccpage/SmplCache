# Stateful SQL maintenance

Phase 3 adds three bounded operators. A complete, consistent seed and an ordered,
gap-free stream of committed changes remain prerequisites. The WAL processor or
registry owns duplicate suppression; calling a raw cache twice with the same
delete is not a replay protocol. The single-owner publication/recovery limits in
[the PR 27 review](reviews/pr27-publication-and-testing.md) still apply.

## HAVING and exact distinct counts

`AggregateCache.from_rows` retains group statistics even when HAVING hides the
group. A delta repairs those statistics, then re-evaluates the SQL three-valued
predicate on the maintained aggregate. A group can enter, leave and re-enter the
visible map. Global aggregate results can be empty after HAVING; they are not
replaced by a fabricated COUNT zero. Grouped all-NULL SUM remains NULL.

HAVING may refer to the single selected SUM, COUNT or COUNT(*) expression,
including admitted conditional aggregates and PostgreSQL FILTER. A different
aggregate, a raw grouping column or an aggregate alias is refused. AVG thresholds
need an explicit database rounding profile and are refused for now. MIN/MAX HAVING
is refused because the existing extremum cache has a sparse non-NULL result
contract, which does not retain the all-NULL group presence HAVING would need.

`COUNT(DISTINCT column)` stores exact positive multiplicities per group and value.
NULL contributes no distinct value. The published count is the number of positive
entries; updates remove the old value and add the new value even if ordinary COUNT
would stay unchanged. Integer and finite Decimal keys compare by exact numeric
value. No sketches, floating-point conversion or approximate equality are used.
Auxiliary memory is proportional to distinct values, with no fixed memory bound.

Text distinctness needs `text_profile="ascii_binary"`, enforced by the caller's
source collation: ASCII text without NUL or trailing space. PostgreSQL `C` and
SQL Server `Latin1_General_100_BIN2` are the native test profiles. Trailing spaces
are excluded because SQL Server's comparison padding changes equality. Locale
collations, implicit coercions, binary floats and other scalar families are not
admitted. PostgreSQL FILTER is not native T-SQL; that syntax remains refused there.

Grouped SQL totals alone cannot reconstruct distinct refcounts. The cold rebuild
adapter therefore reads source rows for distinct queries. HAVING rebuilds retain
unfiltered group statistics. Checkpoints carry auxiliary counts and a shape/context
identity, validate totals against multiplicities and recompute visible results
before publishing. Missing, foreign or inconsistent auxiliary evidence is refused.
Invalidation clears the new stateful cache and requires a fresh seed.

## Ordered top-k

```python
from smplcache import TopKCache, WriteEvent, parse_sql

shape = parse_sql(
    "SELECT id, amount FROM orders ORDER BY amount DESC, id ASC LIMIT 2",
    unique_key=("id",), topk_buffer=2,
).shape
cache = TopKCache.from_rows(shape, [
    {"id": 1, "amount": 8}, {"id": 2, "amount": 5}, {"id": 3, "amount": 3},
])
decision = cache.process(WriteEvent("orders", old={"id": 1, "amount": 8}))
assert cache.values == {0: (2, 5), 1: (3, 3)}
```

Use `TOP(k)` in the T-SQL dialect. `topk_buffer` defaults to k; zero is permitted.
The source must enforce the supplied non-NULL unique key, and ORDER BY must include
every column of that key. This is a supplied schema contract, not automatic schema
discovery. Ties in preceding columns are resolved by that key. Duplicate keys in
the seed/retained state and NULL keys are refused; bounded state cannot validate
global uniqueness among discarded rows. Projected and order values use the exact
numeric/optional text profiles above. NULL ordering follows each dialect.

TopKCache retains at most k+B complete dependency rows plus one frontier row and
the total qualifying population. The retained rows precede every unknown row.
When a row is discarded, its ordering key tightens the frontier. New rows at or
below that frontier cannot fill a deleted slot: an unknown row may outrank them.
Deletes remove known rows or decrease the unknown population. If unknown rows
remain and fewer than k retained rows survive, the cache returns
`INVALIDATE/topk_buffer_exhausted`, clears its results and requires a rebuild.
UPDATE removes and inserts within one event before checking exhaustion. This
prefix invariant explains the delta rule; property tests are bounded executable
evidence, not a formal proof of every database's semantics.

This implementation sorts a full seed in O(N log N) and uses O(k+B) retained
state afterward. Event processing uses O(k+B) list work. Rebuilds still read the
full source table. There is no unmeasured sublinear rebuild or market-performance
claim. OFFSET, WITH TIES, PERCENT, arbitrary order expressions, aggregate top-k
and projection aliases are refused. Alias resolution cannot silently use a
same-named base column. The API returns `{rank_index: projected_tuple}`.

The registry, SQLite/DuckDB cold rebuild adapter and WAL/checkpoint processor
support TopKCache. Ordinary AggregateCache and its stateless certifier refuse top-k
without auxiliary state. ContextPartitionedCache still supports aggregate caches;
top-k context ownership is deferred (binding a shape for a directly owned TopKCache
does not implement a multi-context coordinator). Checkpoints validate the frontier,
population, retained ordering and shape identity. They do not authenticate a
checkpoint author or prove snapshot/log alignment.

## Extrema reuse and evidence

MIN/MAX continues to use `SortedMultisetExtremumCache`. Read-only review of
`simplex-normal-forms/normal_forms/bqnf_extrema.py` found SQL-backed extremum
cochains and reread machinery, but no missing exact bounded-prefix algorithm to
port. That module's float arithmetic is outside this cache's exact repair profile.
No file in that repository was changed and no second extremum implementation was
introduced. The existing cache doc now accurately distinguishes O(log W) search
from O(W) Python list shifts.

`test_stateful_aggregate_stream_oracle` has ten variants of 1,000 examples each;
`test_topk_stream_oracle` has eight variants of 1,000 examples each. They execute
independent native SQLite SQL through `tests/oracle.py` after every random
INSERT/UPDATE/DELETE, including NULLs, duplicates, group moves, near cancellation,
hidden-group re-entry, exhaustion and checkpoint round trips. The native test
`test_live_stateful_aggregate_and_topk_streams` separately checks PostgreSQL and
SQL Server, including Decimal SUM thresholds and selected text collations.
Deterministic tests cover incomplete evidence, alias collisions, tampered/missing
checkpoints, cold rebuilds, store receipts and WAL rollback/commit. The curated
mutation campaign adds eight named phase 3 faults. Passing tests and native CI
execution are recorded in the phase PR; none of these are exhaustive claims.

Database ordering references: [PostgreSQL ORDER BY](https://www.postgresql.org/docs/current/queries-order.html)
and [SQL Server ORDER BY](https://learn.microsoft.com/en-us/sql/t-sql/queries/select-order-by-clause-transact-sql?view=sql-server-ver17).

### Reviewed cold-rebuild boundary

Cold DISTINCT and top-k rebuilds preserve source logical types before applying
exact-value admission. Floats and ambiguous mixed source types are refused rather
than converted into admitted Decimal or text values. Retained Boolean type evidence
supports typed row predicates on SQLite as well as DuckDB. A top-k rebuild clears
its old result before source fetching, so a failed preflight leaves it invalidated.
