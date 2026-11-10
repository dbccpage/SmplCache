# Window partitions and recursive rereads

This phase adds conservative invalidation, with no window or recursion REPAIR
claim. The database computes every loaded result. Admission and cache ownership
are separate from the ordinary aggregate kernel and its WAL/registry runtime.

`parse_window_sql` accepts single-table projection/filter queries with SUM,
COUNT/COUNT(*), MIN/MAX, ROW_NUMBER, RANK or DENSE_RANK windows. Every window must
use the same nonempty list of plain PARTITION BY columns, and those columns must
also be projected. Ranking requires ORDER BY columns; ROW_NUMBER additionally
requires a declared source-enforced unique key in that order. Plain column orders,
default frames and bounded ROWS syntax are admitted. Frames on ranking functions,
RANGE/GROUPS, window expressions, mixed partitions, joins, CTEs, outer ordering or
limits, session/context calls, DISTINCT and other functions are refused. PostgreSQL,
T-SQL and SQLite syntax have separate tests.

These restrictions follow partition-local dependence: a write can affect every
window result in its old and new partitions, including rows far away in order.
See [PostgreSQL window semantics](https://www.postgresql.org/docs/current/tutorial-window.html)
and [SQL Server OVER](https://learn.microsoft.com/en-us/sql/t-sql/queries/select-over-clause-transact-sql?view=sql-server-ver17).
No claim is made that a small top-k prefix contains enough state for general
ranking or frame repair. That optimization is deferred.

`WindowPartitionedCache` owns separate store entries. `apply` accepts committed,
ordered, gap-free row events and invalidates the old/new partitions with
`window_partition_changed`. Other registered partitions remain readable, with
PRESERVE receipts. Even a filtered-out row may conservatively invalidate its
partition. A missing/incomplete/unavailable partition image, unverified key type,
ambiguous relation, schema change, truncate or unknown operation invalidates all
registered partitions. Existing declared security-column changes also invalidate
all. No approximate arithmetic or predicate inference is involved.

Partition keys admit exact integers/finite Decimal and NULL. A declared
`text_columns` set selects bounded ASCII binary text columns instead of numeric
columns. The source must establish compatible types/collation; parsing cannot
infer these. Numeric equalities such as 7 and Decimal('7.00') share a key without
rounding. Text case is significant, and NUL/trailing-space/non-ASCII keys are
refused. RLS/context-scoped windows are not admitted by this owner.

```python
from smplcache import WindowPartitionedCache, WriteEvent, parse_window_sql

shape = parse_window_sql(
    "SELECT g, id, SUM(x) OVER (PARTITION BY g) FROM orders"
).shape
owner = WindowPartitionedCache(shape)
ticket = owner.begin_load((7,))
# Execute an aligned database snapshot of this query/partition here.
owner.finish_load(ticket, [(7, 1, 12), (7, 2, 12)])
assert owner.get((7,)) == [(7, 1, 12), (7, 2, 12)]
owner.apply(WriteEvent("orders", new={"id": 3, "g": 7, "x": 5}, event_id="e1"))
assert owner.get((7,)) is None
```

A load ticket is owned, single-use and tied to the current event epoch. Any new
event invalidates outstanding loads, so a late response cannot overwrite a newer
invalidation. The loader must still align its source snapshot to the CDC frontier:
the ticket does not prove database/log alignment. Results must contain only the
requested partition and exact supported scalar values. Empty results are cached
as empty lists, distinct from misses. Reads and writes use detached values.

The owner serializes local access, records idempotent event identities, and uses
the existing InMemory/Redis receipt APIs. A conflicting identity, missing identity
or publication failure stops all further reads through that owner. Multi-partition
publication is not atomic for consumers bypassing the owner. Every new owner has
a fresh namespace and starts cold; it never trusts old durable entries as recovered
state. Reclaiming those old entries, crash recovery, a distributed lease, automatic
database rereads and transactional WAL buffering remain outside this profile.
Only committed events may be sent to `apply`; do not pass this runtime into
`WalStreamProcessor` or `RegisteredShapesRegistry`.

`parse_recursive_sql` admits one read-only recursive CTE with an anchor SELECT,
UNION ALL, one self-reference in its recursive SELECT and one outer SELECT.
Its bounded AST rejects data-modifying CTEs, volatile/session functions, materialized
modifiers, nested scopes, non-integer literals and unsupported clauses. PostgreSQL
requires WITH RECURSIVE; T-SQL uses WITH. `RecursiveShape.certify(event)` always
returns INVALIDATE/`recursive_cte_reread`, even for an unrelated event. It neither
executes the SQL nor claims termination, convergence or incremental recursion.
The caller executes an authorized source reread with its own timeout/recursion
limits. See [PostgreSQL recursive WITH](https://www.postgresql.org/docs/current/queries-with.html)
and [SQL Server recursive CTEs](https://learn.microsoft.com/en-us/sql/t-sql/queries/recursive-common-table-expression-transact-sql?view=sql-server-ver17).

Evidence: `test_window_partition_stream_oracle` runs 9 variants × 1,000 generated
INSERT/UPDATE/DELETE streams against original SQLite SQL. It checks that every
retained partition still equals SQL and every affected partition is absent until
reread. This is preservation/invalidation evidence, not a new REPAIR claim.
Deterministic tests cover missing evidence, source scopes, NULLs, exact keys,
stale/foreign loads, identity conflicts, receipts, partial store failure and recursive
rereads. Native PostgreSQL/SQL Server cases and curated mutants are separate gates;
the phase PR records their execution results.
