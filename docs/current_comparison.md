# Current comparison and evidence boundaries

Documentation checked on 2026-11-10. Product documentation describes contracts;
it is not an independent performance measurement. No comparative benchmark of
these systems was run for the SQL coverage phase.

| Dimension | PgCache | Readyset | SmplCache in this repository |
| --- | --- | --- | --- |
| Deployment and SQL admission | PostgreSQL wire proxy with documented query and session restrictions. [Compatibility](https://www.pgcache.com/docs/compatibility/) | PostgreSQL/MySQL compatibility with separate query-support matrices for push-maintained and TTL caches. [Query support](https://readyset.io/docs/concepts/query-support) | Python diagnostic/maintenance library with explicit extraction APIs and bounded SQL profiles. [Executable coverage matrix](sql_coverage.md) |
| Maintenance | CDC-driven cached-result invalidation and row-cache behavior; follow the documented dependency and fallback rules. [Caching mechanism](https://www.pgcache.com/docs/how-caching-works/) | Deep caches use incremental dataflows and partial materialization; shallow caches store results with TTL/refresh policies. [Deep](https://readyset.io/docs/concepts/deep-caching), [shallow](https://readyset.io/docs/concepts/shallow-caching) | Evidence-based preserve/repair/invalidate decisions, operator-specific auxiliary state, and explicit reread boundaries. Windows and recursion do not claim in-place repair. [Contracts](sql_coverage.md) |
| Freshness and transactions | Eventual consistency; same-connection overlapping reads can be forwarded while writes await the settled watermark. Cache service is limited to READ COMMITTED; stronger transaction isolation is forwarded. [Consistency](https://www.pgcache.com/docs/how-caching-works/) | Deep caches are eventually consistent. Transaction forwarding/cache policies differ; the optional autocommit read-your-writes window is opportunistic and bounded. [Transaction policies](https://readyset.io/docs/concepts/read-your-writes) | Caller-owned source/snapshot alignment and serialized processing. A receipt or watermark does not implement a reader freshness protocol. [Release blockers](production_release_gates.md) |
| Tenant and session semantics | Bounded RLS-policy inlining and role/tenant cache separation; unsupported session dependencies fall back to origin. [Compatibility](https://www.pgcache.com/docs/compatibility/) | Shallow caching documents query/parameter keys and a PostgreSQL RLS policy-context exception. That is not a general per-user permission guarantee. [Shallow-cache scope](https://readyset.io/docs/concepts/shallow-caching) | Explicit immutable context and trusted policy binding; no authentication, automatic RLS discovery or durable privilege-revocation service. [Context contract](tenant_context.md) |
| Limits to include in an evaluation | Documented trigger/cascade visibility caveats, COPY restrictions and single-node/restart behavior. [Compatibility](https://www.pgcache.com/docs/compatibility/) | Test the selected deep/shallow mode and exact supported query shape; TTL refresh and push maintenance have different costs and freshness. [Query matrix](https://readyset.io/docs/concepts/query-support) | Decimal/collation profiles, complete row evidence, state exhaustion, rebuild custody, single-owner publication and unimplemented production gates. [Coverage](sql_coverage.md), [gates](production_release_gates.md) |

The useful comparison is a workload with the same correctness, freshness and
authorization requirements. A feature name, a bounded oracle campaign or a
seeded demonstration cannot establish lower latency, lower memory consumption
or broader production compatibility. PgCache and Readyset provide mechanisms
that the earlier generic “heuristic cache” comparison did not distinguish.

For SmplCache, the JSON registry names executable properties, configured budgets,
native checks and SQL examples. `python scripts/check_sql_coverage.py` verifies
those references and admission examples; full pytest/CI runs supply separate
execution evidence for a particular commit. Historical counts remain in
[the matrix history](sql_coverage.md) and phase PRs. They are not results for
future revisions or comparisons with another product.

Use the [benchmark protocol and production gates](production_release_gates.md)
before making competitive or deployment claims. Earlier comparison/roadmap
documents are retained as historical proposals; their broad market or performance
language is not the current support contract.
