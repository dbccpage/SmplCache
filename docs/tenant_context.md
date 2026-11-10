# Tenant context: explicit policy, isolated state

Phase 2 adds an application-supplied read-context boundary to the checked
single-table aggregate kernel. It is a library API, not an authenticated wire
proxy or an implementation of arbitrary database RLS. A context hash separates
entries; a policy predicate determines which rows contribute. Both are needed.

## Use a trusted policy and source identity

```python
from smplcache import ContextPartitionedCache, ReadContext, WriteEvent, parse_sql

# This binding is supplied by trusted policy configuration, not by the reader.
result = parse_sql(
    "SELECT count(*) FROM orders",
    context_bindings={"tenant_id": "app.tenant_id"},
)
assert result.is_supported and result.shape is not None
shape = result.shape
tenant7 = ReadContext(
    {"app.tenant_id": 7}, source_id="orders-db",
    schema_version="orders-v1", policy_version="tenant-policy-v1",
)
tenant8 = ReadContext(
    {"app.tenant_id": 8}, source_id="orders-db",
    schema_version="orders-v1", policy_version="tenant-policy-v1",
)
cache = ContextPartitionedCache(source_id="orders-db")
rows = [{"id": 1, "tenant_id": 7}, {"id": 2, "tenant_id": 8}]
cache.register(shape, tenant7, rows)
cache.register(shape, tenant8, rows)
cache.apply(
    WriteEvent("orders", new={"id": 3, "tenant_id": 7}, event_id="source-event-3"),
    source_id="orders-db",
)
assert cache.get(shape, tenant7) == {(): 2}
assert cache.get(shape, tenant8) == {(): 1}
# cache.get(shape) raises MissingReadContext.
```

The source must supply a consistent seed snapshot and a correctly ordered,
complete event stream beginning after that snapshot. The application resolves
unqualified table names to the intended source/schema and authenticates readers.
The default source/schema/policy labels are conveniences for one source in tests;
production integration must supply real identities and change policy/schema
versions when their meaning changes. A version hash does not monitor GRANT,
REVOKE, role membership, schema changes or JWT revocation. Those events must stop
affected reads until the trusted configuration and source snapshot are refreshed.

## Session expressions remain parameters until binding

`parse_sql` returns `ContextParam` nodes and `QueryShape.context_keys`. It never
captures the parser process's session. `bind_context(template, context)` returns
a separate immutable bound shape for the existing aggregate kernel. An unbound
shape cannot seed or certify events. Rebinding to a different context, or using
`dataclasses.replace` on a bound shape, is refused: bind the original template.

| SQL expression | Required context key | Admitted value |
| --- | --- | --- |
| PostgreSQL `current_setting('app.tenant_id')` | `app.tenant_id` | text or explicit NULL |
| PostgreSQL `current_setting('x', true)` | `x` | text or explicit NULL; an absent key still raises |
| PostgreSQL `current_user`, `current_role` | `role` | text or NULL |
| PostgreSQL `session_user` | `session_user` | text or NULL |
| `current_setting('request.jwt.claims')::json[b] ->> 'sub'` | `jwt.sub` | the trusted extracted text or NULL |
| `(current_setting('request.jwt.claims')::json[b] -> 'a') ->> 'b'` | `jwt.a.b` | the trusted extracted text or NULL |
| SQL Server `SESSION_CONTEXT(N'tenant')` | `session.tenant` | supported exact scalar or NULL |
| SQL Server `USER_NAME()` | `role` | database-user text or NULL |
| SQL Server `SUSER_SNAME()` | `login_role` | login text or NULL |

PostgreSQL documents `current_role` as equivalent to `current_user`; the session
user can differ. [PostgreSQL session information](https://www.postgresql.org/docs/current/functions-info.html).
SQL Server's database user and login are distinct, so the requested single `role`
alias would be unsafe for queries that use both.
[USER_NAME](https://learn.microsoft.com/en-us/sql/t-sql/functions/user-name-transact-sql?view=sql-server-ver17),
[SUSER_SNAME](https://learn.microsoft.com/en-us/sql/t-sql/functions/suser-sname-transact-sql?view=sql-server-ver17).

To avoid key collisions, PostgreSQL setting names `role`, `session_user`,
`login_role`, and names beginning `jwt.`, `session.` or `setting.` receive an
additional `setting.` prefix. Thus `current_setting('role')` uses `setting.role`,
while `current_setting('setting.role')` uses `setting.setting.role`. Ordinary
custom settings such as `app.tenant_id` retain their spelling. Names are
case-sensitive in this supplied-context API; the caller must provide the exact
key extracted from its admitted SQL.

Only bounded SMALLINT/INT/BIGINT context casts are admitted. They accept an exact
integer or signed ASCII decimal digits within the target range. Other casts,
nested casts, implicit coercions and float values are refused. A missing key is
different from a key explicitly holding SQL NULL. `current_setting(..., true)`
does not authorize an absent context or fallback to an unscoped entry.

JWT extraction is limited to identifier-shaped object keys and `->` object
traversal ending in `->>`. Array indexes, dotted literal keys, arbitrary JSON
expressions and intermediate text extraction are rejected. This avoids ambiguous
flattened keys and unproved conversions. Supplying `jwt.sub` does **not** verify
a JWT signature, issuer, audience, expiry or revocation. Authentication and
conversion of JSON scalars to the database's text/NULL representation belong to
the trusted caller. Unknown session functions remain rejected. SQL Server
CURRENT_USER/SYSTEM_USER spellings are conservatively rejected because sqlglot
normalizes them together with SUSER_SNAME despite their different identities.

## Maintenance and storage contract

For each fixed context `c`, let `p_c` be the query predicate after trusted context
binding, including any explicit policy conjunction. The existing aggregate
contribution vector is `(sum, non-NULL count, row count)`. For an update, each
partition adds `contribution(p_c, after) - contribution(p_c, before)`. A tenant
move therefore subtracts from the old partition and adds to the new one. This
reuses the row-local kernel and its SQL UNKNOWN behavior; it introduces no new
approximate arithmetic. Seeding and writes visit every registered context.
Routing costs O(number of active contexts), before predicate/group work; no
indexed-routing or scalability advantage is claimed.

`ContextPartitionedCache` currently admits SUM, COUNT, COUNT(*) and AVG with
their existing predicate/group/filter boundaries. Existing Decimal AVG rounding
limits still apply. Security-column changes keep the existing fail-closed rule.
Incomplete old context evidence produces `INVALIDATE/context_column_changed`.
An invalidated partition becomes a miss. The owner refuses registration after
event processing starts; adding or rebuilding partitions needs a coordinated
fresh snapshot, which this reference owner does not implement.

`cache_key(shape, context, group=None)` is the single identity helper. It hashes
the full template semantics, sorted typed context items, source/schema/policy
identities and an optional group address. Boolean, integer, text, Decimal and
NULL have distinct encodings. All supplied context items participate, including
extras. Decimal digit encoding is independent of the active Decimal precision.
Unscoped legacy shapes retain their old name keys. The reference owner stores a
partition's complete group map at `group=None`.

Both store adapters accept `get(shape, context)`. Missing or partial context
raises `MissingReadContext` without consulting the unscoped name. Raw strings in
the reserved `smplctx:` namespace are refused; internal operations use the typed
key returned by `cache_key`. Certificates carry `context_cache_key`, and applying
one to a different context or query is refused. The legacy unscoped registry
refuses scoped shapes. These are trusted Python API guards, not an authentication
sandbox: a caller that can access the backend directly can bypass library APIs.
SHA-256 identities are not encryption or anonymization of low-entropy identities.

Within one owner's lifetime, event IDs are required, repeated identical events
are idempotent, and conflicting event payloads stop reads. Each store's existing
atomic publication boundary covers one cache key and its receipt. Publication
across all context keys is **not** transaction-wide atomic. If any publication
fails, all subsequent reads through that owner are refused. Other direct backend
readers are not coordinated by this lock and must not be used as a concurrent
serving path.

A persistent context ownership marker prevents treating an evicted slot with
historical receipts as a fresh partition. Redis uses SETNX; deterministic memory
stores retain a claim. A restart refuses reuse even if the value was invalidated.
The marker is not a lease, fencing protocol, checkpoint or recovery manifest.
Do not delete it to resume an old stream. Coordinated snapshot/log alignment,
durable auxiliary state, cross-context publication, ownership transfer and
restart recovery remain explicit production obligations. Application integration
must forward/reread at the authoritative database when this boundary is reached.

## Evidence and competitive scope

`tests/test_tenant_context.py::test_context_partition_stream_oracle` has 13
parameterized context/policy variants, each configured for 1,000 randomized
INSERT/UPDATE/DELETE streams against independent parameterized SQLite SQL.
It checks tenant moves, NULLs, count/sum values and duplicate-event replay.
Deterministic tests cover identical bare SQL for tenant/JWT/session policies,
all missing-context paths, typed key collisions, identity separation, source and
policy versioning, incomplete evidence, receipt isolation, publication failures,
Redis protocol publication and refusal to reuse an evicted context after restart.

The native CI test `test_live_context_partitions_and_session_values` compares
PostgreSQL session/JWT expressions, actual restricted-role RLS reads, and SQL
Server session expressions. SQL Server's test uses an explicit predicate; it
does not establish arbitrary SQL Server security-policy introspection. SQLite
properties, parser tests, native selected cases and production authorization
coverage are different evidence. Optional catalog introspection is deferred.

As checked on 2026-11-10, PgCache documents automatic policy inlining for
supported RLS expressions, per-role/tenant entries, and forwarding JWT-claim
policies that extract JSON fields. SmplCache's supplied JWT scalar/policy path is
testable here, but it does not reproduce PgCache's wire protocol, privilege
checks, catalog monitoring or general SQL coverage. This is a bounded feature
comparison, not evidence that SmplCache is faster or more complete.
[PgCache compatibility](https://www.pgcache.com/docs/compatibility/).


## Review guard corrections

An unscoped QueryShape name cannot use the reserved `smplctx:` namespace. A
shape wrapper does not turn a raw scoped key into a context-authorized read;
use the original template and ReadContext, or its explicitly typed cache key.
These API checks remain separate from authentication at the trusted boundary.

Session/JWT compilation refuses unverified cast modifiers. This includes
JSON/JSONB parameters that a SQL parser may erase during normalization; source
tokens are checked before promoting an expression to a context parameter.
Quoted setting names containing similar text remain ordinary string values.
