# PostgreSQL 16 / Redis 7 production protocol

This is the first release profile requested for SmplCache. Its implementation is
in `smplcache.production`, `smplcache.production_runtime`, and
`smplcache.production_postgres`. Release evidence must come from the **same
commit** as the deployed package. The native gate is
`pytest tests/production_native.py` with `REQUIRE_PRODUCTION_NATIVE=1`.
A run killed before its teardown leaves its test stack (an `smplp_*` slot,
schema, control row and mirror head). With `SMPL_TEST_SWEEP_ABANDONED=1` the
first stack of a test process drops such stacks of its database, but only
those no session still holds: each live stack keeps a session advisory lock
on its own key until its teardown is over. Stacks of a checkout without that
lock hold none and are swept. The default is no sweep.
Until that gate and the full compatibility/mutation/browser suite pass, this
document is an implementation contract, not a production certification.

## Authority and publication

PostgreSQL holds one durable control row per namespace. A row lock serializes
lease acquisition, fence allocation, revocation, and generation publication.
Control writes run under a replication origin so the source slot can filter
them out. PostgreSQL 16 allows only one active session per origin and keeps one
replication-origin state entry for every origin that has been used, until it is
dropped. SmplCache therefore uses a fixed pool of `CONTROL_ORIGIN_POOL` (4)
origins per database, named `smplcache_control_v1_<dboid>_p<0..3>`; a namespace
always uses the pool origin chosen by its SHA-256 hash, and a session advisory
lock keyed on that origin serializes only the namespaces that share it. An
authority that starts reads what exists without a lock and creates only what
is missing: the control table under a separate database-wide init lock, and a
missing pool origin under that origin's own lock, one lock at a time. A start
on a database that has both therefore takes no shared lock, and a pool lock
held for long (a writer hung mid-write) delays only writes on that pool
origin. A start that cannot get the one lock it needs within five seconds
refuses with `control_init_lock_timeout` or `control_origin_lock_timeout`.
A control write recreates its own origin first if it was dropped, so no
control write ever runs without one. The source filters by number, not by
name: a bootstrap records in the control document, for each of those four
origins and for the per-database origin `smplcache_control_v1_<dboid>` of
older releases if it exists, the numeric identifier (`origin_ids`) and the
`xmin` of its `pg_replication_origin` catalog row (`origin_xmins`), and every
peek filters exactly those identifiers. A peek refuses with
`control_origin_replaced`, before decoding and again after, unless the
control origins that exist are exactly those names with exactly those
identifiers and rows; so does a bootstrap whose origins changed while it
took its snapshot, and a binding that no longer matches. That blocks the
namespace until a new snapshot binds again. A dropped origin may be
recreated under another identifier, and its old one may be reused by an
unrelated origin (a subscription, say): filtering by the current name would
decode undecoded control writes under the old identifier as source
transactions, and filtering the old identifier could drop real source
changes. PostgreSQL gives a new origin the lowest free identifier, so a
drop and a recreate usually keep the number: only the row tells the two
incarnations apart. PostgreSQL inserts that row at creation and deletes it
at drop, never updating it (an origin's progress lives in shared memory
and WAL), so its `xmin` is the creating transaction: a recreate always has
another one (unless exactly a multiple of 2^32 transactions lie between),
`VACUUM (FREEZE)` leaves it unchanged (freezing sets a flag, not the
value), and the catalog is readable by every role, the worker's and the
readers'. The source never recreates origins. So do not drop control
origins while workers run. A namespace that an older release bootstrapped
has no binding; this release binds it once, at its first poll (its slot can
carry only the older per-database origin, whose identifier is unchanged).
A document of the previous release of this protocol has identifiers but no
rows. Only a lease acquisition of this release binds them: if every bound
identifier still matches, it records the rows as they are then; if any does
not, it blocks the namespace with `control_origin_replaced` in the same write
(recovery: bootstrap it again), and a later matching look never binds it.
A poll never binds rows, and a peek of a document with identifiers but no rows
refuses with `control_origin_replaced`. Rows once bound are never rebound;
only a bootstrap rebinds. The binding at acquisition is trust on first use,
with the same standing as the identifier binding itself: an origin dropped
and recreated under its old identifier before the upgrade cannot be told
apart in the catalog, so check that no control origin was dropped since the
namespace's bootstrap before upgrading, or bootstrap it again.
The previous release refuses any document carrying `origin_xmins`, even
`null` (`invalid_authority_schema`, so its readers fail closed). This release
writes the key when it creates a namespace, at a bootstrap, at the first poll
of a namespace with no identifiers, and when an acquisition binds rows; a
namespace it has only read (or revoked) stays readable by the previous release.
The cost is at most four state entries
per database (five where the older origin was used) however many namespaces
exist, and creating or deleting a namespace never creates or releases an
origin. In PostgreSQL 16, `max_replication_slots` sizes two separate
cluster-wide arrays, the replication slots and the origin states (there is no
separate setting for origins), so it must be at least the number of slots and
at least the number of origins in use across the cluster: five per database
that uses SmplCache, plus those of any subscriptions. The locks use the
single-`bigint` advisory form with keys
`SHA-256("smplcache.control.v1.origin-lock:<index>")[:8]` and
`SHA-256("smplcache.control.v1.init-lock")[:8]`; other advisory locks in the
database must use a different hash domain or the two-`int4` form.

Upgrade from a release with the single per-database origin: a worker of the
older release filters only that origin, so it would decode control writes
that newer processes make under the pool origins as empty transactions and
publish a spurious generation for each. A control document of this release
carries the marker `control_origins: "pool-v1"`. Every lease acquisition of
this release first looks for other namespaces of the database whose lease is
live and whose document lacks the marker, and while one exists it refuses
with `control_origin_cutover_incomplete` (the worker treats it as transient)
instead of writing under a pool origin; `check` lists those namespaces as
`control_origin_cutover_blockers`. The fence is checked at lease
acquisition, so an older worker started after a newer worker took its lease
is not seen by that worker: stop every older worker and control writer of a
database before starting the new release on it, and do not start older
releases on it afterwards. A document of this release is refused by older
releases (`invalid_authority_schema`), so a namespace cannot be rolled back
in place. A single start of an older release on the database afterwards (a
reader, a worker or a CLI `check`) creates the older per-database origin
again; it is not in the binding of any namespace bootstrapped without it,
so from then on every worker of this release on that database refuses with
`control_origin_replaced` and blocks. To recover, stop every process of the
older release on the database and bootstrap each blocked namespace again
(its new snapshot binds the origins that exist, the older one included).
The fence reads every control document of the database at each lease
acquisition (591 ms measured at 20,000 namespaces); acquisitions happen at
worker start and after a lost lease, not per poll, so that cost stands.
Control locks/statements
time out after five seconds; timeouts force origin fallback or worker recovery.
The fixed control table lives in `public`, independent of the role's search path.
The source and control row reside on the **same PostgreSQL primary**. The source
system identifier, timeline and database OID are checked, including on readers.
`fsync` and synchronous commit are required. A promoted primary, restored foreign
database, changed binary, schema, security contract or query catalog requires a
new identity and aligned snapshot. This release does not provide transparent
PostgreSQL promotion or repair an asynchronously lost PostgreSQL commit.

Every generation contains all registered outputs (including explicit invalid
outputs), runtime and auxiliary snapshots, decision receipts, source commit LSN,
query/context identities, policy epoch, fence and a content digest. All are
committed in one PostgreSQL transaction. Runtime reconstruction and event
application occur on private objects. A stale owner or stale expected generation
cannot publish. There is no compensation/rollback claim after an uncertain SQL
commit: recovery reads and validates the committed generation.

Redis stores one bounded, expiring copy of that whole generation under
`smplgen:{namespace-digest}:current`. A single SET is atomic on both standalone
Redis and Redis Cluster. Every read compares the entire decoded copy with the
authoritative generation. Delayed SETs, eviction, corruption, restart, replica
rollback and slot movement can cause an origin fallback; they cannot authorize
an older generation. Redis is neither a lease allocator nor the source-ack
authority. Cache loss is recoverable from the PostgreSQL record.

Source acknowledgement occurs only after the complete generation is durably
committed and its Redis copy is confirmed. Lost acknowledgements are retried
from durable state. Replayed transaction receipts never republish an old value.
The bounded receipt window detects conflicting retained transaction identities;
older source positions cannot be applied as new work.

## Snapshot, source and SQL scope

`PostgresSource.snapshot()` creates a new persistent wal2json slot using the
replication protocol's exported snapshot. The SQL reconstruction imports that
snapshot while the exporter remains open. The exact consistent-point LSN is
published with its state, then native transactions after that point are applied.
Existing slots are never silently dropped or reseeded. The one exception is a
slot that the failing bootstrap attempt itself created: it is dropped once the
control row, read under its row lock so that a COMMIT still completing on the
server is waited for, proves that this bootstrap's identity has no generation
at or past the slot's creation LSN, so an aborted bootstrap cannot pin WAL.
That read (`Authority.settled()`) changes no data but is not free of WAL: the
row lock assigns a transaction id outside any control origin, which
PostgreSQL 16 decoding does not emit. The drop is one statement that also
requires the slot to be inactive and its `confirmed_flush_lsn` to equal the
consistent point this attempt's creation returned, so a slot that was
dropped and recreated under the same name, or advanced, in the meantime is
kept (`slot_replaced`). A `CREATE_REPLICATION_SLOT` that fails with a
connection error is ownership-unknown even if the slot exists afterwards
(another creator may have made it, and the lost reply may have been the
duplicate-object error), so that slot is kept (`slot_creation_unknown`), as
is a created slot whose reply was not read (`slot_incarnation_unknown`).
The incarnation check cannot see a slot copied away and back under its own
name with `pg_copy_logical_replication_slot`: the copy keeps
`confirmed_flush_lsn`, and PostgreSQL 16 has no slot creation identifier,
so such a copy can be taken for the attempt's own slot and dropped. Do not
copy or recreate a slot while a bootstrap of it may still be cleaning up.
A bootstrap that finds a slot of its name already there, holding the slot
lock described next and before it creates one, refuses with `bootstrap_slot_exists` and
leaves that slot alone: it is not known to be this bootstrap's, so only the
operator may drop it.
Every bootstrap of a slot holds a session advisory lock on its name, key
`SHA-256("smplcache.bootstrap.v1.slot-lock:<slot>")[:8]`, from before it looks
for the slot until its cleanup is over, so two bootstraps of one slot never
interleave; one that cannot get it within five seconds refuses with
`bootstrap_slot_lock_timeout`. Advisory locks are per database, so two
databases must not bootstrap slots of the same name. If the outcome cannot be
established, the drop fails, or the caller named no authority, the slot is
kept and a `bootstrap_slot_leaked` warning names it for the operator, with
one of these reasons; each slot it names pins WAL until it is dropped:

- `slot_creation_unknown`, `slot_incarnation_unknown`, `slot_replaced` (and
  the refusal `bootstrap_slot_exists`): confirm in `pg_stat_replication` and
  your deployment that no other consumer uses the slot, then drop it with
  `pg_drop_replication_slot` and bootstrap again.
- `bootstrap_outcome_unknown`: read the namespace's control document; drop the
  slot only if the document has no generation of this bootstrap's identity
  (whose stream is the slot), otherwise keep it: that generation reads from
  it.
- `drop_failed`, `slot_still_active`: find the session using the slot
  (`active_pid` in `pg_replication_slots`), stop it, then drop the slot.
- `no_authority`: the caller bootstrapped without an authority, so nothing
  could prove ownership; drop the slot once that caller is known to be gone.

One case drops the slot of a generation that may be durable: when the
control row and the live source disagree on the source incarnation (the
timeline changes at the first checkpoint after a promotion, which can fall
inside a bootstrap). That generation is refused by every read and write with
`source_failover_requires_new_snapshot` and only a new bootstrap, which needs
the slot name free, recovers. Reads and head
attestation refuse with `source_slot_lag_exceeded` while the worker has left
more than `max_slot_lag_bytes` of WAL unconfirmed (optional configuration
field, 1 GiB by default, measured from the slot's `confirmed_flush_lsn`); the
worker keeps draining and the refusal clears by itself. WAL that the slot
merely retains behind `restart_lsn` (for example under a long-running
transaction while the worker is caught up) never refuses a read;
`PostgresSource.slot_lag()` reports both figures for monitoring. Slot loss,
retention loss,
an upstream acknowledgement ahead of durable state, incompatible identity or
schema change gates reads and requires operator recovery.

The adapter consumes complete wal2json format-1 transaction objects. It does not
invent row effects for missing WAL. A dedicated replication origin excludes
SmplCache control transactions from its own feed, preventing a publication
feedback loop. Only the control connection may use that origin.

The source database must use UTF-8; other encodings can change binary text order
relative to Python strings and require origin. Admitted source tables are
persistent ordinary tables with nondeferrable primary keys,
`REPLICA IDENTITY FULL`, no inheritance, RLS or generated columns, and the checked integer,
finite NUMERIC, Boolean, or binary-collated text/varchar types. Text columns
use the built-in `pg_catalog."C"`/`"POSIX"` collation identities, not an arbitrary
collation with the same name. PostgreSQL `AVG` stays at origin because its NUMERIC
division/rounding contract is not reproduced by ambient Python Decimal division.
This restriction also applies to join averages.

PostgreSQL `numeric` admits `NaN` and `Infinity`, which exact Decimal arithmetic
does not model, and wal2json prints them as `null`, indistinguishable from SQL
`NULL`. Live table state is never consulted to tell them apart (it has moved on
from the commit being applied); the schema decides what a WAL `null` means, in
the old or the new row image, for every numeric column a binding reads (its
select list, aggregate argument, `WHERE`/`FILTER`/membership predicates, group
and order keys, join keys and row keys; a null in a column it never reads
cannot change its value and is ignored for it):

- `NOT NULL` column: it can only be a non-finite value. The bindings reading
  that column become invalid (`source_numeric_nonfinite`).
- Nullable column with a validated constraint of exactly one of the forms
  below: it is SQL `NULL` and is applied exactly.
- Any other nullable column: it could be either. Bootstrap is unaffected (the
  snapshot distinguishes `NaN` from `NULL`), and the bindings are served while
  every change is finite; the first WAL `null` in that column makes the
  bindings reading it invalid (`source_numeric_null_ambiguous`).

```sql
CHECK (col > '-Infinity' AND col < 'Infinity')
CHECK (col < 'Infinity' AND col > '-Infinity')
CHECK (col IS NULL OR (col <> 'NaN' AND col NOT IN ('Infinity','-Infinity')))
```

A non-finite value found by the snapshot invalidates the bindings reading that
column the same way. In every case other bindings and the namespace are
unaffected. A table that stores `NULL` in a numeric column should therefore
carry one of the constraints, or declare the column `NOT NULL`.

A constraint is trusted only if it held without a break from the snapshot to
the last commit applied. Constraints are part of the schema fingerprint by
oid and validation state, so dropping a constraint and re-adding the same text
is a different schema for good (`source_schema_changed`), even when the
re-add commits before the worker reads the WAL written while it was gone. The
fingerprint is checked before every peek and again after its rows are read,
once every decoded transaction is visible to new snapshots (a commit can be
decoded before it is visible, for example while it waits for a synchronous
standby; such a peek refuses transiently with `source_commit_not_visible`,
publishing and acknowledging nothing). **Upgrade note:** adding each
constraint's oid and validation state changes every existing schema
fingerprint, so a namespace bootstrapped by an earlier version is refused
after the upgrade. Started through the CLI (`run`), which builds a new
identity from the live schema, it refuses with
`identity_mismatch_requires_new_namespace`; a library `PostgresWorker` built
with the stored identity refuses with `source_schema_changed`. Recovery is
the same either way: bootstrap a new namespace and slot (see the recovery procedure below). `check` does not compare its
identity with the one stored in the namespace, so it can pass for a namespace
that `run` then refuses.

wal2json leaves a SQL `NULL` column out of the `REPLICA IDENTITY FULL` old
image. An `UPDATE` or `DELETE` of a row holding `NULL` in a column a binding
reads therefore arrives with an incomplete old image, and the runtime refuses
that binding (`context_column_changed`, `missing_evidence_old` or
`schema_evolution`), with or without a finite constraint. Only `NOT NULL`
avoids this.

`check` prints, per relation, the numeric columns that are `NOT NULL`,
proven finite by a constraint, or ambiguous (`numeric_columns`), and
`warnings`: one per binding for each ambiguous column it reads (rule
`source_numeric_null_ambiguous`) and one for each relation with nullable
columns (rule `old_image_null`). `bootstrap` prints its receipt and the same
`warnings`, not `numeric_columns`. The generation that refuses a binding carries the
receipt `{key, kind: "unsupported", reason, relation, column, offset}`, where
`offset` is the commit offset (the same integer LSN as the history entries'
`offset`) of the transaction that refused it: the generation's own offset
with `"max_coalesce": 1`, and the refusing transaction's within a coalesced
generation, so that coalescing never changes a refused output. The receipt
thus has its own source clock: `audit.manifest_receipts` keeps it, and an
export with `--since lsn:...` selects it by that offset. A refused output
keeps its cause (`reason`, `offset`, and the `relation` and `column` for a
numeric refusal) in every later generation until a new snapshot replaces it.
Commit receipts and history entries keep exactly the audited commit fields
(`generation`, `offset`, `transaction_id`, `payload_hash`, `digest`);
`incident()` counts the current refused outputs under `refused_outputs` as
`[reason, relation, column, offset, outputs]`, and `Reader`/`BoundedReader`
return the cause as `ReadResult.detail` with `output_invalidated`. A refused binding is recovered
by a new snapshot: see the recovery procedure below. Relation names
must be explicitly schema-qualified, lowercase, with each part at most 63
bytes (PostgreSQL's identifier limit; a longer part is refused with
`schema_qualified_relations_required` before any query). The existing SQL/operator refusal
boundaries still apply. Context parameters are bound before any cache seed.

| Native effect | Profile behavior and gate |
| --- | --- |
| INSERT / UPDATE / DELETE | Native committed row effects; independent source SQL comparison |
| UPSERT / MERGE | Observe resulting native row effects, including mixed insert/update transactions |
| COPY / bulk / large transactions | Observe complete native transaction within configured event/state limits; refuse without ack when limits are exceeded |
| Multi-statement transactions / savepoints / rollback | Publish committed effects together; aborted effects never enter the slot output |
| Triggers / cascades | Observe physical changes to managed relations, including writes caused by an unregistered relation |
| TRUNCATE | Format-1 has no sufficient row effects. Changed relation storage identity gates readers and requires reseeding |
| Partitions, inheritance, RLS, generated columns, unsupported types | Origin required; registration/preflight refuses them |
| Schema / replica-identity changes | Catalog identity changes gate reads before reuse; new aligned reconstruction required |

## Reader and authentication contract

`Reader.read()` returns a `ReadResult`. A miss/refusal **must execute origin SQL
under origin authentication**, or return an unavailable response. Never return a
previous cache value as a fallback. Repeatable-read/serializable requests always
use origin. The cache read linearizes at its authoritative generation read; an
in-flight read may precede a concurrent publication or revocation.

The trusted application login boundary issues a short-lived HMAC read grant using
`TokenAuthority`. Keys must contain at least 32 bytes of secret entropy, remain on
trusted servers, and be rotated with the policy epoch. No unauthenticated token
issuance endpoint is provided. Grants bind audience, complete source identity,
subject, context digest, revocation epoch, expiry and minimum source offset.
Tokens are not arbitrary JWTs or caller-supplied `ReadContext` objects.

`PostgresSource.authorizer()` additionally checks the current native SELECT
privileges, source/slot health and catalog on **every read**. Privileges are
checked on the relations of the catalog bindings that carry the grant's context;
a context no binding carries is denied. The catalog passed to `authorizer()` or
`attestation()` must be the one the identity was built from, or construction is
refused with `authorization_catalog_mismatch`. The reader passes the authorizer
the one authority view it is certifying against, as a required third argument.
`Reader` reads the authorizer's signature once, at construction: a callable
with three or more *required* positional parameters is called with
`(subject, context, view)`; anything else (two parameters, an optional third
parameter, a bare `*args`, no readable signature) is called with
`(subject, context)`. A wrapper that drops the view of an authorizer that
requires it makes every read refuse with `authorizer_protocol_mismatch`, not
`backend_unavailable`. The protocol is synchronous and only the value `True`
allows a read: `False` is `authorization_denied`, and any other result
(`"False"`, `1`, `None`, a coroutine or any other object) is
`authorizer_protocol_mismatch`. An `async def` authorizer, or one whose
`functools.wraps`/`partial` chain or `__call__` is a coroutine function, is
refused when the `Reader` is constructed.
An active slot refuses the read unless its backend is the one the live lease
recorded. Each time the worker opens its persistent source session it claims
it: it draws a random nonce, takes the exclusive session advisory lock
`pg_try_advisory_lock(OWNER_LOCK_CLASS, hash(slot, nonce))`, and writes the
session's backend (`pg_backend_pid()`, `backend_start` in microseconds, role
oid) and the nonce into the authority document under its lease. This is one
control write per source session, never one per read; a reconnect is a new
backend and is claimed and recorded again, and a new lease starts with no
recorded backend. The reader requires, in the same statement that reads the
slot, that the slot's `active_pid` is the recorded pid, that its role and
`backend_start` are the recorded ones, and that it holds the lock of the
recorded nonce. The two-`int4` form (`objsubid = 2`) cannot collide with the
`bigint` control locks. Session names in `pg_stat_activity` are not trusted.

The lock key by itself is not a secret and not a proof: it is visible in
`pg_locks` while held, and once the owner's session is gone (a crash, an OOM
kill, a dropped connection) any role can take it while the lease is still
live. Such a backend is not the recorded one, so it is refused as
`source_slot_competing_consumer`; the start time also rules out a later
backend reusing the recorded pid. PostgreSQL hides `backend_start` of other
roles' sessions from a role without `pg_read_all_stats`, so a reader role
that cannot see it refuses the owner's backend with
`source_owner_backend_unverifiable`; grant the reader's role
`pg_read_all_stats` (or `pg_monitor`). Measured natively, strict reads by a
reader role without it while the worker polls continuously: 1 of 126 reads
(0.8%) refused as unverifiable when idle, 7 of 58 (12%) under 50 writes/s;
with the grant, and for a superuser, none. PostgreSQL also shows
`backend_start` to the worker's own role and to roles that inherit it, so a
reader running as the worker's role needs no grant. `production_cli check`
reports `dsn_role_sees_all_backend_start` (`true`, `false` or `unknown`) for
the role of the DSN `check` runs with, which is the worker's, not a separate
reader role: `true` means superuser or `pg_read_all_stats`; `false` means
neither, and a reader of that role may still see the worker's sessions if it
is the worker's role or inherits it. To check a reader role, run `check` with
the reader's DSN. `PostgresSource.authorizer()` logs one WARNING at setup,
never per read, when its role is neither a superuser nor has
`pg_read_all_stats`, saying that the start time may be hidden from it. Because every claim uses a fresh nonce,
squatting an earlier claim's key cannot stop a reconnect. A worker that loses
three draws in a row stops with `source_owner_lock_unavailable`; treat a
repeated `source_owner_lock_unavailable` as a security event. The authorizer's
role-to-context grant map is trusted server configuration. Native privilege revocation, an
explicit durable policy revocation, foreign context, or expired grant prevents a
cache hit. A read-your-writes offset beyond the published source offset causes an
origin read. Without a minimum offset, reads use the declared bounded-lag
READ COMMITTED contract, not a promise of the latest source commit.

A strict read that loses a race with the worker is retried once, as a complete
independent check, only on evidence of movement: Redis already holds a later
generation (`mirror_superseded`), or a slot-health refusal
(`source_offset_gap`, `source_slot_competing_consumer`) coincides with a later
authority generation or offset. Eviction (`mirror_miss`), a corrupt or foreign
copy, and slot-health refusals without movement are returned as refusals.
`Reader(..., retry_races=False)` disables the retry.

### Opt-in bounded mode: signed heads (`smplcache.production_heads`)

The strict `Reader` above remains the default. `BoundedReader` is an explicit,
separately configured alternative that never contacts PostgreSQL on a read.

The strict `Reader` is correct but **performance-unqualified**: under write load
it has been measured far slower than origin SQL. See
[Strict-read performance](production_release_gates.md#strict-read-performance-unqualified)
for the evidence and the qualification target.

After each durable generation (and on each idle heartbeat), `SignedMirror`
writes every output record to Redis and then a head signed with a worker-only
Ed25519 key. The head binds namespace, identity, generation, source offset,
policy epoch, freshness, a SHA-256 digest per output, and the subjects whose
current native privileges the worker attested through
`PostgresSource.attestation()`. Attestation uses `has_table_privilege` and
`has_schema_privilege`, which resolve inherited role membership. It also runs
the source identity, catalog and slot-health checks. It runs at most once per
`attest_ttl_ms // 3`. Reader hosts hold only the public key. A failed
attestation, a blocked authority or a superseded manifest withdraws the head
(`last_withdrawal` names the reason); durable publication and acknowledgement
are unaffected.

`BoundedReader.read()` returns a hit only if the head signature, expiry,
attestation expiry, freshness, identity, token (against the head's policy
epoch), attested subject and context, read-your-writes offset, record
generation and record digest all check. Every other outcome is a named miss
that must execute origin SQL.

Signing is fenced: `SignedMirror` is bound to the worker's `Lease` and refuses
to sign unless that lease is the authority's current, unexpired owner. This is
an enforcement point in the worker code, not a cryptographic one: a process
that retains the private key outside this code can still sign, so the key must
be held only by the worker and rotated when a worker is retired. The signed
manifest must be byte-identical (canonical typed encoding) to the authority's
current generation; Python equality, which treats `Decimal(1)` and `True` as
equal, is not used. Every deadline in a head (expiry, freshness observation,
attestation time) is anchored to a local timestamp sampled *before* the
authoritative read, so a delay or a revocation during signing can only shorten
how long the head is honored.

Monotonic reads hold per `BoundedReader` instance: once it has served
generation G, it refuses any head below G (`generation_regressed`), including
a replayed, still-signed older head. Different reader processes or hosts do
not share that floor, so a newly started reader can be served a replayed older
head until that head expires.

Token custody is unchanged from the strict path and is a stated limitation:
`TokenAuthority` uses one symmetric HMAC key to both issue and verify grants,
so every reader host that verifies grants can also mint them. Reader hosts
must therefore be trusted token issuers. Asymmetric grants (issuer signs,
readers only verify) are open follow-up work.

Bound, stated as an invariant: no bounded read is authorized more than
`head_ttl_ms + attest_ttl_ms` after a privilege revocation commits, and no hit
is served more than `head_ttl_ms` after the worker stops signing, plus clock
skew between worker and reader hosts. A party able to write Redis can replay a
previously signed, unexpired head and its records within the same bound. A
durable `Authority.revoke()` is likewise honored within `head_ttl_ms`, not
immediately. Applications that need immediate revocation must use the strict
`Reader`. The worker CLI does not yet configure bounded mode.

## Limits and operations

Install the optional drivers with `pip install '.[production]'`. Start from
`examples/production.postgres.json`, replacing its source tables, SQL, tenant
bindings, namespace, slot and policy version. Supply the PostgreSQL DSN and Redis
URL through the named environment variables (or a secret manager), not committed
configuration. The source must already have logical WAL, wal2json installed,
adequate WAL retention and the admitted table schema/replica identity.

```sh
python -m smplcache.production_cli check --config /etc/smplcache.json
python -m smplcache.production_cli bootstrap --config /etc/smplcache.json
python -m smplcache.production_cli run --config /etc/smplcache.json
python -m smplcache.production_cli incident --config /etc/smplcache.json
```

`check` inspects identity and initializes the control table/origin; it is not a
read-only database command. Every command first runs the schema preflight on the
bound catalog: a binding is kept in its plain shape unless only its `postgres_c`
text-profile shape passes, and when neither passes the command refuses with the
plain shape's reason (for example `query_source_type_or_column_mismatch` for
`GROUP BY` on a boolean) and prints no identity. It also reports the numeric classification and
warnings described above. Bootstrap runs with a fresh slot: it creates the
configured slot and refuses (`origin_required`) if it already exists. `run` restores
that namespace and consumes new commits. Run exactly one active worker per
namespace; competing owners are refused. The CLI admits the existing single-table
aggregate extractor profile; the Python `RuntimeCatalog` also accepts admitted
extremum, top-k, join and set-operation registrations with their explicit evidence
contracts. Neither interface admits arbitrary SQL.

Build `Dockerfile.production` for a non-root worker. In the deployment manifest,
set an OS memory limit (CI uses 512 MiB), CPU limit, restart policy, read-only
configuration volume and secret environment injection. PostgreSQL control
connections require replication-origin/slot and catalog permissions in addition
to SELECT and control-table writes. Keep this worker credential private. Reader
subjects are separately checked against native SELECT and schema USAGE privileges;
never give clients the worker credential or the token signing key. Keep worker
and reader packages at the same binary fingerprint.

Applications construct `Reader(authority, identity, tokens, mirror,
source.authorizer(identity, trusted_role_context_grants, authority, catalog))`.
Only the trusted authenticated login boundary calls `tokens.issue(...)` with the validated
subject, registered context digest, current policy epoch and required minimum
LSN. On `reader.read(key, grant).hit == False`, execute the original parameterized
query under that user's origin authorization. The worker does not expose an
HTTP authentication service or automatically proxy origin queries.

The default limits are 8 MiB encoded control state, 100,000 wire nodes, depth 40,
128 outputs, 10,000 incoming row events and 128 retained transaction receipts.
The exact typed codec rejects unsupported/nonfinite values, duplicate keys and
corrupt digests. Decimal values, including aggregate outputs and auxiliary sums,
must fit PostgreSQL NUMERIC's 131,072 integer digits and 16,383 fractional digits;
an overflow refuses publication without acknowledging its transaction. Query
literals and bound context constants receive the same checks at registration,
before empty-source results or fingerprints can hide an out-of-range constant.
Limits include outputs **and** auxiliary/snapshot/receipt state.

Publication mode is the optional `max_coalesce` configuration field (1–1024,
default 64). With `"max_coalesce": 1` publication is strict: one generation,
one signed head and one slot acknowledgement per committed transaction, so a
reader can observe every committed state. With a larger value the worker folds
up to that many already-committed transactions into one generation per poll.
The final state is the same as publishing them one by one, but intermediate
states are never published, so readers skip them. A coalesced peek decodes
only commits whose commit record starts within `max_bytes` of WAL past the
durable offset (PostgreSQL's `upto_lsn` stops after the first record that
reaches that point, so a commit record crossing it is included, and the
published offset, which is the end of that record, can pass the window by
less than one commit record), and each empty transaction still counts as one
event. If a coalesced generation would exceed the limits,
the worker publishes the longest prefix that fits and acknowledges only that
prefix.
Redis retains one generation per namespace, with an expiry; configure a bounded
Redis `maxmemory` and a bounded number of namespaces. Run workers with an OS or
container memory limit; a worker death is a recovery event, never permission to
serve unchecked state. The native CI cluster uses 64 MiB per node.

A worker renews its lease only while its run loop progresses. A verified empty
native peek refreshes the caught-up heartbeat using the observation start time;
publishing old transactions from a backlog never refreshes it. Expired ownership, lag beyond
`max_lag_ms`, backpressure, schema drift and unknown source effects force origin.
Large transactions are refused before transfer/decoding when their encoded WAL
payload exceeds the byte limit. Disk-full/commit failures produce no ack.

Each native peek is bounded by a captured flushed WAL frontier. After an empty
peek, an idle generation can durably advance unchanged outputs and snapshots to
that verified frontier before source acknowledgement. This prevents filtered
control traffic from pinning a slot forever; transactions still open at the
frontier remain eligible when they later commit. Idle publication/heartbeats are
batched (at most five seconds apart by default), and the run loop renews the lease
to `lease_ttl_ms` (`PostgresWorker` argument, default 30 seconds) every third of
it, avoiding a publication loop on the worker's own control writes. Bootstrap
renews the lease between fetched snapshot rows and between binding builds
only. It is not renewed during one server fetch, one binding build, while
`CREATE_REPLICATION_SLOT` waits for open write transactions, or while the final
generation is encoded and published; one such operation that outlasts the
remaining lease is not protected. Safety does not depend on renewal: the next
renewal or the publish is then refused by name (`stale_or_expired_owner`),
nothing is published or acknowledged, and the slot goes through the same
failed-bootstrap cleanup as any other refusal (claim lock, settled authority
read, incarnation-checked drop).

The snapshot is fetched 2,000 rows per round trip, and the server keeps a
running byte count and stops returning rows once it passes what the snapshot
may still accept (`snapshot_bytes_limit`). The count is a proven lower bound of
the exact per-row accounting, so it never refuses a snapshot that accounting
accepts. Envelope: one relation's fetches bring at most the remaining
`max_bytes` budget of row payload to the client, plus, for each numeric value
of magnitude below 1e-6 among them, its text beyond 28 bytes (the exact
encoding prints such a value in exponent form, which can be shorter than
PostgreSQL's positional text); each row is at most `max_bytes`.

`Authority.incident()` emits bounded identity hashes, counters, status, reason,
lag, lease state and encoded size without source rows, user claims or credentials.
Every control read validates the whole stored document: the complete identity
(its fields, their types and lengths, and the pinned codec), the manifest
(every field a reader, worker or signed head dereferences, including each
output's `context`/`valid`/`value`), every receipt and the recorded source
backend. A document that fails is a `ControlDocumentError`, and `incident()`
then returns a redacted `unreadable` bundle: an error code, the SHA-256 and
the byte length of the stored bytes, never its contents. As a backstop, a
`KeyError`, `TypeError`, `IndexError` or `ValueError` raised while interpreting
a document is reported the same way, by exception class name only. Operational
refusals (a replica, a failover, a non-durable server) still raise. A control
read never fetches a document over `Limits.max_bytes` (it is refused as
`state_bytes_limit`), and `incident()` never fetches one over
`INCIDENT_DOCUMENT_CAP` (2) times `Limits.max_bytes`; the bundle says
`oversized: true`. On PostgreSQL the server computes its SHA-256 and length,
and nothing over the cap crosses the wire. On SQLite (a test and fault-injection
store, not the production control store) it is hashed by incremental BLOB I/O
in bounded chunks; on a driver without `blobopen` (before Python 3.11) by
`substr` chunks, which bound only what Python receives, since SQLite loads the
value for each one. A BLOB stored in the SQLite TEXT column is
`invalid_state_text`. The document format gained an optional `holder` (the
recorded owner backend): a release before it reads such a document as
`invalid_authority_schema` and fails closed. A version change needs a new
namespace anyway, because the identity includes the binary fingerprint.
Native CI retains JUnit results, these incident records, installed dependencies,
container digests and the checked commit in `production-native-results`.

Recovery procedure: stop the old worker; acquire a new fence after release/expiry;
validate source identity and slot retention; call `PostgresWorker.recover()`;
then resume polling. For changed identity, missing WAL or incompatible/corrupt
state, keep reads at origin and create a new namespace and replication slot for
an exported-snapshot bootstrap. To recover bindings refused while the namespace
stays ready (for example `source_numeric_null_ambiguous`), with an unchanged
schema: fix the data or schema cause (add the constraint or `NOT NULL`, which
changes the schema, so then use a new namespace and slot instead), stop the
worker (`run`; reads fall back to origin while it is stopped), drop its slot
with `SELECT pg_drop_replication_slot('<slot>')`, run `bootstrap` with the same
configuration (it publishes the next generation of the same namespace from a
new snapshot), then start `run` again. Do not reset counters, clear a blocked state or
edit a manifest to make it readable. Drop obsolete slots only after their
consumers are deliberately retired, because retained WAL consumes source disk.

## Sources and evidence limits

PostgreSQL documents [exported-snapshot alignment and duplicate delivery after
restart](https://www.postgresql.org/docs/16/logicaldecoding-explanation.html) and
the [replication protocol](https://www.postgresql.org/docs/16/protocol-replication.html).
The plugin's [format and filtering contract](https://github.com/eulerto/wal2json)
explains why TRUNCATE needs an explicit refusal in format 1. Redis Cluster's
[asynchronous replication limits](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/)
are why it is a disposable mirror here.

Unit/fault tests, the 1,000-example independent SQLite campaign, native DML,
process-restart tests, and a six-node Redis Cluster failover test are separate
evidence layers. In `tests/production_cluster_native.py`, the bounded reads
through a live slot migration run in CI. The down-cluster classification and
the unreachable-owner failover are tested locally only, against native
redis-server processes frozen with SIGSTOP; they are not CI-verified, because
CI's cluster nodes are containers and those tests skip there. These tests
change the cluster's data and topology. They run only when
`SMPL_TEST_REDIS_CLUSTER_DISPOSABLE=1` is set as well as the URL, every node is
on a loopback address and the cluster holds no keys but their own. Otherwise
they fail with the reason before any topology command, write or signal.
Every member that CLUSTER NODES reports counts, linked or not and failed or
not, with its announced hostname, and the check runs again after the
topology refresh and before the first write and the first SETSLOT. The
CLUSTER FAILOVER test in `tests/production_native.py` needs the same
admission. With redis-py 8.0 and later, a bounded read whose slot owner
stopped answering pays one socket timeout and asks that node last when it
re-reads the topology; with redis-py 5.0.0 through 7.1.0 the re-read cannot
reorder, so it can pay a second timeout. They are not an exhaustive schedule proof, general SQL support,
a comparative performance result, or a deployment-specific capacity/SLO claim.
