# 1. VP of Engineering

Review baseline: `2b8e97ae48a277488c37d71cac59d198bed0e5a0`, inspected November 9, 2026. Paths and ranges below refer to that revision. This is a repository and bounded execution audit, not a production reliability certification. Proposed APIs and architectural fixes are explicitly proposals. No production workload or controlled competitor benchmark was supplied.

**Decision:** preserve the evidence-driven certifier and invest first in the state publication/recovery contract. The unusual asset is a small, inspectable decision boundary with reasoned fallback and strong differential tests. The evidence does not establish a world-leading cache, a durable database service, arbitrary SQL coverage, or superior price/performance to commercial IVM engines.

## What stands out today

| Component | Source evidence | Why it merits investment | Exact limit of the evidence |
|---|---|---|---|
| Explicit KEEP / FIX IN PLACE / REREAD boundary | `smplcache/smplcache.py:186–240,874–1172`; `process_event:1175–1253`; `tests/test_oracle_props.py:329–481`; `tests/regressions/test_pr7_review.py:43–296` | The code checks relation identity, operation, complete old/new images, declared versus observed changes, security columns, numeric types and evidence sufficiency before additive repair. Unsupported evidence produces a reasoned fallback rather than an inferred delta. This makes integration failures diagnosable. | The enum actually has **four** values: preserve, repair, invalidate and unsupported. Three UI actions consolidate outcomes. Values inside a purportedly complete image remain an upstream trust assumption. Low-level callers must discard invalidated state; the decision does not enforce every reader's behavior. |
| Machine-readable explanation | `Certificate:smplcache/smplcache.py:193–207`; `store_adapter.py:61–85,368–427`; `demo/scenarios/runner.py:785–799` | Evidence lists, reason, operation flags and boundary clock provide actionable receipts rather than an opaque hit/miss counter. The store downgrades a proposed repair to eviction if no repaired payload is available. | A core Certificate is a mutable dataclass, **not a cryptographic certificate chain**. The separate tuner `ReceiptLog` hashes records (`tuning/_engine.py:158–280`); neither signatures nor an externally anchored head establish independent authenticity. Readback checks are useful but not a transaction. |
| Shared, capacity-aware join evidence | `join.py:345–409,898–993,1337–1473,2407–2525,2811–2943`; `tests/test_join_eviction_policies.py:640–839`; `tests/regressions/test_pool_evicted_partial_update.py:84–445` | Queries can share projected base/dimension rows, indexes and eviction telemetry; PK lookups avoid a dimension table scan. Missing/evicted evidence and tombstone overflow force a reread. The regression suite protects against reviving an evicted PK with a partial row, a particularly valuable integrity boundary. | The policy called `wtinylfu` uses recency sorting and CMS/exact-frequency/multiplicity scores, not an established constant-cost production W-TinyLFU implementation. Limits default to `None`; row/PK tombstone bounds do not bound all bytes, FK tombstones, output groups or initialization peaks. |
| Relational diagnosis with constructive evidence | `normal_forms.py:152–278,517–667,725–848,903–1057`; `tests/test_normal_forms_integration.py:111–212,320–347` | Closure, minimal cover, candidate keys, 3NF synthesis, BCNF steps, losslessness chase and a spurious-tuple witness live together. A schema proposal can explain the dependency tradeoff and show why a split is lossy. This is a useful CLI/advisory wedge independent of deploying a cache. | These are implementations of established algorithms, not evidence of algorithmic novelty. FDs and atomicity declarations are supplied assumptions, not inferred facts about dirty data. Enumeration/projection is exponential in schema width, and generated DDL is not a full data migration plan. |
| Transaction and schema state machines | `debezium.py:285–812,850–1012,1150–1255,1258–1789`; `wal_stream.py:1–38`; `tests/test_debezium_wal_props.py:650–721`; `tests/test_cdc_store_integration.py:2551–3065,3068–3887` | The implementation handles Debezium/wal2json records, buffers transaction changes, models nested savepoints and detects explicit/implicit schema drift. Strict dangling-transaction handling and a rebuild latch are better than treating every JSON message as an independent committed change. | `wal_stream.py` is a facade over `debezium.py`, not a second independent implementation. Envelope decoding is not a bundled, supported Kafka Connect/binlog/SQL Server CDC/Mongo change-stream service. No generic multi-engine durable source-offset abstraction exists. |
| SQL cold rebuilds | `substrate.py:109–153,537–707,716–777,801–936,956–1076`; `AggregateCache.from_group_state:smplcache.py:673–792`; `tests/test_substrate_cold_rebuild.py:38–344,345–643,1248–1316` | Group-stat seeding carries the sum, non-null count and row count needed for deletion/NULL behavior. SQLite uses an exact Decimal aggregate. Targeted shape rebuilds and bounded extremum windows are practical recovery mechanisms. | Supported embedded backends are SQLite and DuckDB; accepting an arbitrary connection object does not make the generated SQL a fully supported Postgres/MySQL/SQL Server adapter. Join rebuilds fetch relation rows, and each table read needs a common committed snapshot. The library does not enforce a source LSN/snapshot handshake. |
| Layered tests and CI | `.github/workflows/test.yml:8–44,46–184`; `tests/test_live_containers.py:14–17,150–1105,2125–2517,2520–3071`; Hypothesis tests in `test_oracle_props.py`, `test_join_oracle_props.py`, `test_debezium_wal_props.py`, `test_cdc_store_integration.py`, `test_normal_forms_integration.py` | Differential SQL oracles, completeness regressions, 1,000 seeded join datasets, fault-injected demo mismatch detection, clean package install and real-engine tests are substantial work for a small library. CI makes missing live dependencies a failure through `REQUIRE_LIVE_DB_TESTS=1`. | There are two job definitions, expanded to four Python matrix jobs plus one live job. A workflow file proves configured intent; actual run receipts prove execution. Other engine tests often apply handcrafted CDC-like events around real SQL queries; only inspected Postgres slot paths demonstrate live logical decoding. Local unreachable engines may skip. |

### Competitor comparison that the evidence supports

| Dimension | Ordinary look-aside cache with TTL | Materialize / Readyset | SmplCache at reviewed revision |
|---|---|---|---|
| Responsibility | The application maps source changes to key expiry/invalidation. TTL limits lifetime but does not explain a SQL delta. | Maintains dataflows/query caches from sources, with a broader service/runtime contract. | The caller supplies admitted shapes, seed state and trustworthy changes; the library explains whether a local delta is justified. |
| Useful difference | Simple and operationally familiar. Can cache arbitrary application values. | More SQL and operational machinery, persistence/replication integration and wire interfaces. | Small Python footprint and inspectable per-event reasons; bounded retained join evidence trades repairs for explicit rereads. |
| Fair buying question | Is acceptable staleness cheaper than CDC integration? | Does the supported SQL/consistency/operations contract justify a service? | Does a narrow workload justify integration and maintenance by the application team? |
| Evidence missing for ranking | Same dataset, read/write mix, freshness SLO, replication lag, failure model and costs. | Same controlled benchmark and deployment sizing. | Production throughput, total RSS, restart recovery, operational labor and p99/p999 latency. |

Redis also supports server-assisted client-cache invalidation; it is inaccurate to describe all Redis use as TTL guessing ([Redis client-side caching](https://redis.io/docs/latest/develop/reference/client-side-caching/), [EXPIRE](https://redis.io/docs/latest/commands/expire/)). Materialize documents Timely/Differential Dataflow and arrangements ([Materialize arrangements](https://materialize.com/docs/fundamentals/concepts/arrangements/)). Readyset documents push-based and pull-based caches, supported-query checks and upstream fallback ([Readyset query support](https://readyset.io/docs/concepts/query-support), [Readyset source](https://github.com/readysettech/readyset)). These sources support an architectural distinction, not SmplCache's speed or superiority. Sources checked November 9, 2026.

Replace `README.md:38–45`'s categorical competitor assertions. In particular, **“unbounded” IVM state** and **“O(1)” SmplCache KEEP/repair** do not follow from these sources or this implementation. Parsing row images is proportional to their width, join updates may fan out, and checking all registered shapes is proportional to shape count. A lookup may be expected O(1) while the end-to-end operation is not.

## The integrity and operations gaps

### 1. Redis is currently an output store, not a durable runtime transaction

`RedisStoreAdapter.apply_certified_decision` does conflict read → output SET/DELETE → readback → receipt SET (`store_adapter.py:368–427`). Watermark SET is a later independent operation (`722–731`), and monotonicity is read/check/SET (`354–366`). Two writers can race, and a crash can separate any pair of effects. `RegisteredShapesRegistry` mutates aggregate/join/extremum state **before** the store acknowledges the new payload (`664–699`). After an exception, retrying from mutated in-memory state can apply a delta again unless the application stops and reconstructs. Receipt tests that demonstrate no success receipt on a failed store write do not prove state rollback.

On restart, `WalStreamProcessor` can load a watermark and restore metadata (`debezium.py:885–1012`), but that checkpoint excludes aggregate state, join rows/indexes, extrema windows, schema binding configuration and in-flight transactions. Dropping uncommitted transactions is correct only if the source replays from a committed position. `SharedJoinAuxPool` has in-memory tables, caches and transaction buffers (`join.py:2463–2525`); its WAL path has no durable checkpoint protocol (`3219–3255`). A watermark restored beside an older or freshly seeded runtime can cause changes to be skipped against the wrong state.

There **are** recovery tests. `test_live_containers.py:90–144` supplies an atomically replaced file-backed Redis mock; test workers serialize runtime via pickle and checkpoint processors, and kill at planned record boundaries (`2045–2052,2075–2122,2125–2517`). The live slot test adds actual Postgres/Redis coverage (`2520–3071`). They do not kill between every output/receipt/checkpoint/watermark command inside a commit, prove replica failover durability, or provide a supported runtime checkpoint API. Test-owned pickle must not become an untrusted production deserialization format.

**Required publication protocol:** one serialized owner per source partition, a versioned snapshot at a known committed source boundary, and atomic commit of output state + auxiliary state/snapshot reference + all receipts + source offset + owner fencing token. For Redis Cluster, place the transaction keys in one hash slot; for a large runtime, persist immutable snapshot blobs first, then atomically publish a manifest. A Lua script or WATCH/MULTI can compare expected epoch/offset and publish the manifest. A script must compare canonical engine-specific offsets, not arbitrary lexical LSN strings. An alternative is a transactional local WAL/SQLite store plus Redis as a rebuildable projection. Both designs require explicit failure and read contracts.

Proposed interface, **not implemented**:

```python
@dataclass(frozen=True)
class CommitBatch:
    stream_id: str
    owner_epoch: int
    expected_version: int
    source_offset: SourceOffset  # engine, source identity, partition, position
    runtime_snapshot_ref: str   # immutable content-addressed typed snapshot
    values: bytes              # versioned exact encoding
    receipts: tuple[bytes, ...]

class DurableRuntimeStore(Protocol):
    def load_committed(self, stream_id: str) -> CommittedManifest: ...
    def compare_and_commit(self, batch: CommitBatch) -> CommittedManifest: ...

# Single owner: calculate on staged state; no new generation is visible yet.
staged = runtime.stage_committed_transaction(records)
snapshot_ref = snapshots.put(staged.encode_exact())
manifest = store.compare_and_commit(staged.batch(snapshot_ref, lease.epoch))
runtime.publish(staged, manifest.version)
source.ack(manifest.source_offset)  # only after committed state is recoverable
```

Readers must consume one committed generation, reject expired/unfenced/invalid generations, and apply a declared lag policy. After an ambiguous write acknowledgement, reload the committed manifest; do not blindly retry mutation. Inject kill/timeout at every boundary above and compare recovery to the SQL oracle.

### 2. Rebuilds need a snapshot/CDC boundary

`substrate.py:837–840` fetches participating tables separately. `process_or_rebuild:801–835` replaces cache maps without locks or generation checks. `apply_write_event:403–497` commits the row mutation before its watermark write. These are useful sequential test/replay helpers, not a thread-safe snapshot replication system. The default SQLite connection is thread-affine (`116–128`).

For production, acquire a database-consistent snapshot plus source boundary H, build state privately, buffer committed events after H, replay them once in order, then publish the next generation under the same source owner/fence. All participating relations must come from that snapshot. Request threads should read an immutable published result; they must not mutate the processor or trigger parallel unfenced cold rebuilds. Coalesce concurrent misses per shape. A “current SQL snapshot” from a callback may be ahead of the event and double-count future events; checking an LSN field on the receipt alone does not fix that.

### 3. The CLI stream fallback can report the initial snapshot as current

`run_stream` constructs callbacks from `tables = file_tables or {}` and always rebuilds from those unchanged tables (`cli.py:2448–2502`). Its loop does not update them (`2504–2509`). A local probe seeded SUM=100, repaired a complete update to 150, then supplied an incomplete before-image for the update to 200. The result correctly said `invalidate` but rebuilt to **100**, outputting that value at boundary `0/20`. This is a concrete stale-result bug in file replay, not evidence of corruption of a live source database. See [probe output](engineering-probes.json).

Fix: for file replay, maintain an independently committed substrate only when records contain sufficient data to do so; otherwise return `final_cache_values: null`, an explicit invalidated state and a non-success exit/status for current-value output. For a real stream, require a boundary-aligned snapshot provider. Never call the original seed a successful recovery snapshot. Add a regression with repair → incomplete-image invalidation → another complete event, asserting that the value stays unavailable until a verified rebuild.

### 4. Exact in-memory arithmetic becomes lossy or ambiguous in storage

`_serialize_cache_values:store_adapter.py:88–97` converts a non-integral Decimal to float. Local output: `Decimal('0.12345678901234567890123456789')` becomes `0.12345678901234568`. Non-string/int group keys become `str(key)`, and JSON further converts integer object keys to strings. A mock Redis roundtrip of `{1: 10, '1': 20}` returns `{'1': 20}`. The cache can distinguish these group atoms in memory but the output store loses one. Tests on integer cents and string group keys do not protect this case.

Use a versioned list of typed entries, not a JSON object keyed by `str(group)`. Encode Decimal values as strings, integers as tagged integers, tuple groups recursively, and SQL NULL with an explicit sentinel tag. Preserve the tag on decode. Validate finite/allowed values and reject unknown versions. Example wire shape:

```json
{"version":1,"entries":[
  {"key":{"type":"int","value":"1"},"value":{"type":"decimal","value":"10.125"}},
  {"key":{"type":"str","value":"1"},"value":{"type":"decimal","value":"20"}}
]}
```

Roundtrip every admitted key/value type through both store adapters. Publish the encoding contract before promising cross-process exactness.

### 5. A bounded row store is not a total memory bound

`max_total_rows`, `max_rows_per_table`, `max_fk_fanout`, and `max_tombstones` are optional (`join.py:369–372,2431–2434`). `total_tombstones` counts only `evicted_pks` (`901–902`); `evict_row` independently accumulates distinct FK tombstones (`951–958`). A local 20-row/20-dimension probe with `max_total_rows=0,max_tombstones=1` retained 0 rows and 1 PK tombstone, latched overflow, **and retained 20 FK tombstones**. The supplied cap is not a cap on all tombstones. Output group maps, registered shapes, transaction buffers, committed ID sets and tuning histories have separate growth paths (`debezium.py:873–883`; `store_adapter.py:715–724`; `join.py:407–409,2511–2519`).

When the tombstone budget would overflow, latch unsafe state once, release the per-key taint sets now made redundant by the latch, and refuse further evidence mutation until rebuild; enforce a combined PK/FK tombstone budget. Add maximum buffered transaction bytes/records, output groups, registered shapes, key/value bytes and retained receipt/ID windows. Dedupe IDs can be retired only behind a committed replay horizon. `SharedJoinAuxPool` may allocate a second unbounded auxiliary seed when bounded state evicts rows (`2497–2509`); stream the initial full computation from the snapshot instead of claiming peak RSS is bounded by `max_total_rows`. Measure RSS under sustained unique-key churn and large values.

## Throughput, SQL scope and ergonomics

### Profile before selecting Rust/Cython

The plausible hotspots are visible and more specific than “Python is slow”:

| Work | Current mechanism and cost driver | First change and measurement |
|---|---|---|
| Event normalization | Repeated lowercase dict construction in `certify_event:smplcache.py:956–959`, `process_join_event:join.py:2257–2258`, pool processing `2858–2859`; JSON decode in `debezium.py:2021–2030` | Normalize one immutable typed event at ingress; do not clone per shape. Benchmark event width × shapes × Decimal digits. Cache parsed shapes, never reparsing SQL per event. |
| Join delta fanout | Fact traversal and environment copies `join.py:1337–1473`; dimension update affected-fact expansion `1685–1791` | Record rows visited and fanout per event. Bound the repair work budget; over-budget safely invalidate. Benchmark hot dimension updates, not only uniform fact writes. |
| Eviction | Full scans/min and recency sorting `join.py:730–889` | Maintain explicit ordered window/probation/protected structures plus indexed scores; preserve deterministic safety decisions while changing policy. Benchmark sustained capacity churn and Q shared shapes. This is algorithmic work before a language port. |
| Extremum mutation | `bisect.insort` and Python-list `pop(0)` / indexed pop `normal_forms.py:1815–1873` | Binary search is O(log W); list shifts make mutation O(W). Correct docs or use an indexed balanced multiset; test duplicate values, frontier inserts and exhaustion. |
| Result persistence | Whole-result serialization and Redis SET on each repair `store_adapter.py:88–105,323–328,680–684` | Measure result bytes and network roundtrips; atomically update per-group fields or publish batched generations with the manifest protocol. Keep typed exact encoding. |
| Offline diagnosis | Subset enumeration in candidate keys and projected FDs `normal_forms.py:227–278,572–596` | Work budgets and isolated processes first; bitset closure/memoization may help moderate schemas but cannot remove worst-case exponential output size. |

The CPython bytecode/Decimal/dict loops are plausible CPU bottlenecks under conventional GIL builds; no measured ceiling in this review justifies a specific events/second number. `asyncio.to_thread` in the API (`app.py:557–558`) protects the event loop from direct blocking, but threads are not a general CPU scaling solution. Production source partitions can use separate processes with disjoint ownership. A Rust/PyO3 or Cython core is justified only after profiles attribute significant cost to bounded delta/index kernels; retain Python as the reference, release the GIL only around native-owned data, and compare every result/reason against the reference and SQL oracle. Do not rewrite Decimal/NULL/collation semantics casually for a headline benchmark.

### What SQL is admitted today, and what to admit next

`sqlshape.py:21–40` delegates to the extractor; the real AST allowlists are `extractor.py:32–60,209–229,505–529`. The following is direct local execution, not inference from README:

| Query family | Current result | Recommendation and prerequisite |
|---|---|---|
| `COUNT(*)`, one aggregate, column groups, conjunctions of literal comparisons | Admitted by `parse_sql` (`313–419`). SUM/AVG reject float/bool evidence in the certifier (`smplcache.py:961–971`), so parser admission alone is insufficient. | Keep as the primary production pilot fragment; declare exact numeric, collation, timezone, NULL and relation-identity contracts. |
| Acyclic FK `INNER JOIN` and `LEFT JOIN` | **Already admitted**, not a missing feature (`extractor.py:460–479,604–634`); every right join key must match the supplied PK or default `id` (`705–738`). | Harden existing left-null transitions and FK reparenting rather than spend a milestone “adding LEFT JOIN.” Require verified PK metadata rather than silently accepting default `id` in production. |
| Two-hop/deeper snowflake tree | Two-hop example admitted; multi-hop oracle test at `tests/test_join_oracle_props.py:1911–2057`; no literal depth cap in the parser's join loop. | Gate depth/fanout/repair CPU by a declared budget; pilot real acyclic graphs. “Arbitrary deeper join graphs” is not the same as supported PK join trees. |
| `COUNT(DISTINCT customer_id)` | Rejected with `Distinct`. | Later: exact per-group value reference counts with a memory cap and eviction fallback; a set without multiplicity is wrong on delete. Prefer demand-backed support over blanket admission. |
| `HAVING SUM(amount)>...` | Rejected with `Having`. | Good next bounded extension: retain all underlying group stats, apply deterministic aggregate predicate to the published view, and test zero↔nonzero and hidden↔visible group transitions. Do not discard invisible state. |
| `WHERE status='paid' OR status='pending'` | Rejected with `Or`. | Good next extension after predicates become a typed Boolean AST; implement SQL three-valued logic and full old/new dependency evaluation. Avoid naive union double-counting. |
| `DATE_TRUNC('day', created_at)` group | Rejected with `TimestampTrunc` in installed parser. | Admit only a narrow deterministic expression registry with fixed timezone/type semantics and dependency tracking. Generated date buckets are an easier pilot alternative. |
| `MIN` / `MAX` | Default parse returns `min_max_requires_auxiliary_state`; `allow_extremum=True` plus `SortedMultisetExtremumCache` supports the separate single-table path (`419–437`, `normal_forms.py:1720–1745`). Join AST excludes them (`extractor.py:60`). | Expose the distinction in SDK capability checks. A parser flag must never route MIN/MAX into additive `AggregateCache` repair. |
| Multiple aggregates, windows, CTE/subqueries, `RIGHT/FULL`, non-equijoin, DISTINCT, quoted identifiers, catalog names, ORDER/LIMIT | Rejected by exact AST/argument allowlists and query restrictions; selected test corpus `tests/corpus/must_reject.sql`, `test_sqlshape.py:28–57`, `test_join_oracle_props.py:1020–1072`. | Keep refused until a separately specified/verified engine handles them. Permanently refuse volatile functions/external side effects and untrusted SQL execution in the certifier. Do not promise that all mathematically maintainable SQL is permanently impossible; it is out of this product's supported contract. |

The local probes are reproducible with `python docs/executive_review/engineering-probes.py`; [saved output](engineering-probes.json) records exact parser reasons. A single admitted query is not a general SQL compatibility guarantee.

### There is no current drop-in application SDK

The repository includes an executable 74-physical-line revenue example (62 nonblank/non-comment lines) and a 65-line inventory example (54 such lines), counted directly from `examples/01_python_orders_revenue_demo.py` and `02_python_inventory_demo.py`. They construct shapes/events in memory; **neither wires a live database + Redis + web framework**. The integration registry at `store_adapter.py:473–518,599–735` is a useful lower-level primitive. CLI stream loading (`cli.py:1778–1823,2415–2509`) consumes files/stdin, not a managed source connector.

There is no honest single measured LOC count for “Postgres/MySQL/SQL Server/MongoDB + Redis + FastAPI/Django/SQLAlchemy”: the required operational glue does not exist as one supported example. Adding together test lengths would misrepresent SDK usability. Current construction can be as small as this **illustrative, counted 12-nonblank-line** fragment, excluding imports and line wrapping; it demonstrates why even a small happy path omits the hard integration:

```python
shape = parse_sql("SELECT SUM(amount) FROM orders", name="revenue").shape
if shape is None:
    raise ValueError("unsupported SQL")
cache = AggregateCache.from_rows(shape, committed_snapshot_rows)
store = RedisStoreAdapter(redis_client)
registry = RegisteredShapesRegistry(store=store, stream_id="orders-stream")
registry.register_shape(shape, runtime_state=cache)
for raw in committed_changes:
    event = adapt_wal_payload(raw, complete_relations=("orders",))
    registry.process_write_event(event)
    if store.get(shape.name) is None:
        raise RuntimeError("verified snapshot rebuild required")
```

`committed_snapshot_rows`, `committed_changes` and `redis_client` are **caller-owned placeholders**, not shipped connectors. Do not copy this into production: it has no atomic snapshot boundary, offset acknowledgement, restart manifest, ownership fence, safe read policy or codec fix. The current SDK burden is primarily protocol design rather than typing a dozen lines.

| Source / framework | What the repository demonstrates | Work a supported adapter must own |
|---|---|---|
| PostgreSQL | wal2json/pgoutput-dict decoder, live slot tests, real SQL oracle | Slot lifecycle, replication feedback after durable commit, exported snapshot/H handshake, schema/identity metadata, lag and slot-retention alarms. |
| MySQL | Real InnoDB DDL/query tests and supplied transaction/savepoint envelopes (`test_live_containers.py:620–903`) | Binlog/GTID source identity and resume semantics, row-image policy, connector deployment and DDL ordering. A Postgres LSN parser is not a GTID comparator. |
| SQL Server | Real T-SQL DDL/aggregate comparisons (`356–486`) | Supported CDC reader and capture-instance lifecycle, binary LSN/seqval ordering, update-before/after pairing, retention-gap detection and snapshot isolation. |
| MongoDB | Document projection against real Mongo aggregation (`487–619`) | Real change-stream resume tokens, fullDocument/preimage policy and permissions, stable projection/schema version and collection identity. This test is not proof of a resumable oplog consumer. |
| FastAPI | The demo is a standalone lab API (`demo/api/app.py:452–665`) | Lifecycle-managed consumer, async read wrapper, per-request deadline/lag policy, worker/process ownership and dependency injection. |
| Django | No ORM cache backend/decorator inspected in package exports | App startup/task worker policy, parameter/tenant binding and fallback; transaction signals alone miss writes from other applications. |
| SQLAlchemy | No Session/event/query adapter inspected in package exports | Compiled query/parameter identity, exact result shape and transaction boundaries; CDC remains necessary for external writers. |

Proposed product surface, **not shipped**:

```python
# smplcache.integrations is a proposed package.
runtime = CacheRuntime.from_config("smplcache.toml")
app = FastAPI(lifespan=runtime.fastapi_lifespan())

@runtime.query(
    sql="SELECT customer_id,SUM(amount) FROM orders "
        "WHERE tenant_id=:tenant AND status='paid' GROUP BY customer_id",
    source="billing-postgres", stale="reread", max_lag_ms=250,
)
async def paid_revenue(tenant: str):
    return await runtime.read(tenant=tenant)

# Django: @runtime.django_query(...) around a read function.
# SQLAlchemy: runtime.read_statement(statement, params, session=...).
```

Build a parameterized shape binding layer before this decorator. Tenant/security parameters must be part of the key and evidence contract; its API must not accidentally imply a database authorization boundary. One configuration should declare source, typed schema, snapshot/offset provider, runtime store, memory/work budgets, rebuild policy and observability. Ship one production-quality Postgres+Redis+FastAPI example first, with a restart exercise. Then add Django/SQLAlchemy facades on the same runtime rather than three independent consistency engines.

## Frontend, deployment and engineering quality

`demo/web/build.mjs:16–46` runs a strict TypeScript compiler, strips imports/exports using regex and concatenates two entrypoints with `moves.js`; `47–145` hashes assets, emits `/lab/` and inlines the front-page JS. This works for the present tiny module graph, but loses actual module semantics: aliases, namespace imports, side effects, dependency order, dynamic imports and same-named symbols can fail when the graph grows. `package.json` has only TypeScript, despite the Dockerfile comment saying “Vite.” The compiler is real; a standard bundler is absent.

Choose Vite's multi-page mode or esbuild with two entrypoints. Keep `tsc --noEmit` as a separate gate, import shared CSS in each entrypoint, let the bundler own hashed assets, and externalize front-page JS for a strict CSP. Preserve `/` versus `/lab/` routing and URL roundtrip behavior. A concrete **proposed** Vite configuration (requires moving HTML entrypoints to `index.html` and `lab/index.html` and updating relative module imports):

```javascript
import { defineConfig } from 'vite';
import { fileURLToPath, URL } from 'node:url';
export default defineConfig({
  build: {
    outDir: 'dist',
    rollupOptions: {
      input: {
        overview: fileURLToPath(new URL('./index.html', import.meta.url)),
        lab: fileURLToPath(new URL('./lab/index.html', import.meta.url)),
      },
    },
  },
});
```

The current CI checks Python formatting/types/tests/install; it never installs Node or runs frontend typecheck/build/browser tests (`.github/workflows/test.yml:16–44`). API acceptance tests include static string/DOM-contract assertions (`demo/tests/test_demo_acceptance.py:418–430,476–674`), which do not execute browser layout, event listeners, focus or clipboard permissions. Add `npm ci`, `npm run typecheck`, a clean build, then a real browser smoke job. Verify overview and lab scenario selection, KEEP/FIX/REREAD traces and oracle counter, normalization errors, copy-record feedback, URL roundtrip, mobile overflow, keyboard focus and no console errors. A clean build artifact must be tied to the same commit as `/api/version`.

`render.yaml:1–16` is a native Python service. Its build installs Python but does not rebuild the web bundle; the tracked `dist` is what it serves. `Dockerfile:1–9` builds frontend assets, but that Dockerfile is not the Blueprint's configured runtime. Unifying the deployment build or rebuilding and verifying `dist` during the native build prevents source/frontend drift. Pin resolved application dependencies for deployed artifacts and install Node with a lockfile (`npm ci`, not `npm install`). The Python project permits open lower bounds (`pyproject.toml:21–22,32–66`); compatibility ranges may be appropriate for a library, while release/test constraints and a resolved production lock serve a different purpose. A repository `uv.lock` is not automatically used by `pip install .[demo]`.

Do not confuse four distinct properties: a source review, test assertions, successful CI execution, and production behavior. The demo uses seeded SQLite verification (`runner.py:577–728,1735–1785,1943–1991`), not a live customer database workload. Its honest counter reconciliation and deliberate fault-injection test (`demo/tests/test_demo_acceptance.py:303–355`) are valuable; avoid turning those counts into measured customer savings.

## Prioritized engineering remediation

Effort estimates are engineering days for one experienced implementer familiar with this code, including focused tests/review; they exclude customer soak time and commercial/legal work. Rows are alternatives or overlapping work packages where noted, not an additive delivery promise. Severity expresses consequence if integrated into production, not a claim of current exploitation.

| Finding | File / lines | Severity | Exact code / architectural fix and acceptance gate | Effort in days |
|---|---|---|---|---:|
| Initial snapshot reused after CLI invalidation | `cli.py:2448–2509` | High integrity | Remove seed-based recovery; return unavailable on missing authoritative evidence or bind a committed substrate/provider. Reproduce repair→incomplete update without publishing 100 as current. | 1–2 |
| Decimal rounding and key collision at output boundary | `store_adapter.py:88–105,319–328` | High integrity | Introduce typed, versioned entry codec; no float conversion or stringified object keys. Roundtrip high precision, int/string, tuple and NULL groups through real Redis. | 3–5 |
| Non-atomic output/receipt/watermark; runtime advanced on failure | `store_adapter.py:354–427,664–731`; `debezium.py:921–1012` | High integrity | Stage transaction state and CAS publish versioned manifest under a fencing epoch; acknowledge source after commit. Fault injection at every store/ack boundary, recovery oracle check. | 12–20 |
| Restart checkpoint lacks full runtime; no standard durable owner | `debezium.py:939–1012`; `join.py:2463–2525,3219–3255` | High integrity | Versioned typed snapshots for caches, join indexes/taints and extremum windows, committed generation and source identity; rebuild from common snapshot if missing. This overlaps previous row. | 8–15 |
| Rebuild/WAL races and sequential per-table snapshots | `substrate.py:403–497,801–840`; `store_adapter.py:552–588` | High integrity | One source owner, repeatable snapshot+H, buffered replay, atomic generation swap and read fence; coalesce misses. Test concurrent rebuild and source changes. | 8–12 |
| Memory bound excludes FK tombstones and transient seed | `join.py:898–993,2497–2515` | High availability | Combined taint budget, latch-and-release on overflow, refuse unsafe mutation, streaming snapshot initialization. RSS/churn test must demonstrate a total configured envelope. | 3–5 |
| Unbounded transactions, dedupe, outputs, telemetry | `debezium.py:873–883`; `store_adapter.py:715–724`; `join.py:407–409,2511–2519` | High availability | Explicit byte/count/time caps; durable replay horizon for dedupe; group/shape cap and bounded telemetry. Overflow invalidates or stops ingestion with a reason. | 4–7 |
| Combinatorial schema API and CPU work | `normal_forms.py:227–278,572–596`; `demo/api/app.py:121–162,295–336,540–558` | High public-service availability | Default public API to vetted presets or small bounded work; run arbitrary diagnosis in a killable process with work/deadline limits, queue cap and rejection. In-process await timeout alone is insufficient. CISO supplies exact mitigation patch. | 2–4 containment; 5–10 robust workers |
| Expensive W-TinyLFU candidate selection | `join.py:730–889` | Medium performance | Profile and replace full scans/sorts with explicit segments/indexes; compare hit rate, invalidations, CPU and RSS, not just policy name. | 5–10 |
| Repeated normalization / whole-result writes | `smplcache.py:956–959`; `join.py:2257–2258,2858–2859`; `store_adapter.py:680–684` | Medium performance | Immutable normalized event, precompiled dependencies, bounded batch publication/per-group changes tied to the transaction manifest. | 4–8 |
| Extremum O(log W) claim does not match list shifts | `normal_forms.py:1720–1745,1815–1873`; `docs/wiki/Simplex-Normal-Forms-and-Theorem-9-Lifts.md:23` | Medium claim/performance | Correct stated O(W) mutation immediately; use balanced multiset only if profiling justifies it. Preserve bounded-window safety regressions. | 0.5 docs; 3–6 algorithm |
| Multi-source offset/connector lifecycle missing | `debezium.py:59–128,850–883`; `wal_stream.py:1–38` | Medium adoption; high if misused | SourceOffset protocol per engine/partition, documented snapshot and ack semantics; Postgres connector first, other engines behind explicit capability flags. | 10–15 first source; 10–20 each additional |
| No framework-ready lifecycle/read SDK | `store_adapter.py:473–518,599–735`; `examples/01_python_orders_revenue_demo.py:19–74` | Medium adoption | Runtime/decorator on shared consistency engine; typed parameter/security binding and unavailable fallback. Complete Postgres+Redis+FastAPI example with crash exercise. | 5–8 facade after recovery; 3–5 per extra framework |
| SQL demand gaps and fragile parser-version compatibility | `extractor.py:32–60,209–229,505–529,789–843`; `pyproject.toml:21–22` | Medium adoption | Publish capability API and reject reasons. Add OR/HAVING with explicit semantics, then bounded DISTINCT on demand; test minimum and latest supported sqlglot. Do not relax allowlist to suppress errors. | 3–5 OR; 4–7 HAVING; 7–12 DISTINCT |
| Regex bundling and no frontend CI | `demo/web/build.mjs:16–46`; `.github/workflows/test.yml:16–44` | Medium reliability | Real multi-page bundler, external JS/CSS, lockfile install and browser flow test. Verify committed route/static artifacts after clean build. | 2–4 |
| Native Render build serves tracked bundle; Docker comment misleading | `render.yaml:4–9`; `Dockerfile:1–9`; `demo/web/package.json:1–14` | Medium release reliability | Build frontend from the same revision in actual deployment path, expose build manifest, verify API/frontend commit match. | 1–2 |
| Container/process and public API hardening | `Dockerfile:10–29`; `demo/api/app.py:428–449,480–515` | Medium security/availability | Nonroot locked runtime, bounded limiter/queue, security headers compatible with current inline scripts; resource limits at host. See CISO patch and limitations. | 1–3 containment |
| Release reproducibility and source/license adoption friction | `pyproject.toml:7–17,21–22,32–66`; `LICENSE:23–48`; `.github/workflows/test.yml:24–27` | Medium commercial delivery | Separate library compatibility ranges from locked deploy constraints; wheel/sdist artifact install tests, dependency/SBOM scan; publish accurate evaluation terms and permitted use. License changes need owner/counsel decision. | 2–4 engineering; counsel separate |
| Data-room/wiki drift and absent required review file | `README.md:38–45`; `docs/ACQUIRER_DUE_DILIGENCE_DATA_ROOM.md:33,63,75–80`; wiki pages; `docs/STRATEGIC_ARCHITECTURE_REVIEW.md` absent | Medium diligence | Correct missing `CacheStoreAdapter` name (`SmplCacheStore` exists), missing `tests/test_join_properties.py`, four enum outcomes, actual complexity, verified-run links and source commit. Do not reconstruct a nonexistent document as evidence. | 1–2 |
| Native rewrite without evidence | Hot paths listed above | Deferred investment | Establish workload p50/p99/CPU/RSS/lag/correctness baseline; port only proven kernel bottlenecks with exact semantic differential suite. | 3–5 profiling; 15–30 focused prototype |

## Verification and review coverage

Directly inspected the named engine/extractor/store/substrate/CLI paths and their decision, parsing, mutation, checkpoint and rebuild functions; inventoried the complete package including `benchmark.py` and `tuning/` (the prompt's `smplcache/tuning.py` does not exist). Inspected all test module names and relevant assertion bodies for unit/oracle/joins/CDC/normalization/substrate/live-container regressions, the CI workflow, packaging, Docker and Blueprint. Inspected API/runner/build/TypeScript configuration and their test contracts; the Product section carries the detailed HTML/CSS/interactive UI audit. Reviewed README, product/exit plan, data-room index and all five wiki pages. The requested strategic architecture review file is absent at this revision. This is comprehensive component coverage, not a claim that every execution path has been exhaustively proven.

New bounded probes were executed with the checkout's `.venv` and saved in [engineering-probes.json](engineering-probes.json), with [reproducer](engineering-probes.py). They establish actual admission results, Decimal/key serialization loss, FK-tombstone growth beyond the PK tombstone cap, and stale CLI seed rebuilding. They do not contact production or real Redis. The orchestrator's evidence manifest records the separate full-suite, build, live-site and CI checks; do not infer their results from test source inspection in this section.

Recommended production pilot gate: typed storage roundtrips; failure-atomic publication and recovery; boundary-aligned snapshot/replay; explicit single-owner fencing and safe reader contract; bounded RSS/work/queues; supported source lifecycle; real Postgres+Redis restart/lag/DDL soak with no oracle mismatches; and measured customer workload benefit. SQL feature expansion and Rust work follow the workloads that pass these gates.
