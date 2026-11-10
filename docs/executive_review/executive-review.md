# SmplCache executive review

November 9, 2026 · Engineering, Product & Marketing, CISO, CFO & Venture Advisor

Baseline: `2b8e97ae48a277488c37d71cac59d198bed0e5a0`. Source inspection, local counterexamples, exact-head CI receipts, live browser/HTTP observations, specialist authors and independent adversaries underpin this review. [Evidence ledger](validation.md), [delivery audit](completion-audit.md), [navigation and artifacts](README.md).

The review recommends preserving the explicit evidence/refusal boundary while prioritizing durable state publication, exact output encoding, current-source recovery and public-service containment. Marketing should distinguish the illustrated landing example from the engine-backed seeded lab. Commercialization requires a business owner paired with Jeremy; prices, revenue and financing figures below are assumptions rather than current results.

The adjacent patches are proposed containment, checked in disposable copies. Product source and live deployment are unchanged. They do not close every production high/medium risk; the CISO section identifies remaining blockers and required evidence. CSS/browser acceptance, Docker image execution and Render deployment validation remain future gates.

## 1. VP of Engineering

Review baseline: `2b8e97ae48a277488c37d71cac59d198bed0e5a0`, inspected November 9, 2026. Paths and ranges below refer to that revision. This is a repository and bounded execution audit, not a production reliability certification. Proposed APIs and architectural fixes are explicitly proposals. No production workload or controlled competitor benchmark was supplied.

**Decision:** preserve the evidence-driven certifier and invest first in the state publication/recovery contract. The unusual asset is a small, inspectable decision boundary with reasoned fallback and strong differential tests. The evidence does not establish a world-leading cache, a durable database service, arbitrary SQL coverage, or superior price/performance to commercial IVM engines.

### What stands out today

| Component | Source evidence | Why it merits investment | Exact limit of the evidence |
|---|---|---|---|
| Explicit KEEP / FIX IN PLACE / REREAD boundary | `smplcache/smplcache.py:186–240,874–1172`; `process_event:1175–1253`; `tests/test_oracle_props.py:329–481`; `tests/regressions/test_pr7_review.py:43–296` | The code checks relation identity, operation, complete old/new images, declared versus observed changes, security columns, numeric types and evidence sufficiency before additive repair. Unsupported evidence produces a reasoned fallback rather than an inferred delta. This makes integration failures diagnosable. | The enum actually has **four** values: preserve, repair, invalidate and unsupported. Three UI actions consolidate outcomes. Values inside a purportedly complete image remain an upstream trust assumption. Low-level callers must discard invalidated state; the decision does not enforce every reader's behavior. |
| Machine-readable explanation | `Certificate:smplcache/smplcache.py:193–207`; `store_adapter.py:61–85,368–427`; `demo/scenarios/runner.py:785–799` | Evidence lists, reason, operation flags and boundary clock provide actionable receipts rather than an opaque hit/miss counter. The store downgrades a proposed repair to eviction if no repaired payload is available. | A core Certificate is a mutable dataclass, **not a cryptographic certificate chain**. The separate tuner `ReceiptLog` hashes records (`tuning/_engine.py:158–280`); neither signatures nor an externally anchored head establish independent authenticity. Readback checks are useful but not a transaction. |
| Shared, capacity-aware join evidence | `join.py:345–409,898–993,1337–1473,2407–2525,2811–2943`; `tests/test_join_eviction_policies.py:640–839`; `tests/regressions/test_pool_evicted_partial_update.py:84–445` | Queries can share projected base/dimension rows, indexes and eviction telemetry; PK lookups avoid a dimension table scan. Missing/evicted evidence and tombstone overflow force a reread. The regression suite protects against reviving an evicted PK with a partial row, a particularly valuable integrity boundary. | The policy called `wtinylfu` uses recency sorting and CMS/exact-frequency/multiplicity scores, not an established constant-cost production W-TinyLFU implementation. Limits default to `None`; row/PK tombstone bounds do not bound all bytes, FK tombstones, output groups or initialization peaks. |
| Relational diagnosis with constructive evidence | `normal_forms.py:152–278,517–667,725–848,903–1057`; `tests/test_normal_forms_integration.py:111–212,320–347` | Closure, minimal cover, candidate keys, 3NF synthesis, BCNF steps, losslessness chase and a spurious-tuple witness live together. A schema proposal can explain the dependency tradeoff and show why a split is lossy. This is a useful CLI/advisory wedge independent of deploying a cache. | These are implementations of established algorithms, not evidence of algorithmic novelty. FDs and atomicity declarations are supplied assumptions, not inferred facts about dirty data. Enumeration/projection is exponential in schema width, and generated DDL is not a full data migration plan. |
| Transaction and schema state machines | `debezium.py:285–812,850–1012,1150–1255,1258–1789`; `wal_stream.py:1–38`; `tests/test_debezium_wal_props.py:650–721`; `tests/test_cdc_store_integration.py:2551–3065,3068–3887` | The implementation handles Debezium/wal2json records, buffers transaction changes, models nested savepoints and detects explicit/implicit schema drift. Strict dangling-transaction handling and a rebuild latch are better than treating every JSON message as an independent committed change. | `wal_stream.py` is a facade over `debezium.py`, not a second independent implementation. Envelope decoding is not a bundled, supported Kafka Connect/binlog/SQL Server CDC/Mongo change-stream service. No generic multi-engine durable source-offset abstraction exists. |
| SQL cold rebuilds | `substrate.py:109–153,537–707,716–777,801–936,956–1076`; `AggregateCache.from_group_state:smplcache.py:673–792`; `tests/test_substrate_cold_rebuild.py:38–344,345–643,1248–1316` | Group-stat seeding carries the sum, non-null count and row count needed for deletion/NULL behavior. SQLite uses an exact Decimal aggregate. Targeted shape rebuilds and bounded extremum windows are practical recovery mechanisms. | Supported embedded backends are SQLite and DuckDB; accepting an arbitrary connection object does not make the generated SQL a fully supported Postgres/MySQL/SQL Server adapter. Join rebuilds fetch relation rows, and each table read needs a common committed snapshot. The library does not enforce a source LSN/snapshot handshake. |
| Layered tests and CI | `.github/workflows/test.yml:8–44,46–184`; `tests/test_live_containers.py:14–17,150–1105,2125–2517,2520–3071`; Hypothesis tests in `test_oracle_props.py`, `test_join_oracle_props.py`, `test_debezium_wal_props.py`, `test_cdc_store_integration.py`, `test_normal_forms_integration.py` | Differential SQL oracles, completeness regressions, 1,000 seeded join datasets, fault-injected demo mismatch detection, clean package install and real-engine tests are substantial work for a small library. CI makes missing live dependencies a failure through `REQUIRE_LIVE_DB_TESTS=1`. | There are two job definitions, expanded to four Python matrix jobs plus one live job. A workflow file proves configured intent; actual run receipts prove execution. Other engine tests often apply handcrafted CDC-like events around real SQL queries; only inspected Postgres slot paths demonstrate live logical decoding. Local unreachable engines may skip. |

#### Competitor comparison that the evidence supports

| Dimension | Ordinary look-aside cache with TTL | Materialize / Readyset | SmplCache at reviewed revision |
|---|---|---|---|
| Responsibility | The application maps source changes to key expiry/invalidation. TTL limits lifetime but does not explain a SQL delta. | Maintains dataflows/query caches from sources, with a broader service/runtime contract. | The caller supplies admitted shapes, seed state and trustworthy changes; the library explains whether a local delta is justified. |
| Useful difference | Simple and operationally familiar. Can cache arbitrary application values. | More SQL and operational machinery, persistence/replication integration and wire interfaces. | Small Python footprint and inspectable per-event reasons; bounded retained join evidence trades repairs for explicit rereads. |
| Fair buying question | Is acceptable staleness cheaper than CDC integration? | Does the supported SQL/consistency/operations contract justify a service? | Does a narrow workload justify integration and maintenance by the application team? |
| Evidence missing for ranking | Same dataset, read/write mix, freshness SLO, replication lag, failure model and costs. | Same controlled benchmark and deployment sizing. | Production throughput, total RSS, restart recovery, operational labor and p99/p999 latency. |

Redis also supports server-assisted client-cache invalidation; it is inaccurate to describe all Redis use as TTL guessing ([Redis client-side caching](https://redis.io/docs/latest/develop/reference/client-side-caching/), [EXPIRE](https://redis.io/docs/latest/commands/expire/)). Materialize documents Timely/Differential Dataflow and arrangements ([Materialize arrangements](https://materialize.com/docs/fundamentals/concepts/arrangements/)). Readyset documents push-based and pull-based caches, supported-query checks and upstream fallback ([Readyset query support](https://readyset.io/docs/concepts/query-support), [Readyset source](https://github.com/readysettech/readyset)). These sources support an architectural distinction, not SmplCache's speed or superiority. Sources checked November 9, 2026.

Replace `README.md:38–45`'s categorical competitor assertions. In particular, **“unbounded” IVM state** and **“O(1)” SmplCache KEEP/repair** do not follow from these sources or this implementation. Parsing row images is proportional to their width, join updates may fan out, and checking all registered shapes is proportional to shape count. A lookup may be expected O(1) while the end-to-end operation is not.

### The integrity and operations gaps

#### 1. Redis is currently an output store, not a durable runtime transaction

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

## Single owner: calculate on staged state; no new generation is visible yet.
staged = runtime.stage_committed_transaction(records)
snapshot_ref = snapshots.put(staged.encode_exact())
manifest = store.compare_and_commit(staged.batch(snapshot_ref, lease.epoch))
runtime.publish(staged, manifest.version)
source.ack(manifest.source_offset)  # only after committed state is recoverable
```

Readers must consume one committed generation, reject expired/unfenced/invalid generations, and apply a declared lag policy. After an ambiguous write acknowledgement, reload the committed manifest; do not blindly retry mutation. Inject kill/timeout at every boundary above and compare recovery to the SQL oracle.

#### 2. Rebuilds need a snapshot/CDC boundary

`substrate.py:837–840` fetches participating tables separately. `process_or_rebuild:801–835` replaces cache maps without locks or generation checks. `apply_write_event:403–497` commits the row mutation before its watermark write. These are useful sequential test/replay helpers, not a thread-safe snapshot replication system. The default SQLite connection is thread-affine (`116–128`).

For production, acquire a database-consistent snapshot plus source boundary H, build state privately, buffer committed events after H, replay them once in order, then publish the next generation under the same source owner/fence. All participating relations must come from that snapshot. Request threads should read an immutable published result; they must not mutate the processor or trigger parallel unfenced cold rebuilds. Coalesce concurrent misses per shape. A “current SQL snapshot” from a callback may be ahead of the event and double-count future events; checking an LSN field on the receipt alone does not fix that.

#### 3. The CLI stream fallback can report the initial snapshot as current

`run_stream` constructs callbacks from `tables = file_tables or {}` and always rebuilds from those unchanged tables (`cli.py:2448–2502`). Its loop does not update them (`2504–2509`). A local probe seeded SUM=100, repaired a complete update to 150, then supplied an incomplete before-image for the update to 200. The result correctly said `invalidate` but rebuilt to **100**, outputting that value at boundary `0/20`. This is a concrete stale-result bug in file replay, not evidence of corruption of a live source database. See [probe output](engineering-probes.json).

Fix: for file replay, maintain an independently committed substrate only when records contain sufficient data to do so; otherwise return `final_cache_values: null`, an explicit invalidated state and a non-success exit/status for current-value output. For a real stream, require a boundary-aligned snapshot provider. Never call the original seed a successful recovery snapshot. Add a regression with repair → incomplete-image invalidation → another complete event, asserting that the value stays unavailable until a verified rebuild.

#### 4. Exact in-memory arithmetic becomes lossy or ambiguous in storage

`_serialize_cache_values:store_adapter.py:88–97` converts a non-integral Decimal to float. Local output: `Decimal('0.12345678901234567890123456789')` becomes `0.12345678901234568`. Non-string/int group keys become `str(key)`, and JSON further converts integer object keys to strings. A mock Redis roundtrip of `{1: 10, '1': 20}` returns `{'1': 20}`. The cache can distinguish these group atoms in memory but the output store loses one. Tests on integer cents and string group keys do not protect this case.

Use a versioned list of typed entries, not a JSON object keyed by `str(group)`. Encode Decimal values as strings, integers as tagged integers, tuple groups recursively, and SQL NULL with an explicit sentinel tag. Preserve the tag on decode. Validate finite/allowed values and reject unknown versions. Example wire shape:

```json
{"version":1,"entries":[
  {"key":{"type":"int","value":"1"},"value":{"type":"decimal","value":"10.125"}},
  {"key":{"type":"str","value":"1"},"value":{"type":"decimal","value":"20"}}
]}
```

Roundtrip every admitted key/value type through both store adapters. Publish the encoding contract before promising cross-process exactness.

#### 5. A bounded row store is not a total memory bound

`max_total_rows`, `max_rows_per_table`, `max_fk_fanout`, and `max_tombstones` are optional (`join.py:369–372,2431–2434`). `total_tombstones` counts only `evicted_pks` (`901–902`); `evict_row` independently accumulates distinct FK tombstones (`951–958`). A local 20-row/20-dimension probe with `max_total_rows=0,max_tombstones=1` retained 0 rows and 1 PK tombstone, latched overflow, **and retained 20 FK tombstones**. The supplied cap is not a cap on all tombstones. Output group maps, registered shapes, transaction buffers, committed ID sets and tuning histories have separate growth paths (`debezium.py:873–883`; `store_adapter.py:715–724`; `join.py:407–409,2511–2519`).

When the tombstone budget would overflow, latch unsafe state once, release the per-key taint sets now made redundant by the latch, and refuse further evidence mutation until rebuild; enforce a combined PK/FK tombstone budget. Add maximum buffered transaction bytes/records, output groups, registered shapes, key/value bytes and retained receipt/ID windows. Dedupe IDs can be retired only behind a committed replay horizon. `SharedJoinAuxPool` may allocate a second unbounded auxiliary seed when bounded state evicts rows (`2497–2509`); stream the initial full computation from the snapshot instead of claiming peak RSS is bounded by `max_total_rows`. Measure RSS under sustained unique-key churn and large values.

### Throughput, SQL scope and ergonomics

#### Profile before selecting Rust/Cython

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

#### What SQL is admitted today, and what to admit next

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

#### There is no current drop-in application SDK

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
## smplcache.integrations is a proposed package.
runtime = CacheRuntime.from_config("smplcache.toml")
app = FastAPI(lifespan=runtime.fastapi_lifespan())

@runtime.query(
    sql="SELECT customer_id,SUM(amount) FROM orders "
        "WHERE tenant_id=:tenant AND status='paid' GROUP BY customer_id",
    source="billing-postgres", stale="reread", max_lag_ms=250,
)
async def paid_revenue(tenant: str):
    return await runtime.read(tenant=tenant)

## Django: @runtime.django_query(...) around a read function.
## SQLAlchemy: runtime.read_statement(statement, params, session=...).
```

Build a parameterized shape binding layer before this decorator. Tenant/security parameters must be part of the key and evidence contract; its API must not accidentally imply a database authorization boundary. One configuration should declare source, typed schema, snapshot/offset provider, runtime store, memory/work budgets, rebuild policy and observability. Ship one production-quality Postgres+Redis+FastAPI example first, with a restart exercise. Then add Django/SQLAlchemy facades on the same runtime rather than three independent consistency engines.

### Frontend, deployment and engineering quality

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

### Prioritized engineering remediation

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

### Verification and review coverage

Directly inspected the named engine/extractor/store/substrate/CLI paths and their decision, parsing, mutation, checkpoint and rebuild functions; inventoried the complete package including `benchmark.py` and `tuning/` (the prompt's `smplcache/tuning.py` does not exist). Inspected all test module names and relevant assertion bodies for unit/oracle/joins/CDC/normalization/substrate/live-container regressions, the CI workflow, packaging, Docker and Blueprint. Inspected API/runner/build/TypeScript configuration and their test contracts; the Product section carries the detailed HTML/CSS/interactive UI audit. Reviewed README, product/exit plan, data-room index and all five wiki pages. The requested strategic architecture review file is absent at this revision. This is comprehensive component coverage, not a claim that every execution path has been exhaustively proven.

New bounded probes were executed with the checkout's `.venv` and saved in [engineering-probes.json](engineering-probes.json), with [reproducer](engineering-probes.py). They establish actual admission results, Decimal/key serialization loss, FK-tombstone growth beyond the PK tombstone cap, and stale CLI seed rebuilding. They do not contact production or real Redis. The orchestrator's evidence manifest records the separate full-suite, build, live-site and CI checks; do not infer their results from test source inspection in this section.

Recommended production pilot gate: typed storage roundtrips; failure-atomic publication and recovery; boundary-aligned snapshot/replay; explicit single-owner fencing and safe reader contract; bounded RSS/work/queues; supported source lifecycle; real Postgres+Redis restart/lag/DDL soak with no oracle mismatches; and measured customer workload benefit. SQL feature expansion and Rust work follow the workloads that pass these gates.


---

## 2. Product & Marketing Manager

Reviewed 9 November 2026 (America/New_York), against checkout `2b8e97ae48a277488c37d71cac59d198bed0e5a0`. Findings describe inspected code and observed screens; proposed CSS and copy have not been deployed or published.

Source coverage for this role: complete `onepane.html`, `onepane.ts`, `moves.ts`, `main.ts`, `anomalon.css`, `styles.css`, `build.mjs`, frontend entry/package manifest, README, LICENSE, both existing named strategy/data-room documents, and all five `docs/wiki/` pages; relevant API request/normalization code and frontend acceptance assertions were cross-checked. The requested `docs/STRATEGIC_ARCHITECTURE_REVIEW.md` is absent at this checkout. The exit-plan document is a plan containing historical targets and proposed demonstrations, not evidence that those outcomes or performance figures exist today.

### Product decision and immediate adopter

Lead with **“See which writes force a SQL-cache reread—and why.”** The distinctive product is an inspectable decision boundary and recovery path for a deliberately limited SQL fragment, paired with a static workload/schema diagnostic. “Zero-guesswork incremental SQL cache” is too broad until ordered ingestion, crash recovery, isolation, and deployment integration are complete. `README.md:83–101,159–190,232–238` already states several of these obligations more accurately than its comparison matrix.

The immediate adopter is a staff/principal backend engineer responsible for a repeated dashboard aggregation over Postgres, with an identified query and measured read pressure, integer/Decimal inputs, and the ability to supply consistent CDC evidence. The economic buyer is their engineering manager/CTO. Start with one database, one application, one admitted query family and a shadow comparison; SQL Server and MySQL are follow-on segments after testing their actual capture/ordering contracts. Data platform teams are useful evaluators, but asking them to replace a mature streaming platform is a much larger sale. MongoDB projection adapters are not evidence of a generic document-query cache.

The wedge is two entry points: an immediate browser demonstration requiring no customer data, then a **licensed**, local static `doctor`/`normalize` assessment over redacted workload files. It is lower access risk than installing a CDC consumer; it is not zero risk, a migration executor, or proof that declared FDs hold in production. In this audit, `python -m smplcache.cli doctor examples/workload.common.json` and `python -m smplcache.cli normalize examples/ecommerce_before.json --dialect postgres --format markdown` both completed in the existing virtual environment. Doctor produced skew/conversion/index suggestions; normalize produced 3NF/BCNF tables, chase results and DDL. These commands do not demonstrate a live database performance gain.

**Distribution blocker:** [the PyPI project URL](https://pypi.org/project/smplcache/) returned 404 during this audit. The checked-in quickstart installs the repository editable, rather than from PyPI (`README.md:49–77`; project version/entry point in `pyproject.toml:5–31`). Do not advertise `pip install smplcache` as a working public install until a release and clean-environment install are verified. More fundamentally, `LICENSE:18–46` grants a personal, thirty-day inspection/test-suite evaluation and prohibits commercial/internal-business use, modification and redistribution without a separate agreement. A permanently free CLI, developer modification rights, or unrestricted commercial evaluation are **proposed offers**, not current rights. Choose and document a separate CLI grant/evaluation agreement before that funnel launches; this report does not change the license.

### Live observations and trust defects

Read-only browser inspection visited [the live landing page](https://smplcache.anomalon.com/), [the walkthrough](https://smplcache.anomalon.com/lab/?scenario=customers_and_regions&seed=42&size=1000&step=2), and [Anomalon](https://anomalon.com/). One ordinary landing-page change button was exercised, followed by its walkthrough link. No customer data, hostile payloads, load test, purchase, or publication was submitted.

| Observation / source | What it proves | Product action |
| --- | --- | --- |
| First visit showed Render's application-loading/waking interstitial. A later reload loaded the page. `render.yaml:1–16` selects the free plan. | A cold-start interruption was observed once; no uptime percentage or exact spin-up duration is established. | Keep the brochure/intro static; move API compute to a service selected for the required availability. Explain pending states; do not lose the visitor to an unexplained interstitial. |
| Landing-page change 2 displayed old $100 → new $125, delta +$25, answer $27,092 → $27,117, and zero modeled SmplCache queries. | The client simulation is understandable and its arithmetic is visible. It does not prove a database query ran at that click. | Label it **“Illustrated example”** and link to the server trace, or render the server's actual cached result and oracle comparison. |
| Loaded `/lab/` step 2 displayed 3 oracle checks/3 verification queries, 0 mismatches, baseline 2 queries, SmplCache 0 queries, one KEEP and one FIX. Footer `commit: 2b8e97ae48a2`; hash `5a890354e82741ea9f18c2263a9df375022289eb70f5f5e5837f3e62c4b6851e`. | A seeded server trace at the expected commit was rendered, with policy and verifier work separated. This is one synthetic run, not a throughput benchmark or production guarantee. | Preserve the scope sentence and query log. Put the explanation before the counters. |
| While the trace was pending, `/lab/` showed green “0 mismatches in 1 checked boundaries,” $0 totals and `commit: unavailable`. It later loaded successfully. `main.ts:getActiveCounters:247–268`, `renderApp:463–499,578–607`. | The loading UI can assert a verification before a run exists. | Render “Loading verification…” with neutral styling, 0 checks and disabled run/download controls until a matching run exists. |
| Parent site already has a SmplCache card in Tools, separate from Research and programs. | Cross-promotion exists; a new brand hierarchy is unnecessary. | Improve the existing card and add a practical “Database tools” grouping if user demand supports it. |

Source corrections that matter more than cosmetic polish:

1. **The default `/` page does not call the engine at all.** `onepane.ts:160–165` computes `truth(s)` from fixed totals and flags; `apply:354–505` uses that result as the repaired cache; default initialization `750–764` stays local. Non-default seeds can fetch initial totals (`517–549`). In the remote path, `600–626` puts `oracle_result_cents` in both displayed answer columns and prints a checkmark. The landing claim “Every result is checked against the database” (`onepane.html:201`, `onepane.ts:321`) overstates both modes. Use explicit illustration labeling now; a subsequent engine-backed implementation must compare `smplcache_result_cents` with `oracle_result_cents` and respect `stale_value_withheld`/mismatch.
2. **Replay loses local click history.** Buttons can be used in arbitrary order (`onepane.ts:354–375,725–731`), but the URL stores only the last `step` (`509–514`). Reload applies only that one local step (`755–757`). Clicking 2 then 3 and reloading step 3 can therefore produce a different total. Choose one contract: cumulative sequential steps matching `/lab/`, or encode an ordered change list. Rename current “record” to “example snapshot” until replay fidelity is repaired and tested.
3. **The live competitor matrix overclaims.** `onepane.html:208–263`, `main.ts:1098–1155`, `README.md:38–45` equate all Redis use with unconditional flushes, call streaming state unbounded, and imply every IVM deployment requires a cluster. [Redis cache-aside documentation](https://redis.io/docs/latest/develop/use-cases/cache-aside/) describes an application-managed invalidation pattern; it is not a universal statement about all Redis integrations. [ReadySet's official configuration](https://readyset.io/docs/reference/config-options) documents standalone deployment and memory-limit eviction for partial materializations. Replace universal claims with the scoped matrix below. “O(1)” lookup/arithmetic does not describe dimension fanout, copy cost, total state, network latency, or a full rebuild.
4. **Copy acknowledgements can be false.** `onepane.ts:711–723` updates “Copied record” before clipboard completion and suppresses failure. `main.ts:335–344,431–439` similarly needs success/failure semantics. Await `navigator.clipboard.writeText`, show success only on resolution, and expose a selectable fallback on rejection.
5. **Requests can race and failed normalization can look like endless computation.** `main.ts:154–234` has no abort/request-generation check; `fetchNormalize` silently ignores non-2xx/error and leaves a previous result or the evaluating placeholder (`1011–1014`). Cancel older requests, bind a response to `{scenario,seed,size,cap}` or `{preset,dialect}`, clear obsolete results, and render a retryable error. Never label a previous result as the current selection.

### CSS audit and exact application route

The supplied prompt's `#f6f4ef / #12161c / #1e5f74` palette is not the current palette. `anomalon.css:10–26` and inline `onepane.html:12–19` use `#fbfbf9 / #15202c / #12706c`. Keep the established paper/teal design system. The live desktop layout is clean, restrained, and legible, with visible old/new arithmetic and a direct mutation choice. Its information density and promotional path need work.

All 224 lines of `anomalon.css` and 850 lines of `styles.css` were inspected. This contiguous coverage map identifies what to retain and what to change; a line range without a defect is not a claim of browser conformance.

| File / complete line coverage | Assessment and precise recommendation |
| --- | --- |
| `anomalon.css:1–46` | Shared tokens and font fallbacks are coherent; the Google Fonts import is a network/privacy/CSP dependency. Self-host licensed font files or keep system fallbacks; do not count external font availability as guaranteed. Root page duplicates palette tokens, creating drift. |
| `anomalon.css:47–89` | Semantic heading/reset and safe-area header are useful. `:focus-visible` relies on box-shadow; add an outline for forced-colors. Small navigation fonts and a hidden mobile nav require a working toggle on pages that use it. SmplCache uses the separate inline-nav override. |
| `anomalon.css:90–118` | Footer/container width and responsive two-to-one tool grid support the parent brand well. Existing card whole-link pattern is a suitable cross-promotion target. Retain it. |
| `anomalon.css:119–160` | Primary button contrast and coarse-pointer 44px height are good. Local `.btn` controls do not inherit that height. Chips convey a textual label as well as color; keep both. |
| `anomalon.css:161–176` | Scroll containers and tabular numerals are useful. Add visible keyboard focus to scroll regions through markup `tabindex="0"`; CSS cannot make a region focusable. Reduced-motion support exists. |
| `anomalon.css:177–224` | Research/docs structure belongs in documentation, not the first product interaction. Sticky sidebar/mobile details patterns are reasonable; full assistive-technology validation was not performed. |
| `styles.css:1–80` | Local token aliases preserve consistency. Global `overflow-x:hidden` can conceal layout defects; use contained table scroll and verify width rather than hiding evidence. |
| `styles.css:81–143` | Legacy header/brand selectors partly duplicate the actual shared-header markup. Remove only after a selector-use audit; a CSS file's existence is not proof every selector is active. |
| `styles.css:144–234` | Hero is clear but has seven competing actions in `main.ts:544–565`. Keep Run/Step as primary/secondary, move export/copy/SQL to inspector utilities. Increase touch targets and copy line height; preserve teal primary. |
| `styles.css:235–300` | Five equal-ish metric cards overload first use. Keep verifier scope prominent, then recomputations and source queries; explain that verifier reads are excluded from policy counts. Green must depend on a loaded run, not CSS alone. |
| `styles.css:301–407` | Flexible controls and state styling work; many pills remain small and the `role=tab` widgets need proper tabpanel/keyboard behavior in TS. CSS supplies targets/focus but cannot implement arrow/Home/End navigation or focus restoration. |
| `styles.css:408–483` | Responsive grid and minimum-width guards are good. Decision badges have useful labels; root KEEP/REREAD colors differ from lab. Unify meanings with explicit text and a stable color map. `badge-keep` at `main.ts:1005` is undefined; add it as an alias or fix that class. |
| `styles.css:484–546` | Diff boxes should preserve JSON whitespace (`main.ts:749–760` emits a div). Use `white-space:pre-wrap` and separate old/new headings. Increase metadata from 11–12px where it is essential. |
| `styles.css:547–655` | Side-by-side values/bar charts work; color alone cannot signal changed/withheld states. Keep readable values and reason text. Root `.wrap` also applies to `td.wrap`; scope the main wrapper or reset the table cell. |
| `styles.css:656–739` | Numeric metrics and sample rows are useful evidence. Tiny 10.9–11.2px headers/notes are dense. Increase important labels to at least 12px, retain horizontal scroll for genuine tables. |
| `styles.css:740–801` | Inspector supports progressive disclosure; move expert actions here. Add `aria-live="polite"` to a stable result-summary node, not the whole frequently replaced app. |
| `styles.css:802–850` | Reduced motion and grid collapse exist. Inline-nav comment says two links but live markup has three. Add wrapping/height allowance at narrow widths. Desktop screenshots were inspected; viewport override did not yield a reliable mobile SmplCache screenshot, so this review does not claim mobile QA passed. |
| `onepane.html:21–126` | The inline root stylesheet, not `styles.css`, controls `/`. Current 11–13px compact text and 7px section gap suit a dense lab but undersell a landing page. Add introductory CTA/install area, explain model vs engine, and contain the six-column matrix. `.done` opacity .55 reduces ordinary text contrast without setting `disabled`. |

Computed WCAG relative-luminance ratios from the actual hex colors: muted `#66717d` on `#fbfbf9` ≈4.80:1; white on accent `#12706c` ≈5.90:1; success `#1f7a4a` on `#e1f1e7` ≈4.55:1; warning `#8a5a00` on `#f7ecd2` ≈5.05:1. These individual pairs support normal-text contrast; they do not certify the page, opacity states, focus, or dark mode. Blending ink at .55 opacity over paper gives ≈3.71:1. Preserve text contrast for completed controls instead of dimming their entire subtree.

**Complete drop-in override:** [product-upgrades.css](product-upgrades.css) contains all rules for hero, move badges, diff/arithmetic, matrix, CTA, mobile wrapping, reduced motion and forced colors. No preprocessor or new dependency is required. For `/lab/`, append its contents after `styles.css` (or concatenate after local CSS in `build.mjs:45–52`). For `/`, append its contents at the end of the existing inline `<style>` in `onepane.html`, after line 126 and before `</style>`; putting it only in `styles.css` will not affect `/` (`build.mjs:89–108`). Do not replace the shared stylesheet. The new CTA/install selectors are paired with complete markup in [product-markup.html](product-markup.html); all other selectors correspond to existing markup. These are review artifacts, not applied production changes. Browser QA at 320/390/768/1280px, 200% zoom, keyboard, screen reader, forced colors and a slow/failed API is a release gate before calling the upgrade production-verified.

The CSS is not a fix for false evidence. The matching TS status change must use `state.loading || !run` as a neutral state before computing verified status. Set `run=null` at the start of a new configuration request or explicitly mark the previous run; use an `AbortController` plus request generation so late responses cannot overwrite a newer selection. Initialize fallback oracle counts to 0. Disable playback/copy/download until the selected run has loaded. Add API/error/loading browser tests, because successful-path screenshots cannot catch this defect reliably.

### Honest comparison matrix: replacement copy

Use this table in place of the current six-column universal-ranking matrix. The qualifier is part of the copy, not an optional footnote.

> Architecture choices for a repeated SQL result. These are patterns, not measured vendor benchmarks. Product behavior varies by query, configuration and deployment.

| Question | Application-managed cache-aside | Native materialized/indexed views | Streaming/incremental query systems | SmplCache today |
| --- | --- | --- | --- | --- |
| Who decides when a result changes? | Application invalidation and/or TTL policy | Database refresh/maintenance mechanism | Supported query dataflow/replication mechanism | Dependency/evidence checks for admitted shapes |
| Can this result change incrementally? | Possible with application-specific logic | Depends on database and view type | Yes for supported queries/configurations | Yes for supported aggregates/joins when evidence and state suffice |
| What state is retained? | Keys/values and application metadata | Database-managed structures | System-managed state; limits/eviction depend on product | Output groups plus auxiliary rows, indexes, tombstones and frequency metadata; auxiliary row cap is not a total RAM cap |
| What happens if required change evidence is missing? | Integration must define its policy | Database-specific | Source/product-specific | Refuse repair and invalidate; integration must withhold/rebuild at a consistent boundary |
| Schema advice | Separate tools or application work | Database tooling | Product-specific tooling | Declared-FD normalization, chase checks and advisory DDL |
| Best evaluation | Measure your app policy | Measure write/refresh cost and SQL coverage | Measure supported-query freshness/resource behavior | Replay the real workload, compare with source SQL, test refusal/recovery and memory |

### Ready-to-ship copy

#### Landing page `/`: ship now after correcting illustration labeling

**Eyebrow:** SQL cache maintenance, with an explanation for each move.

**Headline:** See which writes need a reread. Repair the ones with enough evidence.

**Subheadline:** SmplCache is a Python library and CLI for a declared SQL fragment. It can keep an unaffected cached answer, apply a supported delta, or refuse repair when required change evidence is missing. Explore the example, then inspect a seeded engine trace checked against SQLite.

**Primary CTA:** Try the illustrated changes

**Secondary CTA:** Open the verified walkthrough → `/lab/`

**Disclosure beside the example:** This front-page example models four changes in your browser. The full walkthrough runs the Python engine on seeded data and shows separate SQLite verification queries. Neither is a production benchmark.

**Three move cards:**

- **KEEP — the answer is unaffected.** For example, the changed delivery-note column is outside this query's dependency set. No repair or database reread is needed for that event.
- **FIX IN PLACE — the evidence supports a delta.** For the demonstrated paid order, $125 − $100 = +$25. With the required row images and join state present, add that delta to the cached group.
- **REREAD — refuse an unsupported repair.** If the old amount or necessary join evidence is absent, invalidate the affected answer. A valid integration withholds it until a consistent source rebuild succeeds.

**CLI hook:** “Inspect a workload before connecting a change stream. `smplcache doctor` flags workload risks; `smplcache normalize` checks declared dependencies and emits reviewable decomposition DDL. Request a licensed evaluation to try the CLI on your own files.”

**Current install panel title:** “Explore the source and request a CLI evaluation.”

**Current install panel body:** “Source is available for inspection under a restricted proprietary license. Commercial/internal-business evaluation and CLI use require the appropriate written permission. The repository's example commands are shown below; installation and generated DDL need review before use.”

```sh
## In a licensed evaluation checkout, from the repository root:
python -m pip install -e .
smplcache doctor examples/workload.common.json
smplcache normalize examples/ecommerce_before.json --dialect postgres --format markdown
```

**Requested “Install in 30 seconds” release variant — HOLD until PyPI and license gates pass:**

Panel title: “Install the CLI. Start with the included examples.” Do not promise a thirty-second install without a measured clean-environment result. Publish these exact commands only when that distribution exists, its license grants the described use, and the example files are available in the instructed checkout/download:

```sh
python -m pip install smplcache
## From the downloaded examples directory's parent:
smplcache doctor examples/workload.common.json
smplcache normalize examples/ecommerce_before.json --dialect postgres --format markdown
```

`pip install smplcache` alone does not install repository example paths as a documented working directory. Either package a `smplcache init-example` command and verify it, or provide an examples archive and explicit path instructions before replacing the current block.

**Bottom CTA:** “Have one expensive query and a representative change sample? Start with a bounded workload assessment.” Button **Request a licensed evaluation** → `https://anomalon.com/contact/`; secondary **Inspect the source and tests** → `https://github.com/dbccpage/smplcache`. Supporting text: “Agree on query coverage, source semantics, verification and recovery criteria before a production pilot.”

#### Interactive Lab `/lab/`

> **Start here:** Choose **Step through** to see one committed change at a time, or **Run the 60-second demo** to play the recorded boundaries. Watch the old/new row evidence, the move, and the arithmetic. Then choose **Missing evidence** or **Remove required evidence** to see when repair is refused.
>
> **What the SQLite counter means:** The server independently reruns the scenario SQL in SQLite to check the cached answer at each recorded boundary, including initialization. Those verification reads are shown separately and excluded from both policies' query counts. “0 mismatches” applies to this seeded scenario and checked boundaries; it is not a guarantee for your workload. A three-table rebuild can cost three source reads even when the baseline runs one SQL query.

Place this before the evidence strip (`main.ts:578`). After a failed API request: “We couldn't load a verified run. Retry, or explore the illustrated example. No verification result is available for this selection.” Keep the status neutral and the selected scenario visible.

#### `anomalon.com` existing feature card

**Title:** SmplCache — inspectable SQL cache maintenance

**Two-sentence summary:** “See when a cached SQL answer can stay, change by a supported delta, or require a reread. Explore a seeded walkthrough with SQLite checks, then inspect the Python engine and its declared limits.”

**CTA:** Explore SmplCache → `https://smplcache.anomalon.com/`

Use the existing `.an-tool` card in Tools, retain the separate Research and programs section, and add a short “Prototype · restricted evaluation license” label. Link mathematical background from the product's evidence panel; do not require Theorem 7/topology vocabulary to understand the first click. The parent feature should lead to the practical demonstration, not imply the research program independently certifies deployments.

#### Launch drafts (not posted)

These can promote the browser lab/source today after the trust-copy fixes. They deliberately omit a working PyPI install, open-source licensing, universal performance superiority, customer logos, revenue and production guarantees. Review each community's current self-promotion rules immediately before posting; eligibility and format are not established by this draft.

**Show HN title:** “Show HN: SmplCache — inspect why a SQL cache keeps, repairs, or rereads”

**Submission URL:** `https://smplcache.anomalon.com/`

**Maker comment:** “I'm building SmplCache, a Python cache-maintenance engine and schema/workload CLI. For its admitted SQL fragment, it checks query dependencies and change evidence before choosing KEEP, FIX IN PLACE or REREAD. The browser example makes the arithmetic visible; `/lab/` runs seeded Python scenarios and shows independent SQLite checks, refusal reasons and source-query counts. Missing evidence is an explicit reason to invalidate, not a reason to assume a delta. Source and tests are inspectable under a restricted proprietary evaluation license. Durable stream recovery and production concurrency remain integration work. I'd value examples of queries and change-stream constraints that make this boundary useful—or rule it out.”

**r/PostgreSQL title:** “A small SQL-cache maintenance lab: irrelevant writes, complete deltas, and missing old values”

**Body:** “Disclosure: I built SmplCache. I'm exploring repeated dashboard aggregations where invalidating on every table write does unnecessary work. The lab contrasts a table-flush baseline with dependency checks and evidence-dependent repairs, and shows the SQL oracle's verification reads separately. It does not claim arbitrary Postgres SQL or a ready-made production logical-replication service. The front page is an illustration; `/lab/` runs seeded engine scenarios. Which CDC/snapshot boundary failure would you require a pilot to demonstrate first? Demo: https://smplcache.anomalon.com/ · source/license: https://github.com/dbccpage/smplcache.”

**r/Python title:** “I built an inspectable Python SQL-cache engine with explicit refusal paths”

**Body:** “Disclosure: author here. SmplCache uses SQL-shape admission, before/after evidence, aggregate state and bounded join lookup rows to choose whether a cached result can be kept or changed—or must be reread. The public lab exposes the reason and arithmetic; the repository includes property/oracle tests and a schema-normalization CLI. This is restricted proprietary source-available software, not an open-source release. I'm seeking feedback on the proposed integration contract and developer ergonomics before production pilots. Demo and limits: https://smplcache.anomalon.com/ · https://github.com/dbccpage/smplcache.”

**r/Database title:** “Inspecting the boundary between incremental SQL-cache repair and safe invalidation”

**Body:** “Disclosure: I built the prototype. SmplCache is exploring an embedded alternative for a limited query fragment: check dependencies, retain auxiliary join rows within a row budget, repair supported changes, and refuse when evidence is absent or evicted. It also emits normalization/chase/DDL reports from declared functional dependencies. I'm looking for workload-level counterexamples and design-partner evaluation criteria, not claiming to replace mature IVM systems or automate safe migrations. The seeded lab and source are at https://smplcache.anomalon.com/ and https://github.com/dbccpage/smplcache; evaluation rights are restricted by the license.”

**LinkedIn post:** “Repeated dashboard queries can pay for rereads after writes that do not affect their answer. I'm building SmplCache to make that decision inspectable: KEEP an unaffected result, FIX IN PLACE when evidence supports a delta, or REREAD when it doesn't. The lab shows the row evidence, arithmetic and separate SQLite verification queries on seeded data. It is a bounded prototype with a restricted evaluation license; production recovery and concurrency need integration validation. I'm looking for a few teams willing to start with a scoped, licensed workload assessment. Explore: https://smplcache.anomalon.com/.”

**X thread, five posts:**

1. “I built SmplCache to inspect a SQL-cache decision: KEEP an unaffected answer, FIX IN PLACE with sufficient change evidence, or REREAD when repair isn't supported. Try the browser example: https://smplcache.anomalon.com/”
2. “The key example is small: old $100 → new $125, so +$25 to the supported cached group. If the old amount is missing, that arithmetic isn't justified. The integration must invalidate and rebuild.”
3. “The full /lab/ runs seeded Python scenarios and checks results with SQLite. Verification reads are counted separately. Demo query counts describe those scenarios, not a production speedup.”
4. “The Python source also includes bounded join lookup rows and a doctor/normalizer CLI. Supported SQL and recovery contracts are explicit. Source is inspectable under a restricted proprietary evaluation license: https://github.com/dbccpage/smplcache”
5. “Seeking a few scoped workload evaluations: one expensive query, representative changes, and agreed correctness/recovery criteria. Contact: https://anomalon.com/contact/ . I'd welcome examples that expose a limit before a deployment does.”

### Weeks 1–24: release plan with gates

Weeks are relative to approval of the plan, not claims that the dates or funding already exist. The commercial lead owns partner recruitment/contracts; Jeremy owns the technical evidence and joins only the calls needed to understand a workload. A gate failure moves the dependent release; it does not justify silently lowering the evidence bar.

| Week | Deliverable and owner | Gate / measurable evidence |
| --- | --- | --- |
| 1 | Product + Jeremy correct illustration, competitor, loading and replay claims; security owner bounds public compute. | Root/lab distinction and no-green-before-result browser tests; security release checklist passes. |
| 2 | Commercial lead + counsel define CLI/evaluation permissions and a one-page partner offer. | Written rights align with actual LICENSE; no “free/open-source” claims without the corresponding grant. |
| 3 | Jeremy + product ship local example/doctor workflow and show generated-DDL cautions. | New licensed evaluator completes from clean checkout; elapsed time and points of failure recorded. |
| 4 | Product updates existing Anomalon card and adds lab onboarding/one primary conversion CTA. | Five moderated user sessions: at least four correctly distinguish model, engine trace and production claim. |
| 5 | Commercial lead conducts ten discovery interviews from operator networks. | Named query/CDC/latency/pain budget recorded; no customer-data collection without agreement. |
| 6 | Technical lead defines replay intake, redaction, query-support report and benchmark protocol. | Reproduce one partner-like workload locally; explicit accepted/rejected SQL inventory. |
| 7 | Commercial lead signs two diagnostic evaluations under the defined terms. | Scope, owner, fixed deliverable, data permissions and success criteria signed. |
| 8 | Jeremy completes the first static assessments; commercial lead presents findings. | Advisor recommendations separated from measured gains; DDL remains review-only. |
| 9 | Engineering packages a versioned wheel/sdist and documented examples workflow. | Clean Windows/Linux environment install, CLI smoke and license-metadata checks pass. |
| 10 | Release owner publishes to the chosen registry after owner approval and changes install copy. | Verify `pip install smplcache` resolves the intended package/version and documented examples are obtainable. |
| 11 | Engineering supplies one source/store integration recipe and a shadow-only pilot harness. | Source SQL oracle comparison at agreed boundaries, error/rebuild behavior and secret handling tested. |
| 12 | Commercial lead starts one partner shadow pilot; Jeremy handles technical review. | No customer serving path depends on the prototype; telemetry contains no raw sensitive rows. |
| 13 | Engineering validates checkpoint, duplicate/out-of-order and source-restart handling. | Kill/reconnect/replay fault evidence for the supported pilot integration. |
| 14 | Engineering validates concurrent rebuild fencing and tenant/security key separation. | Race/isolation tests exercise the real chosen source and store. |
| 15 | Partner engineer + Jeremy run agreed load/soak/memory tests. | Publish actual workload, hardware, version, source semantics, tail latency and full-memory accounting. |
| 16 | Commercial lead quotes bounded production licensing/support to qualified partners. | No SLA until staffing, on-call and dependencies can support it; price tested by signed intent/payment. |
| 17 | Engineering expands only the highest-demand query/integration gap. | Extension has oracle and refusal tests; existing supported fragment unchanged unless explicitly versioned. |
| 18 | Commercial lead negotiates first limited production pilot with rollback. | Security/recovery/load gates plus partner approval; support window and termination criteria explicit. |
| 19 | Product documents one permitted case study. | Customer consent; before/after measurements and counterfactual policy disclosed. |
| 20 | Product runs the prepared community launch and release announcement. | Current rules checked; public install/license/support copy matches actual product. |
| 21 | Engineering + commercial lead assess repeatability across a second independent partner. | Integration time, support hours and paid conversion tracked; not just demo traffic. |
| 22 | Product tests a managed-sidecar/control-plane concept with explicit data boundaries. | At least three qualified buyer interviews and a cost/security design; no premature cloud SLA. |
| 23 | Finance/commercial lead review paid retention, support burden, pipeline and margin. | Document continue/pivot/partner criteria; compare paid production demand with assessment-only demand. |
| 24 | Founders select license business, funded hardening, managed pilot, or strategic partner path. | Commercial commitments plus production evidence justify the choice; a cloud offering ships only after its operational gates pass. |

The success metric is a paid, reproducible workload outcome with bounded support cost. Track funnel stages separately: visits → lab completed → licensed diagnostic → shadow pilot → production contract → retention. Do not count a GitHub star, downloaded wheel, a zero-mismatch demo or an unsigned strategic conversation as a paying customer.


---

## 3. Chief Information Security Officer — integrity and exposure review

Audited source: `2b8e97ae48a277488c37d71cac59d198bed0e5a0`. Live observation: **November 9, 2026, 8:16 p.m. America/New_York**. This is a source review with bounded local probes and three ordinary HTTPS GETs, not a penetration test, production stress test, certification, or proof of absence of vulnerabilities. Product source and live deployment remain unchanged. The adjacent patch files are proposed containment for review.

**Decision:** retain the public, synthetic teaching demo with stricter resource containment; do not promise crash-safe production cache correctness yet. The strongest boundary checks operate within assumptions about ordered, complete, correctly bound events. Distributed ownership, atomic durable publication, and recovery across every interruption point are different obligations. Four small file patches cannot honestly discharge all of them.

### Current controls and corrections to the prompt

* The current middleware is `_security_and_size_guard`, not `_RateLimitAndSizeMiddleware`; it checks declared length **and streamed bytes** up to 16 KiB (`demo/api/app.py:480–515`). `demo/tests/test_demo_acceptance.py:28–36,408–418` covers oversized/chunked bodies. Chunked requests do not trivially bypass the existing byte cap.
* The actual request schema allows **24 declared attributes and 32 FD strings**, not 40/60 (`demo/api/app.py:121–136`). However `_execute_normalize` unions every FD attribute into the schema without checking the effective count (`:170–182`). A local construction accepted one declared attribute and an FD adding forty others, yielding **41 effective attributes**; see [local probes](evidence/security-local-probes.json). A total body cap bounds bytes, not exponential work.
* `TuningRequestPayload.writes` reaches **2,000**, not 500; up to six section names are accepted (`demo/api/app.py:295–308`). `_execute_tuning` always runs baselines and may also run e1–e5 (`:311–388`). `sections=[]` selects the default set, rather than no work. We did not send expensive workloads to production or claim a measured outage threshold.
* The limiter stores `_hits`, not `_ip_buckets` (`demo/api/app.py:428–449`). It has a lock, a per-key sliding window, no global client-key cap, and no expiry sweep of abandoned keys. A bounded local probe accumulated 5,000 keys immediately. Each inactive key remains until process exit.
* `trust_render_edge` defaults from `RENDER=true`; trusted mode reads validated `cf-connecting-ip`, explicitly ignores `X-Forwarded-For` (`demo/api/app.py:452–456,544–550,601–609`). There is no `TRUST_PROXY_HEADERS` application switch. `demo/tests/test_proxy_rate_limit.py:8–53` verifies direct/trusted branching and ignored XFF, not that every actual ingress strips attacker-supplied Cloudflare headers. That infrastructure property remains to be verified.
* `/api/runs` is a finite scenario allowlist with bounded size/steps and `extra='forbid'`, not an arbitrary SQL execution endpoint (`demo/api/app.py:391–425,599–630`; `demo/scenarios/runner.py:43–44`). `/api/normalize` and tuning DDL input parse/generate metadata; this app does not submit caller SQL to a customer database.
* Static serving resolves requested paths and checks containment before returning a file (`demo/api/app.py:672–689`). This is positive traversal protection. No demonstrated path-traversal finding is asserted. Unknown routes returning the SPA are a routing/observability choice, not evidence of remote file disclosure.

### Findings, exploit conditions, and disposition

Severity refers to the stated deployment/use condition. A high production-library integrity issue is not an assertion that the synthetic demo currently corrupts a customer's database.

| ID | Severity / condition | Evidence and mechanism | Today / production gate |
|---|---|---|---|
| SEC-01 | **High**, anonymous public computational endpoints | Effective FD attributes escape the declared-list cap; `candidate_keys` enumerates subsets (`normal_forms.py:227–275`), FD projection explicitly enumerates every nonempty subset (`:572–596`), and synthesis/decomposition call projection repeatedly (`:650–654,777–795`). Threads and eight concurrent runs do not bound total compute/queued waiters (`app.py:468,556–558,593–595,628–629`). | App patch removes caller-defined public normalizer inputs and disables public tuning; two fail-fast worker slots. Re-enable only in killable isolated workers with tested CPU/memory/output budgets and a bounded queue. |
| SEC-02 | **Medium**, many distinct clients or a header-trusting exposed ingress | `_ProcessRateLimiter._hits` grows across distinct keys without global expiry/cap (`app.py:433–449`); rate limits multiply across workers/replicas. Header spoofability depends on actual edge overwrite and origin reachability. | Patch caps client state at 4,096, sweeps expired entries on saturation, refuses new keys when full, defaults to transport-peer identity, and runs one worker. Distributed ingress limiting remains required. |
| SEC-03 | **Medium**, slow/request-flood clients | Body byte cap has no elapsed receive deadline (`app.py:498–509`); semaphore waiters can accumulate before execution; cancellation of a `to_thread` await does not terminate its Python thread. | Patch adds a five-second body deadline, limits uvicorn connections, and acquires execution slots without queuing. Worker slot is released by the worker, not by HTTP cancellation. Network volumetric protection remains an edge responsibility. |
| SEC-04 | **High**, production Redis cache across failure/concurrency | Redis value mutation, readback, receipt write, and watermark advance are separate operations (`store_adapter.py:354–427,680–705,722–731`). Readback does not make these writes atomic or fence an old writer. | **Unresolved release blocker**. Single fenced owner per stream/shape; atomic value+receipt+checkpoint publication; invalidate/bypass on mismatch/recovery. See protocol below. |
| SEC-05 | **High**, restart or reordered/partitioned production CDC | `WalStreamProcessor` persists watermark separately, restores no aggregate/join data automatically, and skips records at/below watermark (`debezium.py:885–915,921–959,1734–1757`). `checkpoint_state()` deliberately excludes active transactions; it does export schema/dedup information. | **Unresolved release blocker**. Durable whole-generation snapshot with position and lineage, restart rebuild before serving, ordered per-stream replay, source acknowledgement only after durable publication. |
| SEC-06 | **High**, durable substrate crash or concurrent rebuild | Row write is committed at `substrate.py:485–486`, then `set_watermark()` separately commits (`:174–192,490–496`); joins read tables sequentially and mutate runtime objects (`:837–866,883–901`). A crash between commits or non-snapshot reads under concurrent writers can detach state from position. | **Unresolved release blocker**. Transactional row+position commit, snapshot isolation/fence for rebuild, generation CAS at publish, replay after snapshot position. Do not run mutable pool/rebuild concurrently without ownership serialization. |
| SEC-07 | **Medium**, caller-defined identifiers/types whose DDL is later executed | Names are sanitized, so punctuation alone is **not** established SQL injection (`normal_forms.py:1068–1074`). But explicit `column_types[col]` is returned verbatim (`:1082–1090`) and concatenated into DDL (`:1230–1233`); local probe emits `INTEGER); DROP TABLE victim; --`. Sanitization can also collide distinct table/column names. API does not accept column_types, so this is a downstream library/CLI integration issue, not a demonstrated unauthenticated SQL execution path. | Normal-forms patch rejects non-identifier names, case-fold collisions, unknown FD attributes, and non-allowlisted type syntax. Generated DDL still needs dialect validation and human-reviewed migration; never autoexecute an upload. |
| SEC-08 | **Medium**, loss of browser defense in depth | Live SmplCache `/` lacked CSP, HSTS, Permissions-Policy and COOP; it had nosniff and DENY. Source only sets the latter two (`app.py:510–515`). Missing CSP is not proof of XSS. | App patch supplies response security headers and script hashes for the existing inline build. Styles retain `unsafe-inline` because existing templates use inline styles. Browser verification and CSP reporting remain rollout gates. |
| SEC-09 | **Medium**, container compromise blast radius | Docker runtime uses Python slim and no `USER`, shell CMD does not `exec` uvicorn (`Dockerfile:11–30`). Native `runtime: python` in `render.yaml:4` means this does **not** prove the live service runs this Dockerfile as root. | Docker patch adds a non-root account, root-owned application files, `exec`, fixed worker count and connection limits; separate runtime policy below supplies read-only rootfs/caps. Native Render process-user policy was not audited. |
| SEC-10 | **Medium availability**, production expectations on a free demo plan | Blueprint explicitly declares free service (`render.yaml:1–16`), no durable telemetry store. Local limiter and synthetic runs disappear on process restart. | Proposed paid compute plan and CI-gated deploys; this neither creates durable logs nor HA. Export operational metrics/logs to durable storage and test retention/restore before promising an SLA. |
| SEC-11 | **Medium availability**, sustained distinct join evictions | `total_tombstones()` counts PK tombstones only (`join.py:901–902`); FK eviction marker sets add keys without that budget (`:949–970`). Engineering's bounded probe demonstrates growth despite `max_tombstones=1`. | **Unresolved release blocker**. Budget all safety metadata; when full, latch relation/query invalidation, stop adding markers, and rebuild under a fresh generation. Never discard markers and continue claiming a complete state. |
| SEC-12 | **High integrity**, CLI stream fallback after incomplete events | CLI invalidation callbacks rebuild from startup `tables` (`cli.py:2456–2494`), while the event loop does not advance those snapshots (`:2504–2509`). Engineering reproduced an incomplete update yielding initial total 100 instead of current source total 200. | **Unresolved release blocker**. Feed the ordered transactionally updated substrate, or disable automatic recovery and withhold the result until an authoritative reread. Four requested files do not include this owning path. |
| SEC-13 | **Medium integrity**, conflicting tenant/schema identity | Substrate `_quote_ident` rewrites punctuation to underscores (`substrate.py:49–53`); e.g. namespace punctuation is not retained as SQL namespace syntax. Distinct logical names can collide if applications treat this synthetic adapter as a general namespaced database mirror. | **Unresolved production integration gate**. Maintain a collision-free registered identifier mapping or dialect-aware quoting of explicit name parts. Reject ambiguous registrations; never silently merge tenant schemas. The normal-forms patch addresses its own names, not substrate names. |
| SEC-14 | **High integrity**, admitted exact values or typed group keys serialized to output stores | `_serialize_cache_values` converts nonintegral Decimal to float and non-int/str keys to strings (`store_adapter.py:88–105`); JSON converts integer keys to strings too (`:319–328`). Engineering locally reproduced precision loss and `{1:10, "1":20}` collapsing to one key. | **Unresolved release blocker**. Versioned tagged key/value entry codec, exact Decimal strings, recursive tuple/NULL encoding, and adapter roundtrip tests. Never claim exact cross-process values from the current codec. |

Dependency drift, broad SQL parser inputs, missing dedicated secret scanning and supply-chain provenance are hardening findings below. No current CVE, exposed production credential, auth bypass to a private database, SSRF, arbitrary file write, shell execution, or active exfiltration was established. They should not be invented to complete an attack-category checklist.

### Data integrity: the concrete failure boundaries

**Redis split publication.** A successful `SET cache` followed by failed receipt persistence raises `StoreApplicationError`; that is good error propagation, but no rollback of the successful cache write occurs (`store_adapter.py:389–426`). A second owner may concurrently change the value between readback and receipt write. `set_watermark()` itself does GET/compare/SET (`:354–364`), so two owners can overwrite a newer position with an older one. Existing failure tests verify refusal to claim a success receipt (`tests/test_cdc_store_integration.py:699–712`) and interleaved repopulation is tested (`:994–1034`); these checks do not prove atomic recovery. Redis receipts have no retention/TTL policy in this adapter (`store_adapter.py:373,415`), so event volume can also drive persistent-store growth. Plan a retention horizon tied to source replay and durable checkpoint compaction, not arbitrary receipt expiry.

**Watermark ahead of runtime.** A processor can load a durable watermark (`debezium.py:900–908`) while the application constructs a fresh/empty or old aggregate. Later replay below that watermark is classified as duplicate (`:1744–1752`). That arrangement can remain wrong while individual skip decisions are internally consistent. Conversely, replay after a value write but before position commit can double-apply a delta if runtime was restored without matching dedup state. Require a matching `(source identity, timeline/partition, committed position, schema version, query hash, generation, state digest)` before serving. PostgreSQL LSN comparison is not a total ordering across independent MySQL servers, SQL Server capture instances, MongoDB resume streams, failover timelines, or partitions.

**Out-of-order events.** Skipping `position <= watermark` is safe duplicate handling only for a complete ordered replay of one stream. If event12 arrives before legitimate event11, advancing the watermark and dropping11 loses its effect. The adapter contract must forbid this, or an ordering layer must buffer/gap-detect and invalidate when continuity cannot be shown. Missing old images and schema drift already trigger conservative boundaries; those local controls cannot recover a transaction that never arrived. Transaction buffers and committed-ID sets (`debezium.py:873–883`) also need size/age budgets for very large or never-committed streams; those are library-integration risks, not reachable through the public scenario allowlist.

**Cold rebuild races.** The substrate's default database is `:memory:` (`substrate.py:116–135`); a file path is possible, so saying it can never persist would be false. Its mutable maps include column metadata and event IDs (`:145–153`). The rebuild helper fetches participating tables separately; no multi-table snapshot and live-event fencing is visible at the helper (`:837–866`). Production callers must provide that protocol rather than infer thread safety from the GIL. A mutex prevents races inside one process; it does not make an external DB snapshot and Redis publication atomic.

**What crash tests establish.** There is meaningful checkpoint/restart coverage in `tests/test_cdc_store_integration.py:3890–4298`, plus an actual child-process kill fixture. The latter manually restores runtime via pickle (`tests/test_live_containers.py:1797–1814`), writes an external runtime checkpoint after its decision steps (`:1881–1896`), and waits at an explicit kill point (`:1898–1902`). It establishes the tested boundary behavior; it does not insert arbitrary failures after each Redis command or each substrate commit. The pickle is in test support, not a demonstrated public deserialization endpoint. Do not promote the fixture into a recommendation to unpickle untrusted Redis content in production.

#### Required durable publication protocol

The implementation needs a concrete adapter contract rather than another boolean named `atomic`:

```text
1. Acquire stream ownership lease with monotonically increasing fencing token F.
2. Read an authoritative source snapshot at committed position P0.
3. Build aggregate + join auxiliary + schema metadata in a new generation G.
4. Replay whole committed transactions after P0, in source order, into G.
5. Atomically compare (owner F, expected previous position, source lineage)
   and publish (values, generation G, query/schema hashes, receipt, position P1).
6. Acknowledge source P1 only after publication is durably acknowledged.
7. Readers accept only the currently published generation with matching metadata.
8. On uncertain outcome/lease loss/digest mismatch, bypass or invalidate cache;
   recover from a consistent generation or snapshot before serving it again.
```

For Redis, a Lua script or WATCH/MULTI transaction can atomically CAS same-slot keys and publish the generation pointer; Redis Cluster keys must share a hash tag. Do not compare hexadecimal PostgreSQL LSNs lexicographically in Lua, and do not parse unrestricted 64-bit positions through a double and call them exact: normalize the source position in an exact representation and compare fixed-width components. Store immutable generations and a single atomic manifest pointer rather than mutate many visible keys in place. Distinguish command atomicity from durability under Redis persistence/failover configuration. For SQLite/DuckDB mirror state, write the row changes, per-event identities and committed position in **one transaction**, not the current pair of commits. Rebuild consistency across the source DB and Redis remains a protocol even after each local store is transactional.

Acceptance tests must inject crash/failure between every apply/readback/receipt/position step, replay same-LSN sibling events after restart, run concurrent owners with expired fencing tokens, reorder and omit events, mutate schema during rebuild, force source-retention expiry, and verify readers never expose an uncommitted or stale generation. A clean replay after a deliberate checkpoint is useful but insufficient.

### Parser, browser, credentials, and supply chain

**Parser/DDL.** `extractor.parse_sql` parses once, refuses multiple statements and non-SELECT, walks a strict AST allowlist, and refuses quoted identifiers (`extractor.py:177–226`); join parsing repeats this pattern (`:460–527`). It does not execute user-supplied SQL. There is no proven identifier-injection route there. `substrate.py:459–483` binds row values; `_format_sql_literal()` escapes single quotes (`:56–66`) for generated predicate SQL. The remaining material issues are the explicit DDL type concatenation and lossy identifier mapping described above. Treat `FunctionalDependency` input as caller assertions: the chase checks consequences of those assertions; it does not discover a production constraint's truth from arbitrary live data. The schema CLI should require a dry run and migration review.

**Browser.** Main lab rendering usually escapes API strings with `escapeHtml` (`demo/web/src/main.ts:72–80,914–955,1006–1048`). One-pane does interpolate scenario `run.sql` into `innerHTML` (`onepane.ts:582–585`) and maps scenario group names into HTML (`:607–624`); current `/api/runs` controls those names and SQL, so no attacker-controlled stored/reflected-XSS path was established. Replace these with DOM nodes/textContent before accepting custom backend content. CSP is defense in depth, not a substitute for that change. Shared CSS imports Google fonts (`anomalon.css:7`); self-host fonts for a stricter policy/privacy posture. Do not add CSP `script-src 'unsafe-inline'` merely to avoid working with this build's inline script: the supplied patch hashes the actual compiled inline script at app start.

**Credentials.** Library adapters accept client objects rather than provisioning DB roles or TLS. Tests use localhost fixture accounts/default passwords (`tests/test_live_containers.py:154–199,360–406,621–687`), and CI provisions ephemeral DB credentials (`.github/workflows/test.yml:51–93,118–130,158–184`). Those test strings are not proof of leaked live secrets. Production integration must inject secrets through a secret manager, redact DSNs/logs, require verified TLS, use read/replication roles limited to the required relations, separate Redis tenant namespaces/ACLs, and ensure cache authorization scope is part of the registered key. `security_cols` can describe a boundary; it is not an authentication/authorization system. No customer identity/credential collection was observed in the synthetic API.

**Supply chain.** Python dependencies are open lower bounds (`pyproject.toml:1–3,21–22,39–66`), CI installs from those bounds (`.github/workflows/test.yml:24–27,134–138`), and both Docker/native Render install fresh dependencies (`Dockerfile:25–26`, `render.yaml:8`). Existing `uv.lock` is not consulted by either deploy command. npm has a lockfile but Docker uses `npm install` (`Dockerfile:4–5`); the patch makes this `npm ci`. Image tags (`node:22-alpine`, `python:3.12-slim`) and Actions major tags are mutable. Create a reviewed Python3.12 deployment lock with hashes, install it in both deploy paths, pin CI Actions/base-image digests, produce an SBOM, run dependency/secret scanning with update ownership, and sign build provenance. This is required hardening; the review has not identified a vulnerable installed version and does not claim pinning alone makes dependencies safe. Do not generate the production lock from this workstation's unrelated Python3.14 environment and silently call it equivalent to CI3.12.

### Live deployment and state-loss scope

[Observed responses](evidence/live-security-observations.json) show SmplCache is currently HTTP200 through Cloudflare/Render and reports app/engine commit `2b8e97ae48a2`, matching this source snapshot. Its `/` response had nosniff/DENY but lacked the four requested additional headers. The parent `https://anomalon.com/` was HTTP200 with `Server: Vercel` and **already had HSTS** (`max-age=63072000`); CSP/Permissions/COOP were absent in that response. Do not apply the SmplCache free-plan conclusion to Anomalon's parent site. This repository does not establish its authentication, database retention, telemetry, backup, or account configuration. Inspect the parent owning project separately before making those claims or applying patches there.

Render's current documentation states free web services spin down after fifteen minutes of inactivity, lose local filesystem mutations on restarts/redeploys/spin-down, and do not support persistent disks; paid compute alone does not make local state persistent. Those are relevant availability/retention limitations for this Blueprint, not observed lost customer data. The demo recomputes synthetic runs; its local rate buckets/unsaved results reset, and there is no declared durable analytics store to protect. See [Render free-service constraints](https://render.com/docs/free). Export chosen telemetry with explicit retention, avoid storing uploaded SQL/row images in ordinary access logs, and keep the public lab stateless. A disk is not a substitute for replicated checkpoint publication or backups.

### Fix-it-today artifacts and exact application procedure

The following are unified diffs against the audited source. They are **deliberately not applied** to the product checkout or deployment. The user requested a review and copy-pasteable patches; the deliverable is reviewable code, not an unrequested infrastructure purchase or changed public API.

| Artifact | Concrete change | Coverage / remaining limit |
|---|---|---|
| [app.py patch](patches/demo__api__app.py.patch) | Preset-only public normalizer with no override fields; tuning temporarily returns 503; 30 POST requests/min per transport identity; bounded 4,096-client limiter; two worker slots with immediate busy 503; five-second body read 408; CSP script hashes, HSTS, Permissions, COOP, referrer policy; public Swagger/Redoc/OpenAPI disabled. | Contains SEC-01/02/03/08 in this single-process synthetic-demo model. It intentionally removes custom schemas, custom SQL and tuning from the public UI until isolation exists. Existing lab preset requests already send only preset_id and dialect (main.ts:217–224), and preserved preset combinations were independently verified. Header wrapper covers tested ordinary/error routes, not an asserted guarantee for every unhandled500 generated by outer server middleware. |
| [normal_forms.py patch](patches/smplcache__normal_forms.py.patch) | Strict ASCII identifier syntax, per-family/per-table case-fold collision rejection, unknown FD attribute rejection at DDL generation, allowlisted explicit SQL type syntax with bounded lengths/precision. | Contains SEC-07 output injection/collisions for this generator; does not grant general quoted-identifier support, execute migration checks, cap all library normal-form algorithms, or fix substrate mapping SEC-13. |
| [Dockerfile patch](patches/Dockerfile.patch) | npm ci, non-root process, exec uvicorn, one worker, concurrency/keepalive/shutdown limits. | Reduces SEC-09 image blast radius. Does not set host/container runtime read-only filesystem, memory/cpu policy, a pinned Python lock or a non-root native Render runtime. |
| [render.yaml patch](patches/render.yaml.patch) | Proposed `0.5c-512mb` paid compute, one worker/no Uvicorn proxy-header trust, connection limits, CI-gated deploy trigger, explicit application edge trust false. | SEC-10 availability mitigation; SEC-02 process split mitigation. Paid change requires budget approval before real deployment. Native Python runtime preserved, so Docker hardening is a separate deployment path. No disk/HA invented. |
| [Combined patch](patches/containment.patch) | All four diffs together. | `git apply --check` passed. Applying the combined patch is the supported path; application and Blueprint identity changes were designed together. |

The restrictive default identity policy intentionally aggregates users sharing a Render transport peer. It avoids claiming header authenticity, at the cost of shared30rpm throttling behind an edge. Verify ingress header overwrite and origin restrictions, then explicitly opt in to `SMPLCACHE_TRUST_RENDER_EDGE=true`, or preferably deploy edge/distributed limiting keyed by an authenticated/verified identity. A process-local bucket is never a global multi-replica abuse control.

The source's inline one-pane script requires its matching hash in CSP. The patch computes hashes from `dist/index.html` at app startup; deploy HTML/assets/app generation atomically and restart after changes. Google font stylesheet/font hosts are explicitly allowed; inline **styles**, unlike scripts, remain allowed to preserve existing templates. CSP must be browser-tested on `/` and `/lab/` before shipping. External Swagger JavaScript would be blocked by this policy, which is why documentation routes are disabled in this containment build.

```powershell
## From the audited repository root, inspect then verify; no deployment occurs.
git apply --check docs/executive_review/patches/containment.patch
.venv\Scripts\python.exe docs/executive_review/patches/validate_containment.py

## Only when electing to implement this reviewed containment:
git apply docs/executive_review/patches/containment.patch
## Preserve existing lab {preset_id, dialect} requests;
## show tuning unavailable until a worker-isolated replacement exists.
## Then run ordinary tests updated for the intentional API contract, browser checks,
## a Docker build/run check, and Render validation before deployment.
render blueprints validate render.yaml
```

The proposed plan and `autoDeployTrigger: checksPass` were checked against the current [Blueprint reference](https://render.com/docs/blueprint-spec) and [compute-plan catalog](https://render.com/docs/compute-plans). The Render Blueprint skill was used for this artifact. Markdown versions were unavailable through the retrieval tool, so the current HTML reference was read. Render CLI was not installed; no platform-aware validation or infrastructure sync occurred. Schema/CLI validation remains a deployment prerequisite, not an implied passed check.

For a separate Docker-based deployment, a concrete runtime policy is:

```sh
docker run --rm --read-only --tmpfs /tmp:rw,nosuid,nodev,noexec,size=64m \
  --cap-drop=ALL --security-opt=no-new-privileges:true \
  --memory=512m --cpus=0.5 --pids-limit=128 \
  -e PORT=8000 -e SMPLCACHE_TRUST_RENDER_EDGE=false \
  -p 127.0.0.1:8000:8000 smplcache-reviewed
```

This command is a proposed policy, not executed evidence; exercise startup/shutdown and font/CSP behavior with the actual image before adopting it. `HEALTHCHECK`, tmpfs/read-only flags, capabilities and CPU policy belong to the host/runtime deployment, not unsupported magic fields in a native Python Blueprint.

#### Immediate checklist and explicit unresolved map

1. **Contain expensive anonymous surfaces today:** apply reviewed app containment in a change branch, preserve the lab's preset request shape and show unavailable state for disabled features, keep synthetic `/api/runs`, configure ingress rate/body/connection limits. This closes public access to custom FD graphs and tuning; it does not make their algorithms polynomial.
2. **Protect browser/runtime today:** ship compatible CSP and other headers after browser QA; use non-root/read-only Docker where that is the chosen runtime; separate parent Vercel header change in its owning project. Roll out HSTS on the known HTTPS host without `includeSubDomains` assumptions.
3. **Bound resource metadata:** cap limiter keys immediately; SEC-11 FK eviction markers, CDC transaction buffers, committed-ID/receipt retention need independently tested budgets and fail-closed invalidation. No drop-oldest dedup policy without a replay horizon.
4. **Keep production integration gated:** SEC-04/05/06/12/13/14 remain open architectural/integrity work. Before these are implemented, use SmplCache in shadow comparison/evaluation and bypass on uncertainty; do not call the four-file patch production certification. Disable the CLI's misleading automatic recovery path before operational use, or supply an actual current source reread.
5. **Restore reproducibility and observability:** reviewed deploy lock/digests, secret/dependency scanning, durable redacted logs with defined retention, queue/CPU/RSS/rebuild/lag/invalidations metrics, external uptime probe, restart and rollback drill. Paid hosting removes free-plan restrictions; it does not purchase these controls automatically.

**Validation evidence:** [security-patch-validation.json](evidence/security-patch-validation.json) records clean apply-check, six preserved preset×dialect combinations, custom/override rejection, tuning503, security headers on ordinary and404 responses, oversized body413, slow-body408, 4,096-client memory cap, immediate third-job503, and four rejected unsafe/colliding DDL cases. Probes ran in a disposable copy outside the Windows sandbox after sandboxed FastAPI TestClient threads hung; baseline TestClient showed the same restriction. The successful run took about7.2seconds, including the intentional five-second slow-body check. No Docker executable/image build, browser CSP execution test, distributed abuse test, live database failure-injection suite, or Render validation was performed by this section. The orchestrator's baseline test ledger records broader repository validation separately.


---

## 4. CFO & Venture Advisor — finance and founder operating model

Review basis: repository `2b8e97ae48a277488c37d71cac59d198bed0e5a0`, reviewed November 9, 2026 (America/New_York). USD throughout. **Every sales count, price, cost allowance, financing amount, valuation and return below is a planning assumption unless identified as an externally published term.** No customer contracts, accounts, bank records, cap table, IP filing receipts, or actual pipeline were supplied. Repository technical evidence cannot establish willingness to pay.

The recommended first investment is a bounded commercialization experiment with a business owner paired with Jeremy. Jeremy owns architecture, correctness and R&D. The CEO/CRO or studio operator owns prospect qualification, follow-ups, contracting, finance, fundraising and negotiations. Hiring a business partner does not eliminate Jeremy's technical discovery conversations or approval of commitments; schedule these as two short sessions each week. Do not build the plan around Jeremy becoming an outbound salesperson.

### Existing strategy: separate aspiration from valuation evidence

`docs/SMPLCACHE_PRODUCT_DESIGN_AND_EXIT_PLAN.md:5–8,17–38,43–63` targets $250k cash by January 2027 and $5m after-tax exit proceeds. Its claims that a vendor will pay $150k–$250k, that engineering duplication costs $1.5m+, or that audits cut database load in half are hypotheses. There is no buyer bid or customer measurement in these files. Its target must not appear as forecast revenue, committed funding or appraised IP value.

The plan's roughly 97% founder retention example (`:50`) excludes a meaningful business co-founder, option pool, later dilution and SAFE interactions. A $250k post-money SAFE at an $8m cap alone represents 3.125% before later financing dilution; that calculation is not the eventual founder cap table. The suggested gross-to-net exit range also needs entity, basis, consideration, taxes and transaction structure that have not been supplied. Do not promise a net exit amount.

The data room is useful organization, not third-party diligence. `docs/ACQUIRER_DUE_DILIGENCE_DATA_ROOM.md:44–85` lists tests and a scoped claim boundary; the engineering and CISO reviews qualify its claims about exact persistence and recovery. `docs/STRATEGIC_ARCHITECTURE_REVIEW.md` is absent at this revision, so it supplies no evidence. Preserve existing historical strategy; attach this review as a dated correction.

### 30–180-day spending plan

Hosting source check: Render's current docs call legacy Starter `0.5c-512mb` and Standard `1c-2g`; old names remain referenced in the prompt. Their public search-index pricing shows $7 and $25/month respectively, but the fetched pricing page omitted its dynamic price table. **$7/$25 are budget allowances pending a dashboard quote**, not a verified account bill. Free is an evaluation choice with sleep/usage limits, not an SLA. [Compute plans](https://render.com/docs/compute-plans), [pricing](https://render.com/pricing), [free service limitations](https://render.com/docs/free).

`render.yaml:1–16` declares one free SmplCache service. It does not establish the live billing plan, DNS bill, parent Anomalon hosting, or total spend. A subdomain does not itself require purchasing a second domain. Domain/DNS figures below allocate renewals and assume no new purchase. Public-repository CI can have a low cash bill, but Linux database minutes and paid build capacity are still operational dependencies.

| Monthly cash allowance | Lean bootstrap | Funded experiment | Basis and limit |
|---|---:|---:|---|
| SmplCache hosting | $7 | $50 | One small instance vs two $25 allowances; add gateway/storage separately if selected |
| Domain / DNS allocation | $2 | $5 | Existing domain; no claim about registrar invoice |
| CI/CD overage reserve | $25 | $150 | Container suite and artifact retention; enforce spend caps |
| Benchmark instances | $100 | $1,000 | Shut down after scheduled runs; no long-lived database fleet |
| Monitoring / logs | $25 | $150 | Retention and redaction policy required |
| Legal / IP reserve | $300 | $2,000 | Contract review / prior-art advice; not a promise this buys patent prosecution |
| Books / insurance / administration | $150 | $600 | Outsourced basics; quote E&O/cyber policies before customer SLA |
| Commercial operator | $1,000 | $7,000 | Fractional screening experiment vs substantial operator commitment |
| Founder draw / living runway | $3,000 | $8,000 | Explicit cash allowance, no assertion about Jeremy's finances |
| Engineering contractor | $0 | $12,000 | Funded: one scoped systems contractor; loaded cost assumption |
| **Monthly burn** | **$4,609** | **$30,955** | Before receipts and taxes |
| **One-time setup** | **$4,000** | **$15,000** | Counsel/entity/IP/title review, contracts, initial evaluation setup |

Without founder draw, lean recurring business cash is $1,609/month; that does not make founder labor free. Delivery-cost allocations used below are included within personnel/compute budgets, not added a second time. Taxes, relocation, patent prosecution and contingent acquisition legal costs require a separate quote/reserve. Managed customer infrastructure is excluded until the product exists; charge it separately at cost plus margin.

| Horizon, 30-day model months | Lean cumulative spend including setup | Funded cumulative spend including setup |
|---|---:|---:|
| Day 30 | $8,609 | $45,955 |
| Day 60 | $13,218 | $76,910 |
| Day 90 | $17,827 | $107,865 |
| Day 180 | $31,654 | $200,730 |

These are steady monthly envelopes for comparison, not a recommendation to spend the funded envelope before money arrives. A $40k lean reserve covers the six-month $31,654 envelope plus approximately 26% buffer, assuming no revenue. A $250k funded reserve covers $200,730 plus approximately 24.5% buffer. Releasing all funded hiring on day one would be premature; use the milestone gates below.

### License-compatible packaging and prices to test

`LICENSE:18–45` permits narrowly defined personal/academic/pre-acquisition inspection and test execution for at most 30 days; it prohibits commercial/staging/internal operational use and derivatives without a signed license. It does **not** currently grant a general free commercial CLI, indefinite single-node evaluation, or open-source distribution right. `pyproject.toml:5–20` identifies v0.1.0 and proprietary licensing. Product review found the public PyPI project URL returned 404. Do not sell the nonexistent hosted tier or advertise `pip install smplcache` as available today.

| Offer | Proposed price / unit | Deliverable / buyer | Prerequisite |
|---|---:|---|---|
| Today: source inspection and included tests | $0, existing narrow 30-day grant | Individual evaluator | Existing LICENSE; no expanded rights implied |
| Proposed local doctor / normalizer wedge | $0 | Offline JSON schema/workload diagnostics; no production connection | Owner-approved separate CLI license permitting intended business evaluation/distribution; documented FD/DDL limits |
| Signed design evaluation | $0 for 30 days or credited fixed fee | One nonproduction workload, named technical sponsor | Written enterprise evaluation grant, no uptime promise |
| Fixed-scope workload/schema audit | $5,000 | Up to 20 queries, declared FDs, redacted trace, admission report and recommendations | Written services agreement; customer reviews DDL, no savings guarantee |
| Production commercial license | $12,000/year per logical source cluster | Up to 3 HA nodes, one CDC ownership domain, business-hours support | Recovery, correctness and security gates passed; written terms |
| Enterprise | $30,000/year floor | Up to 3 clusters, security review and negotiated response targets | Quote additional clusters; incident coverage budgeted; no unstaffed 24/7 SLA |
| Future managed sidecar | $1,500/month base plus provisioned compute/storage and excess workload | Dedicated tenant deployment and operational ownership | Prototype, tenancy, metering, SRE coverage, backup/restore and DPA; no current availability |

Choose cluster-based rather than per-core pricing initially so autoscaling and standby nodes do not create billing ambiguity. Define a cluster as one logical authoritative source and a contracted write/query budget; additional regions/independent sources are separately scoped. Do not charge solely per repaired event: penalizing successful repair makes buyer incentives worse. Prices are interview anchors, not market-clearing evidence. Anomalon should separately account SmplCache revenue, costs and IP; no assumption that unrelated research funds it.

### Pipeline, revenue and expected return

Model inputs: audit $5k cash on completed delivery; license $12k annual cash paid at activation, no renewals/churn within 180 days; no cloud revenue, grant award, SAFE, acquisition or exclusivity fee. A qualified opportunity has a named sponsor, admissible workload, budget owner, and a next evaluation date. Design partners are a subset of relationship activity; partner and opportunity counts are cumulative and not additive leads. New licenses activate at the horizon endpoint; earlier active licenses accrue $1k recognized revenue/month in intervening months. This deliberately distinguishes cash, service delivery, recognized revenue and contracted ARR.

| Scenario / day | Design partners | Qualified opportunities | Delivered audits | Active annual licenses | Cumulative cash collected | Cumulative recognized revenue | Contracted ARR |
|---|---:|---:|---:|---:|---:|---:|---:|
| Conservative / 30 | 1 | 2 | 0 | 0 | $0 | $0 | $0 |
| Conservative / 60 | 2 | 4 | 0 | 0 | $0 | $0 | $0 |
| Conservative / 90 | 3 | 6 | 1 | 0 | $5,000 | $5,000 | $0 |
| Conservative / 180 | 4 | 10 | 2 | 1 | $22,000 | $10,000 | $12,000 |
| Base / 30 | 2 | 3 | 0 | 0 | $0 | $0 | $0 |
| Base / 60 | 4 | 6 | 1 | 0 | $5,000 | $5,000 | $0 |
| Base / 90 | 6 | 9 | 2 | 0 | $10,000 | $10,000 | $0 |
| Base / 180 | 10 | 15 | 5 | 3 | $61,000 | $25,000 | $36,000 |
| Upside / 30 | 3 | 4 | 1 | 0 | $5,000 | $5,000 | $0 |
| Upside / 60 | 6 | 8 | 2 | 1 | $22,000 | $10,000 | $12,000 |
| Upside / 90 | 10 | 16 | 4 | 2 | $44,000 | $21,000 | $24,000 |
| Upside / 180 | 20 | 32 | 8 | 8 | $136,000 | $47,000 | $96,000 |

License conversion from qualified opportunities at day 180 is 10% / 20% / 25%. Audit conversion is 20% / 33.3% / 25%; audits can precede a license and are not an independent funnel. Require a fully paid invoice for cash and a signed recurring contract for ARR. Base has no production licenses at day 90, consistent with the recommended week-18 production pilot. The coarse model places base activations at the day-180 endpoint; actual week-18 activations would recognize some additional revenue. Upside's day-60/day-90 activations require an accelerated team that completes all recovery/security/soak gates earlier than the recommended 24-week plan; they are not the base roadmap. If production gates slip, set license counts to zero rather than renaming advisory revenue ARR. Upside needs more operator/delivery capacity than lean; its cash surplus below is a sensitivity, not an executable solo-founder promise.

| Scenario | Day-180 cash minus lean spend | Day-180 cash minus funded spend | Lean cash-on-spend ratio | Interpretation |
|---|---:|---:|---:|---|
| Conservative | -$9,654 | -$178,730 | -30.5% | Continue only if buyer evidence improving |
| Base | $29,346 | -$139,730 | 92.7% | Prepaid support obligations remain outstanding |
| Upside | $104,346 | -$64,730 | 329.6% | Capacity-sensitive; not expected investor return |

Cash-on-spend = (collections − spending)/spending. It includes annual prepayments and is **not profit, founder take-home, or investment IRR**. At day 180, deferred license revenue under the model is $12k / $36k / $89k respectively; retain delivery reserves. The business has no evidence-based probability distribution, so do not blend scenarios into a purported expected value. Illustrative decision sensitivity at 50% conservative / 40% base / 10% upside weights gives $49k cash and $17,346 lean cash surplus; those weights are arbitrary assumptions and are not a forecast.

Audit unit economics assumption: 24 delivery hours × $100 loaded hourly allocation = $2,400 cost, $2,600 contribution (52%). License assumption: 12 support hours × $150 + $600 infrastructure/testing allocation = $2,400/year cost, 80% contribution before acquisition and fixed R&D. If customer support doubles to 24 hours, margin drops to 65%; no 24/7 incident promise fits this budget. At $12k ACV and $9.6k annual contribution, $3k fully loaded CAC pays back in 3.75 months of contribution; $8k CAC takes 10 months. Until churn is measured, no defensible LTV/CAC ratio exists.

Base lean direct GTM cash is operator $6k plus CI/demo/event allocation; treat $7.5k / 3 license wins = $2.5k cash CAC sensitivity. Add 60 founder discovery hours × $150 = $9k opportunity cost: fully loaded CAC becomes $5.5k. Funded $42k commercial operator / 3 wins alone is $14k, already above a $12k first-year license; the funded model needs more wins/higher ACV or a lower burn. Do not label founder-led selling free.

Reproduce the 30–180-day horizon tables with `python docs/executive_review/financial_model.py`; [financial-model.json](financial-model.json) contains those collections, recognized revenue, ARR and cash-burn calculations. The later phase, unit-economics and exit sensitivities show their arithmetic in the text and are separately reviewed. Timing is an explicit simplification, not GAAP advice or an audited forecast.

### Months 1–18: staged investment rather than a guaranteed exit date

| Phase | Capital envelope and use of funds (sums shown) | People / Jeremy's role | Evidence needed to release next tranche |
|---|---|---|---|
| M1–6: validate and pair a business owner | Lean $40k reserve, or funded **$250k**: $200,730 operating/setup + $49,270 contingency | Jeremy technical lead; fractional operator → CEO/CRO trial; scoped systems contractor only after funded | 10 qualified interviews, 3 measured pilots, 1 paid audit by M3, 3 recurring licenses by M6 base; source and recovery threat model closed before any production promise |
| M7–12: harden and reach first $100k–$250k ARR | Incremental **$500k**: systems $210k, CEO/GTM $75k, founder $60k, independent security/chaos $40k, infra $25k, legal/compliance $25k, reserve $65k | Two systems engineers/contractors plus CEO; Jeremy architecture/R&D; native core only after profiling | 9–21 customers at $12k ACV (=$108k–$252k ARR), low incident burden, documented recovery RPO/RTO, support costs and 2 referenceable renewals/expansions where due |
| M13–18: scale or strategic process | Incremental **$750k**: engineering/SRE $300k, GTM/CEO $120k, founder $60k, infra $40k, counsel/security/diligence $50k, reserve $180k | Add SRE/support only with demand; CEO manages sale or financing; Jeremy technical diligence | Scale only with retained cohorts and contribution margin; strategic process needs signed interest, buyer sponsor and clean title; no exit assumed |

Total funded envelopes $1.5m across 18 months; later phases are optional financing decisions, not money already available. Nonreserve spending averages $72,500/month in phase 2 ($435k/6) and $95,000/month in phase 3 ($570k/6), including project fees as well as recurring payroll. These are maximum funded envelopes, substantially above the initial experiment, and require fresh financing and hiring quotes. At day 60, stop adding growth spend without 5 budget-qualified interviews. At day 90, reduce to lean if no paid scope or independent buyer sponsor. At month 6, absence of recurring demand means focus on paid diagnostics/IP licensing or end the experiment without adding a team. Do not undertake a Rust/PyO3 rewrite merely to satisfy an investor story: use measured hot-path bottlenecks, parity/fault gates and buyer throughput targets.

Valuation is a negotiation, not a technical test score. Proposed fundraising sensitivity: $250k at a $5m post-money cap implies 5% before future dilution; at $10m it implies 2.5%. A later $500k priced round at a $4m pre-money valuation gives new investors 11.11%, before option-pool adjustments; at $8m pre-money, 5.88%. These are illustrative scenarios and no market valuation recommendation. A signed production reference and recurring revenue can justify opening that discussion, not a preassigned multiple.

Illustrative exit waterfall, separate from a forecast: $5m equity sale with $200k fees, no debt/preferences and 60% founder ownership yields $2.88m founder gross proceeds before tax/escrow, not $5m net. A $250k investor with an undiluted 5% stake would receive $240k after those fees (0.96× gross multiple), or $490k (1.96×) at a $10m sale with the same fee assumption. Liquidation preference, SAFE liquidity rights, option pool, earnouts, debt, taxes and dilution change those numbers. Early venture financing can conflict with a modest walk-away sale; discuss outcome expectations with the partner before issuing securities. No transaction or tax structure is selected here.

### Path A: recruit a business co-founder who can sell technical infrastructure

Screen for an ex-solutions architect, product/GTM lead or early enterprise operator from data infrastructure businesses (for example Cockroach Labs, Materialize, Supabase, Confluent, Redis, pganalyze or Timescale). Employer logos are search filters, not evidence of personal ability. Ask for two references, an example of closing a $10k–$50k infrastructure contract, comfort explaining stale-read boundaries, and willingness to personally run early pipeline and bookkeeping. Reject a candidate who proposes broad correctness guarantees or expects Jeremy to do every sales call.

| Recruiting channel | Exact next action | Cost / selection / fit |
|---|---|---|
| [YC Co-Founder Matching](https://www.ycombinator.com/cofounder-matching) | Create a profile seeking full-time CEO/CRO; filter data infrastructure and review 10 people | Published free, no equity to use matching; not accelerator acceptance |
| [South Park Commons](https://www.southparkcommons.com/faq) | Apply for residency and explicitly request a commercialization counterpart | Residency has no membership fee; regular in-person participation in SF/NYC/Bangalore; funding is a separate application |
| [On Deck / ODF](https://apply.beondeck.com/) | Ask current fellowship about operator matching, fees, location and time commitment | Current index lists a future cohort; fetched application gave no readable terms. Do not assume funding or a remote format |
| [Entrepreneurs First](https://www.joinef.com/faqs/) | Apply through the program's local-hub route; discuss existing IP and CEO pairing | Full-time in-person program; investment conditional on committee/program terms, up to $250k stated; relocation burden may outweigh fit |
| Postgres/data-infra operator networks | Business operator asks 5 trusted maintainers/founders for 2 introductions each; attend one technical user group | Recommendation, no promise of warm access; do not mass-message maintainers |

Run a four-week paid collaboration: candidate owns 10 discovery calls, a written ICP, 3 budget-qualified evaluations, one draft paid scope and a weekly pipeline ledger; Jeremy contributes two 30-minute technical sessions/week. Assess listening, claim discipline, execution and reference quality, not just signed LOIs. Revenue is not guaranteed within four weeks. No automatic equity transfer for introductions.

Illustrative founding split for two essential full-time founders: 55% Jeremy / 35% CEO / 10% hiring pool before financing, subject to title/contribution negotiation. This is a proposal, not a rule or an executed cap table; a true equal-risk co-founder may warrant a closer split. Use counsel-drafted four-year vesting with one-year cliff and monthly vesting thereafter, company repurchase of unvested shares, IP assignment, confidentiality, decision rights and deadlock/dispute provisions. Vesting structure is consistent with [YC's discussion](https://www.ycombinator.com/library/5x-how-to-split-equity-among-co-founders); it is not an off-the-shelf legal agreement. Treat four-week and 90-day milestones as continuation/role decisions; any extra performance equity should be separately approved, objective and capped, with credit and vesting documented. Existing Jeremy-owned IP is inventoried before any assignment; do not imply a public repository established patentability or unencumbered title.

| Responsibility | Accountable owner | Jeremy's bounded involvement |
|---|---|---|
| Pipeline, pricing, outbound, renewal | CEO/CRO | Technical qualification twice weekly |
| Finance, contracts, fundraising, negotiation | CEO + outsourced accountant/counsel | Approve budget, equity and commitments as owner/director |
| Correctness, admitted SQL, benchmarks, native engine | Jeremy | Primary work |
| Customer pilot operations / support | Systems engineer, escalating to Jeremy | Review architecture and incident lessons; no unstaffed pager |

### Path B: incubator, studio or investor with named operating help

Do not substitute mentoring for a person accountable for sales/operations. Require the program to name that operator, their weekly commitment, authority, fees/equity, deliverables, background-IP terms and termination rights. Do not imply any listed fund has expressed interest.

| Target and current source | Application mechanic | Published capital/terms and practical caveat |
|---|---|---|
| [Y Combinator](https://www.ycombinator.com/apply), [deal](https://www.ycombinator.com/deal) | Company application, founder video and interviews; current batch dates checked at submission | $500k: $125k for fixed 7% + $375k uncapped MFN SAFE; additional equity is not zero. No program fee. Does not appoint a CEO for Jeremy |
| [Techstars](https://www.techstars.com/accelerators), [terms](https://www.techstars.com/investment-terms) | Select enterprise-relevant program and apply; confirm local schedule | $220k: $20k CEA for 5% + $200k uncapped MFN SAFE. APAC exception $120k total. Confirm side-letter obligations; mentoring is not a substitute for commercial ownership |
| [Alchemist](https://www.alchemist.vc/faq) | Founder form linked from FAQ; no warm intro required | Current firm says it is no longer a fixed-length accelerator; $60k–$1m stated range, company/program dependent. No fixed equity percentage verified. Enterprise commercialization support aligns with need; ask who executes versus coaches |
| [NSF SBIR/STTR 26-510](https://www.nsf.gov/funding/opportunities/small-business-innovation-research-small-business-technology/nsf26-510/solicitation) | Project Pitch → invitation → eligible small-business full proposal through Research.gov; check ownership, PI employment and registrations | Phase I up to $305k, Phase II up to $1.25m under current solicitation; Phase II requires prior Phase I. No equity, restricted R&D purpose. Nov 4, 2026 full-proposal deadline has passed; next listed March 4, 2027. Not January bridge cash |
| [Heavybit](https://www.heavybit.com/faq) | Year-round venture application linked from FAQ; propose data-infra thesis and request operator support | Published typical initial $500k–$10m; negotiated equity/instrument, not standard accelerator deal. Technical GTM coaching is relevant but not a guaranteed CEO |
| [Amplify Partners](https://www.amplifypartners.com/) | Approach a named relevant team member via official site / trusted introduction with artifact and buyer evidence | Current site emphasizes first checks for technical founders; no fixed check/equity or open cohort terms verified. Avoid similarly named .org/.co organizations |
| [Essence VC](https://essencevc.fund/) | Use official contact route when accessible or trusted operator introduction; verify recipient/domain first | Official page returned no readable content; check size, current application mechanism and terms remain unverified. Treat as research lead, not committed capital |
| [Sutter Hill Ventures](https://www.shv.com/) | Warm partner-level introduction for company-building discussion | Official site inaccessible in this research tool; no verified open application or standard terms. Lower priority until a trusted route exists; do not invent contact details |

NSF research question suggestion: bounded incremental maintenance with formally stated evidence requirements and fault-recoverable state, evaluated against adversarial CDC and source oracles. A routine rewrite or marketing project is not a research thesis. The business operator/grants specialist owns eligibility, proposal and compliance; Jeremy writes the technical aims. Confirm SBIR eligibility and rights obligations before budgeting funds; grant approval is not forecast income. The cited NSF page also lists a distinct Fast-Track mechanism; its component ceilings differ from ordinary Phase I/II, so do not mix them into the budget.

### Path C: paid design partnership first, optional strategic acquisition later

Use `docs/ACQUIRER_DUE_DILIGENCE_DATA_ROOM.md:23–85` as an index. Add immutable commit and CI links, workload/admission limits, dependency/license bill of materials, contributor/IP assignments, benchmark raw data, the recovery gaps in this review, customer permissions and a deployment threat model. A proprietary LICENSE notice is a claim of ownership, not proof of chain of title or freedom to operate.

| Candidate | Specific integration hypothesis, not stated buyer intent | First ask and route |
|---|---|---|
| [Supabase](https://supabase.com/partners) | Measured aggregate-cache workload for Postgres users | Integration-partner form; 30-minute technical fit review, then $5k fixed audit |
| [Neon](https://neon.com/blog/neon-and-databricks) | Repeated analytics reads and branch/snapshot boundary alignment | Product/integration sponsor; corporate ownership is Databricks per official announcement, so validate acquisition authority rather than treating Neon as independent buyer |
| [PlanetScale](https://planetscale.com/) | A narrowly admitted query/cache evaluation on their supported source environment | Official contact/team referral; verify current engine and CDC access rather than infer compatibility from MySQL tests |
| [Upstash](https://upstash.com/docs/redis/help/integration) | Typed exact cache values and atomic decision/checkpoint publishing | Official integration/partnership route; start by solving demonstrated store-contract gaps |
| [Redis](https://redis.io/partners/) | CDC correctness layer integrated with Redis storage | Partner-network route and named engineering sponsor; no claim Redis alone is defective |
| [MotherDuck](https://motherduck.com/) | Cold analytics rebuild plus bounded incremental front end | Official business contact or known operator introduction; DuckDB local adapter is not a verified MotherDuck connector |
| [pganalyze](https://pganalyze.com/) | Offline workload diagnostic report as an adjunct to query analysis | Official contact/technical introduction; no claim of existing integration |

The route recommendation is our inference about product adjacency, not a report of interest or application eligibility. Operator sends a one-page technical brief only after Jeremy approves a concrete recipient and text. Nothing has been sent. Suggested brief: “We can evaluate 20 aggregate queries and a redacted CDC trace under a fixed $5k scope, deliver admission boundaries and a measured oracle replay, and identify where the system must reread. We are seeking a design partner; production recovery gaps are disclosed.”

Paid pilot acceptance: customer-approved redacted dataset, source snapshot/CDC position contract, explicit unsupported cases, source-query and end-to-end p95 measurements, oracle mismatch count, restart/replay test, measured resource cap, and written stop/rollback conditions. Do not grant exclusivity by default. If a strategic party requests it, price the opportunity cost, scope field/term, obtain a nonrefundable fee, agree milestones, data/IP rights and expiry, and separate any future acquisition credit from license revenue. A 90-day option can delay every other buyer; a $250k fee is a negotiation target with no buyer evidence here. Counsel/CEO manage acquisition diligence, holdbacks, earnouts, employment obligations and walk-away conditions so Jeremy's technical role remains bounded.

### Exactly five actions for Jeremy over the next four weeks

| Action | Week / Jeremy time box | Concrete output | Business execution owner |
|---|---|---|---|
| 1. Approve one-page product and claim boundary | Week 1, 45 min | Accepted ICP, current license wording, admitted query sample, three release blockers; no projected sale price in external brief | Operator drafts from this review |
| 2. Publish a co-founder profile and shortlist | Week 1, 45 min | YC matching profile, 10 reviewed operator candidates, 3 conversations booked | Operator coordinates; Jeremy approves profile and finalists |
| 3. Run two technical fit sessions | Week 2, two 30-min calls | Two redacted workload samples and signed 30-day evaluation scope if fit; operator handles pricing/follow-up | CEO candidate/operator |
| 4. Select the four-week commercial trial | Week 3, 60 min | Reference-checked candidate, written trial deliverables, counsel-reviewed IP/confidentiality terms and spend cap | Operator/counsel prepares, Jeremy selects |
| 5. Make one evidence-based funding decision | Week 4, 60 min | Review pipeline, paid-scope evidence and burn; choose lean continuation, one Alchemist/Heavybit/YC application, or strategic pilot track | Operator prepares applications, budget and follow-ups |

No equity issuance, program submission, buyer outreach, publication or spending is executed by this review. The five actions minimize Jeremy's business administration while preserving the decisions only he can make.


---
