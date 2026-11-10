# PR 27: publication, recovery and test review

Reviewed starting at `5b8025dfdf84b5f39fb2ebe765c8d09fa97181e7` on 2026-11-10.
This document records implementation findings and the acceptance contract for the
repair commit. Historical executive-review reports remain historical evidence.

## Repaired findings

1. **Redis publication was not CAS.** Separate GET/SET/DELETE operations and
   compensating writes could overwrite another writer. Real pipeline-capable
   Redis clients now WATCH the value, event receipt, epoch and default watermark,
   validate in a private dictionary, then publish through MULTI/EXEC. A conflict
   refuses publication, as does malformed stored epoch metadata. A lost EXEC acknowledgement reports an unknown outcome;
   callers must recover from the store. Standalone watermark updates also WATCH
   their key, preventing a lower concurrent update from replacing a higher one.
2. **Old event replay could republish old output.** Existing matching receipts now
   return before mutation; changed certificate contents are refused. Replaying
   event A after event B must preserve B's value and watermark. Event IDs must be
   unique and immutable in the caller's stream; this is not payload deduplication
   across arbitrary sources.
3. **Snapshot failure was suppressed.** SQLite/DuckDB BEGIN and COMMIT failures
   propagate; owned transactions attempt rollback on body or commit failure.
   Existing caller-owned SQLite transactions remain caller-owned.
4. **Recovery could change stream identity or publish partially decoded state.**
   Foreign streams and mismatched cache types are refused, decoding occurs on
   private copies, and watermark writes occur after decoding. Divergent durable
   watermarks still invalidate state rather than revive stale cached output.
5. **The typed codec could silently stringify unsupported types and lose nested
   row/key types.** Nested dictionaries now encode keys and values recursively,
   SQL NULL grouping has its own tag, and unsupported objects raise. Join row
   checkpoint serialization uses the typed codec. Decimal and integer/string key
   distinctions are checked through JSON serialization, not pre-converted strings.
6. **The browser harness assumed a host encoding and could wait forever.** Node
   subprocess tests explicitly use UTF-8 and a timeout. CI also runs Chromium
   against the built Docker image with its actual CSP and API.

## Test layers and required gates

| Layer | Coverage and executable gate |
| --- | --- |
| Unit/regression | `tests/test_review_publication.py`: typed data, SQL NULL keys, malformed/foreign recovery, snapshot boundaries, historical replay, namespace isolation |
| Emulated Redis integration | Actual redis-py pipelines with Fakeredis; competing independent clients change value, epoch or watermark immediately before EXEC |
| Real services | `tests/test_live_containers.py`, with `REQUIRE_LIVE_DB_TESTS=1`: PostgreSQL 16/wal2json, MySQL 8.4, SQL Server 2022, Redis 7 and MongoDB 7; includes actual Redis WATCH conflict and existing process-crash/CDC oracles |
| End-to-end | Clean-venv CLI invocation; Docker build/non-root/HTTP tests; `scripts/check_browser_e2e.py` runs Chromium navigation, URL replay/reset and real API/oracle-backed step behavior |
| Mutation | `scripts/check_boundary_mutations.py`: eleven named source mutations, isolated source copies, a passing baseline required, no collection failure/skip/timeout counted as a kill; JSON and per-case logs uploaded in CI |
| Compatibility | Existing Python 3.10–3.13 CI matrix, full pytest suite, Black and mypy |

Local repair validation: the focused CDC/publication/fault-injection group passed
168 tests; the final new regression file has 39 cases; all eleven curated mutants
were killed with a passing baseline; mypy passed for 32 source files. The full
workflow at the final PR head is the merge gate for Linux/container/browser
validation. These numbers are bounded evidence, not exhaustive tests or a
whole-repository mutation score. See the workflow run for final totals and logs.

## Architecture assessment and remaining obligations

The separation between SQL-shape admission, CDC evidence, incremental state,
store publication, substrate rebuilds and the demo/API remains useful. Public
compute containment, DDL input validation, bounded tombstones, default-deny
admission and SQL-oracle tests are appropriate boundaries. Their existence does
not complete the production protocol described in the executive review.

* **Single serialized owner remains required.** WATCH protects the publication
  window, not a value computed from stale runtime state before WATCH. Decision
  epochs currently use an optional attribute, not a durable lease allocator or
  expected-generation contract. In-memory and non-pipeline test clients are
  sequential implementations, not concurrent services.
* **One-key atomic publication is not transaction-wide atomicity.** All affected
  shapes, auxiliary state, source offset, durable snapshot reference and owner
  fence need one generation manifest before upstream acknowledgement. Custom
  stream watermarks are separately committed. Redis Cluster hash-slot placement,
  replica failover durability and ambiguous acknowledgement recovery need explicit
  contracts and fault tests. No rollback is claimed after uncertain EXEC.
* **Checkpoint provenance is incomplete.** Stream/type checks do not bind a
  checkpoint to a database incarnation, canonical query, schema/security context,
  codec version and binary version. A complete versioned checkpoint schema with
  validation of every field is still required. Restore is not safe concurrently with a live
  owner. Existing legacy checkpoints remain readable; historical lossy output
  cannot be reconstructed from information it did not retain.
* **Snapshot-to-log alignment is still a caller obligation.** A SQL transaction
  provides a snapshot; it does not establish the matching CDC boundary by itself.
  A later snapshot must not be combined with replay of changes already included.
* **SQL scope remains finite.** Unknown SQL/types must invalidate, bypass or be
  refused. Broad parsing, a demonstration, or a passing seeded oracle run is not
  support for every SQL dialect, transaction semantic, collation, RLS context,
  trigger or DML form. Typed exact storage intentionally refuses unknown objects.
* **Performance is unproven against commercial alternatives.** The current engine
  serializes entire repaired results, copies runtime state, and does not have an
  end-to-end production latency/cost benchmark. Compression and mathematical
  optimizations must preserve exact SQL semantics and include maintenance,
  recovery, memory and codec cost in their measurements.

The next epic should close these operational contracts before claiming a general
SQL cache or market leadership. Advanced mathematics and quantum-information
ideas are research candidates with explicit hypotheses, not evidence of speedup.
