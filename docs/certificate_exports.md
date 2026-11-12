# Certificate export and verification

```console
smplcache certs export --store redis://localhost:6379/0 --since 0/10 --format jsonl --output receipts.jsonl
smplcache certs export --store file:///absolute/raw-receipts.jsonl --since 2026-11-10T00:00:00Z --format csv --output receipts.csv
smplcache certs verify receipts.jsonl --expected-head <trusted-sha256> --expected-count 10
```

`--store` accepts a local absolute file URI or a redis/rediss URI. Redis transport
requires the `redis` Python package (also supplied by the project's live-test
extra). Credentials in a Redis URI are used only to connect; the export records
the source kind, not the URI. Connection errors do not echo the URI. Remote file
authorities and UNC paths are refused. A file source contains one raw receipt
envelope per JSONL line; it is not an already-chained export.

The Python API can export `store.iter_receipts()` directly:

```python
import io
from smplcache import Certificate, Decision, DecisionKind, InMemoryStoreAdapter
from smplcache.audit import export_certificates, verify_certificates

store = InMemoryStoreAdapter()
cert = Certificate("orders_sum", "e1", "orders", DecisionKind.INVALIDATE,
                   "missing_evidence_for_repair", boundary_clock="0/10")
store.apply_certified_decision("orders_sum", Decision.invalidate(cert.reason_code, cert))
output = io.StringIO()
summary = export_certificates(store.iter_receipts(), output, source_kind="memory")
checked = verify_certificates(io.StringIO(output.getvalue()),
                              expected_head=summary["head"], expected_count=1)
assert checked["valid"] and checked["records"] == 1
```

Each normalized receipt includes cache key, recording time, shape, event ID,
relation, decision, reason, required/available evidence, completeness flags,
operation, repair-program text, boundary clock and context-key metadata. Unknown
legacy metadata remains null. Unknown fields, conflicting aliases, malformed
types, floating JSON numbers and duplicate JSON fields are refused rather than silently dropped.
The export is not a redacted view; retain it under the same access controls as
the source receipts.

`shape` is the existing certificate's name, not a serialized query definition.
The export does not add raw CDC row images, executable/build identity or a
producer signature. Retain those separately when reproducible execution or
authenticated provenance is required.

New store receipts record `recorded_at` as a host UTC wall-clock timestamp in the
same publication operation as the receipt. It is metadata outside Certificate,
so replay retains the original timestamp and does not create a conflicting new
certificate. InMemory rollback includes the audit envelope. Redis publication
retains its existing WATCH/MULTI/EXEC boundary. The timestamp is not a database
commit time, a trusted external clock, or a proof of transaction ordering.

`--since` is inclusive. An X/Y PostgreSQL LSN (optionally prefixed `lsn:`) compares
the recorded boundary clock as an exact integer. ISO8601 time requires a timezone
and at most six fractional-second digits, and compares `recorded_at`. Other clock
domains, including SQL Server-specific LSN encodings and local seq:N clocks, are
not implicitly compared to PostgreSQL LSNs. Missing/incompatible clocks or missing
legacy recording times refuse a filtered export; they are not silently excluded.

Production runtime receipts follow the same rule with one addition. A bootstrap,
idle-advance or commit receipt is placed on the LSN axis by its own offset, and
on the time axis by `recorded_at` when the exporter stamped one. A production
receipt that has no clock on the selected axis (a refused binding has no offset;
the runtime does not stamp `recorded_at`) is placed by its neighbour in the
stream, which is the order the runtime wrote it in: by the nearest earlier
receipt that has a clock, or, ahead of the first such receipt, by that first one.
It is selected exactly when that neighbour's clock is. A stream that offers no
clock at all on the selected axis is refused (`audit_lsn_unavailable` /
`audit_time_unavailable`). Certificates never borrow a clock. Verification
replays the same placement. A refused export has no footer and, with `--output`,
never replaces or creates the destination file.

The version `smplcache-certs-v1` serializes a header, indexed certificate records
and a required footer. Hash input is UTF-8 of the schema name, a NUL byte and the
canonical JSON block without its hash: sorted keys, ASCII escapes, compact
separators and no NaN/Infinity. Each certificate includes the previous hash;
the footer binds the final hash and record count. The header binds source kind
and selection. JSONL and CSV encode the same logical blocks and produce the same
head. Every populated CSV cell is JSON-encoded, preserving lists, null, booleans,
strings and exact indices without spreadsheet type guessing.

Verification rejects altered fields, broken links, bad indices, unknown schemas,
invalid selections, missing footers and trailing records. Its success result says
`scope: export_consistency_only`. Without an external head it says `anchored: false`.
An attacker who can rewrite the entire file can recompute the chain. A trusted
head held separately detects that replacement; a trusted count alone only pins
length. A supplied head does not authenticate the original producer or prove SQL
correctness, source completeness, durable retention or snapshot/log alignment.

The exporter streams records. File order is retained. Redis receipt keys are
deduplicated and sorted, requiring O(number of keys) memory; values are then read
one at a time. Redis SCAN is not an atomic snapshot and can repeat keys or miss
concurrently added/removed elements; see the [Redis scan guarantees](https://redis.io/docs/latest/commands/scan/).
Quiesce the receipt writer or export a trusted immutable snapshot when a fixed
population matters. A disappearing scanned receipt is an error. Receipt caps,
retention/deletion and unrecorded history are not repaired by the hash chain.
InMemory iteration takes a detached snapshot and requires its existing single-owner
publication discipline. Neither export order is asserted to be source commit order.

The CLI sends its `{records, head}` summary to stderr, keeping stdout as the
export alone. `--output` stages a temporary sibling file and replaces the target
only after successful completion; it refuses to replace the input source. A
failed stdout export may be partial and must fail verification without its footer.
Verification returns exit 0 only on success; named audit refusals return exit 2.
No fsync of the parent directory or distributed durability guarantee is claimed.

Evidence: `test_audit_transport_roundtrip_property` runs 1,000 cases per format.
Independent SHA-256 vectors, rehashed malformed blocks, forged replacement chains,
legacy metadata, exact filters, publication rollback, replay, credential-safe
errors, CLI subprocess round trips and native Redis export are separate tests.
These checks introduce no SQL maintenance or REPAIR path. Final execution totals
and curated mutation outcomes are recorded in the phase PR.
