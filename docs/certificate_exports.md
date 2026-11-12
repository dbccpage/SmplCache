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

Production runtime receipts follow the same rule: every receipt is placed by its
own clock and never by a neighbouring receipt, so the order in which an
iterable, a file or `RedisStoreAdapter.iter_receipts()` yields the receipts
never changes what a filtered export selects or refuses. On the LSN axis a
bootstrap, idle-advance or commit receipt is placed by its offset. A
refused-binding (`unsupported`) receipt carries an optional `offset`: the
offset of the transaction that refused the binding, validated like a commit
offset (an unsigned 64-bit LSN position) and hashed with the receipt.
`smplcache.audit.manifest_receipts(manifest)` yields a generation manifest's
receipts followed by the generation's commit receipt. A refused-binding receipt
written without an `offset` is given the generation's commit offset. One that
has an `offset` keeps it only when it is an integer with
`0 <= offset <= ` the generation's commit offset (under coalescing the refusing
transaction is at or before the commit); any other value is refused
(`audit_manifest_offset_conflict`), never replaced. A refused-binding receipt without it has no clock on the LSN axis, and
an LSN-filtered export that contains it is refused (`audit_lsn_unavailable`).
On the time axis the runtime stamps nothing, so a time-filtered export of
runtime receipts is refused (`audit_time_unavailable`) unless the exporter added
`recorded_at` to each of them. The refusal comes at the first such receipt;
no receipt is held back waiting for a clock.

A refused-binding receipt always names its binding: the flat form by `key`, the
wrapped (`{"production": ...}`) and canonical forms, and so also a CSV row, by a
`cache_key` of 1 to 256 characters, the length of a binding key. Without one,
export and verification refuse it (`audit_cache_key_invalid`).

An export is written only after every source receipt was read and admitted: a
refused export writes nothing to its output stream, and with `--output` never
replaces or creates the destination file.

An export that holds at least one production receipt is version
`smplcache-certs-v2`; any other export stays `smplcache-certs-v1`, byte for byte
as before, so it verifies with a verifier that predates production receipts.
The two versions differ only in that v2 certificate records may carry a
`production` receipt instead of a certificate, the v2 CSV has one more column
(`production`, last), and the schema name that prefixes every hash input is the
export's own. A verifier accepts both; it refuses a v1 export that carries a
production receipt, a v2 export that carries none, and a CSV whose columns are
not those of its version.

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

The exporter reads the source receipts one at a time and spools the selected
ones (in memory up to 8 MiB, then in a temporary file of about the size of the
export), because the schema version in the first line depends on them. It
writes the export only after the whole source was read and admitted; a refused
export writes nothing. File order is retained. Redis receipt keys are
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
