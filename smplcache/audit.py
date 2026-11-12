# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Versioned receipt exports: internal consistency, optionally pinned to a head."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import datetime
import hashlib
import itertools
import json
import os
from pathlib import Path
import re
from typing import Any, Generator, IO, Iterable, Iterator, Mapping, TextIO
from urllib.parse import unquote, urlparse

from smplcache.debezium import parse_postgres_lsn
from smplcache.production import COMMIT_RECEIPT_FIELDS, valid_transaction_id
from smplcache.smplcache import DecisionKind

SCHEMA = "smplcache-certs-v1"
CERT_FIELDS = (
    "shape",
    "event_id",
    "relation",
    "decision_kind",
    "reason_code",
    "required_evidence",
    "available_evidence",
    "repair_program",
    "boundary_clock",
    "operation",
    "old_image_complete",
    "new_image_complete",
    "changed_cols_complete",
    "context_cache_key",
)
CSV_COLUMNS = (
    "type",
    "schema",
    "algorithm",
    "source_kind",
    "selection",
    "index",
    "count",
    "previous",
    "hash",
    "cache_key",
    "recorded_at",
    *CERT_FIELDS,
    "production",
)
_LEGACY_CSV_COLUMNS = CSV_COLUMNS[:-1]
_PRODUCTION_SNAPSHOT_REASONS = {
    "aligned_snapshot": "bootstrap",
    "verified_empty_native_peek": "advance_idle",
}
_PRODUCTION_COMMIT_FIELDS = set(COMMIT_RECEIPT_FIELDS)
# A binding the runtime refused by name (no decision was certified for it).
_PRODUCTION_UNSUPPORTED_REASONS = frozenset(
    {"source_numeric_nonfinite", "source_numeric_null_ambiguous"}
)
_PRODUCTION_UNSUPPORTED_FIELDS = {"reason", "relation", "column"}
_COLUMN = re.compile(r"[a-z_][a-z0-9_]*\Z")
_RELATION = re.compile(r"[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)?\Z")
_MAX_IDENTIFIER = 127  # schema.relation: two 63-byte PostgreSQL identifiers
_MAX_OFFSET = 2**64 - 1  # a PostgreSQL LSN is an unsigned 64-bit position
_HEX = re.compile(r"[0-9a-f]{64}\Z")
_LSN = re.compile(r"[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}\Z")
_TIME = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})\Z"
)


class AuditError(ValueError):
    """Named audit refusal without echoing source credentials or payloads."""


def _json(value: Any) -> str:
    return json.dumps(
        value, sort_keys=True, ensure_ascii=True, separators=(",", ":"), allow_nan=False
    )


def strict_json(text: str | bytes) -> Any:
    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in items:
            if key in result:
                raise AuditError("audit_duplicate_json_field")
            result[key] = value
        return result

    def constant(value: str) -> Any:
        raise AuditError("audit_nonfinite_json_number")

    def noninteger(value: str) -> Any:
        raise AuditError("audit_noninteger_json_number")

    try:
        return json.loads(
            text,
            object_pairs_hook=pairs,
            parse_constant=constant,
            parse_float=noninteger,
        )
    except (json.JSONDecodeError, UnicodeError, TypeError, RecursionError) as exc:
        raise AuditError("audit_invalid_json") from exc


def _time(value: Any) -> datetime:
    if type(value) is not str or not _TIME.fullmatch(value):
        raise AuditError("audit_timestamp_requires_iso8601_timezone")
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise AuditError("audit_invalid_timestamp") from exc


def _offset(value: Any) -> int:
    if type(value) is not int or not 0 <= value <= _MAX_OFFSET:
        raise AuditError("audit_production_offset_invalid")
    return value


def _production_receipt(raw: Mapping[str, Any]) -> dict[str, Any]:
    """Strictly validate a production runtime receipt that carries no decision."""
    fields = set(raw)
    if fields == {"reason", "offset"}:
        reason = raw["reason"]
        if type(reason) is not str or reason not in _PRODUCTION_SNAPSHOT_REASONS:
            raise AuditError("audit_production_reason_unknown")
        return {
            "kind": _PRODUCTION_SNAPSHOT_REASONS[reason],
            "reason": reason,
            "offset": _offset(raw["offset"]),
        }
    if fields == _PRODUCTION_UNSUPPORTED_FIELDS:
        reason, relation, column = raw["reason"], raw["relation"], raw["column"]
        if type(reason) is not str or reason not in _PRODUCTION_UNSUPPORTED_REASONS:
            raise AuditError("audit_production_reason_unknown")
        if (
            type(relation) is not str
            or type(column) is not str
            or len(relation) > _MAX_IDENTIFIER
            or len(column) > _MAX_IDENTIFIER
            or not _RELATION.fullmatch(relation)
            or not _COLUMN.fullmatch(column)
        ):
            raise AuditError("audit_production_receipt_invalid")
        return {
            "kind": "unsupported",
            "reason": reason,
            "relation": relation,
            "column": column,
        }
    # ``duplicate`` is the transient replay flag of Publisher.publish results.
    if fields - {"duplicate"} == _PRODUCTION_COMMIT_FIELDS:
        if "duplicate" in raw and type(raw["duplicate"]) is not bool:
            raise AuditError("audit_production_receipt_invalid")
        transaction_id = raw["transaction_id"]
        if (
            type(raw["generation"]) is not int
            or raw["generation"] < 1
            or not valid_transaction_id(transaction_id)
            or any(
                type(raw[f]) is not str or not _HEX.fullmatch(raw[f])
                for f in ("payload_hash", "digest")
            )
        ):
            raise AuditError("audit_production_receipt_invalid")
        return {
            "kind": "commit",
            "generation": raw["generation"],
            "offset": _offset(raw["offset"]),
            "transaction_id": transaction_id,
            "payload_hash": raw["payload_hash"],
            "digest": raw["digest"],
            # A replayed publish is not a second commit: the flag is kept
            # (and hashed) so the export tells the two apart.
            **({"duplicate": True} if raw.get("duplicate") is True else {}),
        }
    raise AuditError("audit_receipt_envelope_invalid")


def _normalized_production(production: Any) -> dict[str, Any]:
    if not isinstance(production, Mapping) or production.get("kind") not in (
        "bootstrap",
        "advance_idle",
        "commit",
        "unsupported",
    ):
        raise AuditError("audit_receipt_envelope_invalid")
    body = {k: v for k, v in production.items() if k != "kind"}
    result = _production_receipt(body)
    if result["kind"] != production["kind"]:
        raise AuditError("audit_receipt_envelope_invalid")
    return result


def _identity(
    cache_key: Any, recorded_at: Any, key: Any = None, *, keyed: bool = False
) -> tuple[str | None, str | None]:
    """The (cache_key, recorded_at) of a receipt, validated one way for all forms.

    ``keyed`` receipts name their binding in ``key``; it is the cache key, and a
    separate ``cache_key`` may only restate it.
    """
    if keyed:
        if cache_key is not None and cache_key != key:
            raise AuditError("audit_cache_key_invalid")
        cache_key = key
    if (cache_key is not None or keyed) and (
        type(cache_key) is not str or not cache_key
    ):
        raise AuditError("audit_cache_key_invalid")
    if recorded_at is not None:
        _time(recorded_at)
    return cache_key, recorded_at


def _canonical_certificate(certificate: Mapping[Any, Any]) -> dict[Any, Any]:
    cert = dict(certificate)
    for alias, canonical in (("decision", "decision_kind"), ("reason", "reason_code")):
        if alias in cert:
            if canonical in cert and cert[canonical] != cert[alias]:
                raise AuditError("audit_certificate_alias_conflict")
            cert[canonical] = cert.pop(alias)
    if isinstance(cert.get("decision_kind"), DecisionKind):
        cert["decision_kind"] = cert["decision_kind"].value
    return cert


def normalize_receipt(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, Mapping):
        raise AuditError("audit_receipt_object_required")
    raw = dict(raw)
    cache_key, recorded_at = raw.pop("cache_key", None), raw.pop("recorded_at", None)
    production: dict[str, Any] | None = None
    keyed = False
    if "production" in raw:
        if set(raw) != {"production"}:
            raise AuditError("audit_receipt_envelope_invalid")
        production = _normalized_production(raw["production"])
    elif set(raw) == {"key", "kind", *_PRODUCTION_UNSUPPORTED_FIELDS}:
        # A refused binding: named by its key, with no certificate to restate.
        keyed = True
        if raw.pop("kind") != "unsupported":
            raise AuditError("audit_receipt_envelope_invalid")
    elif "certificate" not in raw and "offset" in raw:
        # Certificate fields never include an offset; this is a production receipt.
        production = _production_receipt(raw)
    if production is not None or keyed:
        key = raw.pop("key", None)
        cache_key, recorded_at = _identity(cache_key, recorded_at, key, keyed=keyed)
        return {
            "cache_key": cache_key,
            "recorded_at": recorded_at,
            "production": (
                production if production is not None else _production_receipt(raw)
            ),
        }
    if "certificate" in raw:
        if not isinstance(raw["certificate"], Mapping):
            raise AuditError("audit_receipt_envelope_invalid")
        # Aliases are resolved first, so an envelope may restate either spelling.
        cert = _canonical_certificate(raw["certificate"])
        if set(raw) != {"certificate"}:
            # Production decision envelope: the binding key, kind and reason must
            # restate the certificate exactly; nothing else may ride along.
            if set(raw) != {"certificate", "key", "kind", "reason"}:
                raise AuditError("audit_receipt_envelope_invalid")
            keyed = True
            if (
                cert.get("decision_kind") != raw["kind"]
                or cert.get("reason_code") != raw["reason"]
            ):
                raise AuditError("audit_receipt_envelope_invalid")
    else:
        cert = _canonical_certificate(raw)
    if keyed:
        # The envelope's key is checked before the certificate it carries.
        cache_key, recorded_at = _identity(
            cache_key, recorded_at, raw["key"], keyed=True
        )
    if set(cert) - set(CERT_FIELDS):
        raise AuditError("audit_unknown_certificate_field")
    for field in CERT_FIELDS[:5]:
        if type(cert.get(field)) is not str or not cert[field]:
            raise AuditError("audit_certificate_identity_required")
    if cert["decision_kind"] not in {kind.value for kind in DecisionKind}:
        raise AuditError("audit_unknown_decision")
    for field in ("repair_program", "boundary_clock", "operation", "context_cache_key"):
        if cert.get(field) is not None and type(cert[field]) is not str:
            raise AuditError("audit_certificate_string_required")
    for field in ("old_image_complete", "new_image_complete", "changed_cols_complete"):
        if cert.get(field) is not None and type(cert[field]) is not bool:
            raise AuditError("audit_evidence_flag_requires_bool")
    for field in ("required_evidence", "available_evidence"):
        value = cert.get(field)
        if value is not None and (
            type(value) is not list or any(type(v) is not str for v in value)
        ):
            raise AuditError("audit_evidence_list_required")
    cache_key, recorded_at = _identity(cache_key, recorded_at)
    # Missing legacy metadata stays unknown; it is not fabricated as complete.
    return {
        "cache_key": cache_key,
        "recorded_at": recorded_at,
        "certificate": {key: cert.get(key) for key in CERT_FIELDS},
    }


@dataclass(frozen=True)
class Selection:
    """``since`` filter on one axis: a PostgreSQL LSN or a timestamp.

    A receipt is placed by its own clock: a production offset or a
    certificate's ``boundary_clock`` on the LSN axis, ``recorded_at`` on the
    time axis. A certificate without one cannot be placed and is refused
    (``audit_lsn_unavailable`` / ``audit_time_unavailable``).

    A production receipt may have no clock on the axis: a refused binding
    carries no offset, and the runtime does not stamp ``recorded_at``. It is
    then placed by its neighbour in the stream, which is the order the runtime
    wrote it in: at the nearest earlier receipt that has a clock or, before the
    first such receipt, at that first one. It is selected exactly when that
    neighbour's clock is. A stream that never offers a clock is refused.
    """

    since: str | None = None

    def __post_init__(self) -> None:
        if self.since is None:
            return
        if type(self.since) is not str or not self.since:
            raise AuditError("audit_since_invalid")
        value = self.since.removeprefix("lsn:")
        if not _LSN.fullmatch(value):
            _time(self.since)

    @property
    def _lsn(self) -> int | None:
        value = (self.since or "").removeprefix("lsn:")
        return parse_postgres_lsn(value) if _LSN.fullmatch(value) else None

    def position(self, receipt: Mapping[str, Any]) -> Any:
        """The receipt's own clock on this axis, or None when it has none."""
        if self.since is None:
            return None
        if self._lsn is None:
            recorded = receipt["recorded_at"]
            return None if recorded is None else _time(recorded)
        if "production" in receipt:
            offset: int | None = receipt["production"].get("offset")
            return offset
        clock = receipt["certificate"]["boundary_clock"]
        if type(clock) is not str or not _LSN.fullmatch(clock):
            return None
        return parse_postgres_lsn(clock)

    def includes(self, receipt: Mapping[str, Any], neighbour: Any = None) -> bool:
        """Whether the receipt is selected; ``neighbour`` is the clock it is
        placed by when it is a production receipt with none of its own."""
        if self.since is None:
            return True
        current = self.position(receipt)
        if current is None and "production" in receipt:
            current = neighbour
        threshold: Any = self._lsn
        if threshold is None:
            if current is None:
                raise AuditError("audit_time_unavailable")
            threshold = _time(self.since)
        elif current is None:
            raise AuditError("audit_lsn_unavailable")
        return current >= threshold


class _Selector:
    """Applies a :class:`Selection` to one receipt stream, in order."""

    def __init__(self, selection: Selection) -> None:
        self.selection = selection
        self._clock: Any = None
        self._leading: list[dict[str, Any]] = []

    def feed(self, receipt: dict[str, Any]) -> list[tuple[dict[str, Any], bool]]:
        """The receipts this one decides, in stream order, each with its verdict.

        Production receipts ahead of the stream's first clock wait for it.
        """
        selection = self.selection
        own = selection.position(receipt)
        if own is None and "production" in receipt and selection.since is not None:
            if self._clock is None:
                self._leading.append(receipt)
                return []
            return [(receipt, selection.includes(receipt, self._clock))]
        decided = [(r, selection.includes(r, own)) for r in self._leading]
        self._leading = []
        if own is not None:
            self._clock = own
        return [*decided, (receipt, selection.includes(receipt))]

    def close(self) -> None:
        for receipt in self._leading:
            self.selection.includes(receipt)  # raises: the stream had no clock


def _hash(block: Mapping[str, Any]) -> str:
    return hashlib.sha256(
        (SCHEMA + "\0" + _json(dict(block))).encode("utf-8")
    ).hexdigest()


def _signed(block: dict[str, Any]) -> dict[str, Any]:
    return {**block, "hash": _hash(block)}


def _flatten(block: Mapping[str, Any]) -> dict[str, str]:
    flat = dict(block)
    if "receipt" in flat:
        receipt = flat.pop("receipt")
        if "production" in receipt:
            flat["production"] = receipt["production"]
        else:
            flat.update(receipt["certificate"])
        flat.update(cache_key=receipt["cache_key"], recorded_at=receipt["recorded_at"])
    return {k: _json(v) for k, v in flat.items()}


def _blocks(source: TextIO, format: str) -> Iterator[dict[str, Any]]:
    first = source.readline()
    if not first:
        raise AuditError("audit_empty_export")
    if format == "auto":
        format = "jsonl" if first.lstrip().startswith("{") else "csv"
    lines = itertools.chain([first], source)
    if format == "jsonl":
        for line in lines:
            block = strict_json(line)
            if type(block) is not dict:
                raise AuditError("audit_block_object_required")
            yield block
    elif format == "csv":
        reader = csv.DictReader(lines, strict=True)
        if reader.fieldnames not in (list(CSV_COLUMNS), list(_LEGACY_CSV_COLUMNS)):
            raise AuditError("audit_csv_schema_mismatch")
        for row in reader:
            if None in row or any(v is None for v in row.values()):
                raise AuditError("audit_csv_width_mismatch")
            block = {k: strict_json(v) for k, v in row.items() if v != ""}
            if block.get("type") == "certificate":
                cert = {k: block.pop(k) for k in CERT_FIELDS if k in block}
                receipt = {
                    k: block.pop(k) for k in ("cache_key", "recorded_at") if k in block
                }
                if "production" in block:
                    # A production row has no certificate cells; one that
                    # carries any would be dropped unhashed, so refuse it.
                    if cert:
                        raise AuditError("audit_csv_row_ambiguous")
                    receipt["production"] = block.pop("production")
                else:
                    receipt["certificate"] = cert
                block["receipt"] = receipt
            yield block
    else:
        raise AuditError("audit_format_not_admitted")


def export_certificates(
    receipts: Iterable[Mapping[str, Any]],
    output: IO[str],
    *,
    since: str | None = None,
    format: str = "jsonl",
    source_kind: str = "provided",
) -> dict[str, Any]:
    selection = Selection(since)
    if format not in ("jsonl", "csv") or source_kind not in (
        "file",
        "redis",
        "memory",
        "provided",
    ):
        raise AuditError("audit_export_profile_invalid")
    writer = (
        csv.DictWriter(output, fieldnames=CSV_COLUMNS, lineterminator="\n")
        if format == "csv"
        else None
    )
    if writer is not None:
        writer.writeheader()

    def emit(block: dict[str, Any]) -> None:
        if writer is None:
            output.write(_json(block) + "\n")
        else:
            writer.writerow(_flatten(block))

    header = _signed(
        {
            "type": "header",
            "schema": SCHEMA,
            "algorithm": "sha256",
            "source_kind": source_kind,
            "selection": {"since": since},
        }
    )
    emit(header)
    previous, count = header["hash"], 0
    selector = _Selector(selection)
    for raw in receipts:
        for receipt, selected in selector.feed(normalize_receipt(raw)):
            if not selected:
                continue
            count += 1
            block = _signed(
                {
                    "type": "certificate",
                    "index": count,
                    "previous": previous,
                    "receipt": receipt,
                }
            )
            emit(block)
            previous = block["hash"]
    selector.close()
    footer = _signed({"type": "footer", "count": count, "previous": previous})
    emit(footer)
    return {"records": count, "head": footer["hash"]}


def verify_certificates(
    source: TextIO,
    *,
    format: str = "auto",
    expected_head: str | None = None,
    expected_count: int | None = None,
) -> dict[str, Any]:
    if expected_head is not None and (
        type(expected_head) is not str or not _HEX.fullmatch(expected_head)
    ):
        raise AuditError("audit_expected_head_invalid")
    if expected_count is not None and (
        type(expected_count) is not int or expected_count < 0
    ):
        raise AuditError("audit_expected_count_invalid")
    previous: str | None = None
    count, ended = 0, False
    selector = _Selector(Selection())
    for block in _blocks(source, format):
        if ended:
            raise AuditError("audit_trailing_records")
        digest = block.get("hash")
        if (
            type(digest) is not str
            or not _HEX.fullmatch(digest)
            or _hash({k: v for k, v in block.items() if k != "hash"}) != digest
        ):
            raise AuditError("audit_hash_mismatch")
        kind = block.get("type")
        if previous is None:
            if (
                set(block)
                != {"type", "schema", "algorithm", "source_kind", "selection", "hash"}
                or kind != "header"
                or block["schema"] != SCHEMA
                or block["algorithm"] != "sha256"
                or block["source_kind"] not in ("file", "redis", "memory", "provided")
            ):
                raise AuditError("audit_header_invalid")
            if type(block["selection"]) is not dict or set(block["selection"]) != {
                "since"
            }:
                raise AuditError("audit_selection_invalid")
            selector = _Selector(Selection(block["selection"]["since"]))
        elif kind == "certificate":
            if (
                set(block) != {"type", "index", "previous", "receipt", "hash"}
                or type(block["index"]) is not int
                or block["index"] != count + 1
                or block["previous"] != previous
            ):
                raise AuditError("audit_sequence_mismatch")
            normalized = normalize_receipt(block["receipt"])
            if normalized != block["receipt"] or not all(
                selected for _, selected in selector.feed(normalized)
            ):
                raise AuditError("audit_receipt_not_canonical_or_selected")
            count += 1
        elif kind == "footer":
            if (
                set(block) != {"type", "count", "previous", "hash"}
                or type(block["count"]) is not int
                or block["count"] != count
                or block["previous"] != previous
            ):
                raise AuditError("audit_footer_mismatch")
            selector.close()
            ended = True
        else:
            raise AuditError("audit_block_kind_invalid")
        previous = digest
    if not ended:
        raise AuditError("audit_missing_footer")
    if expected_head is not None and previous != expected_head:
        raise AuditError("audit_anchor_mismatch")
    if expected_count is not None and count != expected_count:
        raise AuditError("audit_count_mismatch")
    return {
        "valid": True,
        "records": count,
        "head": previous,
        "anchored": expected_head is not None,
        "scope": "export_consistency_only",
    }


def receipt_file_path(uri: str) -> Path | None:
    parsed = urlparse(uri)
    if parsed.scheme != "file":
        return None
    if parsed.netloc not in ("", "localhost") or parsed.query or parsed.fragment:
        raise AuditError("audit_file_uri_not_local")
    path = unquote(parsed.path)
    if path.startswith("//") or path.startswith("\\\\"):
        raise AuditError("audit_file_uri_not_local")
    if os.name == "nt" and re.match(r"/[A-Za-z]:/", path):
        path = path[1:]
    if not path or not Path(path).is_absolute():
        raise AuditError("audit_absolute_file_uri_required")
    return Path(path)


def receipts_from_uri(uri: str) -> Generator[dict[str, Any], None, None]:
    try:
        path = receipt_file_path(uri)
        if path is not None:
            with path.open(encoding="utf-8", newline="") as source:
                for line in source:
                    yield normalize_receipt(strict_json(line))
            return
        if urlparse(uri).scheme not in ("redis", "rediss"):
            raise AuditError("audit_store_uri_not_admitted")
        try:
            import redis
        except ImportError as exc:
            raise AuditError("audit_redis_dependency_unavailable") from exc
        from smplcache.store_adapter import RedisStoreAdapter

        client = redis.from_url(uri, socket_timeout=10, socket_connect_timeout=10)
        try:
            yield from RedisStoreAdapter(client).iter_receipts()
        finally:
            client.close()
    except AuditError:
        raise
    except Exception:
        # Connection exceptions can contain usernames/passwords from a URI.
        raise AuditError("audit_source_unavailable") from None
