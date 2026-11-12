# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
# SPDX-License-Identifier: LicenseRef-Anomalon-Proprietary
"""
Cache eviction store adapters and shape registry with receipt custody.

When called without `repaired_value`, store adapters treat a proposed `REPAIR`
decision as an effective `INVALIDATE` (`repair_execution_unavailable`) by
evicting the cached key, verifying post-eviction absence, and recording an
immutable receipt snapshot. When `repaired_value` is supplied, the adapter
writes the repaired value, verifies readback, and records a detached `REPAIR`
receipt.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from copy import deepcopy
from dataclasses import asdict, replace
from datetime import datetime, timezone
from decimal import Decimal
import json
from typing import TYPE_CHECKING, Any, Iterator

from smplcache.context import MissingReadContext, ReadContext, ScopedCacheKey, store_key

from smplcache.debezium import (
    _NON_UNIQUE_DEFAULT_EVENT_IDS,
    is_lsn_at_or_below_watermark,
    parse_postgres_lsn,
)
from smplcache.join import (
    JoinAuxState,
    JoinCacheManager,
    MultiTableJoinShape,
    certify_join_event,
    process_join_event,
)
from smplcache.normal_forms import SortedMultisetExtremumCache
from smplcache.topk import TopKCache
from smplcache.setops import SetCache, SetOperationShape, certify_set_event
from smplcache.smplcache import (
    AggregateCache,
    Certificate,
    Decision,
    DecisionKind,
    FloatKey,
    FloatNotExact,
    NULL_GROUP_KEY,
    QueryShape,
    SourceTypeRefused,
    UNCACHEABLE_FLOAT_AGGREGATE,
    UNCACHEABLE_SOURCE_TYPE,
    WriteEvent,
    certify_event,
    normalize_relation,
    process_event,
)

if TYPE_CHECKING:
    from smplcache.substrate import ColdRebuildSubstrate

DEFAULT_MAX_CERTIFICATES = 100_000
"""Maximum receipts retained by an `InMemoryStoreAdapter` before refusing application."""

_UNSET: Any = object()


class StoreApplicationError(RuntimeError):
    """Application, post-eviction readback, or receipt custody failed."""


def _receipt_time() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _check_context_decision(key: str, decision: Decision) -> None:
    store_key(key)
    expected = str(key) if isinstance(key, ScopedCacheKey) else None
    if decision.certificate.context_cache_key != expected:
        raise StoreApplicationError("decision_context_mismatch")


def _clone_certificate(cert: Certificate) -> Certificate:
    """Return a detached copy of `cert` with independent evidence lists."""
    return replace(
        cert,
        required_evidence=list(cert.required_evidence),
        available_evidence=list(cert.available_evidence),
    )


def _effective_certificate(
    decision: Decision, *, has_repaired_value: bool = False
) -> Certificate:
    base = _clone_certificate(decision.certificate)
    if decision.kind == DecisionKind.REPAIR and not has_repaired_value:
        return replace(
            base,
            decision_kind=DecisionKind.INVALIDATE,
            reason_code="repair_execution_unavailable",
            repair_program=None,
        )
    return replace(
        base,
        decision_kind=decision.kind,
        reason_code=decision.reason,
    )


def _decision_epoch(decision: Decision) -> int | None:
    epoch = getattr(decision, "epoch", None)
    if epoch is not None and (type(epoch) is not int or epoch < 0):
        raise StoreApplicationError("epoch must be a nonnegative integer")
    return epoch


def _encode_typed_item(val: Any) -> dict[str, Any]:
    if val is NULL_GROUP_KEY:
        return {"t": "null_group", "v": None}
    if val is None:
        return {"t": "null", "v": None}
    if isinstance(val, bool):
        return {"t": "bool", "v": val}
    if isinstance(val, int):
        return {"t": "int", "v": val}
    if isinstance(val, float):
        return {"t": "float", "v": val}
    if isinstance(val, FloatKey):
        # The production wire's guard: a non-finite key is refused, never
        # written as nonstandard JSON NaN/Infinity.
        return {"t": "float_key", "v": val.finite_wire_value()}
    if isinstance(val, Decimal):
        return {"t": "decimal", "v": str(val)}
    if isinstance(val, str):
        return {"t": "str", "v": val}
    if isinstance(val, tuple):
        return {"t": "tuple", "v": [_encode_typed_item(x) for x in val]}
    if isinstance(val, list):
        return {"t": "list", "v": [_encode_typed_item(x) for x in val]}
    if isinstance(val, dict):
        return {
            "t": "dict",
            "v": [
                [_encode_typed_item(k), _encode_typed_item(v)] for k, v in val.items()
            ],
        }
    raise TypeError(f"Unsupported cache wire type: {type(val).__name__}")


def _refuse_json_constant(token: str) -> Any:
    raise ValueError(f"nonfinite_json:{token}")


def _decode_typed_item(item: Any) -> Any:
    if not isinstance(item, dict) or "t" not in item:
        return item
    t, v = item.get("t"), item.get("v")
    if t == "float_key":
        # Exactly what the encoder writes: a finite JSON float (never null, an
        # int or a string). ``-0.0`` is read as its one spelling, ``0.0``.
        if type(v) is not float:
            raise ValueError("invalid_float_key")
        return FloatKey(FloatKey(v).finite_wire_value())
    if t == "null_group":
        return NULL_GROUP_KEY
    if t == "null" or v is None:
        return None
    if t == "bool":
        return bool(v)
    if t == "int":
        return int(v)  # type: ignore[arg-type]
    if t == "float":
        return float(v)  # type: ignore[arg-type]
    if t == "decimal":
        return Decimal(str(v))
    if t == "str":
        return str(v)
    if t == "tuple":
        return tuple(
            _decode_typed_item(x) for x in (v if isinstance(v, (list, tuple)) else [])
        )
    if t == "list":
        return list(
            _decode_typed_item(x) for x in (v if isinstance(v, (list, tuple)) else [])
        )
    if t == "dict":
        return {_decode_typed_item(k): _decode_typed_item(value) for k, value in v}
    return v


class _VersionedWireEntries(dict[str, Any]):
    """Wire format dictionary that also supports direct key access for convenience."""

    def __getitem__(self, key: Any) -> Any:
        if key in self:
            return super().__getitem__(key)
        for entry in self.get("entries", []):
            if _decode_typed_item(entry.get("k")) == key:
                return _decode_typed_item(entry.get("v"))
        raise KeyError(key)


def _serialize_cache_values(raw_values: dict[Any, Any]) -> dict[str, Any]:
    return _VersionedWireEntries(
        {
            "__v": 1,
            "entries": [
                {
                    "k": _encode_typed_item(k),
                    "v": _encode_typed_item(v),
                }
                for k, v in raw_values.items()
            ],
        }
    )


def _deserialize_cache_values(data: dict[str, Any]) -> dict[Any, Any]:
    if not isinstance(data, dict) or data.get("__v") != 1 or "entries" not in data:
        return data
    out: dict[Any, Any] = {}
    for entry in data.get("entries", []):
        k = _decode_typed_item(entry.get("k"))
        v = _decode_typed_item(entry.get("v"))
        out[k] = v
    return out


def _extract_runtime_values(
    runtime_state: (
        AggregateCache
        | JoinCacheManager
        | SortedMultisetExtremumCache
        | TopKCache
        | SetCache
    ),
) -> dict[Any, Any]:
    if isinstance(runtime_state, JoinCacheManager):
        return dict(runtime_state.cache.values)
    return dict(runtime_state.values)


def _is_servable(
    runtime_state: (
        AggregateCache
        | JoinCacheManager
        | SortedMultisetExtremumCache
        | TopKCache
        | SetCache
    ),
) -> bool:
    """Whether the state's values are an answer a reader may be served."""
    if isinstance(runtime_state, JoinCacheManager):
        return (
            not runtime_state.aux_state.is_invalidated
            and runtime_state.cache.uncacheable_reason is None
        )
    if isinstance(runtime_state, AggregateCache):
        return runtime_state.uncacheable_reason is None
    if isinstance(runtime_state, SortedMultisetExtremumCache):
        return (
            not runtime_state.is_invalidated
            and runtime_state.uncacheable_reason is None
        )
    return not runtime_state.is_invalidated


class SmplCacheStore(ABC):
    def iter_receipts(self) -> Iterator[dict[str, Any]]:
        """Read retained receipt envelopes; unsupported stores refuse explicitly."""
        raise StoreApplicationError("audit_receipt_iteration_unavailable")

    def reserve_context_key(self, key: str) -> bool:
        """Reserve a fresh partition; durable reuse needs a recovery manifest."""
        raise StoreApplicationError("context_store_reservation_unavailable")

    @abstractmethod
    def get(
        self, key: str | QueryShape, context: ReadContext | None = None
    ) -> Any | None:
        pass

    @abstractmethod
    def set(self, key: str, value: Any) -> None:
        pass

    @abstractmethod
    def delete(self, key: str) -> bool:
        pass

    @abstractmethod
    def apply_certified_decision(
        self, key: str, decision: Decision, *, repaired_value: Any = _UNSET
    ) -> Certificate:
        pass

    def get_watermark(self, stream_id: str = "default") -> str | None:
        return None

    def set_watermark(self, lsn: str, stream_id: str = "default") -> None:
        pass

    def advance_watermark(self, lsn: str, stream_id: str = "default") -> bool:
        if (
            stream_id != "default"
            and parse_postgres_lsn(lsn) is None
            and parse_postgres_lsn(stream_id) is not None
        ):
            eff_lsn, eff_stream = str(stream_id).strip(), str(lsn).strip()
        else:
            eff_lsn, eff_stream = str(lsn).strip(), str(stream_id).strip()
        if not eff_lsn:
            return False
        current = self.get_watermark(eff_stream)
        if current is not None and is_lsn_at_or_below_watermark(eff_lsn, current):
            return False
        self.set_watermark(eff_lsn, eff_stream)
        return True

    def apply_decision(
        self, key: str, decision: Decision, *, repaired_value: Any = _UNSET
    ) -> Certificate:
        return self.apply_certified_decision(
            key, decision, repaired_value=repaired_value
        )


class InMemoryStoreAdapter(SmplCacheStore):
    """
    Process-local dictionary store with bounded, detached receipt custody.

    - At `max_certificates`, `apply_certified_decision` refuses before mutating
      `self._store`, so no applied decision is left without a receipt.
    - Stored and returned `Certificate` instances are deep-copied so caller
      mutations cannot alter retained receipts.
    - Conflicting duplicate `(key, event_id)` receipts are refused before store
      mutation when `event_id` is explicitly populated.
    """

    def __init__(self, max_certificates: int = DEFAULT_MAX_CERTIFICATES) -> None:
        if type(max_certificates) is not int or max_certificates < 1:
            raise ValueError("max_certificates must be a positive int")
        self._store: dict[str, Any] = {}
        self._certificates: list[Certificate] = []
        self._audit_receipts: list[dict[str, Any]] = []
        self._receipt_index: dict[tuple[str, str], tuple[str, str]] = {}
        self._receipt_certs: dict[tuple[str, str], Certificate] = {}
        self._watermarks: dict[str, str] = {}
        self._epochs: dict[str, int] = {}
        self._max_certificates = max_certificates
        self._context_claims: dict[str, object] = {}

    @property
    def max_certificates(self) -> int:
        return self._max_certificates

    def reserve_context_key(self, key: str) -> bool:
        store_key(key)
        if not isinstance(key, ScopedCacheKey):
            raise StoreApplicationError("context_reservation_requires_scoped_key")
        marker = object()
        return self._context_claims.setdefault(key, marker) is marker

    def get(
        self, key: str | QueryShape, context: ReadContext | None = None
    ) -> Any | None:
        return self._store.get(store_key(key, context))

    def set(self, key: str, value: Any) -> None:
        key = store_key(key)
        self._store[key] = value

    def delete(self, key: str) -> bool:
        key = store_key(key)
        if key in self._store:
            del self._store[key]
            return True
        return False

    def get_watermark(self, stream_id: str = "default") -> str | None:
        return self._watermarks.get(stream_id)

    def set_watermark(self, lsn: str, stream_id: str = "default") -> None:
        lsn_str = str(lsn).strip()
        if not lsn_str:
            return
        current = self._watermarks.get(stream_id)
        if current is not None and is_lsn_at_or_below_watermark(lsn_str, current):
            return
        self._watermarks[stream_id] = lsn_str

    def apply_certified_decision(
        self,
        key: str,
        decision: Decision,
        *,
        repaired_value: Any = _UNSET,
    ) -> Certificate:
        _check_context_decision(key, decision)
        epoch = _decision_epoch(decision)
        if epoch is not None:
            current_epoch = self._epochs.get(key, 0)
            if epoch < current_epoch:
                raise StoreApplicationError(
                    f"fenced by higher epoch: requested {epoch} < current {current_epoch}"
                )

        has_repaired = repaired_value is not _UNSET
        cert = _effective_certificate(decision, has_repaired_value=has_repaired)
        watermark_lsn = getattr(decision, "watermark_lsn", None) or getattr(
            cert, "boundary_clock", None
        )
        receipt_id = (key, str(cert.event_id))
        sig = (cert.decision_kind.value, cert.reason_code)
        is_known_evt = bool(cert.event_id and str(cert.event_id) != "unknown")

        if is_known_evt and receipt_id in self._receipt_index:
            if (
                self._receipt_index[receipt_id] != sig
                or self._receipt_certs.get(receipt_id) != cert
            ):
                raise StoreApplicationError(
                    f"conflicting receipt for key={key!r}, event_id={cert.event_id!r}"
                )
            # A historical receipt is not permission to publish an old value again.
            return _clone_certificate(self._receipt_certs[receipt_id])
        else:
            if len(self._certificates) >= self._max_certificates:
                raise StoreApplicationError(
                    f"receipt cap of {self._max_certificates} reached; application refused"
                )

        snap_store = self._store.copy()
        snap_certificates = list(self._certificates)
        snap_audit_receipts = list(self._audit_receipts)
        snap_receipt_index = self._receipt_index.copy()
        snap_receipt_certs = self._receipt_certs.copy()
        snap_watermarks = self._watermarks.copy()
        snap_epochs = self._epochs.copy()

        try:
            if epoch is not None:
                self._epochs[key] = epoch

            if cert.decision_kind == DecisionKind.REPAIR:
                if repaired_value is None:
                    raise StoreApplicationError("repaired cache value readback failed")
                self.set(key, repaired_value)
                readback = self.get(key)
                if (
                    readback is None
                    or key not in self._store
                    or readback != repaired_value
                ):
                    raise StoreApplicationError("repaired cache value readback failed")
            elif cert.decision_kind in (
                DecisionKind.INVALIDATE,
                DecisionKind.UNSUPPORTED,
            ):
                self.delete(key)
                remaining = self.get(key)
                if remaining is not None or key in self._store:
                    raise StoreApplicationError("cache key remains after eviction")

            if watermark_lsn is not None:
                self.advance_watermark(str(watermark_lsn))

            if is_known_evt and receipt_id in self._receipt_index:
                stored_cert = self._receipt_certs.get(receipt_id)
                if stored_cert is not None:
                    return _clone_certificate(stored_cert)
                for existing in reversed(self._certificates):
                    if (
                        existing.shape == cert.shape
                        and str(existing.event_id) == str(cert.event_id)
                        and existing.decision_kind == cert.decision_kind
                        and existing.reason_code == cert.reason_code
                    ):
                        return _clone_certificate(existing)
                return _clone_certificate(cert)

            cloned_cert = _clone_certificate(cert)
            self._certificates.append(cloned_cert)
            self._audit_receipts.append(
                {
                    "cache_key": str(key),
                    "recorded_at": _receipt_time(),
                    "certificate": asdict(cloned_cert),
                }
            )
            if is_known_evt:
                self._receipt_index[receipt_id] = sig
                self._receipt_certs[receipt_id] = _clone_certificate(cert)
        except StoreApplicationError:
            self._store = snap_store
            self._certificates = snap_certificates
            self._audit_receipts = snap_audit_receipts
            self._receipt_index = snap_receipt_index
            self._receipt_certs = snap_receipt_certs
            self._watermarks = snap_watermarks
            self._epochs = snap_epochs
            raise
        except Exception as exc:
            self._store = snap_store
            self._certificates = snap_certificates
            self._audit_receipts = snap_audit_receipts
            self._receipt_index = snap_receipt_index
            self._receipt_certs = snap_receipt_certs
            self._watermarks = snap_watermarks
            self._epochs = snap_epochs
            raise StoreApplicationError("cache application failed") from exc

        return _clone_certificate(cert)

    def get_certificates(self) -> list[Certificate]:
        return [_clone_certificate(c) for c in self._certificates]

    def iter_receipts(self) -> Iterator[dict[str, Any]]:
        return iter(deepcopy(self._audit_receipts))


class RedisStoreAdapter(SmplCacheStore):
    """
    Redis-compatible store adapter; an omitted `redis_client` uses a local JSON
    dictionary for deterministic testing.
    """

    def __init__(self, redis_client: Any = None) -> None:
        self.redis = redis_client
        self._mock_memory: dict[str, str] = {}

    def _raw_get(self, key: str) -> Any:
        if self.redis is not None:
            return self.redis.get(key)
        return self._mock_memory.get(key)

    def reserve_context_key(self, key: str) -> bool:
        store_key(key)
        if not isinstance(key, ScopedCacheKey):
            raise StoreApplicationError("context_reservation_requires_scoped_key")
        claim_key = f"smpl:context-owner:{key}"
        if self.redis is not None:
            if not callable(getattr(self.redis, "setnx", None)):
                raise StoreApplicationError("context_store_reservation_unavailable")
            return bool(self.redis.setnx(claim_key, "reserved"))
        if claim_key in self._mock_memory:
            return False
        self._mock_memory[claim_key] = "reserved"
        return True

    def get(
        self, key: str | QueryShape, context: ReadContext | None = None
    ) -> Any | None:
        key = store_key(key, context)
        value = self._raw_get(key)
        if value is None:
            return None
        if isinstance(value, bytes):
            value = value.decode("utf-8")
        # The writer never emits NaN/Infinity (allow_nan=False); a stored one
        # was planted, and is refused rather than read as a value.
        parsed = json.loads(value, parse_constant=_refuse_json_constant)
        if isinstance(parsed, dict) and parsed.get("__v") == 1 and "entries" in parsed:
            return _deserialize_cache_values(parsed)
        return parsed

    def set(self, key: str, value: Any) -> None:
        key = store_key(key)
        if (
            isinstance(value, dict)
            and not (value.get("__v") == 1 and "entries" in value)
            and not key.startswith("smpl:")
        ):
            payload = _serialize_cache_values(value)
            raw = json.dumps(payload, allow_nan=False)
        else:
            raw = json.dumps(value, allow_nan=False)
        if self.redis is not None:
            self.redis.set(key, raw)
        else:
            self._mock_memory[key] = raw

    def delete(self, key: str) -> bool:
        key = store_key(key)
        if self.redis is not None:
            return bool(self.redis.delete(key))
        if key in self._mock_memory:
            del self._mock_memory[key]
            return True
        return False

    def get_watermark(self, stream_id: str = "default") -> str | None:
        wm_key = f"smpl:watermark:{stream_id}"
        raw = self._raw_get(wm_key)
        if raw is None:
            return None
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        raw_str = str(raw).strip()
        if not raw_str:
            return None
        try:
            parsed = json.loads(raw_str)
            return str(parsed) if parsed is not None else None
        except Exception:
            return raw_str

    def set_watermark(self, lsn: str, stream_id: str = "default") -> None:
        lsn_str = str(lsn).strip()
        if not lsn_str:
            return
        if self.redis is not None and callable(getattr(self.redis, "pipeline", None)):
            wm_key = f"smpl:watermark:{stream_id}"
            try:
                with self.redis.pipeline() as pipe:
                    pipe.watch(wm_key)
                    raw = pipe.get(wm_key)
                    current = json.loads(raw) if raw is not None else None
                    if current is not None and is_lsn_at_or_below_watermark(
                        lsn_str, current
                    ):
                        return
                    pipe.multi()
                    pipe.set(wm_key, json.dumps(lsn_str))
                    pipe.execute()
                return
            except Exception as exc:
                raise StoreApplicationError(
                    "watermark publication failed; recover from store"
                ) from exc
        current = self.get_watermark(stream_id)
        if current is not None and is_lsn_at_or_below_watermark(lsn_str, current):
            return
        wm_key = f"smpl:watermark:{stream_id}"
        raw = json.dumps(lsn_str)
        if self.redis is not None:
            self.redis.set(wm_key, raw)
        else:
            self._mock_memory[wm_key] = raw

    def apply_certified_decision(
        self,
        key: str,
        decision: Decision,
        *,
        repaired_value: Any = _UNSET,
    ) -> Certificate:
        _check_context_decision(key, decision)
        if self.redis is not None and callable(getattr(self.redis, "pipeline", None)):
            return self._apply_transaction(key, decision, repaired_value)
        epoch = _decision_epoch(decision)
        has_repaired = repaired_value is not _UNSET
        cert = _effective_certificate(decision, has_repaired_value=has_repaired)
        watermark_lsn = getattr(decision, "watermark_lsn", None) or getattr(
            cert, "boundary_clock", None
        )
        cert_key = f"smpl:cert:{key}:{cert.event_id}"
        epoch_key = f"smpl:epoch:{key}"
        wm_key = "smpl:watermark:default"

        key_modified = False
        cert_written = False
        wm_modified = False
        epoch_modified = False

        prev_raw_value = None
        prev_cert_raw = None
        prev_wm_raw = None
        prev_epoch_raw = None

        def _raw_set_or_del(k: str, prev: Any) -> None:
            if prev is None:
                if self.redis is not None:
                    try:
                        self.redis.delete(k)
                    except Exception:
                        pass
                self._mock_memory.pop(k, None)
            else:
                raw_str = prev.decode("utf-8") if isinstance(prev, bytes) else str(prev)
                if self.redis is not None:
                    self.redis.set(k, raw_str)
                else:
                    self._mock_memory[k] = raw_str

        try:
            # 1. Epoch fencing
            if epoch is not None:
                existing_epoch_raw = self._raw_get(epoch_key)
                if existing_epoch_raw is not None:
                    try:
                        if isinstance(existing_epoch_raw, bytes):
                            existing_epoch_raw = existing_epoch_raw.decode("utf-8")
                        cur_epoch = json.loads(existing_epoch_raw)
                        if type(cur_epoch) is not int or cur_epoch < 0:
                            raise StoreApplicationError("invalid stored epoch")
                        if epoch < cur_epoch:
                            raise StoreApplicationError(
                                f"fenced by higher epoch: requested {epoch} < current {cur_epoch}"
                            )
                    except (ValueError, TypeError) as exc:
                        raise StoreApplicationError("invalid stored epoch") from exc

            # 2. Conflicting receipt check before mutation
            existing_raw = self._raw_get(cert_key)
            if (
                existing_raw is not None
                and cert.event_id
                and str(cert.event_id) != "unknown"
            ):
                if isinstance(existing_raw, bytes):
                    existing_raw = existing_raw.decode("utf-8")
                existing = json.loads(existing_raw)
                expected = asdict(cert)
                expected.update(
                    decision=cert.decision_kind.value, reason=cert.reason_code
                )
                if (
                    any(existing.get(k) != v for k, v in expected.items())
                    or existing.get("cache_key", key) != key
                ):
                    raise StoreApplicationError(
                        f"conflicting receipt for key={key!r}, event_id={cert.event_id!r}"
                    )
                return _clone_certificate(cert)

            # 3. Snapshot values
            prev_raw_value = self._raw_get(key)
            prev_cert_raw = existing_raw
            prev_wm_raw = self._raw_get(wm_key) if watermark_lsn is not None else None
            prev_epoch_raw = self._raw_get(epoch_key) if epoch is not None else None

            # 4. Mutate cache key
            if cert.decision_kind == DecisionKind.REPAIR:
                if repaired_value is None:
                    raise StoreApplicationError("repaired cache value readback failed")
                self.set(key, repaired_value)
                key_modified = True
                readback = self.get(key)
                if (
                    readback is None
                    or self._raw_get(key) is None
                    or readback != repaired_value
                ):
                    raise StoreApplicationError("repaired cache value readback failed")
            elif cert.decision_kind in (
                DecisionKind.INVALIDATE,
                DecisionKind.UNSUPPORTED,
            ):
                self.delete(key)
                key_modified = True
                if self._raw_get(key) is not None:
                    raise StoreApplicationError("cache key remains after eviction")

            # 5. Persist receipt
            payload = asdict(cert)
            payload.update(
                decision=cert.decision_kind.value,
                reason=cert.reason_code,
                cache_key=str(key),
                recorded_at=_receipt_time(),
            )
            cert_json = json.dumps(payload)
            if self.redis is not None:
                if self.redis.set(cert_key, cert_json) is not True:
                    raise StoreApplicationError(
                        "receipt persistence was not acknowledged"
                    )
            else:
                self._mock_memory[cert_key] = cert_json
            cert_written = True

            # 6. Monotonic watermark advance
            if watermark_lsn is not None:
                self.advance_watermark(str(watermark_lsn))
                wm_modified = True

            # 7. Record epoch
            if epoch is not None:
                epoch_raw = json.dumps(epoch)
                if self.redis is not None:
                    self.redis.set(epoch_key, epoch_raw)
                else:
                    self._mock_memory[epoch_key] = epoch_raw
                epoch_modified = True

        except StoreApplicationError:
            if key_modified:
                _raw_set_or_del(key, prev_raw_value)
            if cert_written:
                _raw_set_or_del(cert_key, prev_cert_raw)
            if wm_modified:
                _raw_set_or_del(wm_key, prev_wm_raw)
            if epoch_modified:
                _raw_set_or_del(epoch_key, prev_epoch_raw)
            raise
        except Exception as exc:
            if key_modified:
                _raw_set_or_del(key, prev_raw_value)
            if cert_written:
                _raw_set_or_del(cert_key, prev_cert_raw)
            if wm_modified:
                _raw_set_or_del(wm_key, prev_wm_raw)
            if epoch_modified:
                _raw_set_or_del(epoch_key, prev_epoch_raw)
            raise StoreApplicationError(
                "cache application or receipt persistence failed"
            ) from exc

        return _clone_certificate(cert)

    def iter_receipts(self) -> Iterator[dict[str, Any]]:
        from smplcache.audit import AuditError, strict_json, normalize_receipt

        if self.redis is not None:
            if not callable(getattr(self.redis, "scan_iter", None)):
                raise StoreApplicationError("audit_scan_unavailable")
            keys = sorted(set(self.redis.scan_iter(match="smpl:cert:*")))
        else:
            keys = sorted(k for k in self._mock_memory if k.startswith("smpl:cert:"))
        for raw_key in keys:
            key = (
                raw_key.decode("utf-8") if isinstance(raw_key, bytes) else str(raw_key)
            )
            raw = self._raw_get(key)
            if raw is None:
                raise AuditError("audit_receipt_disappeared_during_scan")
            data = strict_json(raw)
            if not isinstance(data, dict) or type(data.get("event_id")) is not str:
                raise AuditError("audit_receipt_identity_missing")
            suffix = ":" + data["event_id"]
            if not key.endswith(suffix):
                raise AuditError("audit_receipt_key_mismatch")
            cache_key = key[len("smpl:cert:") : -len(suffix)]
            if data.get("cache_key", cache_key) != cache_key:
                raise AuditError("audit_receipt_key_mismatch")
            data["cache_key"] = cache_key
            yield normalize_receipt(data)

    def _apply_transaction(
        self, key: str, decision: Decision, repaired_value: Any
    ) -> Certificate:
        """Publish one watched generation; never compensate over another writer.

        Redis clients use WATCH/MULTI/EXEC. The dictionary implementation above
        is the deterministic staging model, not a distributed transaction.
        An EXEC transport failure is an unknown outcome: callers must recover
        from the receipt/store rather than assume rollback or blindly replay.
        """
        if key.startswith("smpl:"):
            raise StoreApplicationError("cache key uses reserved metadata namespace")
        cert = _effective_certificate(
            decision, has_repaired_value=repaired_value is not _UNSET
        )
        keys = [
            key,
            f"smpl:cert:{key}:{cert.event_id}",
            f"smpl:epoch:{key}",
            "smpl:watermark:default",
        ]
        try:
            with self.redis.pipeline() as pipe:
                pipe.watch(*keys)
                staged = RedisStoreAdapter()
                for name in keys:
                    raw = pipe.get(name)
                    if raw is not None:
                        staged._mock_memory[name] = (
                            raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
                        )
                result = staged.apply_certified_decision(
                    key, decision, repaired_value=repaired_value
                )
                pipe.multi()
                for name in keys:
                    if name in staged._mock_memory:
                        pipe.set(name, staged._mock_memory[name])
                    else:
                        pipe.delete(name)
                pipe.execute()
                return result
        except StoreApplicationError:
            raise
        except Exception as exc:
            raise StoreApplicationError(
                "atomic publication failed or outcome unknown; recover from store"
            ) from exc


class RegisteredShapesRegistry:
    """
    Registry binding `QueryShape` / `MultiTableJoinShape` instances to an
    `InMemoryStoreAdapter` and tracking effective applied decision telemetry.
    """

    def __init__(
        self,
        max_certificates: int | SmplCacheStore = DEFAULT_MAX_CERTIFICATES,
        *,
        store: SmplCacheStore | None = None,
        stream_id: str = "default",
    ) -> None:
        self.shapes: dict[str, QueryShape | MultiTableJoinShape | SetOperationShape] = (
            {}
        )
        self.runtime_states: dict[
            str,
            AggregateCache
            | JoinCacheManager
            | SortedMultisetExtremumCache
            | TopKCache
            | SetCache,
        ] = {}
        self.aux_states: dict[str, JoinAuxState] = {}
        self.substrates: dict[str, ColdRebuildSubstrate] = {}
        if isinstance(max_certificates, SmplCacheStore):
            self.store: SmplCacheStore = max_certificates
        elif store is not None:
            self.store = store
        else:
            self.store = InMemoryStoreAdapter(max_certificates=max_certificates)
        self.stream_id = stream_id
        self._applied_events: dict[tuple[str, str], dict[str, Any]] = {}
        # Each shape's last refused rebuild, as its result reported it. Kept
        # so a duplicate replay still tells the consumer the cache cannot
        # serve; a clean rebuild removes it.
        self._rebuild_refusals: dict[str, dict[str, Any]] = {}
        self._applied_event_ids: set[str] = set()
        self._current_batch_lsn: str | None = None
        self.decision_counts: dict[str, int] = {
            "preserve": 0,
            "repair": 0,
            "invalidate": 0,
            "unsupported": 0,
        }

    def get_watermark(self, stream_id: str | None = None) -> str | None:
        return self.store.get_watermark(stream_id or self.stream_id)

    def set_watermark(self, lsn: str, stream_id: str | None = None) -> None:
        self._current_batch_lsn = None
        self.store.set_watermark(lsn, stream_id or self.stream_id)

    def register_shape(
        self,
        shape: QueryShape | MultiTableJoinShape | SetOperationShape,
        *,
        runtime_state: (
            AggregateCache
            | JoinCacheManager
            | SortedMultisetExtremumCache
            | TopKCache
            | SetCache
            | None
        ) = None,
        aux_state: JoinAuxState | None = None,
        substrate: ColdRebuildSubstrate | None = None,
        initial_value: Any = _UNSET,
    ) -> None:
        if isinstance(shape, QueryShape) and (
            shape.context_keys or shape.bound_context_key
        ):
            raise MissingReadContext(
                "Use ContextPartitionedCache for scoped registration"
            )
        if isinstance(runtime_state, TopKCache) and runtime_state.shape != shape:
            raise ValueError("topk_shape_mismatch")
        if isinstance(shape, SetOperationShape) and (
            not isinstance(runtime_state, SetCache) or runtime_state.shape != shape
        ):
            raise ValueError("set_matching_runtime_required")
        if isinstance(runtime_state, SetCache) and runtime_state.shape != shape:
            raise ValueError("set_shape_mismatch")
        if isinstance(runtime_state, SetCache) and runtime_state.is_invalidated:
            raise ValueError("set_runtime_requires_snapshot")
        if isinstance(shape, MultiTableJoinShape) and shape.membership is not None:
            if (
                not isinstance(runtime_state, JoinCacheManager)
                or runtime_state.shape != shape
            ):
                raise ValueError("membership_matching_runtime_required")
            if (
                runtime_state.aux_state.is_invalidated
                or not runtime_state.cache._from_rows
            ):
                raise ValueError("membership_runtime_requires_snapshot")
        if (
            isinstance(runtime_state, JoinCacheManager)
            and runtime_state.shape.membership is not None
            and runtime_state.shape != shape
        ):
            raise ValueError("membership_shape_mismatch")
        self.shapes[shape.name] = shape
        self._rebuild_refusals.pop(shape.name, None)
        if runtime_state is not None:
            self.runtime_states[shape.name] = runtime_state
            if _is_servable(runtime_state):
                self.store.set(shape.name, _extract_runtime_values(runtime_state))
            else:
                # A stored ``{}`` reads as a cached empty answer. An unbuilt,
                # invalidated or refused state has no answer: readers must
                # find no key and go to origin, as after an INVALIDATE.
                self.store.delete(shape.name)
        else:
            self.runtime_states.pop(shape.name, None)
            if initial_value is not _UNSET:
                self.store.set(shape.name, initial_value)
        if aux_state is not None:
            self.aux_states[shape.name] = aux_state
        else:
            self.aux_states.pop(shape.name, None)
        if substrate is not None:
            self.substrates[shape.name] = substrate
        else:
            self.substrates.pop(shape.name, None)

    def register(
        self,
        shape: QueryShape | MultiTableJoinShape | SetOperationShape,
        *,
        runtime_state: (
            AggregateCache
            | JoinCacheManager
            | SortedMultisetExtremumCache
            | TopKCache
            | SetCache
            | None
        ) = None,
        aux_state: JoinAuxState | None = None,
        substrate: ColdRebuildSubstrate | None = None,
        initial_value: Any = _UNSET,
    ) -> None:
        self.register_shape(
            shape,
            runtime_state=runtime_state,
            aux_state=aux_state,
            substrate=substrate,
            initial_value=initial_value,
        )

    def _shape_matches_event(
        self,
        shape: QueryShape | MultiTableJoinShape | SetOperationShape,
        event: WriteEvent,
    ) -> bool:
        evt_rel = normalize_relation(event.relation)
        if isinstance(shape, SetOperationShape) or (
            isinstance(shape, MultiTableJoinShape) and shape.membership is not None
        ):
            from smplcache.smplcache import _ambiguous_relation

            return (
                evt_rel in ("", "*")
                or evt_rel in shape.relations()
                or any(_ambiguous_relation(r, evt_rel) for r in shape.relations())
            )
        if isinstance(shape, (MultiTableJoinShape, SetOperationShape)):
            return evt_rel in shape.relations()
        return normalize_relation(shape.relation) == evt_rel

    def _invalidate_runtime_state(
        self,
        runtime_state: (
            AggregateCache
            | JoinCacheManager
            | SortedMultisetExtremumCache
            | TopKCache
            | SetCache
        ),
        aux_state: JoinAuxState | None = None,
    ) -> None:
        if isinstance(runtime_state, JoinCacheManager):
            runtime_state.aux_state.is_invalidated = True
            runtime_state.cache._from_rows = False
            runtime_state.cache.values.clear()
            runtime_state.cache._group_state.clear()
        elif isinstance(runtime_state, (TopKCache, SetCache)):
            runtime_state.invalidate()
        elif isinstance(runtime_state, SortedMultisetExtremumCache):
            runtime_state.is_invalidated = True
            runtime_state.values.clear()
            runtime_state._windows.clear()
            runtime_state._group_counts.clear()
            runtime_state._truncated_groups.clear()
            runtime_state._truncation_bound.clear()
        else:
            runtime_state._from_rows = False
            runtime_state.values.clear()
            runtime_state._group_state.clear()
            runtime_state._distinct_counts.clear()
            if aux_state is not None:
                aux_state.is_invalidated = True

    def _rebuild_from_substrate(
        self,
        shape: QueryShape | MultiTableJoinShape | SetOperationShape,
        runtime_state: (
            AggregateCache
            | JoinCacheManager
            | SortedMultisetExtremumCache
            | TopKCache
            | SetCache
        ),
        substrate: ColdRebuildSubstrate,
    ) -> SourceTypeRefused | None:
        """Rebuild and publish the shape; return the refusal if it was refused.

        A refusal leaves the runtime state emptied and invalidated and nothing
        published. A set rebuild's refusal is raised instead of returned;
        ``process_write_event`` records it as that shape's result either way.
        """
        try:
            self._rebuild_runtime_state(shape, runtime_state, substrate)
        except SourceTypeRefused as refused:
            # Refused, not an error: the certified INVALIDATE already removed
            # the stored value, so reads go to origin. The runtime state must
            # not stay seeded either, or a later REPAIR would publish a value
            # that silently omits the refused rows (e.g. float_not_exact).
            self._invalidate_runtime_state(
                runtime_state, self.aux_states.get(shape.name)
            )
            cache = (
                runtime_state.cache
                if isinstance(runtime_state, JoinCacheManager)
                else runtime_state
            )
            if isinstance(cache, (AggregateCache, SortedMultisetExtremumCache)):
                cache.uncacheable_reason = refused.reason
            if isinstance(runtime_state, SetCache):
                # Set rebuilds keep their established contract: the refusal
                # propagates (the state is already invalidated above).
                raise
            return refused
        rebuilt = (
            runtime_state.cache
            if isinstance(runtime_state, JoinCacheManager)
            else runtime_state
        )
        if isinstance(rebuilt, (AggregateCache, SortedMultisetExtremumCache)):
            # A clean rebuild is what makes a refused query cacheable again.
            rebuilt.uncacheable_reason = None
        self.store.set(shape.name, _extract_runtime_values(runtime_state))
        return None

    def _rebuild_runtime_state(
        self,
        shape: QueryShape | MultiTableJoinShape | SetOperationShape,
        runtime_state: (
            AggregateCache
            | JoinCacheManager
            | SortedMultisetExtremumCache
            | TopKCache
            | SetCache
        ),
        substrate: ColdRebuildSubstrate,
    ) -> None:
        if isinstance(runtime_state, JoinCacheManager):
            substrate.rebuild_join_manager(runtime_state)
        elif isinstance(runtime_state, SetCache):
            runtime_state.invalidate()
            with substrate.consistent_snapshot():
                tables = {
                    rel: substrate.fetch_table_rows(
                        rel,
                        preserve_types=True,
                        typed_columns=runtime_state.shape.table_required_evidence(rel),
                    )
                    for rel in runtime_state.shape.relations()
                }
            runtime_state.rebuild(tables)
        elif isinstance(runtime_state, TopKCache):
            substrate.rebuild_topk_cache(runtime_state)
        elif isinstance(runtime_state, SortedMultisetExtremumCache):
            substrate.rebuild_extremum_cache(runtime_state)
        else:
            if isinstance(shape, SetOperationShape):
                raise ValueError("set_matching_runtime_required")
            rebuilt = substrate.rebuild_aggregate_cache(shape)
            runtime_state.values = dict(rebuilt.values)
            runtime_state._group_state = dict(rebuilt._group_state)
            runtime_state._distinct_counts = {
                key: dict(counts) for key, counts in rebuilt._distinct_counts.items()
            }
            runtime_state._count_distinct = rebuilt._count_distinct
            runtime_state._having = rebuilt._having
            runtime_state._feature_identity = rebuilt._feature_identity
            runtime_state._from_rows = True
            if isinstance(shape, MultiTableJoinShape) and shape.name in self.aux_states:
                old_aux = self.aux_states[shape.name]
                tables = {
                    rel: substrate.fetch_table_rows(rel) for rel in shape.relations()
                }
                new_aux = JoinAuxState.from_tables(
                    shape,
                    tables,
                    primary_keys=old_aux.primary_keys,
                    eviction_policy=old_aux.eviction_policy,
                    lfu_decay_window=old_aux.lfu_decay_window,
                    lfu_decay_factor=old_aux.lfu_decay_factor,
                    window_ratio=old_aux.window_ratio,
                    adapt_epoch_size=old_aux.adapt_epoch_size,
                    max_total_rows=old_aux.max_total_rows,
                    max_rows_per_table=old_aux.max_rows_per_table,
                    max_fk_fanout=old_aux.max_fk_fanout,
                    max_tombstones=old_aux.max_tombstones,
                )
                old_aux.__dict__.update(new_aux.__dict__)
                self.aux_states[shape.name] = old_aux

    @staticmethod
    def _refusal_fields(refused: SourceTypeRefused) -> dict[str, Any]:
        """A refused rebuild's outcome, reported beside the event's decision:
        the source was refused, nothing is cached, the query is answered from
        origin."""
        return {
            "rebuild_decision": DecisionKind.UNSUPPORTED.value,
            "rebuild_reason": (
                UNCACHEABLE_FLOAT_AGGREGATE
                if isinstance(refused, FloatNotExact)
                else UNCACHEABLE_SOURCE_TYPE
            ),
            "uncacheable_reason": refused.reason,
        }

    def _current_refusal_fields(self, name: str) -> dict[str, Any]:
        """The shape's eligibility now: the refusal fields if it cannot serve.

        A cache that carries ``uncacheable_reason`` is its own record (it is
        also cleared by rebuilds made outside the registry, and checkpointed);
        a top-k or set state is refused while it stays invalidated after a
        refused rebuild. That record lives in this registry only: a new
        registry over the same state reports no refusal (telemetry only, as
        nothing is published for an invalidated state).
        """
        runtime_state = self.runtime_states.get(name)
        cache = (
            runtime_state.cache
            if isinstance(runtime_state, JoinCacheManager)
            else runtime_state
        )
        if isinstance(cache, (AggregateCache, SortedMultisetExtremumCache)):
            reason = cache.uncacheable_reason
            if reason is None:
                return {}
            return self._refusal_fields(
                FloatNotExact(reason)
                if reason == FloatNotExact.reason
                else SourceTypeRefused(reason, reason=reason)
            )
        recorded = self._rebuild_refusals.get(name)
        if recorded is None or not getattr(runtime_state, "is_invalidated", True):
            return {}
        return dict(recorded)

    @staticmethod
    def _event_payload_signature(event: WriteEvent) -> tuple[Any, ...]:
        return (
            normalize_relation(event.relation),
            event.operation,
            tuple(sorted((str(k), repr(v)) for k, v in event.old.items())),
            tuple(sorted((str(k), repr(v)) for k, v in event.new.items())),
        )

    def process_write_event(self, event: WriteEvent) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        store_wm = self.store.get_watermark(self.stream_id)
        evt_lsn = (
            str(event.boundary_clock).strip()
            if event.boundary_clock is not None and str(event.boundary_clock).strip()
            else None
        )
        evt_id = str(event.event_id) if event.event_id else "unknown"
        is_known_evt_id = evt_id not in _NON_UNIQUE_DEFAULT_EVENT_IDS
        evt_sig = self._event_payload_signature(event)

        is_fresh_batch_sibling = (
            evt_lsn is not None
            and store_wm is not None
            and evt_lsn == str(store_wm).strip()
            and self._current_batch_lsn == evt_lsn
            and is_known_evt_id
            and evt_id.startswith(f"wal_{evt_lsn}_")
            and evt_id not in self._applied_event_ids
        )
        lsn_already_applied = (
            evt_lsn is not None
            and store_wm is not None
            and is_lsn_at_or_below_watermark(evt_lsn, store_wm)
            and not is_fresh_batch_sibling
        )

        matched_any = False
        skipped_any = False
        for shape in self.shapes.values():
            if self._shape_matches_event(shape, event):
                matched_any = True
                applied_key = (shape.name, evt_id)
                already_applied_entry = (
                    self._applied_events.get(applied_key) if is_known_evt_id else None
                )
                if lsn_already_applied or (
                    already_applied_entry is not None
                    and already_applied_entry.get("sig") == evt_sig
                ):
                    skipped_any = True
                    dup_cert = Certificate(
                        shape=shape.name,
                        event_id=evt_id,
                        relation=(
                            shape.base_relation
                            if isinstance(shape, MultiTableJoinShape)
                            else shape.relation
                        ),
                        decision_kind=DecisionKind.PRESERVE,
                        reason_code="duplicate_lsn_skipped",
                        boundary_clock=evt_lsn or store_wm,
                    )
                    results.append(
                        {
                            "shape": shape.name,
                            "decision": DecisionKind.PRESERVE.value,
                            "reason": "duplicate_lsn_skipped",
                            "proposed_decision": DecisionKind.PRESERVE.value,
                            "certificate": asdict(dup_cert),
                            # Nothing was applied, but a consumer reading the
                            # rebuild fields must still see a refused shape.
                            **self._current_refusal_fields(shape.name),
                        }
                    )
                    continue

                refused: SourceTypeRefused | None = None
                rebuilt = False
                runtime_state = self.runtime_states.get(shape.name)
                if runtime_state is not None:
                    staged_runtime = deepcopy(runtime_state)
                    current_aux = self.aux_states.get(shape.name)
                    staged_aux = (
                        deepcopy(current_aux) if current_aux is not None else None
                    )

                    if isinstance(staged_runtime, JoinCacheManager):
                        dec = staged_runtime.process_event(event)
                    elif isinstance(
                        staged_runtime,
                        (SortedMultisetExtremumCache, TopKCache, SetCache),
                    ):
                        dec = staged_runtime.process(event)
                    elif isinstance(shape, MultiTableJoinShape):
                        dec = process_join_event(
                            shape,
                            staged_runtime,
                            event,
                            staged_aux,
                        )
                    else:
                        if isinstance(shape, SetOperationShape):
                            raise ValueError("set_matching_runtime_required")
                        dec = process_event(shape, staged_runtime, event)

                    try:
                        if dec.kind == DecisionKind.REPAIR:
                            repaired_payload = _extract_runtime_values(staged_runtime)
                            cert = self.store.apply_certified_decision(
                                shape.name,
                                dec,
                                repaired_value=repaired_payload,
                            )
                        else:
                            cert = self.store.apply_certified_decision(
                                shape.name,
                                dec,
                            )
                    except StoreApplicationError:
                        self._invalidate_runtime_state(
                            runtime_state, self.aux_states.get(shape.name)
                        )
                        raise
                    except Exception as exc:
                        self._invalidate_runtime_state(
                            runtime_state, self.aux_states.get(shape.name)
                        )
                        raise StoreApplicationError("store application error") from exc

                    runtime_state.__dict__.update(staged_runtime.__dict__)
                    self.runtime_states[shape.name] = runtime_state
                    if current_aux is not None and staged_aux is not None:
                        current_aux.__dict__.update(staged_aux.__dict__)
                        self.aux_states[shape.name] = current_aux

                    if cert.decision_kind in (
                        DecisionKind.INVALIDATE,
                        DecisionKind.UNSUPPORTED,
                    ):
                        substrate = self.substrates.get(shape.name)
                        if substrate is not None:
                            rebuilt = True
                            try:
                                refused = self._rebuild_from_substrate(
                                    shape, runtime_state, substrate
                                )
                            except SourceTypeRefused as set_refused:
                                # A refused set rebuild is this shape's
                                # outcome, like any other: raising here would
                                # lose the other shapes' results and stall the
                                # stream on every later event.
                                refused = set_refused
                        else:
                            self._invalidate_runtime_state(
                                runtime_state,
                                current_aux,
                            )
                else:
                    if isinstance(shape, MultiTableJoinShape):
                        dec = certify_join_event(shape, event, None)
                    elif isinstance(shape, SetOperationShape):
                        dec = certify_set_event(shape, event)
                    else:
                        dec = certify_event(shape, event)
                    cert = self.store.apply_certified_decision(shape.name, dec)

                self.decision_counts[cert.decision_kind.value] += 1
                res_entry = {
                    "shape": shape.name,
                    "decision": cert.decision_kind.value,
                    "reason": cert.reason_code,
                    "proposed_decision": dec.kind.value,
                    "certificate": asdict(cert),
                }
                if refused is not None:
                    # "decision"/"reason" stay the event's certified decision:
                    # it is what the store applied and its receipt must not
                    # depend on the substrate's contents. The rebuild's own
                    # outcome is reported beside it.
                    fields = self._refusal_fields(refused)
                    res_entry.update(fields)
                    self._rebuild_refusals[shape.name] = fields
                elif rebuilt:
                    self._rebuild_refusals.pop(shape.name, None)
                if is_known_evt_id:
                    self._applied_events[applied_key] = {
                        "sig": evt_sig,
                        "result": res_entry,
                    }
                results.append(res_entry)

        if matched_any and not skipped_any:
            if is_known_evt_id:
                self._applied_event_ids.add(evt_id)
            if (
                evt_lsn is not None
                and not evt_lsn.lower().startswith("seq:")
                and parse_postgres_lsn(evt_lsn) is not None
            ):
                self._current_batch_lsn = evt_lsn
                self.store.set_watermark(evt_lsn, self.stream_id)
        elif skipped_any:
            self._current_batch_lsn = None

        return results


__all__ = [
    "DEFAULT_MAX_CERTIFICATES",
    "InMemoryStoreAdapter",
    "RedisStoreAdapter",
    "RegisteredShapesRegistry",
    "SmplCacheStore",
    "StoreApplicationError",
]
