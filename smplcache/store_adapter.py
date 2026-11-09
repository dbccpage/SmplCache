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
from dataclasses import asdict, replace
from decimal import Decimal
import json
from typing import TYPE_CHECKING, Any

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
from smplcache.smplcache import (
    AggregateCache,
    Certificate,
    Decision,
    DecisionKind,
    QueryShape,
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


def _serialize_cache_values(raw_values: dict[Any, Any]) -> dict[Any, Any]:
    out: dict[Any, Any] = {}
    for k, v in raw_values.items():
        norm_k = str(k) if not isinstance(k, (int, str)) else k
        if isinstance(v, Decimal):
            norm_v: Any = int(v) if v == v.to_integral_value() else float(v)
        else:
            norm_v = v
        out[norm_k] = norm_v
    return out


def _extract_runtime_values(
    runtime_state: AggregateCache | JoinCacheManager | SortedMultisetExtremumCache,
) -> dict[Any, Any]:
    if isinstance(runtime_state, JoinCacheManager):
        return _serialize_cache_values(runtime_state.cache.values)
    return _serialize_cache_values(runtime_state.values)


class SmplCacheStore(ABC):
    @abstractmethod
    def get(self, key: str) -> Any | None:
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
        self._receipt_index: dict[tuple[str, str], tuple[str, str]] = {}
        self._receipt_certs: dict[tuple[str, str], Certificate] = {}
        self._watermarks: dict[str, str] = {}
        self._max_certificates = max_certificates

    @property
    def max_certificates(self) -> int:
        return self._max_certificates

    def get(self, key: str) -> Any | None:
        return self._store.get(key)

    def set(self, key: str, value: Any) -> None:
        self._store[key] = value

    def delete(self, key: str) -> bool:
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
        self, key: str, decision: Decision, *, repaired_value: Any = _UNSET
    ) -> Certificate:
        has_repaired = repaired_value is not _UNSET
        cert = _effective_certificate(decision, has_repaired_value=has_repaired)
        receipt_id = (key, str(cert.event_id))
        sig = (cert.decision_kind.value, cert.reason_code)
        if (
            cert.event_id
            and str(cert.event_id) != "unknown"
            and receipt_id in self._receipt_index
        ):
            if self._receipt_index[receipt_id] != sig:
                raise StoreApplicationError(
                    f"conflicting receipt for key={key!r}, event_id={cert.event_id!r}"
                )
            try:
                if cert.decision_kind == DecisionKind.REPAIR:
                    if repaired_value is None:
                        raise StoreApplicationError(
                            "repaired cache value readback failed"
                        )
                    self.set(key, repaired_value)
                    readback = self.get(key)
                    if (
                        readback is None
                        or key not in self._store
                        or readback != repaired_value
                    ):
                        raise StoreApplicationError(
                            "repaired cache value readback failed"
                        )
                elif cert.decision_kind in (
                    DecisionKind.INVALIDATE,
                    DecisionKind.UNSUPPORTED,
                ):
                    self.delete(key)
                    remaining = self.get(key)
                    if remaining is not None or key in self._store:
                        raise StoreApplicationError("cache key remains after eviction")
            except StoreApplicationError:
                raise
            except Exception as exc:
                raise StoreApplicationError("cache application failed") from exc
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

        if len(self._certificates) >= self._max_certificates:
            raise StoreApplicationError(
                f"receipt cap of {self._max_certificates} reached; application refused"
            )
        try:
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
            cloned_cert = _clone_certificate(cert)
            self._certificates.append(cloned_cert)
            if cert.event_id and str(cert.event_id) != "unknown":
                self._receipt_index[receipt_id] = sig
                self._receipt_certs[receipt_id] = _clone_certificate(cert)
        except StoreApplicationError:
            raise
        except Exception as exc:
            raise StoreApplicationError("cache application failed") from exc
        return _clone_certificate(cert)

    def get_certificates(self) -> list[Certificate]:
        return [_clone_certificate(c) for c in self._certificates]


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

    def get(self, key: str) -> Any | None:
        value = self._raw_get(key)
        return json.loads(value) if value is not None else None

    def set(self, key: str, value: Any) -> None:
        raw = json.dumps(value)
        if self.redis is not None:
            self.redis.set(key, raw)
        else:
            self._mock_memory[key] = raw

    def delete(self, key: str) -> bool:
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
        self, key: str, decision: Decision, *, repaired_value: Any = _UNSET
    ) -> Certificate:
        has_repaired = repaired_value is not _UNSET
        cert = _effective_certificate(decision, has_repaired_value=has_repaired)
        cert_key = f"smpl:cert:{key}:{cert.event_id}"
        try:
            existing_raw = self._raw_get(cert_key)
            if (
                existing_raw is not None
                and cert.event_id
                and str(cert.event_id) != "unknown"
            ):
                existing = json.loads(existing_raw)
                if (
                    existing.get("decision") != cert.decision_kind.value
                    or existing.get("reason") != cert.reason_code
                ):
                    raise StoreApplicationError(
                        f"conflicting receipt for key={key!r}, event_id={cert.event_id!r}"
                    )
            if cert.decision_kind == DecisionKind.REPAIR:
                if repaired_value is None:
                    raise StoreApplicationError("repaired cache value readback failed")
                expected_value = json.loads(json.dumps(repaired_value))
                self.set(key, repaired_value)
                readback = self.get(key)
                if (
                    readback is None
                    or self._raw_get(key) is None
                    or readback != expected_value
                ):
                    raise StoreApplicationError("repaired cache value readback failed")
            elif cert.decision_kind in (
                DecisionKind.INVALIDATE,
                DecisionKind.UNSUPPORTED,
            ):
                self.delete(key)
                if self._raw_get(key) is not None:
                    raise StoreApplicationError("cache key remains after eviction")
            payload = asdict(cert)
            payload.update(
                decision=cert.decision_kind.value,
                reason=cert.reason_code,
            )
            cert_json = json.dumps(payload)
            if self.redis is not None:
                if self.redis.set(cert_key, cert_json) is not True:
                    raise StoreApplicationError(
                        "receipt persistence was not acknowledged"
                    )
            else:
                self._mock_memory[cert_key] = cert_json
        except StoreApplicationError:
            raise
        except Exception as exc:
            raise StoreApplicationError(
                "cache application or receipt persistence failed"
            ) from exc
        return _clone_certificate(cert)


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
        self.shapes: dict[str, QueryShape | MultiTableJoinShape] = {}
        self.runtime_states: dict[
            str, AggregateCache | JoinCacheManager | SortedMultisetExtremumCache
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
        shape: QueryShape | MultiTableJoinShape,
        *,
        runtime_state: (
            AggregateCache | JoinCacheManager | SortedMultisetExtremumCache | None
        ) = None,
        aux_state: JoinAuxState | None = None,
        substrate: ColdRebuildSubstrate | None = None,
        initial_value: Any = _UNSET,
    ) -> None:
        self.shapes[shape.name] = shape
        if runtime_state is not None:
            self.runtime_states[shape.name] = runtime_state
            self.store.set(shape.name, _extract_runtime_values(runtime_state))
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
        shape: QueryShape | MultiTableJoinShape,
        *,
        runtime_state: (
            AggregateCache | JoinCacheManager | SortedMultisetExtremumCache | None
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
        self, shape: QueryShape | MultiTableJoinShape, event: WriteEvent
    ) -> bool:
        evt_rel = normalize_relation(event.relation)
        if isinstance(shape, MultiTableJoinShape):
            return evt_rel in shape.relations()
        return normalize_relation(shape.relation) == evt_rel

    def _invalidate_runtime_state(
        self,
        runtime_state: AggregateCache | JoinCacheManager | SortedMultisetExtremumCache,
        aux_state: JoinAuxState | None = None,
    ) -> None:
        if isinstance(runtime_state, JoinCacheManager):
            runtime_state.aux_state.is_invalidated = True
            runtime_state.cache._from_rows = False
            runtime_state.cache.values.clear()
            runtime_state.cache._group_state.clear()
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
            if aux_state is not None:
                aux_state.is_invalidated = True

    def _rebuild_from_substrate(
        self,
        shape: QueryShape | MultiTableJoinShape,
        runtime_state: AggregateCache | JoinCacheManager | SortedMultisetExtremumCache,
        substrate: ColdRebuildSubstrate,
    ) -> None:
        if isinstance(runtime_state, JoinCacheManager):
            substrate.rebuild_join_manager(runtime_state)
        elif isinstance(runtime_state, SortedMultisetExtremumCache):
            substrate.rebuild_extremum_cache(runtime_state)
        else:
            rebuilt = substrate.rebuild_aggregate_cache(shape)
            runtime_state.values = dict(rebuilt.values)
            runtime_state._group_state = dict(rebuilt._group_state)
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
        self.store.set(shape.name, _extract_runtime_values(runtime_state))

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
                        }
                    )
                    continue

                runtime_state = self.runtime_states.get(shape.name)
                if runtime_state is not None:
                    if isinstance(runtime_state, JoinCacheManager):
                        dec = runtime_state.process_event(event)
                    elif isinstance(runtime_state, SortedMultisetExtremumCache):
                        dec = runtime_state.process(event)
                    elif isinstance(shape, MultiTableJoinShape):
                        dec = process_join_event(
                            shape,
                            runtime_state,
                            event,
                            self.aux_states.get(shape.name),
                        )
                    else:
                        dec = process_event(shape, runtime_state, event)

                    if dec.kind == DecisionKind.REPAIR:
                        repaired_payload = _extract_runtime_values(runtime_state)
                        cert = self.store.apply_certified_decision(
                            shape.name, dec, repaired_value=repaired_payload
                        )
                    else:
                        cert = self.store.apply_certified_decision(shape.name, dec)
                        if cert.decision_kind in (
                            DecisionKind.INVALIDATE,
                            DecisionKind.UNSUPPORTED,
                        ):
                            substrate = self.substrates.get(shape.name)
                            if substrate is not None:
                                self._rebuild_from_substrate(
                                    shape, runtime_state, substrate
                                )
                            else:
                                self._invalidate_runtime_state(
                                    runtime_state, self.aux_states.get(shape.name)
                                )
                else:
                    if isinstance(shape, MultiTableJoinShape):
                        dec = certify_join_event(shape, event, None)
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
