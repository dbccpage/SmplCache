# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Single-owner reference maintenance of registered read-context partitions.

Each active context reuses the checked single-table delta kernel. Routing visits
all active contexts; this is exact, not an indexed or distributed routing claim.
Restart recovery and multi-key atomic publication require a future manifest.
"""

from __future__ import annotations

from copy import deepcopy
from threading import RLock
from typing import Any, Mapping, Sequence

from smplcache.context import ReadContext, bind_context, cache_key, _digest, _typed
from smplcache.smplcache import (
    AggregateCache,
    Decision,
    DecisionKind,
    QueryShape,
    WriteEvent,
    process_event,
)
from smplcache.store_adapter import (
    InMemoryStoreAdapter,
    SmplCacheStore,
    StoreApplicationError,
)


class ContextPartitionedCache:
    def __init__(
        self, *, source_id: str = "default", store: SmplCacheStore | None = None
    ) -> None:
        if type(source_id) is not str or not source_id:
            raise ValueError("source_id must be a nonempty string")
        self.source_id = source_id
        self.store = store if store is not None else InMemoryStoreAdapter()
        self._partitions: dict[str, tuple[QueryShape, AggregateCache]] = {}
        self._events: dict[str, tuple[str, dict[str, Decision]]] = {}
        self._failed = False
        self._lock = RLock()

    def _ready(self) -> None:
        if self._failed:
            raise StoreApplicationError("context_publication_recovery_required")

    def register(
        self, shape: QueryShape, context: ReadContext, rows: Sequence[Mapping[str, Any]]
    ) -> str:
        with self._lock:
            self._ready()
            if context.source_id != self.source_id:
                raise ValueError("context_source_mismatch")
            if not shape.is_supported or shape.agg_fn not in (
                "sum",
                "count",
                "count_star",
                "avg",
            ):
                raise ValueError("context_shape_not_admitted")
            key = cache_key(shape, context)
            if (
                key in self._partitions
                or self.store.get(key) is not None
                or self._events
            ):
                raise StoreApplicationError(
                    "context_registration_requires_fresh_snapshot"
                )
            bound = bind_context(shape, context)
            cache = AggregateCache.from_rows(bound, rows)
            if not self.store.reserve_context_key(key):
                raise StoreApplicationError("context_registration_requires_recovery")
            self.store.set(key, deepcopy(cache.values))
            self._partitions[key] = (bound, cache)
            return key

    def get(self, shape: QueryShape, context: ReadContext | None = None) -> Any | None:
        with self._lock:
            key = cache_key(shape, context)
            self._ready()
            if key not in self._partitions:
                return None
            return deepcopy(self.store.get(key))

    def apply(
        self, event: WriteEvent, *, source_id: str = "default"
    ) -> dict[str, Decision]:
        with self._lock:
            self._ready()
            if source_id != self.source_id:
                raise ValueError("context_source_mismatch")
            if not event.event_id or str(event.event_id) == "unknown":
                self._failed = True
                raise ValueError("context_event_identity_required")
            try:
                signature = _digest(_typed(event))
            except Exception:
                self._failed = True
                raise
            event_id = str(event.event_id)
            if event_id in self._events:
                previous, results = self._events[event_id]
                if previous != signature:
                    self._failed = True
                    raise StoreApplicationError("conflicting_context_event")
                return deepcopy(results)
            staged = deepcopy(self._partitions)
            try:
                decisions = {
                    key: process_event(shape, cache, event)
                    for key, (shape, cache) in staged.items()
                }
                for key, decision in decisions.items():
                    if decision.kind == DecisionKind.REPAIR:
                        self.store.apply_certified_decision(
                            key,
                            decision,
                            repaired_value=deepcopy(staged[key][1].values),
                        )
                    else:
                        self.store.apply_certified_decision(key, decision)
                        if decision.kind in (
                            DecisionKind.INVALIDATE,
                            DecisionKind.UNSUPPORTED,
                        ):
                            staged.pop(key)
            except Exception:
                # One store generation is atomic, all contexts together are not.
                # No subsequent read through this owner may claim a coherent state.
                self._failed = True
                raise
            self._partitions = staged
            self._events[event_id] = (signature, deepcopy(decisions))
            return decisions
