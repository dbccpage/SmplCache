# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Store adapters for the tuner: the canonical adapters plus a receipt chain.

The store behaviour lives in `smplcache.store_adapter`, so the eviction,
read-back, receipt-cap, detached-copy and conflicting-receipt rules exist once.
This module only adds one thing: when a `ReceiptLog` is given, each successful
application is also appended to it, so store applications sit in the same hash
chain as the tuner proposals that changed what the store holds. A failed
application raises before anything is appended.
"""

from __future__ import annotations

from dataclasses import asdict
from typing import Any, Dict

from smplcache import store_adapter as _canonical
from smplcache.smplcache import Certificate, Decision
from smplcache.store_adapter import (
    DEFAULT_MAX_CERTIFICATES,
    SmplCacheStore,
    StoreApplicationError,
)
from smplcache.tuning._engine import ReceiptLog

__all__ = [
    "DEFAULT_MAX_CERTIFICATES",
    "InMemoryStoreAdapter",
    "RedisStoreAdapter",
    "SmplCacheStore",
    "StoreApplicationError",
    "certificate_json",
    "effective_certificate",
]


def effective_certificate(
    decision: Decision, *, has_repaired_value: bool = False
) -> Certificate:
    """The certificate a store adapter actually applies."""
    return _canonical._effective_certificate(
        decision, has_repaired_value=has_repaired_value
    )


def certificate_json(cert: Certificate) -> Dict[str, Any]:
    payload = asdict(cert)
    payload.update(decision=cert.decision_kind.value, reason=cert.reason_code)
    payload["decision_kind"] = cert.decision_kind.value
    return payload


class InMemoryStoreAdapter(_canonical.InMemoryStoreAdapter):
    """`smplcache.store_adapter.InMemoryStoreAdapter` with an optional receipt chain."""

    def __init__(
        self,
        max_certificates: int = DEFAULT_MAX_CERTIFICATES,
        receipt_log: ReceiptLog | None = None,
    ) -> None:
        super().__init__(max_certificates=max_certificates)
        self.receipt_log = receipt_log

    def apply_certified_decision(
        self, key: str, decision: Decision, *, repaired_value: Any = _canonical._UNSET
    ) -> Certificate:
        cert = super().apply_certified_decision(
            key, decision, repaired_value=repaired_value
        )
        if self.receipt_log is not None:
            self.receipt_log.append(
                "applied",
                f"store:{key}",
                {"key": key, "certificate": certificate_json(cert)},
            )
        return cert


class RedisStoreAdapter(_canonical.RedisStoreAdapter):
    """`smplcache.store_adapter.RedisStoreAdapter` with an optional receipt chain."""

    def __init__(
        self, redis_client: Any = None, receipt_log: ReceiptLog | None = None
    ) -> None:
        super().__init__(redis_client)
        self.receipt_log = receipt_log

    @staticmethod
    def receipt_key(key: str, event_id: str) -> str:
        return f"smpl:cert:{key}:{event_id}"

    def apply_certified_decision(
        self, key: str, decision: Decision, *, repaired_value: Any = _canonical._UNSET
    ) -> Certificate:
        cert = super().apply_certified_decision(
            key, decision, repaired_value=repaired_value
        )
        if self.receipt_log is not None:
            self.receipt_log.append(
                "applied",
                f"store:{key}",
                {
                    "key": key,
                    "receipt_key": self.receipt_key(key, str(cert.event_id)),
                    "certificate": certificate_json(cert),
                },
            )
        return cert
