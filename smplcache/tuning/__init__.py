# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Self-tuning for SmplCache: proposals tested on recorded traffic, shown before they apply.

SmplCache tunes itself from its own receipts. Every change it proposes is
tested on your recorded traffic and shown to you before it takes effect.
Learned policies change only how much work SmplCache does (what to cache, how
to partition, what to evict, what to precompute). They never decide whether a
served value is correct; that stays with the certifier (`smplcache.certify_event`).

Layout:

- `_engine.py`: the five-verb loop (propose / evaluate / authorize / record /
  learn) with hash-chained receipts and a mistake memory (sha256 recorded in
  `ENGINE_SHA256` / `VENDORED_ENGINE_SHA256` and checked in
  `tests/test_tuning.py`).
- `replay.py`: the benchmark replay (a write-heavy day with Zipfian skew),
  the SQLite oracle, and the plain / TTL baselines.
- `spectral.py`: E1, eigenmode partitioning, the entropy drift detector, and
  `audit_partition_receipts`.
- `search.py`: E2, tree search over which shapes to materialize and
  `audit_config_receipts`.
- `bandit.py`: E3, Thompson-sampling admission under a shape cap and
  `audit_bandit_receipts`.
- `mistakes.py`: E4, clustering of REREAD causes into reviewable suggestions.
- `experiments.py`: runs every experiment against the baselines and writes
  the numbers behind `docs/EXPERIMENTS.md`.

Every adaptive behaviour is off unless a `TuningFlags` field enables it, and
every enabled behaviour appears on the limits page in `README.md`.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

from typing import TYPE_CHECKING, Any

from smplcache.tuning._engine import (
    Authorization,
    Candidate,
    Loop,
    MistakeMemory,
    Policy,
    PolicyAuthorizer,
    Receipt,
    ReceiptChainBroken,
    ReceiptLog,
    RoleConflict,
    RunSummary,
    SelfAuthorization,
    Verdict,
    authorize,
    evaluate,
    learn,
    propose,
    record,
    replay,
)

if TYPE_CHECKING:
    from smplcache.tuning.bandit import audit_bandit_receipts as audit_bandit_receipts
    from smplcache.tuning.search import audit_config_receipts as audit_config_receipts
    from smplcache.tuning.spectral import (
        audit_partition_receipts as audit_partition_receipts,
    )

ENGINE_SOURCE = "smplcache.tuning._engine"
ENGINE_SHA256 = "fbbf7631350c1ccc3142bbaf51c9ead9be3a3af06b5f41ef705cf7089a529a22"  # LF-normalised bytes
VENDORED_ENGINE_SOURCE = ENGINE_SOURCE
VENDORED_ENGINE_SHA256 = ENGINE_SHA256


def engine_sha256() -> str:
    """Hash of `_engine.py` with line endings normalised to LF (checkouts may use CRLF)."""
    raw = (Path(__file__).parent / "_engine.py").read_bytes().replace(b"\r\n", b"\n")
    return hashlib.sha256(raw).hexdigest()


def vendored_engine_sha256() -> str:
    """Alias for `engine_sha256()` retained for backward compatibility."""
    return engine_sha256()


def __getattr__(name: str) -> Any:
    if name == "audit_bandit_receipts":
        from smplcache.tuning.bandit import audit_bandit_receipts

        return audit_bandit_receipts
    if name == "audit_config_receipts":
        from smplcache.tuning.search import audit_config_receipts

        return audit_config_receipts
    if name == "audit_partition_receipts":
        from smplcache.tuning.spectral import audit_partition_receipts

        return audit_partition_receipts
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "Authorization",
    "Candidate",
    "ENGINE_SHA256",
    "ENGINE_SOURCE",
    "Loop",
    "MistakeMemory",
    "Policy",
    "PolicyAuthorizer",
    "Receipt",
    "ReceiptChainBroken",
    "ReceiptLog",
    "RoleConflict",
    "RunSummary",
    "SelfAuthorization",
    "VENDORED_ENGINE_SHA256",
    "VENDORED_ENGINE_SOURCE",
    "Verdict",
    "audit_bandit_receipts",
    "audit_config_receipts",
    "audit_partition_receipts",
    "authorize",
    "engine_sha256",
    "evaluate",
    "learn",
    "propose",
    "record",
    "replay",
    "vendored_engine_sha256",
]
