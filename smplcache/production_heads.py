# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Bounded-staleness cache reads that never contact the SQL authority.

The strict :class:`smplcache.production.Reader` reads the durable authority and
the source catalog on every request. This module is the opt-in alternative.

After each durable generation, the worker writes every output record to Redis
and then a *head*: an Ed25519-signed statement of the namespace, identity,
generation, source offset, policy epoch, per-output digests and the subjects
whose native privileges it attested. A head expires ``head_ttl_ms`` after it is
signed. :class:`BoundedReader` serves a hit only when the signature, expiry,
identity, epoch, attestation, read-your-writes offset, generation and digest
all check; anything else is a named miss that must execute origin SQL.

Invariant (bounded mode): a hit is a value from a generation committed in the
authority, read under a head signed at most ``head_ttl_ms`` earlier by the
fenced worker, for a subject whose privileges were attested at most
``attest_ttl_ms`` before that. Therefore no cache read is authorized more than
``head_ttl_ms + attest_ttl_ms`` (plus clock skew between worker and reader
hosts) after a revocation commits, and a stopped or partitioned worker stops
all hits within ``head_ttl_ms``. Anyone able to write Redis can replay a
previously signed, still-unexpired head and its records; that is the same
bound, not a new one. Readers hold only the public key and cannot sign.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import threading
import time
from typing import Any, Callable, Mapping

from smplcache.production import (
    NS_PER_MS,
    Authority,
    HostClock,
    Identity,
    Lease,
    Limits,
    ProductionError,
    ReadResult,
    RedisMirror,
    TokenAuthority,
    binary_fingerprint,
    decode,
    digest,
    encode,
    host_clock_floor,
    redis_mget_bounded,
    require,
)

HEAD_VERSION = 1

Attestation = Callable[[dict[str, Any]], Mapping[str, frozenset[str]]]


def _ed25519() -> Any:
    try:
        from cryptography.hazmat.primitives.asymmetric import ed25519
    except ImportError as exc:  # pragma: no cover - exercised without the extra
        raise ProductionError("signed_heads_require_cryptography") from exc
    return ed25519


class HeadSigner:
    """Worker-only Ed25519 key. Never deploy it to reader hosts."""

    def __init__(self, seed: bytes) -> None:
        require(type(seed) is bytes and len(seed) == 32, "head_key_requires_32_bytes")
        self._key = _ed25519().Ed25519PrivateKey.from_private_bytes(seed)

    @property
    def public_key(self) -> bytes:
        from cryptography.hazmat.primitives import serialization

        return bytes(
            self._key.public_key().public_bytes(
                serialization.Encoding.Raw, serialization.PublicFormat.Raw
            )
        )

    def sign(self, message: bytes) -> str:
        return bytes(self._key.sign(message)).hex()


class HeadVerifier:
    def __init__(self, public_key: bytes) -> None:
        require(
            type(public_key) is bytes and len(public_key) == 32,
            "head_public_key_requires_32_bytes",
        )
        self._key = _ed25519().Ed25519PublicKey.from_public_bytes(public_key)

    def verify(self, message: bytes, signature: str) -> None:
        from cryptography.exceptions import InvalidSignature

        try:
            raw = bytes.fromhex(signature)
        except (TypeError, ValueError) as exc:
            raise ProductionError("invalid_head_signature") from exc
        require(len(raw) == 64, "invalid_head_signature")
        try:
            self._key.verify(raw, message)
        except InvalidSignature as exc:
            raise ProductionError("invalid_head_signature") from exc


def _now_ms(clock: HostClock) -> int:
    return host_clock_floor(clock, NS_PER_MS)


class _Keys:
    def __init__(self, namespace: str) -> None:
        self.namespace_digest = digest(namespace)
        # One hash tag per namespace: head and records share a Cluster slot,
        # so a reader fetches both with one MGET.
        self.prefix = "smplhead:{" + self.namespace_digest + "}:"
        self.head = self.prefix + "head"

    def output(self, key: str) -> str:
        return self.prefix + "out:" + digest(key)


def _record_blob(manifest: dict[str, Any], key: str, limits: Limits) -> str:
    entry = manifest["outputs"][key]
    record = {
        "v": HEAD_VERSION,
        "generation": manifest["generation"],
        "key": key,
        "context": entry["context"],
        "valid": entry["valid"],
        "value": entry["value"],
    }
    if "refusal" in entry:
        # Why the output is invalid; bounded readers report it as ``detail``.
        record["refusal"] = entry["refusal"]
    return encode(record, limits)


def _blob_digest(blob: str) -> str:
    return hashlib.sha256(blob.encode()).hexdigest()


@dataclass(frozen=True)
class HeadPolicy:
    head_ttl_ms: int = 15_000
    attest_ttl_ms: int = 15_000

    def validate(self, limits: Limits) -> None:
        require(
            type(self.head_ttl_ms) is int
            and type(self.attest_ttl_ms) is int
            and 1_000 <= self.head_ttl_ms <= limits.max_lag_ms
            and 1_000 <= self.attest_ttl_ms <= limits.max_lag_ms,
            "invalid_head_policy",
        )


class SignedMirror(RedisMirror):
    """The existing whole-generation mirror, plus signed per-output heads.

    ``attest`` receives the current manifest and returns, for each trusted
    subject, the context digests it may read. It must check current native
    privileges (including inherited roles) and source health; raising
    :class:`ProductionError` withdraws the head. It is called at most once per
    ``attest_ttl_ms // 3`` and its result is signed with its own timestamp.
    """

    def __init__(
        self,
        client: Any,
        namespace: str,
        *,
        authority: Authority,
        identity: Identity,
        lease: Lease,
        signer: HeadSigner,
        attest: Attestation,
        policy: HeadPolicy = HeadPolicy(),
        ttl_seconds: int = 120,
        limits: Limits = Limits(),
        clock: HostClock = time.time_ns,
        monotonic: Callable[[], int] = time.monotonic_ns,
    ) -> None:
        super().__init__(client, namespace, ttl_seconds=ttl_seconds, limits=limits)
        policy.validate(limits)
        require(
            policy.head_ttl_ms <= ttl_seconds * 1000, "head_outlives_mirror_records"
        )
        require(isinstance(lease, Lease), "signing_lease_required")
        self.authority, self.identity, self.signer = authority, identity, signer
        self.lease = lease
        self.attest, self.policy, self.clock = attest, policy, clock
        self.monotonic = monotonic
        self.keys = _Keys(namespace)
        # (wall ms, monotonic ns, subjects) of the last attestation.
        self._attested: tuple[int, int, dict[str, list[str]]] | None = None
        self.last_withdrawal = ""

    def withdraw(self, reason: str) -> None:
        self.last_withdrawal = reason
        self.client.delete(self.keys.head)

    def withdraw_all(self, reason: str) -> None:
        # Head first: without it no record can be served.
        self.withdraw(reason)
        super().withdraw_all(reason)

    def _subjects(self, manifest: dict[str, Any], now: int) -> tuple[int, Any]:
        """Reuse an attestation only while it is young on BOTH clocks.

        The wall clock alone is not enough: after a backward step (NTP, VM
        restore) ``now - cached`` is negative, the old result would be reused
        indefinitely, and its ``attested_ms`` would lie in the new clock's
        future, so readers on that clock would honor a revoked subject for
        ``attest_ttl_ms`` plus the step. Any backward wall step, or a cache
        older than the refresh interval on the monotonic clock, re-attests.
        """
        refresh_ms = self.policy.attest_ttl_ms // 3
        tick = self.monotonic()
        cached = self._attested
        if (
            cached is None
            or not 0 <= now - cached[0] < refresh_ms
            or not 0 <= tick - cached[1] < refresh_ms * NS_PER_MS
        ):
            granted = self.attest(manifest)
            subjects = {
                subject: sorted(contexts)
                for subject, contexts in sorted(granted.items())
                if contexts
            }
            cached = (now, tick, subjects)
            self._attested = cached
        return cached[0], cached[2]

    def put(self, manifest: dict[str, Any]) -> None:
        super().put(manifest)
        try:
            self.sign(manifest)
        except ProductionError as exc:
            # A missing head is a miss, never a stale hit. Publication and
            # acknowledgement remain governed by the durable authority.
            self.withdraw(str(exc)[:256])

    def sign(self, manifest: dict[str, Any]) -> dict[str, Any]:
        # Every deadline in the head is anchored to t0, sampled BEFORE the
        # authoritative read. A delay after the read (or a revocation that
        # commits during it) can then only shorten, never extend, how long
        # the head is honored: expires <= t0 + head_ttl <= revocation + head_ttl.
        t0 = _now_ms(self.clock)
        doc, authority_now = self.authority.view()
        # Fenced: only the current, unexpired owner may sign.
        self.authority._owns(doc, self.lease, authority_now)
        require(doc["identity"] == asdict(self.identity), "identity_mismatch")
        require(doc["status"] == "ready", "source_not_ready")
        # Typed, canonical comparison: Python equality treats Decimal(1),
        # 1 and True as equal, so compare exact encodings instead.
        require(
            doc["manifest"] is not None
            and encode(doc["manifest"], self.limits) == encode(manifest, self.limits),
            "head_generation_superseded",
        )
        require(doc["policy_epoch"] == manifest["policy_epoch"], "policy_epoch_changed")
        # Translate the authority's freshness into this host's clock so a
        # reader compares one clock with one clock (plus inter-host skew).
        # Using t0 makes the observation time conservative (never fresher).
        lag = authority_now - doc["updated"]
        require(lag >= 0, "authority_clock_regressed")
        require(lag <= self.limits.max_lag_ms, "source_lag_limit")
        now = t0
        attested_ms, subjects = self._subjects(manifest, now)
        blobs = {
            key: _record_blob(manifest, key, self.limits)
            for key in sorted(manifest["outputs"])
        }
        head = {
            "v": HEAD_VERSION,
            "namespace": self.keys.namespace_digest,
            "identity": self.identity.fingerprint,
            "generation": manifest["generation"],
            "offset": manifest["offset"],
            "policy_epoch": manifest["policy_epoch"],
            "observed_ms": now - lag,
            "issued_ms": now,
            "expires_ms": now + self.policy.head_ttl_ms,
            "attested_ms": attested_ms,
            "attest_expires_ms": attested_ms + self.policy.attest_ttl_ms,
            "subjects": subjects,
            "outputs": {key: _blob_digest(blob) for key, blob in blobs.items()},
        }
        head_blob = encode(head, self.limits)
        envelope = encode(
            {"head": head_blob, "signature": self.signer.sign(head_blob.encode())},
            self.limits,
        )
        # Records first, head last: a reader that sees a new record under an
        # old head (or the reverse) gets a generation/digest miss.
        pipe = self.client.pipeline(transaction=False)
        for key, blob in blobs.items():
            pipe.set(self.keys.output(key), blob, ex=self.ttl)
        pipe.execute()
        self.client.set(self.keys.head, envelope, px=self.policy.head_ttl_ms + 1_000)
        self.last_withdrawal = ""
        return head


class BoundedReader:
    """Serve a hit from Redis alone, or a named miss that requires origin."""

    def __init__(
        self,
        client: Any,
        namespace: str,
        identity: Identity,
        tokens: TokenAuthority,
        verifier: HeadVerifier,
        *,
        limits: Limits = Limits(),
        clock: HostClock = time.time_ns,
    ) -> None:
        self.client, self.identity, self.tokens = client, identity, tokens
        self.verifier, self.limits, self.clock = verifier, limits, clock
        self.keys = _Keys(namespace)
        # Signature verification is pure in the exact envelope bytes, so the
        # last verified envelope is reused. Expiry, attestation, freshness and
        # token checks still run on every read against the current clock.
        # Concurrent readers share this cache without a lock: it is only ever
        # replaced whole, by one reference assignment of an immutable
        # ``(raw, head)`` pair, and read by one reference load. A reader
        # therefore sees a complete pair or none, never the bytes of one
        # envelope with the head of another.
        self._verified: tuple[str, dict[str, Any]] | None = None
        # Highest generation this reader instance has served. Monotonicity is
        # per instance (per reader process), not across reader hosts.
        self._floor = 0
        self._floor_guard = threading.Lock()

    def _verified_head(self, raw: str) -> dict[str, Any]:
        cached = self._verified
        if cached is not None and cached[0] == raw:
            return cached[1]
        envelope = decode(raw, self.limits)
        require(
            type(envelope) is dict and set(envelope) == {"head", "signature"},
            "invalid_head_envelope",
        )
        require(
            type(envelope["head"]) is str and type(envelope["signature"]) is str,
            "invalid_head_envelope",
        )
        self.verifier.verify(envelope["head"].encode(), envelope["signature"])
        head = decode(envelope["head"], self.limits)
        require(
            type(head) is dict and head.get("v") == HEAD_VERSION,
            "incompatible_head",
        )
        require(
            head.get("namespace") == self.keys.namespace_digest
            and head.get("identity") == self.identity.fingerprint,
            "foreign_head",
        )
        self._verified = (raw, head)
        return head

    def read(
        self, key: str, token: str, *, isolation: str = "read_committed"
    ) -> ReadResult:
        try:
            require(isolation == "read_committed", "origin_isolation_required")
            require(type(key) is str and bool(key), "invalid_output_key")
            require(
                self.identity.binary == binary_fingerprint(), "binary_version_mismatch"
            )
            raw_head, raw_record = redis_mget_bounded(
                self.client,
                [self.keys.head, self.keys.output(key)],
            )
            require(raw_head is not None, "head_miss")
            head = self._verified_head(_text(raw_head))
            now = _now_ms(self.clock)
            require(now < head["expires_ms"], "head_expired")
            require(now < head["attest_expires_ms"], "attestation_expired")
            # An attestation can never postdate the head that carries it, nor
            # this reader's clock: either means a clock stepped backwards.
            require(
                head["attested_ms"] <= head["issued_ms"]
                and 0 <= now - head["attested_ms"],
                "attestation_clock_regressed",
            )
            require(
                0 <= now - head["observed_ms"] <= self.limits.max_lag_ms,
                "source_lag_limit",
            )
            grant = self.tokens.verify(token, self.identity, head["policy_epoch"])
            require(
                grant["context"] in head["subjects"].get(grant["subject"], []),
                "authorization_not_attested",
            )
            require(
                head["offset"] >= grant["minimum_offset"],
                "read_your_writes_origin_required",
            )
            require(key in head["outputs"], "context_miss")
            require(raw_record is not None, "record_miss")
            blob = _text(raw_record)
            require(
                _blob_digest(blob) == head["outputs"][key], "record_digest_mismatch"
            )
            record = decode(blob, self.limits)
            require(
                type(record) is dict
                and record.get("v") == HEAD_VERSION
                and record.get("key") == key
                and record.get("generation") == head["generation"],
                "record_generation_mismatch",
            )
            require(record.get("context") == grant["context"], "context_miss")
            if record.get("valid") is not True:
                refusal = record.get("refusal")
                return ReadResult(
                    False,
                    reason="output_invalidated",
                    detail=refusal if type(refusal) is dict else None,
                )
            # Monotonic reads per reader instance: a replayed, still-signed
            # older head cannot move this reader backwards (G2 -> G1).
            with self._floor_guard:
                require(head["generation"] >= self._floor, "generation_regressed")
                self._floor = head["generation"]
            return ReadResult(True, record["value"], generation=head["generation"])
        except Exception as exc:
            reason = (
                str(exc) if isinstance(exc, ProductionError) else "backend_unavailable"
            )
            return ReadResult(False, reason=reason)


def _text(raw: Any) -> str:
    if isinstance(raw, bytes):
        return raw.decode("utf-8")
    require(type(raw) is str, "invalid_redis_value")
    return raw
