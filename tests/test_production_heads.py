# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Signed-head bounded reads: tamper, expiry, reorder, replay and revocation."""

from decimal import Decimal
import inspect
import time
from types import SimpleNamespace

import fakeredis
import pytest

from smplcache.production import (
    Authority,
    Identity,
    Limits,
    ProductionError,
    Publisher,
    TokenAuthority,
    binary_fingerprint,
    decode,
    digest,
    encode,
)
from smplcache.production_heads import (
    BoundedReader,
    HeadPolicy,
    HeadSigner,
    HeadVerifier,
    SignedMirror,
)


class Clock:
    def __init__(self) -> None:
        self.now = 1_000_000.0

    def __call__(self) -> float:
        return self.now


def outputs(a=1, b=2, a_valid=True):
    return {
        "a": {
            "context": "tenant-a",
            "valid": a_valid,
            "value": {(): Decimal(a)} if a_valid else None,
        },
        "b": {"context": "tenant-b", "valid": True, "value": {(): Decimal(b)}},
    }


def generation(**changes):
    value = dict(
        expected_generation=0,
        previous_offset=None,
        offset=10,
        transaction_id="snapshot:10",
        payload_hash=digest("snapshot"),
        outputs=outputs(),
        snapshot={"a": {"aux": [1]}, "b": {"aux": [2]}},
        receipts=[{"reason": "aligned_snapshot"}],
        bootstrap=True,
    )
    value.update(changes)
    return value


@pytest.fixture
def heads(tmp_path):
    clock = Clock()
    identity = Identity(
        "pg",
        "cluster:timeline:db",
        "slot",
        "queries",
        "schema",
        "policy",
        binary_fingerprint(),
    )
    authority = Authority.sqlite(str(tmp_path / "control.db"), "test")
    lease = authority.acquire(identity, "worker", 300_000)
    client = fakeredis.FakeRedis()
    signer = HeadSigner(b"k" * 32)
    granted = {"alice": frozenset({"tenant-a"}), "bob": frozenset({"tenant-b"})}
    calls = []

    def attest(manifest):
        calls.append(manifest["generation"])
        return dict(granted)

    mirror = SignedMirror(
        client,
        "test",
        authority=authority,
        identity=identity,
        lease=lease,
        signer=signer,
        attest=attest,
        policy=HeadPolicy(head_ttl_ms=5_000, attest_ttl_ms=6_000),
        clock=clock,
    )
    publisher = Publisher(authority, identity, lease, mirror)
    tokens = TokenAuthority(b"t" * 32, "test", clock=clock)
    reader = BoundedReader(
        client, "test", identity, tokens, HeadVerifier(signer.public_key), clock=clock
    )
    publisher.publish(acknowledge=lambda _: None, **generation())
    return {
        "clock": clock,
        "identity": identity,
        "authority": authority,
        "lease": lease,
        "client": client,
        "mirror": mirror,
        "publisher": publisher,
        "tokens": tokens,
        "reader": reader,
        "granted": granted,
        "calls": calls,
        "signer": signer,
    }


def token(h, subject="alice", context="tenant-a", **changes):
    fields = dict(
        subject=subject,
        context=context,
        policy_epoch=h["authority"].view()[0]["policy_epoch"],
    )
    fields.update(changes)
    return h["tokens"].issue(h["identity"], **fields)


def advance(h, offset, previous, gen, **output_changes):
    return h["publisher"].publish(
        acknowledge=lambda _: None,
        **generation(
            expected_generation=gen,
            previous_offset=previous,
            offset=offset,
            transaction_id=f"wal:{offset}:1",
            payload_hash=digest(offset),
            outputs=outputs(**output_changes),
            receipts=[],
            bootstrap=False,
        ),
    )


def test_hit_requires_no_authority_access(heads, monkeypatch):
    def forbidden(*_args, **_kwargs):
        raise AssertionError("bounded reader contacted the authority")

    monkeypatch.setattr(Authority, "view", forbidden)
    result = heads["reader"].read("a", token_for_epoch(heads, 1))
    assert result.hit and result.value == {(): Decimal(1)} and result.generation == 1


def token_for_epoch(h, epoch, **changes):
    return h["tokens"].issue(
        h["identity"],
        subject="alice",
        context="tenant-a",
        policy_epoch=epoch,
        **changes,
    )


def test_cross_context_and_unattested_subjects_miss(heads):
    r = heads["reader"]
    assert r.read("b", token(heads)).reason == "context_miss"
    assert r.read("b", token(heads, "bob", "tenant-b")).hit
    assert (
        r.read("a", token(heads, "bob", "tenant-a")).reason
        == "authorization_not_attested"
    )
    assert r.read("a", token(heads, "mallory")).reason == "authorization_not_attested"


def test_tampered_head_record_or_key_is_refused(heads):
    client, mirror, r = heads["client"], heads["mirror"], heads["reader"]
    envelope = decode(client.get(mirror.keys.head).decode())
    head = decode(envelope["head"])
    head["subjects"]["mallory"] = ["tenant-a"]
    client.set(
        mirror.keys.head,
        encode({"head": encode(head), "signature": envelope["signature"]}),
    )
    assert r.read("a", token(heads, "mallory")).reason == "invalid_head_signature"
    heads["publisher"].recover()
    record = decode(client.get(mirror.keys.output("a")).decode())
    record["value"] = {(): Decimal(999)}
    client.set(mirror.keys.output("a"), encode(record))
    assert r.read("a", token(heads)).reason == "record_digest_mismatch"
    other = HeadVerifier(HeadSigner(b"z" * 32).public_key)
    stranger = BoundedReader(
        client, "test", heads["identity"], heads["tokens"], other, clock=heads["clock"]
    )
    heads["publisher"].recover()
    assert stranger.read("a", token(heads)).reason == "invalid_head_signature"


def test_cached_verification_never_covers_different_bytes(heads):
    client, mirror, r = heads["client"], heads["mirror"], heads["reader"]
    assert r.read("a", token(heads)).hit  # populates the verified-head cache
    envelope = decode(client.get(mirror.keys.head).decode())
    head = decode(envelope["head"])
    head["subjects"]["mallory"] = ["tenant-a"]
    forged = encode({"head": encode(head), "signature": envelope["signature"]})
    client.set(mirror.keys.head, forged)
    assert r.read("a", token(heads, "mallory")).reason == "invalid_head_signature"
    # A cached head is still subject to expiry on every read.
    heads["publisher"].recover()
    assert r.read("a", token(heads)).hit
    heads["clock"].now += 5.1
    assert r.read("a", token(heads)).reason == "head_expired"


def test_head_expiry_bounds_worker_death(heads):
    r, clock = heads["reader"], heads["clock"]
    assert r.read("a", token(heads)).hit
    clock.now += 4.9
    assert r.read("a", token(heads)).hit
    clock.now += 0.2  # 5.1 s after signing; the worker never re-signed
    assert r.read("a", token(heads)).reason == "head_expired"


def test_attestation_expiry_and_refresh_rate(heads):
    h = heads
    assert h["calls"] == [1]
    h["clock"].now += 1.0  # below attest_ttl // 3: cached result reused
    h["publisher"].recover()
    assert h["calls"] == [1]
    h["clock"].now += 1.5  # 2.5 s >= 6 s // 3: reconcile again
    h["publisher"].recover()
    assert h["calls"] == [1, 1]
    # A head re-signed later cannot extend an older attestation: attested at
    # t, re-signed at t+1.9 s with the cached result, read at t+6.1 s while the
    # head itself (4.2 s old) is still unexpired.
    h["clock"].now += 1.9
    h["publisher"].recover()
    assert h["calls"] == [1, 1]
    h["clock"].now += 4.2
    assert h["reader"].read("a", token(h)).reason == "attestation_expired"


def test_native_revocation_is_observed_within_the_bound(heads):
    h = heads
    assert h["reader"].read("a", token(h)).hit
    h["granted"].pop("alice")
    h["clock"].now += 2.1  # next re-sign reconciles (6 s // 3 = 2 s)
    h["publisher"].recover()
    assert h["reader"].read("a", token(h)).reason == "authorization_not_attested"


def test_durable_revocation_withdraws_head_and_old_heads_expire(heads):
    h = heads
    old = token(h)
    assert h["reader"].read("a", old).hit
    epoch = h["authority"].revoke()
    # The worker can no longer sign: the head is withdrawn on the next put.
    h["mirror"].put(h["authority"].view()[0]["manifest"])
    assert h["mirror"].last_withdrawal == "source_not_ready"
    assert h["reader"].read("a", old).reason == "head_miss"
    assert h["reader"].read("a", token_for_epoch(h, epoch)).reason == "head_miss"


def test_revocation_without_any_worker_put_is_bounded_by_head_expiry(heads):
    h = heads
    old = token(h)
    h["authority"].revoke()
    # Readers never see the authority; the unexpired head is the bound.
    assert h["reader"].read("a", old).hit
    h["clock"].now += 5.1
    assert h["reader"].read("a", old).reason == "head_expired"


def test_reordered_or_replayed_publication_cannot_mix_generations(heads):
    h = heads
    client, mirror, r = h["client"], h["mirror"], h["reader"]
    old_head = client.get(mirror.keys.head)
    old_record = client.get(mirror.keys.output("a"))
    advance(h, 20, 10, 1, a=5)
    assert r.read("a", token(h)).value == {(): Decimal(5)}
    # Old head over new records: generation/digest mismatch, never the old value.
    client.set(mirror.keys.head, old_head)
    assert r.read("a", token(h)).reason == "record_digest_mismatch"
    # New head over an old record: same.
    h["publisher"].recover()
    client.set(mirror.keys.output("a"), old_record)
    assert r.read("a", token(h)).reason == "record_digest_mismatch"
    # A complete old pair is a signed, unexpired statement. A reader that has
    # already served generation 2 refuses it (monotonic per reader instance).
    client.set(mirror.keys.head, old_head)
    assert r.read("a", token(h)).reason == "generation_regressed"
    # A fresh reader process has no floor: it is served only until the old
    # head's own expiry (the documented replay bound), never after.
    fresh = BoundedReader(
        client,
        "test",
        h["identity"],
        h["tokens"],
        HeadVerifier(h["signer"].public_key),
        clock=h["clock"],
    )
    assert fresh.read("a", token(h)).value == {(): Decimal(1)}
    h["clock"].now += 5.1
    assert fresh.read("a", token(h)).reason == "head_expired"


def test_typed_manifest_equivalence_is_not_identity(heads):
    """Review P1-2: Decimal(1) == True in Python; signing must not accept it."""
    h = heads
    durable = h["authority"].view()[0]["manifest"]
    forged = decode(encode(durable))
    forged["outputs"]["a"]["value"] = {(): True}
    assert forged == durable  # Python equality is fooled ...
    with pytest.raises(ProductionError, match="head_generation_superseded"):
        h["mirror"].sign(forged)  # ... the canonical comparison is not.


def test_former_owner_cannot_sign(heads):
    """Review P1-3: a released or replaced owner's mirror cannot issue heads."""
    h = heads
    h["authority"].release(h["lease"])
    newer = h["authority"].acquire(h["identity"], "worker-2", 300_000)
    assert newer.fence > h["lease"].fence
    manifest = h["authority"].view()[0]["manifest"]
    with pytest.raises(ProductionError, match="stale_or_expired_owner"):
        h["mirror"].sign(manifest)
    h["mirror"].put(manifest)
    assert h["mirror"].last_withdrawal == "stale_or_expired_owner"
    assert h["reader"].read("a", token(h)).reason == "head_miss"


def _delay_view(h, seconds, then=None):
    original = h["authority"].view

    def delayed():
        result = original()
        h["clock"].now += seconds
        if then is not None:
            then()
        return result

    h["authority"].view = delayed


def test_revocation_during_sign_keeps_original_deadline(heads):
    """Review P1-1: a revocation committed while signing is honored by
    t0 + head_ttl, where t0 precedes the authoritative read."""
    h = heads
    old = token(h)
    manifest = h["authority"].view()[0]["manifest"]
    t0 = h["clock"].now
    _delay_view(h, 3.0, then=h["authority"].revoke)
    head = h["mirror"].sign(manifest)
    assert head["expires_ms"] == int(t0 * 1000) + 5_000
    h["clock"].now = t0 + 5.0
    assert h["reader"].read("a", old).reason == "head_expired"


def test_delayed_view_never_freshens_observation(heads):
    """Review P1-1: a delay after the read cannot make old evidence fresh."""
    h = heads
    manifest = h["authority"].view()[0]["manifest"]
    t0 = h["clock"].now
    _delay_view(h, 4.0)
    head = h["mirror"].sign(manifest)
    assert head["observed_ms"] <= int(t0 * 1000)
    assert head["issued_ms"] == int(t0 * 1000)
    assert head["attested_ms"] <= int(t0 * 1000)


def test_superseded_manifest_is_never_signed(heads):
    h = heads
    stale = h["authority"].view()[0]["manifest"]
    advance(h, 20, 10, 1, a=5)
    with pytest.raises(ProductionError, match="head_generation_superseded"):
        h["mirror"].sign(stale)


def test_invalidated_output_and_read_your_writes_miss(heads):
    h = heads
    advance(h, 20, 10, 1, a_valid=False)
    assert h["reader"].read("a", token(h)).reason == "output_invalidated"
    assert (
        h["reader"].read("b", token(h, "bob", "tenant-b", minimum_offset=21)).reason
        == "read_your_writes_origin_required"
    )
    assert h["reader"].read("b", token(h, "bob", "tenant-b", minimum_offset=20)).hit


def test_attestation_failure_withdraws_head_but_publication_survives(heads):
    h = heads

    def broken(_manifest):
        raise ProductionError("source_slot_lost_or_incompatible")

    h["mirror"].attest = broken
    h["mirror"]._attested = None
    receipt = advance(h, 20, 10, 1, a=7)
    assert receipt["generation"] == 2
    assert h["authority"].view()[0]["manifest"]["generation"] == 2
    assert h["mirror"].last_withdrawal == "source_slot_lost_or_incompatible"
    assert h["reader"].read("a", token(h)).reason == "head_miss"


def test_strict_path_and_isolation_are_unchanged(heads):
    assert (
        heads["reader"].read("a", token(heads), isolation="serializable").reason
        == "origin_isolation_required"
    )
    assert heads["reader"].read("a", "garbage").reason == "invalid_token"


def test_head_policy_bounds():
    with pytest.raises(ProductionError, match="invalid_head_policy"):
        HeadPolicy(head_ttl_ms=999).validate(Limits())
    with pytest.raises(ProductionError, match="invalid_head_policy"):
        HeadPolicy(head_ttl_ms=31_000).validate(Limits())
    with pytest.raises(ProductionError, match="head_key_requires_32_bytes"):
        HeadSigner(b"short")


def _ttl_exhausted(message):
    """What a redis-py cluster client raises when its redirections run out."""
    import redis.exceptions as rexc

    return rexc.ClusterError("TTL exhausted.")


class MigratingClient:
    """Wraps a client; multi-key MGET raises like a slot that is mid-migration."""

    def __init__(self, inner, error, get_failures=0):
        self.inner, self.error = inner, error
        self.get_failures, self.mget_calls, self.get_calls = get_failures, 0, 0

    def mget(self, keys):
        self.mget_calls += 1
        raise self.error("12182 127.0.0.1:7102")

    def get(self, key):
        self.get_calls += 1
        if self.get_failures > 0:
            self.get_failures -= 1
            raise self.error("12182 127.0.0.1:7102")
        return self.inner.get(key)


@pytest.mark.parametrize("name", ["AskError", "TryAgainError"])
def test_mget_migration_falls_back_to_per_key_reads(heads, name):
    import redis.exceptions as rexc

    h = heads
    client = MigratingClient(h["client"], getattr(rexc, name))
    r = BoundedReader(
        client,
        "test",
        h["identity"],
        h["tokens"],
        HeadVerifier(h["signer"].public_key),
        clock=h["clock"],
    )
    result = r.read("a", token(h))
    assert result.hit and result.value == {(): Decimal(1)}
    assert client.mget_calls == 1 and client.get_calls == 2


def test_mget_migration_is_bounded_and_named(heads):
    import redis.exceptions as rexc

    h = heads
    client = MigratingClient(h["client"], rexc.TryAgainError, get_failures=10**6)
    r = BoundedReader(
        client,
        "test",
        h["identity"],
        h["tokens"],
        HeadVerifier(h["signer"].public_key),
        clock=h["clock"],
    )
    result = r.read("a", token(h))
    assert not result.hit and result.reason == "cluster_slot_migrating"
    assert client.get_calls == 3


def test_mget_migration_mixed_generations_is_a_clean_miss(heads):
    import redis.exceptions as rexc

    h = heads
    record_key = h["mirror"].keys.output("a")
    stale = h["client"].get(record_key)
    h["publisher"].publish(
        acknowledge=lambda _: None,
        **generation(
            expected_generation=1,
            previous_offset=10,
            offset=11,
            transaction_id="t:11",
            outputs=outputs(a=5),
            bootstrap=False,
        ),
    )

    class Straddle(MigratingClient):
        def get(self, key):
            return stale if key == record_key else self.inner.get(key)

    client = Straddle(h["client"], rexc.AskError)
    r = BoundedReader(
        client,
        "test",
        h["identity"],
        h["tokens"],
        HeadVerifier(h["signer"].public_key),
        clock=h["clock"],
    )
    result = r.read("a", token(h))
    assert not result.hit
    assert result.reason in {"record_digest_mismatch", "record_generation_mismatch"}


def test_verified_cache_is_consistent_under_concurrent_readers(heads):
    import threading

    h = heads
    r, client, mirror = h["reader"], h["client"], h["mirror"]
    raw_new = client.get(mirror.keys.head).decode()
    envelope = decode(raw_new)
    errors, stop = [], threading.Event()

    def alternate():
        # Two distinct envelope byte strings alternate; each must verify
        # against exactly its own bytes, never a neighbour's cached head.
        variants = [raw_new, encode(envelope) + " "]
        i = 0
        while not stop.is_set():
            try:
                head = r._verified_head(variants[i % 2])
                assert head["generation"] == 1
            except ProductionError as exc:
                if str(exc) != "invalid_head_envelope":
                    errors.append(exc)
            except Exception as exc:  # pragma: no cover
                errors.append(exc)
            i += 1

    threads = [threading.Thread(target=alternate) for _ in range(8)]
    for t in threads:
        t.start()
    time.sleep(0.5)
    stop.set()
    for t in threads:
        t.join()
    assert errors == []
    assert r._verified is None or r._verified[0] in {raw_new, encode(envelope) + " "}


def test_mget_cluster_ttl_exhausted_falls_back(heads):
    import redis.exceptions as rexc

    h = heads
    client = MigratingClient(h["client"], _ttl_exhausted)
    r = BoundedReader(
        client,
        "test",
        h["identity"],
        h["tokens"],
        HeadVerifier(h["signer"].public_key),
        clock=h["clock"],
    )
    assert r.read("a", token(h)).hit


# --- Review: tests killing surviving mutants -------------------------------


def _strict_reader(tmp_path, client_wrapper):
    # Self-contained: the mutation campaign copies this file without its
    # neighbours, so it cannot import helpers from another test module.
    from smplcache.production import Reader, RedisMirror

    identity = Identity(
        "pg",
        "cluster:timeline:db",
        "slot",
        "queries",
        "schema",
        "policy",
        binary_fingerprint(),
    )
    path = str(tmp_path / "strict.db")
    worker = Authority.sqlite(path, "ns")
    lease = worker.acquire(identity, "w", 300_000)
    server = fakeredis.FakeServer()
    Publisher(
        worker,
        identity,
        lease,
        RedisMirror(fakeredis.FakeRedis(server=server), "ns"),
    ).publish(acknowledge=lambda _: None, **generation())
    tokens = TokenAuthority(b"t" * 32, "ns")
    client = client_wrapper(fakeredis.FakeRedis(server=server))
    reader = Reader(
        Authority.sqlite(path, "ns"),
        identity,
        tokens,
        RedisMirror(client, "ns"),
        lambda subject, context: True,
    )
    grant = tokens.issue(identity, subject="alice", context="tenant-a", policy_epoch=1)
    return reader, grant, client


@pytest.mark.parametrize("failures", [2, 10**6])
def test_strict_mirror_get_retries_a_migrating_slot_boundedly(tmp_path, failures):
    import redis.exceptions as rexc

    reader, grant, client = _strict_reader(
        tmp_path,
        lambda inner: MigratingClient(inner, rexc.TryAgainError, get_failures=failures),
    )
    result = reader.read("a", grant)
    if failures < 3:
        assert result.hit, result.reason
    else:
        assert not result.hit and result.reason == "cluster_slot_migrating"
    assert client.get_calls == 3


def test_cluster_move_retries_back_off_within_a_small_bound(heads, monkeypatch):
    import redis.exceptions as rexc

    from smplcache import production

    slept: list = []
    monkeypatch.setattr(production.time, "sleep", slept.append)
    client = MigratingClient(heads["client"], rexc.AskError, get_failures=10**6)
    with pytest.raises(ProductionError, match="cluster_slot_migrating"):
        production.redis_get_bounded(client, "k")
    # Three attempts, a back-off between them and none after the last.
    assert client.get_calls == 3
    assert len(slept) == 2 and all(0 < s <= 0.05 for s in slept)
    assert slept == sorted(slept)


def test_bounded_redis_helpers_work_without_the_redis_package(monkeypatch):
    import redis.exceptions as rexc

    from smplcache import production

    busy = rexc.TryAgainError("busy")
    assert production._is_cluster_move(busy)
    # What the module-level import leaves behind when redis is absent.
    monkeypatch.setattr(production, "_RedisCluster", None)
    monkeypatch.setattr(production, "_SLOT_MIGRATING", ())
    monkeypatch.setattr(production, "_SLOT_MOVED", ())
    monkeypatch.setattr(production, "_RETRIES_EXHAUSTED", None)
    monkeypatch.setattr(production, "_NODE_UNREACHABLE", ())
    monkeypatch.setattr(production, "_NODE_TIMED_OUT", ())
    monkeypatch.setattr(production, "_NOT_A_NODE_FAILURE", ())
    assert not production._is_cluster_move(busy)
    assert not production._retries_exhausted(rexc.ClusterError("TTL exhausted."))
    client = fakeredis.FakeRedis()
    client.set("k", "v")
    assert production.redis_mget_bounded(client, ["k", "missing"]) == [b"v", None]
    assert production.redis_get_bounded(client, "k") == b"v"


def test_cluster_error_classes_are_resolved_once_at_import():
    """Not re-imported on every classified exception."""
    import redis.cluster
    import redis.exceptions as rexc

    from smplcache import production

    assert production._RedisCluster is redis.cluster.RedisCluster
    assert production._SLOT_MIGRATING == (rexc.AskError, rexc.TryAgainError)
    assert production._SLOT_MOVED == (rexc.MovedError,)
    assert production._RETRIES_EXHAUSTED is rexc.ClusterError
    assert production._NODE_UNREACHABLE == (rexc.ConnectionError, rexc.TimeoutError)
    assert production._NODE_TIMED_OUT == (rexc.TimeoutError,)
    assert production._NOT_A_NODE_FAILURE == (
        rexc.MaxConnectionsError,
        rexc.AuthenticationError,
    )
    source = inspect.getsource(production._is_cluster_move)
    assert "import" not in source.split('"""')[2]


def test_exhausted_migration_names_its_last_driver_error(heads):
    import redis.exceptions as rexc

    from smplcache import production

    client = MigratingClient(heads["client"], rexc.TryAgainError, get_failures=10**6)
    with pytest.raises(ProductionError, match="cluster_slot_migrating") as caught:
        production.redis_get_bounded(client, "k")
    assert isinstance(caught.value.__cause__, rexc.TryAgainError)


# --- Review: a down cluster is not a migration; no client retry loop -------


def _bounded(h, client):
    return BoundedReader(
        client,
        "test",
        h["identity"],
        h["tokens"],
        HeadVerifier(h["signer"].public_key),
        clock=h["clock"],
    )


def _redis_error(name):
    import redis.exceptions as rexc

    return getattr(rexc, name)


@pytest.mark.parametrize(
    "name", ["ClusterDownError", "MasterDownError", "SlotNotCoveredError", "MovedError"]
)
def test_mget_cluster_down_is_backend_unavailable_without_per_key_retries(heads, name):
    """Only a migration is retried per key; a down cluster fails once, as before."""
    error = _redis_error(name)
    client = MigratingClient(
        heads["client"],
        lambda message: error("12182 127.0.0.1:7102"),
        get_failures=10**6,
    )
    result = _bounded(heads, client).read("a", token(heads))
    assert not result.hit and result.reason == "backend_unavailable"
    assert client.mget_calls == 1 and client.get_calls == 0


@pytest.mark.parametrize("name", ["ClusterDownError", "MasterDownError", "MovedError"])
def test_per_key_get_does_not_retry_a_down_cluster(heads, name):
    from smplcache import production

    error = _redis_error(name)
    client = MigratingClient(
        heads["client"],
        lambda message: error("12182 127.0.0.1:7102"),
        get_failures=10**6,
    )
    with pytest.raises(error):
        production.redis_get_bounded(client, "k")
    assert client.get_calls == 1


def test_strict_mirror_get_raises_a_down_cluster_unchanged(tmp_path):
    error = _redis_error("ClusterDownError")
    reader, grant, client = _strict_reader(
        tmp_path,
        lambda inner: MigratingClient(
            inner, lambda message: error("CLUSTERDOWN"), get_failures=10**6
        ),
    )
    with pytest.raises(error):
        reader.mirror.get(reader.authority.view()[0]["manifest"])
    assert client.get_calls == 1


def test_only_ask_and_tryagain_count_as_a_migration():
    import redis.exceptions as rexc

    from smplcache import production

    class Derived(rexc.ClusterError):
        pass

    moves = [rexc.AskError("1 127.0.0.1:7102"), rexc.TryAgainError("busy")]
    others = [
        rexc.ClusterError("TTL exhausted."),
        rexc.ClusterError("unexpected cluster failure"),
        Derived("TTL exhausted."),
        Derived("x"),
        rexc.ClusterDownError("CLUSTERDOWN"),
        rexc.MasterDownError("MASTERDOWN"),
        rexc.MovedError("1 127.0.0.1:7102"),
        rexc.SlotNotCoveredError("x"),
        rexc.ConnectionError("x"),
        rexc.ResponseError("x"),
        ProductionError("cluster_slot_migrating"),
    ]
    assert all(production._is_cluster_move(exc) for exc in moves)
    assert not any(production._is_cluster_move(exc) for exc in others)
    exhausted = [production._retries_exhausted(exc) for exc in moves + others]
    assert exhausted == [False, False, True] + [False] * 10


def test_retries_exhausted_matches_the_exact_redis_py_literal():
    """redis-py 5.0.0 through 8.1.0 all raise ``ClusterError("TTL exhausted.")``."""
    import redis.exceptions as rexc

    from smplcache import production

    assert production._RETRIES_EXHAUSTED_MESSAGES == frozenset({"TTL exhausted."})
    assert production._retries_exhausted(rexc.ClusterError("TTL exhausted."))
    for message in ("TTL exhausted", "TTL exhausted. ", "ttl exhausted.", ""):
        assert not production._retries_exhausted(rexc.ClusterError(message))
    assert not production._retries_exhausted(rexc.ClusterError("TTL", "exhausted."))


@pytest.mark.parametrize("subclass", [False, True])
def test_another_cluster_error_is_backend_unavailable_without_per_key_reads(
    heads, subclass
):
    """Only the redirection-exhausted error earns a per-key probe."""
    import redis.exceptions as rexc

    class Derived(rexc.ClusterError):
        pass

    if subclass:
        error = lambda message: Derived("TTL exhausted.")  # noqa: E731
    else:
        error = lambda message: rexc.ClusterError(  # noqa: E731
            "unexpected cluster failure"
        )
    client = MigratingClient(heads["client"], error)
    result = _bounded(heads, client).read("a", token(heads))
    assert not result.hit and result.reason == "backend_unavailable"
    assert client.mget_calls == 1 and client.get_calls == 0


def test_a_flapping_topology_is_not_reported_as_a_migration(heads):
    """Sixteen MOVEDs end in the same bare ClusterError as sixteen TRYAGAINs.

    The per-key probe tells them apart: a straddling slot answers per key (see
    ``test_mget_cluster_ttl_exhausted_falls_back``); a flapping topology
    exhausts the client's budget again, once per key and no more.
    """
    import redis.exceptions as rexc

    client = MigratingClient(heads["client"], _ttl_exhausted, get_failures=10**6)
    result = _bounded(heads, client).read("a", token(heads))
    assert not result.hit and result.reason == "backend_unavailable"
    # One layer of retries: the client's own budget is not multiplied by 3.
    assert client.mget_calls == 1 and client.get_calls == 1


def test_per_key_get_raises_an_exhausted_client_budget_unchanged(heads):
    import redis.exceptions as rexc

    from smplcache import production

    client = MigratingClient(heads["client"], _ttl_exhausted, get_failures=10**6)
    with pytest.raises(rexc.ClusterError, match=r"^TTL exhausted\.$"):
        production.redis_get_bounded(client, "k")
    assert client.get_calls == 1


_SLOT_NODE = SimpleNamespace(name="127.0.0.1:7102")


class _NodesManager:
    """A redis-py 8 ``NodesManager``: records each topology refresh."""

    def __init__(self):
        self.calls = []

    def move_node_to_end_of_cached_nodes(self, node_name):
        self.calls.append(("move", node_name))

    def initialize(
        self,
        additional_startup_nodes_info=None,
        disconnect_startup_nodes_pools=True,
        last_failed_node_name=None,
    ):
        self.calls.append(("initialize", last_failed_node_name))


def _cluster_client(inner, node_error=None, locate_error=None, **attributes):
    """A redis-py ``RedisCluster`` (by type) over ``inner``, without a network.

    ``mget`` stands for the client's own redirection loop and fails with
    ``client.error``; the slot's primary answers ``node_error`` or the data.
    """
    import redis.cluster

    class Client(redis.cluster.RedisCluster):
        def __init__(self):
            self.inner, self.error = inner, _redis_error("ClusterError")
            self.node_calls = self.mget_calls = self.get_calls = 0
            self.located = []
            self.nodes_manager = _NodesManager()
            self.read_from_replicas = False
            self.load_balancing_strategy = None
            for name, value in attributes.items():
                setattr(self, name, value)

        def __del__(self):
            pass

        @property
        def refreshes(self):
            calls = getattr(self.nodes_manager, "calls", [])
            return sum(1 for call in calls if call[0] == "initialize")

        def get_node_from_key(self, key, replica=False):
            self.located.append(key)
            if locate_error is not None:
                raise locate_error
            return _SLOT_NODE

        def get_redis_connection(self, node):
            assert node is _SLOT_NODE
            outer = self

            class Node:
                def mget(self, keys):
                    outer.node_calls += 1
                    if node_error is not None:
                        raise node_error
                    return outer.inner.mget(keys)

            return Node()

        def mget(self, keys):
            self.mget_calls += 1
            raise self.error("12182 127.0.0.1:7102")

        def get(self, key):
            self.get_calls += 1
            return self.inner.get(key)

    return Client()


def _calls(client):
    return client.node_calls, client.mget_calls, client.get_calls


def test_cluster_mget_asks_the_slot_node_once(heads):
    client = _cluster_client(heads["client"])
    result = _bounded(heads, client).read("a", token(heads))
    assert result.hit and result.value == {(): Decimal(1)}
    assert _calls(client) == (1, 0, 0)
    assert client.located == [heads["mirror"].keys.head]


@pytest.mark.parametrize("name", ["TryAgainError", "AskError"])
def test_cluster_mget_goes_per_key_on_the_first_migration_answer(heads, name):
    """The client's own 16-round TRYAGAIN loop (about 0.4 s) is never entered."""
    client = _cluster_client(heads["client"], _redis_error(name)("1 127.0.0.1:7102"))
    result = _bounded(heads, client).read("a", token(heads))
    assert result.hit and result.value == {(): Decimal(1)}
    assert _calls(client) == (1, 0, 2)


@pytest.mark.parametrize("name", ["MovedError", "ClusterDownError", "ResponseError"])
def test_cluster_mget_leaves_routing_failures_to_the_cluster_client(heads, name):
    """MOVED or a down cluster need the client's redirection and refresh."""
    client = _cluster_client(heads["client"], _redis_error(name)("1 127.0.0.1:7102"))
    client.error = lambda message: _redis_error("ClusterDownError")("CLUSTERDOWN")
    result = _bounded(heads, client).read("a", token(heads))
    assert not result.hit and result.reason == "backend_unavailable"
    assert _calls(client) == (1, 1, 0) and client.refreshes == 0


def test_an_unreachable_node_is_not_asked_twice(heads):
    """Its timeout is paid once; the topology is re-read for the next read."""
    client = _cluster_client(heads["client"], _redis_error("TimeoutError")("timed out"))
    result = _bounded(heads, client).read("a", token(heads))
    assert not result.hit and result.reason == "backend_unavailable"
    assert _calls(client) == (1, 0, 0) and client.refreshes == 1


@pytest.mark.parametrize("name", ["ConnectionError", "TimeoutError"])
def test_the_topology_refresh_asks_the_failed_node_last(heads, name):
    """As redis-py's own handler does: the frozen node is not asked again first.

    redis-py shuffles its startup nodes on a refresh; unnamed, the frozen
    owner was often asked for CLUSTER SLOTS first and cost a second timeout.
    """
    client = _cluster_client(heads["client"], _redis_error(name)("timed out"))
    _bounded(heads, client).read("a", token(heads))
    assert client.nodes_manager.calls == [
        ("move", "127.0.0.1:7102"),
        ("initialize", "127.0.0.1:7102"),
    ]


def test_an_older_driver_refreshes_once_without_naming_the_failed_node(heads):
    """redis-py 5.0's ``initialize()`` takes no arguments and cannot reorder."""

    class Manager:
        def __init__(self):
            self.calls = []

        def initialize(self):
            self.calls.append(("initialize",))

    client = _cluster_client(heads["client"], _redis_error("TimeoutError")("x"))
    client.nodes_manager = Manager()
    result = _bounded(heads, client).read("a", token(heads))
    assert not result.hit and result.reason == "backend_unavailable"
    assert client.nodes_manager.calls == [("initialize",)]


def test_a_refused_connection_lets_the_cluster_client_answer(heads):
    """A dead old owner refuses at once: no timeout was paid, so after the
    refresh the cluster client is asked and a completed failover hits."""
    refused = _redis_error("ConnectionError")("Error 111 connecting. Refused.")
    client = _cluster_client(heads["client"], refused)

    def promoted(keys):
        client.mget_calls += 1
        assert client.refreshes == 1  # the topology was re-read first
        return client.inner.mget(keys)

    client.mget = promoted
    result = _bounded(heads, client).read("a", token(heads))
    assert result.hit and result.value == {(): Decimal(1)}
    assert _calls(client) == (1, 1, 0) and client.refreshes == 1


@pytest.mark.parametrize("name", ["MaxConnectionsError", "AuthenticationError"])
def test_client_side_connection_errors_do_not_refresh_the_topology(heads, name):
    """Pool exhaustion or bad credentials are not a node failure (redis-py
    re-raises them without a refresh); a refresh per read amplifies load."""
    client = _cluster_client(heads["client"], _redis_error(name)("no"))
    result = _bounded(heads, client).read("a", token(heads))
    assert not result.hit and result.reason == "backend_unavailable"
    assert _calls(client) == (1, 0, 0) and client.refreshes == 0


def test_a_failed_topology_refresh_does_not_mask_the_unreachable_node(heads):
    from smplcache import production

    error = _redis_error("TimeoutError")("timed out")
    client = _cluster_client(heads["client"], error)

    def broken():
        raise RuntimeError("no node answers")

    client.nodes_manager = SimpleNamespace(initialize=broken)
    with pytest.raises(_redis_error("TimeoutError")) as caught:
        production.redis_mget_bounded(client, ["k"])
    assert caught.value is error


def test_cluster_mget_uses_the_cluster_client_when_the_slot_has_no_node(heads):
    client = _cluster_client(
        heads["client"], locate_error=_redis_error("SlotNotCoveredError")("x")
    )
    client.error = lambda message: _redis_error("SlotNotCoveredError")("x")
    result = _bounded(heads, client).read("a", token(heads))
    assert not result.hit and result.reason == "backend_unavailable"
    assert _calls(client) == (0, 1, 0)


@pytest.mark.parametrize(
    "attributes",
    [{"read_from_replicas": True}, {"load_balancing_strategy": "round_robin"}],
)
def test_a_client_that_reads_from_replicas_keeps_its_own_routing(heads, attributes):
    client = _cluster_client(heads["client"], **attributes)
    client.mget = lambda keys: client.inner.mget(keys)
    assert _bounded(heads, client).read("a", token(heads)).hit
    assert client.node_calls == 0 and client.located == []


def test_only_a_redis_cluster_client_is_asked_for_its_slot_node(heads):
    """Another client that happens to have the same method names is not."""

    class Lookalike(MigratingClient):
        def get_node_from_key(self, key):
            pytest.fail("duck-typed as a cluster client")

        def get_redis_connection(self, node):
            pytest.fail("duck-typed as a cluster client")

    client = Lookalike(heads["client"], _redis_error("TryAgainError"))
    assert _bounded(heads, client).read("a", token(heads)).hit
    assert client.mget_calls == 1 and client.get_calls == 2


def test_a_cluster_client_without_the_node_accessors_takes_the_ordinary_path(heads):
    client = _cluster_client(heads["client"])
    client.get_redis_connection = None
    client.mget = lambda keys: client.inner.mget(keys)
    assert _bounded(heads, client).read("a", token(heads)).hit
    assert client.node_calls == 0


# --- Review: publication confirms through the same bounded GET -------------


@pytest.mark.parametrize("failures", [2, 10**6])
def test_mirror_put_confirms_through_a_migrating_slot(failures):
    import redis.exceptions as rexc

    from smplcache.production import RedisMirror

    client = MigratingClient(
        fakeredis.FakeRedis(), rexc.TryAgainError, get_failures=failures
    )
    client.set = client.inner.set
    mirror = RedisMirror(client, "ns")
    manifest = {"generation": 1, "digest": "d" * 64}
    if failures < 3:
        mirror.put(manifest)
    else:
        # Named, and already transient for the worker: no safety block.
        with pytest.raises(ProductionError, match="^mirror_publication_unconfirmed$"):
            mirror.put(manifest)
    assert client.get_calls == 3


def test_verified_head_cache_takes_no_lock(heads):
    """One reference load and one store of an immutable pair need none."""
    reader = heads["reader"]
    assert not hasattr(reader, "_verified_guard")
    raw = heads["client"].get(heads["mirror"].keys.head).decode()
    head = reader._verified_head(raw)
    assert reader._verified == (raw, head) and type(reader._verified) is tuple
    assert reader._verified_head(raw) is head
