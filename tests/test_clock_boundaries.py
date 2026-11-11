# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Lease and freshness windows at their edges, under a controlled authority clock.

Normal form: every time check is a half-open integer-millisecond window
``[start, end)`` in one named clock, tested as ``start <= now < end``.

========================  ======================  ==============================
check                     clock                   window
========================  ======================  ==============================
lease live (``_owns``)    authority               ``[acquired, expires)``
lease free (``acquire``)  authority               ``[expires, +inf)``
strict-read freshness     authority               ``[updated, updated+max_lag+1)``
========================  ======================  ==============================

Freshness is written ``0 <= now - updated <= max_lag`` in the code, which is
the window above; the tests pin both edges so the inclusive top cannot drift.
The authority clock is the SQL expression ``SQLITE_NOW_MS_SQL``; the tests
replace it with an integer literal, which exercises the same ``_locked`` path.
"""

from decimal import Decimal
from types import SimpleNamespace

import fakeredis
import pytest

import smplcache.production as production
from smplcache.production import (
    Authority,
    Identity,
    ProductionError,
    Publisher,
    Reader,
    RedisMirror,
    TokenAuthority,
    binary_fingerprint,
    digest,
)

T0 = 1_794_364_800_000  # 2026-11-11T00:00:00.000Z in integer Unix ms
TTL = 1_000
MAX_LAG = 30_000


class AuthorityClock:
    """Pins the authority's ``now`` to an exact integer millisecond."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self._monkeypatch = monkeypatch
        self.set(T0)

    def set(self, ms: int) -> None:
        assert type(ms) is int
        self.ms = ms
        self._monkeypatch.setattr(production, "SQLITE_NOW_MS_SQL", str(ms))


def _identity() -> Identity:
    return Identity(
        "pg",
        "cluster:timeline:database",
        "slot",
        "queries",
        "schema",
        "policy",
        binary_fingerprint(),
    )


def _generation() -> dict:
    return dict(
        expected_generation=0,
        previous_offset=None,
        offset=10,
        transaction_id="snapshot:10",
        payload_hash=digest("snapshot"),
        outputs={
            "a": {"context": "tenant-a", "valid": True, "value": {(): Decimal(1)}}
        },
        snapshot={"a": {"aux": [1]}},
        receipts=[{"reason": "aligned_snapshot"}],
        bootstrap=True,
    )


@pytest.fixture
def world(tmp_path, monkeypatch):
    clock = AuthorityClock(monkeypatch)
    identity = _identity()
    authority = Authority.sqlite(str(tmp_path / "control.db"), "test")
    lease = authority.acquire(identity, "worker", TTL)
    mirror = RedisMirror(fakeredis.FakeRedis(), "test")
    tokens = TokenAuthority(b"s" * 32, "test")
    return clock, identity, authority, lease, mirror, tokens


def _read(world) -> production.ReadResult:
    _, identity, authority, _, mirror, tokens = world
    grant = tokens.issue(identity, subject="alice", context="tenant-a", policy_epoch=1)
    reader = Reader(authority, identity, tokens, mirror, lambda *_: True)
    return reader.read("a", grant)


def test_authority_clock_override_reaches_the_locked_path(world):
    clock, _, authority, _, _, _ = world
    clock.set(T0 + 123)
    assert authority.view()[1] == T0 + 123


@pytest.mark.parametrize(
    ("offset", "live"), [(0, True), (TTL - 1, True), (TTL, False), (TTL + 1, False)]
)
def test_lease_window_is_half_open(world, offset, live):
    clock, identity, authority, lease, _, _ = world
    assert authority.view()[0]["expires"] == T0 + TTL
    clock.set(T0 + offset)
    if live:
        authority.renew(lease, TTL)
        assert authority.view()[0]["expires"] == T0 + offset + TTL
    else:
        with pytest.raises(ProductionError, match="stale_or_expired_owner"):
            authority.renew(lease, TTL)


@pytest.mark.parametrize(
    ("offset", "free"), [(TTL - 1, False), (TTL, True), (TTL + 1, True)]
)
def test_lease_is_acquirable_exactly_when_it_is_not_live(world, offset, free):
    clock, identity, authority, lease, _, _ = world
    clock.set(T0 + offset)
    if free:
        second = authority.acquire(identity, "second", TTL)
        assert second.fence == lease.fence + 1
        with pytest.raises(ProductionError, match="stale_or_expired_owner"):
            authority.renew(lease, TTL)
    else:
        with pytest.raises(ProductionError, match="owner_already_active"):
            authority.acquire(identity, "second", TTL)


@pytest.mark.parametrize(
    ("offset", "reason"),
    [(0, ""), (TTL - 1, ""), (TTL, "owner_offline")],
)
def test_strict_read_stops_at_lease_expiry(world, offset, reason):
    clock, identity, authority, lease, mirror, _ = world
    Publisher(authority, identity, lease, mirror).publish(
        acknowledge=lambda _: None, **_generation()
    )
    clock.set(T0 + offset)
    result = _read(world)
    assert result.hit is (reason == "")
    assert result.reason == reason


@pytest.mark.parametrize(
    ("lag", "reason"),
    [(0, ""), (MAX_LAG - 1, ""), (MAX_LAG, ""), (MAX_LAG + 1, "source_lag_limit")],
)
def test_strict_read_freshness_window_edges(world, lag, reason):
    clock, identity, authority, lease, mirror, _ = world
    Publisher(authority, identity, lease, mirror).publish(
        acknowledge=lambda _: None, **_generation()
    )
    assert authority.view()[0]["updated"] == T0
    authority.renew(lease, 300_000)  # keep the owner live; freshness alone varies
    clock.set(T0 + lag)
    result = _read(world)
    assert result.hit is (reason == "")
    assert result.reason == reason


def test_heartbeat_cannot_observe_the_future(world):
    clock, identity, authority, lease, mirror, _ = world
    Publisher(authority, identity, lease, mirror).publish(
        acknowledge=lambda _: None, **_generation()
    )
    clock.set(T0 + 50)
    authority.caught_up(lease, 1, 10, T0 + 50)
    assert authority.view()[0]["updated"] == T0 + 50
    with pytest.raises(ProductionError, match="invalid_freshness_observation"):
        authority.caught_up(lease, 1, 10, T0 + 51)


def test_publication_with_an_observation_advances_freshness(world):
    """RD-3: a drained apply carries freshness; it never moves backwards."""
    clock, identity, authority, lease, mirror, _ = world
    publisher = Publisher(authority, identity, lease, mirror)
    clock.set(T0 + 40)
    publisher.publish(acknowledge=lambda _: None, observed_at=T0 + 30, **_generation())
    assert authority.view()[0]["updated"] == T0 + 30
    step = dict(
        _generation(),
        expected_generation=1,
        previous_offset=10,
        bootstrap=False,
    )
    clock.set(T0 + 60)
    with pytest.raises(ProductionError, match="invalid_freshness_observation"):
        publisher.publish(
            acknowledge=lambda _: None,
            observed_at=T0 + 61,
            **dict(step, offset=20, transaction_id="tx:20"),
        )
    assert authority.view()[0]["generation"] == 1  # refused before commit
    publisher.publish(
        acknowledge=lambda _: None,
        observed_at=T0 + 10,
        **dict(step, offset=20, transaction_id="tx:20"),
    )
    doc = authority.view()[0]
    assert doc["generation"] == 2 and doc["updated"] == T0 + 30


def test_rollback_below_last_freshness_is_refused_by_name(world):
    clock, identity, authority, lease, mirror, _ = world
    Publisher(authority, identity, lease, mirror).publish(
        acknowledge=lambda _: None, **_generation()
    )
    assert _read(world).hit
    clock.set(T0 - 1)
    result = _read(world)
    assert not result.hit
    assert result.reason == "authority_clock_regressed"


def test_rollback_extends_a_live_lease_by_the_rollback_but_fencing_holds(world):
    """Rollback is a liveness cost, not a safety break.

    The lease deadline is stored in authority milliseconds, so stepping the
    authority clock back by R keeps the current owner live for R longer in
    elapsed time. No second owner can acquire meanwhile, and the fence still
    advances once the authority clock reaches the stored deadline.
    """
    clock, identity, authority, lease, _, _ = world
    clock.set(T0 - 5_000)
    with pytest.raises(ProductionError, match="owner_already_active"):
        authority.acquire(identity, "second", TTL)
    clock.set(T0 + TTL - 1)
    with pytest.raises(ProductionError, match="owner_already_active"):
        authority.acquire(identity, "second", TTL)
    clock.set(T0 + TTL)
    assert authority.acquire(identity, "second", TTL).fence == lease.fence + 1


# ---------------------------------------------------------------------------
# End to end: authority clock (SQL, floor ms) against host clocks (heads, tokens)
# ---------------------------------------------------------------------------

from smplcache.production import NS_PER_MS, NS_PER_S, host_clock_floor  # noqa: E402
from smplcache.production_heads import (  # noqa: E402
    BoundedReader,
    HeadPolicy,
    HeadSigner,
    HeadVerifier,
    SignedMirror,
)

SKEW = 250  # host clock runs 250 ms ahead of the authority clock
HEAD_TTL = 5_000
SUB_MS_NS = 999_999  # every host reading sits on the last ns of its millisecond


class HostNsClock:
    """A ``time.time_ns``-shaped host clock with exact integer control."""

    def __init__(self, ms: int) -> None:
        self.ns = ms * NS_PER_MS + SUB_MS_NS

    def at_ms(self, ms: int, *, sub_ms_ns: int = SUB_MS_NS) -> None:
        self.ns = ms * NS_PER_MS + sub_ms_ns

    def __call__(self) -> int:
        return self.ns


@pytest.fixture
def e2e(tmp_path, monkeypatch):
    authority_clock = AuthorityClock(monkeypatch)
    host = HostNsClock(T0 + SKEW)
    identity = _identity()
    authority = Authority.sqlite(str(tmp_path / "control.db"), "test")
    lease = authority.acquire(identity, "worker", 300_000)
    client = fakeredis.FakeRedis()
    signer = HeadSigner(b"k" * 32)
    mirror = SignedMirror(
        client,
        "test",
        authority=authority,
        identity=identity,
        lease=lease,
        signer=signer,
        attest=lambda _m: {"alice": frozenset({"tenant-a"})},
        policy=HeadPolicy(head_ttl_ms=HEAD_TTL, attest_ttl_ms=6_000),
        clock=host,
    )
    tokens = TokenAuthority(b"t" * 32, "test", clock=host)
    reader = BoundedReader(
        client, "test", identity, tokens, HeadVerifier(signer.public_key), clock=host
    )
    Publisher(authority, identity, lease, mirror).publish(
        acknowledge=lambda _: None, **_generation()
    )
    grant = tokens.issue(identity, subject="alice", context="tenant-a", policy_epoch=1)
    return authority_clock, host, authority, lease, mirror, reader, grant


def _head(mirror: SignedMirror) -> dict:
    envelope = production.decode(mirror.client.get(mirror.keys.head).decode())
    return production.decode(envelope["head"])


def test_head_deadlines_are_floored_host_ms_and_freshness_is_translated(e2e):
    authority_clock, host, authority, _, mirror, _, _ = e2e
    head = _head(mirror)
    # Signed at host T0+SKEW ms (+999_999 ns, floored), authority lag 0.
    assert head["issued_ms"] == T0 + SKEW
    assert head["expires_ms"] == T0 + SKEW + HEAD_TTL
    assert head["observed_ms"] == T0 + SKEW
    # Re-sign 700 ms later on both clocks: the authority's 700 ms lag is
    # carried into host time, so the observation does not move forward.
    authority_clock.set(T0 + 700)
    host.at_ms(T0 + SKEW + 700)
    resigned = mirror.sign(authority.view()[0]["manifest"])
    assert resigned["issued_ms"] == T0 + SKEW + 700
    assert resigned["observed_ms"] == T0 + SKEW


@pytest.mark.parametrize(
    ("host_ms", "sub_ms_ns", "reason"),
    [
        (T0 + SKEW, 0, ""),
        (T0 + SKEW + HEAD_TTL - 1, SUB_MS_NS, ""),
        (T0 + SKEW + HEAD_TTL, 0, "head_expired"),
    ],
)
def test_bounded_read_expiry_is_half_open_in_host_ms(e2e, host_ms, sub_ms_ns, reason):
    _, host, _, _, _, reader, grant = e2e
    host.at_ms(host_ms, sub_ms_ns=sub_ms_ns)
    result = reader.read("a", grant)
    assert result.hit is (reason == "")
    assert result.reason == reason


def test_authority_rollback_withdraws_the_head_by_name(e2e):
    authority_clock, host, authority, _, mirror, reader, grant = e2e
    authority_clock.set(T0 - 1)
    with pytest.raises(ProductionError, match="authority_clock_regressed"):
        mirror.sign(authority.view()[0]["manifest"])


def test_token_expiry_uses_floored_host_seconds(e2e):
    _, host, _, _, _, _, _ = e2e
    tokens = TokenAuthority(b"t" * 32, "test", clock=host)
    identity = _identity()
    host.ns = 1_794_364_800 * NS_PER_S + NS_PER_S - 1  # last ns of a second
    grant = tokens.issue(
        identity, subject="alice", context="tenant-a", policy_epoch=1, ttl_seconds=60
    )
    host.ns = (1_794_364_800 + 59) * NS_PER_S + NS_PER_S - 1
    assert tokens.verify(grant, identity, 1)["subject"] == "alice"
    host.ns = (1_794_364_800 + 60) * NS_PER_S
    with pytest.raises(ProductionError, match="expired_token"):
        tokens.verify(grant, identity, 1)


# The float case the integer default removes: this nanosecond reading, carried
# through a float of seconds, lands in the NEXT millisecond. Found by sampling
# 200,000 readings at a 2026 epoch (20 of them did this).
FLOAT_LATE_NS = 1_794_365_324_931_999_952


def test_integer_ns_clock_floors_exactly_where_a_float_clock_lands_1_ms_late():
    assert host_clock_floor(lambda: FLOAT_LATE_NS, NS_PER_MS) == 1_794_365_324_931
    as_float = FLOAT_LATE_NS / NS_PER_S
    assert host_clock_floor(lambda: as_float, NS_PER_MS) == 1_794_365_324_932


def test_float_seconds_clock_is_still_accepted_and_floored():
    assert host_clock_floor(lambda: 1_000_000.5, NS_PER_MS) == 1_000_000_500
    assert host_clock_floor(lambda: -0.0005, NS_PER_MS) == -1
    assert host_clock_floor(lambda: 1_000_000.5, NS_PER_S) == 1_000_000


@pytest.mark.parametrize(
    "bad", [True, float("nan"), float("inf"), "1794364800", Decimal("1")]
)
def test_host_clock_refuses_non_clock_values_by_name(bad):
    with pytest.raises(ProductionError, match="invalid_host_clock"):
        host_clock_floor(lambda: bad, NS_PER_MS)


def test_defaults_are_integer_nanosecond_clocks():
    import inspect
    import time

    for cls in (TokenAuthority, SignedMirror, BoundedReader):
        default = inspect.signature(cls.__init__).parameters["clock"].default
        assert default is time.time_ns, cls.__name__


# RD-4: a backward wall-clock step must not freeze a cached attestation.


class MonotonicNs:
    def __init__(self) -> None:
        self.ns = 0

    def __call__(self) -> int:
        return self.ns


@pytest.fixture
def stepping(tmp_path, monkeypatch):
    authority_clock = AuthorityClock(monkeypatch)
    host = HostNsClock(T0 + SKEW)
    tick = MonotonicNs()
    identity = _identity()
    authority = Authority.sqlite(str(tmp_path / "control.db"), "test")
    lease = authority.acquire(identity, "worker", 300_000)
    client = fakeredis.FakeRedis()
    signer = HeadSigner(b"k" * 32)
    granted = {"alice": frozenset({"tenant-a"})}
    calls: list[int] = []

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
        policy=HeadPolicy(head_ttl_ms=HEAD_TTL, attest_ttl_ms=6_000),
        clock=host,
        monotonic=tick,
    )
    tokens = TokenAuthority(b"t" * 32, "test", clock=host)
    reader = BoundedReader(
        client, "test", identity, tokens, HeadVerifier(signer.public_key), clock=host
    )
    Publisher(authority, identity, lease, mirror).publish(
        acknowledge=lambda _: None, **_generation()
    )
    grant = tokens.issue(identity, subject="alice", context="tenant-a", policy_epoch=1)
    return SimpleNamespace(
        authority_clock=authority_clock,
        host=host,
        tick=tick,
        authority=authority,
        mirror=mirror,
        reader=reader,
        grant=grant,
        granted=granted,
        calls=calls,
    )


def test_backward_wall_step_forces_reattestation(stepping):
    s = stepping
    assert s.reader.read("a", s.grant).hit and s.calls == [1]
    del s.granted["alice"]  # native REVOKE commits
    # The shared host clock steps back 20 s (NTP/VM step); 100 ms pass on the
    # authority and monotonic clocks, well inside the 2 s refresh interval.
    s.host.at_ms(T0 + SKEW - 20_000 + 100)
    s.tick.ns += 100 * NS_PER_MS
    s.authority_clock.set(T0 + 100)
    head = s.mirror.sign(s.authority.view()[0]["manifest"])
    assert s.calls == [1, 1], "cached attestation reused across a backward step"
    assert head["attested_ms"] == head["issued_ms"] == T0 + SKEW - 20_000 + 100
    assert head["subjects"] == {}
    result = s.reader.read("a", s.grant)
    assert not result.hit and result.reason == "authorization_not_attested"


def test_monotonic_age_forces_reattestation_when_the_wall_clock_stalls(stepping):
    s = stepping
    s.tick.ns += 2_000 * NS_PER_MS  # refresh interval 6 s // 3, wall clock frozen
    s.mirror.sign(s.authority.view()[0]["manifest"])
    assert s.calls == [1, 1]
    s.tick.ns += 1_999 * NS_PER_MS
    s.mirror.sign(s.authority.view()[0]["manifest"])
    assert s.calls == [1, 1]


def test_reader_refuses_an_attestation_newer_than_its_head(stepping):
    s = stepping
    future = T0 + SKEW + 20_000
    s.mirror._subjects = lambda manifest, now: (future, {"alice": ["tenant-a"]})
    s.mirror.sign(s.authority.view()[0]["manifest"])
    result = s.reader.read("a", s.grant)
    assert not result.hit and result.reason == "attestation_clock_regressed"
