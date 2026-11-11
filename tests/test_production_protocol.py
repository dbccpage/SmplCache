# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
from dataclasses import asdict, replace
from decimal import Decimal
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import fakeredis
import pytest

from smplcache.production import (
    Authority,
    Identity,
    Lease,
    Limits,
    ProductionError,
    Publisher,
    Reader,
    RedisMirror,
    TokenAuthority,
    _integer_ms,
    _postgres_epoch_ms_sql,
    _sqlite_epoch_ms_sql,
    POSTGRES_NOW_MS_SQL,
    SQLITE_NOW_MS_SQL,
    binary_fingerprint,
    decode,
    digest,
    encode,
)
from smplcache.smplcache import NULL_GROUP_KEY


@pytest.fixture
def stack(tmp_path):
    identity = Identity(
        "pg",
        "cluster:timeline:database",
        "slot",
        "queries",
        "schema",
        "policy",
        binary_fingerprint(),
    )
    authority = Authority.sqlite(str(tmp_path / "control.db"), "test")
    lease = authority.acquire(identity, "worker", 300_000)
    mirror = RedisMirror(fakeredis.FakeRedis(), "test")
    tokens = TokenAuthority(b"s" * 32, "test")
    publisher = Publisher(authority, identity, lease, mirror)
    return authority, identity, lease, mirror, tokens, publisher


def generation(**changes):
    value = dict(
        expected_generation=0,
        previous_offset=None,
        offset=10,
        transaction_id="snapshot:10",
        payload_hash=digest("snapshot"),
        outputs={
            "a": {"context": "tenant-a", "valid": True, "value": {(): Decimal(1)}},
            "b": {"context": "tenant-b", "valid": True, "value": {(): Decimal(2)}},
        },
        snapshot={"a": {"aux": [1]}, "b": {"aux": [2]}},
        receipts=[{"reason": "aligned_snapshot"}],
        bootstrap=True,
    )
    value.update(changes)
    return value


def token(stack, **changes):
    _, identity, _, _, tokens, _ = stack
    fields = dict(subject="alice", context="tenant-a", policy_epoch=1)
    fields.update(changes)
    return tokens.issue(identity, **fields)


def reader(stack, authorize=lambda subject, context: subject == "alice"):
    authority, identity, _, mirror, tokens, _ = stack
    return Reader(authority, identity, tokens, mirror, authorize)


def test_exact_bounded_codec_and_rejection():
    value = {
        NULL_GROUP_KEY: (Decimal("1.234567890123456789"), None, True, 1),
        "1": [1, "1"],
    }
    assert decode(encode(value)) == value
    for bad in (1.5, float("nan"), Decimal("NaN"), object(), {"v": object()}):
        with pytest.raises(ProductionError):
            encode(bad)
    for bad in (
        '["bool",1]',
        '["int",true]',
        '["oops",[]]',
        '["dict",[[["str","a"],["int",1]],[["str","a"],["int",2]]]]',
    ):
        with pytest.raises(ProductionError):
            decode(bad)
    with pytest.raises(ProductionError, match="state_limit"):
        encode([[[1]]], replace(Limits(), max_depth=2))
    with pytest.raises(ProductionError, match="bytes_limit"):
        encode("x" * 100, replace(Limits(), max_bytes=10))


@pytest.mark.parametrize("value", ["1e131072", "-1e131072", "1e-16384"])
def test_postgres_numeric_wire_range_is_enforced_in_both_directions(value):
    with pytest.raises(ProductionError, match="postgres_numeric_range_exceeded"):
        encode(Decimal(value))
    with pytest.raises(ProductionError, match="postgres_numeric_range_exceeded"):
        decode(json.dumps(["decimal", value]))
    for admitted in (Decimal("9e131071"), Decimal("1e-16383")):
        assert decode(encode(admitted)) == admitted


def test_complete_generation_and_read_isolation(stack):
    authority, _, _, _, _, publisher = stack
    acks = []
    receipt = publisher.publish(acknowledge=acks.append, **generation())
    assert acks == [10]
    assert receipt["generation"] == 1
    doc, _ = authority.view()
    assert doc["manifest"]["snapshot"] == {"a": {"aux": [1]}, "b": {"aux": [2]}}
    assert reader(stack).read("a", token(stack)).value == {(): Decimal(1)}
    assert not reader(stack).read("b", token(stack)).hit
    assert not reader(stack).read("a", token(stack), isolation="serializable").hit
    assert not reader(stack).read("a", token(stack, minimum_offset=11)).hit
    assert not reader(stack, lambda *_: False).read("a", token(stack)).hit


def test_signed_custody_revocation_and_restart(stack):
    authority, _, _, _, _, publisher = stack
    publisher.publish(acknowledge=lambda _: None, **generation())
    grant = token(stack)
    assert reader(stack).read("a", grant).hit
    assert (
        not reader(stack).read("a", grant[:-1] + ("0" if grant[-1] != "0" else "1")).hit
    )
    assert not reader(stack).read("a", token(stack, context="tenant-b")).hit
    authority.revoke()
    assert not reader(stack).read("a", grant).hit
    assert not reader(stack).read("a", token(stack, policy_epoch=2)).hit
    restarted = Authority(authority.connect, authority.namespace)
    assert restarted.view()[0]["policy_epoch"] == 2


def test_backlog_publication_does_not_reset_source_freshness(stack):
    authority, _, lease, _, _, publisher = stack
    publisher.publish(acknowledge=lambda _: None, **generation())
    authority.limits = replace(authority.limits, max_lag_ms=1000)
    with authority._locked() as (doc, now):
        doc["updated"] = now - 10_000
        original = doc["updated"]
    publisher.publish(
        acknowledge=lambda _: None,
        **generation(
            expected_generation=1,
            previous_offset=10,
            offset=20,
            transaction_id="new",
            bootstrap=False,
        ),
    )
    assert authority.view()[0]["updated"] == original
    assert not reader(stack).read("a", token(stack)).hit
    authority.caught_up(lease, 2, 20, original + 100)
    assert not reader(stack).read("a", token(stack)).hit
    authority.caught_up(lease, 2, 20, authority.view()[1])
    assert reader(stack).read("a", token(stack)).hit


def test_stale_owner_and_concurrent_lease_are_fenced(stack):
    authority, identity, lease, _, _, _ = stack
    with pytest.raises(ProductionError, match="owner_already_active"):
        authority.acquire(identity, "second")
    authority.release(lease)
    with ThreadPoolExecutor(max_workers=2) as pool:

        def acquire(owner):
            try:
                return authority.acquire(identity, owner)
            except ProductionError:
                return None

        leases = list(pool.map(acquire, ("second", "third")))
    winners = [winner for winner in leases if winner is not None]
    assert len(winners) == 1 and winners[0].fence > lease.fence
    with pytest.raises(ProductionError, match="stale_or_expired_owner"):
        authority.publish(lease, identity, **generation())


def test_reacquiring_same_owner_name_still_advances_fence(stack):
    authority, identity, lease, _, _, _ = stack
    authority.release(lease)
    replacement = authority.acquire(identity, lease.owner)
    assert replacement.fence > lease.fence
    with pytest.raises(ProductionError, match="stale_or_expired_owner"):
        authority.publish(lease, identity, **generation())


def test_revoked_grants_stay_revoked_after_new_snapshot(stack):
    authority, _, _, _, _, publisher = stack
    publisher.publish(acknowledge=lambda _: None, **generation())
    original = token(stack)
    authority.revoke()
    publisher.publish(
        acknowledge=lambda _: None,
        **generation(
            expected_generation=1,
            previous_offset=10,
            offset=20,
            transaction_id="snapshot:20",
            payload_hash=digest("new-policy-snapshot"),
        ),
    )
    assert not reader(stack).read("a", original).hit
    assert reader(stack).read("a", token(stack, policy_epoch=2)).hit


@pytest.mark.parametrize(
    "field", list(asdict(Identity("s", "i", "t", "q", "c", "p", "b")))[:-1]
)
def test_every_checkpoint_identity_dimension_is_required(stack, field):
    authority, identity, lease, _, _, _ = stack
    authority.release(lease)
    with pytest.raises(ProductionError, match="identity_mismatch"):
        authority.acquire(replace(identity, **{field: "changed"}), "next")


@pytest.mark.parametrize(
    "point",
    ["before_commit", "after_commit", "after_mirror", "before_ack", "after_ack"],
)
def test_crash_at_every_publication_ack_boundary(stack, point):
    authority, identity, lease, mirror, _, _ = stack
    acks = []

    def crash(stage):
        if stage == point:
            raise RuntimeError("simulated process death")

    publisher = Publisher(authority, identity, lease, mirror, fault=crash)
    with pytest.raises(RuntimeError):
        publisher.publish(acknowledge=acks.append, **generation())
    doc, _ = authority.view()
    assert doc["generation"] == (0 if point == "before_commit" else 1)
    assert acks == ([10] if point == "after_ack" else [])
    recovery = Publisher(authority, identity, lease, mirror)
    result = recovery.publish(acknowledge=acks.append, **generation())
    assert authority.view()[0]["generation"] == 1
    assert result["duplicate"] is (point != "before_commit")
    assert reader(stack).read("a", token(stack)).hit


def test_unknown_sql_commit_outcome_recovers_without_republication(stack):
    authority, identity, lease, mirror, _, _ = stack
    connect = authority.connect

    class LostCommit:
        def __init__(self):
            self.conn = connect()

        def __getattr__(self, name):
            return getattr(self.conn, name)

        def commit(self):
            self.conn.commit()
            raise ConnectionError("reply lost after durable commit")

    authority.connect = LostCommit
    with pytest.raises(ConnectionError):
        authority.publish(lease, identity, **generation())
    authority.connect = connect
    recovered = Publisher(authority, identity, lease, mirror).recover()
    assert recovered["generation"] == 1
    assert authority.publish(lease, identity, **generation())["duplicate"]


def test_replay_cannot_revert_outputs_and_conflicting_replay_is_refused(stack):
    authority, _, _, _, _, publisher = stack
    publisher.publish(acknowledge=lambda _: None, **generation())
    newer = generation(
        expected_generation=1,
        previous_offset=10,
        offset=20,
        transaction_id="tx:20",
        payload_hash=digest("tx20"),
        outputs={
            "a": {"context": "tenant-a", "valid": True, "value": 99},
            "b": {"context": "tenant-b", "valid": False, "value": None},
        },
        bootstrap=False,
    )
    publisher.publish(acknowledge=lambda _: None, **newer)
    replay = publisher.publish(acknowledge=lambda _: None, **generation())
    assert replay["duplicate"]
    assert reader(stack).read("a", token(stack)).value == 99
    with pytest.raises(ProductionError, match="conflicting_replay"):
        publisher.publish(
            acknowledge=lambda _: None, **generation(payload_hash=digest("changed"))
        )
    assert authority.view()[0]["generation"] == 2


@pytest.mark.parametrize(
    "change,reason",
    [
        ({"previous_offset": 9}, "source_gap_or_reorder"),
        ({"offset": 9}, "old_or_reordered"),
        ({"expected_generation": 0}, "generation_conflict"),
    ],
)
def test_gap_reorder_and_stale_computation_publish_nothing(stack, change, reason):
    authority, _, _, _, _, publisher = stack
    publisher.publish(acknowledge=lambda _: None, **generation())
    newer = generation(
        expected_generation=1,
        previous_offset=10,
        offset=20,
        transaction_id="new",
        payload_hash=digest("new"),
        bootstrap=False,
    )
    newer.update(change)
    with pytest.raises(ProductionError, match=reason):
        publisher.publish(acknowledge=lambda _: None, **newer)
    assert authority.view()[0]["generation"] == 1


def test_redis_rollback_loss_and_corruption_never_serve_old_generation(stack):
    authority, _, _, mirror, _, publisher = stack
    publisher.publish(acknowledge=lambda _: None, **generation())
    old = authority.view()[0]["manifest"]
    publisher.publish(
        acknowledge=lambda _: None,
        **generation(
            expected_generation=1,
            previous_offset=10,
            offset=20,
            transaction_id="new",
            payload_hash=digest("new"),
            bootstrap=False,
        ),
    )
    current = authority.view()[0]["manifest"]
    mirror.client.delete(mirror.key(current))
    mirror.put(old)
    assert not reader(stack).read("a", token(stack)).hit
    mirror.client.set(mirror.key(current), encode(old))
    assert not reader(stack).read("a", token(stack)).hit
    mirror.client.delete(mirror.key(current))
    publisher.recover()
    assert reader(stack).read("a", token(stack)).hit


def test_corrupt_snapshot_is_not_mirrored_or_restored(stack):
    authority, _, _, _, _, publisher = stack
    publisher.publish(acknowledge=lambda _: None, **generation())
    with authority.connect() as conn:
        doc = decode(
            conn.execute("SELECT document FROM smplcache_control").fetchone()[0]
        )
        doc["manifest"]["snapshot"] = {"bad": True}
        conn.execute("UPDATE smplcache_control SET document = ?", (encode(doc),))
    with pytest.raises(ProductionError, match="corrupt_generation"):
        publisher.recover()
    assert not reader(stack).read("a", token(stack)).hit


def test_limit_failure_leaves_no_partial_generation_or_ack(stack):
    authority, _, _, _, _, publisher = stack
    acks = []
    with pytest.raises(ProductionError, match="output_limit"):
        publisher.publish(
            acknowledge=acks.append,
            **generation(outputs={str(i): {} for i in range(129)}),
        )
    assert not acks and authority.view()[0]["generation"] == 0


def test_disk_full_rolls_back_complete_generation(stack):
    authority, identity, lease, _, _, _ = stack
    connect = authority.connect

    class DiskFull:
        def __init__(self):
            self.conn = connect()

        def __getattr__(self, name):
            return getattr(self.conn, name)

        def execute(self, sql, params=()):
            if sql.startswith("UPDATE"):
                raise sqlite3.OperationalError("database or disk is full")
            return self.conn.execute(sql, params)

    authority.connect = DiskFull
    with pytest.raises(sqlite3.OperationalError):
        authority.publish(lease, identity, **generation())
    authority.connect = connect
    assert authority.view()[0]["generation"] == 0


def test_offline_and_blocked_reads_fall_back_and_incidents_do_not_leak(stack):
    authority, _, lease, _, _, publisher = stack
    publisher.publish(acknowledge=lambda _: None, **generation())
    authority.block(lease, "retention_gap")
    assert not reader(stack).read("a", token(stack)).hit
    report = authority.incident()
    assert report["status"] == "blocked" and report["reason"] == "retention_gap"
    text = json.dumps(report)
    assert "tenant-a" not in text and "snapshot" not in text and "alice" not in text
    authority.release(lease)
    assert not reader(stack).read("a", token(stack)).hit


@pytest.mark.parametrize(
    ("literal", "expected_ms"),
    [
        ("1969-12-31 23:59:58.999", -1001),
        ("1969-12-31 23:59:59.000", -1000),
        ("1969-12-31 23:59:59.999", -1),
        ("1970-01-01 00:00:00.000", 0),
        ("1970-01-01 00:00:00.001", 1),
        ("2026-11-11 02:40:00.123", 1794364800123),
    ],
)
def test_sqlite_authority_clock_is_integer_floor_milliseconds(literal, expected_ms):
    conn = sqlite3.connect(":memory:")
    try:
        value = conn.execute(
            f"SELECT {_sqlite_epoch_ms_sql(':t')}", {"t": literal}
        ).fetchone()[0]
    finally:
        conn.close()
    # The replaced julianday() REAL expression gave -999 and 1794364800122
    # for the -1000 and 2026 rows (SQLite 3.53.1).
    assert type(value) is int and value == expected_ms


def test_authority_clock_refuses_non_integer_rows():
    with pytest.raises(ProductionError, match="authority_clock_not_integer"):
        _integer_ms(1794364800123.0)
    assert _integer_ms(-1) == -1


def test_sqlite_now_has_millisecond_resolution():
    # The SQLite expression is admitted only for millisecond-resolution values.
    conn = sqlite3.connect(":memory:")
    try:
        fraction, value = conn.execute(
            f"SELECT strftime('%f', 'now'), {SQLITE_NOW_MS_SQL}"
        ).fetchone()
    finally:
        conn.close()
    assert len(fraction) == 6 and fraction[2] == "." and type(value) is int


def test_postgres_clock_expression_is_floor_bigint():
    assert POSTGRES_NOW_MS_SQL == _postgres_epoch_ms_sql("clock_timestamp()")
    assert _postgres_epoch_ms_sql("%s::timestamptz").startswith("floor(")
