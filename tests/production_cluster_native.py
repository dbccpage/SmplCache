# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Live Redis Cluster slot migration and node loss against the bounded read path.

Opt in with ``SMPL_TEST_REDIS_CLUSTER_URL`` naming any node of a cluster with
at least two primaries, with or without replicas (CI:
``redis://127.0.0.1:7000``); skipped cleanly when unset. Every node is found
through the cluster itself, never by a fixed port.

The tests that freeze a node need to signal it, so they run only where the
nodes are local processes and skip where they run in containers.
"""

from decimal import Decimal
import os
import signal
import time
from urllib.parse import urlparse

import pytest

from smplcache.production import (
    Authority,
    Identity,
    Publisher,
    TokenAuthority,
    binary_fingerprint,
    digest,
)
from smplcache.production_heads import (
    BoundedReader,
    HeadPolicy,
    HeadSigner,
    HeadVerifier,
    SignedMirror,
)

URL = os.environ.get("SMPL_TEST_REDIS_CLUSTER_URL")
pytestmark = pytest.mark.skipif(not URL, reason="SMPL_TEST_REDIS_CLUSTER_URL unset")


def _node(host, port):
    import redis

    return redis.Redis(host=host, port=port, decode_responses=True, socket_timeout=3)


def _settle(cluster, slot, src, dst, target):
    """Finish the migration of ``slot`` to ``dst`` whatever state it is in.

    Every key still in the slot on the source is moved first (the source
    refuses ``SETSLOT NODE`` while it holds one), then every primary is told
    the owner, so a failed assertion cannot leave the slot open.
    """
    import redis

    dst_id = dst.cluster("myid")
    while True:
        keys = src.execute_command("CLUSTER", "GETKEYSINSLOT", slot, 100)
        if not keys:
            break
        src.execute_command(
            "MIGRATE", target.host, target.port, "", 0, 5000, "KEYS", *keys
        )
    for node in (dst, src):
        node.execute_command("CLUSTER", "SETSLOT", slot, "NODE", dst_id)
    for n in cluster.get_primaries():
        try:
            _node(n.host, n.port).execute_command(
                "CLUSTER", "SETSLOT", slot, "NODE", dst_id
            )
        except redis.exceptions.RedisError:
            pass
    cluster.nodes_manager.initialize()


@pytest.fixture
def stack(tmp_path):
    import redis

    u = urlparse(URL)
    cluster = redis.RedisCluster(host=u.hostname, port=u.port, socket_timeout=3)
    # An earlier test may have restarted or failed over a node.
    _await_state([_node(n.host, n.port) for n in cluster.get_nodes()], "ok")
    identity = Identity(
        "pg",
        "cluster:t:db",
        "slot",
        "queries",
        "schema",
        "policy",
        binary_fingerprint(),
    )
    authority = Authority.sqlite(str(tmp_path / "c.db"), "test")
    lease = authority.acquire(identity, "worker", 300_000)
    signer = HeadSigner(b"k" * 32)
    ns = "mig-" + os.urandom(4).hex()
    mirror = SignedMirror(
        cluster,
        ns,
        authority=authority,
        identity=identity,
        lease=lease,
        signer=signer,
        attest=lambda m: {"alice": frozenset({"tenant-a"})},
        policy=HeadPolicy(head_ttl_ms=30_000, attest_ttl_ms=30_000),
    )
    outs = {"a": {"context": "tenant-a", "valid": True, "value": {(): Decimal(7)}}}
    Publisher(authority, identity, lease, mirror).publish(
        acknowledge=lambda _: None,
        expected_generation=0,
        previous_offset=None,
        offset=10,
        transaction_id="snapshot:10",
        payload_hash=digest("snapshot"),
        outputs=outs,
        snapshot={"a": {"aux": [1]}},
        receipts=[{"reason": "aligned_snapshot"}],
        bootstrap=True,
    )
    tokens = TokenAuthority(b"t" * 32, "test")
    reader = BoundedReader(
        cluster, ns, identity, tokens, HeadVerifier(signer.public_key)
    )

    def read():
        tok = tokens.issue(
            identity,
            subject="alice",
            context="tenant-a",
            policy_epoch=authority.view()[0]["policy_epoch"],
        )
        return reader.read("a", tok)

    head_key, rec_key = mirror.keys.head, mirror.keys.output("a")
    try:
        yield cluster, read, head_key, rec_key
    finally:
        # Nothing of this test's namespace stays behind in the slot.
        slot = cluster.cluster_keyslot(head_key)
        tag = head_key[head_key.index("{") : head_key.index("}") + 1]
        for n in cluster.get_primaries():
            node = _node(n.host, n.port)
            for key in node.execute_command("CLUSTER", "GETKEYSINSLOT", slot, 1000):
                if tag in key:
                    cluster.delete(key)
        cluster.close()


def test_bounded_reads_survive_live_slot_migration(stack):
    import redis

    cluster, read, head_key, rec_key = stack
    assert read().hit
    slot = cluster.cluster_keyslot(head_key)
    assert slot == cluster.cluster_keyslot(rec_key)
    owner = cluster.get_node_from_key(head_key)
    others = [
        n
        for n in cluster.get_primaries()
        if (n.host, n.port) != (owner.host, owner.port)
    ]
    target = others[0]
    src, dst = _node(owner.host, owner.port), _node(target.host, target.port)
    src_id, dst_id = src.cluster("myid"), dst.cluster("myid")
    try:
        dst.execute_command("CLUSTER", "SETSLOT", slot, "IMPORTING", src_id)
        src.execute_command("CLUSTER", "SETSLOT", slot, "MIGRATING", dst_id)
        # Move only the record: head stays, so the pair straddles the move
        # and a multi-key MGET returns TRYAGAIN / ASK.
        src.execute_command(
            "MIGRATE", target.host, target.port, "", 0, 5000, "KEYS", rec_key
        )
        with pytest.raises((redis.exceptions.TryAgainError, redis.exceptions.AskError)):
            src.mget([head_key, rec_key])
        started = time.monotonic()
        for _ in range(20):
            result = read()
            assert result.hit and result.value == {(): Decimal(7)}, result.reason
        # One refused MGET and two GETs per read. The cluster client's own
        # TRYAGAIN loop would cost about 0.4 s per read (8 s here).
        assert time.monotonic() - started < 2.0
        src.execute_command(
            "MIGRATE", target.host, target.port, "", 0, 5000, "KEYS", head_key
        )
        for _ in range(20):
            result = read()
            assert result.hit or result.reason in {"head_miss", "record_miss"}
    finally:
        _settle(cluster, slot, src, dst, target)
    assert read().hit


def _cluster_state(node):
    return node.cluster("info")["cluster_state"]


def _await_state(nodes, state):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            if all(_cluster_state(node) == state for node in nodes):
                return
        except Exception:
            pass  # a node that was just thawed may still be catching up
        time.sleep(0.1)
    pytest.fail(f"the cluster never became {state}")


def _local_pid(node):
    """The pid of a node that is visibly a local redis-server, else skip.

    A containerized node reports a pid of its own namespace: only ever signal
    a process whose command line is this node's redis-server.
    """
    pid = int(_node(node.host, node.port).info("server")["process_id"])
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as handle:
            command = handle.read().decode("utf-8", "replace")
    except OSError:
        command = ""
    if "redis-server" not in command or f":{node.port}" not in command:
        pytest.skip("the cluster nodes are not local processes")
    return pid


class _Frozen:
    """Freeze nodes with SIGSTOP; always thaw them and wait for the cluster."""

    def __init__(self, cluster, nodes):
        self.cluster = cluster
        self.pids = [_local_pid(node) for node in nodes]
        frozen = {(n.host, n.port) for n in nodes}
        self.alive = [
            _node(n.host, n.port)
            for n in cluster.get_nodes()
            if (n.host, n.port) not in frozen
        ]
        self.everyone = [_node(n.host, n.port) for n in cluster.get_nodes()]

    def __enter__(self):
        try:
            for pid in self.pids:
                os.kill(pid, signal.SIGSTOP)
        except (ProcessLookupError, PermissionError):
            self._thaw()
            pytest.skip("the cluster nodes are not local processes of this user")
        return self

    def _thaw(self):
        for pid in self.pids:
            try:
                os.kill(pid, signal.SIGCONT)
            except (ProcessLookupError, PermissionError):
                pass

    def __exit__(self, *exc):
        self._thaw()
        _await_state(self.everyone, "ok")
        self.cluster.nodes_manager.initialize()


def _shard(cluster, primary):
    """``primary`` and its replicas."""
    name = f"{primary.host}:{primary.port}"
    ids = {
        key: value["node_id"]
        for key, value in _node(primary.host, primary.port).cluster("nodes").items()
    }
    replicas = [
        n
        for n in cluster.get_replicas()
        if _node(n.host, n.port).cluster("nodes")[f"{n.host}:{n.port}"].get("master_id")
        == ids[name]
    ]
    return [primary, *replicas]


def test_a_down_cluster_is_backend_unavailable_not_a_slot_migration(stack):
    """CLUSTERDOWN is a ClusterError subclass; it is not ASK/TRYAGAIN.

    A whole peer shard is frozen until the slot's own node reports the cluster
    failed (its slots are uncovered and no replica is left to take over).
    """
    cluster, read, head_key, _ = stack
    assert read().hit
    owner = cluster.get_node_from_key(head_key)
    peer = next(
        n
        for n in cluster.get_primaries()
        if (n.host, n.port) != (owner.host, owner.port)
    )
    with _Frozen(cluster, _shard(cluster, peer)):
        _await_state([_node(owner.host, owner.port)], "fail")
        started = time.monotonic()
        result = read()
        elapsed = time.monotonic() - started
    assert not result.hit and result.reason == "backend_unavailable"
    # The cluster client's own rounds only: no per-key rounds stacked on top
    # (which took 47-59 s and reported ``cluster_slot_migrating``).
    assert elapsed < 30.0
    assert read().hit


def test_an_unreachable_slot_owner_is_waited_for_once_and_then_failed_over(stack):
    """The frozen owner's timeout is paid once, not again by a second attempt.

    The topology is re-read on that failure, so once a replica is promoted
    the same reader serves from it; without replicas the cluster stays down.
    """
    cluster, read, head_key, _ = stack
    assert read().hit
    owner = cluster.get_node_from_key(head_key)
    replicas = _shard(cluster, owner)[1:]
    with _Frozen(cluster, [owner]) as frozen:
        started = time.monotonic()
        result = read()
        elapsed = time.monotonic() - started
        assert not result.hit and result.reason == "backend_unavailable"
        # One socket timeout (3 s) and one topology re-read. Waiting again
        # through the cluster client added its own 12-18 s of rounds.
        assert elapsed < 10.0
        if replicas:
            _await_state(frozen.alive, "ok")
            deadline = time.monotonic() + 30
            while not (result := read()).hit and time.monotonic() < deadline:
                time.sleep(0.2)
            assert result.hit, result.reason
    assert read().hit
