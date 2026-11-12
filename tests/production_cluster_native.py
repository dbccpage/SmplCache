# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Live Redis Cluster slot migration and node loss against the bounded read path.

These tests are destructive. They migrate a hash slot between primaries
(CLUSTER SETSLOT, MIGRATE), freeze nodes with SIGSTOP and cause failovers: the
cluster's data and topology may be discarded. Run them only against a
dedicated, disposable cluster.

Opt in with ``SMPL_TEST_REDIS_CLUSTER_URL`` naming any node of a cluster with
at least two primaries, with or without replicas (CI:
``redis://127.0.0.1:7000``); skipped cleanly when unset. The URL alone is not
enough: ``SMPL_TEST_REDIS_CLUSTER_DISPOSABLE=1`` must also be set, every
member CLUSTER NODES reports (linked or not, failed or not, with its announced
hostname) must be on a loopback address (CI's cluster announces 127.0.0.1)
and the cluster must hold no keys but this module's own. Otherwise every test
fails with the reason, before any topology command, write or signal (see
``_admit`` and ``tests/redis_cluster_admission.py``). The check runs again
after the topology refresh, before the first write and right before the
first SETSLOT. Every node is found through the cluster itself, never by a
fixed port.

The tests that freeze a node run only where the nodes are local processes:
the signalled pid must be the redis-server listening on that node's port.
They skip where the nodes run in containers, as in CI, so the down-cluster
classification and the unreachable-owner failover are tested locally only,
not in CI. The slot-migration test runs in CI.
"""

from decimal import Decimal
from itertools import islice
import os
import signal
import time
from types import SimpleNamespace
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
from tests import redis_cluster_admission as admission

URL = os.environ.get("SMPL_TEST_REDIS_CLUSTER_URL")
ADMISSION = admission.ADMISSION
pytestmark = pytest.mark.skipif(not URL, reason="SMPL_TEST_REDIS_CLUSTER_URL unset")

# A disposable test cluster holds at most this many keys per primary; more is
# refused unread (the key check stays bounded).
_MAX_KEYS = 1000
# Key prefixes of the namespaces this module created in this process: the
# only keys the cluster may hold.
_OWN_PREFIXES: set[str] = set()


def _node(host, port):
    import redis

    return redis.Redis(host=host, port=port, decode_responses=True, socket_timeout=3)


def _connect(host, port):
    return _node(host, port)  # looked up per call: unit tests replace _node


def _admit(cluster=None):
    """The one admission guard, run before any topology command, write or signal.

    Without ``cluster`` it checks what needs no network: the explicit
    admission variable and a loopback URL. With it, also that every member of
    the cluster (every CLUSTER NODES line each known node reports, linked or
    not, failed or not; see ``tests/redis_cluster_admission.py``) is provably
    on loopback, and that no primary holds a key this module did not write
    (DBSIZE, then a bounded SCAN).
    """
    admission.require_admission(URL)
    host = urlparse(URL).hostname if URL else None
    if host is None or not admission.is_loopback(host):
        admission.refuse(URL, f"the URL host {host!r} is not a loopback address")
    if cluster is None:
        return
    members = admission.admit_members(cluster, _connect, URL)
    own = tuple(_OWN_PREFIXES)
    for m in members:
        if "master" not in m.flags:
            continue
        node = _node(m.host, m.port)
        size = node.dbsize()
        if size > _MAX_KEYS:
            admission.refuse(URL, f"node {m.host}:{m.port} holds {size} keys")
        keys = list(islice(node.scan_iter(count=_MAX_KEYS), _MAX_KEYS + 1))
        foreign = [key for key in keys if not key.startswith(own)] if own else keys
        if foreign:
            admission.refuse(
                URL,
                f"node {m.host}:{m.port} holds keys of others, e.g. {foreign[0]!r}",
            )


def _open_cluster():
    """The cluster client, admitted before it is used for anything else."""
    import redis

    _admit()
    u = urlparse(URL)
    cluster = redis.RedisCluster(host=u.hostname, port=u.port, socket_timeout=3)
    try:
        _admit(cluster)
    except BaseException:
        cluster.close()
        raise
    return cluster


def _move_slot(cluster, slot, src, dst, prefixes):
    """Move ``slot`` from primary ``src`` to primary ``dst``, whatever state it
    is in, and only ever this test's keys.

    Every key still in the slot on the source is moved first (the source
    refuses ``SETSLOT NODE`` while it holds one), then every primary is told
    the owner, which also clears IMPORTING/MIGRATING. A key outside the test
    namespace is never moved: the admission check found none, and that is
    asserted here, not assumed.
    """
    import redis

    _admit(cluster)
    a, b = _node(src.host, src.port), _node(dst.host, dst.port)
    src_id, dst_id = a.cluster("myid"), b.cluster("myid")
    b.execute_command("CLUSTER", "SETSLOT", slot, "IMPORTING", src_id)
    a.execute_command("CLUSTER", "SETSLOT", slot, "MIGRATING", dst_id)
    while True:
        keys = a.execute_command("CLUSTER", "GETKEYSINSLOT", slot, 100)
        if not keys:
            break
        foreign = [key for key in keys if not key.startswith(prefixes)]
        assert not foreign, f"not moving keys outside the test namespace: {foreign}"
        a.execute_command("MIGRATE", dst.host, dst.port, "", 0, 5000, "KEYS", *keys)
    for node in (b, a):
        node.execute_command("CLUSTER", "SETSLOT", slot, "NODE", dst_id)
    for n in cluster.get_primaries():
        try:
            _node(n.host, n.port).execute_command(
                "CLUSTER", "SETSLOT", slot, "NODE", dst_id
            )
        except redis.exceptions.RedisError:
            pass
    cluster.nodes_manager.initialize()


def _restore_slot(cluster, slot, owner, target, prefixes):
    """Give ``slot`` back to ``owner``, or leave it STABLE and say exactly how.

    The move to ``target`` is finished first, then reversed. If either is
    refused or fails, IMPORTING/MIGRATING is cleared on both nodes (SETSLOT
    STABLE moves and deletes nothing) and the failure names the state left.
    """
    try:
        try:
            _move_slot(cluster, slot, owner, target, prefixes)
        finally:
            _move_slot(cluster, slot, target, owner, prefixes)
    except BaseException as exc:
        state = _stabilize(slot, owner, target)
        pytest.fail(
            f"slot {slot} was not given back to {owner.host}:{owner.port} "
            f"({type(exc).__name__}: {exc}); {state}",
            False,
        )


def _stabilize(slot, *nodes):
    """SETSLOT STABLE on ``nodes``; a description of the slot's state after."""
    report = []
    for n in nodes:
        name = f"{n.host}:{n.port}"
        node = _node(n.host, n.port)
        try:
            node.execute_command("CLUSTER", "SETSLOT", slot, "STABLE")
            done = "STABLE"
        except Exception as exc:
            done = f"STABLE failed ({exc!r})"
        try:
            keys = node.execute_command("CLUSTER", "COUNTKEYSINSLOT", slot)
            mine = next(
                line
                for line in node.execute_command("CLUSTER", "NODES").splitlines()
                if "myself" in line.split()[2]
            )
            marks = [f for f in mine.split()[8:] if f.startswith(f"[{slot}-")]
            report.append(f"{name}: {done}, {keys} keys in the slot, marks {marks}")
        except Exception as exc:
            report.append(f"{name}: {done}, state unreadable ({exc!r})")
    return "; ".join(report)


def _slot_is_stable(cluster, slot):
    """No primary still has ``slot`` IMPORTING or MIGRATING."""
    marks = (f"[{slot}->-", f"[{slot}-<-")
    return not any(
        mark in _node(n.host, n.port).execute_command("CLUSTER", "NODES")
        for n in cluster.get_primaries()
        for mark in marks
    )


def _admitted_cluster():
    """The client of a settled cluster, admitted before and after settling.

    Admitted again once ``_await_replicas`` has refreshed the topology, which
    may know members (a late-linking replica) the first admission could not
    see; the fixture writes only after that.
    """
    cluster = _open_cluster()
    try:
        # An earlier test may have restarted or failed over a node.
        _await_state([_node(n.host, n.port) for n in cluster.get_nodes()], "ok")
        _await_replicas(cluster)
        _admit(cluster)
    except BaseException:
        cluster.close()
        raise
    return cluster


@pytest.fixture
def stack(tmp_path):
    cluster = _admitted_cluster()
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
    # The generation copy and the signed head records: one hash tag, one slot.
    prefixes = (mirror.prefix, mirror.keys.prefix)
    assert prefixes == _prefixes(mirror.keys.head)
    _OWN_PREFIXES.update(prefixes)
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
        for n in cluster.get_primaries():
            node = _node(n.host, n.port)
            for key in node.execute_command("CLUSTER", "GETKEYSINSLOT", slot, 1000):
                if key.startswith(prefixes):
                    cluster.delete(key)
        cluster.close()


def _prefixes(head_key):
    """Every key prefix of the namespace that ``head_key`` belongs to."""
    tag = head_key[head_key.index("{") : head_key.index("}") + 1]
    return ("smplgen:" + tag + ":", "smplhead:" + tag + ":")


def test_bounded_reads_survive_live_slot_migration(stack):
    import redis

    cluster, read, head_key, rec_key = stack
    _admit(cluster)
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
    prefixes = _prefixes(head_key)
    # Immediately before the first topology command: a refusal here leaves
    # nothing to undo.
    _admit(cluster)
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
        # Finish the move, then give the slot back to its original owner.
        _restore_slot(cluster, slot, owner, target, prefixes)
    restored = cluster.get_node_from_key(head_key)
    assert (restored.host, restored.port) == (owner.host, owner.port)
    assert _slot_is_stable(cluster, slot)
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


def _listening_pids(port):
    """Pids of the local processes that hold a TCP socket listening on ``port``."""
    inodes = set()
    for table in ("/proc/net/tcp", "/proc/net/tcp6"):
        try:
            with open(table) as handle:
                rows = handle.read().splitlines()[1:]
        except OSError:
            continue
        for row in rows:
            fields = row.split()
            if fields[3] == "0A" and int(fields[1].rsplit(":", 1)[1], 16) == port:
                inodes.add(f"socket:[{fields[9]}]")
    pids = set()
    for entry in os.listdir("/proc") if inodes else ():
        if not entry.isdigit():
            continue
        try:
            fds = os.listdir(f"/proc/{entry}/fd")
        except OSError:
            continue  # gone, or not this user's
        for fd in fds:
            try:
                if os.readlink(f"/proc/{entry}/fd/{fd}") in inodes:
                    pids.add(int(entry))
                    break
            except OSError:
                continue  # closed meanwhile
    return pids


def _local_pid(node):
    """The pid of the redis-server listening on ``node``'s port, else skip.

    The pid the node reports must be a local process that holds the listening
    socket of that very port, with a redis-server command line. A
    containerized node reports a pid of its own namespace and is skipped.
    """
    pid = int(_node(node.host, node.port).info("server")["process_id"])
    if "redis-server" not in _command_line(pid) or pid not in _listening_pids(
        node.port
    ):
        pytest.skip("the cluster nodes are not local processes")
    return pid


def _command_line(pid):
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as handle:
            return handle.read().decode("utf-8", "replace")
    except OSError:
        return ""


class _Frozen:
    """Freeze nodes with SIGSTOP; always thaw them and wait for the cluster.

    Admitted like every destructive step. SIGCONT is sent on every exit from
    the block, a failed assertion included, and also when freezing fails
    part-way.
    """

    def __init__(self, cluster, nodes):
        _admit(cluster)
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
        except BaseException as exc:
            self._thaw()
            if isinstance(exc, (ProcessLookupError, PermissionError)):
                pytest.skip("the cluster nodes are not local processes of this user")
            raise
        return self

    def _thaw(self):
        for pid in self.pids:
            try:
                os.kill(pid, signal.SIGCONT)
            except (ProcessLookupError, PermissionError):
                pass

    def __exit__(self, *exc):
        try:
            self._thaw()
        finally:
            _await_state(self.everyone, "ok")
            self.cluster.nodes_manager.initialize()


_GONE = {"fail", "noaddr", "handshake"}


def _replicas(primary):
    """The replicas ``primary`` itself lists (CLUSTER REPLICAS).

    Not the client's cached CLUSTER SLOTS, which can predate a replica's
    link: a replica left unfrozen is promoted and heals the shard.
    """
    node = _node(primary.host, primary.port)
    replicas = []
    for line in node.execute_command("CLUSTER", "REPLICAS", node.cluster("myid")):
        node_id, address, flags = line.split()[:3]
        if _GONE & set(flags.split(",")):
            continue
        host, port = address.split("@")[0].rsplit(":", 1)
        replicas.append(SimpleNamespace(host=host, port=int(port), node_id=node_id))
    return replicas


def _await_replicas(cluster):
    """Wait until every node of the cluster is in CLUSTER SLOTS.

    A replica is listed there under its primary once it is linked to it; only
    then can it be promoted, and only then does the client's topology know
    it. Right after a cluster is created its replicas are missing there (and
    briefly even from CLUSTER NODES and CLUSTER REPLICAS) for seconds, so the
    test would freeze a shard whose replica then heals it.
    """
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            ready = True
            for primary in cluster.get_primaries():
                node = _node(primary.host, primary.port)
                known = {
                    line.split()[0]
                    for line in node.execute_command("CLUSTER", "NODES").splitlines()
                    if not _GONE & set(line.split()[2].split(","))
                }
                listed = {
                    entry[2]
                    for record in node.execute_command("CLUSTER", "SLOTS")
                    for entry in record[2:]
                }
                ready = ready and known == listed
        except Exception:
            ready = False  # a node that was just thawed may still be catching up
        if ready:
            cluster.nodes_manager.initialize()
            return
        time.sleep(0.2)
    pytest.fail("the cluster's nodes never all appeared in CLUSTER SLOTS")


def _shard(cluster, primary):
    """``primary`` and its replicas."""
    return [primary, *_replicas(primary)]


def test_a_down_cluster_is_backend_unavailable_not_a_slot_migration(stack):
    """CLUSTERDOWN is a ClusterError subclass; it is not ASK/TRYAGAIN.

    A whole peer shard is frozen until the slot's own node reports the cluster
    failed (its slots are uncovered and no replica is left to take over).
    """
    cluster, read, head_key, _ = stack
    _admit(cluster)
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
    _admit(cluster)
    assert read().hit
    owner = cluster.get_node_from_key(head_key)
    replicas = _shard(cluster, owner)[1:]
    with _Frozen(cluster, [owner]) as frozen:
        started = time.monotonic()
        result = read()
        elapsed = time.monotonic() - started
        assert not result.hit and result.reason == "backend_unavailable"
        # One socket timeout (3 s) and one topology re-read that asks the
        # frozen node last. Below two timeouts: an unordered re-read often
        # asked the frozen node first (6 s), and waiting again through the
        # cluster client added its own 12-18 s of rounds.
        assert elapsed < 5.5
        if replicas:
            _await_state(frozen.alive, "ok")
            deadline = time.monotonic() + 30
            while not (result := read()).hit and time.monotonic() < deadline:
                time.sleep(0.2)
            assert result.hit, result.reason
    assert read().hit
