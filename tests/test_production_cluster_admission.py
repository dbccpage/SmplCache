# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""The destructive live cluster tests refuse before they touch a cluster.

No cluster is needed: a fake cluster client records every command, and
``os.kill`` is patched, so each refusal is shown to come before any CLUSTER
SETSLOT, MIGRATE, write or signal.
"""

import os
import signal
import socket
from types import SimpleNamespace

import pytest

from tests import production_cluster_native as live

DESTRUCTIVE = {"SETSLOT", "MIGRATE", "SET", "DEL", "FLUSHALL", "FAILOVER"}
OWN = live._prefixes("smplhead:{x}:head")


class FakeNode:
    """One node's connection (what ``live._node`` returns); records commands."""

    def __init__(self, world, host, port):
        self.world, self.host, self.port = world, host, port

    def _record(self, *command):
        self.world.commands.append((f"{self.host}:{self.port}", *command))

    def dbsize(self):
        self._record("DBSIZE")
        return len(self.world.keys.get(self.port, []))

    def scan_iter(self, count=None):
        self._record("SCAN", count)
        yield from self.world.keys.get(self.port, [])

    def cluster(self, *args):
        self._record("CLUSTER", *args)
        if args == ("myid",):
            return f"id-{self.port}"
        if args == ("info",):
            return {"cluster_state": "ok"}
        raise AssertionError(args)

    def info(self, section):
        self._record("INFO", section)
        return {"process_id": 4242}

    def execute_command(self, *args):
        self._record(*args)
        if args[:2] == ("CLUSTER", "GETKEYSINSLOT"):
            return []
        return "OK"


class FakeCluster:
    """A ``RedisCluster`` stand-in over ``FakeNode`` connections."""

    def __init__(self, world):
        self.world = world
        self.nodes_manager = SimpleNamespace(initialize=self._refresh)

    def _refresh(self):
        self.world.commands.append(("client", "CLUSTER", "SLOTS"))

    def get_nodes(self):
        return [SimpleNamespace(host=h, port=p) for h, p in self.world.nodes]

    def get_primaries(self):
        return self.get_nodes()[: len(self.world.nodes) // 2 or 1]

    def close(self):
        pass

    def __getattr__(self, name):
        # Every other client command (set, mget, delete, ...) is recorded.
        def command(*args, **kwargs):
            self.world.commands.append(("client", name.upper(), *args))

        return command


@pytest.fixture
def world(monkeypatch):
    """A loopback six-node cluster with no keys, admitted by default."""
    import redis

    state = SimpleNamespace(
        commands=[],
        kills=[],
        clients=0,
        keys={},
        nodes=[("127.0.0.1", 7000 + i) for i in range(6)],
    )

    def cluster(**kwargs):
        state.clients += 1
        return FakeCluster(state)

    monkeypatch.setattr(redis, "RedisCluster", lambda **kw: cluster(**kw))
    monkeypatch.setattr(live, "_node", lambda h, p: FakeNode(state, h, p))
    monkeypatch.setattr(
        live.os, "kill", lambda pid, sig: state.kills.append((pid, sig))
    )
    monkeypatch.setattr(live, "_local_pid", lambda node: 4242)
    monkeypatch.setattr(live, "_await_state", lambda nodes, state: None)
    monkeypatch.setattr(live, "URL", "redis://127.0.0.1:7000")
    monkeypatch.setattr(live, "_OWN_PREFIXES", set())
    monkeypatch.setenv(live.ADMISSION, "1")
    return state


def destructive(world):
    return [c for c in world.commands if DESTRUCTIVE & {str(part) for part in c}]


def refused(match):
    return pytest.raises(pytest.fail.Exception, match=match)


def every_destructive_step(world):
    """The fixture's entry, a slot move and a freeze, each expected to refuse."""
    node = SimpleNamespace(host="127.0.0.1", port=7000)
    peer = SimpleNamespace(host="127.0.0.1", port=7001)
    yield lambda: live._open_cluster()
    yield lambda: live._move_slot(FakeCluster(world), 1, node, peer, OWN)
    yield lambda: live._Frozen(FakeCluster(world), [node]).__enter__()


def assert_untouched(world):
    assert destructive(world) == [] and world.kills == []


def test_an_admitted_disposable_cluster_is_opened(world):
    """The control: with every condition met, nothing is refused."""
    live._open_cluster()
    assert world.clients == 1 and destructive(world) == []
    live._OWN_PREFIXES.add("smplhead:{mine}:")
    world.keys[7000] = ["smplhead:{mine}:head"]
    live._admit(FakeCluster(world))


def test_the_url_alone_is_refused_before_the_cluster_is_touched(world, monkeypatch):
    monkeypatch.delenv(live.ADMISSION)
    for step in every_destructive_step(world):
        with refused("SMPL_TEST_REDIS_CLUSTER_DISPOSABLE=1"):
            step()
    # Not even a client was made for the fixture.
    assert world.clients == 0 and world.commands == [] and world.kills == []


@pytest.mark.parametrize("value", ["0", "yes", "true", ""])
def test_only_the_exact_admission_value_admits(world, monkeypatch, value):
    monkeypatch.setenv(live.ADMISSION, value)
    with refused(live.ADMISSION):
        live._open_cluster()
    assert world.clients == 0


def test_a_foreign_key_is_refused_before_anything_is_written(world):
    world.keys[7001] = ["user:42"]
    for step in every_destructive_step(world):
        with refused("holds keys of others, e.g. 'user:42'"):
            step()
    assert_untouched(world)


def test_a_key_beside_this_modules_own_is_still_foreign(world):
    live._OWN_PREFIXES.add("smplhead:{mine}:")
    world.keys[7000] = ["smplhead:{mine}:head", "smplhead:{theirs}:head"]
    with refused("smplhead:{theirs}:head"):
        live._admit(FakeCluster(world))


def test_a_cluster_too_large_to_check_is_refused_unread(world):
    world.keys[7002] = [f"k{i}" for i in range(live._MAX_KEYS + 1)]
    with refused("holds 1001 keys"):
        live._open_cluster()
    assert ("127.0.0.1:7002", "DBSIZE") in world.commands
    assert not any(c[:2] == ("127.0.0.1:7002", "SCAN") for c in world.commands)
    assert_untouched(world)


@pytest.mark.parametrize("host", ["10.0.0.5", "redis.example.com", "192.168.1.9"])
def test_a_node_off_loopback_is_refused(world, host):
    world.nodes[4] = (host, 7004)
    for step in every_destructive_step(world):
        with refused(f"node {host}:7004 is not on a loopback address"):
            step()
    assert_untouched(world)


def test_a_url_off_loopback_is_refused_before_connecting(world, monkeypatch):
    monkeypatch.setattr(live, "URL", "redis://10.0.0.5:7000")
    with refused("not a loopback address"):
        live._open_cluster()
    assert world.clients == 0 and world.commands == []


@pytest.mark.parametrize(
    "host, loopback",
    [("127.0.0.1", True), ("127.8.0.1", True), ("::1", True), ("localhost", True)]
    + [("0.0.0.0", False), ("10.0.0.5", False), ("localhost.evil", False)],
)
def test_loopback_addresses(host, loopback):
    assert live._is_loopback(host) is loopback


def test_a_slot_move_never_moves_a_key_outside_the_test_namespace(world, monkeypatch):
    class Node(FakeNode):
        def execute_command(self, *args):
            if args[:2] == ("CLUSTER", "GETKEYSINSLOT"):
                self._record(*args)
                # Once: a broken check that moved the keys would see none next.
                listed = sum(c[1:3] == args[:2] for c in world.commands)
                return ["smplhead:{x}:head", "user:42"] if listed == 1 else []
            return super().execute_command(*args)

    monkeypatch.setattr(live, "_node", lambda h, p: Node(world, h, p))
    node = SimpleNamespace(host="127.0.0.1", port=7000)
    peer = SimpleNamespace(host="127.0.0.1", port=7001)
    with pytest.raises(AssertionError, match="user:42"):
        live._move_slot(FakeCluster(world), 1, node, peer, OWN)
    assert not any("MIGRATE" in command for command in world.commands)


def test_the_namespace_owns_its_generation_copy_and_its_head_records():
    """SignedMirror writes both under one hash tag (one slot)."""
    assert OWN == ("smplgen:{x}:", "smplhead:{x}:")


def test_a_slot_move_moves_every_key_of_the_test_namespace(world, monkeypatch):
    keys = ["smplgen:{x}:current", "smplhead:{x}:head", "smplhead:{x}:out:1"]

    class Node(FakeNode):
        def execute_command(self, *args):
            if args[:2] == ("CLUSTER", "GETKEYSINSLOT"):
                self._record(*args)
                listed = sum(c[1:3] == args[:2] for c in world.commands)
                return keys if listed == 1 else []
            return super().execute_command(*args)

    monkeypatch.setattr(live, "_node", lambda h, p: Node(world, h, p))
    node = SimpleNamespace(host="127.0.0.1", port=7000)
    peer = SimpleNamespace(host="127.0.0.1", port=7001)
    live._move_slot(FakeCluster(world), 1, node, peer, OWN)
    migrate = [c for c in world.commands if "MIGRATE" in c]
    assert migrate == [
        ("127.0.0.1:7000", "MIGRATE", "127.0.0.1", 7001, "", 0, 5000, "KEYS", *keys)
    ]
    # The new owner is told on every primary, which ends IMPORTING/MIGRATING.
    told = [c[0] for c in world.commands if c[1:5] == ("CLUSTER", "SETSLOT", 1, "NODE")]
    assert set(told) == {"127.0.0.1:7000", "127.0.0.1:7001", "127.0.0.1:7002"}


def test_a_failed_assertion_while_frozen_still_resumes_the_node(world):
    node = SimpleNamespace(host="127.0.0.1", port=7000)
    with pytest.raises(AssertionError):
        with live._Frozen(FakeCluster(world), [node]):
            assert world.kills == [(4242, signal.SIGSTOP)]
            raise AssertionError("mid-test")
    assert world.kills == [(4242, signal.SIGSTOP), (4242, signal.SIGCONT)]


def test_a_freeze_that_fails_part_way_resumes_every_node(world, monkeypatch):
    pids = iter([1, 2])
    monkeypatch.setattr(live, "_local_pid", lambda node: next(pids))

    def kill(pid, sig):
        world.kills.append((pid, sig))
        if pid == 2 and sig == signal.SIGSTOP:
            raise OSError("no")

    monkeypatch.setattr(live.os, "kill", kill)
    nodes = [SimpleNamespace(host="127.0.0.1", port=p) for p in (7000, 7001)]
    with pytest.raises(OSError):
        with live._Frozen(FakeCluster(world), nodes):
            pass
    assert (1, signal.SIGCONT) in world.kills and (2, signal.SIGCONT) in world.kills


def test_only_the_redis_server_listening_on_the_port_is_signalled(monkeypatch):
    """The reported pid must be a redis-server holding that port's listener."""
    node = SimpleNamespace(host="127.0.0.1", port=7000)
    reported = SimpleNamespace(info=lambda section: {"process_id": 4242})
    monkeypatch.setattr(live, "_node", lambda h, p: reported)
    monkeypatch.setattr(live, "_command_line", lambda pid: "redis-server *:7000")
    monkeypatch.setattr(live, "_listening_pids", lambda port: {4242})
    assert live._local_pid(node) == 4242
    # Another process listens there (a container's pid namespace, or not
    # the node at all): never signalled.
    monkeypatch.setattr(live, "_listening_pids", lambda port: {9999})
    with pytest.raises(pytest.skip.Exception):
        live._local_pid(node)
    # The listener, but not a redis-server.
    monkeypatch.setattr(live, "_listening_pids", lambda port: {4242})
    monkeypatch.setattr(live, "_command_line", lambda pid: "python -m http.server")
    with pytest.raises(pytest.skip.Exception):
        live._local_pid(node)


def test_listening_pids_finds_the_process_holding_the_listener():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        assert os.getpid() not in live._listening_pids(port)  # not listening yet
        listener.listen()
        assert os.getpid() in live._listening_pids(port)
        with socket.create_connection(("127.0.0.1", port)) as client:
            accepted, _ = listener.accept()
            with accepted:
                listener.close()
                # Only an established connection on that port is left: that
                # process is no listener of it.
                assert os.getpid() not in live._listening_pids(port)
                assert client.fileno() >= 0
