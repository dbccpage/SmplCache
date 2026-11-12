# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""The destructive live cluster tests refuse before they touch a cluster.

No cluster is needed: a fake cluster client records every command, and
``os.kill`` is patched, so each refusal is shown to come before any CLUSTER
SETSLOT, MIGRATE, FAILOVER, write or signal. The fake answers CLUSTER NODES
with every member, including ones the client has not cached.
"""

import os
import signal
import socket
from types import SimpleNamespace

import pytest

from tests import production_cluster_native as live
from tests import redis_cluster_admission as admission

DESTRUCTIVE = {"SETSLOT", "MIGRATE", "SET", "DEL", "FLUSHALL", "FAILOVER"}
OWN = live._prefixes("smplhead:{x}:head")


def member(port, host="127.0.0.1", hostname="", flags=None, master=None):
    """One cluster member; 7000-7002 are primaries, the rest their replicas."""
    primary = port < 7003
    return SimpleNamespace(
        id=f"id-{port}",
        host=host,
        port=port,
        hostname=hostname,
        flags=flags or ("master" if primary else "slave"),
        master="-" if primary else (master or f"id-{port - 3}"),
    )


def line(m, myself=False):
    address = f"{m.host}:{m.port}@{m.port + 10000}" if m.host else ":0@0"
    if m.hostname:
        address += "," + m.hostname
    flags = ("myself," if myself else "") + m.flags
    slots = " 0-5460" if "master" in m.flags else ""
    return f"{m.id} {address} {flags} {m.master} 0 0 1 connected{slots}"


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
        if self.port in self.world.unreachable:
            raise ConnectionError("timed out")
        if args == ("CLUSTER", "NODES"):
            members = self.world.views.get(self.port, self.world.members)
            return "\n".join(line(m, m.port == self.port) for m in members) + "\n"
        if args == ("CLUSTER", "SLOTS"):
            # Every member listed: the replica wait is satisfied at once.
            return [
                [0, 0, [m.host, m.port, m.id]]
                + [
                    [r.host, r.port, r.id]
                    for r in self.world.members
                    if r.master == m.id
                ]
                for m in self.world.members
                if "master" in m.flags
            ]
        if args[:2] == ("CLUSTER", "GETKEYSINSLOT"):
            return self.world.slot_keys.pop(0) if self.world.slot_keys else []
        if args[:2] == ("CLUSTER", "COUNTKEYSINSLOT"):
            return 0
        return "OK"


class FakeCluster:
    """A ``RedisCluster`` stand-in whose cache is ``world.cached``."""

    def __init__(self, world):
        self.world = world
        self.nodes_manager = SimpleNamespace(initialize=self._refresh)

    def _refresh(self):
        self.world.commands.append(("client", "CLUSTER", "SLOTS"))
        if self.world.after_refresh is not None:
            self.world.members, self.world.cached = self.world.after_refresh
            self.world.after_refresh = None

    def get_nodes(self):
        return [SimpleNamespace(host=m.host, port=m.port) for m in self.world.cached]

    def get_primaries(self):
        return [n for n, m in zip(self.get_nodes(), self.world.cached) if m.port < 7003]

    def get_node_from_key(self, key):
        return self.get_nodes()[0]

    def cluster_keyslot(self, key):
        return 1

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def __getattr__(self, name):
        # Every other client command (set, mget, delete, ...) is recorded.
        def command(*args, **kwargs):
            self.world.commands.append(("client", name.upper(), *args))

        return command


@pytest.fixture
def world(monkeypatch):
    """A loopback six-node cluster with no keys, admitted by default."""
    import redis

    members = [member(7000 + i) for i in range(6)]
    state = SimpleNamespace(
        commands=[],
        kills=[],
        clients=0,
        keys={},
        members=members,
        cached=list(members),
        views={},
        unreachable=set(),
        slot_keys=[],
        after_refresh=None,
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


NODE = SimpleNamespace(host="127.0.0.1", port=7000)
PEER = SimpleNamespace(host="127.0.0.1", port=7001)


def every_destructive_step(world):
    """The fixture's entry, a slot move and a freeze, each expected to refuse."""
    yield lambda: live._admitted_cluster()
    yield lambda: live._move_slot(FakeCluster(world), 1, NODE, PEER, OWN)
    yield lambda: live._Frozen(FakeCluster(world), [NODE]).__enter__()


def assert_untouched(world):
    assert destructive(world) == [] and world.kills == []


def assert_every_step_refused(world, match):
    for step in every_destructive_step(world):
        with refused(match):
            step()
    assert_untouched(world)


def test_an_admitted_disposable_cluster_is_opened(world):
    """The control: with every condition met, nothing is refused."""
    live._admitted_cluster()
    assert world.clients == 1 and destructive(world) == []
    live._OWN_PREFIXES.add("smplhead:{mine}:")
    world.keys[7000] = ["smplhead:{mine}:head"]
    live._admit(FakeCluster(world))
    # Announced hostnames that are loopback are admitted.
    world.members = [member(m.port, hostname="localhost") for m in world.members]
    live._admit(FakeCluster(world))


def test_the_url_alone_is_refused_before_the_cluster_is_touched(world, monkeypatch):
    monkeypatch.delenv(live.ADMISSION)
    for step in every_destructive_step(world):
        with refused("SMPL_TEST_REDIS_CLUSTER_DISPOSABLE=1"):
            step()
    # Not even a client was made for the fixture.
    assert world.clients == 0 and world.commands == [] and world.kills == []


@pytest.mark.parametrize("value", ["0", "yes", "true", "", " 1", "1 "])
def test_only_the_exact_admission_value_admits(world, monkeypatch, value):
    monkeypatch.setenv(live.ADMISSION, value)
    with refused(live.ADMISSION):
        live._open_cluster()
    assert world.clients == 0


def test_a_foreign_key_is_refused_before_anything_is_written(world):
    world.keys[7001] = ["user:42"]
    assert_every_step_refused(world, "holds keys of others, e.g. 'user:42'")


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


def test_keys_on_a_primary_the_client_has_not_cached_are_checked(world):
    world.cached = world.members[:2] + world.members[3:]  # 7002 missing
    world.keys[7002] = ["user:42"]
    with refused("127.0.0.1:7002 holds keys of others"):
        live._open_cluster()


@pytest.mark.parametrize("host", ["10.0.0.5", "redis.example.com", "192.168.1.9"])
def test_a_cached_node_off_loopback_is_refused(world, host):
    world.members[4] = member(7004, host=host)
    world.cached = list(world.members)
    assert_every_step_refused(world, f"node {host}:7004 is not on a loopback address")


@pytest.mark.parametrize("flags", ["slave", "slave,fail", "slave,fail?", "handshake"])
def test_an_uncached_member_off_loopback_is_refused(world, flags):
    """Not yet linked or failed: absent from CLUSTER SLOTS, present in NODES."""
    world.members[5] = member(7005, host="10.0.0.9", flags=flags)
    world.cached = world.members[:5]
    assert_every_step_refused(world, "member id-7005 .10.0.0.9:7005. is not on a")


@pytest.mark.parametrize("hostname", ["vm", "redis.example.com", "10.0.0.9"])
def test_a_member_announcing_a_hostname_off_loopback_is_refused(world, hostname):
    world.members[5] = member(7005, hostname=hostname, flags="slave,fail")
    world.cached = world.members[:5]
    assert_every_step_refused(world, f"announces hostname '{hostname}'")


def test_a_member_without_an_address_is_refused(world):
    world.members[5] = member(7005, host="", flags="slave,noaddr")
    assert_every_step_refused(world, "member id-7005 .:0. has no address")


def test_an_unreadable_membership_line_is_refused(world, monkeypatch):
    class Node(FakeNode):
        def execute_command(self, *args):
            if args == ("CLUSTER", "NODES"):
                self._record(*args)
                return "id-7000 127.0.0.1:7000@17000 myself,master\n"
            return super().execute_command(*args)

    monkeypatch.setattr(live, "_node", lambda h, p: Node(world, h, p))
    with refused("cannot read the membership from 127.0.0.1:7000"):
        live._open_cluster()
    assert_untouched(world)


def test_nodes_that_disagree_about_the_membership_are_refused(world):
    world.views[7001] = world.members[:5]
    assert_every_step_refused(world, "the nodes disagree about the membership")


def test_a_node_that_does_not_answer_is_refused(world):
    world.unreachable.add(7004)
    with refused("cannot read the membership from 127.0.0.1:7004"):
        live._open_cluster()
    assert_untouched(world)


def test_a_replica_linking_after_the_first_admission_is_refused_before_writes(world):
    """The fixture admits again once the replica wait refreshed the topology."""
    grown = world.members[:5] + [member(7005, host="10.0.0.9")]
    world.members, world.cached = world.members[:5], world.members[:5]
    world.after_refresh = (grown, grown)
    with refused("10.0.0.9:7005 is not on a loopback address"):
        live._admitted_cluster()
    assert ("client", "CLUSTER", "SLOTS") in world.commands  # it did refresh
    assert_untouched(world)


def test_a_url_off_loopback_is_refused_before_connecting(world, monkeypatch):
    monkeypatch.setattr(live, "URL", "redis://10.0.0.5:7000")
    with refused("not a loopback address"):
        live._open_cluster()
    assert world.clients == 0 and world.commands == []


@pytest.mark.parametrize(
    "host, loopback",
    [("127.0.0.1", True), ("127.8.0.1", True), ("::1", True), ("localhost", True)]
    + [("0.0.0.0", False), ("10.0.0.5", False), ("localhost.evil", False)]
    + [("vm", False), ("", False)],
)
def test_loopback_addresses(host, loopback):
    assert admission.is_loopback(host) is loopback


@pytest.mark.parametrize(
    "text, expected",
    [
        (
            "a 127.0.0.1:7000@17000 myself,master - 0 0 1 connected 0-5460",
            ("a", "127.0.0.1", 7000, "", {"myself", "master"}),
        ),
        (
            "b 127.0.0.1:7001@17001,vm slave a 0 0 1 connected",
            ("b", "127.0.0.1", 7001, "vm", {"slave"}),
        ),
        (
            "c ::1:7002@17002,,shard-id=9 master,fail - 0 0 1 connected",
            ("c", "::1", 7002, "", {"master", "fail"}),
        ),
        (
            "d 127.0.0.1:7003@17003,,hostname=h.example slave a 0 0 1 connected",
            ("d", "127.0.0.1", 7003, "h.example", {"slave"}),
        ),
        (
            "e :0@0 slave,noaddr a 0 0 1 disconnected",
            ("e", "", 0, "", {"slave", "noaddr"}),
        ),
    ],
)
def test_membership_lines_are_read_whole(text, expected):
    m = admission.parse_member(text)
    assert (m.node_id, m.host, m.port, m.hostname, set(m.flags)) == expected


@pytest.mark.parametrize(
    "text",
    [
        "a 127.0.0.1:7000@17000 master",
        "a 127.0.0.1@17000 master - 0 0 1 connected",
        "a 127.0.0.1:x@17000 master - 0 0 1 connected",
        "a 127.0.0.1:7000@17000,h,junk master - 0 0 1 connected",
    ],
)
def test_unreadable_membership_lines_raise(text):
    with pytest.raises(ValueError):
        admission.parse_member(text)


def test_a_slot_move_never_moves_a_key_outside_the_test_namespace(world):
    world.slot_keys = [["smplhead:{x}:head", "user:42"]]
    with pytest.raises(AssertionError, match="user:42"):
        live._move_slot(FakeCluster(world), 1, NODE, PEER, OWN)
    assert not any("MIGRATE" in command for command in world.commands)


def test_a_late_foreign_key_leaves_the_slot_stable_and_says_so(world):
    """A key planted after admission, before the restore: never MIGRATEd,
    and IMPORTING/MIGRATING is cleared on both nodes."""
    world.slot_keys = [["smplhead:{x}:head", "user:{x}"]]
    with refused(r"slot 1 was not given back to 127.0.0.1:7000 .*STABLE"):
        live._restore_slot(FakeCluster(world), 1, NODE, PEER, OWN)
    assert not any("MIGRATE" in command for command in world.commands)
    stable = [
        c[0] for c in world.commands if c[1:] == ("CLUSTER", "SETSLOT", 1, "STABLE")
    ]
    assert sorted(stable) == ["127.0.0.1:7000", "127.0.0.1:7001"]


def test_a_refused_restore_leaves_the_slot_stable(world):
    world.keys[7002] = ["user:42"]
    with refused("holds keys of others.*STABLE, 0 keys in the slot"):
        live._restore_slot(FakeCluster(world), 1, NODE, PEER, OWN)
    assert [c for c in destructive(world) if "STABLE" not in c] == []


def test_the_migration_test_admits_again_before_its_first_setslot(world):
    """A foreign key that appears after the body's first admission (here,
    during its first read) stops the test before any SETSLOT or MIGRATE."""
    cluster = FakeCluster(world)

    def read():
        world.keys[7001] = ["user:42"]
        return SimpleNamespace(hit=True)

    stack = (cluster, read, "smplhead:{x}:head", "smplhead:{x}:out:a")
    with refused("holds keys of others"):
        live.test_bounded_reads_survive_live_slot_migration(stack)
    assert_untouched(world)


def test_the_namespace_owns_its_generation_copy_and_its_head_records():
    """SignedMirror writes both under one hash tag (one slot)."""
    assert OWN == ("smplgen:{x}:", "smplhead:{x}:")


def test_a_slot_move_moves_every_key_of_the_test_namespace(world):
    keys = ["smplgen:{x}:current", "smplhead:{x}:head", "smplhead:{x}:out:1"]
    world.slot_keys = [keys]
    live._move_slot(FakeCluster(world), 1, NODE, PEER, OWN)
    migrate = [c for c in world.commands if "MIGRATE" in c]
    assert migrate == [
        ("127.0.0.1:7000", "MIGRATE", "127.0.0.1", 7001, "", 0, 5000, "KEYS", *keys)
    ]
    # The new owner is told on every primary, which ends IMPORTING/MIGRATING.
    told = [c[0] for c in world.commands if c[1:5] == ("CLUSTER", "SETSLOT", 1, "NODE")]
    assert set(told) == {"127.0.0.1:7000", "127.0.0.1:7001", "127.0.0.1:7002"}


def test_a_failed_assertion_while_frozen_still_resumes_the_node(world):
    with pytest.raises(AssertionError):
        with live._Frozen(FakeCluster(world), [NODE]):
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
    with pytest.raises(OSError):
        with live._Frozen(FakeCluster(world), [NODE, PEER]):
            pass
    assert (1, signal.SIGCONT) in world.kills and (2, signal.SIGCONT) in world.kills


def test_only_the_redis_server_listening_on_the_port_is_signalled(monkeypatch):
    """The reported pid must be a redis-server holding that port's listener."""
    reported = SimpleNamespace(info=lambda section: {"process_id": 4242})
    monkeypatch.setattr(live, "_node", lambda h, p: reported)
    monkeypatch.setattr(live, "_command_line", lambda pid: "redis-server *:7000")
    monkeypatch.setattr(live, "_listening_pids", lambda port: {4242})
    assert live._local_pid(NODE) == 4242
    # Another process listens there (a container's pid namespace, or not
    # the node at all): never signalled.
    monkeypatch.setattr(live, "_listening_pids", lambda port: {9999})
    with pytest.raises(pytest.skip.Exception):
        live._local_pid(NODE)
    # The listener, but not a redis-server.
    monkeypatch.setattr(live, "_listening_pids", lambda port: {4242})
    monkeypatch.setattr(live, "_command_line", lambda pid: "python -m http.server")
    with pytest.raises(pytest.skip.Exception):
        live._local_pid(NODE)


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


@pytest.mark.parametrize("problem", ["no_admission", "member_off_loopback"])
def test_the_native_failover_test_is_refused_before_it_touches_the_cluster(
    world, monkeypatch, problem
):
    """tests/production_native.py runs CLUSTER FAILOVER on 127.0.0.1:7000."""
    from tests import production_native

    monkeypatch.setenv("REQUIRE_PRODUCTION_NATIVE", "1")
    monkeypatch.setattr(
        production_native, "_cluster_node", lambda h, p: FakeNode(world, h, p)
    )

    def native(**kwargs):
        raise AssertionError("native services were reached")

    monkeypatch.setattr(production_native, "native", native)
    if problem == "no_admission":
        monkeypatch.delenv(live.ADMISSION)
        match = live.ADMISSION
    else:
        world.members[5] = member(7005, host="10.0.0.9", flags="slave,fail")
        match = "10.0.0.9:7005. is not on a loopback address"
    with refused(match):
        production_native.test_production_redis_cluster_failover_and_stale_copy()
    assert_untouched(world)
