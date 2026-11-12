# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Admission for native tests that change a live Redis Cluster's topology.

Shared by ``tests/production_cluster_native.py`` (slot migration, SIGSTOP)
and ``tests/production_native.py`` (CLUSTER FAILOVER). A test may change a
cluster only when ``SMPL_TEST_REDIS_CLUSTER_DISPOSABLE=1`` is set and every
member of the cluster is provably on a loopback address. Every member means
every line of CLUSTER NODES as each node the client knows reports it: linked
or not, ``fail``, ``fail?``, ``handshake`` or ``nofailover``, with both its
address and any announced hostname checked. A member without an address, a
line that cannot be read, a node that does not answer and nodes that disagree
about the membership are all refused (fail closed). A refusal is a test
failure, never a skip, so it can never read as coverage.
"""

from dataclasses import dataclass
import ipaddress
import os

import pytest

ADMISSION = "SMPL_TEST_REDIS_CLUSTER_DISPOSABLE"


@dataclass(frozen=True)
class Member:
    node_id: str
    host: str
    port: int
    hostname: str
    flags: frozenset[str]


def is_loopback(host):
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def refuse(target, reason):
    pytest.fail(f"refusing to modify the Redis Cluster at {target}: {reason}", False)


def require_admission(target):
    """The explicit admission variable; needs no network."""
    if os.environ.get(ADMISSION) != "1":
        refuse(
            target,
            f"set {ADMISSION}=1 only for a dedicated, disposable test cluster "
            "(its data and topology may be discarded)",
        )


def parse_member(line):
    """One CLUSTER NODES line; ``ValueError`` when it cannot be read whole.

    ``<id> <ip:port@cport[,hostname[,aux=value...]]> <flags> <master> ...``
    """
    fields = line.split()
    if len(fields) < 8:
        raise ValueError(line)
    node_id, address, flags = fields[0], fields[1], frozenset(fields[2].split(","))
    endpoint, *extras = address.split(",")
    hostname = ""
    for position, extra in enumerate(extras):
        if "=" in extra:
            key, value = extra.split("=", 1)
            if key == "hostname":
                hostname = value
        elif position == 0:
            hostname = extra
        else:
            raise ValueError(line)
    host, port = endpoint.split("@", 1)[0].rsplit(":", 1)
    return Member(node_id, host, int(port), hostname, flags)


def cluster_members(cluster, connect, target):
    """Every member of the cluster, as every node the client knows reports it."""
    asked = cluster.get_nodes()
    if not asked:
        refuse(target, "the cluster lists no nodes")
    views = {}
    for n in asked:
        if not is_loopback(n.host):
            refuse(target, f"node {n.host}:{n.port} is not on a loopback address")
        try:
            lines = connect(n.host, n.port).execute_command("CLUSTER", "NODES")
            view = {}
            for line in lines.splitlines():
                if line.strip():
                    member = parse_member(line)
                    view[member.node_id] = member
        except Exception as exc:
            refuse(
                target, f"cannot read the membership from {n.host}:{n.port}: {exc!r}"
            )
        views[f"{n.host}:{n.port}"] = view
    names = {name: frozenset(view) for name, view in views.items()}
    if len(set(names.values())) != 1:
        refuse(target, f"the nodes disagree about the membership: {names}")
    members = {}
    for view in views.values():
        members.update(view)
    return list(members.values())


def admit_members(cluster, connect, target):
    """Refuse unless admitted and every member is provably on loopback."""
    require_admission(target)
    members = cluster_members(cluster, connect, target)
    for m in members:
        name = f"{m.node_id} ({m.host}:{m.port})"
        if "noaddr" in m.flags or not m.host:
            refuse(target, f"member {name} has no address")
        if not is_loopback(m.host):
            refuse(target, f"member {name} is not on a loopback address")
        if m.hostname and not is_loopback(m.hostname):
            refuse(target, f"member {name} announces hostname {m.hostname!r}")
    return members
