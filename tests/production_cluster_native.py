# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Live Redis Cluster slot migration against the bounded read path.

Opt in with SMPL_TEST_REDIS_CLUSTER_URL=redis://127.0.0.1:7101 (a 3-master
cluster); skipped cleanly when unset.
"""

from decimal import Decimal
import os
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


def _node(client, host, port):
    import redis

    return redis.Redis(host=host, port=port, decode_responses=True)


def test_bounded_reads_survive_live_slot_migration(tmp_path):
    import redis

    u = urlparse(URL)
    cluster = redis.RedisCluster(host=u.hostname, port=u.port, socket_timeout=3)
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
        policy=HeadPolicy(head_ttl_ms=15_000, attest_ttl_ms=15_000),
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

    assert read().hit
    head_key, rec_key = mirror.keys.head, mirror.keys.output("a")
    slot = cluster.cluster_keyslot(head_key)
    assert slot == cluster.cluster_keyslot(rec_key)
    owner = cluster.get_node_from_key(head_key)
    others = [
        n
        for n in cluster.get_primaries()
        if (n.host, n.port) != (owner.host, owner.port)
    ]
    target = others[0]
    src, dst = _node(cluster, owner.host, owner.port), _node(
        cluster, target.host, target.port
    )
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
        for _ in range(20):
            result = read()
            assert result.hit and result.value == {(): Decimal(7)}, result.reason
        src.execute_command(
            "MIGRATE", target.host, target.port, "", 0, 5000, "KEYS", head_key
        )
        for _ in range(20):
            result = read()
            assert result.hit or result.reason in {"head_miss", "record_miss"}
    finally:
        for n in (dst, src):
            n.execute_command("CLUSTER", "SETSLOT", slot, "NODE", dst_id)
        for n in cluster.get_primaries():
            try:
                _node(cluster, n.host, n.port).execute_command(
                    "CLUSTER", "SETSLOT", slot, "NODE", dst_id
                )
            except redis.exceptions.RedisError:
                pass
    cluster.nodes_manager.initialize()
    assert read().hit
