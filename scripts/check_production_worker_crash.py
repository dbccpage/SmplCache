# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Disposable native-test worker. Configuration is read from stdin, never argv."""

from __future__ import annotations

import json
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from smplcache import ReadContext, parse_sql
from smplcache.production import Identity, Publisher, RedisMirror
from smplcache.production_postgres import PostgresSource, PostgresWorker
from smplcache.production_runtime import Binding, RuntimeCatalog


def main() -> None:
    import redis

    if os.environ.get("REQUIRE_PRODUCTION_NATIVE") != "1":
        raise RuntimeError("Only enabled for the disposable native test environment")
    config = json.load(sys.stdin)
    parsed = parse_sql(config["sql"], dialect="postgres")
    if not parsed.is_supported or parsed.shape is None:
        raise RuntimeError("Native test shape was refused")
    contexts = [
        ReadContext(
            {"app.tenant_id": tenant}, source_id="pg", policy_version="native-grants-v1"
        )
        for tenant in (1, 2)
    ]
    catalog = RuntimeCatalog(
        [
            Binding(f"tenant-{tenant}", parsed.shape, context)
            for tenant, context in zip((1, 2), contexts)
        ]
    )
    # Optional, as in the production CLI configuration.
    lag = (
        {"max_slot_lag_bytes": config["max_slot_lag_bytes"]}
        if "max_slot_lag_bytes" in config
        else {}
    )
    source = PostgresSource(config["dsn"], config["slot"], catalog.relations, **lag)
    identity = Identity(**config["identity"])
    authority = source.authority(config["namespace"])
    lease = authority.acquire(identity, "crash-worker", ttl_ms=5000)
    mirror = RedisMirror(
        redis.Redis.from_url(config["redis_url"], socket_timeout=3), config["namespace"]
    )

    def crash(point: str) -> None:
        if point == config["point"]:
            os._exit(72)

    publisher = Publisher(authority, identity, lease, mirror, fault=crash)
    worker = PostgresWorker(source, catalog, publisher)
    for _ in range(10):
        worker.poll()
    raise RuntimeError("Requested crash boundary was never reached")


if __name__ == "__main__":
    main()
