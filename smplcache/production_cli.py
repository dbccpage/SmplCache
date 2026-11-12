# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Run the PostgreSQL/Redis worker; credentials come from named environment vars."""

from __future__ import annotations

import argparse
from dataclasses import asdict
import json
import os
from pathlib import Path
import signal
import threading
import uuid
from typing import Any

from smplcache.context import ReadContext
from smplcache.extractor import parse_sql
from smplcache.production import (
    Identity,
    Limits,
    ProductionError,
    Publisher,
    RedisMirror,
    _unique,
    binary_fingerprint,
    require,
)
from smplcache.production_postgres import (
    DEFAULT_MAX_SLOT_LAG_BYTES,
    PostgresSource,
    PostgresWorker,
)
from smplcache.production_runtime import Binding, RuntimeCatalog

OPTIONAL_FIELDS = frozenset({"max_coalesce", "max_slot_lag_bytes"})
DEFAULT_MAX_COALESCE = 64


def configuration(path: Path) -> dict[str, Any]:
    require(path.stat().st_size <= 65536, "configuration_too_large")
    config = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique)
    required = {
        "namespace",
        "source_id",
        "slot",
        "policy_version",
        "postgres_dsn_env",
        "redis_url_env",
        "redis_cluster",
        "bindings",
        "limits",
    }
    require(
        type(config) is dict and required <= set(config) <= required | OPTIONAL_FIELDS,
        "invalid_configuration_fields",
    )
    # 1 is strict per-transaction publication: one generation, signed head
    # and slot acknowledgement per committed transaction. Larger values
    # coalesce up to that many already-committed transactions per poll.
    coalesce = config.get("max_coalesce", DEFAULT_MAX_COALESCE)
    require(
        type(coalesce) is int and 1 <= coalesce <= 1024,
        "invalid_configuration_max_coalesce",
    )
    # WAL the worker may leave unconfirmed before reads are refused
    # (``source_slot_lag_exceeded``).
    slot_lag = config.get("max_slot_lag_bytes", DEFAULT_MAX_SLOT_LAG_BYTES)
    require(
        type(slot_lag) is int and slot_lag > 0,
        "invalid_configuration_max_slot_lag_bytes",
    )
    for name in (
        "namespace",
        "source_id",
        "slot",
        "policy_version",
        "postgres_dsn_env",
        "redis_url_env",
    ):
        require(
            type(config[name]) is str and bool(config[name]),
            "invalid_configuration_identity",
        )
    require(
        type(config["redis_cluster"]) is bool
        and type(config["bindings"]) is list
        and type(config["limits"]) is dict,
        "invalid_configuration_types",
    )
    require(
        set(config["limits"]) <= set(asdict(Limits())), "unknown_configuration_limit"
    )
    return config


def prepare(
    config: dict[str, Any],
) -> tuple[PostgresSource, RuntimeCatalog, Identity, Any, RedisMirror]:
    import redis

    limits = Limits(**config["limits"])
    bindings = []
    for spec in config["bindings"]:
        require(
            type(spec) is dict and set(spec) == {"key", "sql", "context"},
            "invalid_binding_configuration",
        )
        parsed = parse_sql(spec["sql"], dialect="postgres")
        require(
            parsed.is_supported and parsed.shape is not None,
            "configured_sql_not_admitted",
        )
        if parsed.shape is None:
            raise ProductionError("configured_sql_not_admitted")
        bindings.append(
            Binding(
                spec["key"],
                parsed.shape,
                ReadContext(
                    spec["context"],
                    source_id=config["source_id"],
                    policy_version=config["policy_version"],
                ),
            )
        )
    catalog = RuntimeCatalog(bindings)
    dsn = os.environ[config["postgres_dsn_env"]]
    # This process is the single worker: reuse one source session and one
    # control session instead of reconnecting for every call.
    source = PostgresSource(
        dsn,
        config["slot"],
        catalog.relations,
        limits=limits,
        persistent=True,
        max_slot_lag_bytes=config.get("max_slot_lag_bytes", DEFAULT_MAX_SLOT_LAG_BYTES),
    )
    incarnation, schema = source.inspect()
    identity = Identity(
        config["source_id"],
        incarnation,
        config["slot"],
        catalog.fingerprint,
        schema,
        config["policy_version"],
        binary_fingerprint(),
    )
    authority = source.authority(config["namespace"], persistent=True)
    url = os.environ[config["redis_url_env"]]
    client = (
        redis.RedisCluster.from_url(url, socket_timeout=5)
        if config["redis_cluster"]
        else redis.Redis.from_url(url, socket_timeout=5)
    )
    mirror = RedisMirror(client, config["namespace"], limits=limits)
    return source, catalog, identity, authority, mirror


def _visibility(visible: bool | None) -> bool | str:
    return "unknown" if visible is None else visible


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("bootstrap", "run", "incident", "check"))
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args(argv)
    mirror = None
    lease = None
    authority = None
    source: PostgresSource | None = None
    try:
        config = configuration(args.config)
        source, catalog, identity, authority, mirror = prepare(config)
        if args.command == "check":
            print(
                json.dumps(
                    {
                        "identity": asdict(identity),
                        "limits": asdict(authority.limits),
                        "max_coalesce": config.get(
                            "max_coalesce", DEFAULT_MAX_COALESCE
                        ),
                        "max_slot_lag_bytes": config.get(
                            "max_slot_lag_bytes", DEFAULT_MAX_SLOT_LAG_BYTES
                        ),
                        # Namespaces an older-release worker holds now; a
                        # worker of this release refuses to take a lease
                        # (control_origin_cutover_incomplete) until none is.
                        "control_origin_cutover_blockers": (
                            authority.cutover_blockers()
                        ),
                        # Readers whose role cannot see it refuse strict reads
                        # while the worker peeks (pg_read_all_stats fixes it).
                        "owner_backend_visible": _visibility(
                            source.backend_start_visible()
                        ),
                    }
                )
            )
            return 0
        if args.command == "incident":
            print(json.dumps(authority.incident()))
            return 0
        lease = authority.acquire(identity, "worker-" + uuid.uuid4().hex)
        worker = PostgresWorker(
            source,
            catalog,
            Publisher(authority, identity, lease, mirror),
            max_coalesce=config.get("max_coalesce", DEFAULT_MAX_COALESCE),
        )
        if args.command == "bootstrap":
            print(json.dumps(worker.bootstrap()))
        else:
            stop = threading.Event()
            for signum in (signal.SIGINT, signal.SIGTERM):
                signal.signal(signum, lambda *_: stop.set())
            worker.recover()
            worker.run(stop.is_set)
        return 0
    except Exception as exc:
        reason = str(exc) if isinstance(exc, ProductionError) else type(exc).__name__
        print(json.dumps({"status": "origin_required", "reason": reason}))
        return 1
    finally:
        if lease is not None and authority is not None:
            try:
                authority.release(lease)
            except Exception:
                pass  # An expired/replaced fence cannot release another owner.
        if mirror is not None:
            mirror.client.close()
        if authority is not None:
            authority.close()
        if source is not None:
            source.close()


if __name__ == "__main__":
    raise SystemExit(main())
