# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""
Unified PostgreSQL (`wal2json` v1/v2, `pgoutput`) and Debezium WAL stream
processor and decoder facade for SmplCache.
"""

from __future__ import annotations

from smplcache.debezium import (
    DEBEZIUM_UNAVAILABLE_VALUE,
    WAL2JSON_UNAVAILABLE_VALUE,
    CacheTarget,
    InvalidateCallback,
    PostgresLogicalStreamDecoder,
    PostgresWALMessage,
    WalParsedRecord,
    WalStreamProcessor,
    adapt_wal_payload,
    is_lsn_at_or_below_watermark,
    parse_postgres_lsn,
    parse_wal_record,
)

__all__ = [
    "DEBEZIUM_UNAVAILABLE_VALUE",
    "WAL2JSON_UNAVAILABLE_VALUE",
    "CacheTarget",
    "InvalidateCallback",
    "PostgresLogicalStreamDecoder",
    "PostgresWALMessage",
    "WalParsedRecord",
    "WalStreamProcessor",
    "adapt_wal_payload",
    "is_lsn_at_or_below_watermark",
    "parse_postgres_lsn",
    "parse_wal_record",
]
