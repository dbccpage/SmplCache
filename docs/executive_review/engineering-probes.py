"""Read-only bounded review probes for source commit 2b8e97a; not production tests."""

import contextlib
import io
import json
from argparse import Namespace
from decimal import Decimal
from unittest.mock import patch

from smplcache import JoinAuxState, parse_join_sql, parse_sql
from smplcache.cli import run_stream
from smplcache.store_adapter import RedisStoreAdapter, _serialize_cache_values

samples = {
    "left_join": "SELECT c.region,SUM(o.amount) FROM orders o LEFT JOIN customers c ON o.customer_id=c.id GROUP BY c.region",
    "count_distinct": "SELECT COUNT(DISTINCT customer_id) FROM orders",
    "having": "SELECT customer_id,SUM(amount) FROM orders GROUP BY customer_id HAVING SUM(amount)>1",
    "or": "SELECT SUM(amount) FROM orders WHERE status='paid' OR status='pending'",
    "date_trunc": "SELECT DATE_TRUNC('day',created_at),SUM(amount) FROM orders GROUP BY DATE_TRUNC('day',created_at)",
    "chain": "SELECT r.name,SUM(o.amount) FROM orders o JOIN customers c ON o.customer_id=c.id JOIN regions r ON c.region_id=r.id GROUP BY r.name",
    "count_star": "SELECT COUNT(*) FROM orders",
    "min_default": "SELECT MIN(amount) FROM orders",
}
admission = {}
for label, sql in samples.items():
    result = parse_join_sql(sql) if label in ("left_join", "chain") else parse_sql(sql)
    admission[label] = {"supported": result.is_supported, "reason": result.reason}

decimal_value = Decimal("0.12345678901234567890123456789")
store = RedisStoreAdapter()
store.set("probe", {1: 10, "1": 20})
shape = parse_join_sql(
    "SELECT c.region,SUM(o.amount) FROM orders o JOIN customers c ON o.customer_id=c.id GROUP BY c.region"
).shape
aux = JoinAuxState.from_tables(
    shape,
    {
        "orders": [{"id": i, "customer_id": i, "amount": 1} for i in range(20)],
        "customers": [{"id": i, "region": "us"} for i in range(20)],
    },
    max_total_rows=0,
    max_tombstones=1,
)
rows = {"orders": [{"id": 1, "amount": 100}]}
records = [
    {
        "op": "u",
        "before": {"id": 1, "amount": 100},
        "after": {"id": 1, "amount": 150},
        "source": {"table": "orders", "lsn": "0/10"},
        "old_image_complete": True,
        "new_image_complete": True,
        "changed_cols_complete": True,
    },
    {
        "op": "u",
        "before": {"id": 1},
        "after": {"id": 1, "amount": 200},
        "source": {"table": "orders", "lsn": "0/20"},
    },
]
args = Namespace(
    stream_file="review-probe",
    sql="SELECT SUM(amount) FROM orders",
    complete_relations="orders",
    strict_transactions=False,
    format="json",
    benchmark=False,
)
stream_output = io.StringIO()
with (
    patch(
        "smplcache.cli._load_wal_records_from_path", return_value=(records, rows, None)
    ),
    contextlib.redirect_stdout(stream_output),
):
    run_stream(args)

print(
    json.dumps(
        {
            "source_commit": "2b8e97ae48a277488c37d71cac59d198bed0e5a0",
            "scope": "local in-process probes, mock Redis, no production requests",
            "admission": admission,
            "decimal_input": str(decimal_value),
            "decimal_serialized": _serialize_cache_values({"g": decimal_value})["g"],
            "redis_typed_key_roundtrip": store.get("probe"),
            "bounded_aux": {
                "rows": aux.total_rows(),
                "pk_tombstones": aux.total_tombstones(),
                "overflowed": aux.tombstone_overflowed,
                "fk_tombstones": sum(len(v) for v in aux.evicted_fk_buckets.values()),
            },
            "cli_stream": json.loads(stream_output.getvalue()),
        },
        indent=2,
    )
)
