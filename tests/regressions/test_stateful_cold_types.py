# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Cold stateful snapshots obey the same exact-value boundaries as row seeding."""

from decimal import Decimal
import pytest
from smplcache import AggregateCache, ColdRebuildSubstrate, TopKCache, parse_sql


def shape_for(kind, where=""):
    sql = (
        "SELECT COUNT(DISTINCT amount) FROM orders"
        if kind == "distinct"
        else "SELECT id, amount FROM orders"
    )
    sql += where
    if kind == "topk":
        sql += " ORDER BY amount, id LIMIT 1"
    result = parse_sql(sql, unique_key=("id",), text_profile="ascii_binary")
    assert result.is_supported and result.shape is not None
    return result.shape


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
@pytest.mark.parametrize("kind", ["distinct", "topk"])
def test_cold_stateful_rebuild_refuses_float_evidence(backend, kind):
    shape = shape_for(kind)
    rows = [{"id": 1, "amount": 1.5}]
    cache_type = AggregateCache if kind == "distinct" else TopKCache
    with pytest.raises((TypeError, ValueError)):
        cache_type.from_rows(shape, rows)
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table("orders", rows)
        if kind == "distinct":
            with pytest.raises((TypeError, ValueError)):
                substrate.rebuild_aggregate_cache(shape)
        else:
            cache = TopKCache.from_rows(shape, [{"id": 2, "amount": 7}])
            with pytest.raises((TypeError, ValueError)):
                substrate.rebuild_topk_cache(cache)
            assert cache.is_invalidated and not cache.values
    finally:
        substrate.close()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
@pytest.mark.parametrize("kind", ["distinct", "topk"])
def test_cold_stateful_rebuild_retains_boolean_predicate(backend, kind):
    shape = shape_for(kind, " WHERE active IN (TRUE)")
    rows = [{"id": 1, "amount": 7, "active": True}]
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table("orders", rows)
        if kind == "distinct":
            assert substrate.rebuild_aggregate_cache(shape).values == {(): Decimal(1)}
        else:
            cache = TopKCache(shape)
            assert substrate.rebuild_topk_cache(cache).values == {0: (1, Decimal(7))}
    finally:
        substrate.close()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_topk_type_preflight_failure_clears_existing_result(backend):
    shape = shape_for("topk")
    substrate = ColdRebuildSubstrate(backend=backend)
    cache = TopKCache.from_rows(shape, [{"id": 1, "amount": 7}])
    try:
        substrate.create_and_seed_table(
            "orders", [{"id": 1, "amount": 7}, {"id": 2, "amount": "8"}]
        )
        with pytest.raises((TypeError, ValueError)):
            substrate.rebuild_topk_cache(cache)
        assert cache.is_invalidated and not cache.values
    finally:
        substrate.close()
