# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Relational cold snapshots preserve exact source type admission."""

import pytest
from smplcache import (
    ColdRebuildSubstrate,
    JoinCacheManager,
    SetCache,
    RegisteredShapesRegistry,
    parse_join_sql,
    parse_set_sql,
)


def runtime(kind, where=""):
    if kind == "set":
        parsed = parse_set_sql(
            f"SELECT k FROM orders{where} EXCEPT SELECT k FROM witnesses"
        )
        cls = SetCache.from_tables
    else:
        tail = " AND " + where.removeprefix(" WHERE ") if where else ""
        parsed = parse_join_sql(
            "SELECT COUNT(*) FROM orders o WHERE o.k IN (SELECT w.k FROM witnesses w)"
            + tail
        )
        cls = JoinCacheManager
    assert parsed.is_supported and parsed.shape is not None
    tables = {
        "orders": [{"id": 1, "k": 2, "active": True}],
        "witnesses": [{"id": 2, "k": 2}],
    }
    return parsed.shape, cls(parsed.shape, tables), tables


def rebuild(kind, shape, cache, substrate):
    if kind == "set":
        RegisteredShapesRegistry()._rebuild_from_substrate(shape, cache, substrate)
    else:
        substrate.rebuild_join_manager(cache)


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
@pytest.mark.parametrize("kind", ["set", "membership"])
def test_relational_cold_refuses_float_source_evidence(backend, kind):
    shape, cache, tables = runtime(kind)
    tables["orders"][0]["k"] = 1.5
    direct = SetCache.from_tables if kind == "set" else JoinCacheManager
    with pytest.raises((TypeError, ValueError)):
        direct(shape, tables)
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        for rel, rows in tables.items():
            substrate.create_and_seed_table(rel, rows)
        with pytest.raises((TypeError, ValueError)):
            rebuild(kind, shape, cache, substrate)
        if kind == "set":
            assert cache.is_invalidated and not cache.values
        else:
            assert cache.aux_state.is_invalidated and not cache.cache.values
    finally:
        substrate.close()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
@pytest.mark.parametrize("kind", ["set", "membership"])
def test_relational_cold_retains_boolean_predicates(backend, kind):
    shape, cache, tables = runtime(kind, " WHERE active IN (TRUE)")
    original = dict(cache.values if kind == "set" else cache.cache.values)
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        for rel, rows in tables.items():
            substrate.create_and_seed_table(rel, rows)
        rebuild(kind, shape, cache, substrate)
        assert (cache.values if kind == "set" else cache.cache.values) == original
    finally:
        substrate.close()
