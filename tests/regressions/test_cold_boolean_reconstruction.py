# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Cold row folds retain the source boolean type required by typed predicates."""

from decimal import Decimal

import pytest

from smplcache import AggregateCache, ColdRebuildSubstrate, parse_sql


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT SUM(amount) FROM orders WHERE x IN (TRUE)",
        "SELECT SUM(CASE WHEN x=TRUE THEN amount ELSE 0 END) FROM orders",
    ],
)
def test_cold_reconstruction_preserves_boolean_predicate_evidence(backend, sql):
    result = parse_sql(sql)
    assert result.is_supported and result.shape is not None
    rows = [{"id": 1, "x": True, "amount": 7}]
    expected = {(): Decimal(7)}
    assert AggregateCache.from_rows(result.shape, rows).values == expected
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table("orders", rows)
        assert substrate.rebuild_aggregate_cache(result.shape).values == expected
    finally:
        substrate.close()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
@pytest.mark.parametrize("values", [[1], [True, 1]])
def test_boolean_reconstruction_does_not_coerce_integer_evidence(backend, values):
    shape = parse_sql("SELECT SUM(amount) FROM orders WHERE x IN (TRUE)").shape
    assert shape is not None
    rows = [{"id": i, "x": value, "amount": 7} for i, value in enumerate(values)]
    with pytest.raises(TypeError, match="Incompatible predicate types"):
        AggregateCache.from_rows(shape, rows)
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table("orders", rows)
        with pytest.raises(TypeError, match="Incompatible predicate types"):
            substrate.rebuild_aggregate_cache(shape)
    finally:
        substrate.close()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_irrelevant_mixed_types_do_not_change_boolean_reconstruction(backend):
    shape = parse_sql("SELECT SUM(amount) FROM orders WHERE x IN (TRUE)").shape
    assert shape is not None
    rows = [
        {"id": 1, "x": True, "amount": 7, "unused": True},
        {"id": 2, "x": True, "amount": 8, "unused": 1},
    ]
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table("orders", rows)
        assert substrate.rebuild_aggregate_cache(shape).values == {(): Decimal(15)}
    finally:
        substrate.close()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
@pytest.mark.parametrize(
    "condition,values", [("x=1", ["1"]), ("x IN (TRUE)", [True, 1])]
)
def test_extremum_preflight_failure_invalidates_existing_values(
    backend, condition, values
):
    from smplcache.normal_forms import SortedMultisetExtremumCache

    shape = parse_sql(
        "SELECT MIN(amount) FROM orders WHERE " + condition, allow_extremum=True
    ).shape
    assert shape is not None
    previous = True if "TRUE" in condition else 1
    cache = SortedMultisetExtremumCache.from_rows(
        shape, [{"id": 9, "x": previous, "amount": 99}]
    )
    assert cache.values
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table(
            "orders",
            [{"id": i, "x": value, "amount": 7} for i, value in enumerate(values)],
        )
        with pytest.raises(TypeError, match="Incompatible predicate types"):
            substrate.rebuild_extremum_cache(cache)
        assert cache.is_invalidated and not cache.values and not cache._windows
    finally:
        substrate.close()
