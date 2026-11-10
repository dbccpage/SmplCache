# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Exactness/refusal boundaries shared by seeding and cold reconstruction."""

from decimal import Decimal

import pytest

from smplcache import AggregateCache, ColdRebuildSubstrate, parse_sql


def test_sqlite_conditional_literal_rebuild_preserves_exact_decimal():
    result = parse_sql(
        "SELECT SUM(CASE WHEN x=1 THEN 0.10000000000000000001 ELSE 0 END) "
        "FROM orders"
    )
    assert result.is_supported and result.shape is not None
    rows = [{"id": 1, "x": 1}]
    expected = {(): Decimal("0.10000000000000000001")}
    assert AggregateCache.from_rows(result.shape, rows).values == expected
    substrate = ColdRebuildSubstrate(backend="sqlite")
    try:
        substrate.create_and_seed_table("orders", rows, pk_col="id")
        assert substrate.rebuild_aggregate_cache(result.shape).values == expected
    finally:
        substrate.close()


@pytest.mark.parametrize(
    "backend,condition",
    [
        ("sqlite", "x IN (1)"),
        ("duckdb", "x IN (1)"),
        ("sqlite", "x BETWEEN 0 AND 2"),
        ("sqlite", "NOT (x < 0)"),
        ("sqlite", "x IS NULL OR x >= 1"),
    ],
)
def test_cold_rebuild_refuses_implicit_predicate_coercion(backend, condition):
    result = parse_sql("SELECT SUM(amount) FROM orders WHERE " + condition)
    assert result.is_supported and result.shape is not None
    rows = [{"id": 1, "x": "1", "amount": 7}]
    with pytest.raises(TypeError, match="Incompatible predicate types"):
        AggregateCache.from_rows(result.shape, rows)
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table("orders", rows, pk_col="id")
        with pytest.raises(TypeError, match="Incompatible predicate types"):
            substrate.rebuild_aggregate_cache(result.shape)
    finally:
        substrate.close()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_substrate_refuses_decimal_source_rounding_before_seed(backend):
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        with pytest.raises(
            ValueError, match="substrate_decimal_not_exactly_representable"
        ):
            substrate.create_and_seed_table(
                "orders",
                [{"id": 1, "x": Decimal("1.00000000000000000001"), "amount": 7}],
            )
    finally:
        substrate.close()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_cold_predicate_rebuild_keeps_float_evidence_refusal(backend):
    shape = parse_sql("SELECT SUM(amount) FROM orders WHERE x IN (1)").shape
    assert shape is not None
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table("orders", [{"id": 1, "x": 1.0, "amount": 7}])
        with pytest.raises(TypeError, match="Float predicate evidence"):
            substrate.rebuild_aggregate_cache(shape)
    finally:
        substrate.close()


def test_sqlite_group_sum_does_not_round_at_active_decimal_precision():
    shape = parse_sql("SELECT SUM(amount) FROM orders").shape
    assert shape is not None
    rows = [{"id": 1, "amount": Decimal("1e100")}, {"id": 2, "amount": Decimal(1)}]
    substrate = ColdRebuildSubstrate(backend="sqlite")
    try:
        substrate.create_and_seed_table("orders", rows)
        assert (
            substrate.rebuild_aggregate_cache(shape).values
            == AggregateCache.from_rows(shape, rows).values
        )
    finally:
        substrate.close()


def test_negative_case_literal_does_not_round_during_extraction():
    literal = "-0.1234567890123456789012345678901234567"
    result = parse_sql(
        f"SELECT SUM(CASE WHEN x=1 THEN {literal} ELSE 0 END) FROM orders"
    )
    assert result.is_supported and result.shape is not None
    rows = [{"id": 1, "x": 1}]
    assert AggregateCache.from_rows(result.shape, rows).values == {(): Decimal(literal)}


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
@pytest.mark.parametrize("aggregate", ["MIN", "MAX"])
def test_filtered_extremum_rebuild_refuses_mixed_predicate_types(backend, aggregate):
    from smplcache.normal_forms import SortedMultisetExtremumCache

    result = parse_sql(
        f"SELECT {aggregate}(amount) FROM orders WHERE x IN (1)", allow_extremum=True
    )
    assert result.is_supported and result.shape is not None
    substrate = ColdRebuildSubstrate(backend=backend)
    cache = SortedMultisetExtremumCache(result.shape)
    try:
        substrate.create_and_seed_table("orders", [{"id": 1, "x": "1", "amount": 7}])
        with pytest.raises(TypeError, match="Incompatible predicate types"):
            substrate.rebuild_extremum_cache(cache)
        assert cache.is_invalidated and not cache.values
    finally:
        substrate.close()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_predicate_literal_is_not_coerced_to_the_storage_scale(backend):
    shape = parse_sql(
        "SELECT SUM(amount) FROM orders WHERE x IN (0.10000000000000000001)"
    ).shape
    assert shape is not None
    rows = [{"id": 1, "x": Decimal("0.1"), "amount": 7}]
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table("orders", rows)
        assert substrate.rebuild_aggregate_cache(shape).values == {(): None}
    finally:
        substrate.close()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_legacy_sql_fast_path_refuses_mixed_predicate_types(backend):
    shape = parse_sql("SELECT SUM(amount) FROM orders WHERE x=1").shape
    assert shape is not None
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table("orders", [{"id": 1, "x": "1", "amount": 7}])
        with pytest.raises(TypeError, match="Incompatible predicate types"):
            substrate.rebuild_aggregate_cache(shape)
    finally:
        substrate.close()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_legacy_high_precision_literal_uses_exact_fallback(backend):
    shape = parse_sql(
        "SELECT SUM(amount) FROM orders WHERE x=0.10000000000000000001"
    ).shape
    assert shape is not None
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table(
            "orders", [{"id": 1, "x": Decimal("0.1"), "amount": 7}]
        )
        assert substrate.rebuild_aggregate_cache(shape).values == {(): None}
    finally:
        substrate.close()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_known_boolean_predicate_keeps_sql_fast_path(backend):
    shape = parse_sql("SELECT SUM(amount) FROM orders WHERE x=TRUE").shape
    assert shape is not None
    rows = [{"id": 1, "x": True, "amount": 7}]
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table("orders", rows)
        assert (
            substrate.rebuild_aggregate_cache(shape).values
            == AggregateCache.from_rows(shape, rows).values
        )
    finally:
        substrate.close()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_decimal_write_refusal_precedes_source_mutation(backend):
    from smplcache import WriteEvent

    rows = [{"id": 1, "x": 1, "amount": 7}]
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table("orders", rows)
        event = WriteEvent(
            "orders",
            old=rows[0],
            new={"id": 1, "x": Decimal("1.00000000000000000001"), "amount": 9},
            operation="UPDATE",
        )
        with pytest.raises(
            ValueError, match="substrate_decimal_not_exactly_representable"
        ):
            substrate.apply_write_event(event)
        assert substrate.fetch_table_rows("orders") == rows
    finally:
        substrate.close()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_legacy_float_predicate_diagnostic_is_preserved(backend):
    shape = parse_sql("SELECT SUM(amount) FROM orders WHERE x=1").shape
    assert shape is not None
    substrate = ColdRebuildSubstrate(backend=backend)
    try:
        substrate.create_and_seed_table("orders", [{"id": 1, "x": 1.0, "amount": 7}])
        with pytest.raises(TypeError, match="Float predicate evidence"):
            substrate.rebuild_aggregate_cache(shape)
    finally:
        substrate.close()
