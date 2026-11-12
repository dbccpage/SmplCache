# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Writes behind the adapter are detected on every cold path, or refused.

- RD-9.1: the cold MIN/MAX rebuild audits unobserved writes like SUM does, so
  a direct-SQL REAL in a Decimal-seeded column is never certified as Decimal.
- RD-9.2: SQLite INTEGER affinity rewrites ``1.0`` and ``'20'`` to ``1`` and
  ``20``. The original source type is unrecoverable, so after an unobserved
  write the integer columns are refused for SUM and group keys.
- RD-9.3: DuckDB silently casts a DOUBLE into DECIMAL(38,10). DuckDB has no
  change counter or triggers: the content fingerprint (row count, hash sum
  and hash xor, with the DDL) detects a write that changes what is stored,
  including an in-place UPDATE; one whose stored result is identical is not
  detected (pinned in test_write_provenance.py).
"""

from decimal import Decimal

import pytest

from smplcache import (
    FloatNotExact,
    QueryShape,
    SortedMultisetExtremumCache,
    SourceTypeRefused,
)
from smplcache.substrate import HAS_DUCKDB, ColdRebuildSubstrate

SUM_BY_REGION = QueryShape(
    relation="amounts",
    agg_fn="sum",
    agg_col="amount",
    group_cols=("region",),
)


@pytest.mark.parametrize("fn", ["min", "max"])
def test_unobserved_real_in_decimal_extremum_is_refused(fn):
    shape = QueryShape(relation="amounts", agg_fn=fn, agg_col="amount")
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.5")}])
    sub.conn.execute("INSERT INTO amounts VALUES (2, 0.1)")
    sub.conn.commit()
    cache = SortedMultisetExtremumCache(shape)
    with pytest.raises(FloatNotExact):
        sub.rebuild_extremum_cache(cache)
    assert cache.values == {} and cache.is_invalidated


def test_unobserved_coercion_into_integer_columns_is_refused():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "amounts",
        [{"id": 1, "region": 1, "amount": 10}],
        columns=("id", "region", "amount"),
    )
    assert sub.query_group_state(SUM_BY_REGION) == {1: (Decimal(10), 1, 1)}
    sub.conn.execute("INSERT INTO amounts VALUES (2, 1.0, '20')")
    sub.conn.commit()
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(SUM_BY_REGION)
    assert caught.value.reason == "unobserved_write_unverified_source"
    # Sticky: an observed write does not restore what the source types lost.
    with pytest.raises(SourceTypeRefused):
        sub.query_group_state(SUM_BY_REGION)


def test_unobserved_integer_extremum_is_refused():
    shape = QueryShape(relation="amounts", agg_fn="max", agg_col="amount")
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    sub.conn.execute("INSERT INTO amounts VALUES (2, '20')")
    sub.conn.commit()
    with pytest.raises(SourceTypeRefused):
        sub.rebuild_extremum_cache(SortedMultisetExtremumCache(shape))


def test_reseeding_clears_the_unverified_taint():
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    sub.conn.execute("INSERT INTO amounts VALUES (2, '20')")
    sub.conn.commit()
    shape = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
    with pytest.raises(SourceTypeRefused):
        sub.query_group_state(shape)
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    assert sub.query_group_state(shape) == {(): (Decimal(10), 1, 1)}


@pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")
def test_duckdb_direct_double_insert_is_refused():
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.1")}])
    shape = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
    assert sub.query_group_state(shape) == {(): (Decimal("0.1"), 1, 1)}
    sub.conn.execute("INSERT INTO amounts VALUES (2, 0.1::DOUBLE)")
    with pytest.raises(FloatNotExact):
        sub.query_group_state(shape)


@pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")
def test_duckdb_adapter_writes_stay_exact():
    from smplcache import WriteEvent

    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": Decimal("0.1")}])
    sub.apply_write_event(
        WriteEvent("amounts", new={"id": 2, "amount": Decimal("0.2")}), pk_col="id"
    )
    shape = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
    assert sub.query_group_state(shape) == {(): (Decimal("0.3"), 2, 2)}
