# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Integer provenance refusals cover group keys and DuckDB BIGINT columns.

- A COUNT grouped by an integer column is refused after an unobserved write,
  even when no SUM column is involved (``1.0`` became the group key ``1``).
- A cold MIN/MAX grouped by an integer column is refused the same way.
- DuckDB seeds integers as BIGINT; an unobserved ``'20'`` cast into one is
  refused like SQLite's INTEGER affinity.
"""

import pytest

from smplcache import QueryShape, SortedMultisetExtremumCache, SourceTypeRefused
from smplcache.substrate import HAS_DUCKDB, ColdRebuildSubstrate

REASON = "unobserved_write_unverified_source"


def test_unobserved_write_refuses_an_integer_group_key_for_count():
    shape = QueryShape(relation="t", agg_fn="count_star", group_cols=("region",))
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "t", [{"id": 1, "region": 1, "name": "a"}], columns=("id", "region", "name")
    )
    assert sub.query_group_state(shape)[1][2] == 1
    sub.conn.execute("INSERT INTO t VALUES (2, 1.0, 'b')")
    sub.conn.commit()
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(shape)
    assert caught.value.reason == REASON


def test_unobserved_write_refuses_an_integer_group_key_for_cold_extremum():
    shape = QueryShape(
        relation="t", agg_fn="max", agg_col="name", group_cols=("region",)
    )
    sub = ColdRebuildSubstrate()
    sub.create_and_seed_table(
        "t", [{"id": 1, "region": 1, "name": "a"}], columns=("id", "region", "name")
    )
    assert sub.rebuild_extremum_cache(SortedMultisetExtremumCache(shape)).values == {
        1: "a"
    }
    sub.conn.execute("INSERT INTO t VALUES (2, 1.0, 'b')")
    sub.conn.commit()
    with pytest.raises(SourceTypeRefused) as caught:
        sub.rebuild_extremum_cache(SortedMultisetExtremumCache(shape))
    assert caught.value.reason == REASON


@pytest.mark.skipif(not HAS_DUCKDB, reason="duckdb not installed")
def test_duckdb_unobserved_text_cast_into_bigint_is_refused():
    shape = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")
    sub = ColdRebuildSubstrate(backend="duckdb")
    sub.create_and_seed_table("amounts", [{"id": 1, "amount": 10}])
    assert sub.query_group_state(shape)[()][0] == 10
    sub.conn.execute("INSERT INTO amounts VALUES (2, '20')")
    with pytest.raises(SourceTypeRefused) as caught:
        sub.query_group_state(shape)
    assert caught.value.reason == REASON
