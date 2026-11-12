# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""PostgreSQL 16 "C" collation: UTF-8 byte order, trailing spaces significant."""

import pytest

from smplcache import AggregateCache, FloatNotExact, TopKCache, parse_sql
from smplcache.stateful_spec import exact_value_key

PROFILE = "postgres_c"
# Includes a supplementary-plane character and U+FFFF: UTF-16 order differs.
VALUES = [
    "",
    " ",
    "abc",
    "abc ",
    "abc  ",
    "Abc",
    "café",
    "cafe",
    "café",
    "é",
    "z",
    "￿",
    "\U0001f600",
    "日本",
]


def test_exact_key_orders_by_utf8_bytes_and_keeps_trailing_spaces():
    keys = [exact_value_key(v, PROFILE) for v in VALUES]
    assert len(set(keys)) == len(VALUES)
    ordered = sorted(VALUES, key=lambda v: v.encode("utf-8"))
    assert [k[1] for k in sorted(keys)] == ordered
    assert exact_value_key("abc ", PROFILE) != exact_value_key("abc", PROFILE)


@pytest.mark.parametrize("bad", ["a\x00b", "\ud800", b"abc", True])
def test_exact_key_still_refuses_unverifiable_values(bad):
    with pytest.raises(TypeError, match="stateful_value_type_or_collation_unverified"):
        exact_value_key(bad, PROFILE)


def test_exact_key_refuses_a_float_by_its_own_name():
    # PR #56: a binary float is a FloatNotExact (still a TypeError) whose
    # message is its reason code, which top-k and set handlers report.
    with pytest.raises(FloatNotExact, match="float_not_exact"):
        exact_value_key(1.5, PROFILE)


@pytest.mark.parametrize("value", ["café", "abc "])
def test_ascii_profile_is_unchanged(value):
    with pytest.raises(TypeError, match="stateful_value_type_or_collation_unverified"):
        exact_value_key(value, "ascii_binary")
    with pytest.raises(TypeError, match="stateful_value_type_or_collation_unverified"):
        exact_value_key(value, None)


def test_topk_and_distinct_use_utf8_byte_order():
    rows = [{"id": i, "txt": v} for i, v in enumerate(VALUES)]
    parsed = parse_sql(
        "SELECT id, txt FROM orders ORDER BY txt DESC, id ASC LIMIT 5",
        dialect="postgres",
        unique_key=("id",),
        text_profile=PROFILE,
    )
    assert parsed.is_supported, parsed.reason
    cache = TopKCache.from_rows(parsed.shape, rows)
    expected = sorted(rows, key=lambda r: r["txt"].encode("utf-8"), reverse=True)[:5]
    assert [v[1] for _, v in sorted(cache.values.items())] == [
        r["txt"] for r in expected
    ]
    distinct = parse_sql(
        "SELECT COUNT(DISTINCT txt) FROM orders",
        dialect="postgres",
        text_profile=PROFILE,
    )
    assert distinct.is_supported, distinct.reason
    assert AggregateCache.from_rows(distinct.shape, rows + rows).values == {
        (): len(VALUES)
    }
