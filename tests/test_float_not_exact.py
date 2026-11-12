# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Floats pass through; fake exactness is refused by name.

A float column (FLOAT, REAL, DOUBLE) is a legitimate customer type, so floats
are admitted as values: they compare by IEEE equality and can key a row. What
is refused is pretending a float is exact: converting it to ``Decimal`` for
arithmetic, or repairing a float SUM incrementally. Each refusal is the named
``FloatNotExact`` (reason ``float_not_exact``); on the repair path it is an
INVALIDATE decision whose certificate carries that reason, so the result is
recomputed from origin and the refusal is visible to tests and receipts.
"""

from decimal import Decimal

import pytest

from smplcache import (
    AggregateCache,
    DecisionKind,
    QueryShape,
    WriteEvent,
    process_event,
)
from smplcache.smplcache import (
    FloatNotExact,
    _normalize_group_atom,
    _to_decimal,
    _values_equal,
)
from smplcache.substrate import ColdRebuildSubstrate

SUM = QueryShape(relation="amounts", agg_fn="sum", agg_col="amount")


@pytest.mark.parametrize("value", [0.1, 1.0, -0.0, 1e300])
def test_float_to_decimal_is_refused_by_name(value):
    with pytest.raises(FloatNotExact, match="float_not_exact"):
        _to_decimal(value)
    assert issubclass(FloatNotExact, TypeError)  # older handlers still fail closed


def test_exact_inputs_still_convert():
    assert _to_decimal(3) == Decimal(3)
    assert _to_decimal(Decimal("-0")) == Decimal(0)
    with pytest.raises(TypeError):
        _to_decimal(True)


def test_float_sum_repair_is_an_invalidate_event_with_the_reason():
    cache = AggregateCache.from_rows(SUM, [{"amount": Decimal("0.1")}])
    events = []
    for new in ({"amount": 0.2}, {"amount": 3}):
        decision = process_event(SUM, cache, WriteEvent("amounts", new=new))
        events.append((decision.kind, decision.certificate.reason_code))
    assert events[0] == (DecisionKind.INVALIDATE, "float_not_exact")
    assert events[1][0] != DecisionKind.INVALIDATE or events[1][1] != "float_not_exact"


def test_float_seed_is_refused_by_name():
    with pytest.raises(FloatNotExact):
        AggregateCache.from_rows(SUM, [{"amount": 0.1}, {"amount": 0.2}])


def test_direct_float_add_is_refused_by_name():
    cache = AggregateCache.from_rows(SUM, [{"amount": Decimal(1)}])
    with pytest.raises(FloatNotExact):
        cache.add((), 0.5)
    assert cache.values == {(): Decimal(1)}


@pytest.mark.parametrize(
    ("a", "b", "equal"),
    [
        (0.1, 0.1, True),
        (0.0, -0.0, True),  # IEEE equality, as SQL compares them
        (0.1 + 0.2, 0.3, False),
        (float("nan"), float("nan"), False),
        (0.1, Decimal("0.1"), False),  # no conversion, so no fake equality
        (1.0, 1, False),
    ],
)
def test_float_equality_is_ieee_and_never_crosses_types(a, b, equal):
    assert _values_equal(a, b) is equal


def test_float_row_keys_keep_identity():
    assert _normalize_group_atom(1.0) != _normalize_group_atom(1)
    assert _normalize_group_atom(0.1) != _normalize_group_atom(Decimal("0.1"))
    assert _normalize_group_atom(0.1) == _normalize_group_atom(0.1)
    assert _normalize_group_atom(0.1) != _normalize_group_atom(0.1 + 0.2 - 0.2)
    for bad in (float("nan"), float("inf")):
        with pytest.raises(ValueError):
            _normalize_group_atom(bad)


def test_sqlite_real_sum_is_refused_not_rounded_to_a_decimal():
    substrate = ColdRebuildSubstrate()
    # Untyped: SQLite keeps each value as written, so the stored kinds are
    # the written ones (a REAL column the adapter did not seed is refused
    # earlier, as unknown_source_provenance).
    substrate.conn.execute("CREATE TABLE amounts(amount)")
    substrate.conn.executemany("INSERT INTO amounts VALUES (?)", [(0.1,), (0.2,)])
    native = substrate.conn.execute("SELECT SUM(amount) FROM amounts").fetchone()[0]
    assert native == 0.1 + 0.2 != 0.3  # the engine's binary sum
    with pytest.raises(FloatNotExact, match="float_not_exact"):
        substrate.query_group_state(SUM)


def test_sqlite_exact_sum_still_seeds():
    substrate = ColdRebuildSubstrate()
    substrate.conn.execute("CREATE TABLE amounts(amount)")  # untyped, as above
    substrate.conn.executemany("INSERT INTO amounts VALUES (?)", [(1,), (2,)])
    assert substrate.query_group_state(SUM) == {(): (Decimal(3), 2, 2)}
