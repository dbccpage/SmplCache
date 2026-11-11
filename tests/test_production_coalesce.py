# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""One generation for several committed transactions equals one per transaction.

The bounded worker publishes the committed transactions its slot already holds
as one generation (capped), so it keeps up with a writer that commits faster
than one generation per poll. Coalescing must not change what is published:
the final outputs equal publishing each transaction in turn, the offset is the
last commit LSN, the slot is acknowledged once, and order, limits and replay
are refused or deduplicated exactly as for single transactions.
"""

from decimal import Decimal

import pytest

from smplcache.production import Limits, ProductionError
from smplcache.production_postgres import PostgresWorker

from tests.test_production_runtime import catalog, change, setup, values


def _row(amount, tenant=1, row_id=1):
    return {"id": row_id, "tenant_id": tenant, "amount": Decimal(amount)}


def _updates(count, start=3, first_xid=20, first_offset=20):
    """``count`` consecutive committed updates of one row, +1 each."""
    txs = []
    for k in range(count):
        old, new = _row(start + k), _row(start + k + 1)
        txs.append(
            (
                {"xid": first_xid + k, "change": [change("update", old, new)]},
                first_offset + 10 * k,
            )
        )
    return txs


def _bootstrapped(path):
    cat, p = setup(path)
    cat.bootstrap(p, {"public.items": [_row(3)]}, 10, lambda _: None)
    return cat, p


def test_coalesced_generation_equals_one_generation_per_transaction(tmp_path):
    txs = _updates(5)
    cat, single = _bootstrapped(tmp_path / "single.db")
    previous = 10
    for payload, offset in txs:
        cat.apply(single, payload, offset, previous, lambda _: None)
        previous = offset
    cat2, batched = _bootstrapped(tmp_path / "batched.db")
    acks: list[int] = []
    before = batched.authority.view()[0]["generation"]
    receipt = cat2.apply_many(batched, txs, 10, acks.append)

    assert values(batched) == values(single)
    assert values(batched)["tenant-1"] == {(): Decimal(8)}
    doc = batched.authority.view()[0]
    assert doc["manifest"]["offset"] == txs[-1][1] == 60
    assert doc["generation"] == before + 1  # one generation, not five
    assert acks == [60]  # one slot acknowledgement, after the publish
    assert receipt["transaction_id"] == "wal:60:20..24:5"


def test_a_single_transaction_keeps_its_identity(tmp_path):
    cat, p = _bootstrapped(tmp_path / "state.db")
    [(payload, offset)] = _updates(1)
    receipt = cat.apply_many(p, [(payload, offset)], 10, lambda _: None)
    assert receipt["transaction_id"] == "wal:20:20"


@pytest.mark.parametrize("swap", [True, False])
def test_out_of_order_transactions_are_refused(tmp_path, swap):
    cat, p = _bootstrapped(tmp_path / "state.db")
    txs = _updates(2)
    if swap:
        txs = [txs[1], txs[0]]
    else:
        txs = [txs[0], (txs[1][0], txs[0][1])]  # equal offsets
    with pytest.raises(ProductionError, match="old_or_reordered_source_offset"):
        cat.apply_many(p, txs, 10, lambda _: None)
    assert p.authority.view()[0]["manifest"]["offset"] == 10


def test_the_group_is_held_to_max_events(tmp_path):
    cat, p = setup(tmp_path / "state.db")
    p.authority.limits = Limits(max_events=3)
    cat.bootstrap(p, {"public.items": [_row(3)]}, 10, lambda _: None)
    with pytest.raises(ProductionError, match="transaction_event_limit"):
        cat.apply_many(p, _updates(4), 10, lambda _: None)
    cat.apply_many(p, _updates(3), 10, lambda _: None)
    assert values(p)["tenant-1"] == {(): Decimal(6)}


def test_a_gap_before_the_group_is_refused(tmp_path):
    cat, p = _bootstrapped(tmp_path / "state.db")
    with pytest.raises(ProductionError, match="source_gap_or_reorder"):
        cat.apply_many(p, _updates(3), 5, lambda _: None)


def test_a_replayed_group_is_deduplicated(tmp_path):
    cat, p = _bootstrapped(tmp_path / "state.db")
    txs = _updates(3)
    cat.apply_many(p, txs, 10, lambda _: None)
    generation = p.authority.view()[0]["generation"]
    again = cat.apply_many(p, txs, 10, lambda _: None)
    assert again.get("duplicate") is True
    assert p.authority.view()[0]["generation"] == generation
    assert values(p)["tenant-1"] == {(): Decimal(6)}


def test_invalidation_mid_group_matches_per_transaction_publication(tmp_path):
    bad = {
        "xid": 21,
        "change": [{"kind": "truncate", "schema": "public", "table": "items"}],
    }
    txs = [
        _updates(1)[0],
        (bad, 30),
        _updates(1, start=4, first_xid=22, first_offset=40)[0],
    ]
    cat, single = _bootstrapped(tmp_path / "single.db")
    previous = 10
    for payload, offset in txs:
        cat.apply(single, payload, offset, previous, lambda _: None)
        previous = offset
    cat2, batched = _bootstrapped(tmp_path / "batched.db")
    cat2.apply_many(batched, txs, 10, lambda _: None)
    single_out = single.authority.view()[0]["manifest"]["outputs"]
    batched_out = batched.authority.view()[0]["manifest"]["outputs"]
    assert batched_out == single_out
    assert single_out["tenant-1"]["valid"] is False


@pytest.mark.parametrize("bad", [0, 1025, True])
def test_the_coalesce_limit_is_validated(bad):
    with pytest.raises(ProductionError, match="invalid_coalesce_limit"):
        PostgresWorker.__init__(object.__new__(PostgresWorker), None, None, None, max_coalesce=bad)  # type: ignore[arg-type]
