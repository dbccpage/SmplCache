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
    acks: list[int] = []
    txs = _updates(4)
    # The longest prefix within the budget is published; the rest waits.
    cat.apply_many(p, txs, 10, acks.append)
    assert values(p)["tenant-1"] == {(): Decimal(6)}
    assert acks == [40] and p.authority.view()[0]["manifest"]["offset"] == 40
    cat.apply_many(p, txs[3:], 40, acks.append)
    assert values(p)["tenant-1"] == {(): Decimal(7)} and acks == [40, 50]


def test_a_single_transaction_over_max_events_is_still_refused(tmp_path):
    cat, p = setup(tmp_path / "state.db")
    p.authority.limits = Limits(max_events=1)
    cat.bootstrap(p, {"public.items": [_row(3)]}, 10, lambda _: None)
    two = {"xid": 20, "change": _updates(2)[0][0]["change"] * 2}
    with pytest.raises(ProductionError, match="transaction_event_limit"):
        cat.apply_many(p, [(two, 20)], 10, lambda _: None)
    assert p.authority.view()[0]["manifest"]["offset"] == 10


def test_empty_transactions_count_against_the_receipt_budget(tmp_path):
    """Review P1-1: each empty transaction still yields a receipt."""
    cat, p = setup(tmp_path / "state.db")  # two bindings
    # Receipts are bounded by max_events * max_outputs; with as many bindings
    # as outputs, two empty transactions overflow it unless each costs one.
    p.authority.limits = Limits(max_events=1, max_outputs=2)
    cat.bootstrap(p, {"public.items": [_row(3)]}, 10, lambda _: None)
    acks: list[int] = []
    empties = [({"xid": 20, "change": []}, 20), ({"xid": 21, "change": []}, 30)]
    cat.apply_many(p, empties, 10, acks.append)  # admissible prefix: one
    assert acks == [20]
    cat.apply_many(p, empties[1:], 20, acks.append)
    assert acks == [20, 30]
    assert p.authority.view()[0]["status"] == "ready"


def test_an_oversized_generation_publishes_the_largest_prefix_that_fits(tmp_path):
    """Review P1-2: never block a valid stream because a batch was too big."""
    cat, p = _bootstrapped(tmp_path / "state.db")
    txs = _updates(8)
    sizes = []
    original = p.authority.publish

    def small_budget(lease, identity, **generation):
        sizes.append(len(generation["receipts"]))
        if len(generation["receipts"]) > 4:
            raise ProductionError("state_bytes_limit")
        return original(lease, identity, **generation)

    p.authority.publish = small_budget
    acks: list[int] = []
    previous = 10
    while previous < txs[-1][1]:
        receipt = cat.apply_many(
            p, [t for t in txs if t[1] > previous], previous, acks.append
        )
        previous = receipt["offset"]
    assert p.authority.view()[0]["status"] == "ready"
    assert values(p)["tenant-1"] == {(): Decimal(11)}
    assert acks == sorted(acks) and acks[-1] == txs[-1][1]
    assert all(a in {o for _, o in txs} for a in acks)  # never past a prefix


def test_a_batch_overlapping_the_durable_offset_is_refused(tmp_path):
    """Review P2-6: the first transaction must be newer than the offset."""
    cat, p = _bootstrapped(tmp_path / "state.db")
    cat.apply_many(p, _updates(1, first_offset=20), 10, lambda _: None)
    overlap = [_updates(1, start=4, first_xid=30, first_offset=15)[0]] + _updates(
        1, start=4, first_xid=31, first_offset=30
    )
    with pytest.raises(ProductionError, match="old_or_reordered_source_offset"):
        cat.apply_many(p, overlap, 20, lambda _: None)
    assert p.authority.view()[0]["manifest"]["offset"] == 20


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
