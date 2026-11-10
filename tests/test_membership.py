# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Membership counts versus original SQL over interleaved two-table CDC."""

from collections import Counter
from dataclasses import replace
from functools import lru_cache

from hypothesis import given, settings, strategies as st
import pytest

from smplcache import (
    DecisionKind,
    JoinCacheManager,
    NULL_GROUP_KEY,
    WriteEvent,
    parse_join_sql,
    certify_join_event,
)
from tests.oracle import execute_native_relational_oracle

CONDITIONS = {
    "in": "o.k IN (SELECT w.k FROM witnesses w WHERE w.active=1)",
    "not_in": "o.k NOT IN (SELECT w.k FROM witnesses w WHERE w.active=1)",
    "exists": "EXISTS (SELECT 1 FROM witnesses w WHERE w.k=o.k AND w.active=1)",
    "not_exists": "NOT EXISTS (SELECT 1 FROM witnesses w WHERE w.k=o.k AND w.active=1)",
    "uncorrelated": "EXISTS (SELECT 1 FROM witnesses w WHERE w.active=1)",
    "not_uncorrelated": "NOT EXISTS (SELECT 1 FROM witnesses w WHERE w.active=1)",
}
QUERIES = {
    key: f"SELECT o.g, SUM(o.amount) FROM orders o WHERE (o.active=1 OR o.active IS NULL) AND {cond} GROUP BY o.g"
    for key, cond in CONDITIONS.items()
}
QUERIES.update(
    {
        "count": "SELECT COUNT(o.amount) FROM orders o WHERE " + CONDITIONS["exists"],
        "count_star": "SELECT COUNT(*) FROM orders o WHERE " + CONDITIONS["not_in"],
        "bag": "SELECT o.g, o.k FROM orders o WHERE " + CONDITIONS["not_exists"],
    }
)
SCHEMA = {
    "id": "INTEGER PRIMARY KEY",
    "k": "INTEGER",
    "g": "INTEGER",
    "amount": "INTEGER",
    "active": "INTEGER",
}
SCHEMAS = {rel: SCHEMA for rel in ("orders", "witnesses")}
ROW = st.fixed_dictionaries(
    {
        "k": st.sampled_from([None, 0, 1, 2]),
        "g": st.sampled_from([None, 0, 1]),
        "amount": st.one_of(st.none(), st.integers(-10, 10)),
        "active": st.sampled_from([None, 0, 1]),
    }
)


@lru_cache(maxsize=None)
def shape_for(case, dialect="postgres"):
    result = parse_join_sql(QUERIES[case], dialect=dialect, name=case)
    assert result.is_supported, result.reason
    return result.shape


def oracle(case, tables):
    rows = execute_native_relational_oracle(tables, QUERIES[case], SCHEMAS)
    norm = lambda x: NULL_GROUP_KEY if x is None else x
    if case == "bag":
        return dict(Counter(tuple(norm(x) for x in row) for row in rows))
    if case in ("count", "count_star"):
        return {(): rows[0][0]}
    return {norm(g): value for g, value in rows}


@pytest.mark.parametrize("case", QUERIES)
@settings(max_examples=1000, deadline=None)
@given(
    initial_left=st.lists(ROW, max_size=4),
    initial_right=st.lists(ROW, max_size=4),
    stream=st.lists(
        st.tuples(
            st.sampled_from(["orders", "witnesses"]),
            st.sampled_from(["put", "delete"]),
            st.integers(0, 4),
            ROW,
        ),
        min_size=1,
        max_size=15,
    ),
)
def test_membership_stream_oracle(case, initial_left, initial_right, stream):
    rows = {
        rel: {i: dict(row, id=i) for i, row in enumerate(initial)}
        for rel, initial in zip(SCHEMAS, (initial_left, initial_right))
    }
    snapshot = lambda: {rel: list(items.values()) for rel, items in rows.items()}
    manager = JoinCacheManager(shape_for(case), snapshot())
    assert manager.cache.values == oracle(case, snapshot())
    for rel, kind, pk, row in stream:
        old = rows[rel].get(pk, {})
        if kind == "delete":
            if not old:
                continue
            new = {}
            del rows[rel][pk]
        else:
            new = dict(row, id=pk)
            rows[rel][pk] = new
        decision = manager.process(WriteEvent(rel, old=old, new=new))
        assert decision.kind in (
            DecisionKind.PRESERVE,
            DecisionKind.REPAIR,
        ), decision.reason
        assert manager.cache.values == oracle(case, snapshot())
        expected = Counter(
            row[manager.shape.joins[0].right_key]
            for row in rows["witnesses"].values()
            if row["active"] == 1
        )
        actual = manager.aux.membership_counts
        assert actual.total == sum(expected.values())
        assert actual.counts == {
            manager.shape.membership.key(k): v for k, v in expected.items()
        }


@pytest.mark.parametrize("dialect", ["postgres", "tsql"])
@pytest.mark.parametrize("case", QUERIES)
def test_membership_dialect_admission(case, dialect):
    assert shape_for(case, dialect).membership is not None


@pytest.mark.parametrize(
    "condition",
    [
        "o.k IN (SELECT w.k FROM witnesses w LIMIT 1)",
        "o.k IN (SELECT w.k,w.id FROM witnesses w)",
        "o.k IN (SELECT SUM(w.k) FROM witnesses w)",
        "EXISTS (SELECT random() FROM witnesses w)",
        "EXISTS (SELECT 1 FROM witnesses w WHERE w.k>o.k)",
        "EXISTS (SELECT 1 FROM witnesses w WHERE w.k=o.k OR w.id=o.id)",
        "EXISTS (SELECT 1 FROM witnesses w WHERE w.k=o.k AND w.id=o.id)",
        "EXISTS (SELECT 1 FROM witnesses w WHERE w.k=other.k)",
        "EXISTS (SELECT 1 FROM witnesses w WHERE w.k=o.k) OR o.id=1",
        "EXISTS (SELECT 1 FROM witnesses w) AND EXISTS (SELECT 1 FROM witnesses x)",
        "o.k IN (SELECT k FROM orders)",
        "o.k IN (SELECT orders.k FROM witnesses orders)",
    ],
)
def test_membership_unsafe_neighbors(condition):
    assert not parse_join_sql(
        "SELECT COUNT(*) FROM orders o WHERE " + condition
    ).is_supported


def test_membership_duplicate_witness_and_null_boundaries():
    row = dict(id=1, k=None, g=1, amount=7, active=1)
    for case in ("not_in", "not_exists"):
        manager = JoinCacheManager(shape_for(case), {"orders": [row], "witnesses": []})
        assert manager.cache.values == {1: 7}
        manager.process(WriteEvent("witnesses", new=dict(row, k=9)))
        assert manager.cache.values == ({} if case == "not_in" else {1: 7})


def test_membership_null_poison_and_duplicate_thresholds():
    row = dict(id=1, k=2, g=1, amount=7, active=1)
    manager = JoinCacheManager(shape_for("not_in"), {"orders": [row], "witnesses": []})
    poison = dict(row, id=9, k=None)
    manager.process(WriteEvent("witnesses", new=poison))
    assert manager.cache.values == {}
    manager.process(WriteEvent("witnesses", old=poison))
    assert manager.cache.values == {1: 7}
    for pk in (4, 5):
        manager.process(WriteEvent("witnesses", new=dict(row, id=pk)))
        assert manager.cache.values == {}
    manager.process(WriteEvent("witnesses", old=dict(row, id=4)))
    assert manager.cache.values == {}
    manager.process(WriteEvent("witnesses", old=dict(row, id=5)))
    assert manager.cache.values == {1: 7}


def test_membership_missing_counts_and_eviction_fail_closed():
    shape = shape_for("not_in")
    event = WriteEvent("witnesses", new=dict(id=1, k=1, g=1, amount=1, active=1))
    assert certify_join_event(shape, event).reason == "antijoin_nonmonotone"
    with pytest.raises(ValueError, match="complete_unshared"):
        JoinCacheManager(shape, max_total_rows=10)
    manager = JoinCacheManager(shape)
    manager.aux.evicted_pks["orders"] = {9}
    assert manager.process(event).reason == "membership_incomplete_state"


def test_membership_dependency_and_shape_identity():
    shape = shape_for("exists")
    assert "active" in shape.table_required_evidence("witnesses")
    manager = JoinCacheManager(shape)
    event = WriteEvent("witnesses", new=dict(id=1, k=1, g=1, amount=1, active=1))
    changed = replace(
        shape,
        membership=replace(shape.membership, mode="NOT EXISTS"),
        joins=(replace(shape.joins[0], join_type="ANTI"),),
    )
    assert (
        certify_join_event(changed, event, manager.aux).reason
        == "membership_shape_mismatch"
    )


def test_membership_checkpoint_rebuilds_counts_then_continues():
    import json
    from smplcache import WalStreamProcessor

    shape = shape_for("not_in")
    row = dict(id=1, k=2, g=1, amount=7, active=1)
    source = JoinCacheManager(
        shape, {"orders": [row], "witnesses": [row, dict(row, id=2)]}
    )
    processor = WalStreamProcessor(shape)
    state = json.loads(json.dumps(processor.checkpoint_state(source)))
    target = JoinCacheManager(shape)
    processor.restore_checkpoint(state, target)
    assert target.aux.membership_counts.counts == source.aux.membership_counts.counts
    for old in [row, dict(row, id=2)]:
        decision = target.process(WriteEvent("witnesses", old=old))
        assert decision.kind in (DecisionKind.PRESERVE, DecisionKind.REPAIR)
    assert target.cache.values == {1: 7}


@pytest.mark.parametrize(
    "damage",
    [
        "identity",
        "missing_table",
        "duplicate_pk",
        "wrong_pk",
        "values",
        "groups",
        "invalid",
        "missing_cache",
    ],
)
def test_membership_checkpoint_damage_is_atomic(damage):
    from copy import deepcopy
    from smplcache import WalStreamProcessor

    shape = shape_for("not_in")
    row = dict(id=1, k=2, g=1, amount=7, active=1)
    source = JoinCacheManager(shape, {"orders": [row], "witnesses": []})
    processor = WalStreamProcessor(shape)
    state = processor.checkpoint_state(source)
    cache = state["cache_state"]
    order_entries = next(
        e["rows"] for e in cache["aux_state"]["table_rows"] if e["rel"] == "orders"
    )
    if damage == "identity":
        cache["membership_identity"] = "other"
    elif damage == "missing_table":
        cache["aux_state"]["table_rows"].pop()
    elif damage == "duplicate_pk":
        entries = order_entries
        entries.append(deepcopy(entries[0]))
    elif damage == "wrong_pk":
        from smplcache.store_adapter import _encode_typed_item

        order_entries[0]["pk"] = _encode_typed_item(99)
    elif damage == "values":
        cache["cache"]["values"] = []
    elif damage == "groups":
        cache["cache"]["_group_state"][0]["rc"] += 1
    elif damage == "invalid":
        cache["aux_state"]["is_invalidated"] = True
    else:
        state["cache_state"] = None
    target = JoinCacheManager(shape)
    before = deepcopy(processor.checkpoint_state(target))
    with pytest.raises((ValueError, TypeError, KeyError)):
        processor.restore_checkpoint(state, target)
    assert processor.checkpoint_state(target) == before


@pytest.mark.parametrize(
    "damage",
    [
        "old_missing",
        "old_stale",
        "duplicate_insert",
        "pk_collision",
        "float",
        "null_pk",
    ],
)
def test_membership_bad_evidence_never_repairs(damage):
    row = dict(id=1, k=2, g=1, amount=7, active=1)
    manager = JoinCacheManager(
        shape_for("exists"), {"orders": [row], "witnesses": [row, dict(row, id=2)]}
    )
    old, new = dict(row), dict(row, active=0)
    if damage == "old_missing":
        del old["active"]
    elif damage == "old_stale":
        old["k"] = 9
    elif damage == "duplicate_insert":
        old = {}
    elif damage == "pk_collision":
        new["id"] = 2
    elif damage == "float":
        new["k"] = 2.0
    else:
        new["id"] = None
    decision = manager.process(WriteEvent("witnesses", old=old, new=new))
    assert decision.kind == DecisionKind.INVALIDATE, decision.reason


@pytest.mark.parametrize("initial_left", [[], [{"id": 2, "k": 2, "active": 0}]])
def test_membership_validates_witness_predicate_without_visible_left_rows(initial_left):
    sql = "SELECT COUNT(*) FROM orders o WHERE o.active=1 AND EXISTS (SELECT 1 FROM witnesses w WHERE w.k=o.k AND w.active>1)"
    shape = parse_join_sql(sql).shape
    manager = JoinCacheManager(shape, {"orders": initial_left, "witnesses": []})
    event = WriteEvent("witnesses", new={"id": 1, "k": 2, "active": "bad"})
    decision = manager.certify(event)
    assert decision.kind == DecisionKind.INVALIDATE
    assert decision.reason == "invalid_evidence_type"
    assert manager.aux.table_rows["witnesses"] == {}
    decision = manager.process(event)
    assert decision.kind == DecisionKind.INVALIDATE
    assert manager.aux.is_invalidated
    assert manager.aux.table_rows["witnesses"] == {}


def test_membership_preserve_mutation_failure_latches_invalid(monkeypatch):
    shape = shape_for("exists")
    manager = JoinCacheManager(shape)

    def fail(*args):
        raise ValueError("injected mutation failure")

    monkeypatch.setattr(manager.aux, "apply_row_mutation", fail)
    decision = manager.process(
        WriteEvent("witnesses", new=dict(id=1, k=1, g=1, amount=1, active=1))
    )
    assert decision.kind == DecisionKind.INVALIDATE
    assert manager.aux.is_invalidated and decision.reason == "repair_type_error"


def test_membership_shared_pool_refused_and_substrate_rebuild_supported():
    from smplcache import ColdRebuildSubstrate, SharedJoinAuxPool

    shape = shape_for("not_in")
    with pytest.raises(ValueError, match="complete_unshared"):
        SharedJoinAuxPool([shape])
    substrate = ColdRebuildSubstrate(backend="sqlite")
    row = dict(id=1, k=2, g=1, amount=7, active=1)
    for relation in ("orders", "witnesses"):
        substrate.create_and_seed_table(relation, [row])
    manager = JoinCacheManager(shape)
    substrate.rebuild_join_manager(manager)
    assert manager.cache.values == {}
    with pytest.raises(ValueError, match="source_snapshot"):
        substrate.build_group_state_sql(shape)
    substrate.close()
