# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
from __future__ import annotations

from dataclasses import asdict
from decimal import Decimal
import json
import sqlite3
from typing import Any
from unittest.mock import patch

from hypothesis import given, settings, strategies as st
import pytest

from smplcache import (
    DEFAULT_MAX_CERTIFICATES,
    AggregateCache,
    Certificate,
    ColdRebuildSubstrate,
    Decision,
    DecisionKind,
    InMemoryStoreAdapter,
    JoinAuxState,
    JoinCacheManager,
    PostgresLogicalStreamDecoder,
    Predicate,
    QueryShape,
    RedisStoreAdapter,
    RegisteredShapesRegistry,
    SharedJoinAuxPool,
    SortedMultisetExtremumCache,
    StoreApplicationError,
    WalStreamProcessor,
    WriteEvent,
    adapt_wal_payload,
    certify_event,
    certify_join_event,
    check_cdc_evidence,
    parse_join_sql,
    process_event,
    rebuild_join_cache,
)


def _orders_shape() -> QueryShape:
    return QueryShape(
        relation="orders",
        agg_fn="sum",
        agg_col="amount",
        group_cols=("customer_id",),
        predicate=Predicate.from_eq("status", "paid"),
        projection_cols={"customer_id", "amount"},
        name="paid_orders_sum",
    )


class _FakeRedisClient:
    def __init__(
        self,
        *,
        fail_delete: bool = False,
        fail_read: bool = False,
        fail_receipt: bool = False,
        sticky_delete: bool = False,
        unacknowledged_receipt: bool = False,
    ) -> None:
        self.data: dict[str, str] = {}
        self.fail_delete = fail_delete
        self.fail_read = fail_read
        self.fail_receipt = fail_receipt
        self.sticky_delete = sticky_delete
        self.unacknowledged_receipt = unacknowledged_receipt

    def __bool__(self) -> bool:
        # Ensure `if self.redis is not None:` is used rather than truthiness
        return False

    def get(self, key: str) -> str | None:
        if self.fail_read:
            raise OSError("redis read failed")
        return self.data.get(key)

    def set(self, key: str, value: str) -> bool:
        if key.startswith("smpl:cert:") and self.fail_receipt:
            raise RuntimeError("redis receipt write failed")
        if key.startswith("smpl:cert:") and self.unacknowledged_receipt:
            return False
        self.data[key] = value
        return True

    def delete(self, key: str) -> int:
        if self.fail_delete:
            raise RuntimeError("redis delete failed")
        if self.sticky_delete:
            return 0
        return int(self.data.pop(key, None) is not None)


# ---------------------------------------------------------------------------
# 1. CDC Evidence Completeness & Type/Depth Validation
# ---------------------------------------------------------------------------


def test_incomplete_cdc_old_image_invalidates_update() -> None:
    shape = _orders_shape()
    event = WriteEvent(
        relation="orders",
        old={"id": 1},
        new={"id": 1, "customer_id": 10, "status": "paid", "amount": 50, "notes": "b"},
        event_id="evt_partial_old",
        operation="UPDATE",
        old_image_complete=False,
        new_image_complete=True,
        changed_cols_complete=False,
    )

    decision = certify_event(shape, event)

    assert decision.kind == DecisionKind.INVALIDATE
    assert decision.reason == "incomplete_update_images"
    assert decision.certificate.old_image_complete is False
    assert decision.certificate.changed_cols_complete is False


def test_incomplete_cdc_insert_or_delete_image_invalidates() -> None:
    shape = _orders_shape()
    insert_event = WriteEvent(
        relation="orders",
        old={},
        new={"id": 1},
        event_id="evt_partial_insert",
        operation="INSERT",
        old_image_complete=False,
        new_image_complete=False,
        changed_cols_complete=False,
    )
    delete_event = WriteEvent(
        relation="orders",
        old={"id": 1},
        new={},
        event_id="evt_partial_delete",
        operation="DELETE",
        old_image_complete=False,
        new_image_complete=False,
        changed_cols_complete=False,
    )

    insert_decision = certify_event(shape, insert_event)
    delete_decision = certify_event(shape, delete_event)

    assert insert_decision.kind == DecisionKind.INVALIDATE
    assert insert_decision.reason == "incomplete_or_conflicting_insert_image"
    assert delete_decision.kind == DecisionKind.INVALIDATE
    assert delete_decision.reason == "incomplete_or_conflicting_delete_image"


def test_incomplete_changed_column_evidence_invalidates_update() -> None:
    shape = _orders_shape()
    event = WriteEvent(
        relation="orders",
        old={"id": 1, "customer_id": 10, "status": "paid", "amount": 50, "notes": "a"},
        new={"id": 1, "customer_id": 10, "status": "paid", "amount": 50, "notes": "b"},
        event_id="evt_incomplete_changed_cols",
        operation="UPDATE",
        old_image_complete=True,
        new_image_complete=True,
        changed_cols_complete=False,
    )

    decision = certify_event(shape, event)

    assert decision.kind == DecisionKind.INVALIDATE
    assert decision.reason == "unknown_changed_columns"


@pytest.mark.parametrize(
    "kwargs",
    [
        {"old_image_complete": "yes"},
        {"new_image_complete": 1},
        {"changed_cols_complete": 0},
        {"schema_change": "false"},
    ],
)
def test_malformed_write_event_boolean_flags_raise_type_error(
    kwargs: dict[str, object],
) -> None:
    base_kwargs: dict[str, object] = {
        "relation": "orders",
        "old": {"id": 1, "customer_id": 10, "status": "paid", "amount": 50},
        "new": {"id": 1, "customer_id": 10, "status": "paid", "amount": 50},
        "event_id": "evt_bad_bool",
    }
    base_kwargs.update(kwargs)

    with pytest.raises(TypeError):
        WriteEvent(**base_kwargs)  # type: ignore[arg-type]


def test_complete_cdc_evidence_allows_unrelated_column_preserve() -> None:
    shape = _orders_shape()
    event = WriteEvent(
        relation="orders",
        old={"id": 1, "customer_id": 10, "status": "paid", "amount": 50, "notes": "a"},
        new={"id": 1, "customer_id": 10, "status": "paid", "amount": 50, "notes": "b"},
        event_id="evt_complete_notes",
        operation="UPDATE",
        old_image_complete=True,
        new_image_complete=True,
        changed_cols_complete=True,
    )

    decision = certify_event(shape, event)

    assert decision.kind == DecisionKind.PRESERVE
    assert decision.reason == "disjoint_columns"
    assert decision.certificate.operation == "UPDATE"
    assert decision.certificate.old_image_complete is True
    assert decision.certificate.new_image_complete is True
    assert decision.certificate.changed_cols_complete is True


@pytest.mark.parametrize(
    ("old_row", "new_row", "changed_col"),
    [
        ({"id": 1, "meta": {"flag": 1}}, {"id": 1, "meta": {"flag": True}}, "meta"),
        ({"id": 1, "items": [0]}, {"id": 1, "items": [False]}, "items"),
        ({"id": 1, "amount": 1}, {"id": 1, "amount": 1.0}, "amount"),
    ],
)
def test_nested_and_scalar_type_changes_are_not_treated_as_unchanged(
    old_row: dict[str, object],
    new_row: dict[str, object],
    changed_col: str,
) -> None:
    shape = QueryShape(
        name="row_projection",
        relation="orders",
        projection_cols={changed_col},
    )
    event = WriteEvent(
        relation="orders",
        old=old_row,
        new=new_row,
        event_id=f"evt_type_change_{changed_col}",
    )

    decision = certify_event(shape, event)

    assert decision.kind == DecisionKind.INVALIDATE
    assert decision.reason == "shape_intersected"
    assert changed_col in event.derived_changed_cols()


def test_nested_equal_json_values_preserve_when_types_match() -> None:
    shape = QueryShape(
        name="row_projection",
        relation="orders",
        projection_cols={"meta"},
    )
    event = WriteEvent(
        relation="orders",
        old={"id": 1, "meta": {"flag": 1, "tags": ["a", None]}, "notes": "old"},
        new={"id": 1, "meta": {"flag": 1, "tags": ["a", None]}, "notes": "new"},
        event_id="evt_nested_equal",
    )

    decision = certify_event(shape, event)

    assert decision.kind == DecisionKind.PRESERVE
    assert decision.reason == "disjoint_columns"


@pytest.mark.parametrize(
    "bad_value",
    [
        float("nan"),
        float("inf"),
        float("-inf"),
        {"not", "json"},
        object(),
    ],
)
def test_unsupported_row_values_fail_closed_to_invalidate(bad_value: object) -> None:
    shape = QueryShape(
        name="row_projection",
        relation="orders",
        projection_cols={"meta"},
    )
    event = WriteEvent(
        relation="orders",
        old={"id": 1, "meta": bad_value},
        new={"id": 1, "meta": bad_value},
        event_id="evt_unsupported_value",
    )

    decision = certify_event(shape, event)

    assert decision.kind == DecisionKind.INVALIDATE
    assert decision.reason == "unsupported_row_value"


def test_cyclic_and_deep_row_values_fail_closed_without_recursion_error() -> None:
    shape = QueryShape(
        name="row_projection",
        relation="orders",
        projection_cols={"meta"},
    )
    cyclic: list[object] = []
    cyclic.append(cyclic)
    cyclic_event = WriteEvent(
        relation="orders",
        old={"id": 1, "meta": cyclic},
        new={"id": 1, "meta": cyclic},
        event_id="evt_cyclic_value",
    )

    deep_value: object = "leaf"
    for _ in range(65):
        deep_value = [deep_value]
    deep_event = WriteEvent(
        relation="orders",
        old={"id": 1, "meta": deep_value},
        new={"id": 1, "meta": deep_value},
        event_id="evt_deep_value",
    )

    cyclic_decision = certify_event(shape, cyclic_event)
    deep_decision = certify_event(shape, deep_event)

    assert cyclic_decision.kind == DecisionKind.INVALIDATE
    assert cyclic_decision.reason == "unsupported_row_value"
    assert deep_decision.kind == DecisionKind.INVALIDATE
    assert deep_decision.reason == "unsupported_row_value"


def test_depth_64_row_value_is_supported() -> None:
    shape = QueryShape(
        name="row_projection",
        relation="orders",
        projection_cols={"meta"},
    )
    value: object = "leaf"
    for _ in range(64):
        value = [value]
    event = WriteEvent(
        relation="orders",
        old={"id": 1, "meta": value, "notes": "old"},
        new={"id": 1, "meta": value, "notes": "new"},
        event_id="evt_depth_64_value",
    )

    decision = certify_event(shape, event)

    assert decision.kind == DecisionKind.PRESERVE
    assert decision.reason == "disjoint_columns"


# ---------------------------------------------------------------------------
# 2. PostgresLogicalStreamDecoder (wal2json v1 & pgoutput + CACHE-02 Fix)
# ---------------------------------------------------------------------------


def test_wal2json_decoder_marks_key_only_old_images_incomplete() -> None:
    shape = _orders_shape()
    decoder = PostgresLogicalStreamDecoder()
    payload = {
        "change": [
            {
                "kind": "update",
                "schema": "public",
                "table": "orders",
                "columnnames": ["id", "customer_id", "status", "amount", "notes"],
                "columnvalues": [1, 10, "paid", 50, "updated"],
                "oldkeys": {
                    "keynames": ["id"],
                    "keyvalues": [1],
                },
            },
            {
                "kind": "delete",
                "schema": "public",
                "table": "orders",
                "oldkeys": {
                    "keynames": ["id"],
                    "keyvalues": [1],
                },
            },
        ]
    }

    events = decoder.decode_wal2json_payload(payload)

    assert len(events) == 2
    assert events[0].old == {"id": 1}
    assert events[0].old_image_complete is False
    assert events[0].new_image_complete is False
    assert events[0].changed_cols_complete is False
    assert certify_event(shape, events[0]).kind == DecisionKind.INVALIDATE

    assert events[1].operation == "DELETE"
    assert events[1].new == {}
    assert events[1].changed_cols == {"id"}
    assert events[1].old_image_complete is False
    assert events[1].new_image_complete is False
    assert events[1].changed_cols_complete is False
    assert certify_event(shape, events[1]).kind == DecisionKind.INVALIDATE


def test_pgoutput_decoder_requires_explicit_old_image_completeness() -> None:
    shape = _orders_shape()
    decoder = PostgresLogicalStreamDecoder()
    event = decoder.decode_pgoutput_dict(
        "orders",
        "U",
        {"id": 1},
        {
            "id": 1,
            "customer_id": 10,
            "status": "paid",
            "amount": 50,
            "notes": "updated",
        },
        event_id="0/16B3748",
    )
    decision = certify_event(shape, event)

    assert event.operation == "UPDATE"
    assert event.old_image_complete is False
    assert event.new_image_complete is False
    assert event.changed_cols_complete is False
    assert "status" in event.changed_cols
    assert decision.kind == DecisionKind.INVALIDATE
    assert decision.reason == "incomplete_update_images"


def test_cache_02_wal2json_top_level_nextlsn_prevents_event_id_collision() -> None:
    """
    Regression test for CACHE-02: wal2json v1 top-level `nextlsn` is propagated
    into each decoded WriteEvent's `event_id` (`wal_{nextlsn}_{idx}`) so
    events from distinct WAL batches never collide on `wal_None_0`.
    """
    decoder = PostgresLogicalStreamDecoder()
    batch_1 = {
        "nextlsn": "0/16B3748",
        "change": [
            {
                "kind": "insert",
                "schema": "public",
                "table": "orders",
                "columnnames": ["id", "customer_id", "status", "amount"],
                "columnvalues": [1, 10, "paid", 50],
            }
        ],
    }
    batch_2 = {
        "nextlsn": "0/16B3790",
        "change": [
            {
                "kind": "insert",
                "schema": "public",
                "table": "orders",
                "columnnames": ["id", "customer_id", "status", "amount"],
                "columnvalues": [2, 10, "paid", 75],
            }
        ],
    }

    evts_1 = decoder.decode_wal2json_payload(batch_1)
    evts_2 = decoder.decode_wal2json_payload(batch_2)

    assert evts_1[0].event_id == "wal_0/16B3748_0"
    assert evts_2[0].event_id == "wal_0/16B3790_0"
    assert evts_1[0].event_id != evts_2[0].event_id
    assert evts_1[0].boundary_clock == "0/16B3748"
    assert evts_2[0].boundary_clock == "0/16B3790"


@pytest.mark.parametrize(
    "payload",
    [
        {"change": "not-a-list"},
        {"change": ["not-an-object"]},
        {"change": [{"kind": "truncate", "table": "orders"}]},
        {"change": [{"kind": "update", "action": "DELETE", "table": "orders"}]},
        {"change": [{"kind": "insert", "table": ""}]},
        {
            "change": [
                {
                    "kind": "insert",
                    "table": "orders",
                    "columnnames": ["id", "amount"],
                    "columnvalues": [1],
                }
            ]
        },
        {
            "change": [
                {
                    "kind": "insert",
                    "table": "orders",
                    "columnnames": ["id", "id"],
                    "columnvalues": [1, 2],
                }
            ]
        },
        {
            "change": [
                {
                    "kind": "update",
                    "table": "orders",
                    "columnnames": ["id"],
                    "columnvalues": [1],
                    "oldkeys": {"keynames": ["id"], "keyvalues": []},
                }
            ]
        },
        {
            "change": [
                {
                    "kind": "update",
                    "table": "orders",
                    "columnnames": ["id"],
                    "columnvalues": [1],
                    "oldvalues": [2],
                    "oldkeys": {"keynames": ["id"], "keyvalues": [3]},
                }
            ]
        },
        {
            "change": [
                {
                    "kind": "update",
                    "table": "orders",
                    "columnnames": ["id"],
                    "columnvalues": [1],
                    "oldkeys": "not-a-dict",
                }
            ]
        },
    ],
)
def test_wal2json_decoder_rejects_malformed_payloads(
    payload: dict[str, object],
) -> None:
    decoder = PostgresLogicalStreamDecoder()
    with pytest.raises(ValueError):
        decoder.decode_wal2json_payload(payload)


@pytest.mark.parametrize(
    ("table", "action", "old_tuple", "new_tuple"),
    [
        ("orders", "X", None, None),
        ("", "U", {"id": 1}, {"id": 1}),
        ("orders", "U", ["bad"], {"id": 1}),  # type: ignore[list-item]
        ("orders", "I", {"id": 1}, {"id": 1}),
        ("orders", "D", {"id": 1}, {"id": 1}),
    ],
)
def test_pgoutput_decoder_rejects_malformed_payloads(
    table: str,
    action: str,
    old_tuple: dict[str, object] | None,
    new_tuple: dict[str, object] | None,
) -> None:
    decoder = PostgresLogicalStreamDecoder()
    with pytest.raises(ValueError):
        decoder.decode_pgoutput_dict(table, action, old_tuple, new_tuple)


# ---------------------------------------------------------------------------
# 3. Store Adapters, Receipt Cap (A-45), CACHE-02 & CACHE-03 Fixes
# ---------------------------------------------------------------------------


def test_in_memory_store_adapter_default_certificate_cap_is_100k() -> None:
    store = InMemoryStoreAdapter()
    assert DEFAULT_MAX_CERTIFICATES == 100_000
    assert store.max_certificates == DEFAULT_MAX_CERTIFICATES


@pytest.mark.parametrize("bad_cap", [0, -1, True, False, "100"])
def test_in_memory_store_adapter_rejects_invalid_certificate_cap(
    bad_cap: object,
) -> None:
    with pytest.raises(ValueError, match="max_certificates must be a positive int"):
        InMemoryStoreAdapter(max_certificates=bad_cap)  # type: ignore[arg-type]


def test_in_memory_store_adapter_refuses_new_receipt_above_cap_before_mutation() -> (
    None
):
    store = InMemoryStoreAdapter(max_certificates=1)
    store.set("k1", "v1")
    store.set("k2", "v2")

    first = Decision.preserve(
        "unrelated_relation",
        Certificate(
            shape="paid_orders_sum",
            event_id="evt_1",
            relation="orders",
            decision_kind=DecisionKind.PRESERVE,
            reason_code="unrelated_relation",
        ),
    )
    second = Decision.invalidate(
        "predicate_transition",
        Certificate(
            shape="paid_orders_sum",
            event_id="evt_2",
            relation="orders",
            decision_kind=DecisionKind.INVALIDATE,
            reason_code="predicate_transition",
        ),
    )

    store.apply_certified_decision("k1", first)
    assert len(store.get_certificates()) == 1

    with pytest.raises(StoreApplicationError, match="receipt cap of 1"):
        store.apply_certified_decision("k2", second)

    # Pre-mutation refusal: k2 is not deleted when receipt capacity is exceeded.
    assert store.get("k2") == "v2"
    assert len(store.get_certificates()) == 1


def test_store_adapters_downgrade_unexecuted_repair_to_invalidation() -> None:
    shape = _orders_shape()
    event = WriteEvent(
        relation="orders",
        old={"id": 1, "customer_id": 10, "status": "paid", "amount": 50},
        new={"id": 1, "customer_id": 10, "status": "paid", "amount": 70},
        event_id="evt_repair_candidate",
    )
    proposed = certify_event(shape, event)
    assert proposed.kind == DecisionKind.REPAIR
    before = asdict(proposed.certificate)

    memory_store = InMemoryStoreAdapter()
    memory_store.set("paid_orders_sum", {"10": 50})
    applied_memory = memory_store.apply_certified_decision("paid_orders_sum", proposed)

    assert applied_memory.decision_kind == DecisionKind.INVALIDATE
    assert applied_memory.reason_code == "repair_execution_unavailable"
    assert applied_memory.repair_program is None
    assert memory_store.get("paid_orders_sum") is None
    assert asdict(proposed.certificate) == before

    client = _FakeRedisClient()
    redis_store = RedisStoreAdapter(client)
    redis_store.set("paid_orders_sum", {"10": 50})
    applied_redis = redis_store.apply_certified_decision("paid_orders_sum", proposed)

    assert applied_redis.decision_kind == DecisionKind.INVALIDATE
    assert applied_redis.reason_code == "repair_execution_unavailable"
    assert redis_store.get("paid_orders_sum") is None
    receipt = json.loads(client.data["smpl:cert:paid_orders_sum:evt_repair_candidate"])
    assert receipt["decision"] == "invalidate"
    assert receipt["reason"] == "repair_execution_unavailable"


@pytest.mark.parametrize("failure", ["delete", "read", "remaining-null"])
def test_memory_store_failures_do_not_append_success_receipt(failure: str) -> None:
    adapter = InMemoryStoreAdapter()
    adapter.set("paid_orders_sum", None)
    cert = Certificate(
        shape="paid_orders_sum",
        event_id="evt_fail",
        relation="orders",
        decision_kind=DecisionKind.INVALIDATE,
        reason_code="predicate_transition",
    )
    decision = Decision.invalidate("predicate_transition", cert)
    method = "get" if failure == "read" else "delete"
    kwargs = (
        {"return_value": False}
        if failure == "remaining-null"
        else {"side_effect": OSError("injected")}
    )
    with patch.object(adapter, method, **kwargs):
        with pytest.raises(StoreApplicationError):
            adapter.apply_certified_decision("paid_orders_sum", decision)
    assert adapter.get_certificates() == []


def test_redis_store_failures_raise_store_application_error() -> None:
    cert = Certificate(
        shape="paid_orders_sum",
        event_id="evt_fail",
        relation="orders",
        decision_kind=DecisionKind.INVALIDATE,
        reason_code="predicate_transition",
    )
    decision = Decision.invalidate("predicate_transition", cert)

    for kwargs in (
        {"fail_delete": True},
        {"fail_read": True},
        {"sticky_delete": True},
        {"fail_receipt": True},
        {"unacknowledged_receipt": True},
    ):
        client = _FakeRedisClient(**kwargs)  # type: ignore[arg-type]
        redis_store = RedisStoreAdapter(client)
        redis_store.data_seed = True  # type: ignore[attr-defined]
        client.data["paid_orders_sum"] = json.dumps({"10": 50})
        with pytest.raises(StoreApplicationError):
            redis_store.apply_certified_decision("paid_orders_sum", decision)
        assert "smpl:cert:paid_orders_sum:evt_fail" not in client.data


def test_cache_02_store_adapter_rejects_conflicting_duplicate_receipt_key() -> None:
    """
    Regression test for CACHE-02: if two events for the same cache key carry
    the same `event_id` with conflicting certificate contents, the store adapter
    rejects the overwrite with `StoreApplicationError` rather than silently
    clobbering the prior receipt.
    """
    store = InMemoryStoreAdapter()
    store.set("k1", "v1")

    first = Decision.preserve(
        "disjoint_columns",
        Certificate(
            shape="paid_orders_sum",
            event_id="dup_evt",
            relation="orders",
            decision_kind=DecisionKind.PRESERVE,
            reason_code="disjoint_columns",
        ),
    )
    conflicting = Decision.invalidate(
        "predicate_transition",
        Certificate(
            shape="paid_orders_sum",
            event_id="dup_evt",
            relation="orders",
            decision_kind=DecisionKind.INVALIDATE,
            reason_code="predicate_transition",
        ),
    )

    store.apply_certified_decision("k1", first)
    # Idempotent replay of the exact same decision is allowed:
    store.apply_certified_decision("k1", first)

    with pytest.raises(StoreApplicationError, match="conflicting receipt"):
        store.apply_certified_decision("k1", conflicting)

    # Prior value and prior receipt remain intact:
    assert store.get("k1") == "v1"
    assert store.get_certificates()[0].decision_kind == DecisionKind.PRESERVE


def test_cache_03_stored_receipt_is_isolated_from_caller_mutation() -> None:
    """
    Regression test for CACHE-03: mutating the caller's Certificate or
    returned Certificate after `apply_certified_decision()` does not corrupt
    the stored receipt inside `InMemoryStoreAdapter`.
    """
    cert = Certificate(
        shape="paid_orders_sum",
        event_id="evt_immutable",
        relation="orders",
        decision_kind=DecisionKind.PRESERVE,
        reason_code="disjoint_columns",
        required_evidence=["amount", "customer_id", "status"],
        available_evidence=["amount", "customer_id", "status"],
    )
    decision = Decision.preserve("disjoint_columns", cert)

    mem_store = InMemoryStoreAdapter()
    mem_store.set("paid_orders_sum", {"10": 50})
    returned = mem_store.apply_certified_decision("paid_orders_sum", decision)

    # Mutate both caller's original certificate and returned certificate
    cert.reason_code = "tampered_caller_reason"
    cert.required_evidence.append("injected_col")
    returned.reason_code = "tampered_returned_reason"
    returned.available_evidence.append("injected_avail")

    stored = mem_store.get_certificates()[0]
    assert stored.reason_code == "disjoint_columns"
    assert stored.required_evidence == ["amount", "customer_id", "status"]
    assert stored.available_evidence == ["amount", "customer_id", "status"]


# ---------------------------------------------------------------------------
# 4. RegisteredShapesRegistry & CACHE-01 Join Regression Tests
# ---------------------------------------------------------------------------


def test_registry_reports_effective_store_decisions_and_preserves_failure_atomicity() -> (
    None
):
    shape = _orders_shape()
    event = WriteEvent(
        relation="orders",
        old={"id": 1, "customer_id": 10, "status": "paid", "amount": 50},
        new={"id": 1, "customer_id": 10, "status": "paid", "amount": 70},
        event_id="evt_registry_repair_candidate",
    )

    registry = RegisteredShapesRegistry()
    registry.register_shape(shape)
    registry.store.set("paid_orders_sum", {"10": 50})

    results = registry.process_write_event(event)

    assert len(results) == 1
    assert results[0]["decision"] == "invalidate"
    assert results[0]["proposed_decision"] == "repair"
    assert results[0]["reason"] == "repair_execution_unavailable"
    assert registry.decision_counts == {
        "preserve": 0,
        "repair": 0,
        "invalidate": 1,
        "unsupported": 0,
    }
    assert registry.store.get("paid_orders_sum") is None

    broken_registry = RegisteredShapesRegistry()
    broken_registry.register_shape(shape)
    with patch.object(broken_registry.store, "delete", side_effect=OSError("injected")):
        with pytest.raises(StoreApplicationError):
            broken_registry.process_write_event(event)
    assert sum(broken_registry.decision_counts.values()) == 0
    assert broken_registry.store.get_certificates() == []


def test_cache_01_join_query_does_not_emit_false_preserve_on_joined_table_delete() -> (
    None
):
    """
    Regression test for CACHE-01:
    1. `check_cdc_evidence` on an unaggregated multi-table JOIN query refuses
       with `DecisionKind.UNSUPPORTED` (`unsupported_sql: Join`) rather than
       emitting a false `PRESERVE("unrelated_relation")` when a row in the
       joined `orders` table is deleted.
    2. For supported multi-table equijoin aggregate queries (`parse_join_sql` +
       `certify_join_event`), deleting or updating a row in a joined table
       is certified against the joined relation and never ignored as an
       `unrelated_relation`.
    """
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
    conn.execute(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER, total INTEGER)"
    )
    conn.execute("INSERT INTO users VALUES (1, 'Ada')")
    conn.execute("INSERT INTO orders VALUES (10, 1, 100)")

    join_sql = "SELECT users.name, orders.total FROM users JOIN orders ON users.id = orders.user_id"
    before = conn.execute(join_sql).fetchall()
    conn.execute("DELETE FROM orders WHERE id = 10")
    after = conn.execute(join_sql).fetchall()
    assert before != after

    delete_orders_evt = WriteEvent(
        relation="orders",
        old={"id": 10, "user_id": 1, "total": 100},
        new={},
        event_id="evt_delete_joined_order",
    )

    # 1. Single-table SQL checker refuses JOIN queries fail-closed:
    single_decision = check_cdc_evidence(join_sql, delete_orders_evt)
    assert single_decision.kind == DecisionKind.UNSUPPORTED
    assert "Join" in single_decision.reason

    # 2. Multi-table join shape tracks all joined relations (users and orders):
    agg_join_sql = (
        "SELECT users.name, SUM(orders.total) "
        "FROM orders JOIN users ON orders.user_id = users.id "
        "GROUP BY users.name"
    )
    join_res = parse_join_sql(agg_join_sql, name="user_order_totals")
    assert join_res.is_supported and join_res.shape is not None

    # Deleting from either `orders` or `users` is recognized as a participating relation:
    dec_orders = certify_join_event(join_res.shape, delete_orders_evt, aux_state=None)
    assert dec_orders.kind == DecisionKind.INVALIDATE
    assert dec_orders.reason != "unrelated_relation"

    delete_users_evt = WriteEvent(
        relation="users",
        old={"id": 1, "name": "Ada"},
        new={},
        event_id="evt_delete_joined_user",
    )
    dec_users = certify_join_event(join_res.shape, delete_users_evt, aux_state=None)
    assert dec_users.kind == DecisionKind.INVALIDATE
    assert dec_users.reason != "unrelated_relation"


def test_sql_checker_agrees_with_certify_event_on_supported_queries() -> None:
    sql = "SELECT customer_id, SUM(amount) FROM orders WHERE status = 'paid' GROUP BY customer_id"
    shape = _orders_shape()
    events = [
        WriteEvent(
            relation="orders",
            old={
                "id": 1,
                "customer_id": 10,
                "status": "paid",
                "amount": 50,
                "notes": "a",
            },
            new={
                "id": 1,
                "customer_id": 10,
                "status": "paid",
                "amount": 50,
                "notes": "b",
            },
            event_id="evt_preserve",
        ),
        WriteEvent(
            relation="orders",
            old={"id": 1, "customer_id": 10, "status": "paid", "amount": 50},
            new={"id": 1, "customer_id": 10, "status": "paid", "amount": 80},
            event_id="evt_repair",
        ),
        WriteEvent(
            relation="orders",
            old={"id": 1, "customer_id": 10, "status": "pending", "amount": 50},
            new={"id": 1, "customer_id": 10, "status": "paid", "amount": 50},
            event_id="evt_entry_repair",
        ),
    ]

    for evt in events:
        d_sql = check_cdc_evidence(sql, evt)
        d_cert = certify_event(shape, evt)
        assert d_sql.kind == d_cert.kind
        assert d_sql.reason == d_cert.reason


def test_aggregate_transition_matrix_preserve_repair_and_zero_group_eviction() -> None:
    shape = _orders_shape()
    cache = AggregateCache.from_rows(
        shape,
        [{"id": 1, "customer_id": 10, "status": "paid", "amount": 50}],
    )
    assert cache.values[10] == 50

    # 1. Same-group value change -> in-place repair
    d1 = process_event(
        shape,
        cache,
        WriteEvent(
            relation="orders",
            old={"id": 1, "customer_id": 10, "status": "paid", "amount": 50},
            new={"id": 1, "customer_id": 10, "status": "paid", "amount": 80},
            event_id="e1",
        ),
    )
    assert d1.kind == DecisionKind.REPAIR
    assert cache.values[10] == 80

    # 2. Update paid -> pending (exits predicate) -> group row count drops to 0 and group is evicted
    d2 = process_event(
        shape,
        cache,
        WriteEvent(
            relation="orders",
            old={"id": 1, "customer_id": 10, "status": "paid", "amount": 80},
            new={"id": 1, "customer_id": 10, "status": "pending", "amount": 80},
            event_id="e2",
        ),
    )
    assert d2.kind == DecisionKind.REPAIR
    assert 10 not in cache.values

    # 3. Unseeded totals-only cache (`AggregateCache({10: 50})`) refuses repair on membership removal
    totals_only_cache = AggregateCache({10: 50})
    d3 = process_event(
        shape,
        totals_only_cache,
        WriteEvent(
            relation="orders",
            old={"id": 1, "customer_id": 10, "status": "paid", "amount": 50},
            new={"id": 1, "customer_id": 10, "status": "pending", "amount": 50},
            event_id="e3",
        ),
    )
    assert d3.kind == DecisionKind.INVALIDATE
    assert d3.reason == "missing_aggregate_state"


def test_interleaved_repopulation_between_delete_and_readback_raises_without_receipt() -> (
    None
):
    """
    In-process race simulation (no external Redis cluster required): if a
    concurrent writer repopulates the cache key after `delete(key)` succeeds
    but before the post-eviction readback `get(key)` completes, both
    `InMemoryStoreAdapter` and `RedisStoreAdapter` raise `StoreApplicationError`
    and record no success receipt.
    """
    cert = Certificate(
        shape="paid_orders_sum",
        event_id="evt_interleaved_race",
        relation="orders",
        decision_kind=DecisionKind.INVALIDATE,
        reason_code="predicate_transition",
    )
    decision = Decision.invalidate("predicate_transition", cert)

    # 1. InMemoryStoreAdapter: simulate interleaved writer repopulating key right after delete
    mem_store = InMemoryStoreAdapter()
    mem_store.set("paid_orders_sum", {"10": 50})
    orig_delete = mem_store.delete

    def _delete_then_concurrent_repopulate(k: str) -> bool:
        removed = orig_delete(k)
        mem_store.set(k, {"10": 999})  # interleaved writer repopulates stale/new value
        return removed

    with patch.object(
        mem_store, "delete", side_effect=_delete_then_concurrent_repopulate
    ):
        with pytest.raises(StoreApplicationError, match="remains after eviction"):
            mem_store.apply_certified_decision("paid_orders_sum", decision)
    assert mem_store.get_certificates() == []

    # 2. RedisStoreAdapter with in-process fake client: delete removes key, then
    # concurrent writer repopulates before readback `get(key)` runs
    client = _FakeRedisClient()
    client.data["paid_orders_sum"] = json.dumps({"10": 50})
    redis_store = RedisStoreAdapter(client)

    def _redis_delete_then_repopulate(k: str) -> int:
        client.data.pop(k, None)
        client.data[k] = json.dumps({"10": 999})
        return 1

    with patch.object(client, "delete", side_effect=_redis_delete_then_repopulate):
        with pytest.raises(StoreApplicationError, match="remains after eviction"):
            redis_store.apply_certified_decision("paid_orders_sum", decision)
    assert "smpl:cert:paid_orders_sum:evt_interleaved_race" not in client.data


# ---------------------------------------------------------------------------
# 5. Hypothesis Fuzzing: Multi-Table Join WAL Transactions & SQLite Trigger Oracle
# ---------------------------------------------------------------------------

_TX_OP_STRATEGY = st.fixed_dictionaries(
    {
        "target": st.sampled_from(
            [
                "insert_order",
                "update_order_amount",
                "update_order_status",
                "update_order_memo",
                "delete_order",
                "update_customer_tier",
                "update_customer_notes",
                "insert_audit",
            ]
        ),
        "order_id": st.integers(min_value=1, max_value=6),
        "customer_id": st.integers(min_value=1, max_value=3),
        "amount": st.integers(min_value=5, max_value=150),
        "status": st.sampled_from(["paid", "pending"]),
        "tier": st.sampled_from(["gold", "silver", "bronze"]),
        "note": st.sampled_from(["n1", "n2", "n3"]),
    }
)

_TX_BATCH_STRATEGY = st.lists(
    st.fixed_dictionaries(
        {
            "commit": st.booleans(),
            "ops": st.lists(_TX_OP_STRATEGY, min_size=1, max_size=3),
        }
    ),
    min_size=1,
    max_size=8,
)


def _setup_sqlite_trigger_cdc_oracle() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE customers (
            id INTEGER PRIMARY KEY,
            tier TEXT NOT NULL,
            notes TEXT NOT NULL
        );
        CREATE TABLE orders (
            id INTEGER PRIMARY KEY,
            customer_id INTEGER NOT NULL,
            status TEXT NOT NULL,
            amount INTEGER NOT NULL,
            memo TEXT NOT NULL
        );
        CREATE TABLE audit_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            msg TEXT NOT NULL
        );
        CREATE TABLE _cdc_outbox (
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            relation TEXT NOT NULL,
            op TEXT NOT NULL,
            old_json TEXT,
            new_json TEXT
        );

        CREATE TRIGGER trg_customers_ai AFTER INSERT ON customers BEGIN
            INSERT INTO _cdc_outbox(relation, op, old_json, new_json)
            VALUES ('customers', 'c', NULL,
                json_object('id', NEW.id, 'tier', NEW.tier, 'notes', NEW.notes));
        END;
        CREATE TRIGGER trg_customers_au AFTER UPDATE ON customers BEGIN
            INSERT INTO _cdc_outbox(relation, op, old_json, new_json)
            VALUES ('customers', 'u',
                json_object('id', OLD.id, 'tier', OLD.tier, 'notes', OLD.notes),
                json_object('id', NEW.id, 'tier', NEW.tier, 'notes', NEW.notes));
        END;
        CREATE TRIGGER trg_customers_ad AFTER DELETE ON customers BEGIN
            INSERT INTO _cdc_outbox(relation, op, old_json, new_json)
            VALUES ('customers', 'd',
                json_object('id', OLD.id, 'tier', OLD.tier, 'notes', OLD.notes), NULL);
        END;

        CREATE TRIGGER trg_orders_ai AFTER INSERT ON orders BEGIN
            INSERT INTO _cdc_outbox(relation, op, old_json, new_json)
            VALUES ('orders', 'c', NULL,
                json_object('id', NEW.id, 'customer_id', NEW.customer_id,
                            'status', NEW.status, 'amount', NEW.amount, 'memo', NEW.memo));
        END;
        CREATE TRIGGER trg_orders_au AFTER UPDATE ON orders BEGIN
            INSERT INTO _cdc_outbox(relation, op, old_json, new_json)
            VALUES ('orders', 'u',
                json_object('id', OLD.id, 'customer_id', OLD.customer_id,
                            'status', OLD.status, 'amount', OLD.amount, 'memo', OLD.memo),
                json_object('id', NEW.id, 'customer_id', NEW.customer_id,
                            'status', NEW.status, 'amount', NEW.amount, 'memo', NEW.memo));
        END;
        CREATE TRIGGER trg_orders_ad AFTER DELETE ON orders BEGIN
            INSERT INTO _cdc_outbox(relation, op, old_json, new_json)
            VALUES ('orders', 'd',
                json_object('id', OLD.id, 'customer_id', OLD.customer_id,
                            'status', OLD.status, 'amount', OLD.amount, 'memo', OLD.memo),
                NULL);
        END;

        CREATE TRIGGER trg_audit_ai AFTER INSERT ON audit_log BEGIN
            INSERT INTO _cdc_outbox(relation, op, old_json, new_json)
            VALUES ('audit_log', 'c', NULL, json_object('id', NEW.id, 'msg', NEW.msg));
        END;

        INSERT INTO customers VALUES (1, 'gold', 'init'), (2, 'silver', 'init'), (3, 'bronze', 'init');
        INSERT INTO orders VALUES
            (1, 1, 'paid', 100, 'm0'),
            (2, 2, 'paid', 50, 'm0'),
            (3, 3, 'pending', 75, 'm0');
        DELETE FROM _cdc_outbox;
        """)
    return conn


def _drain_outbox_as_debezium_payloads(
    conn: sqlite3.Connection, tx_id: str, lsn_Counter: list[int]
) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT seq, relation, op, old_json, new_json FROM _cdc_outbox ORDER BY seq"
    ).fetchall()
    conn.execute("DELETE FROM _cdc_outbox")
    payloads: list[dict[str, Any]] = []
    for r in rows:
        lsn_Counter[0] += 1
        lsn_str = f"0/{lsn_Counter[0]:06X}"
        payloads.append(
            {
                "op": r["op"],
                "source": {"table": r["relation"], "lsn": lsn_str, "txId": tx_id},
                "transaction": {"id": tx_id},
                "before": json.loads(r["old_json"]) if r["old_json"] else None,
                "after": json.loads(r["new_json"]) if r["new_json"] else None,
            }
        )
    return payloads


def _query_join_oracle(conn: sqlite3.Connection, sql: str) -> dict[Any, Decimal]:
    rows = conn.execute(sql).fetchall()
    return {r[0]: Decimal(r[1]) for r in rows if r[1] is not None}


@settings(max_examples=35, deadline=None)
@given(tx_batches=_TX_BATCH_STRATEGY)
def test_hypothesis_join_wal_tx_interleaving_and_registry_sqlite_oracle(
    tx_batches: list[dict[str, Any]],
) -> None:
    """
    In-process Hypothesis property test:
    1. Executes multi-statement transactions (`BEGIN` / `COMMIT` / `ROLLBACK`)
       against an in-memory SQLite database instrumented with row-level CDC
       triggers (`_cdc_outbox`) across `customers`, `orders`, and `audit_log`.
    2. Streams the resulting WAL envelopes through `WalStreamProcessor` for a
       `MultiTableJoinShape` (`orders JOIN customers`) and verifies that
       incremental join repair + `ROLLBACK` discard + rebuild callbacks match
       the live SQLite query after every transaction.
    3. Simultaneously applies committed `WriteEvent`s through
       `RegisteredShapesRegistry` (housing both the join shape and single-table
       `paid_orders_sum` shape) and checks that `PRESERVE` retains exact SQLite
       parity while `INVALIDATE` evicts the store entry and records detached
       receipts matching `decision_counts`.
    """
    conn = _setup_sqlite_trigger_cdc_oracle()
    join_sql = (
        "SELECT customers.tier, SUM(orders.amount) "
        "FROM orders JOIN customers ON orders.customer_id = customers.id "
        "WHERE orders.status = 'paid' "
        "GROUP BY customers.tier"
    )
    single_sql = (
        "SELECT customer_id, SUM(amount) "
        "FROM orders WHERE status = 'paid' "
        "GROUP BY customer_id"
    )

    join_res = parse_join_sql(join_sql, name="tier_paid_revenue")
    assert join_res.is_supported and join_res.shape is not None
    join_shape = join_res.shape
    single_shape = _orders_shape()

    def _snapshot_tables() -> dict[str, list[dict[str, Any]]]:
        return {
            "customers": [
                dict(r) for r in conn.execute("SELECT * FROM customers").fetchall()
            ],
            "orders": [
                dict(r) for r in conn.execute("SELECT * FROM orders").fetchall()
            ],
        }

    def _rebuild_join_state() -> tuple[AggregateCache, JoinAuxState]:
        tables = _snapshot_tables()
        new_aux = JoinAuxState.from_tables(join_shape, tables)
        new_cache = rebuild_join_cache(join_shape, tables, aux_state=new_aux)
        return new_cache, new_aux

    cache, aux_state = _rebuild_join_state()
    wal_proc = WalStreamProcessor(shape=join_shape, aux_state=aux_state)

    registry = RegisteredShapesRegistry()
    registry.register_shape(join_shape)
    registry.register_shape(single_shape)
    registry.store.set(
        join_shape.name,
        {k: int(v) for k, v in _query_join_oracle(conn, join_sql).items()},
    )
    registry.store.set(
        single_shape.name,
        {k: int(v) for k, v in _query_join_oracle(conn, single_sql).items()},
    )

    lsn_counter = [100]

    for tx_idx, tx in enumerate(tx_batches):
        tx_id = f"tx_{tx_idx}"
        lsn_counter[0] += 1
        begin_lsn = f"0/{lsn_counter[0]:06X}"

        conn.execute(f"SAVEPOINT sp_{tx_idx}")
        for op in tx["ops"]:
            target = op["target"]
            oid = op["order_id"]
            cid = op["customer_id"]
            if target == "insert_order":
                conn.execute(
                    "INSERT OR REPLACE INTO orders VALUES (?, ?, ?, ?, ?)",
                    (oid, cid, op["status"], op["amount"], op["note"]),
                )
            elif target == "update_order_amount":
                conn.execute(
                    "UPDATE orders SET amount = ? WHERE id = ?",
                    (op["amount"], oid),
                )
            elif target == "update_order_status":
                conn.execute(
                    "UPDATE orders SET status = ? WHERE id = ?",
                    (op["status"], oid),
                )
            elif target == "update_order_memo":
                conn.execute(
                    "UPDATE orders SET memo = ? WHERE id = ?",
                    (op["note"], oid),
                )
            elif target == "delete_order":
                conn.execute("DELETE FROM orders WHERE id = ?", (oid,))
            elif target == "update_customer_tier":
                conn.execute(
                    "UPDATE customers SET tier = ? WHERE id = ?",
                    (op["tier"], cid),
                )
            elif target == "update_customer_notes":
                conn.execute(
                    "UPDATE customers SET notes = ? WHERE id = ?",
                    (op["note"], cid),
                )
            elif target == "insert_audit":
                conn.execute(
                    "INSERT INTO audit_log(msg) VALUES (?)",
                    (op["note"],),
                )

        dml_payloads = _drain_outbox_as_debezium_payloads(conn, tx_id, lsn_counter)

        # Feed BEGIN and buffered DML records into WalStreamProcessor
        decs_begin, cache = wal_proc.ingest(
            {"status": "BEGIN", "id": tx_id, "lsn": begin_lsn},
            cache,
            on_invalidate=_rebuild_join_state,
        )
        assert decs_begin == []

        for p in dml_payloads:
            decs_mid, cache = wal_proc.ingest(
                p, cache, on_invalidate=_rebuild_join_state
            )
            assert decs_mid == []

        lsn_counter[0] += 1
        end_lsn = f"0/{lsn_counter[0]:06X}"

        if tx["commit"]:
            conn.execute(f"RELEASE SAVEPOINT sp_{tx_idx}")
            decs_end, cache = wal_proc.ingest(
                {
                    "status": "COMMIT",
                    "id": tx_id,
                    "lsn": end_lsn,
                    "event_count": len(dml_payloads),
                },
                cache,
                on_invalidate=_rebuild_join_state,
            )
            assert len(decs_end) == max(1, len(dml_payloads))

            # Apply committed events to RegisteredShapesRegistry and check store state
            for p in dml_payloads:
                write_evt = adapt_wal_payload(p)
                reg_results = registry.process_write_event(write_evt)
                for res in reg_results:
                    s_name = res["shape"]
                    if res["decision"] in ("invalidate", "unsupported"):
                        assert registry.store.get(s_name) is None
                        # Repopulate store from SQLite oracle after eviction
                        oracle_sql = (
                            join_sql if s_name == join_shape.name else single_sql
                        )
                        registry.store.set(
                            s_name,
                            {
                                k: int(v)
                                for k, v in _query_join_oracle(conn, oracle_sql).items()
                            },
                        )
        else:
            conn.execute(f"ROLLBACK TO SAVEPOINT sp_{tx_idx}")
            conn.execute(f"RELEASE SAVEPOINT sp_{tx_idx}")
            conn.execute("DELETE FROM _cdc_outbox")
            decs_rb, cache = wal_proc.ingest(
                {"status": "ROLLBACK", "id": tx_id, "lsn": end_lsn},
                cache,
                on_invalidate=_rebuild_join_state,
            )
            assert len(decs_rb) == 1
            assert decs_rb[0].kind == DecisionKind.PRESERVE
            assert decs_rb[0].reason == "transaction_rollback"

        # After every COMMIT or ROLLBACK:
        # 1. WalStreamProcessor's incremental join AggregateCache matches SQLite oracle
        expected_join = _query_join_oracle(conn, join_sql)
        assert cache.values == expected_join

        # 2. RegisteredShapesRegistry store entries match SQLite oracle
        assert registry.store.get(join_shape.name) == {
            k: int(v) for k, v in expected_join.items()
        }
        expected_single = _query_join_oracle(conn, single_sql)
        assert registry.store.get(single_shape.name) == {
            k: int(v) for k, v in expected_single.items()
        }

    # Finalize stream and verify receipt count invariant
    decs_fin, cache = wal_proc.finalize(cache, on_invalidate=_rebuild_join_state)
    assert decs_fin == []
    assert len(registry.store.get_certificates()) == sum(
        registry.decision_counts.values()
    )
    conn.close()


@settings(max_examples=30, deadline=None)
@given(tx_batches=_TX_BATCH_STRATEGY)
def test_hypothesis_bounded_join_aux_eviction_and_wal_tx_rebuild_oracle(
    tx_batches: list[dict[str, Any]],
) -> None:
    """
    In-process Hypothesis property test under tight auxiliary capacity bounds
    (`max_total_rows=5, max_tombstones=2`): when multi-table WAL transactions
    exceed `JoinAuxState` row or tombstone capacity and trigger fail-closed
    invalidation (`evicted_join_auxiliary_key` / `tombstone_capacity_exceeded`),
    `WalStreamProcessor`'s `on_invalidate` rebuild callback restores `cache` and
    `aux_state` so the maintained aggregate matches the SQLite oracle after
    every committed or rolled-back transaction.
    """
    conn = _setup_sqlite_trigger_cdc_oracle()
    join_sql = (
        "SELECT customers.tier, SUM(orders.amount) "
        "FROM orders JOIN customers ON orders.customer_id = customers.id "
        "WHERE orders.status = 'paid' "
        "GROUP BY customers.tier"
    )
    join_res = parse_join_sql(join_sql, name="tier_paid_revenue_bounded")
    assert join_res.is_supported and join_res.shape is not None
    join_shape = join_res.shape

    def _snapshot_tables() -> dict[str, list[dict[str, Any]]]:
        return {
            "customers": [
                dict(r) for r in conn.execute("SELECT * FROM customers").fetchall()
            ],
            "orders": [
                dict(r) for r in conn.execute("SELECT * FROM orders").fetchall()
            ],
        }

    def _rebuild_bounded_join_state() -> tuple[AggregateCache, JoinAuxState]:
        tables = _snapshot_tables()
        # Seed full cache from SQLite tables, then bound aux_state for subsequent streaming
        full_cache = rebuild_join_cache(join_shape, tables)
        bounded_aux = JoinAuxState.from_tables(
            join_shape,
            tables,
            max_total_rows=5,
            max_tombstones=2,
            eviction_policy="wtinylfu",
        )
        return full_cache, bounded_aux

    cache, aux_state = _rebuild_bounded_join_state()
    wal_proc = WalStreamProcessor(shape=join_shape, aux_state=aux_state)
    lsn_counter = [500]

    for tx_idx, tx in enumerate(tx_batches):
        tx_id = f"btx_{tx_idx}"
        lsn_counter[0] += 1
        begin_lsn = f"0/{lsn_counter[0]:06X}"

        conn.execute(f"SAVEPOINT bsp_{tx_idx}")
        for op in tx["ops"]:
            target = op["target"]
            oid = op["order_id"]
            cid = op["customer_id"]
            if target == "insert_order":
                conn.execute(
                    "INSERT OR REPLACE INTO orders VALUES (?, ?, ?, ?, ?)",
                    (oid, cid, op["status"], op["amount"], op["note"]),
                )
            elif target == "update_order_amount":
                conn.execute(
                    "UPDATE orders SET amount = ? WHERE id = ?",
                    (op["amount"], oid),
                )
            elif target == "update_order_status":
                conn.execute(
                    "UPDATE orders SET status = ? WHERE id = ?",
                    (op["status"], oid),
                )
            elif target == "update_order_memo":
                conn.execute(
                    "UPDATE orders SET memo = ? WHERE id = ?",
                    (op["note"], oid),
                )
            elif target == "delete_order":
                conn.execute("DELETE FROM orders WHERE id = ?", (oid,))
            elif target == "update_customer_tier":
                conn.execute(
                    "UPDATE customers SET tier = ? WHERE id = ?",
                    (op["tier"], cid),
                )
            elif target == "update_customer_notes":
                conn.execute(
                    "UPDATE customers SET notes = ? WHERE id = ?",
                    (op["note"], cid),
                )
            elif target == "insert_audit":
                conn.execute(
                    "INSERT INTO audit_log(msg) VALUES (?)",
                    (op["note"],),
                )

        dml_payloads = _drain_outbox_as_debezium_payloads(conn, tx_id, lsn_counter)

        _, cache = wal_proc.ingest(
            {"status": "BEGIN", "id": tx_id, "lsn": begin_lsn},
            cache,
            on_invalidate=_rebuild_bounded_join_state,
        )
        for p in dml_payloads:
            _, cache = wal_proc.ingest(
                p, cache, on_invalidate=_rebuild_bounded_join_state
            )

        lsn_counter[0] += 1
        end_lsn = f"0/{lsn_counter[0]:06X}"
        if tx["commit"]:
            conn.execute(f"RELEASE SAVEPOINT bsp_{tx_idx}")
            _, cache = wal_proc.ingest(
                {
                    "status": "COMMIT",
                    "id": tx_id,
                    "lsn": end_lsn,
                    "event_count": len(dml_payloads),
                },
                cache,
                on_invalidate=_rebuild_bounded_join_state,
            )
        else:
            conn.execute(f"ROLLBACK TO SAVEPOINT bsp_{tx_idx}")
            conn.execute(f"RELEASE SAVEPOINT bsp_{tx_idx}")
            conn.execute("DELETE FROM _cdc_outbox")
            _, cache = wal_proc.ingest(
                {"status": "ROLLBACK", "id": tx_id, "lsn": end_lsn},
                cache,
                on_invalidate=_rebuild_bounded_join_state,
            )

        assert cache.values == _query_join_oracle(conn, join_sql)
        assert wal_proc.aux_state is not None
        assert wal_proc.aux_state.total_rows() <= 5

    conn.close()


@settings(max_examples=30, deadline=None)
@given(tx_batches=_TX_BATCH_STRATEGY)
def test_hypothesis_shared_join_aux_pool_multi_query_eviction_contention_wal_oracle(
    tx_batches: list[dict[str, Any]],
) -> None:
    """
    In-process Hypothesis property test of `SharedJoinAuxPool` multi-query
    eviction contention across three concurrent `MultiTableJoinShape` instances
    sharing a single bounded auxiliary row pool (`max_total_rows=5,
    max_tombstones=2`) under interleaved WAL `BEGIN`/`COMMIT`/`ROLLBACK`
    transaction streams.

    Verifies that:
    1. Uncommitted buffered writes inside `BEGIN` do not mutate any query cache.
    2. `ROLLBACK` discards buffered writes and emits `transaction_rollback`
       across all registered queries.
    3. On `COMMIT`, queries that can `KEEP` or `FIX IN PLACE` update in place,
       while queries obstructed by evicted keys or tombstone overflow are
       selectively rebuilt via `only_invalidated=True`.
    4. All three query caches match the independent SQLite oracle after every
       committed or rolled-back transaction while respecting `max_total_rows`
       and `max_tombstones`.
    """
    conn = _setup_sqlite_trigger_cdc_oracle()
    q1_sql = (
        "SELECT customers.tier, SUM(orders.amount) "
        "FROM orders JOIN customers ON orders.customer_id = customers.id "
        "WHERE orders.status = 'paid' "
        "GROUP BY customers.tier"
    )
    q2_sql = (
        "SELECT customers.tier, COUNT(*) "
        "FROM orders JOIN customers ON orders.customer_id = customers.id "
        "WHERE orders.status = 'pending' "
        "GROUP BY customers.tier"
    )
    q3_sql = (
        "SELECT customers.tier, SUM(orders.amount) "
        "FROM orders LEFT JOIN customers ON orders.customer_id = customers.id "
        "GROUP BY customers.tier"
    )

    q1_res = parse_join_sql(q1_sql, name="q1_tier_paid_sum")
    q2_res = parse_join_sql(q2_sql, name="q2_tier_pending_count")
    q3_res = parse_join_sql(q3_sql, name="q3_left_tier_sum")
    assert q1_res.is_supported and q1_res.shape is not None
    assert q2_res.is_supported and q2_res.shape is not None
    assert q3_res.is_supported and q3_res.shape is not None
    q1_shape = q1_res.shape
    q2_shape = q2_res.shape
    q3_shape = q3_res.shape

    def _snapshot_tables() -> dict[str, list[dict[str, Any]]]:
        return {
            "customers": [
                dict(r) for r in conn.execute("SELECT * FROM customers").fetchall()
            ],
            "orders": [
                dict(r) for r in conn.execute("SELECT * FROM orders").fetchall()
            ],
        }

    pool = SharedJoinAuxPool(
        [q1_shape, q2_shape, q3_shape],
        _snapshot_tables(),
        eviction_policy="wtinylfu",
        max_total_rows=5,
        max_tombstones=2,
    )
    lsn_counter = [1000]

    for tx_idx, tx in enumerate(tx_batches):
        tx_id = f"ptx_{tx_idx}"
        lsn_counter[0] += 1
        begin_lsn = f"0/{lsn_counter[0]:06X}"

        pre_tx_snapshots = {
            s.name: dict(pool.caches[s.name].values) for s in pool.shapes
        }

        conn.execute(f"SAVEPOINT psp_{tx_idx}")
        for op in tx["ops"]:
            target = op["target"]
            oid = op["order_id"]
            cid = op["customer_id"]
            if target == "insert_order":
                conn.execute(
                    "INSERT OR REPLACE INTO orders VALUES (?, ?, ?, ?, ?)",
                    (oid, cid, op["status"], op["amount"], op["note"]),
                )
            elif target == "update_order_amount":
                conn.execute(
                    "UPDATE orders SET amount = ? WHERE id = ?",
                    (op["amount"], oid),
                )
            elif target == "update_order_status":
                conn.execute(
                    "UPDATE orders SET status = ? WHERE id = ?",
                    (op["status"], oid),
                )
            elif target == "update_order_memo":
                conn.execute(
                    "UPDATE orders SET memo = ? WHERE id = ?",
                    (op["note"], oid),
                )
            elif target == "delete_order":
                conn.execute("DELETE FROM orders WHERE id = ?", (oid,))
            elif target == "update_customer_tier":
                conn.execute(
                    "UPDATE customers SET tier = ? WHERE id = ?",
                    (op["tier"], cid),
                )
            elif target == "update_customer_notes":
                conn.execute(
                    "UPDATE customers SET notes = ? WHERE id = ?",
                    (op["note"], cid),
                )
            elif target == "insert_audit":
                conn.execute(
                    "INSERT INTO audit_log(msg) VALUES (?)",
                    (op["note"],),
                )

        dml_payloads = _drain_outbox_as_debezium_payloads(conn, tx_id, lsn_counter)

        begin_decs = pool.ingest_wal(
            {"status": "BEGIN", "id": tx_id, "lsn": begin_lsn},
            on_invalidate=_snapshot_tables,
        )
        assert all(d_list == [] for d_list in begin_decs.values())

        for p in dml_payloads:
            mid_decs = pool.ingest_wal(p, on_invalidate=_snapshot_tables)
            assert all(d_list == [] for d_list in mid_decs.values())

        # Uncommitted buffered writes must not alter any query cache before COMMIT
        for s in pool.shapes:
            assert pool.caches[s.name].values == pre_tx_snapshots[s.name]

        lsn_counter[0] += 1
        end_lsn = f"0/{lsn_counter[0]:06X}"
        if tx["commit"]:
            conn.execute(f"RELEASE SAVEPOINT psp_{tx_idx}")
            end_decs = pool.ingest_wal(
                {
                    "status": "COMMIT",
                    "id": tx_id,
                    "lsn": end_lsn,
                    "event_count": len(dml_payloads),
                },
                on_invalidate=_snapshot_tables,
            )
            expected_len = max(1, len(dml_payloads))
            for s in pool.shapes:
                assert len(end_decs[s.name]) == expected_len
                assert end_decs[s.name][-1].certificate.boundary_clock == end_lsn
        else:
            conn.execute(f"ROLLBACK TO SAVEPOINT psp_{tx_idx}")
            conn.execute(f"RELEASE SAVEPOINT psp_{tx_idx}")
            conn.execute("DELETE FROM _cdc_outbox")
            rb_decs = pool.ingest_wal(
                {"status": "ROLLBACK", "id": tx_id, "lsn": end_lsn},
                on_invalidate=_snapshot_tables,
            )
            for s in pool.shapes:
                assert len(rb_decs[s.name]) == 1
                assert rb_decs[s.name][0].kind == DecisionKind.PRESERVE
                assert rb_decs[s.name][0].reason == "transaction_rollback"
                assert rb_decs[s.name][0].certificate.boundary_clock == end_lsn

        assert pool.caches[q1_shape.name].values == _query_join_oracle(conn, q1_sql)
        assert pool.caches[q2_shape.name].values == _query_join_oracle(conn, q2_sql)
        assert pool.caches[q3_shape.name].values == _query_join_oracle(conn, q3_sql)
        assert pool.aux_state.total_rows() <= 5
        assert sum(len(v) for v in pool.aux_state.evicted_pks.values()) <= 2

    fin_decs = pool.finalize_wal(on_invalidate=_snapshot_tables)
    assert all(d_list == [] for d_list in fin_decs.values())
    conn.close()


def test_shared_join_aux_pool_wal_tx_violations_and_selective_rebuild() -> None:
    """
    Verify that `SharedJoinAuxPool.ingest_wal` selectively rebuilds only the
    invalidated query on partial evidence while keeping sibling queries that
    repaired in place, and fails closed on nested `BEGIN` or mismatched `COMMIT`
    event counts.
    """
    q1_res = parse_join_sql(
        "SELECT customers.tier, SUM(orders.amount) "
        "FROM orders JOIN customers ON orders.customer_id = customers.id "
        "WHERE orders.status = 'paid' GROUP BY customers.tier",
        name="q1_paid_sum",
    )
    q2_res = parse_join_sql(
        "SELECT customers.tier, COUNT(*) "
        "FROM orders JOIN customers ON orders.customer_id = customers.id "
        "GROUP BY customers.tier",
        name="q2_all_count",
    )
    assert q1_res.shape is not None and q2_res.shape is not None
    q1, q2 = q1_res.shape, q2_res.shape

    live_tables: dict[str, list[dict[str, Any]]] = {
        "customers": [
            {"id": 1, "tier": "pro"},
            {"id": 2, "tier": "free"},
        ],
        "orders": [
            {"id": 10, "customer_id": 1, "status": "paid", "amount": 100},
        ],
    }

    pool = SharedJoinAuxPool([q1, q2], live_tables, max_total_rows=10)
    assert pool.caches["q1_paid_sum"].values == {"pro": Decimal("100")}
    assert pool.caches["q2_all_count"].values == {"pro": Decimal("1")}

    # Transaction 1: INSERT into orders with `id` and `customer_id`, omitting `status` and `amount`.
    # q2 (`COUNT(*)`) only requires `{id, customer_id}` -> REPAIRS in place.
    # q1 (`SUM(amount) WHERE status = 'paid'`) requires `{id, customer_id, status, amount}` -> INVALIDATES.
    live_tables["orders"].append(
        {"id": 11, "customer_id": 1, "status": "paid", "amount": 50}
    )
    pool.ingest_wal({"status": "BEGIN", "id": "tx1", "lsn": "0/000010"})
    pool.ingest_wal(
        {
            "op": "c",
            "tx_id": "tx1",
            "lsn": "0/000011",
            "source": {"table": "orders", "txId": "tx1", "lsn": "0/000011"},
            "before": None,
            "after": {"id": 11, "customer_id": 1},
        }
    )
    commit_decs = pool.ingest_wal(
        {"status": "COMMIT", "id": "tx1", "lsn": "0/000012", "event_count": 1},
        on_invalidate=lambda: live_tables,
    )
    assert commit_decs["q1_paid_sum"][0].kind == DecisionKind.INVALIDATE
    assert commit_decs["q1_paid_sum"][0].reason == "missing_evidence_for_repair"
    assert commit_decs["q2_all_count"][0].kind == DecisionKind.REPAIR
    assert pool.caches["q1_paid_sum"].values == {"pro": Decimal("150")}
    assert pool.caches["q2_all_count"].values == {"pro": Decimal("2")}

    # Transaction 2: Mismatched event_count on COMMIT triggers transaction_boundary_violation
    pool.ingest_wal({"status": "BEGIN", "id": "tx2", "lsn": "0/000020"})
    viol_decs = pool.ingest_wal(
        {"status": "COMMIT", "id": "tx2", "lsn": "0/000021", "event_count": 3},
        on_invalidate=lambda: live_tables,
    )
    assert viol_decs["q1_paid_sum"][0].kind == DecisionKind.INVALIDATE
    assert viol_decs["q1_paid_sum"][0].reason == "transaction_boundary_violation"
    assert viol_decs["q2_all_count"][0].kind == DecisionKind.INVALIDATE


_COMPLETENESS_CASE_STRATEGY = st.fixed_dictionaries(
    {
        "relation": st.sampled_from(["orders", "customers", "audit_log"]),
        "op": st.sampled_from(["UPDATE", "INSERT", "DELETE", "TRUNCATE"]),
        "old_complete": st.sampled_from([None, True, False]),
        "new_complete": st.sampled_from([None, True, False]),
        "cols_complete": st.sampled_from([None, True, False]),
        "drop_old_fp": st.booleans(),
        "drop_new_fp": st.booleans(),
        "drop_pk": st.booleans(),
        "unavail_kind": st.sampled_from(["none", "fp", "pk", "sec"]),
        "touch_sec": st.booleans(),
        "tamper_changed_cols": st.booleans(),
        "json_kind": st.sampled_from(["scalar", "depth64", "depth65", "cyclic", "nan"]),
    }
)


@settings(max_examples=80, deadline=None)
@given(case=_COMPLETENESS_CASE_STRATEGY)
def test_hypothesis_join_and_extremum_completeness_and_deep_json_guards(
    case: dict[str, Any],
) -> None:
    """
    Hypothesis property test + deterministic boundary checks verifying unified
    fail-closed CDC completeness (`old_image_complete`, `new_image_complete`,
    `changed_cols_complete`), `unavailable_cols`, `security_cols`,
    `changed_cols_mismatch`, unrelated-table `TRUNCATE`, recursive JSON depth > 64 /
    cyclic / NaN guards, cross-type extremum `invalid_evidence_type`, 3-table
    multi-hop join key completeness, and stale state clearing across
    `certify_join_event` and `SortedMultisetExtremumCache.process`.
    """
    join_res = parse_join_sql(
        "SELECT customers.tier, SUM(orders.amount) "
        "FROM orders JOIN customers ON orders.customer_id = customers.id "
        "WHERE orders.status = 'paid' GROUP BY customers.tier",
        name="join_paid_sum",
    )
    assert join_res.is_supported and join_res.shape is not None
    base_join_shape = join_res.shape
    from dataclasses import replace

    join_shape = replace(
        base_join_shape,
        security_cols=frozenset({("orders", "tenant_id"), ("customers", "tenant_id")}),
    )

    ext_shape = QueryShape(
        relation="orders",
        agg_fn="min",
        agg_col="amount",
        group_cols=("customer_id",),
        predicate=Predicate.from_eq("status", "paid"),
        security_cols={"tenant_id"},
        name="min_paid_orders",
    )

    seed_tables = {
        "customers": [
            {"id": 1, "tier": "gold", "tenant_id": "t1", "notes": "init"},
        ],
        "orders": [
            {
                "id": 10,
                "customer_id": 1,
                "status": "paid",
                "amount": Decimal("50"),
                "tenant_id": "t1",
                "memo": "m0",
            },
            {
                "id": 11,
                "customer_id": 1,
                "status": "paid",
                "amount": Decimal("80"),
                "tenant_id": "t1",
                "memo": "m1",
            },
        ],
    }
    aux_state = JoinAuxState.from_tables(join_shape, seed_tables)
    ext_cache = SortedMultisetExtremumCache.from_rows(
        ext_shape, seed_tables["orders"], agg_fn="min", max_window_per_group=2
    )
    assert ext_cache.values == {1: Decimal("50")}

    # Build nested / special JSON value for disjoint column
    json_kind = case["json_kind"]
    if json_kind == "scalar":
        extra_val: Any = "ok"
    elif json_kind == "depth64":
        extra_val = "leaf"
        for _ in range(64):
            extra_val = [extra_val]
    elif json_kind == "depth65":
        extra_val = "leaf"
        for _ in range(65):
            extra_val = [extra_val]
    elif json_kind == "cyclic":
        cyc: list[Any] = []
        cyc.append(cyc)
        extra_val = cyc
    else:
        extra_val = float("nan")

    rel = case["relation"]
    op = case["op"]

    if rel == "orders":
        full_old = {
            "id": 10,
            "customer_id": 1,
            "status": "paid",
            "amount": Decimal("50"),
            "tenant_id": "t1",
            "memo": "old_m",
        }
        full_new = {
            "id": 10,
            "customer_id": 1,
            "status": "paid",
            "amount": Decimal("50"),
            "tenant_id": "t2" if case["touch_sec"] else "t1",
            "memo": extra_val,
        }
        fp_col = "amount"
    elif rel == "customers":
        full_old = {"id": 1, "tier": "gold", "tenant_id": "t1", "notes": "old_n"}
        full_new = {
            "id": 1,
            "tier": "gold",
            "tenant_id": "t2" if case["touch_sec"] else "t1",
            "notes": extra_val,
        }
        fp_col = "tier"
    else:
        full_old = {"id": 99, "msg": "old"}
        full_new = {"id": 99, "msg": extra_val}
        fp_col = "msg"

    if case["drop_old_fp"]:
        full_old.pop(fp_col, None)
    if case["drop_new_fp"]:
        full_new.pop(fp_col, None)

    if op == "INSERT":
        old_payload: dict[str, Any] = {}
        new_payload: dict[str, Any] = dict(full_new)
        if rel in ("orders", "customers"):
            new_payload["id"] = 99
    elif op == "DELETE":
        old_payload = dict(full_old)
        new_payload = {}
    elif op == "TRUNCATE":
        old_payload = {}
        new_payload = {}
    else:
        old_payload = dict(full_old)
        new_payload = dict(full_new)

    if case["drop_pk"]:
        old_payload.pop("id", None)
        new_payload.pop("id", None)

    unavail_cols: set[str] = set()
    if case["unavail_kind"] == "fp":
        unavail_cols.add(fp_col)
    elif case["unavail_kind"] == "pk":
        unavail_cols.add("id")
    elif case["unavail_kind"] == "sec":
        unavail_cols.add("tenant_id")

    changed_cols: set[str] | None = None
    if case["tamper_changed_cols"] and op in ("UPDATE", "INSERT", "DELETE"):
        changed_cols = {"id"}

    evt = WriteEvent(
        relation=rel,
        changed_cols=changed_cols,
        old=old_payload,
        new=new_payload,
        event_id="fuzz_evt",
        operation=op,
        unavailable_cols=unavail_cols,
        old_image_complete=case["old_complete"],
        new_image_complete=case["new_complete"],
        changed_cols_complete=case["cols_complete"],
    )

    join_dec = certify_join_event(join_shape, evt, aux_state=aux_state)
    ext_dec = ext_cache.process(evt)

    # 1. Unrelated relation (including TRUNCATE on unrelated relation) must PRESERVE
    if rel == "audit_log":
        assert join_dec.kind == DecisionKind.PRESERVE
        assert join_dec.reason == "unrelated_relation"
        assert ext_dec.kind == DecisionKind.PRESERVE
        assert ext_dec.reason == "unrelated_relation"
        assert ext_cache.is_invalidated is False
        assert ext_cache.values == {1: Decimal("50")}
        return

    if rel == "customers":
        assert ext_dec.kind == DecisionKind.PRESERVE
        assert ext_dec.reason == "unrelated_relation"
        assert ext_cache.is_invalidated is False
        assert ext_cache.values == {1: Decimal("50")}

    # 2. Same-relation TRUNCATE must INVALIDATE with truncate_event
    if op == "TRUNCATE":
        assert join_dec.kind == DecisionKind.INVALIDATE
        assert join_dec.reason == "truncate_event"
        if rel == "orders":
            assert ext_dec.kind == DecisionKind.INVALIDATE
            assert ext_dec.reason == "truncate_event"
            assert ext_cache.is_invalidated is True
            assert ext_cache.values == {}
            assert ext_cache._windows == {}
            assert ext_cache._group_counts == {}
        return

    # 3. Completeness metadata recorded on certificate when any completeness flag is present
    has_flags = (
        case["old_complete"] is not None
        or case["new_complete"] is not None
        or case["cols_complete"] is not None
    )
    if has_flags:
        assert join_dec.certificate.operation == op
        assert join_dec.certificate.old_image_complete is bool(case["old_complete"])
        assert join_dec.certificate.new_image_complete is bool(case["new_complete"])
        assert join_dec.certificate.changed_cols_complete is bool(case["cols_complete"])
        if rel == "orders":
            assert ext_dec.certificate.operation == op
            assert ext_dec.certificate.old_image_complete is bool(case["old_complete"])
            assert ext_dec.certificate.new_image_complete is bool(case["new_complete"])
            assert ext_dec.certificate.changed_cols_complete is bool(
                case["cols_complete"]
            )

    # 4. Unsupported row value (depth > 64, cyclic, NaN) in new_payload must fail closed
    if json_kind in ("depth65", "cyclic", "nan") and op in ("UPDATE", "INSERT"):
        assert join_dec.kind == DecisionKind.INVALIDATE
        assert join_dec.reason == "unsupported_row_value"
        if rel == "orders":
            assert ext_dec.kind == DecisionKind.INVALIDATE
            assert ext_dec.reason == "unsupported_row_value"

    # 5. Missing PK or unavailable PK on participating join table must fail closed
    if case["unavail_kind"] == "pk":
        assert join_dec.kind == DecisionKind.INVALIDATE
    if has_flags and case["drop_pk"]:
        assert join_dec.kind == DecisionKind.INVALIDATE

    # 6. Any invalidation on SortedMultisetExtremumCache must clear stale values/windows/counts
    if ext_dec.kind == DecisionKind.INVALIDATE:
        assert ext_cache.is_invalidated is True
        assert ext_cache.values == {}
        assert ext_cache._windows == {}
        assert ext_cache._group_counts == {}
    else:
        assert ext_cache.is_invalidated is False
        assert ext_cache.values == {1: Decimal("50")}

    # 7. If all flags are True, no dropped fp/pk, no unavail, no sec touch, no tamper, valid JSON on UPDATE -> disjoint_columns PRESERVE
    if (
        op == "UPDATE"
        and case["old_complete"] is True
        and case["new_complete"] is True
        and case["cols_complete"] is True
        and not case["drop_old_fp"]
        and not case["drop_new_fp"]
        and not case["drop_pk"]
        and case["unavail_kind"] == "none"
        and not case["touch_sec"]
        and not case["tamper_changed_cols"]
        and json_kind in ("scalar", "depth64")
    ):
        assert join_dec.kind == DecisionKind.PRESERVE
        assert join_dec.reason == "disjoint_columns"
        if rel == "orders":
            assert ext_dec.kind == DecisionKind.PRESERVE
            assert ext_dec.reason == "disjoint_columns"

    # 8. Deterministic boundary checks for cross-type extremum bisect & 3-table multi-hop join completeness
    cross_type_cache = SortedMultisetExtremumCache.from_rows(
        replace(ext_shape, security_cols=frozenset()),
        seed_tables["orders"],
        agg_fn="min",
        max_window_per_group=2,
    )
    cross_type_dec = cross_type_cache.process(
        WriteEvent(
            relation="orders",
            new={
                "id": 99,
                "customer_id": 1,
                "status": "paid",
                "amount": "non_numeric_string",
            },
            operation="INSERT",
        )
    )
    assert cross_type_dec.kind == DecisionKind.INVALIDATE
    assert cross_type_dec.reason == "invalid_evidence_type"
    assert cross_type_cache.is_invalidated is True
    assert cross_type_cache.values == {}

    three_hop_res = parse_join_sql(
        "SELECT regions.continent, SUM(orders.amount) "
        "FROM orders "
        "JOIN customers ON orders.customer_id = customers.id "
        "JOIN regions ON customers.region_id = regions.id "
        "WHERE orders.status = 'paid' "
        "GROUP BY regions.continent",
        name="three_hop_join",
    )
    assert three_hop_res.is_supported and three_hop_res.shape is not None
    three_hop_shape = three_hop_res.shape
    three_hop_aux = JoinAuxState.from_tables(
        three_hop_shape,
        {
            "orders": [
                {"id": 10, "customer_id": 1, "status": "paid", "amount": Decimal("50")}
            ],
            "customers": [{"id": 1, "region_id": 7, "notes": "n0"}],
            "regions": [{"id": 7, "continent": "NA"}],
        },
    )
    # Missing middle join key `region_id` on `customers` with old_image_complete=True fails closed with missing_evidence_old
    mid_incomplete = WriteEvent(
        relation="customers",
        old={"id": 1, "notes": "n0"},
        new={"id": 1, "region_id": 7, "notes": "n1"},
        operation="UPDATE",
        old_image_complete=True,
        new_image_complete=True,
        changed_cols_complete=True,
    )
    mid_dec = certify_join_event(three_hop_shape, mid_incomplete, three_hop_aux)
    assert mid_dec.kind == DecisionKind.INVALIDATE
    assert mid_dec.reason == "missing_evidence_old"


def test_store_adapter_in_place_repair_and_cold_rebuild_oracle() -> None:
    shape = _orders_shape()
    repair_event = WriteEvent(
        relation="orders",
        old={"id": 1, "customer_id": 10, "status": "paid", "amount": 50, "notes": "a"},
        new={"id": 1, "customer_id": 10, "status": "paid", "amount": 80, "notes": "a"},
        event_id="evt_repair_1",
        operation="UPDATE",
        old_image_complete=True,
        new_image_complete=True,
        changed_cols_complete=True,
    )
    repair_dec = certify_event(shape, repair_event)
    assert repair_dec.kind == DecisionKind.REPAIR

    # 1a. InMemoryStoreAdapter: default without repaired_value downgrades to INVALIDATE
    mem_store = InMemoryStoreAdapter()
    mem_store.set("paid_orders_sum", {10: 50})
    cert_downgraded = mem_store.apply_certified_decision("paid_orders_sum", repair_dec)
    assert cert_downgraded.decision_kind == DecisionKind.INVALIDATE
    assert cert_downgraded.reason_code == "repair_execution_unavailable"
    assert mem_store.get("paid_orders_sum") is None

    # 1b. InMemoryStoreAdapter: with repaired_value retains value and records REPAIR receipt
    mem_store_rep = InMemoryStoreAdapter()
    mem_store_rep.set("paid_orders_sum", {10: 50})
    cert_rep = mem_store_rep.apply_certified_decision(
        "paid_orders_sum", repair_dec, repaired_value={10: 80}
    )
    assert cert_rep.decision_kind == DecisionKind.REPAIR
    assert cert_rep.reason_code == repair_dec.reason
    assert cert_rep.repair_program == repair_dec.certificate.repair_program
    assert mem_store_rep.get("paid_orders_sum") == {10: 80}
    certs = mem_store_rep.get_certificates()
    assert len(certs) == 1
    assert certs[0].decision_kind == DecisionKind.REPAIR

    # Error handling when repaired_value write or readback fails on InMemoryStoreAdapter
    with pytest.raises(StoreApplicationError, match="readback"):
        mem_store_rep.apply_certified_decision(
            "paid_orders_sum",
            certify_event(
                shape,
                WriteEvent(
                    relation="orders",
                    new={"id": 2, "customer_id": 10, "status": "paid", "amount": 20},
                    event_id="evt_repair_none",
                    operation="INSERT",
                ),
            ),
            repaired_value=None,
        )
    assert mem_store_rep.get("paid_orders_sum") == {10: 80}
    assert len(mem_store_rep.get_certificates()) == 1

    with patch.object(mem_store_rep, "set", lambda k, v: None):
        with pytest.raises(StoreApplicationError, match="readback"):
            mem_store_rep.apply_certified_decision(
                "paid_orders_sum",
                certify_event(
                    shape,
                    WriteEvent(
                        relation="orders",
                        new={
                            "id": 3,
                            "customer_id": 10,
                            "status": "paid",
                            "amount": 20,
                        },
                        event_id="evt_repair_noop_set",
                        operation="INSERT",
                    ),
                ),
                repaired_value={10: 100},
            )
    assert len(mem_store_rep.get_certificates()) == 1

    # 2. RedisStoreAdapter with _FakeRedisClient: default vs repaired_value vs readback failure
    fake_client = _FakeRedisClient()
    redis_store = RedisStoreAdapter(fake_client)
    redis_store.set("paid_orders_sum", {"10": 50})
    redis_cert_rep = redis_store.apply_certified_decision(
        "paid_orders_sum", repair_dec, repaired_value={"10": 80}
    )
    assert redis_cert_rep.decision_kind == DecisionKind.REPAIR
    assert redis_store.get("paid_orders_sum") == {"10": 80}
    stored_receipt = redis_store.get(
        f"smpl:cert:paid_orders_sum:{repair_dec.certificate.event_id}"
    )
    assert stored_receipt is not None
    assert stored_receipt["decision"] == "repair"

    fail_read_client = _FakeRedisClient(fail_read=True)
    fail_redis_store = RedisStoreAdapter(fail_read_client)
    with pytest.raises(StoreApplicationError):
        fail_redis_store.apply_certified_decision(
            "paid_orders_sum", repair_dec, repaired_value={"10": 80}
        )

    # 3. RegisteredShapesRegistry with attached AggregateCache, JoinCacheManager,
    #    SortedMultisetExtremumCache, and ColdRebuildSubstrate against SQLite oracle
    sub = ColdRebuildSubstrate(backend="sqlite", database=":memory:")
    initial_orders = [
        {"id": 1, "customer_id": 10, "status": "paid", "amount": 50, "notes": "n1"},
        {"id": 2, "customer_id": 10, "status": "paid", "amount": 90, "notes": "n2"},
        {"id": 3, "customer_id": 20, "status": "paid", "amount": 40, "notes": "n3"},
    ]
    initial_customers = [
        {"id": 10, "region": "us", "notes": "c1"},
        {"id": 20, "region": "eu", "notes": "c2"},
    ]
    sub.create_and_seed_table("orders", initial_orders)
    sub.create_and_seed_table("customers", initial_customers)

    sum_shape = _orders_shape()
    sum_cache = sub.rebuild_aggregate_cache(sum_shape)

    join_res = parse_join_sql(
        "SELECT customers.region, SUM(orders.amount) "
        "FROM orders JOIN customers ON orders.customer_id = customers.id "
        "WHERE orders.status = 'paid' "
        "GROUP BY customers.region",
        name="paid_orders_by_region",
    )
    assert join_res.is_supported and join_res.shape is not None
    join_shape = join_res.shape
    join_mgr = JoinCacheManager(
        join_shape,
        {"orders": initial_orders, "customers": initial_customers},
    )

    min_shape = QueryShape(
        relation="orders",
        agg_fn="min",
        agg_col="amount",
        group_cols=("customer_id",),
        predicate=Predicate.from_eq("status", "paid"),
        projection_cols={"customer_id", "amount"},
        name="paid_orders_min",
    )
    min_cache = SortedMultisetExtremumCache.from_rows(
        min_shape,
        initial_orders,
        agg_fn="min",
        max_window_per_group=2,
    )

    registry = RegisteredShapesRegistry()
    registry.register_shape(sum_shape, runtime_state=sum_cache, substrate=sub)
    registry.register_shape(join_shape, runtime_state=join_mgr, substrate=sub)
    registry.register_shape(min_shape, runtime_state=min_cache, substrate=sub)

    def _assert_matches_sqlite_oracle() -> None:
        cur = sub.conn.cursor()
        expected_sum = {
            int(cid): int(total)
            for cid, total in cur.execute(
                "SELECT customer_id, SUM(amount) FROM orders WHERE status = 'paid' GROUP BY customer_id"
            ).fetchall()
        }
        expected_join = {
            str(reg): int(total)
            for reg, total in cur.execute(
                "SELECT c.region, SUM(o.amount) FROM orders o JOIN customers c ON o.customer_id = c.id "
                "WHERE o.status = 'paid' GROUP BY c.region"
            ).fetchall()
        }
        expected_min = {
            int(cid): int(mval)
            for cid, mval in cur.execute(
                "SELECT customer_id, MIN(amount) FROM orders WHERE status = 'paid' GROUP BY customer_id"
            ).fetchall()
        }
        assert registry.store.get("paid_orders_sum") == expected_sum
        assert registry.store.get("paid_orders_by_region") == expected_join
        assert registry.store.get("paid_orders_min") == expected_min

    _assert_matches_sqlite_oracle()

    # Step A: Disjoint column update -> PRESERVE across all 3 shapes
    evt_preserve = WriteEvent(
        relation="orders",
        old={"id": 1, "customer_id": 10, "status": "paid", "amount": 50, "notes": "n1"},
        new={
            "id": 1,
            "customer_id": 10,
            "status": "paid",
            "amount": 50,
            "notes": "n1_updated",
        },
        event_id="evt_reg_preserve",
        operation="UPDATE",
        old_image_complete=True,
        new_image_complete=True,
        changed_cols_complete=True,
    )
    sub.apply_write_event(evt_preserve, pk_col="id")
    res_preserve = registry.process_write_event(evt_preserve)
    assert all(r["decision"] == "preserve" for r in res_preserve)
    assert registry.decision_counts["preserve"] == 3
    _assert_matches_sqlite_oracle()

    # Step B: INSERT new paid order with new minimum for customer 10 -> REPAIR in-place across all 3 shapes
    evt_insert = WriteEvent(
        relation="orders",
        new={"id": 4, "customer_id": 10, "status": "paid", "amount": 30, "notes": "n4"},
        event_id="evt_reg_repair_ins",
        operation="INSERT",
        new_image_complete=True,
    )
    sub.apply_write_event(evt_insert, pk_col="id")
    res_insert = registry.process_write_event(evt_insert)
    assert all(r["decision"] == "repair" for r in res_insert)
    assert registry.decision_counts["repair"] == 3
    _assert_matches_sqlite_oracle()

    # Step C: Incomplete UPDATE on orders -> INVALIDATE on all 3 shapes, followed by automatic cold rebuild from substrate
    evt_inval = WriteEvent(
        relation="orders",
        old={"id": 2},
        new={
            "id": 2,
            "customer_id": 10,
            "status": "paid",
            "amount": 25,
            "notes": "n2_mod",
        },
        event_id="evt_reg_invalidate",
        operation="UPDATE",
        old_image_complete=False,
        new_image_complete=True,
        changed_cols_complete=False,
    )
    # Apply the actual ground-truth change in SQLite before cold rebuild runs
    sub.conn.execute("UPDATE orders SET amount = 25, notes = 'n2_mod' WHERE id = 2")
    res_inval = registry.process_write_event(evt_inval)
    assert all(r["decision"] == "invalidate" for r in res_inval)
    assert registry.decision_counts["invalidate"] == 3
    _assert_matches_sqlite_oracle()

    # Step D: Subsequent INSERT repairs cleanly after cold rebuild
    evt_post_rebuild = WriteEvent(
        relation="orders",
        new={"id": 5, "customer_id": 20, "status": "paid", "amount": 15, "notes": "n5"},
        event_id="evt_reg_post_rebuild",
        operation="INSERT",
        new_image_complete=True,
    )
    sub.apply_write_event(evt_post_rebuild, pk_col="id")
    res_post = registry.process_write_event(evt_post_rebuild)
    assert all(r["decision"] == "repair" for r in res_post)
    assert registry.decision_counts["repair"] == 6
    _assert_matches_sqlite_oracle()

    # Step E: Without substrate attached, INVALIDATE on AggregateCache must NOT allow subsequent INSERT to resurrect stale state
    no_sub_reg = RegisteredShapesRegistry()
    no_sub_cache = AggregateCache.from_rows(sum_shape, initial_orders)
    no_sub_reg.register_shape(sum_shape, runtime_state=no_sub_cache, substrate=None)
    assert no_sub_reg.store.get("paid_orders_sum") == {10: 140, 20: 40}
    res_no_sub_inv = no_sub_reg.process_write_event(evt_inval)
    assert res_no_sub_inv[0]["decision"] == "invalidate"
    assert no_sub_reg.store.get("paid_orders_sum") is None
    assert no_sub_cache._from_rows is False
    res_no_sub_after = no_sub_reg.process_write_event(evt_post_rebuild)
    assert res_no_sub_after[0]["decision"] == "invalidate"
    assert res_no_sub_after[0]["reason"] == "missing_aggregate_state"
    assert no_sub_reg.store.get("paid_orders_sum") is None

    # Step F: MultiTableJoinShape registered with AggregateCache + explicit JoinAuxState preserves aux config and resets is_invalidated in-place on cold rebuild
    aux_reg = RegisteredShapesRegistry()
    live_tables = {
        "orders": sub.fetch_table_rows("orders"),
        "customers": sub.fetch_table_rows("customers"),
    }
    explicit_aux = JoinAuxState.from_tables(
        join_shape,
        live_tables,
        eviction_policy="wtinylfu",
        max_total_rows=50,
    )
    explicit_join_cache = sub.rebuild_aggregate_cache(join_shape)
    aux_reg.register_shape(
        join_shape,
        runtime_state=explicit_join_cache,
        aux_state=explicit_aux,
        substrate=sub,
    )
    res_aux_inv = aux_reg.process_write_event(evt_inval)
    assert res_aux_inv[0]["decision"] == "invalidate"
    assert explicit_aux.is_invalidated is False
    assert explicit_aux.eviction_policy == "wtinylfu"
    assert explicit_aux.max_total_rows == 50
    sub.close()
