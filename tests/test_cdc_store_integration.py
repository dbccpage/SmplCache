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


def _setup_sqlite_trigger_cdc_oracle(*, untyped: bool = False) -> sqlite3.Connection:
    # ``untyped``: the numeric columns have no declared type, so SQLite keeps
    # each value as written and a ColdRebuildSubstrate reading these tables
    # (which it did not seed) can check the stored values themselves. With
    # INTEGER affinity it refuses them as unknown_source_provenance.
    integer = "" if untyped else "INTEGER"
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(f"""
        CREATE TABLE customers (
            id {integer} PRIMARY KEY,
            tier TEXT NOT NULL,
            notes TEXT NOT NULL
        );
        CREATE TABLE orders (
            id {integer} PRIMARY KEY,
            customer_id {integer} NOT NULL,
            status TEXT NOT NULL,
            amount {integer} NOT NULL,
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
    # Apply the actual ground-truth change through the adapter before cold
    # rebuild runs: a write behind it would revoke integer provenance.
    sub.apply_write_event(evt_inval, pk_col="id")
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


def _drain_outbox_as_wal2json_v1_changes(
    conn: sqlite3.Connection,
    *,
    incomplete_oldkeys_only: bool = False,
) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT seq, relation, op, old_json, new_json FROM _cdc_outbox ORDER BY seq"
    ).fetchall()
    conn.execute("DELETE FROM _cdc_outbox")
    changes: list[dict[str, Any]] = []
    for r in rows:
        rel = r["relation"]
        op = r["op"]
        old_d = json.loads(r["old_json"]) if r["old_json"] else {}
        new_d = json.loads(r["new_json"]) if r["new_json"] else {}
        if op == "c":
            cols = list(new_d.keys())
            changes.append(
                {
                    "kind": "insert",
                    "schema": "public",
                    "table": rel,
                    "columnnames": cols,
                    "columnvalues": [new_d[c] for c in cols],
                }
            )
        elif op == "u":
            cols = list(new_d.keys())
            old_cols = list(old_d.keys())
            if incomplete_oldkeys_only:
                changes.append(
                    {
                        "kind": "update",
                        "schema": "public",
                        "table": rel,
                        "columnnames": cols,
                        "columnvalues": [new_d[c] for c in cols],
                        "oldkeys": {
                            "keynames": ["id"],
                            "keyvalues": [old_d.get("id")],
                        },
                    }
                )
            else:
                changes.append(
                    {
                        "kind": "update",
                        "schema": "public",
                        "table": rel,
                        "columnnames": cols,
                        "columnvalues": [new_d[c] for c in cols],
                        "oldkeys": {
                            "keynames": old_cols,
                            "keyvalues": [old_d[c] for c in old_cols],
                        },
                    }
                )
        elif op == "d":
            old_cols = list(old_d.keys())
            if incomplete_oldkeys_only:
                changes.append(
                    {
                        "kind": "delete",
                        "schema": "public",
                        "table": rel,
                        "oldkeys": {
                            "keynames": ["id"],
                            "keyvalues": [old_d.get("id")],
                        },
                    }
                )
            else:
                changes.append(
                    {
                        "kind": "delete",
                        "schema": "public",
                        "table": rel,
                        "columnnames": old_cols,
                        "oldvalues": [old_d[c] for c in old_cols],
                        "oldkeys": {
                            "keynames": old_cols,
                            "keyvalues": [old_d[c] for c in old_cols],
                        },
                    }
                )
    return changes


_SAVEPOINT_WAL2JSON_STRATEGY = st.lists(
    st.fixed_dictionaries(
        {
            "mode": st.sampled_from(
                [
                    "nested_savepoint_commit",
                    "wal2json_v1_batch_complete",
                    "wal2json_v1_batch_incomplete",
                    "wal2json_v1_single_in_tx",
                ]
            ),
            "rollback_sp2": st.booleans(),
            "rollback_sp1": st.booleans(),
            "op1": _TX_OP_STRATEGY,
            "op2": _TX_OP_STRATEGY,
            "op3": _TX_OP_STRATEGY,
        }
    ),
    min_size=1,
    max_size=6,
)


@settings(max_examples=25, deadline=None)
@given(steps=_SAVEPOINT_WAL2JSON_STRATEGY)
def test_hypothesis_wal_savepoint_and_wal2json_v1_stream_processor_oracle(
    steps: list[dict[str, Any]],
) -> None:
    """
    Update 4 + Test 5:
    Exercises `WalStreamProcessor` (imported from `smplcache.wal_stream`) against
    a SQLite `ColdRebuildSubstrate` oracle across:
    1. Nested `SAVEPOINT sp1` -> writes -> `SAVEPOINT sp2` -> writes ->
       `ROLLBACK TO SAVEPOINT sp2` -> writes -> `ROLLBACK TO SAVEPOINT sp1` ->
       writes -> `RELEASE SAVEPOINT sp1` -> `COMMIT`.
    2. Savepoint boundary violations (`SAVEPOINT` outside transaction,
       `ROLLBACK TO SAVEPOINT` unknown savepoint, `RELEASE SAVEPOINT` unknown
       savepoint) triggering fail-closed `transaction_boundary_violation`
       invalidation and cold rebuild from SQLite.
    3. `wal2json` v1 transaction batches (`{"nextlsn": ..., "xid": ..., "change": [...]}`)
       and single change records, both with `complete_relations={"orders", "customers"}`
       (certifying in-place `REPAIR` and `PRESERVE`) and with incomplete
       `oldkeys`-only updates (triggering `INVALIDATE` and cold rebuild from SQLite).
    4. Exact cache parity with the SQLite oracle after every transaction on
       single-table `AggregateCache`, `SortedMultisetExtremumCache`, and
       multi-table `JoinCacheManager`.
    """
    from smplcache import parse_sql
    from smplcache.debezium import parse_wal_record
    from smplcache.wal_stream import (
        PostgresLogicalStreamDecoder as WalDecoderReexport,
        WalStreamProcessor as WalProcReexport,
        parse_wal_record as parse_wal_reexport,
    )

    assert WalProcReexport is WalStreamProcessor
    assert WalDecoderReexport is PostgresLogicalStreamDecoder
    assert parse_wal_reexport is parse_wal_record

    conn = _setup_sqlite_trigger_cdc_oracle(untyped=True)
    conn.execute("PRAGMA recursive_triggers = ON")
    sub = ColdRebuildSubstrate(conn)

    sum_sql = (
        "SELECT customer_id, SUM(amount) "
        "FROM orders WHERE status = 'paid' "
        "GROUP BY customer_id"
    )
    min_sql = (
        "SELECT customer_id, MIN(amount) "
        "FROM orders WHERE status = 'paid' "
        "GROUP BY customer_id"
    )
    join_sql = (
        "SELECT customers.tier, SUM(orders.amount) "
        "FROM orders JOIN customers ON orders.customer_id = customers.id "
        "WHERE orders.status = 'paid' "
        "GROUP BY customers.tier"
    )

    sum_shape = parse_sql(sum_sql, name="sp_orders_sum").shape
    min_shape = parse_sql(min_sql, name="sp_orders_min", allow_extremum=True).shape
    join_shape = parse_join_sql(join_sql, name="sp_join_sum").shape
    assert sum_shape is not None
    assert min_shape is not None
    assert join_shape is not None

    sum_cache = sub.rebuild_aggregate_cache(sum_shape)
    min_cache = SortedMultisetExtremumCache.from_rows(
        min_shape, sub.fetch_table_rows("orders"), max_window_per_group=16
    )
    join_mgr = JoinCacheManager(
        join_shape,
        {
            "orders": sub.fetch_table_rows("orders"),
            "customers": sub.fetch_table_rows("customers"),
        },
    )

    def _rebuild_sum() -> AggregateCache:
        return sub.rebuild_aggregate_cache(sum_shape)

    def _rebuild_min() -> SortedMultisetExtremumCache:
        return sub.rebuild_extremum_cache(min_cache)

    def _rebuild_join_mgr() -> JoinCacheManager:
        sub.rebuild_join_manager(join_mgr)
        return join_mgr

    complete_rels = frozenset({"orders", "customers"})
    sum_proc = WalProcReexport(shape=sum_shape, complete_relations=complete_rels)
    min_proc = WalProcReexport(shape=min_shape, complete_relations=complete_rels)
    join_proc = WalProcReexport(shape=join_shape, complete_relations=complete_rels)

    def _ingest_all(
        payload: dict[str, Any],
    ) -> tuple[list[Decision], list[Decision], list[Decision]]:
        nonlocal sum_cache, min_cache, join_mgr
        d_sum, sum_cache = sum_proc.ingest(
            payload, sum_cache, on_invalidate=_rebuild_sum
        )
        d_min, min_cache = min_proc.ingest(
            payload, min_cache, on_invalidate=_rebuild_min
        )
        d_join, join_mgr = join_proc.ingest(
            payload, join_mgr, on_invalidate=_rebuild_join_mgr
        )
        return d_sum, d_min, d_join

    def _assert_oracle_parity() -> None:
        expected_sum = {
            r[0]: Decimal(r[1])
            for r in conn.execute(sum_sql).fetchall()
            if r[1] is not None
        }
        expected_min = {
            r[0]: r[1] for r in conn.execute(min_sql).fetchall() if r[1] is not None
        }
        expected_join = _query_join_oracle(conn, join_sql)
        assert sum_cache.values == expected_sum
        assert min_cache.values == expected_min
        assert join_mgr.cache.values == expected_join

    # --- Deterministic Part A: Nested SAVEPOINTs + wal2json v1 single changes ---
    conn.execute("SAVEPOINT det_tx")
    d_b, _, _ = _ingest_all({"status": "BEGIN", "id": "tx_det_1", "lsn": "0/000010"})
    assert d_b == []

    # Write before sp1: update order 1 amount 100 -> 120
    conn.execute("UPDATE orders SET amount = 120 WHERE id = 1")
    ch_pre = _drain_outbox_as_wal2json_v1_changes(conn)[0]
    ch_pre["xid"] = "tx_det_1"
    ch_pre["lsn"] = "0/000011"
    _ingest_all(ch_pre)

    # Create SAVEPOINT sp1
    conn.execute("SAVEPOINT sp1")
    _ingest_all(
        {"status": "SAVEPOINT", "id": "tx_det_1", "savepoint": "sp1", "lsn": "0/000012"}
    )

    # Write after sp1: insert order 4 (paid, amount 40)
    conn.execute("INSERT INTO orders VALUES (4, 1, 'paid', 40, 'm_sp1')")
    ch_sp1 = _drain_outbox_as_wal2json_v1_changes(conn)[0]
    ch_sp1["xid"] = "tx_det_1"
    ch_sp1["lsn"] = "0/000013"
    _ingest_all(ch_sp1)

    # Create nested SAVEPOINT sp2
    conn.execute("SAVEPOINT sp2")
    _ingest_all(
        {"status": "SAVEPOINT", "id": "tx_det_1", "savepoint": "sp2", "lsn": "0/000014"}
    )

    # Write after sp2: delete order 2
    conn.execute("DELETE FROM orders WHERE id = 2")
    ch_sp2 = _drain_outbox_as_wal2json_v1_changes(conn)[0]
    ch_sp2["xid"] = "tx_det_1"
    ch_sp2["lsn"] = "0/000015"
    _ingest_all(ch_sp2)

    # Rollback to sp2 (discards delete of order 2, keeps order 4 and order 1 update)
    conn.execute("ROLLBACK TO SAVEPOINT sp2")
    d_rb2, _, _ = _ingest_all(
        {
            "status": "ROLLBACK_TO_SAVEPOINT",
            "id": "tx_det_1",
            "savepoint": "sp2",
            "lsn": "0/000016",
        }
    )
    assert len(d_rb2) == 1 and d_rb2[0].kind == DecisionKind.PRESERVE
    assert d_rb2[0].reason == "savepoint_rollback"

    # Rollback to sp1 (discards order 4 insert as well, keeps order 1 amount=120)
    conn.execute("ROLLBACK TO SAVEPOINT sp1")
    d_rb1, _, _ = _ingest_all(
        {
            "status": "ROLLBACK",
            "id": "tx_det_1",
            "savepoint": "sp1",
            "lsn": "0/000017",
        }
    )
    assert len(d_rb1) == 1 and d_rb1[0].reason == "savepoint_rollback"

    # Write after rolling back to sp1: update order 2 memo (disjoint preserve)
    conn.execute("UPDATE orders SET memo = 'm2_after_sp1' WHERE id = 2")
    ch_after_sp1 = _drain_outbox_as_wal2json_v1_changes(conn)[0]
    ch_after_sp1["xid"] = "tx_det_1"
    ch_after_sp1["lsn"] = "0/000018"
    _ingest_all(ch_after_sp1)

    # Release sp1 and commit
    conn.execute("RELEASE SAVEPOINT sp1")
    conn.execute("RELEASE SAVEPOINT det_tx")
    d_rel, _, _ = _ingest_all(
        {
            "status": "RELEASE_SAVEPOINT",
            "id": "tx_det_1",
            "savepoint": "sp1",
            "lsn": "0/000019",
        }
    )
    assert d_rel == []

    d_c_sum, d_c_min, d_c_join = _ingest_all(
        {"status": "COMMIT", "id": "tx_det_1", "lsn": "0/00001A", "event_count": 2}
    )
    assert [d.kind for d in d_c_sum] == [DecisionKind.REPAIR, DecisionKind.PRESERVE]
    assert [d.kind for d in d_c_min] == [DecisionKind.REPAIR, DecisionKind.PRESERVE]
    assert [d.kind for d in d_c_join] == [DecisionKind.REPAIR, DecisionKind.PRESERVE]
    _assert_oracle_parity()

    # --- Deterministic Part B: Savepoint boundary violations fail closed ---
    # 1. SAVEPOINT outside an open transaction
    d_viol1, _, _ = _ingest_all(
        {
            "status": "SAVEPOINT",
            "id": "tx_none",
            "savepoint": "sp_bad",
            "lsn": "0/000020",
        }
    )
    assert len(d_viol1) == 1 and d_viol1[0].kind == DecisionKind.INVALIDATE
    assert d_viol1[0].reason == "transaction_boundary_violation"
    _assert_oracle_parity()

    # 2. ROLLBACK TO SAVEPOINT for unknown savepoint inside a transaction
    _ingest_all({"status": "BEGIN", "id": "tx_viol2", "lsn": "0/000021"})
    d_viol2, _, _ = _ingest_all(
        {
            "status": "ROLLBACK_TO_SAVEPOINT",
            "id": "tx_viol2",
            "savepoint": "nonexistent_sp",
            "lsn": "0/000022",
        }
    )
    assert len(d_viol2) == 1 and d_viol2[0].kind == DecisionKind.INVALIDATE
    assert d_viol2[0].reason == "transaction_boundary_violation"
    _assert_oracle_parity()

    # 3. RELEASE SAVEPOINT for unknown savepoint inside a transaction
    _ingest_all({"status": "BEGIN", "id": "tx_viol3", "lsn": "0/000023"})
    d_viol3, _, _ = _ingest_all(
        {
            "status": "RELEASE_SAVEPOINT",
            "id": "tx_viol3",
            "savepoint": "nonexistent_sp",
            "lsn": "0/000024",
        }
    )
    assert len(d_viol3) == 1 and d_viol3[0].kind == DecisionKind.INVALIDATE
    assert d_viol3[0].reason == "transaction_boundary_violation"
    _assert_oracle_parity()

    # --- Deterministic Part C: wal2json v1 batch envelope (complete vs incomplete) ---
    conn.execute("UPDATE orders SET amount = 90 WHERE id = 2")
    conn.execute("UPDATE customers SET notes = 'c_note' WHERE id = 1")
    batch_complete = {
        "xid": 701,
        "nextlsn": "0/000030",
        "change": _drain_outbox_as_wal2json_v1_changes(
            conn, incomplete_oldkeys_only=False
        ),
    }
    d_bc_sum, d_bc_min, d_bc_join = _ingest_all(batch_complete)
    assert [d.kind for d in d_bc_sum] == [DecisionKind.REPAIR, DecisionKind.PRESERVE]
    assert [d.kind for d in d_bc_min] == [DecisionKind.REPAIR, DecisionKind.PRESERVE]
    assert [d.kind for d in d_bc_join] == [DecisionKind.REPAIR, DecisionKind.PRESERVE]
    _assert_oracle_parity()

    conn.execute("UPDATE orders SET amount = 110 WHERE id = 2")
    batch_incomplete = {
        "xid": 702,
        "nextlsn": "0/000031",
        "change": _drain_outbox_as_wal2json_v1_changes(
            conn, incomplete_oldkeys_only=True
        ),
    }
    d_bi_sum, d_bi_min, d_bi_join = _ingest_all(batch_incomplete)
    assert d_bi_sum[0].kind == DecisionKind.INVALIDATE
    assert d_bi_min[0].kind == DecisionKind.INVALIDATE
    assert d_bi_join[0].kind == DecisionKind.INVALIDATE
    _assert_oracle_parity()

    # 3b. Toast placeholder on an unrelated column (`memo`) in `oldkeys` for a
    # `complete_relations` table preserves `old_image_complete=True` while
    # marking `memo` in `unavailable_cols`, certifying in-place REPAIR:
    conn.execute("UPDATE orders SET amount = 95 WHERE id = 2")
    toast_changes = _drain_outbox_as_wal2json_v1_changes(
        conn, incomplete_oldkeys_only=False
    )
    toast_changes[0]["oldkeys"]["keyvalues"][4] = "__wal2json_unchanged_toast__"
    d_toast_sum, d_toast_min, d_toast_join = _ingest_all(
        {"xid": 703, "nextlsn": "0/000032", "change": toast_changes}
    )
    assert [d.kind for d in d_toast_sum] == [DecisionKind.REPAIR]
    assert [d.kind for d in d_toast_min] == [DecisionKind.REPAIR]
    assert [d.kind for d in d_toast_join] == [DecisionKind.REPAIR]
    _assert_oracle_parity()

    # 3c. Malformed wal2json v1 batch (`columnnames` / `columnvalues` length mismatch)
    # fails closed with `malformed_wal_batch` and rebuilds from SQLite:
    d_malf_sum, d_malf_min, d_malf_join = _ingest_all(
        {
            "xid": 704,
            "nextlsn": "0/000033",
            "change": [
                {
                    "kind": "insert",
                    "table": "orders",
                    "columnnames": ["id", "customer_id"],
                    "columnvalues": [999],
                }
            ],
        }
    )
    assert (
        d_malf_sum[0].kind == DecisionKind.INVALIDATE
        and d_malf_sum[0].reason == "malformed_wal_batch"
    )
    assert (
        d_malf_min[0].kind == DecisionKind.INVALIDATE
        and d_malf_min[0].reason == "malformed_wal_batch"
    )
    assert (
        d_malf_join[0].kind == DecisionKind.INVALIDATE
        and d_malf_join[0].reason == "malformed_wal_batch"
    )
    _assert_oracle_parity()

    # --- Hypothesis Part D: Randomized savepoints & wal2json v1 batches ---
    def _exec_op(op: dict[str, Any]) -> None:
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

    lsn_seq = 1000
    for step_idx, step in enumerate(steps):
        tx_id = f"hyp_sp_tx_{step_idx}"
        mode = step["mode"]
        lsn_seq += 1

        if mode == "nested_savepoint_commit":
            conn.execute("SAVEPOINT outer_tx")
            _ingest_all({"status": "BEGIN", "id": tx_id, "lsn": f"0/{lsn_seq:06X}"})

            _exec_op(step["op1"])
            for ch in _drain_outbox_as_wal2json_v1_changes(conn):
                lsn_seq += 1
                ch["xid"] = tx_id
                ch["lsn"] = f"0/{lsn_seq:06X}"
                _ingest_all(ch)

            conn.execute("SAVEPOINT sp1")
            lsn_seq += 1
            _ingest_all(
                {
                    "status": "SAVEPOINT",
                    "id": tx_id,
                    "savepoint": "sp1",
                    "lsn": f"0/{lsn_seq:06X}",
                }
            )

            _exec_op(step["op2"])
            for ch in _drain_outbox_as_wal2json_v1_changes(conn):
                lsn_seq += 1
                ch["xid"] = tx_id
                ch["lsn"] = f"0/{lsn_seq:06X}"
                _ingest_all(ch)

            conn.execute("SAVEPOINT sp2")
            lsn_seq += 1
            _ingest_all(
                {
                    "status": "SAVEPOINT",
                    "id": tx_id,
                    "savepoint": "sp2",
                    "lsn": f"0/{lsn_seq:06X}",
                }
            )

            _exec_op(step["op3"])
            for ch in _drain_outbox_as_wal2json_v1_changes(conn):
                lsn_seq += 1
                ch["xid"] = tx_id
                ch["lsn"] = f"0/{lsn_seq:06X}"
                _ingest_all(ch)

            if step["rollback_sp2"]:
                conn.execute("ROLLBACK TO SAVEPOINT sp2")
                conn.execute("DELETE FROM _cdc_outbox")
                lsn_seq += 1
                _ingest_all(
                    {
                        "status": "ROLLBACK_TO_SAVEPOINT",
                        "id": tx_id,
                        "savepoint": "sp2",
                        "lsn": f"0/{lsn_seq:06X}",
                    }
                )

            if step["rollback_sp1"]:
                conn.execute("ROLLBACK TO SAVEPOINT sp1")
                conn.execute("DELETE FROM _cdc_outbox")
                lsn_seq += 1
                _ingest_all(
                    {
                        "status": "ROLLBACK_TO_SAVEPOINT",
                        "id": tx_id,
                        "savepoint": "sp1",
                        "lsn": f"0/{lsn_seq:06X}",
                    }
                )

            conn.execute("RELEASE SAVEPOINT sp1")
            conn.execute("RELEASE SAVEPOINT outer_tx")
            lsn_seq += 1
            _ingest_all(
                {
                    "status": "RELEASE_SAVEPOINT",
                    "id": tx_id,
                    "savepoint": "sp1",
                    "lsn": f"0/{lsn_seq:06X}",
                }
            )
            lsn_seq += 1
            _ingest_all({"status": "COMMIT", "id": tx_id, "lsn": f"0/{lsn_seq:06X}"})

        elif mode in ("wal2json_v1_batch_complete", "wal2json_v1_batch_incomplete"):
            incomplete = mode == "wal2json_v1_batch_incomplete"
            _exec_op(step["op1"])
            _exec_op(step["op2"])
            changes = _drain_outbox_as_wal2json_v1_changes(
                conn, incomplete_oldkeys_only=incomplete
            )
            lsn_seq += 1
            _ingest_all(
                {
                    "xid": tx_id,
                    "nextlsn": f"0/{lsn_seq:06X}",
                    "change": changes,
                }
            )

        else:  # wal2json_v1_single_in_tx
            _ingest_all({"action": "B", "xid": tx_id, "lsn": f"0/{lsn_seq:06X}"})
            _exec_op(step["op1"])
            batch = {
                "xid": tx_id,
                "nextlsn": f"0/{lsn_seq + 1:06X}",
                "change": _drain_outbox_as_wal2json_v1_changes(conn),
            }
            lsn_seq += 2
            _ingest_all(batch)
            _ingest_all({"action": "C", "xid": tx_id, "lsn": f"0/{lsn_seq:06X}"})

        _assert_oracle_parity()

    sub.close()


_MULTI_SAVEPOINT_SCHEMA_DRIFT_STEP_STRATEGY = st.fixed_dictionaries(
    {
        "op_pre": _TX_OP_STRATEGY,
        "op_sp1": _TX_OP_STRATEGY,
        "op_sp2": _TX_OP_STRATEGY,
        "op_sp3": _TX_OP_STRATEGY,
        "drift_stage": st.sampled_from(["none", "sp1", "sp2", "sp3"]),
        "drift_kind": st.sampled_from(
            ["explicit_ddl", "implicit_col_set", "implicit_col_type"]
        ),
        "drift_relation": st.sampled_from(["orders", "customers", "audit_log"]),
        "sp3_action": st.sampled_from(["rollback", "release", "keep"]),
        "sp2_action": st.sampled_from(["rollback", "release", "keep"]),
        "sp1_action": st.sampled_from(["rollback", "release", "keep"]),
        "outer_commit": st.booleans(),
    }
)


@settings(max_examples=40, deadline=None)
@given(
    tx_steps=st.lists(
        _MULTI_SAVEPOINT_SCHEMA_DRIFT_STEP_STRATEGY, min_size=1, max_size=6
    )
)
def test_hypothesis_multi_savepoint_nested_rollback_release_and_mid_tx_schema_drift(
    tx_steps: list[dict[str, Any]],
) -> None:
    """
    Multi-savepoint nested rollback and release Hypothesis fuzzing across
    `WalStreamProcessor` targeting `SortedMultisetExtremumCache` (both MIN and MAX)
    and `JoinCacheManager` under interleaved `SAVEPOINT`, `ROLLBACK_TO_SAVEPOINT`,
    `RELEASE_SAVEPOINT`, and mid-transaction schema-drift events.

    Invariants verified:
    1. Savepoint stack & schema-tracking isolation: Any DML or mid-transaction
       schema-drift event (explicit DDL `SCHEMA_CHANGE`, implicit column-set drift,
       or implicit column-type drift) buffered inside a savepoint `sp_k` that is
       subsequently rolled back via `ROLLBACK_TO_SAVEPOINT` (or outer `ROLLBACK`)
       is discarded without mutating `SortedMultisetExtremumCache` or
       `JoinCacheManager` and without polluting `_known_table_cols` or
       `_known_table_types`.
    2. Shadowed savepoints & destroyed-savepoint violations: Shadowed savepoint
       names (`SAVEPOINT sp1` nested inside `SAVEPOINT sp1`) resolve to the
       innermost active savepoint, and referencing an inner savepoint after an
       outer `ROLLBACK_TO_SAVEPOINT` or `RELEASE_SAVEPOINT` fails closed with
       `DecisionKind.INVALIDATE` (`reason == "transaction_boundary_violation"`).
    3. Committed mid-transaction schema-drift relation selectivity: Surviving
       schema-drift events on `"audit_log"` preserve both `SortedMultisetExtremumCache`
       and `JoinCacheManager`; surviving schema-drift events on `"customers"`
       preserve `SortedMultisetExtremumCache` (`orders`) while invalidating and
       rebuilding `JoinCacheManager` (`orders JOIN customers`); surviving
       schema-drift events on `"orders"` invalidate and rebuild both.
    4. Exact ground-truth parity: After every transaction, `min_cache.values`,
       `max_cache.values`, and `join_mgr.cache.values` match the SQLite
       `ColdRebuildSubstrate` oracle.
    """
    conn = _setup_sqlite_trigger_cdc_oracle(untyped=True)
    conn.execute("PRAGMA recursive_triggers = ON")
    sub = ColdRebuildSubstrate(conn)

    min_sql = (
        "SELECT customer_id, MIN(amount) "
        "FROM orders WHERE status = 'paid' "
        "GROUP BY customer_id"
    )
    max_sql = (
        "SELECT customer_id, MAX(amount) "
        "FROM orders WHERE status = 'paid' "
        "GROUP BY customer_id"
    )
    join_sql = (
        "SELECT customers.tier, SUM(orders.amount) "
        "FROM orders JOIN customers ON orders.customer_id = customers.id "
        "WHERE orders.status = 'paid' "
        "GROUP BY customers.tier"
    )

    # Construct extremum shapes directly via QueryShape to exercise direct MIN/MAX shapes
    min_shape = QueryShape(
        relation="orders",
        agg_fn="min",
        agg_col="amount",
        group_cols=("customer_id",),
        predicate=Predicate.from_eq("status", "paid"),
        name="sp_drift_orders_min",
    )
    max_shape = QueryShape(
        relation="orders",
        agg_fn="max",
        agg_col="amount",
        group_cols=("customer_id",),
        predicate=Predicate.from_eq("status", "paid"),
        name="sp_drift_orders_max",
    )
    join_shape = parse_join_sql(join_sql, name="sp_drift_join_sum").shape
    assert join_shape is not None

    min_cache = SortedMultisetExtremumCache.from_rows(
        min_shape, sub.fetch_table_rows("orders"), agg_fn="min", max_window_per_group=4
    )
    max_cache = SortedMultisetExtremumCache.from_rows(
        max_shape, sub.fetch_table_rows("orders"), agg_fn="max", max_window_per_group=4
    )
    join_mgr = JoinCacheManager(
        join_shape,
        {
            "orders": sub.fetch_table_rows("orders"),
            "customers": sub.fetch_table_rows("customers"),
        },
        eviction_policy="wtinylfu",
        max_total_rows=12,
    )

    complete_rels = frozenset({"orders", "customers", "audit_log"})
    min_proc = WalStreamProcessor(shape=min_shape, complete_relations=complete_rels)
    max_proc = WalStreamProcessor(shape=max_shape, complete_relations=complete_rels)
    join_proc = WalStreamProcessor(shape=join_shape, complete_relations=complete_rels)

    def _rebuild_min() -> Sequence[Mapping[str, Any]]:
        # Return raw table rows to verify WalStreamProcessor._invoke_on_invalidate
        # sequence-rebuild path for SortedMultisetExtremumCache
        return sub.fetch_table_rows("orders")

    def _rebuild_max() -> SortedMultisetExtremumCache:
        return sub.rebuild_extremum_cache(max_cache)

    def _rebuild_join() -> Mapping[str, Sequence[Mapping[str, Any]]]:
        return {
            "orders": sub.fetch_table_rows("orders"),
            "customers": sub.fetch_table_rows("customers"),
        }

    def _ingest_all(
        payload: Mapping[str, Any],
    ) -> tuple[list[Decision], list[Decision], list[Decision]]:
        nonlocal min_cache, max_cache, join_mgr
        d_min, min_cache = min_proc.ingest(
            payload, min_cache, on_invalidate=_rebuild_min
        )
        d_max, max_cache = max_proc.ingest(
            payload, max_cache, on_invalidate=_rebuild_max
        )
        d_join, join_mgr = join_proc.ingest(
            payload, join_mgr, on_invalidate=_rebuild_join
        )
        return d_min, d_max, d_join

    def _assert_oracle_parity() -> None:
        expected_min = {
            r[0]: Decimal(r[1])
            for r in conn.execute(min_sql).fetchall()
            if r[1] is not None
        }
        expected_max = {
            r[0]: Decimal(r[1])
            for r in conn.execute(max_sql).fetchall()
            if r[1] is not None
        }
        expected_join = _query_join_oracle(conn, join_sql)
        assert min_cache.is_invalidated is False
        assert max_cache.is_invalidated is False
        assert join_mgr.aux_state.is_invalidated is False
        assert min_proc.is_invalidated is False
        assert max_proc.is_invalidated is False
        assert join_proc.is_invalidated is False
        assert min_cache.values == expected_min
        assert max_cache.values == expected_max
        assert join_mgr.cache.values == expected_join

    _ORDERS_STD_TYPES = ["int4", "int4", "text", "int4", "text"]
    _CUSTOMERS_STD_TYPES = ["int4", "text", "text"]
    _AUDIT_STD_TYPES = ["int4", "text"]

    def _std_types_for(rel: str, cols: list[str]) -> list[str]:
        if rel == "orders" and len(cols) == 5:
            return list(_ORDERS_STD_TYPES)
        if rel == "customers" and len(cols) == 3:
            return list(_CUSTOMERS_STD_TYPES)
        if rel == "audit_log" and len(cols) == 2:
            return list(_AUDIT_STD_TYPES)
        return ["text" for _ in cols]

    def _drain_changes_with_types(
        tx_id: str, lsn_box: list[int]
    ) -> list[dict[str, Any]]:
        changes = _drain_outbox_as_wal2json_v1_changes(conn)
        for ch in changes:
            lsn_box[0] += 1
            ch["xid"] = tx_id
            ch["lsn"] = f"0/{lsn_box[0]:06X}"
            if "columnnames" in ch and isinstance(ch["columnnames"], list):
                ch["columntypes"] = _std_types_for(
                    str(ch.get("table", "")), ch["columnnames"]
                )
        return changes

    def _make_schema_drift_payload(
        drift_kind: str,
        rel: str,
        tx_id: str,
        lsn_str: str,
    ) -> list[dict[str, Any]]:
        if drift_kind == "explicit_ddl":
            return [
                {
                    "action": "M",
                    "xid": tx_id,
                    "lsn": lsn_str,
                    "table": rel,
                    "prefix": "ddl",
                    "content": f"ALTER TABLE {rel} ADD COLUMN drift_tag TEXT",
                }
            ]
        if drift_kind == "implicit_col_type":
            if rel == "orders":
                row = dict(
                    conn.execute("SELECT * FROM orders ORDER BY id LIMIT 1").fetchone()
                )
                cols = ["id", "customer_id", "status", "amount", "memo"]
                vals = [row[c] for c in cols]
                drifted_types = ["int4", "int4", "text", "numeric", "text"]
            elif rel == "customers":
                row = dict(
                    conn.execute(
                        "SELECT * FROM customers ORDER BY id LIMIT 1"
                    ).fetchone()
                )
                cols = ["id", "tier", "notes"]
                vals = [row[c] for c in cols]
                drifted_types = ["int4", "varchar(64)", "text"]
            else:
                cols = ["id", "msg"]
                vals = [1, "audit_msg"]
                drifted_types = ["bigint", "text"]
            return [
                {
                    "kind": "update",
                    "xid": tx_id,
                    "lsn": lsn_str,
                    "schema": "public",
                    "table": rel,
                    "columnnames": cols,
                    "columntypes": drifted_types,
                    "columnvalues": vals,
                    "oldkeys": {"keynames": cols, "keyvalues": vals},
                },
                {
                    "action": "M",
                    "xid": tx_id,
                    "lsn": lsn_str,
                    "table": rel,
                    "prefix": "ddl",
                    "content": f"ALTER TABLE {rel} ALTER COLUMN TYPE",
                },
            ]
        # implicit_col_set
        if rel == "orders":
            row = dict(
                conn.execute("SELECT * FROM orders ORDER BY id LIMIT 1").fetchone()
            )
            base_cols = ["id", "customer_id", "status", "amount", "memo"]
            base_vals = [row[c] for c in base_cols]
            base_types = list(_ORDERS_STD_TYPES)
        elif rel == "customers":
            row = dict(
                conn.execute("SELECT * FROM customers ORDER BY id LIMIT 1").fetchone()
            )
            base_cols = ["id", "tier", "notes"]
            base_vals = [row[c] for c in base_cols]
            base_types = list(_CUSTOMERS_STD_TYPES)
        else:
            base_cols = ["id", "msg"]
            base_vals = [1, "audit_msg"]
            base_types = list(_AUDIT_STD_TYPES)
        drift_cols = base_cols + ["ephemeral_drift_col"]
        drift_vals = base_vals + ["drift_val"]
        drift_types = base_types + ["text"]
        return [
            {
                "kind": "update",
                "xid": tx_id,
                "lsn": lsn_str,
                "schema": "public",
                "table": rel,
                "columnnames": drift_cols,
                "columntypes": drift_types,
                "columnvalues": drift_vals,
                "oldkeys": {"keynames": base_cols, "keyvalues": base_vals},
            },
            {
                "action": "M",
                "xid": tx_id,
                "lsn": lsn_str,
                "table": rel,
                "prefix": "ddl",
                "content": f"ALTER TABLE {rel} DROP COLUMN ephemeral_drift_col",
            },
        ]

    lsn_box = [2000]

    # -----------------------------------------------------------------------
    # Deterministic Check 1: Multi-savepoint nested rollback of mid-tx schema drift
    # (sp1 -> DML -> sp2 -> schema drift on orders/customers -> sp3 -> DML ->
    #  ROLLBACK TO sp2 -> RELEASE sp2 -> DML -> RELEASE sp1 -> COMMIT)
    # -----------------------------------------------------------------------
    conn.execute("SAVEPOINT det_outer_1")
    _ingest_all({"status": "BEGIN", "id": "tx_sp_drift_1", "lsn": "0/000100"})

    # Baseline DML before sp1 so _known_table_cols and _known_table_types are populated
    conn.execute("UPDATE orders SET amount = 60 WHERE id = 1")
    conn.execute("UPDATE customers SET notes = 'c1_init' WHERE id = 1")
    for ch in _drain_changes_with_types("tx_sp_drift_1", lsn_box):
        _ingest_all(ch)

    conn.execute("SAVEPOINT sp1")
    _ingest_all(
        {
            "status": "SAVEPOINT",
            "id": "tx_sp_drift_1",
            "savepoint": "sp1",
            "lsn": "0/000105",
        }
    )
    conn.execute("INSERT INTO orders VALUES (4, 1, 'paid', 25, 'm_sp1')")
    for ch in _drain_changes_with_types("tx_sp_drift_1", lsn_box):
        _ingest_all(ch)

    conn.execute("SAVEPOINT sp2")
    _ingest_all(
        {
            "status": "SAVEPOINT",
            "id": "tx_sp_drift_1",
            "savepoint": "sp2",
            "lsn": "0/000110",
        }
    )

    # Inject all three flavors of schema drift inside sp2 (which will be rolled back!)
    for p in _make_schema_drift_payload(
        "implicit_col_set", "orders", "tx_sp_drift_1", "0/000111"
    ):
        _ingest_all(p)
    for p in _make_schema_drift_payload(
        "implicit_col_type", "customers", "tx_sp_drift_1", "0/000112"
    ):
        _ingest_all(p)

    conn.execute("SAVEPOINT sp3")
    _ingest_all(
        {
            "status": "SAVEPOINT",
            "id": "tx_sp_drift_1",
            "savepoint": "sp3",
            "lsn": "0/000113",
        }
    )
    conn.execute("DELETE FROM orders WHERE id = 2")
    for ch in _drain_changes_with_types("tx_sp_drift_1", lsn_box):
        _ingest_all(ch)

    # Rollback to sp2: discards sp3's DELETE AND sp2's schema-drift events!
    conn.execute("ROLLBACK TO SAVEPOINT sp2")
    conn.execute("DELETE FROM _cdc_outbox")
    d_rb_sp2_min, d_rb_sp2_max, d_rb_sp2_join = _ingest_all(
        {
            "status": "ROLLBACK_TO_SAVEPOINT",
            "id": "tx_sp_drift_1",
            "savepoint": "sp2",
            "lsn": "0/000114",
        }
    )
    assert d_rb_sp2_min[0].reason == "savepoint_rollback"
    assert d_rb_sp2_max[0].reason == "savepoint_rollback"
    assert d_rb_sp2_join[0].reason == "savepoint_rollback"

    # Release sp2 and sp1, then add a normal DML write and COMMIT
    conn.execute("RELEASE SAVEPOINT sp2")
    _ingest_all(
        {
            "status": "RELEASE_SAVEPOINT",
            "id": "tx_sp_drift_1",
            "savepoint": "sp2",
            "lsn": "0/000115",
        }
    )
    conn.execute("UPDATE orders SET memo = 'after_sp2_rel' WHERE id = 2")
    for ch in _drain_changes_with_types("tx_sp_drift_1", lsn_box):
        _ingest_all(ch)

    conn.execute("RELEASE SAVEPOINT sp1")
    conn.execute("RELEASE SAVEPOINT det_outer_1")
    _ingest_all(
        {
            "status": "RELEASE_SAVEPOINT",
            "id": "tx_sp_drift_1",
            "savepoint": "sp1",
            "lsn": "0/000116",
        }
    )
    d_c1_min, d_c1_max, d_c1_join = _ingest_all(
        {"status": "COMMIT", "id": "tx_sp_drift_1", "lsn": "0/000117"}
    )
    # None of the rolled-back schema drift events may trigger INVALIDATE!
    assert all(d.kind in (DecisionKind.REPAIR, DecisionKind.PRESERVE) for d in d_c1_min)
    assert all(d.kind in (DecisionKind.REPAIR, DecisionKind.PRESERVE) for d in d_c1_max)
    assert all(
        d.kind in (DecisionKind.REPAIR, DecisionKind.PRESERVE) for d in d_c1_join
    )
    _assert_oracle_parity()

    # -----------------------------------------------------------------------
    # Deterministic Check 2: Shadowed savepoint names (`sp_shadow` inside `sp_shadow`)
    # and destroyed-savepoint violation (`ROLLBACK TO sp3` after `ROLLBACK TO sp1`)
    # -----------------------------------------------------------------------
    conn.execute("SAVEPOINT det_outer_2")
    _ingest_all({"status": "BEGIN", "id": "tx_sp_shadow", "lsn": "0/000120"})
    conn.execute("SAVEPOINT sp_shadow")
    _ingest_all(
        {
            "status": "SAVEPOINT",
            "id": "tx_sp_shadow",
            "savepoint": "sp_shadow",
            "lsn": "0/000121",
        }
    )
    conn.execute("UPDATE orders SET amount = 15 WHERE id = 4")
    for ch in _drain_changes_with_types("tx_sp_shadow", lsn_box):
        _ingest_all(ch)

    # Nested shadowed savepoint with the same name `sp_shadow`
    conn.execute("SAVEPOINT sp_shadow")
    _ingest_all(
        {
            "status": "SAVEPOINT",
            "id": "tx_sp_shadow",
            "savepoint": "sp_shadow",
            "lsn": "0/000122",
        }
    )
    for p in _make_schema_drift_payload(
        "explicit_ddl", "orders", "tx_sp_shadow", "0/000123"
    ):
        _ingest_all(p)

    # Rollback to innermost `sp_shadow` and release it, keeping outer `sp_shadow`
    conn.execute("ROLLBACK TO SAVEPOINT sp_shadow")
    conn.execute("RELEASE SAVEPOINT sp_shadow")
    _ingest_all(
        {
            "status": "ROLLBACK_TO_SAVEPOINT",
            "id": "tx_sp_shadow",
            "savepoint": "sp_shadow",
            "lsn": "0/000124",
        }
    )
    _ingest_all(
        {
            "status": "RELEASE_SAVEPOINT",
            "id": "tx_sp_shadow",
            "savepoint": "sp_shadow",
            "lsn": "0/000125",
        }
    )
    conn.execute("RELEASE SAVEPOINT sp_shadow")
    conn.execute("RELEASE SAVEPOINT det_outer_2")
    _ingest_all(
        {
            "status": "RELEASE_SAVEPOINT",
            "id": "tx_sp_shadow",
            "savepoint": "sp_shadow",
            "lsn": "0/000126",
        }
    )
    d_cs_min, d_cs_max, d_cs_join = _ingest_all(
        {"status": "COMMIT", "id": "tx_sp_shadow", "lsn": "0/000127"}
    )
    assert [d.kind for d in d_cs_min] == [DecisionKind.REPAIR]
    assert [d.kind for d in d_cs_max] == [DecisionKind.REPAIR]
    assert [d.kind for d in d_cs_join] == [DecisionKind.REPAIR]
    _assert_oracle_parity()

    # Destroyed inner savepoint violation: rolling back to sp1 destroys sp2
    _ingest_all({"status": "BEGIN", "id": "tx_sp_destroyed", "lsn": "0/000130"})
    _ingest_all(
        {
            "status": "SAVEPOINT",
            "id": "tx_sp_destroyed",
            "savepoint": "sp1",
            "lsn": "0/000131",
        }
    )
    _ingest_all(
        {
            "status": "SAVEPOINT",
            "id": "tx_sp_destroyed",
            "savepoint": "sp2",
            "lsn": "0/000132",
        }
    )
    _ingest_all(
        {
            "status": "ROLLBACK_TO_SAVEPOINT",
            "id": "tx_sp_destroyed",
            "savepoint": "sp1",
            "lsn": "0/000133",
        }
    )
    d_dest_min, d_dest_max, d_dest_join = _ingest_all(
        {
            "status": "ROLLBACK_TO_SAVEPOINT",
            "id": "tx_sp_destroyed",
            "savepoint": "sp2",
            "lsn": "0/000134",
        }
    )
    assert d_dest_min[0].kind == DecisionKind.INVALIDATE
    assert d_dest_min[0].reason == "transaction_boundary_violation"
    assert d_dest_max[0].kind == DecisionKind.INVALIDATE
    assert d_dest_join[0].kind == DecisionKind.INVALIDATE
    _assert_oracle_parity()

    # -----------------------------------------------------------------------
    # Deterministic Check 3: Released savepoint with mid-tx schema drift on
    # `customers` (selectively invalidates JoinCacheManager while preserving
    # SortedMultisetExtremumCache on `orders`)
    # -----------------------------------------------------------------------
    _ingest_all({"status": "BEGIN", "id": "tx_sp_cust_drift", "lsn": "0/000140"})
    _ingest_all(
        {
            "status": "SAVEPOINT",
            "id": "tx_sp_cust_drift",
            "savepoint": "sp1",
            "lsn": "0/000141",
        }
    )
    for p in _make_schema_drift_payload(
        "implicit_col_set", "customers", "tx_sp_cust_drift", "0/000142"
    ):
        _ingest_all(p)
    _ingest_all(
        {
            "status": "RELEASE_SAVEPOINT",
            "id": "tx_sp_cust_drift",
            "savepoint": "sp1",
            "lsn": "0/000143",
        }
    )
    d_cd_min, d_cd_max, d_cd_join = _ingest_all(
        {"status": "COMMIT", "id": "tx_sp_cust_drift", "lsn": "0/000144"}
    )
    assert all(
        d.kind == DecisionKind.PRESERVE and d.reason == "unrelated_relation"
        for d in d_cd_min
    )
    assert all(
        d.kind == DecisionKind.PRESERVE and d.reason == "unrelated_relation"
        for d in d_cd_max
    )
    assert d_cd_join[0].kind == DecisionKind.INVALIDATE
    assert d_cd_join[0].reason == "schema_evolution"
    _assert_oracle_parity()

    # -----------------------------------------------------------------------
    # Hypothesis Fuzz Loop: Multi-savepoint (sp1 -> sp2 -> sp3) with interleaved
    # SAVEPOINT, ROLLBACK_TO_SAVEPOINT, RELEASE_SAVEPOINT, and mid-tx schema drift
    # -----------------------------------------------------------------------
    def _exec_sql_op(op: dict[str, Any]) -> None:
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

    for idx, step in enumerate(tx_steps):
        tx_id = f"fuzz_msp_tx_{idx}"
        lsn_box[0] += 1
        conn.execute("SAVEPOINT fuzz_outer")
        _ingest_all({"status": "BEGIN", "id": tx_id, "lsn": f"0/{lsn_box[0]:06X}"})

        # Stage 0: pre-savepoint write
        _exec_sql_op(step["op_pre"])
        for ch in _drain_changes_with_types(tx_id, lsn_box):
            _ingest_all(ch)

        # Savepoint sp1
        conn.execute("SAVEPOINT sp1")
        lsn_box[0] += 1
        _ingest_all(
            {
                "status": "SAVEPOINT",
                "id": tx_id,
                "savepoint": "sp1",
                "lsn": f"0/{lsn_box[0]:06X}",
            }
        )
        _exec_sql_op(step["op_sp1"])
        for ch in _drain_changes_with_types(tx_id, lsn_box):
            _ingest_all(ch)
        if step["drift_stage"] == "sp1":
            lsn_box[0] += 1
            for p in _make_schema_drift_payload(
                step["drift_kind"],
                step["drift_relation"],
                tx_id,
                f"0/{lsn_box[0]:06X}",
            ):
                _ingest_all(p)

        # Savepoint sp2
        conn.execute("SAVEPOINT sp2")
        lsn_box[0] += 1
        _ingest_all(
            {
                "status": "SAVEPOINT",
                "id": tx_id,
                "savepoint": "sp2",
                "lsn": f"0/{lsn_box[0]:06X}",
            }
        )
        _exec_sql_op(step["op_sp2"])
        for ch in _drain_changes_with_types(tx_id, lsn_box):
            _ingest_all(ch)
        if step["drift_stage"] == "sp2":
            lsn_box[0] += 1
            for p in _make_schema_drift_payload(
                step["drift_kind"],
                step["drift_relation"],
                tx_id,
                f"0/{lsn_box[0]:06X}",
            ):
                _ingest_all(p)

        # Savepoint sp3
        conn.execute("SAVEPOINT sp3")
        lsn_box[0] += 1
        _ingest_all(
            {
                "status": "SAVEPOINT",
                "id": tx_id,
                "savepoint": "sp3",
                "lsn": f"0/{lsn_box[0]:06X}",
            }
        )
        _exec_sql_op(step["op_sp3"])
        for ch in _drain_changes_with_types(tx_id, lsn_box):
            _ingest_all(ch)
        if step["drift_stage"] == "sp3":
            lsn_box[0] += 1
            for p in _make_schema_drift_payload(
                step["drift_kind"],
                step["drift_relation"],
                tx_id,
                f"0/{lsn_box[0]:06X}",
            ):
                _ingest_all(p)

        # Resolve sp3
        if step["sp3_action"] == "rollback":
            conn.execute("ROLLBACK TO SAVEPOINT sp3")
            conn.execute("DELETE FROM _cdc_outbox")
            lsn_box[0] += 1
            _ingest_all(
                {
                    "status": "ROLLBACK_TO_SAVEPOINT",
                    "id": tx_id,
                    "savepoint": "sp3",
                    "lsn": f"0/{lsn_box[0]:06X}",
                }
            )
        elif step["sp3_action"] == "release":
            conn.execute("RELEASE SAVEPOINT sp3")
            lsn_box[0] += 1
            _ingest_all(
                {
                    "status": "RELEASE_SAVEPOINT",
                    "id": tx_id,
                    "savepoint": "sp3",
                    "lsn": f"0/{lsn_box[0]:06X}",
                }
            )

        # Resolve sp2
        if step["sp2_action"] == "rollback":
            conn.execute("ROLLBACK TO SAVEPOINT sp2")
            conn.execute("DELETE FROM _cdc_outbox")
            lsn_box[0] += 1
            _ingest_all(
                {
                    "status": "ROLLBACK_TO_SAVEPOINT",
                    "id": tx_id,
                    "savepoint": "sp2",
                    "lsn": f"0/{lsn_box[0]:06X}",
                }
            )
        elif step["sp2_action"] == "release":
            conn.execute("RELEASE SAVEPOINT sp2")
            lsn_box[0] += 1
            _ingest_all(
                {
                    "status": "RELEASE_SAVEPOINT",
                    "id": tx_id,
                    "savepoint": "sp2",
                    "lsn": f"0/{lsn_box[0]:06X}",
                }
            )

        # Resolve sp1
        if step["sp1_action"] == "rollback":
            conn.execute("ROLLBACK TO SAVEPOINT sp1")
            conn.execute("DELETE FROM _cdc_outbox")
            lsn_box[0] += 1
            _ingest_all(
                {
                    "status": "ROLLBACK_TO_SAVEPOINT",
                    "id": tx_id,
                    "savepoint": "sp1",
                    "lsn": f"0/{lsn_box[0]:06X}",
                }
            )
        elif step["sp1_action"] == "release":
            conn.execute("RELEASE SAVEPOINT sp1")
            lsn_box[0] += 1
            _ingest_all(
                {
                    "status": "RELEASE_SAVEPOINT",
                    "id": tx_id,
                    "savepoint": "sp1",
                    "lsn": f"0/{lsn_box[0]:06X}",
                }
            )

        # Determine whether any injected schema drift survived savepoint rollbacks
        drift_survived = False
        if step["drift_stage"] == "sp1":
            drift_survived = step["sp1_action"] != "rollback"
        elif step["drift_stage"] == "sp2":
            drift_survived = (
                step["sp2_action"] != "rollback" and step["sp1_action"] != "rollback"
            )
        elif step["drift_stage"] == "sp3":
            drift_survived = (
                step["sp3_action"] != "rollback"
                and step["sp2_action"] != "rollback"
                and step["sp1_action"] != "rollback"
            )

        lsn_box[0] += 1
        if step["outer_commit"]:
            conn.execute("RELEASE SAVEPOINT fuzz_outer")
            d_min_c, d_max_c, d_join_c = _ingest_all(
                {"status": "COMMIT", "id": tx_id, "lsn": f"0/{lsn_box[0]:06X}"}
            )
            if not drift_survived:
                assert all(
                    d.reason != "schema_evolution" for d in d_min_c + d_max_c + d_join_c
                )
            else:
                d_rel = step["drift_relation"]
                if d_rel == "audit_log":
                    assert all(
                        d.reason != "schema_evolution"
                        for d in d_min_c + d_max_c + d_join_c
                    )
                elif d_rel == "customers":
                    assert all(
                        d.reason != "schema_evolution" for d in d_min_c + d_max_c
                    )
                    assert any(
                        d.kind == DecisionKind.INVALIDATE
                        and d.reason == "schema_evolution"
                        for d in d_join_c
                    )
                elif d_rel == "orders":
                    assert any(
                        d.kind == DecisionKind.INVALIDATE
                        and d.reason == "schema_evolution"
                        for d in d_min_c
                    )
                    assert any(
                        d.kind == DecisionKind.INVALIDATE
                        and d.reason == "schema_evolution"
                        for d in d_max_c
                    )
                    assert any(
                        d.kind == DecisionKind.INVALIDATE
                        and d.reason == "schema_evolution"
                        for d in d_join_c
                    )
        else:
            conn.execute("ROLLBACK TO SAVEPOINT fuzz_outer")
            conn.execute("RELEASE SAVEPOINT fuzz_outer")
            conn.execute("DELETE FROM _cdc_outbox")
            d_min_rb, d_max_rb, d_join_rb = _ingest_all(
                {"status": "ROLLBACK", "id": tx_id, "lsn": f"0/{lsn_box[0]:06X}"}
            )
            assert d_min_rb[0].reason == "transaction_rollback"
            assert d_max_rb[0].reason == "transaction_rollback"
            assert d_join_rb[0].reason == "transaction_rollback"

        _assert_oracle_parity()

    sub.close()


def test_wal_watermark_persistence_and_crash_recovery_idempotence() -> None:
    """
    Test 3: Durable LSN watermark persistence and crash-recovery idempotence across
    InMemoryStoreAdapter, RedisStoreAdapter, RegisteredShapesRegistry, ColdRebuildSubstrate,
    and WalStreamProcessor (with AggregateCache, SortedMultisetExtremumCache, and JoinCacheManager).
    """
    from smplcache import (
        HAS_DUCKDB,
        is_lsn_at_or_below_watermark,
        parse_postgres_lsn,
    )
    from smplcache.wal_stream import (
        is_lsn_at_or_below_watermark as ws_is_lsn_le,
        parse_postgres_lsn as ws_parse_lsn,
    )

    # 1. LSN parsing and comparison helpers
    assert parse_postgres_lsn is ws_parse_lsn
    assert is_lsn_at_or_below_watermark is ws_is_lsn_le
    assert parse_postgres_lsn(None) is None
    assert parse_postgres_lsn(True) is None
    assert parse_postgres_lsn("") is None
    assert parse_postgres_lsn(-5) is None
    assert parse_postgres_lsn(42) == 42
    assert parse_postgres_lsn("1050") == 1050
    assert parse_postgres_lsn("seq:12") == 12
    assert parse_postgres_lsn("0/16B3740") == 0x16B3740
    assert parse_postgres_lsn("1/00000001") == ((1 << 32) | 1)
    assert parse_postgres_lsn("bad/lsn") is None

    assert is_lsn_at_or_below_watermark("0/16B3740", "0/16B3748") is True
    assert is_lsn_at_or_below_watermark("0/16B3748", "0/16B3748") is True
    assert is_lsn_at_or_below_watermark("0/16B3750", "0/16B3748") is False
    assert is_lsn_at_or_below_watermark("0/FFFFFFFF", "1/00000001") is True
    assert is_lsn_at_or_below_watermark(100, 200) is True
    assert is_lsn_at_or_below_watermark("seq:5", "seq:9") is True
    # Mismatched LSN families return False rather than guessing
    assert is_lsn_at_or_below_watermark("0/100", "500") is False
    assert is_lsn_at_or_below_watermark(None, "0/100") is False
    assert is_lsn_at_or_below_watermark("0/100", None) is False

    # 2. Store Adapter & Substrate watermark persistence
    mem_store = InMemoryStoreAdapter()
    assert mem_store.get_watermark("wal_main") is None
    mem_store.set_watermark("0/16B3748", "wal_main")
    assert mem_store.get_watermark("wal_main") == "0/16B3748"

    fake_redis = _FakeRedisClient()
    redis_store = RedisStoreAdapter(fake_redis)
    assert redis_store.get_watermark("wal_main") is None
    redis_store.set_watermark("0/16B3748", "wal_main")
    assert redis_store.get_watermark("wal_main") == "0/16B3748"

    backends: list[str] = ["sqlite"] + (["duckdb"] if HAS_DUCKDB else [])
    for backend in backends:
        sub_wm = ColdRebuildSubstrate(backend=backend, database=":memory:")  # type: ignore[arg-type]
        assert sub_wm.get_watermark("wal_main") is None
        sub_wm.set_watermark("0/1000", "wal_main")
        assert sub_wm.get_watermark("wal_main") == "0/1000"
        sub_wm.create_and_seed_table(
            "orders",
            [
                {
                    "id": 1,
                    "customer_id": 10,
                    "status": "PAID",
                    "amount": Decimal("50.00"),
                }
            ],
        )
        # Apply write at 0/2000 -> advances watermark and mutates table
        evt_2000 = WriteEvent(
            relation="orders",
            old={
                "id": 1,
                "customer_id": 10,
                "status": "PAID",
                "amount": Decimal("50.00"),
            },
            new={
                "id": 1,
                "customer_id": 10,
                "status": "PAID",
                "amount": Decimal("75.00"),
            },
            event_id="0/2000",
            boundary_clock="0/2000",
        )
        sub_wm.apply_write_event(evt_2000, stream_id="wal_main")
        assert sub_wm.get_watermark("wal_main") == "0/2000"
        # Replaying a write at or below 0/2000 is skipped idempotently
        dup_insert = WriteEvent(
            relation="orders",
            new={
                "id": 99,
                "customer_id": 10,
                "status": "PAID",
                "amount": Decimal("999.00"),
            },
            event_id="0/1500",
            boundary_clock="0/1500",
        )
        sub_wm.apply_write_event(dup_insert, stream_id="wal_main")
        assert len(sub_wm.fetch_table_rows("orders")) == 1
        sub_wm.close()

    # 3. Multi-transaction WAL stream with crash & recovery idempotence
    orders_seed = [
        {"id": 1, "customer_id": 10, "status": "PAID", "amount": Decimal("100.00")},
        {"id": 2, "customer_id": 10, "status": "PAID", "amount": Decimal("200.00")},
        {"id": 3, "customer_id": 20, "status": "PAID", "amount": Decimal("150.00")},
    ]
    customers_seed = [
        {"id": 10, "region": "NA", "tier": "GOLD"},
        {"id": 20, "region": "EU", "tier": "SILVER"},
    ]

    sum_shape = QueryShape(
        relation="orders",
        agg_fn="sum",
        agg_col="amount",
        group_cols=("customer_id",),
        predicate=Predicate.from_eq("status", "PAID"),
        name="paid_sum_by_cust",
    )
    min_shape = QueryShape(
        relation="orders",
        agg_fn="min",
        agg_col="amount",
        group_cols=("customer_id",),
        predicate=Predicate.from_eq("status", "PAID"),
        name="paid_min_by_cust",
    )
    join_res = parse_join_sql(
        "SELECT c.region, SUM(o.amount) FROM orders o "
        "JOIN customers c ON o.customer_id = c.id "
        "WHERE o.status = 'PAID' GROUP BY c.region",
        name="paid_sum_by_region",
        primary_keys={"orders": "id", "customers": "id"},
    )
    assert join_res.is_supported and join_res.shape is not None
    join_shape = join_res.shape

    oracle = ColdRebuildSubstrate(backend="sqlite", database=":memory:")
    oracle.create_and_seed_table("orders", orders_seed)
    oracle.create_and_seed_table("customers", customers_seed)

    sum_cache = oracle.rebuild_aggregate_cache(sum_shape)
    min_cache = SortedMultisetExtremumCache(shape=min_shape, window_size=8)
    oracle.rebuild_extremum_cache(min_cache)
    join_mgr = JoinCacheManager(shape=join_shape)
    oracle.rebuild_join_manager(join_mgr)

    reg_store = InMemoryStoreAdapter()
    registry = RegisteredShapesRegistry(store=reg_store, stream_id="orders_wal")
    registry.register_shape(
        sum_shape,
        runtime_state=oracle.rebuild_aggregate_cache(sum_shape),
    )

    wm_store_sum = InMemoryStoreAdapter()
    wm_store_min = InMemoryStoreAdapter()
    wm_store_join = InMemoryStoreAdapter()

    proc_sum = WalStreamProcessor(
        shape=sum_shape,
        numeric_cols=("amount",),
        complete_relations=("orders", "customers"),
        watermark_store=wm_store_sum,
        stream_id="sum_stream",
    )
    proc_min = WalStreamProcessor(
        shape=min_shape,
        numeric_cols=("amount",),
        complete_relations=("orders", "customers"),
        watermark_store=wm_store_min,
        stream_id="min_stream",
    )
    proc_join = WalStreamProcessor(
        shape=join_shape,
        numeric_cols=("amount",),
        complete_relations=("orders", "customers"),
        watermark_store=wm_store_join,
        stream_id="join_stream",
    )

    def _ingest_wal(
        payload: dict[str, Any],
    ) -> tuple[list[Decision], list[Decision], list[Decision]]:
        nonlocal sum_cache, min_cache, join_mgr
        d_s, sum_cache = proc_sum.ingest(payload, sum_cache)
        d_m, min_cache = proc_min.ingest(payload, min_cache)
        d_j, join_mgr = proc_join.ingest(payload, join_mgr)
        return d_s, d_m, d_j

    # --- Transaction T1 (with SAVEPOINT rollback + committed insert, COMMIT @ 0/1000) ---
    t1_messages = [
        {"status": "BEGIN", "id": "501", "lsn": "0/0900"},
        {"status": "SAVEPOINT", "id": "501", "savepoint": "sp1", "lsn": "0/0910"},
        {
            "op": "c",
            "after": {
                "id": 99,
                "customer_id": 10,
                "status": "PAID",
                "amount": "999.00",
            },
            "source": {"table": "orders", "txId": 501, "lsn": "0/0920"},
        },
        {
            "status": "ROLLBACK_TO_SAVEPOINT",
            "id": "501",
            "savepoint": "sp1",
            "lsn": "0/0930",
        },
        {
            "op": "c",
            "after": {
                "id": 4,
                "customer_id": 10,
                "status": "PAID",
                "amount": "50.00",
            },
            "source": {"table": "orders", "txId": 501, "lsn": "0/0950"},
        },
        {"status": "COMMIT", "id": "501", "lsn": "0/1000"},
    ]
    for msg in t1_messages:
        _ingest_wal(msg)

    evt_t1 = WriteEvent(
        relation="orders",
        new={"id": 4, "customer_id": 10, "status": "PAID", "amount": Decimal("50.00")},
        event_id="0/1000",
        boundary_clock="0/1000",
    )
    oracle.apply_write_event(evt_t1, stream_id="oracle_stream")
    registry.process_write_event(evt_t1)

    assert wm_store_sum.get_watermark("sum_stream") == "0/1000"
    assert reg_store.get_watermark("orders_wal") == "0/1000"

    # --- Transaction T2 (wal2json v1 multi-change batch @ nextlsn 0/2000) ---
    t2_batch = {
        "xid": 502,
        "nextlsn": "0/2000",
        "change": [
            {
                "kind": "update",
                "schema": "public",
                "table": "orders",
                "columnnames": ["id", "customer_id", "status", "amount"],
                "columntypes": ["int4", "int4", "text", "numeric"],
                "columnvalues": [2, 10, "PAID", "250.00"],
                "oldkeys": {
                    "keynames": ["id", "customer_id", "status", "amount"],
                    "keytypes": ["int4", "int4", "text", "numeric"],
                    "keyvalues": [2, 10, "PAID", "200.00"],
                },
            },
            {
                "kind": "insert",
                "schema": "public",
                "table": "orders",
                "columnnames": ["id", "customer_id", "status", "amount"],
                "columntypes": ["int4", "int4", "text", "numeric"],
                "columnvalues": [5, 20, "PAID", "75.00"],
            },
        ],
    }
    _ingest_wal(t2_batch)
    for chg_evt in PostgresLogicalStreamDecoder(
        numeric_cols=("amount",), complete_relations=("orders", "customers")
    ).decode_wal2json_payload(t2_batch):
        oracle.apply_write_event(chg_evt)
        registry.process_write_event(chg_evt)

    assert wm_store_sum.get_watermark("sum_stream") == "0/2000"
    assert reg_store.get_watermark("orders_wal") == "0/2000"

    # --- Autocommit event @ 0/2500 ---
    autocommit_msg = {
        "op": "u",
        "before": {"id": 3, "customer_id": 20, "status": "PAID", "amount": "150.00"},
        "after": {"id": 3, "customer_id": 20, "status": "PAID", "amount": "180.00"},
        "source": {"table": "orders", "lsn": "0/2500"},
    }
    _ingest_wal(autocommit_msg)
    evt_2500 = WriteEvent(
        relation="orders",
        old={"id": 3, "customer_id": 20, "status": "PAID", "amount": Decimal("150.00")},
        new={"id": 3, "customer_id": 20, "status": "PAID", "amount": Decimal("180.00")},
        event_id="0/2500",
        boundary_clock="0/2500",
    )
    oracle.apply_write_event(evt_2500, stream_id="oracle_stream")
    registry.process_write_event(evt_2500)

    assert wm_store_sum.get_watermark("sum_stream") == "0/2500"
    assert wm_store_min.get_watermark("min_stream") == "0/2500"
    assert wm_store_join.get_watermark("join_stream") == "0/2500"
    assert reg_store.get_watermark("orders_wal") == "0/2500"

    # Save checkpoint before starting uncommitted T3
    ckpt_sum = proc_sum.checkpoint_state()
    assert ckpt_sum["watermark_lsn"] == "0/2500"
    assert "501" in ckpt_sum["committed_tx_ids"]
    assert "502" in ckpt_sum["committed_tx_ids"]

    # --- Start Transaction T3 (tx_id="503", uncommitted before simulated crash!) ---
    t3_uncommitted = [
        {"status": "BEGIN", "id": "503", "lsn": "0/3000"},
        {
            "op": "c",
            "after": {
                "id": 6,
                "customer_id": 10,
                "status": "PAID",
                "amount": "30.00",
            },
            "source": {"table": "orders", "txId": 503, "lsn": "0/3010"},
        },
        {
            "op": "u",
            "before": {
                "id": 1,
                "customer_id": 10,
                "status": "PAID",
                "amount": "100.00",
            },
            "after": {"id": 1, "customer_id": 10, "status": "PAID", "amount": "120.00"},
            "source": {"table": "orders", "txId": 503, "lsn": "0/3020"},
        },
    ]
    for msg in t3_uncommitted:
        _ingest_wal(msg)

    # Watermark must NOT have advanced past 0/2500 because T3 has not committed!
    assert wm_store_sum.get_watermark("sum_stream") == "0/2500"
    assert proc_sum._active_tx_id == "503"
    assert len(proc_sum._tx_buffer) == 2

    # Verify restore_checkpoint discards uncommitted in-flight transaction buffer
    proc_sum.restore_checkpoint(ckpt_sum)
    assert proc_sum._active_tx_id is None
    assert proc_sum._tx_buffer == []
    assert proc_sum.watermark_lsn == "0/2500"

    # Simulate process crash & recovery with fresh WalStreamProcessor instances attached to watermark_store
    proc_sum = WalStreamProcessor(
        shape=sum_shape,
        numeric_cols=("amount",),
        complete_relations=("orders", "customers"),
        watermark_store=wm_store_sum,
        stream_id="sum_stream",
    )
    proc_min = WalStreamProcessor(
        shape=min_shape,
        numeric_cols=("amount",),
        complete_relations=("orders", "customers"),
        watermark_store=wm_store_min,
        stream_id="min_stream",
    )
    proc_join = WalStreamProcessor(
        shape=join_shape,
        numeric_cols=("amount",),
        complete_relations=("orders", "customers"),
        watermark_store=wm_store_join,
        stream_id="join_stream",
    )
    assert proc_sum.watermark_lsn == "0/2500"
    assert proc_min.watermark_lsn == "0/2500"
    assert proc_join.watermark_lsn == "0/2500"

    sum_before_replay = dict(sum_cache.values)
    min_before_replay = dict(min_cache.values)
    join_before_replay = dict(join_mgr.cache.values)
    reg_before_replay = dict(reg_store.get("paid_sum_by_cust"))

    # --- Crash-recovery replay of already-committed T1, T2, and 0/2500 ---
    for msg in t1_messages:
        d_s, d_m, d_j = _ingest_wal(msg)
        if msg.get("status") == "COMMIT":
            assert d_s[0].kind == DecisionKind.PRESERVE
            assert d_s[0].reason == "duplicate_lsn_skipped"
            assert d_m[0].reason == "duplicate_lsn_skipped"
            assert d_j[0].reason == "duplicate_lsn_skipped"

    d_s_t2, d_m_t2, d_j_t2 = _ingest_wal(t2_batch)
    assert d_s_t2[0].kind == DecisionKind.PRESERVE
    assert d_s_t2[0].reason == "duplicate_lsn_skipped"
    assert d_m_t2[0].reason == "duplicate_lsn_skipped"
    assert d_j_t2[0].reason == "duplicate_lsn_skipped"

    d_s_ac, d_m_ac, d_j_ac = _ingest_wal(autocommit_msg)
    assert d_s_ac[0].kind == DecisionKind.PRESERVE
    assert d_s_ac[0].reason == "duplicate_lsn_skipped"
    assert d_m_ac[0].reason == "duplicate_lsn_skipped"
    assert d_j_ac[0].reason == "duplicate_lsn_skipped"

    # Also replay already-applied events against RegisteredShapesRegistry -> idempotent!
    reg_replay_certs = registry.process_write_event(evt_t1)
    assert reg_replay_certs[0]["decision"] == DecisionKind.PRESERVE.value
    assert reg_replay_certs[0]["reason"] == "duplicate_lsn_skipped"
    reg_replay_2500 = registry.process_write_event(evt_2500)
    assert reg_replay_2500[0]["decision"] == DecisionKind.PRESERVE.value
    assert reg_replay_2500[0]["reason"] == "duplicate_lsn_skipped"

    # Zero double-counting across all caches after full replay of pre-crash stream!
    assert sum_cache.values == sum_before_replay
    assert min_cache.values == min_before_replay
    assert join_mgr.cache.values == join_before_replay
    assert reg_store.get("paid_sum_by_cust") == reg_before_replay

    # --- Now replay T3 from BEGIN through COMMIT @ 0/3050 ---
    for msg in t3_uncommitted + [{"status": "COMMIT", "id": "503", "lsn": "0/3050"}]:
        _ingest_wal(msg)

    evt_t3_1 = WriteEvent(
        relation="orders",
        new={"id": 6, "customer_id": 10, "status": "PAID", "amount": Decimal("30.00")},
        event_id="0/3010",
        boundary_clock="0/3010",
    )
    evt_t3_2 = WriteEvent(
        relation="orders",
        old={"id": 1, "customer_id": 10, "status": "PAID", "amount": Decimal("100.00")},
        new={"id": 1, "customer_id": 10, "status": "PAID", "amount": Decimal("120.00")},
        event_id="0/3050",
        boundary_clock="0/3050",
    )
    oracle.apply_write_event(evt_t3_1, stream_id="oracle_stream")
    oracle.apply_write_event(evt_t3_2, stream_id="oracle_stream")
    registry.process_write_event(evt_t3_1)
    registry.process_write_event(evt_t3_2)

    assert wm_store_sum.get_watermark("sum_stream") == "0/3050"
    assert wm_store_min.get_watermark("min_stream") == "0/3050"
    assert wm_store_join.get_watermark("join_stream") == "0/3050"
    assert reg_store.get_watermark("orders_wal") == "0/3050"

    # Verify exact parity against fresh cold rebuild on ColdRebuildSubstrate oracle
    expected_sum = oracle.rebuild_aggregate_cache(sum_shape)
    expected_min = SortedMultisetExtremumCache(shape=min_shape, window_size=8)
    oracle.rebuild_extremum_cache(expected_min)
    expected_join = JoinCacheManager(shape=join_shape)
    oracle.rebuild_join_manager(expected_join)

    assert sum_cache.values == expected_sum.values
    assert min_cache.values == expected_min.values
    assert join_mgr.cache.values == expected_join.cache.values
    assert reg_store.get("paid_sum_by_cust") == expected_sum.values

    # Verify non-batch event at watermark LSN with different event_id is skipped on both oracle and registry
    dup_at_wm = WriteEvent(
        relation="orders",
        new={
            "id": 99,
            "customer_id": 10,
            "status": "PAID",
            "amount": Decimal("999.00"),
        },
        event_id="distinct_evt_at_3050",
        boundary_clock="0/3050",
    )
    oracle.apply_write_event(dup_at_wm, stream_id="oracle_stream")
    reg_dup_wm = registry.process_write_event(dup_at_wm)
    assert reg_dup_wm[0]["decision"] == DecisionKind.PRESERVE.value
    assert reg_dup_wm[0]["reason"] == "duplicate_lsn_skipped"
    assert oracle.rebuild_aggregate_cache(sum_shape).values == expected_sum.values
    assert reg_store.get("paid_sum_by_cust") == expected_sum.values
    oracle.close()

    # Verify bool rejection and exact-string equality in is_lsn_at_or_below_watermark
    assert is_lsn_at_or_below_watermark(True, 1) is False
    assert is_lsn_at_or_below_watermark(1, True) is False
    assert is_lsn_at_or_below_watermark("custom_lsn_tag", "custom_lsn_tag") is True

    # Verify integer LSN watermark persistence without watermark_store and END without explicit lsn
    int_proc = WalStreamProcessor(
        shape=sum_shape,
        numeric_cols=("amount",),
        complete_relations=("orders",),
    )
    int_cache = AggregateCache.from_rows(
        sum_shape,
        [{"id": 1, "customer_id": 10, "status": "PAID", "amount": Decimal("100.00")}],
    )
    d_int1, int_cache = int_proc.ingest(
        {
            "op": "c",
            "after": {"id": 10, "customer_id": 10, "status": "PAID", "amount": "25.00"},
            "source": {"table": "orders", "lsn": 1000},
        },
        int_cache,
    )
    assert d_int1[0].kind == DecisionKind.REPAIR
    assert int_proc.watermark_lsn == "1000"
    d_int_stale, int_cache = int_proc.ingest(
        {
            "op": "c",
            "after": {"id": 11, "customer_id": 10, "status": "PAID", "amount": "99.00"},
            "source": {"table": "orders", "lsn": 900},
        },
        int_cache,
    )
    assert d_int_stale[0].kind == DecisionKind.PRESERVE
    assert d_int_stale[0].reason == "duplicate_lsn_skipped"
    assert int_cache.values[10] == Decimal("125.00")

    # Transaction with numeric tx_id < watermark_lsn (501 < 1000) and END without explicit lsn must commit!
    int_proc.ingest({"status": "BEGIN", "id": "501"}, int_cache)
    int_proc.ingest(
        {
            "op": "c",
            "after": {"id": 12, "customer_id": 10, "status": "PAID", "amount": "50.00"},
            "source": {"table": "orders", "txId": 501, "lsn": 2000},
        },
        int_cache,
    )
    d_end, int_cache = int_proc.ingest(
        {"status": "END", "id": "501", "event_count": 1}, int_cache
    )
    assert d_end[0].kind == DecisionKind.REPAIR
    assert int_cache.values[10] == Decimal("175.00")
    assert int_proc.watermark_lsn == "2000"

    # Verify InMemoryStoreAdapter idempotent replay returns matching shape certificate when two keys share event_id
    multi_store = InMemoryStoreAdapter()
    dec_s1 = Decision.repair(
        "ok",
        Certificate(
            shape="shape_1",
            event_id="evt_shared_1",
            relation="orders",
            decision_kind=DecisionKind.REPAIR,
            reason_code="ok",
        ),
    )
    dec_s2 = Decision.repair(
        "ok",
        Certificate(
            shape="shape_2",
            event_id="evt_shared_1",
            relation="orders",
            decision_kind=DecisionKind.REPAIR,
            reason_code="ok",
        ),
    )
    multi_store.apply_certified_decision("shape_1", dec_s1, repaired_value={"a": 1})
    multi_store.apply_certified_decision("shape_2", dec_s2, repaired_value={"b": 2})
    replayed_s1 = multi_store.apply_certified_decision(
        "shape_1", dec_s1, repaired_value={"a": 1}
    )
    assert replayed_s1.shape == "shape_1"
    assert len(multi_store.get_certificates()) == 2
