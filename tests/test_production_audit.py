# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Production runtime receipts export and verify through the audit chain."""

from decimal import Decimal
import io
import json

import pytest

from smplcache.audit import (
    AuditError,
    export_certificates,
    normalize_receipt,
    verify_certificates,
)

from tests.test_production_runtime import change, setup


def _row(amount, tenant=1, row_id=1):
    return {"id": row_id, "tenant_id": tenant, "amount": Decimal(amount)}


def _tx(xid, old, new):
    return {"xid": xid, "change": [change("update", old, new)]}


@pytest.fixture
def produced(tmp_path):
    """(kind, receipt) pairs from every production receipt path."""
    cat, p = setup(tmp_path / "audit.db")
    out = []

    def manifest_receipts(kind):
        manifest = p.authority.view()[0]["manifest"]
        out.extend((kind, r) for r in manifest["receipts"])

    out.append(
        ("history", cat.bootstrap(p, {"public.items": [_row(3)]}, 10, lambda _: None))
    )
    manifest_receipts("bootstrap")
    out.append(("history", cat.advance_idle(p, 15, 10, lambda _: None)))
    manifest_receipts("advance_idle")
    out.append(
        ("history", cat.apply(p, _tx(20, _row(3), _row(4)), 20, 15, lambda _: None))
    )
    manifest_receipts("apply")
    txs = [(_tx(30 + k, _row(4 + k), _row(5 + k)), 30 + 10 * k) for k in range(3)]
    out.append(("history", cat.apply_many(p, txs, 20, lambda _: None)))
    manifest_receipts("apply_many")
    out.extend(("history", dict(r)) for r in p.authority.view()[0]["history"])
    assert any(
        ":" in r["transaction_id"] and ".." in r["transaction_id"]
        for k, r in out
        if k == "history"
    )
    return out


def _roundtrip(receipts, format):
    buffer = io.StringIO()
    summary = export_certificates(receipts, buffer, format=format)
    buffer.seek(0)
    assert verify_certificates(buffer, format=format)["head"] == summary["head"]
    return buffer.getvalue(), summary


@pytest.mark.parametrize("format", ["jsonl", "csv"])
def test_every_production_receipt_kind_exports_and_verifies(produced, format):
    kinds = {kind for kind, _ in produced}
    assert kinds == {"history", "bootstrap", "advance_idle", "apply", "apply_many"}
    for kind in kinds:
        _, summary = _roundtrip([r for k, r in produced if k == kind], format)
        assert summary["records"] > 0
    _, summary = _roundtrip([r for _, r in produced], format)
    assert summary["records"] == len(produced)


def test_normalization_is_idempotent_for_production_receipts(produced):
    for _, receipt in produced:
        once = normalize_receipt(receipt)
        assert normalize_receipt(once) == once


@pytest.mark.parametrize("format", ["jsonl", "csv"])
def test_tampered_production_receipt_fails_verification(produced, format):
    text, _ = _roundtrip([r for _, r in produced], format)
    for old, new in (
        ("verified_empty_native_peek", "verified_empty_native_pexk"),
        ("aligned_snapshot", "aligned_snapshoX"),
    ):
        assert old in text
        with pytest.raises(AuditError, match="audit_hash_mismatch"):
            verify_certificates(io.StringIO(text.replace(old, new, 1)), format=format)


def test_unknown_production_fields_are_still_refused(produced):
    for kind, receipt in produced:
        extra = {**receipt, "surprise": 1}
        with pytest.raises(AuditError):
            normalize_receipt(extra)
        if "certificate" in receipt:
            nested = {**receipt, "certificate": {**receipt["certificate"], "x": 1}}
            with pytest.raises(AuditError, match="audit_unknown_certificate_field"):
                normalize_receipt(nested)


def test_inconsistent_decision_envelope_is_refused(produced):
    decision = next(r for _, r in produced if "certificate" in r)
    with pytest.raises(AuditError):
        normalize_receipt(
            {
                **decision,
                "kind": (
                    "invalidate" if decision["kind"] != "invalidate" else "preserve"
                ),
            }
        )
    with pytest.raises(AuditError):
        normalize_receipt({**decision, "reason": decision["reason"] + "x"})
    history = next(r for _, r in produced if "payload_hash" in r)
    for bad in (
        {"payload_hash": "zz"},
        {"generation": True},
        {"offset": -1},
        {"transaction_id": ""},
        {"digest": "A" * 64},
    ):
        with pytest.raises(AuditError):
            normalize_receipt({**history, **bad})
    with pytest.raises(AuditError):
        normalize_receipt({"reason": "unknown_reason", "offset": 1})


def test_lsn_selection_uses_production_offsets(produced):
    buffer = io.StringIO()
    receipts = [r for k, r in produced if k == "history"]
    summary = export_certificates(receipts, buffer, since="lsn:0/20")
    assert 0 < summary["records"] < len(receipts)
    json.loads(buffer.getvalue().splitlines()[1])
