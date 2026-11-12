# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Second review of production receipts in the audit chain.

- Every malformed production receipt is refused by name, never by a crash.
- Whatever exports also verifies: ``cache_key`` and ``recorded_at`` are checked
  the same way for every receipt form.
- ``--since`` places a production receipt that has no clock of its own by the
  receipts next to it, and a refused export never verifies.
- A decision envelope may restate a certificate that uses the legacy aliases.
- The transaction identity rule is the production one.
"""

import io
import random

import pytest

from smplcache import production
from smplcache.audit import (
    AuditError,
    Selection,
    export_certificates,
    normalize_receipt,
    verify_certificates,
)

COMMIT = {
    "generation": 3,
    "offset": 20,
    "transaction_id": "20",
    "payload_hash": "a" * 64,
    "digest": "b" * 64,
}
UNSUPPORTED = {
    "key": "tenant-1",
    "kind": "unsupported",
    "reason": "source_numeric_nonfinite",
    "relation": "public.items",
    "column": "amount",
}
CERTIFICATE = {
    "shape": "s",
    "event_id": "wal_0/14_0",
    "relation": "public.items",
    "decision_kind": "repair",
    "reason_code": "value_change",
    "boundary_clock": "0/14",
}
T0, T1, T2 = (f"2026-11-1{d}T00:00:00Z" for d in (0, 1, 2))


def _export(receipts, format="jsonl", **kwargs):
    out = io.StringIO()
    summary = export_certificates(receipts, out, format=format, **kwargs)
    verified = verify_certificates(
        io.StringIO(out.getvalue()), expected_head=summary["head"]
    )
    assert verified["records"] == summary["records"]
    return out.getvalue(), summary


def _kinds(text):
    import json

    return [
        (b["receipt"].get("production") or b["receipt"]["certificate"]).get(
            "kind", "certificate"
        )
        for b in map(json.loads, text.splitlines())
        if b["type"] == "certificate"
    ]


# 1 -- malformed reasons are named refusals -----------------------------------


@pytest.mark.parametrize("reason", [["x"], {"a": 1}, 7, None, True, ("x",)])
@pytest.mark.parametrize(
    "wrap",
    [
        lambda r: {"reason": r, "offset": 1},
        lambda r: {"production": {"kind": "bootstrap", "reason": r, "offset": 1}},
        lambda r: {"production": {"kind": "advance_idle", "reason": r, "offset": 1}},
        lambda r: {**UNSUPPORTED, "reason": r},
        lambda r: {"production": {**UNSUPPORTED, "reason": r}},
    ],
)
def test_malformed_production_reason_is_a_named_refusal(reason, wrap):
    with pytest.raises(AuditError):
        normalize_receipt(wrap(reason))
    with pytest.raises(AuditError):
        export_certificates([wrap(reason)], io.StringIO())


def test_arbitrary_receipt_junk_only_ever_raises_audit_errors():
    rng = random.Random(57)
    atoms = [None, True, 0, 1, -1, 2**70, "", "x", "aligned_snapshot", "commit"]
    atoms += ["unsupported", "bootstrap", [], ["x"], {}, {"a": 1}, "a" * 64, T0]
    names = ["reason", "offset", "kind", "key", "production", "certificate"]
    names += ["cache_key", "recorded_at", "relation", "column", "generation"]
    names += ["transaction_id", "payload_hash", "digest", "duplicate", "decision"]
    names += ["decision_kind", "reason_code", "shape", "event_id", 3]

    def junk(depth=0):
        fields = rng.sample(names, rng.randint(0, 6))
        return {
            f: (
                junk(depth + 1)
                if depth < 2 and rng.random() < 0.2
                else rng.choice(atoms)
            )
            for f in fields
        }

    for _ in range(4000):
        raw = junk()
        try:
            normalized = normalize_receipt(raw)
        except AuditError:
            continue
        assert normalize_receipt(normalized) == normalized


# 2 -- whatever exports also verifies ------------------------------------------


@pytest.mark.parametrize(
    "extra, error",
    [
        ({"recorded_at": "yesterday"}, "audit_timestamp_requires_iso8601_timezone"),
        ({"recorded_at": 5}, "audit_timestamp_requires_iso8601_timezone"),
        ({"cache_key": 123}, "audit_cache_key_invalid"),
        ({"cache_key": ""}, "audit_cache_key_invalid"),
        ({"cache_key": ["k"]}, "audit_cache_key_invalid"),
    ],
)
@pytest.mark.parametrize(
    "receipt",
    [
        {"reason": "aligned_snapshot", "offset": 5},
        {"reason": "verified_empty_native_peek", "offset": 5},
        COMMIT,
        {"production": {"kind": "commit", **COMMIT}},
        UNSUPPORTED,
        CERTIFICATE,
        {"certificate": CERTIFICATE},
        {
            "certificate": CERTIFICATE,
            "key": "tenant-1",
            "kind": "repair",
            "reason": "value_change",
        },
    ],
)
def test_identity_fields_are_validated_for_every_receipt_form(receipt, extra, error):
    with pytest.raises(AuditError, match=error):
        export_certificates([{**receipt, **extra}], io.StringIO())
    with pytest.raises(AuditError, match=error):
        normalize_receipt({**receipt, **extra})


def test_valid_identity_fields_export_and_verify_on_flat_production_receipts():
    stamped = {
        "reason": "aligned_snapshot",
        "offset": 5,
        "recorded_at": T1,
        "cache_key": "tenant-1",
    }
    text, summary = _export([stamped, {**COMMIT, "recorded_at": T2}])
    assert summary["records"] == 2 and '"cache_key":"tenant-1"' in text


# 4 -- selection of receipts with no clock of their own -----------------------


def test_refused_binding_takes_the_lsn_of_the_receipt_before_it():
    def snap(o):
        return {"reason": "aligned_snapshot", "offset": o}

    stream = [snap(5), UNSUPPORTED, snap(30), {**UNSUPPORTED, "key": "tenant-2"}]
    text, summary = _export(stream, since="lsn:0/1E")
    assert summary["records"] == 2
    assert _kinds(text) == ["bootstrap", "unsupported"]
    assert '"tenant-2"' in text and '"tenant-1"' not in text
    assert _export(stream, since="lsn:0/5")[1]["records"] == 4
    assert _export(stream, since="lsn:0/1F")[1]["records"] == 0


def test_refused_binding_follows_a_decision_certificates_boundary_clock():
    stream = [CERTIFICATE, UNSUPPORTED]
    assert _export(stream, since="lsn:0/14")[1]["records"] == 2
    assert _export(stream, since="lsn:0/15")[1]["records"] == 0


def test_leading_refused_binding_takes_the_first_position_after_it():
    # A poisoned first binding is written before the generation's decisions.
    commit = {**COMMIT, "offset": 21}
    stream = [UNSUPPORTED, {**UNSUPPORTED, "key": "tenant-2"}, CERTIFICATE, commit]
    text, summary = _export(stream, since="lsn:0/14")
    assert summary["records"] == 4
    assert _kinds(text) == ["unsupported", "unsupported", "certificate", "commit"]
    text, summary = _export(stream, since="lsn:0/15")
    assert _kinds(text) == ["commit"]


@pytest.mark.parametrize("format", ["jsonl", "csv"])
def test_a_stream_with_no_position_at_all_is_refused_by_name(format):
    out = io.StringIO()
    with pytest.raises(AuditError, match="audit_lsn_unavailable"):
        export_certificates([UNSUPPORTED], out, since="lsn:0/1", format=format)
    # The abandoned stream has no footer, so it can never pass for an export.
    with pytest.raises(AuditError, match="audit_missing_footer"):
        verify_certificates(io.StringIO(out.getvalue()))
    with pytest.raises(AuditError, match="audit_time_unavailable"):
        export_certificates(
            [COMMIT, UNSUPPORTED], io.StringIO(), since=T0, format=format
        )


def test_production_receipts_are_time_filtered_by_the_stamp_before_them():
    stream = [
        {"reason": "aligned_snapshot", "offset": 5, "recorded_at": T0},
        {**COMMIT, "offset": 6},
        {"reason": "verified_empty_native_peek", "offset": 7},
        {**COMMIT, "offset": 8, "recorded_at": T2},
        {"reason": "verified_empty_native_peek", "offset": 9},
        UNSUPPORTED,
    ]
    assert _export(stream, since=T0)[1]["records"] == 6
    text, summary = _export(stream, since=T1)
    assert summary["records"] == 3
    assert _kinds(text) == ["commit", "advance_idle", "unsupported"]
    assert _export(stream, since="2026-11-13T00:00:00Z")[1]["records"] == 0


def test_certificates_never_borrow_a_position():
    late = {**CERTIFICATE, "recorded_at": T2}
    with pytest.raises(AuditError, match="audit_time_unavailable"):
        _export([late, CERTIFICATE], since=T0)
    unclocked = {**CERTIFICATE, "boundary_clock": None}
    with pytest.raises(AuditError, match="audit_lsn_unavailable"):
        _export([CERTIFICATE, unclocked], since="lsn:0/1")


def test_cli_refusal_part_way_through_leaves_no_output_file(tmp_path):
    import json

    from smplcache.cli import main

    source, target = tmp_path / "receipts.jsonl", tmp_path / "export.jsonl"
    lines = [{"reason": "aligned_snapshot", "offset": 30}, COMMIT, CERTIFICATE]
    lines.append({**CERTIFICATE, "boundary_clock": None})  # cannot be placed
    source.write_text("".join(json.dumps(r) + "\n" for r in lines))
    command = ["certs", "export", "--store", source.as_uri(), "--output", str(target)]
    assert main([*command, "--since", "lsn:0/1"]) == 2
    assert not target.exists() and list(tmp_path.iterdir()) == [source]
    # One refused binding in the stream no longer aborts the export.
    source.write_text("".join(json.dumps(r) + "\n" for r in [*lines[:3], UNSUPPORTED]))
    assert main([*command, "--since", "lsn:0/1"]) == 0
    with target.open() as exported:
        assert verify_certificates(exported)["records"] == 4


def test_verification_replays_inherited_positions():
    import json

    stream = [{"reason": "aligned_snapshot", "offset": 30}, UNSUPPORTED]
    text, summary = _export(stream, since="lsn:0/1E")
    blocks = [json.loads(line) for line in text.splitlines()]
    assert summary["records"] == 2
    # Drop the positioned receipt and re-chain: the refusal has no position
    # left to stand on, so the forged export is not a valid selection.
    from smplcache.audit import _signed

    header = blocks[0]
    lone = _signed(
        {
            "type": "certificate",
            "index": 1,
            "previous": header["hash"],
            "receipt": blocks[2]["receipt"],
        }
    )
    footer = _signed({"type": "footer", "count": 1, "previous": lone["hash"]})
    forged = "\n".join(json.dumps(b) for b in (header, lone, footer)) + "\n"
    with pytest.raises(AuditError, match="audit_lsn_unavailable"):
        verify_certificates(io.StringIO(forged))


def test_selection_position_is_the_receipts_own_clock():
    lsn, time = Selection("lsn:0/10"), Selection(T1)
    commit = normalize_receipt({**COMMIT, "recorded_at": T2})
    refused = normalize_receipt(UNSUPPORTED)
    assert lsn.position(commit) == 20 and lsn.position(refused) is None
    assert time.position(refused) is None
    assert lsn.includes(commit) and time.includes(commit)
    assert lsn.includes(refused, 16) and not lsn.includes(refused, 15)
    assert lsn.includes(normalize_receipt({**COMMIT, "offset": 16}))
    assert not lsn.includes(normalize_receipt({**COMMIT, "offset": 15}))


# 5 -- decision envelopes over aliased certificates ---------------------------


def test_decision_envelope_accepts_legacy_certificate_aliases():
    aliased = {k: v for k, v in CERTIFICATE.items() if k[:3] not in ("dec", "rea")}
    aliased.update(decision="repair", reason="value_change")
    envelope = {
        "certificate": aliased,
        "key": "tenant-1",
        "kind": "repair",
        "reason": "value_change",
    }
    canonical = normalize_receipt({**envelope, "certificate": CERTIFICATE})
    assert normalize_receipt(envelope) == canonical
    assert canonical["cache_key"] == "tenant-1"
    for field, value in (("kind", "preserve"), ("reason", "noop_update")):
        with pytest.raises(AuditError, match="audit_receipt_envelope_invalid"):
            normalize_receipt({**envelope, field: value})
    conflicted = {**aliased, "decision_kind": "preserve"}
    with pytest.raises(AuditError, match="audit_certificate_alias_conflict"):
        normalize_receipt({**envelope, "certificate": conflicted})


# 8 -- one transaction identity rule ------------------------------------------


@pytest.mark.parametrize("transaction_id", ["", "x" * 257, 5, None, b"1"])
def test_commit_transaction_identity_follows_the_production_rule(transaction_id):
    assert not production.valid_transaction_id(transaction_id)
    with pytest.raises(AuditError, match="audit_production_receipt_invalid"):
        normalize_receipt({**COMMIT, "transaction_id": transaction_id})


def test_commit_receipt_fields_are_the_production_ones(tmp_path):
    from tests.test_production_runtime import setup

    cat, p = setup(tmp_path / "fields.db")
    receipt = cat.bootstrap(p, {"public.items": []}, 10, lambda _: None)
    assert set(receipt) == {"duplicate", *production.COMMIT_RECEIPT_FIELDS}
    assert production.valid_transaction_id("x" * 256)
    assert normalize_receipt({**COMMIT, "transaction_id": "x" * 256})


# Refused bindings: exactly the two reasons the runtime writes -----------------

UNSUPPORTED_REASONS = ["source_numeric_nonfinite", "source_numeric_null_ambiguous"]


@pytest.mark.parametrize("reason", UNSUPPORTED_REASONS)
@pytest.mark.parametrize("format", ["jsonl", "csv"])
def test_each_refused_binding_reason_exports_and_verifies(reason, format):
    receipt = {**UNSUPPORTED, "reason": reason}
    normalized = normalize_receipt(receipt)
    assert normalized == normalize_receipt(normalized)
    assert normalized["cache_key"] == "tenant-1"
    assert normalized["production"] == {
        "kind": "unsupported",
        "reason": reason,
        "relation": "public.items",
        "column": "amount",
    }
    out = io.StringIO()
    stream = [{"reason": "aligned_snapshot", "offset": 5}, receipt, COMMIT]
    summary = export_certificates(stream, out, format=format)
    verified = verify_certificates(
        io.StringIO(out.getvalue()), format=format, expected_head=summary["head"]
    )
    assert verified["records"] == summary["records"] == 3
    assert reason in out.getvalue()
    # The reason is hashed: swapping one admitted reason for the other breaks it.
    other = next(r for r in UNSUPPORTED_REASONS if r != reason)
    with pytest.raises(AuditError, match="audit_hash_mismatch"):
        verify_certificates(
            io.StringIO(out.getvalue().replace(reason, other)), format=format
        )


def test_both_formats_agree_on_the_head_of_refused_binding_receipts():
    stream = [{**UNSUPPORTED, "reason": r} for r in UNSUPPORTED_REASONS]
    heads = set()
    for format in ("jsonl", "csv"):
        out = io.StringIO()
        heads.add(export_certificates(stream, out, format=format)["head"])
    assert len(heads) == 1


@pytest.mark.parametrize(
    "reason",
    [
        "source_numeric_null",
        "source_numeric_null_ambiguous ",
        "SOURCE_NUMERIC_NULL_AMBIGUOUS",
        "aligned_snapshot",
        "value_change",
        "",
    ],
)
def test_no_other_refused_binding_reason_is_admitted(reason):
    for receipt in (
        {**UNSUPPORTED, "reason": reason},
        {"production": {**UNSUPPORTED, "reason": reason}},
    ):
        receipt.get("production", {}).pop("key", None)
        with pytest.raises(AuditError, match="audit_production_reason_unknown"):
            normalize_receipt(receipt)


@pytest.mark.parametrize("reason", UNSUPPORTED_REASONS)
def test_refused_binding_reasons_stay_strict_on_every_other_field(reason):
    receipt = {**UNSUPPORTED, "reason": reason}
    for change in (
        {"relation": "public.items;drop"},
        {"column": "Amount"},
        {"column": 5},
        {"kind": "commit"},
        {"key": ""},
        {"offset": 1},
        {"extra": 1},
    ):
        with pytest.raises(AuditError):
            normalize_receipt({**receipt, **change})
    for snapshot in ({"reason": reason, "offset": 5},):
        with pytest.raises(AuditError, match="audit_production_reason_unknown"):
            normalize_receipt(snapshot)
