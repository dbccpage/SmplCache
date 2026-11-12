# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Second review of production receipts in the audit chain.

- Every malformed production receipt is refused by name, never by a crash.
- Whatever exports also verifies: ``cache_key`` and ``recorded_at`` are checked
  the same way for every receipt form.
- ``--since`` places every receipt by its own clock and never by a neighbour;
  a refused export writes nothing.
- An export names schema v2 exactly when it holds a production receipt, so a
  certificate-only export stays a v1 export.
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


# 4 -- selection never borrows a clock ----------------------------------------


def _snap(offset, **extra):
    return {"reason": "aligned_snapshot", "offset": offset, **extra}


@pytest.mark.parametrize(
    "stream",
    [
        # A stamped certificate next to runtime receipts lends them nothing.
        [{**CERTIFICATE, "recorded_at": "2026-11-10T09:00:00Z"}, _snap(100), COMMIT],
        [_snap(100), COMMIT, {**CERTIFICATE, "recorded_at": "2026-11-10T11:00:00Z"}],
        [_snap(100), COMMIT],
        [_snap(100, recorded_at=T2), COMMIT],
        [{**UNSUPPORTED, "offset": 5}],
    ],
)
@pytest.mark.parametrize("format", ["jsonl", "csv"])
def test_time_selection_refuses_a_receipt_without_a_recorded_time(stream, format):
    with pytest.raises(AuditError, match="audit_time_unavailable"):
        export_certificates(
            stream, io.StringIO(), since="2026-11-10T10:00:00Z", format=format
        )


def test_time_selection_uses_each_receipts_own_stamp():
    stream = [
        _snap(5, recorded_at=T0),
        {**COMMIT, "offset": 6, "recorded_at": T1},
        {**UNSUPPORTED, "recorded_at": T2},
        {**CERTIFICATE, "recorded_at": T0},
    ]
    assert _export(stream, since=T0)[1]["records"] == 4
    text, summary = _export(stream, since=T1)
    assert _kinds(text) == ["commit", "unsupported"]
    assert _export(stream, since="2026-11-13T00:00:00Z")[1]["records"] == 0


def test_time_selection_refuses_at_the_first_unstamped_receipt():
    read = []

    def source():
        for offset in range(1, 200_000):
            read.append(offset)
            yield _snap(offset)

    with pytest.raises(AuditError, match="audit_time_unavailable"):
        export_certificates(source(), io.StringIO(), since=T0)
    assert read == [1]


@pytest.mark.parametrize(
    "stream",
    [
        [{**COMMIT, "offset": 100}, UNSUPPORTED, {**COMMIT, "offset": 200}],
        [{**COMMIT, "offset": 100}, {**COMMIT, "offset": 200}, UNSUPPORTED],
        [UNSUPPORTED, {**COMMIT, "offset": 200}],
        [CERTIFICATE, UNSUPPORTED],
        [UNSUPPORTED],
    ],
)
def test_lsn_selection_refuses_a_refused_binding_without_its_generation_offset(
    stream,
):
    # Its neighbours in a file say nothing about which generation refused it.
    with pytest.raises(AuditError, match="audit_lsn_unavailable"):
        export_certificates(stream, io.StringIO(), since="lsn:0/C8")
    assert _export(stream)[1]["records"] == len(stream)


def test_lsn_selection_places_a_refused_binding_by_its_own_generation_offset():
    early, late = {**UNSUPPORTED, "offset": 100}, {**UNSUPPORTED, "offset": 200}
    commits = [{**COMMIT, "offset": 100}, {**COMMIT, "offset": 200}]
    chosen = set()
    import itertools

    for stream in itertools.permutations([early, late, *commits]):
        text, summary = _export(list(stream), since="lsn:0/C8")
        assert summary["records"] == 2
        assert sorted(_kinds(text)) == ["commit", "unsupported"]
        assert '"offset":200' in text and '"offset":100' not in text
        chosen.add(summary["records"])
    assert chosen == {2}
    assert _export([early, late], since="lsn:0/C9")[1]["records"] == 0


@pytest.mark.parametrize("format", ["jsonl", "csv"])
def test_refused_binding_offset_is_optional_strict_and_hashed(format):
    stamped = {**UNSUPPORTED, "offset": 7}
    normalized = normalize_receipt(stamped)
    assert normalized["production"] == {
        "kind": "unsupported",
        "reason": "source_numeric_nonfinite",
        "relation": "public.items",
        "column": "amount",
        "offset": 7,
    }
    assert normalize_receipt(normalized) == normalized
    assert "offset" not in normalize_receipt(UNSUPPORTED)["production"]
    out = io.StringIO()
    summary = export_certificates([stamped, UNSUPPORTED], out, format=format)
    assert verify_certificates(io.StringIO(out.getvalue()))["head"] == summary["head"]
    other = io.StringIO()
    assert (
        export_certificates([UNSUPPORTED, UNSUPPORTED], other, format=format)["head"]
        != summary["head"]
    )
    for offset in (-1, 2**64, True, "7", None, 7.0):
        with pytest.raises(AuditError, match="audit_production_offset_invalid"):
            normalize_receipt({**UNSUPPORTED, "offset": offset})


def test_manifest_receipts_carry_their_generations_offset(tmp_path):
    from smplcache.audit import manifest_receipts
    from tests.test_production_runtime import change, setup
    from decimal import Decimal

    cat, p = setup(tmp_path / "manifest.db")
    row = {"id": 1, "tenant_id": 1, "amount": Decimal(3)}
    cat.bootstrap(p, {"public.items": [row]}, 10, lambda _: None)
    first = p.authority.view()[0]["manifest"]
    tx = {"xid": 20, "change": [change("update", row, {**row, "amount": Decimal(4)})]}
    cat.apply(p, tx, 200, 10, lambda _: None)
    second = dict(p.authority.view()[0]["manifest"])
    # The runtime writes a refused binding into the generation's receipts with
    # no offset of its own; the generation that holds it supplies one.
    second["receipts"] = [UNSUPPORTED, *second["receipts"]]
    stream = [*manifest_receipts(first), *manifest_receipts(second)]
    assert [normalize_receipt(r).get("production", {}).get("kind") for r in stream] == [
        "bootstrap",
        "commit",
        "unsupported",
        None,
        None,
        "commit",
    ]
    assert normalize_receipt(stream[2])["production"]["offset"] == 200
    assert second["receipts"][0] == UNSUPPORTED  # the manifest is not modified
    text, summary = _export(stream, since="lsn:0/C8")
    assert _kinds(text) == ["unsupported", "certificate", "certificate", "commit"]
    assert _export(stream, since="lsn:0/A")[1]["records"] == 6
    for broken in ({}, {"receipts": []}, {**second, "offset": -1}, [], None):
        with pytest.raises(AuditError, match="audit_manifest_invalid"):
            list(manifest_receipts(broken))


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
    lines = [_snap(30), COMMIT, CERTIFICATE]
    source.write_text("".join(json.dumps(r) + "\n" for r in [*lines, UNSUPPORTED]))
    command = ["certs", "export", "--store", source.as_uri(), "--output", str(target)]
    assert main([*command, "--since", "lsn:0/1"]) == 2
    assert not target.exists() and list(tmp_path.iterdir()) == [source]
    # With its generation's offset the refused binding no longer stops it.
    placed = {**UNSUPPORTED, "offset": 20}
    source.write_text("".join(json.dumps(r) + "\n" for r in [*lines, placed]))
    assert main([*command, "--since", "lsn:0/1"]) == 0
    with target.open() as exported:
        assert verify_certificates(exported)["records"] == 4


def test_a_failed_export_writes_nothing():
    for format in ("jsonl", "csv"):
        out = io.StringIO()
        stream = [COMMIT, COMMIT, {"reason": "unknown_reason", "offset": 1}]
        with pytest.raises(AuditError, match="audit_production_reason_unknown"):
            export_certificates(stream, out, format=format)
        assert out.getvalue() == ""


def test_verification_refuses_an_unplaced_receipt_under_a_selection():
    import json

    from smplcache.audit import _signed

    text, _ = _export([_snap(30), UNSUPPORTED])
    blocks = [json.loads(line) for line in text.splitlines()]
    schema = blocks[0]["schema"]
    header = _signed(
        {
            **{k: v for k, v in blocks[0].items() if k != "hash"},
            "selection": {"since": "lsn:0/1E"},
        },
        schema,
    )
    chain, previous = [header], header["hash"]
    for index, block in enumerate(blocks[1:3], 1):
        signed = _signed(
            {
                "type": "certificate",
                "index": index,
                "previous": previous,
                "receipt": block["receipt"],
            },
            schema,
        )
        chain.append(signed)
        previous = signed["hash"]
    chain.append(_signed({"type": "footer", "count": 2, "previous": previous}, schema))
    forged = "\n".join(json.dumps(b) for b in chain) + "\n"
    with pytest.raises(AuditError, match="audit_lsn_unavailable"):
        verify_certificates(io.StringIO(forged))


def test_selection_position_is_the_receipts_own_clock():
    lsn, time = Selection("lsn:0/10"), Selection(T1)
    commit = normalize_receipt({**COMMIT, "recorded_at": T2})
    refused = normalize_receipt(UNSUPPORTED)
    assert lsn.position(commit) == 20 and lsn.position(refused) is None
    assert time.position(refused) is None
    assert lsn.includes(commit) and time.includes(commit)
    assert lsn.includes(normalize_receipt({**COMMIT, "offset": 16}))
    assert not lsn.includes(normalize_receipt({**COMMIT, "offset": 15}))
    assert lsn.includes(normalize_receipt({**UNSUPPORTED, "offset": 16}))
    assert not lsn.includes(normalize_receipt({**UNSUPPORTED, "offset": 15}))
    with pytest.raises(AuditError, match="audit_lsn_unavailable"):
        lsn.includes(refused)
    with pytest.raises(AuditError, match="audit_time_unavailable"):
        time.includes(refused)


# 4b -- schema versions: v1 stays what a v1 verifier reads ---------------------

V1, V2 = "smplcache-certs-v1", "smplcache-certs-v2"
STAMPED = {**CERTIFICATE, "recorded_at": T1, "cache_key": "tenant-1"}


def _header(text, format):
    import csv
    import json

    if format == "jsonl":
        return None, json.loads(text.splitlines()[0])["schema"]
    rows = list(csv.reader(io.StringIO(text)))
    return rows[0], json.loads(rows[1][rows[0].index("schema")])


@pytest.mark.parametrize("format", ["jsonl", "csv"])
def test_certificate_only_export_is_byte_for_byte_the_v1_format(format):
    from smplcache.audit import CERT_FIELDS

    out = io.StringIO()
    summary = export_certificates([STAMPED, CERTIFICATE], out, format=format)
    columns, schema = _header(out.getvalue(), format)
    assert schema == V1 and "production" not in out.getvalue()
    if format == "csv":
        # Exactly the column set a verifier that predates production receipts
        # requires (it refuses any other header with audit_csv_schema_mismatch).
        assert columns == [
            "type",
            "schema",
            "algorithm",
            "source_kind",
            "selection",
            "index",
            "count",
            "previous",
            "hash",
            "cache_key",
            "recorded_at",
            *CERT_FIELDS,
        ]
    assert verify_certificates(io.StringIO(out.getvalue()))["head"] == summary["head"]


@pytest.mark.parametrize("format", ["jsonl", "csv"])
@pytest.mark.parametrize(
    "stream",
    [[COMMIT], [STAMPED, COMMIT], [COMMIT, STAMPED], [UNSUPPORTED, CERTIFICATE]],
)
def test_an_export_with_production_receipts_is_schema_v2(stream, format):
    from smplcache.audit import CSV_COLUMNS

    out = io.StringIO()
    summary = export_certificates(stream, out, format=format)
    columns, schema = _header(out.getvalue(), format)
    assert schema == V2
    if format == "csv":
        assert columns == list(CSV_COLUMNS) and columns[-1] == "production"
    assert verify_certificates(io.StringIO(out.getvalue()))["head"] == summary["head"]
    other = io.StringIO()
    twin = export_certificates(
        stream, other, format="csv" if format == "jsonl" else "jsonl"
    )
    assert twin["head"] == summary["head"]


def test_schema_name_is_bound_into_every_hash_and_to_the_content():
    import json

    from smplcache.audit import _signed

    def rechain(receipts, schema, signed_as=None):
        label, schema = schema, signed_as or schema
        header = _signed(
            {
                "type": "header",
                "schema": label,
                "algorithm": "sha256",
                "source_kind": "provided",
                "selection": {"since": None},
            },
            schema,
        )
        chain, previous = [header], header["hash"]
        for index, receipt in enumerate(receipts, 1):
            block = _signed(
                {
                    "type": "certificate",
                    "index": index,
                    "previous": previous,
                    "receipt": normalize_receipt(receipt),
                },
                schema,
            )
            chain.append(block)
            previous = block["hash"]
        chain.append(
            _signed(
                {"type": "footer", "count": len(receipts), "previous": previous}, schema
            )
        )
        return "\n".join(json.dumps(b) for b in chain) + "\n"

    assert verify_certificates(io.StringIO(rechain([CERTIFICATE], V1)))["valid"]
    assert verify_certificates(io.StringIO(rechain([COMMIT, CERTIFICATE], V2)))["valid"]
    # v1 never carries a production receipt; v2 always carries at least one.
    with pytest.raises(AuditError, match="audit_schema_content_mismatch"):
        verify_certificates(io.StringIO(rechain([COMMIT], V1)))
    with pytest.raises(AuditError, match="audit_schema_content_mismatch"):
        verify_certificates(io.StringIO(rechain([CERTIFICATE], V2)))
    with pytest.raises(AuditError, match="audit_schema_content_mismatch"):
        verify_certificates(io.StringIO(rechain([], V2)))
    with pytest.raises(AuditError, match="audit_hash_mismatch"):
        verify_certificates(io.StringIO(rechain([CERTIFICATE], "smplcache-certs-v3")))
    with pytest.raises(AuditError, match="audit_header_invalid"):
        verify_certificates(
            io.StringIO(rechain([CERTIFICATE], "smplcache-certs-v3", signed_as=V1))
        )
    # Relabelling an export as the other version breaks its hashes.
    text, _ = _export([COMMIT])
    with pytest.raises(AuditError, match="audit_hash_mismatch"):
        verify_certificates(io.StringIO(text.replace(V2, V1)))


def test_csv_columns_must_match_the_schema_version():
    import csv

    from smplcache.audit import CSV_COLUMNS

    out = io.StringIO()
    export_certificates([CERTIFICATE], out, format="csv")
    rows = list(csv.DictReader(io.StringIO(out.getvalue())))
    widened = io.StringIO()
    writer = csv.DictWriter(widened, fieldnames=CSV_COLUMNS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    with pytest.raises(AuditError, match="audit_csv_schema_mismatch"):
        verify_certificates(io.StringIO(widened.getvalue()))
    out = io.StringIO()
    export_certificates([COMMIT], out, format="csv")
    rows = list(csv.DictReader(io.StringIO(out.getvalue())))
    narrowed = io.StringIO()
    writer = csv.DictWriter(
        narrowed,
        fieldnames=CSV_COLUMNS[:-1],
        lineterminator="\n",
        extrasaction="ignore",
    )
    writer.writeheader()
    writer.writerows(rows)
    with pytest.raises(AuditError):
        verify_certificates(io.StringIO(narrowed.getvalue()))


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
        {"offset": -1},
        {"offset": "1"},
        {"generation": 1},
        {"extra": 1},
    ):
        with pytest.raises(AuditError):
            normalize_receipt({**receipt, **change})
    for snapshot in ({"reason": reason, "offset": 5},):
        with pytest.raises(AuditError, match="audit_production_reason_unknown"):
            normalize_receipt(snapshot)
