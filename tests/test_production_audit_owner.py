# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Owner review of PR #57.

- ``production_cli`` never reports readiness for a catalog that fails the
  schema preflight: when no text-profile candidate passes, prepare refuses.
- A refused-binding (``unsupported``) receipt always names its binding: a
  non-empty ``cache_key`` is required in every form, on export and verify.
- ``--since`` uses only a receipt's own clock, so the order of the receipts
  never changes what is selected or refused.
"""

import csv
import io
import itertools
import json

import pytest

from smplcache import production_cli
from smplcache.audit import (
    CSV_COLUMNS,
    SCHEMA_PRODUCTION,
    AuditError,
    _flatten,
    _signed,
    export_certificates,
    normalize_receipt,
    verify_certificates,
)
from smplcache.production import ProductionError
from smplcache.production_runtime import RuntimeCatalog

# 1 -- prepare refuses when every profile candidate fails the preflight -------

ITEMS = {
    "public.items": {
        "columns": [["id", "int4"], ["flag", "bool"], ["amount", "numeric"]],
        "primary_key": ["id"],
    }
}
BOOL_GROUP = "SELECT flag, COUNT(*) FROM public.items GROUP BY flag"


def _fake_cli(monkeypatch, sql):
    """Serve ITEMS to ``production_cli`` and stand in for every connection."""
    events = []

    class Source:
        def __init__(self, dsn, slot, relations, **kwargs):
            assert set(relations) == set(ITEMS)

        def metadata(self):
            return ITEMS

        def inspect(self):
            events.append("inspect")
            return "incarnation", "schema-digest"

        def validate_catalog(self, catalog, schema=None):
            # ``check`` validates the bound catalog against the live schema
            # and arms its numeric guard from it (PR #61).
            assert schema == "schema-digest"
            catalog.validate_schema(ITEMS)
            catalog.set_numeric_guard(ITEMS)

        def authority(self, namespace, persistent):
            events.append("authority")
            return Authority()

        def backend_start_visible(self):
            return True

        def close(self):
            pass

    class Authority:
        limits = production_cli.Limits()

        def cutover_blockers(self):
            return []

        def close(self):
            pass

    class Mirror:
        def __init__(self, client, namespace, limits):
            self.client = client

    monkeypatch.setattr(production_cli, "PostgresSource", Source)
    monkeypatch.setattr(production_cli, "RedisMirror", Mirror)
    monkeypatch.setenv("SMPL_OWNER_DSN", "unused")
    monkeypatch.setenv("SMPL_OWNER_REDIS", "redis://127.0.0.1:1/0")
    config = {
        "namespace": "n",
        "source_id": "pg",
        "slot": "s",
        "policy_version": "v1",
        "postgres_dsn_env": "SMPL_OWNER_DSN",
        "redis_url_env": "SMPL_OWNER_REDIS",
        "redis_cluster": False,
        "bindings": [{"key": "flags", "sql": sql, "context": {}}],
        "limits": {},
    }
    monkeypatch.setattr(production_cli, "configuration", lambda path: config)
    return config, events


# Each SQL fails the preflight under every text profile; the refusal is the
# plain shape's own reason, not the generic build failure.
REFUSED_SQL = [
    ("SELECT SUM(missing) FROM public.items", "query_column_not_in_source"),
    ("SELECT SUM(flag) FROM public.items", "aggregate_source_type_unverified"),
    (BOOL_GROUP, "query_source_type_or_column_mismatch"),
]


@pytest.mark.parametrize("sql, reason", REFUSED_SQL)
def test_prepare_refuses_when_no_profile_candidate_passes_the_preflight(
    monkeypatch, sql, reason
):
    config, events = _fake_cli(monkeypatch, sql)
    with pytest.raises(ProductionError) as refusal:
        production_cli.prepare(config)
    # The plain shape's own preflight reason, before any identity is built.
    assert str(refusal.value) == reason
    assert events == []


@pytest.mark.parametrize("sql, reason", REFUSED_SQL)
def test_check_refuses_an_invalid_catalog_and_prints_no_identity(
    monkeypatch, capsys, sql, reason
):
    _, events = _fake_cli(monkeypatch, sql)
    assert production_cli.main(["check", "--config", "unused.json"]) == 1
    printed = json.loads(capsys.readouterr().out)
    assert printed == {"status": "origin_required", "reason": reason}
    assert events == []


def test_check_still_reports_a_valid_catalog(monkeypatch, capsys):
    _fake_cli(monkeypatch, "SELECT COUNT(*) FROM public.items WHERE flag = true")
    assert production_cli.main(["check", "--config", "unused.json"]) == 0
    printed = json.loads(capsys.readouterr().out)
    assert printed["identity"]["schema"] == "schema-digest"
    assert printed["dsn_role_sees_all_backend_start"] is True


def test_prepare_validates_the_final_catalog(monkeypatch):
    config, events = _fake_cli(
        monkeypatch, "SELECT COUNT(*) FROM public.items WHERE flag = true"
    )
    checked = []
    original = RuntimeCatalog.validate_schema

    def validate(self, metadata):
        checked.append(len(self.bindings))
        original(self, metadata)

    monkeypatch.setattr(RuntimeCatalog, "validate_schema", validate)
    production_cli.prepare(config)
    # One preflight per candidate, then the bound catalog itself.
    assert checked[-1] == 1 and len(checked) >= 2
    assert events == ["inspect", "authority"]


# 2 -- a refused binding always names its binding -----------------------------

REFUSED = {
    "kind": "unsupported",
    "reason": "source_numeric_nonfinite",
    "relation": "public.items",
    "column": "amount",
}


@pytest.mark.parametrize("cache_key", [None, ""])
def test_wrapped_refused_binding_requires_a_cache_key(cache_key):
    wrapped = {"production": REFUSED}
    if cache_key is not None:
        wrapped["cache_key"] = cache_key
    with pytest.raises(AuditError, match="audit_cache_key_invalid"):
        normalize_receipt(wrapped)
    canonical = {"cache_key": cache_key, "recorded_at": None, "production": REFUSED}
    with pytest.raises(AuditError, match="audit_cache_key_invalid"):
        normalize_receipt(canonical)
    for format in ("jsonl", "csv"):
        out = io.StringIO()
        with pytest.raises(AuditError, match="audit_cache_key_invalid"):
            export_certificates([wrapped], out, format=format)
        assert out.getvalue() == ""
    # Named, the same receipt is admitted in every form.
    named = normalize_receipt({**wrapped, "cache_key": "tenant-1"})
    assert named["cache_key"] == "tenant-1"
    assert normalize_receipt(named) == named
    flat = {"key": "tenant-1", **REFUSED}
    assert normalize_receipt(flat) == named


def _forged(receipts, format):
    """A correctly chained v2 export of receipts that bypass normalization."""
    schema = SCHEMA_PRODUCTION
    header = _signed(
        {
            "type": "header",
            "schema": schema,
            "algorithm": "sha256",
            "source_kind": "provided",
            "selection": {"since": None},
        },
        schema,
    )
    blocks, previous = [header], header["hash"]
    for index, receipt in enumerate(receipts, 1):
        block = _signed(
            {
                "type": "certificate",
                "index": index,
                "previous": previous,
                "receipt": receipt,
            },
            schema,
        )
        blocks.append(block)
        previous = block["hash"]
    footer = {"type": "footer", "count": len(receipts), "previous": previous}
    blocks.append(_signed(footer, schema))
    if format == "jsonl":
        return "".join(json.dumps(b) + "\n" for b in blocks)
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=CSV_COLUMNS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(_flatten(b) for b in blocks)
    return out.getvalue()


@pytest.mark.parametrize("format", ["jsonl", "csv"])
def test_verifier_refuses_a_refused_binding_without_a_cache_key(format):
    named = {"cache_key": "tenant-1", "recorded_at": None, "production": REFUSED}
    assert verify_certificates(io.StringIO(_forged([named], format)), format=format)[
        "valid"
    ]
    for cache_key in (None, ""):
        bare = {**named, "cache_key": cache_key}
        with pytest.raises(AuditError, match="audit_cache_key_invalid"):
            verify_certificates(io.StringIO(_forged([bare], format)), format=format)


# 3 -- the order of the receipts never changes the selection ------------------

COMMIT = {
    "transaction_id": "90",
    "payload_hash": "a" * 64,
    "digest": "b" * 64,
}
AT_90 = {**COMMIT, "generation": 1, "offset": 0x90}
AT_100 = {**COMMIT, "generation": 2, "offset": 0x100, "transaction_id": "256"}
UNCLOCKED = {"key": "tenant-1", **REFUSED}


def _outcome(stream, since):
    out = io.StringIO()
    try:
        export_certificates(stream, out, since=since)
    except AuditError as exc:
        return str(exc)
    lines = out.getvalue().splitlines()[1:-1]
    return sorted(json.dumps(json.loads(line)["receipt"]) for line in lines)


@pytest.mark.parametrize("since", ["lsn:0/95", "lsn:0/90", "lsn:0/101"])
def test_shuffled_receipts_give_the_same_refusal_without_a_clock(since):
    stream = [AT_90, UNCLOCKED, AT_100]
    outcomes = {
        json.dumps(_outcome(list(order), since))
        for order in itertools.permutations(stream)
    }
    assert outcomes == {json.dumps("audit_lsn_unavailable")}


@pytest.mark.parametrize("since", ["lsn:0/95", "lsn:0/90", "lsn:0/101"])
def test_shuffled_receipts_give_the_same_selection_with_their_own_offset(since):
    early = {**UNCLOCKED, "offset": 0x90}
    late = {**UNCLOCKED, "key": "tenant-2", "offset": 0x100}
    stream = [AT_90, early, AT_100, late]
    outcomes = {
        json.dumps(_outcome(list(order), since))
        for order in itertools.permutations(stream)
    }
    assert len(outcomes) == 1
    (selected,) = [json.loads(o) for o in outcomes]
    threshold = int(since.split("/")[1], 16)
    expected = sum(r["offset"] >= threshold for r in stream)
    assert len(selected) == expected


# 4 -- a generation manifest never moves a refused binding's own offset -------


def _manifest(offset, *receipts):
    return {
        "generation": 2,
        "offset": offset,
        "transaction_id": "wal:200:9",
        "payload_hash": "a" * 64,
        "digest": "b" * 64,
        "receipts": list(receipts),
    }


def test_manifest_fills_in_the_generation_offset_when_absent():
    from smplcache.audit import manifest_receipts

    refused, commit = manifest_receipts(_manifest(200, UNCLOCKED))
    assert refused["offset"] == 200 and commit["offset"] == 200
    assert normalize_receipt(refused)["production"]["offset"] == 200


@pytest.mark.parametrize("offset", [0, 5, 199, 200])
def test_manifest_keeps_a_transaction_offset_at_or_below_the_generations(offset):
    from smplcache.audit import manifest_receipts

    # Under coalescing the refusing transaction is at or before the commit.
    stream = list(manifest_receipts(_manifest(200, {**UNCLOCKED, "offset": offset})))
    assert stream[0]["offset"] == offset
    selected = _outcome(stream, "lsn:0/%X" % offset)
    assert len(selected) == 2
    above = _outcome(stream, "lsn:0/%X" % (offset + 1))
    # Selected by its own offset: it drops out before its generation's commit.
    assert [json.loads(r)["production"]["kind"] for r in above] == (
        [] if offset == 200 else ["commit"]
    )


@pytest.mark.parametrize(
    "offset", [201, 900, 2**64 - 1, 2**64, -1, True, False, None, "5", 5.0, "0/5"]
)
def test_manifest_refuses_a_receipt_offset_it_cannot_hold(offset):
    from smplcache.audit import manifest_receipts

    with pytest.raises(AuditError, match="audit_manifest_offset_conflict"):
        list(manifest_receipts(_manifest(200, {**UNCLOCKED, "offset": offset})))


def test_manifest_offset_is_an_unsigned_64_bit_position():
    from smplcache.audit import manifest_receipts

    top = 2**64 - 1
    stream = list(manifest_receipts(_manifest(top, {**UNCLOCKED, "offset": top})))
    assert [normalize_receipt(r)["production"]["offset"] for r in stream] == [top] * 2
    for offset in (2**64, -1, True, False, "200", 200.0, None):
        with pytest.raises(AuditError, match="audit_manifest_invalid"):
            list(manifest_receipts(_manifest(offset, UNCLOCKED)))


# PR #61 review 4 (finding 6): only the refused-binding receipt form is
# placed by an offset. A runtime decision receipt whose decision kind is
# UNSUPPORTED (``{key, kind, reason, certificate}``, as ``apply_many`` writes
# it) carries its certificate's clock and is yielded unchanged.
_UNSUPPORTED_DECISION_CERT = {
    "shape": "s",
    "event_id": "1",
    "relation": "public.items",
    "decision_kind": "unsupported",
    "reason_code": "r",
    "required_evidence": [],
    "available_evidence": [],
    "repair_program": None,
    "boundary_clock": "0/14",
    "operation": "INSERT",
    "old_image_complete": True,
    "new_image_complete": True,
    "changed_cols_complete": True,
    "context_cache_key": None,
}


@pytest.mark.parametrize("fmt", ["jsonl", "csv"])
def test_manifest_yields_an_unsupported_decision_receipt_unchanged(fmt):
    import io

    from smplcache.audit import export_certificates, manifest_receipts
    from smplcache.audit import verify_certificates

    decision = {
        "key": "k",
        "kind": "unsupported",
        "reason": "r",
        "certificate": dict(_UNSUPPORTED_DECISION_CERT),
    }
    manifest = _manifest(20, decision, UNCLOCKED)
    decided, refused, commit = manifest_receipts(manifest)
    assert decided == decision
    # The refused-binding form is still placed by its generation's offset.
    assert refused == {**UNCLOCKED, "offset": 20} and commit["offset"] == 20
    out = io.StringIO()
    exported = export_certificates([decided, refused, commit], out, format=fmt)
    assert exported["records"] == 3
    verified = verify_certificates(io.StringIO(out.getvalue()), format=fmt)
    assert verified["head"] == exported["head"]
    # Selected on the LSN axis by the certificate's own boundary clock.
    out = io.StringIO()
    assert (
        export_certificates([decided], out, since="lsn:0/14", format=fmt)["records"]
        == 1
    )


@pytest.mark.parametrize(
    "receipt",
    [
        # Not the refused-binding form: never given or checked for an offset.
        {"key": "k", "kind": "unsupported", "reason": "r", "offset": 900},
        {**UNCLOCKED, "certificate": {}, "offset": 900},
        {**UNCLOCKED, "note": "x", "offset": 900},
        {"kind": "unsupported", "reason": "source_numeric_nonfinite"},
    ],
)
def test_manifest_places_only_the_refused_binding_form(receipt):
    from smplcache.audit import manifest_receipts

    yielded, _ = manifest_receipts(_manifest(200, receipt))
    assert yielded == receipt
    with pytest.raises(AuditError):
        normalize_receipt(yielded)


# 5 -- a refused binding's key is a possible binding key ----------------------


@pytest.mark.parametrize("length, admitted", [(1, True), (256, True), (257, False)])
def test_refused_binding_cache_key_is_bounded_like_a_binding_key(length, admitted):
    key = "k" * length
    forms = [
        {"key": key, **REFUSED},
        {"production": REFUSED, "cache_key": key},
        {"cache_key": key, "recorded_at": None, "production": REFUSED},
    ]
    for form in forms:
        if admitted:
            assert normalize_receipt(form)["cache_key"] == key
        else:
            with pytest.raises(AuditError, match="audit_cache_key_invalid"):
                normalize_receipt(form)
    for format in ("jsonl", "csv"):
        out = io.StringIO()
        if admitted:
            export_certificates(forms, out, format=format)
        else:
            with pytest.raises(AuditError, match="audit_cache_key_invalid"):
                export_certificates(forms[:1], out, format=format)
        forged = _forged([forms[2]], format)
        if admitted:
            assert verify_certificates(io.StringIO(forged), format=format)["valid"]
        else:
            with pytest.raises(AuditError, match="audit_cache_key_invalid"):
                verify_certificates(io.StringIO(forged), format=format)
