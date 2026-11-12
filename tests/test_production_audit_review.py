# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Review fixes for production receipts in the audit chain.

- A production CSV row cannot carry certificate cells (they were dropped
  unhashed, so a forged decision rode along a valid chain).
- A refused binding's ``unsupported`` receipt exports and verifies, strictly.
- A replayed publish (``duplicate``) is told apart from a commit and hashed.
- A production offset is an unsigned 64-bit position.
- The CLI binds configured SQL under the PostgreSQL "C" text profile.
"""

import csv
import io

import pytest

from smplcache.audit import (
    CSV_COLUMNS,
    AuditError,
    export_certificates,
    normalize_receipt,
    verify_certificates,
)
from smplcache.production import ProductionError
from smplcache import production_cli
from smplcache.production_runtime import Binding, RuntimeCatalog
from smplcache import ReadContext, parse_sql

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


def _export(receipts, format="jsonl", **kwargs):
    out = io.StringIO()
    summary = export_certificates(receipts, out, format=format, **kwargs)
    return out.getvalue(), summary


def _verify(text, head, format="auto"):
    return verify_certificates(io.StringIO(text), format=format, expected_head=head)


@pytest.mark.parametrize(
    "cells",
    [
        {"decision_kind": '"repair"', "reason_code": '"forged"'},
        {"decision_kind": '"repair"'},
        {"context_cache_key": '"x"'},
        {"old_image_complete": "true"},
    ],
)
def test_production_csv_row_with_certificate_cells_is_refused(cells):
    text, summary = _export([COMMIT], "csv")
    assert _verify(text, summary["head"])["valid"]
    rows = list(csv.DictReader(io.StringIO(text)))
    assert rows[1]["production"] and not rows[1]["decision_kind"]
    rows[1].update(cells)
    forged = io.StringIO()
    writer = csv.DictWriter(forged, fieldnames=CSV_COLUMNS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    with pytest.raises(AuditError, match="audit_csv_row_ambiguous"):
        _verify(forged.getvalue(), summary["head"])


@pytest.mark.parametrize("format", ["jsonl", "csv"])
def test_unsupported_binding_receipt_exports_and_verifies(format):
    normalized = normalize_receipt(UNSUPPORTED)
    assert normalized == {
        "cache_key": "tenant-1",
        "recorded_at": None,
        "production": {
            "kind": "unsupported",
            "reason": "source_numeric_nonfinite",
            "relation": "public.items",
            "column": "amount",
        },
    }
    assert normalize_receipt(normalized) == normalized
    text, summary = _export([COMMIT, UNSUPPORTED], format)
    assert summary["records"] == 2
    assert _verify(text, summary["head"])["records"] == 2
    tampered = text.replace("amount", "tenant", 1)
    assert tampered != text
    with pytest.raises(AuditError):
        _verify(tampered, summary["head"])


@pytest.mark.parametrize(
    "change, error",
    [
        ({"reason": "anything_else"}, "audit_production_reason_unknown"),
        ({"reason": ["source_numeric_nonfinite"]}, "audit_production_reason_unknown"),
        ({"reason": None}, "audit_production_reason_unknown"),
        ({"kind": "invalidate"}, "audit_receipt_envelope_invalid"),
        ({"kind": None}, "audit_receipt_envelope_invalid"),
        ({"key": ""}, "audit_cache_key_invalid"),
        ({"key": 7}, "audit_cache_key_invalid"),
        ({"cache_key": "other"}, "audit_cache_key_invalid"),
        ({"relation": "public.items; DROP"}, "audit_production_receipt_invalid"),
        ({"relation": "a.b.c"}, "audit_production_receipt_invalid"),
        ({"relation": "Public.Items"}, "audit_production_receipt_invalid"),
        ({"relation": ""}, "audit_production_receipt_invalid"),
        ({"relation": 1}, "audit_production_receipt_invalid"),
        ({"relation": "public.items\n"}, "audit_production_receipt_invalid"),
        ({"relation": "a" * 128}, "audit_production_receipt_invalid"),
        ({"column": "amount "}, "audit_production_receipt_invalid"),
        ({"column": "1amount"}, "audit_production_receipt_invalid"),
        ({"column": None}, "audit_production_receipt_invalid"),
        ({"column": "a" * 128}, "audit_production_receipt_invalid"),
        ({"recorded_at": "yesterday"}, "audit_timestamp_requires_iso8601_timezone"),
    ],
)
def test_unsupported_binding_receipt_is_strict(change, error):
    with pytest.raises(AuditError, match=error):
        normalize_receipt({**UNSUPPORTED, **change})


@pytest.mark.parametrize("drop", ["key", "kind", "reason", "relation", "column"])
def test_unsupported_binding_receipt_needs_exactly_its_fields(drop):
    receipt = {k: v for k, v in UNSUPPORTED.items() if k != drop}
    with pytest.raises(AuditError):
        normalize_receipt(receipt)
    # ``offset`` (the refusing generation's) is the one optional field.
    with pytest.raises(AuditError):
        normalize_receipt({**receipt, "offset": 1})
    with pytest.raises(AuditError):
        normalize_receipt({**UNSUPPORTED, "generation": 1})
    with pytest.raises(AuditError):
        normalize_receipt({**UNSUPPORTED, "certificate": {}})


def test_unsupported_binding_receipt_has_no_lsn_to_select_on():
    assert _export([UNSUPPORTED])[1]["records"] == 1
    with pytest.raises(AuditError, match="audit_lsn_unavailable"):
        _export([UNSUPPORTED], since="lsn:0/1")
    stamped = {**UNSUPPORTED, "recorded_at": "2026-11-12T00:00:00Z"}
    assert _export([stamped], since="2026-11-11T00:00:00Z")[1]["records"] == 1


def test_duplicate_publish_is_kept_and_hashed():
    replay = {"duplicate": True, **COMMIT}
    assert normalize_receipt(replay)["production"]["duplicate"] is True
    assert (
        "duplicate"
        not in normalize_receipt({"duplicate": False, **COMMIT})["production"]
    )
    assert normalize_receipt({"duplicate": False, **COMMIT}) == normalize_receipt(
        COMMIT
    )
    for format in ("jsonl", "csv"):
        text, summary = _export([COMMIT, replay], format)
        assert summary["head"] != _export([COMMIT, COMMIT], format)[1]["head"]
        assert _verify(text, summary["head"])["records"] == 2
    text, summary = _export([replay])
    # Stripping the flag (to pass a replay off as a commit) breaks the chain,
    # and a stored ``false`` is not the canonical spelling.
    with pytest.raises(AuditError, match="audit_hash_mismatch"):
        _verify(text.replace(',"duplicate":true', ""), summary["head"])
    stored = normalize_receipt(COMMIT)
    stored["production"]["duplicate"] = False
    assert normalize_receipt(stored) == normalize_receipt(COMMIT) != stored


def test_production_offset_is_an_unsigned_64_bit_position():
    top = 2**64 - 1
    assert normalize_receipt({**COMMIT, "offset": top})["production"]["offset"] == top
    assert _export([{**COMMIT, "offset": top}], since="lsn:0/1")[1]["records"] == 1
    for offset in (2**64, 2**70):
        with pytest.raises(AuditError, match="audit_production_offset_invalid"):
            normalize_receipt({**COMMIT, "offset": offset})
        with pytest.raises(AuditError, match="audit_production_offset_invalid"):
            normalize_receipt({"reason": "aligned_snapshot", "offset": offset})


WORDS = {
    "public.words": {
        "columns": [["id", "int4"], ["txt", "text"]],
        "primary_key": ["id"],
    }
}
DISTINCT_SQL = "SELECT COUNT(DISTINCT txt) FROM public.words"


def _cli_catalog(monkeypatch, sql, stopped="stopped_before_source"):
    """The catalog ``production_cli.prepare`` builds, stopped before any I/O."""
    seen = {}

    class Source:
        """Serves the declared catalog, then stops before any real I/O."""

        def __init__(self, dsn, slot, relations, **kwargs):
            assert set(relations) == set(WORDS)

        def metadata(self):
            return WORDS

        def inspect(self):
            raise ProductionError("stopped_before_source")

    class Catalog(RuntimeCatalog):
        def __init__(self, bindings):
            super().__init__(bindings)
            seen["catalog"] = self  # the last one built is the bound catalog

    monkeypatch.setattr(production_cli, "PostgresSource", Source)
    monkeypatch.setattr(production_cli, "RuntimeCatalog", Catalog)
    monkeypatch.setenv("SMPL_REVIEW_DSN", "unused")
    config = {
        "namespace": "n",
        "source_id": "pg",
        "slot": "s",
        "policy_version": "v1",
        "postgres_dsn_env": "SMPL_REVIEW_DSN",
        "redis_url_env": "SMPL_REVIEW_REDIS",
        "redis_cluster": False,
        "bindings": [{"key": "words", "sql": sql, "context": {}}],
        "limits": {},
    }
    with pytest.raises(ProductionError, match=stopped):
        production_cli.prepare(config)
    return seen.get("catalog")


def test_cli_binds_text_under_the_postgres_c_profile(monkeypatch):
    catalog = _cli_catalog(monkeypatch, DISTINCT_SQL)
    (binding,) = catalog.bindings
    assert binding.shape.distinct_text_profile == "postgres_c"
    catalog.validate_schema(WORDS)  # the preflight admits the text column
    runtime = binding.build(
        {"public.words": [{"id": i, "txt": t} for i, t in enumerate(TEXTS)]}
    )
    assert runtime.values == {(): len(set(TEXTS))}
    # Without the profile the same binding is refused by the preflight.
    bare = parse_sql(DISTINCT_SQL, dialect="postgres")
    unprofiled = RuntimeCatalog(
        [Binding("words", bare.shape, ReadContext({}, source_id="pg"))]
    )
    with pytest.raises(ProductionError, match="query_source_type_or_column_mismatch"):
        unprofiled.validate_schema(WORDS)


TEXTS = ["café", "cafe", "abc", "abc ", "abc  ", "", "abc"]
CLI_CONTEXT = ReadContext({}, source_id="pg", policy_version="v1")


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT COUNT(*) FROM public.words WHERE id > 3",
        "SELECT COUNT(DISTINCT id) FROM public.words",
        "SELECT txt, COUNT(*) FROM public.words GROUP BY txt",
        "SELECT COUNT(*) FROM public.words WHERE txt = 'abc'",
    ],
)
def test_cli_keeps_the_plain_shape_and_identity_of_bindings_that_need_no_profile(
    monkeypatch, sql
):
    # The catalog fingerprint is part of the namespace identity: a binding the
    # worker already served must not change shape, or every existing namespace
    # (and any process that binds the same SQL itself) is refused with
    # identity_mismatch_requires_new_namespace.
    catalog = _cli_catalog(monkeypatch, sql)
    bare = parse_sql(sql, dialect="postgres")
    plain = RuntimeCatalog([Binding("words", bare.shape, CLI_CONTEXT)])
    assert catalog.fingerprint == plain.fingerprint
    assert catalog.bindings[0].shape.distinct_text_profile is None
    catalog.validate_schema(WORDS)


def test_cli_profiles_exactly_the_bindings_that_key_text(monkeypatch):
    profiled = _cli_catalog(monkeypatch, DISTINCT_SQL)
    bare = parse_sql(DISTINCT_SQL, dialect="postgres")
    plain = RuntimeCatalog([Binding("words", bare.shape, CLI_CONTEXT)])
    assert profiled.fingerprint != plain.fingerprint
    # A filtered text key never reaches the sample build; it is still profiled.
    filtered = _cli_catalog(monkeypatch, DISTINCT_SQL + " WHERE id > 3")
    assert filtered.bindings[0].shape.distinct_text_profile == "postgres_c"
    filtered.validate_schema(WORDS)


def test_cli_profile_leaves_like_refused(monkeypatch):
    # "C" verifies ordering and equality only; LIKE stays outside the profile.
    sql = "SELECT COUNT(*) FROM public.words WHERE txt LIKE 'a%'"
    assert _cli_catalog(monkeypatch, sql, "configured_sql_not_admitted") is None
