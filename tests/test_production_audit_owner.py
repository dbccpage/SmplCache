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

        def authority(self, namespace, persistent):
            events.append("authority")
            return Authority()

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


def test_prepare_refuses_when_no_profile_candidate_passes_the_preflight(
    monkeypatch,
):
    config, events = _fake_cli(monkeypatch, BOOL_GROUP)
    with pytest.raises(ProductionError) as refusal:
        production_cli.prepare(config)
    # The plain shape's own preflight reason, before any identity is built.
    assert str(refusal.value) == "query_source_type_or_column_mismatch"
    assert events == []


def test_check_refuses_an_invalid_catalog_and_prints_no_identity(monkeypatch, capsys):
    _fake_cli(monkeypatch, BOOL_GROUP)
    assert production_cli.main(["check", "--config", "unused.json"]) == 1
    printed = json.loads(capsys.readouterr().out)
    assert printed == {
        "status": "origin_required",
        "reason": "query_source_type_or_column_mismatch",
    }


def test_check_still_reports_a_valid_catalog(monkeypatch, capsys):
    _fake_cli(monkeypatch, "SELECT COUNT(*) FROM public.items WHERE flag = true")
    assert production_cli.main(["check", "--config", "unused.json"]) == 0
    printed = json.loads(capsys.readouterr().out)
    assert printed["identity"]["schema"] == "schema-digest"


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
