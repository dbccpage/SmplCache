"""Receipt custody, independent digest vectors, transport and CLI end-to-end checks."""

from copy import deepcopy
from dataclasses import asdict, fields
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path
import subprocess
import sys

import fakeredis
import pytest
from hypothesis import given, settings, strategies as st

from smplcache import (
    Certificate,
    Decision,
    DecisionKind,
    InMemoryStoreAdapter,
    RedisStoreAdapter,
    StoreApplicationError,
)
from smplcache.audit import (
    AuditError,
    CERT_FIELDS,
    SCHEMA,
    export_certificates,
    verify_certificates,
    normalize_receipt,
    receipts_from_uri,
    receipt_file_path,
    strict_json,
)
from smplcache.cli import main


def receipt(
    event="e1", clock="0/10", recorded="2026-11-10T10:00:00+00:00", text="orders"
):
    cert = Certificate(
        text,
        event,
        "public.orders",
        DecisionKind.INVALIDATE,
        "test_reason",
        required_evidence=["id", "g"],
        available_evidence=["id"],
        boundary_clock=clock,
        operation="UPDATE",
        old_image_complete=False,
        new_image_complete=True,
        changed_cols_complete=True,
    )
    return {
        "cache_key": "key:" + text,
        "recorded_at": recorded,
        "certificate": asdict(cert),
    }


def encoded(receipts, format="jsonl", **kwargs):
    output = io.StringIO(newline="")
    summary = export_certificates(receipts, output, format=format, **kwargs)
    return output.getvalue(), summary


@pytest.mark.parametrize("format", ["jsonl", "csv"])
@settings(max_examples=1000, deadline=None)
@given(text=st.text(max_size=24), events=st.lists(st.integers(1, 100), max_size=8))
def test_audit_transport_roundtrip_property(format, text, events):
    records = [
        receipt(event=f"e-{i}-{event}", text="shape:" + text)
        for i, event in enumerate(events)
    ]
    data, summary = encoded(records, format)
    result = verify_certificates(
        io.StringIO(data), expected_head=summary["head"], expected_count=len(events)
    )
    assert result["valid"] and result["anchored"] and result["records"] == len(events)
    other, other_summary = encoded(records, "csv" if format == "jsonl" else "jsonl")
    assert other_summary == summary
    assert verify_certificates(io.StringIO(other))["head"] == summary["head"]


def test_independent_sha256_vector_and_all_certificate_fields():
    assert set(CERT_FIELDS) == {f.name for f in fields(Certificate)}
    data, summary = encoded([receipt()])
    blocks = [json.loads(line) for line in data.splitlines()]
    for block in blocks:
        expected = hashlib.sha256(
            (
                "smplcache-certs-v1\x00"
                + json.dumps(
                    {k: v for k, v in block.items() if k != "hash"},
                    sort_keys=True,
                    ensure_ascii=True,
                    separators=(",", ":"),
                    allow_nan=False,
                )
            ).encode("utf-8")
        ).hexdigest()
        assert block["hash"] == expected
    assert blocks[1]["previous"] == blocks[0]["hash"]
    assert blocks[2]["previous"] == blocks[1]["hash"]
    assert summary["head"] == blocks[2]["hash"]
    assert blocks[1]["receipt"]["certificate"]["new_image_complete"] is True


@pytest.mark.parametrize(
    "damage",
    [
        "body",
        "header",
        "hash",
        "previous",
        "sequence",
        "reorder",
        "delete_middle",
        "truncate",
        "append",
        "footer_count",
        "duplicate_json_field",
    ],
)
def test_audit_detects_tampering_and_incomplete_exports(damage):
    data, _ = encoded([receipt("e1"), receipt("e2"), receipt("e3")])
    blocks = [json.loads(line) for line in data.splitlines()]
    if damage == "body":
        blocks[1]["receipt"]["certificate"]["reason_code"] = "different"
    elif damage == "header":
        blocks[0]["selection"]["since"] = "0/10"
    elif damage == "hash":
        blocks[1]["hash"] = "0" * 64
    elif damage == "previous":
        blocks[2]["previous"] = blocks[0]["hash"]
    elif damage == "sequence":
        blocks[2]["index"] = 1
    elif damage == "reorder":
        blocks[1], blocks[2] = blocks[2], blocks[1]
    elif damage == "delete_middle":
        blocks.pop(2)
    elif damage == "truncate":
        blocks.pop()
    elif damage == "append":
        blocks.append(blocks[1])
    elif damage == "footer_count":
        blocks[-1]["count"] = 2
    changed = "\n".join(json.dumps(b) for b in blocks) + "\n"
    if damage == "duplicate_json_field":
        changed = changed.replace(
            '"type": "header"', '"type": "header", "type": "header"', 1
        )
    with pytest.raises(AuditError):
        verify_certificates(io.StringIO(changed))


def test_recomputed_chain_needs_external_anchor_and_count():
    original, anchor = encoded([receipt("e1"), receipt("e2")])
    replacement, _ = encoded([receipt("e1")])
    result = verify_certificates(io.StringIO(replacement))
    assert result["valid"] and result["anchored"] is False
    assert result["scope"] == "export_consistency_only"
    with pytest.raises(AuditError, match="anchor_mismatch"):
        verify_certificates(io.StringIO(replacement), expected_head=anchor["head"])
    with pytest.raises(AuditError, match="count_mismatch"):
        verify_certificates(io.StringIO(replacement), expected_count=2)


@pytest.mark.parametrize(
    "damage",
    ["previous", "index", "bool_index", "footer", "schema", "extra", "selection"],
)
def test_rehashed_blocks_still_need_structure_and_selection(damage):
    data, _ = encoded([receipt("e1"), receipt("e2")])
    blocks = [json.loads(line) for line in data.splitlines()]
    if damage == "previous":
        blocks[1]["previous"] = "0" * 64
    elif damage == "index":
        blocks[1]["index"] = 2
    elif damage == "bool_index":
        blocks[1]["index"] = True
    elif damage == "footer":
        blocks[-1]["count"] = 1
    elif damage == "schema":
        blocks[0]["schema"] = "future-unverified"
    elif damage == "extra":
        blocks[1]["ignored_extra"] = "must not ignore"
    else:
        blocks[0]["selection"]["since"] = "0/20"
    previous = None
    for block in blocks:
        if previous is not None and not (damage == "previous" and block is blocks[1]):
            block["previous"] = previous
        block["hash"] = hashlib.sha256(
            (
                SCHEMA
                + "\x00"
                + json.dumps(
                    {k: v for k, v in block.items() if k != "hash"},
                    sort_keys=True,
                    ensure_ascii=True,
                    separators=(",", ":"),
                    allow_nan=False,
                )
            ).encode()
        ).hexdigest()
        previous = block["hash"]
    with pytest.raises(AuditError):
        verify_certificates(io.StringIO("\n".join(json.dumps(b) for b in blocks)))


@pytest.mark.parametrize(
    "since,expected",
    [
        ("0/20", 2),
        ("lsn:0/20", 2),
        ("0/31", 0),
        ("2026-11-10T10:01:00Z", 2),
        ("2026-11-10T05:01:00-05:00", 2),
    ],
)
def test_audit_since_is_inclusive_and_exact(since, expected):
    records = [
        receipt(f"e{i}", clock=f"0/{clock}", recorded=f"2026-11-10T10:0{i}:00Z")
        for i, clock in enumerate(["10", "20", "30"])
    ]
    data, summary = encoded(records, since=since)
    assert summary["records"] == expected
    assert verify_certificates(io.StringIO(data))["records"] == expected


@pytest.mark.parametrize(
    "since",
    [
        "now",
        "2026-11-10",
        "2026-11-10T10:00:00",
        "seq:10",
        "0/100000000",
        "2026-11-10T10:00:00.1234567Z",
    ],
)
def test_audit_refuses_ambiguous_selection(since):
    with pytest.raises(AuditError):
        encoded([receipt()], since=since)


def test_legacy_receipts_do_not_gain_invented_evidence_or_time():
    legacy = {
        "shape": "s",
        "event_id": "e",
        "relation": "r",
        "decision": "preserve",
        "reason": "unrelated_relation",
    }
    normalized = normalize_receipt(legacy)
    assert normalized["recorded_at"] is None and normalized["cache_key"] is None
    assert normalized["certificate"]["old_image_complete"] is None
    data, _ = encoded([legacy])
    assert verify_certificates(io.StringIO(data))["records"] == 1
    for since in ["0/10", "2026-11-10T10:00:00Z"]:
        with pytest.raises(AuditError, match="unavailable"):
            encoded([legacy], since=since)


@pytest.mark.parametrize(
    "damage",
    ["unknown", "alias", "flag", "evidence", "timestamp", "decision", "missing"],
)
def test_receipt_validation_never_silently_discards_unknown_fields(damage):
    raw = receipt()
    cert = raw["certificate"]
    if damage == "unknown":
        cert["secret_extra"] = "x"
    elif damage == "alias":
        cert["decision"] = "preserve"
    elif damage == "flag":
        cert["old_image_complete"] = "false"
    elif damage == "evidence":
        cert["required_evidence"] = "id"
    elif damage == "timestamp":
        raw["recorded_at"] = "today"
    elif damage == "decision":
        cert["decision_kind"] = "maybe"
    else:
        cert.pop("shape")
    with pytest.raises(AuditError):
        normalize_receipt(raw)


@pytest.mark.parametrize("redis", [False, True])
def test_published_receipt_time_and_key_survive_duplicate_replay(monkeypatch, redis):
    monkeypatch.setattr(
        "smplcache.store_adapter._receipt_time", lambda: "2026-11-10T10:00:00Z"
    )
    store = (
        RedisStoreAdapter(fakeredis.FakeRedis()) if redis else InMemoryStoreAdapter()
    )
    cert = Certificate(
        "s", "evt:1", "orders", DecisionKind.REPAIR, "delta", boundary_clock="0/10"
    )
    decision = Decision.repair("delta", cert)
    store.apply_certified_decision(
        "key:1", decision, repaired_value={(): Decimal("1.25")}
    )
    first = list(store.iter_receipts())
    assert (
        first[0]["cache_key"] == "key:1"
        and first[0]["recorded_at"] == "2026-11-10T10:00:00Z"
    )
    monkeypatch.setattr(
        "smplcache.store_adapter._receipt_time", lambda: "2026-11-10T11:00:00Z"
    )
    store.apply_certified_decision(
        "key:1", decision, repaired_value={(): Decimal("99.25")}
    )
    assert list(store.iter_receipts()) == first
    assert store.get("key:1") == {(): Decimal("1.25")}
    first[0]["certificate"]["reason_code"] = "caller mutation"
    assert list(store.iter_receipts())[0]["certificate"]["reason_code"] == "delta"
    data, _ = encoded(store.iter_receipts())
    assert verify_certificates(io.StringIO(data))["records"] == 1


@pytest.mark.parametrize("redis", [False, True])
def test_audit_metadata_failure_rolls_back_publication(monkeypatch, redis):
    store = (
        RedisStoreAdapter(fakeredis.FakeRedis()) if redis else InMemoryStoreAdapter()
    )
    store.set("key", {(): 1})

    def fail():
        raise RuntimeError("injected clock failure")

    monkeypatch.setattr("smplcache.store_adapter._receipt_time", fail)
    decision = Decision.invalidate(
        "changed", Certificate("s", "e", "orders", DecisionKind.INVALIDATE, "changed")
    )
    with pytest.raises(StoreApplicationError):
        store.apply_certified_decision("key", decision)
    assert store.get("key") == {(): 1}
    assert list(store.iter_receipts()) == []
    if not redis:
        assert store.get_certificates() == []


def test_audit_receipt_rollback_after_metadata_append():
    class FailingIndex(dict):
        def __setitem__(self, key, value):
            raise RuntimeError("injected receipt-index failure")

    store = InMemoryStoreAdapter()
    store.set("key", {(): 1})
    store._receipt_index = FailingIndex()
    decision = Decision.invalidate(
        "changed", Certificate("s", "e", "orders", DecisionKind.INVALIDATE, "changed")
    )
    with pytest.raises(StoreApplicationError):
        store.apply_certified_decision("key", decision)
    assert store.get("key") == {(): 1}
    assert store.get_certificates() == [] and list(store.iter_receipts()) == []


def test_redis_legacy_receipt_key_validation_and_scan_duplicates(monkeypatch):
    client = fakeredis.FakeRedis()
    store = RedisStoreAdapter(client)
    raw = asdict(Certificate("s", "evt:1", "orders", DecisionKind.PRESERVE, "stable"))
    key = "smpl:cert:key:part:evt:1"
    client.set(key, json.dumps(raw))
    monkeypatch.setattr(
        client, "scan_iter", lambda **kwargs: iter([key.encode(), key.encode()])
    )
    records = list(store.iter_receipts())
    assert len(records) == 1 and records[0]["cache_key"] == "key:part"
    assert records[0]["recorded_at"] is None
    raw["cache_key"] = "different"
    client.set(key, json.dumps(raw))
    with pytest.raises(AuditError, match="key_mismatch"):
        list(store.iter_receipts())
    client.delete(key)
    with pytest.raises(AuditError, match="disappeared"):
        list(store.iter_receipts())


@pytest.mark.parametrize("format", ["jsonl", "csv"])
def test_certificate_export_verify_cli_end_to_end(tmp_path, format):
    source = tmp_path / "raw.jsonl"
    source.write_text(
        json.dumps(receipt(text='=SUM(1,2)\nα,"quoted"')) + "\n", encoding="utf-8"
    )
    target = tmp_path / ("export." + format)
    run = subprocess.run(
        [
            sys.executable,
            "-m",
            "smplcache",
            "certs",
            "export",
            "--store",
            source.as_uri(),
            "--since",
            "0/10",
            "--format",
            format,
            "--output",
            str(target),
        ],
        capture_output=True,
        text=True,
    )
    assert run.returncode == 0, run.stderr
    summary = json.loads(run.stderr)
    checked = subprocess.run(
        [
            sys.executable,
            "-m",
            "smplcache",
            "certs",
            "verify",
            str(target),
            "--expected-head",
            summary["head"],
            "--expected-count",
            "1",
        ],
        capture_output=True,
        text=True,
    )
    assert checked.returncode == 0, checked.stderr
    assert json.loads(checked.stdout)["anchored"] is True
    bad = target.read_text(encoding="utf-8").replace("test_reason", "bad_reason")
    target.write_text(bad, encoding="utf-8")
    assert main(["certs", "verify", str(target)]) == 2


def test_cli_failure_preserves_existing_output_and_refuses_source_overwrite(
    tmp_path, capsys
):
    source = tmp_path / "raw.jsonl"
    source.write_text(json.dumps(receipt(recorded=None)) + "\n", encoding="utf-8")
    target = tmp_path / "saved.jsonl"
    target.write_text("historical export", encoding="utf-8")
    assert (
        main(
            [
                "certs",
                "export",
                "--store",
                source.as_uri(),
                "--since",
                "2026-11-10T00:00:00Z",
                "--output",
                str(target),
            ]
        )
        == 2
    )
    assert target.read_text() == "historical export"
    assert not list(tmp_path.glob(".smplcache-certs-*"))
    before = source.read_bytes()
    assert (
        main(["certs", "export", "--store", source.as_uri(), "--output", str(source)])
        == 2
    )
    assert source.read_bytes() == before


def test_redis_uri_failures_do_not_echo_credentials(monkeypatch, capsys):
    import redis

    def fail(*args, **kwargs):
        raise RuntimeError("redis://user:secret@host/0")

    monkeypatch.setattr(redis, "from_url", fail)
    assert main(["certs", "export", "--store", "redis://user:secret@host/0"]) == 2
    output = capsys.readouterr()
    assert "secret" not in output.out + output.err
    assert "audit_source_unavailable" in output.err
    # Nothing is written until every receipt was read, so there is no partial
    # export at all (previously a header without a footer).
    assert output.out == ""
    with pytest.raises(AuditError, match="audit_empty_export"):
        verify_certificates(io.StringIO(output.out))


@pytest.mark.parametrize(
    "uri",
    [
        "file://server/share/receipts",
        "file:////server/share/receipts",
        "file:///tmp/a?key=secret",
    ],
)
def test_file_uri_rejects_remote_and_ambiguous_sources(uri):
    with pytest.raises(AuditError):
        receipt_file_path(uri)


def test_json_duplicate_nonfinite_and_csv_schema_refusals():
    for raw in [
        '{"a":1,"a":2}',
        '{"a":NaN}',
        '{"a":Infinity}',
        '{"a":1e9999}',
        '{"a":1.0}',
    ]:
        with pytest.raises(AuditError):
            strict_json(raw)
    for raw in ["", "type,hash\nheader,abc\n"]:
        with pytest.raises(AuditError):
            verify_certificates(io.StringIO(raw))
