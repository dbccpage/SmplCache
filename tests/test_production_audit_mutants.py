# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Edges of the strict production receipt body and the postgres_c key profile.

Each refusal is checked by its own error code, so loosening one validation
rule cannot hide behind another rule that rejects the same input.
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
from smplcache.stateful_spec import exact_value_key

from tests.test_production_audit import produced  # noqa: F401


def _commit(produced):
    return next(r for _, r in produced if "payload_hash" in r)


def _decision(produced):
    return next(r for _, r in produced if "certificate" in r)


@pytest.mark.parametrize("offset", [True, False])
def test_boolean_offset_is_refused(offset):
    with pytest.raises(AuditError, match="audit_production_offset_invalid"):
        normalize_receipt({"reason": "aligned_snapshot", "offset": offset})


@pytest.mark.parametrize("flag", ["yes", 1, None])
def test_non_boolean_duplicate_flag_is_refused(produced, flag):
    with pytest.raises(AuditError, match="audit_production_receipt_invalid"):
        normalize_receipt({**_commit(produced), "duplicate": flag})


@pytest.mark.parametrize("generation", [0, -1])
def test_generation_below_one_is_refused(produced, generation):
    with pytest.raises(AuditError, match="audit_production_receipt_invalid"):
        normalize_receipt({**_commit(produced), "generation": generation})


def test_wrapped_production_kind_must_match_its_body():
    with pytest.raises(AuditError, match="audit_receipt_envelope_invalid"):
        normalize_receipt(
            {
                "production": {
                    "kind": "commit",
                    "reason": "aligned_snapshot",
                    "offset": 1,
                }
            }
        )
    assert normalize_receipt(
        {"production": {"kind": "bootstrap", "reason": "aligned_snapshot", "offset": 1}}
    )["production"] == {"kind": "bootstrap", "reason": "aligned_snapshot", "offset": 1}


def test_wrapped_production_receipt_admits_no_sibling_fields():
    body = {"kind": "bootstrap", "reason": "aligned_snapshot", "offset": 1}
    with pytest.raises(AuditError, match="audit_receipt_envelope_invalid"):
        normalize_receipt({"production": body, "certificate": {}})


def test_decision_key_must_agree_with_cache_key(produced):
    decision = _decision(produced)
    with pytest.raises(AuditError, match="audit_cache_key_invalid"):
        normalize_receipt({**decision, "cache_key": decision["key"] + "_other"})
    same = normalize_receipt({**decision, "cache_key": decision["key"]})
    assert same["cache_key"] == decision["key"]


def test_legacy_csv_header_without_production_column_still_verifies(produced):
    buffer = io.StringIO()
    summary = export_certificates(
        [r for _, r in produced if "certificate" in r], buffer, format="csv"
    )
    rows = list(csv.reader(io.StringIO(buffer.getvalue())))
    # A certificate-only export is written with the legacy header itself.
    assert rows[0] == list(CSV_COLUMNS[:-1]) and "production" not in rows[0]
    legacy = io.StringIO()
    csv.writer(legacy, lineterminator="\n").writerows(rows)
    legacy.seek(0)
    result = verify_certificates(legacy, format="csv", expected_head=summary["head"])
    assert result["records"] == summary["records"] > 0


class _Text(str):
    pass


def test_postgres_c_profile_refuses_str_subclasses():
    with pytest.raises(TypeError):
        exact_value_key(_Text("abc"), "postgres_c")
    assert exact_value_key("abc", "postgres_c") == ("text", "abc")
