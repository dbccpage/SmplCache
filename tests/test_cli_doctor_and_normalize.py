# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
# SPDX-License-Identifier: LicenseRef-Anomalon-Proprietary

from __future__ import annotations

import io
import json
from pathlib import Path
from contextlib import redirect_stdout

from smplcache.cli import (
    analyze_workload,
    calculate_topomap,
    compare_workloads,
    main,
    run_doctor,
    run_normalize,
)


def test_calculate_topomap_reports_isolated_singletons_and_preserves_beta1() -> None:
    shapes = ["s_a", "s_b", "s_c", "s_isolated_1", "s_isolated_2"]
    correlations = [
        ("s_a <-> s_b", 4),
        ("s_b <-> s_c", 3),
        ("s_c <-> s_a", 2),
    ]
    topo = calculate_topomap(shapes, correlations)
    assert topo["total_nodes"] == 5
    assert topo["active_nodes"] == 3
    assert topo["isolated_nodes"] == 2
    assert topo["isolated_shapes"] == ["s_isolated_1", "s_isolated_2"]
    assert topo["components"] == 1
    assert topo["total_components"] == 3
    assert topo["beta_1"] == 1


def test_analyze_workload_tracks_repair_vs_invalidate_coinvalidations(
    tmp_path: Path,
) -> None:
    workload = {
        "schema": {
            "orders": {
                "columns": {
                    "id": {"type": "INTEGER"},
                    "region": {"type": "VARCHAR"},
                    "amount": {"type": "NUMERIC"},
                    "notes": {"type": "TEXT"},
                }
            }
        },
        "shapes": [
            {
                "name": "sum_by_region",
                "relation": "orders",
                "query": "SELECT region, SUM(amount) FROM orders GROUP BY region",
            },
            {
                "name": "count_by_region",
                "relation": "orders",
                "query": "SELECT region, COUNT(amount) FROM orders GROUP BY region",
            },
            {
                "name": "raw_orders_projection",
                "relation": "orders",
                "predicate_cols": ["region"],
                "projection_cols": ["id", "region", "amount"],
            },
            {
                "name": "isolated_notes_shape",
                "relation": "orders",
                "predicate_cols": ["notes"],
                "projection_cols": ["id", "notes"],
            },
        ],
        "events": [
            {
                "relation": "orders",
                "operation": "UPDATE",
                "changed_cols": ["amount"],
                "old": {"id": 1, "region": "us", "amount": 10},
                "new": {"id": 1, "region": "us", "amount": 25},
            },
            {
                "relation": "orders",
                "operation": "UPDATE",
                "changed_cols": ["region"],
                "old": {"id": 2, "region": "us"},
                "new": {"id": 2, "region": "eu"},
            },
        ],
    }
    w_file = tmp_path / "workload.json"
    w_file.write_text(json.dumps(workload), encoding="utf-8")

    buf_md = io.StringIO()
    with redirect_stdout(buf_md):
        analyze_workload(str(w_file), format_md="markdown", topomap=True)
    md_out = buf_md.getvalue()

    assert "Both Repair" in md_out
    assert "Both Invalidate" in md_out
    assert "Isolated Singleton Shapes" in md_out
    assert "isolated_notes_shape" in md_out


def test_run_doctor_sqlglot_ast_and_fd_redundant_groups(tmp_path: Path) -> None:
    workload = {
        "schema": {
            "orders": {
                "columns": {
                    "order_id": {"type": "INTEGER"},
                    "customer_id": {"type": "INTEGER"},
                    "customer_tier": {"type": "VARCHAR"},
                    "email": {"type": "VARCHAR"},
                    "amount": {"type": "NUMERIC"},
                },
                "functional_dependencies": [
                    {
                        "determinant": ["customer_id"],
                        "dependent": ["customer_tier"],
                    }
                ],
            }
        },
        "shapes": [
            {
                "name": "s_ast_issues",
                "relation": "orders",
                "query": (
                    "SELECT customer_id, customer_tier, SUM(amount) "
                    "FROM orders "
                    "WHERE LOWER(email) = 'alice@example.com' "
                    "AND amount + 10 > 100 "
                    "AND email LIKE '%@example.com' "
                    "AND customer_id = '42' "
                    "GROUP BY customer_id, customer_tier"
                ),
            }
        ],
    }
    w_file = tmp_path / "doctor_workload.json"
    w_file.write_text(json.dumps(workload), encoding="utf-8")

    buf = io.StringIO()
    with redirect_stdout(buf):
        findings = run_doctor(str(w_file), format_md=True)
    out = buf.getvalue()

    reasons = {ns["reason"] for ns in findings["non_sargable"]}
    assert "function_on_column" in reasons
    assert "arithmetic_on_column" in reasons
    assert "leading_wildcard_like" in reasons

    assert len(findings["implicit_conversions"]) >= 1
    assert any(
        ic["col"] == "orders.customer_id" for ic in findings["implicit_conversions"]
    )

    assert len(findings["fd_redundant_groups"]) == 1
    fg = findings["fd_redundant_groups"][0]
    assert fg["redundant_cols"] == ["customer_tier"]
    assert fg["reduced_group_cols"] == ["customer_id"]
    assert "FD-Redundant GROUP BY Columns" in out


def test_compare_workloads_dynamic_obstruction_and_normal_forms(
    tmp_path: Path,
) -> None:
    workload_a = {
        "schema": {
            "shipments": {
                "columns": {
                    "shipment_id": {"type": "INTEGER"},
                    "carrier_id": {"type": "INTEGER"},
                    "carrier_status": {"type": "VARCHAR"},
                    "cost": {"type": "NUMERIC"},
                },
                "functional_dependencies": [
                    {
                        "determinant": ["shipment_id"],
                        "dependent": ["carrier_id", "cost"],
                    },
                    {
                        "determinant": ["carrier_id"],
                        "dependent": ["carrier_status"],
                    },
                ],
            }
        },
        "shapes": [
            {
                "name": "s1",
                "relation": "shipments",
                "predicate_cols": ["carrier_status"],
                "aggregate_cols": ["cost"],
            },
            {
                "name": "s2",
                "relation": "shipments",
                "predicate_cols": ["carrier_status"],
                "projection_cols": ["shipment_id"],
            },
            {
                "name": "s3",
                "relation": "shipments",
                "predicate_cols": ["carrier_status"],
                "projection_cols": ["carrier_id"],
            },
        ],
        "events": [
            {
                "relation": "shipments",
                "changed_cols": ["carrier_status"],
                "old": {"shipment_id": 1, "carrier_status": "A"},
                "new": {"shipment_id": 1, "carrier_status": "B"},
            }
        ],
    }
    workload_b = {
        "schema": workload_a["schema"],
        "shapes": [
            {
                "name": "s1",
                "relation": "shipments",
                "predicate_cols": ["dispatch_state"],
                "aggregate_cols": ["cost"],
            },
            {
                "name": "s2",
                "relation": "shipments",
                "predicate_cols": ["customs_state"],
                "projection_cols": ["shipment_id"],
            },
            {
                "name": "s3",
                "relation": "shipments",
                "predicate_cols": ["delivery_state"],
                "projection_cols": ["carrier_id"],
            },
        ],
        "events": [
            {
                "relation": "shipments",
                "changed_cols": ["dispatch_state"],
                "old": {"shipment_id": 1, "dispatch_state": "A"},
                "new": {"shipment_id": 1, "dispatch_state": "B"},
            }
        ],
    }
    file_a = tmp_path / "wa.json"
    file_b = tmp_path / "wb.json"
    file_a.write_text(json.dumps(workload_a), encoding="utf-8")
    file_b.write_text(json.dumps(workload_b), encoding="utf-8")

    buf = io.StringIO()
    with redirect_stdout(buf):
        res = compare_workloads(str(file_a), str(file_b), format_md=True)
    out = buf.getvalue()

    assert res["primary_obstruction"] == "shipments.carrier_status"
    assert set(res["lifted_columns"]) == {
        "customs_state",
        "delivery_state",
        "dispatch_state",
    }
    assert len(res["normal_form_summaries"]) == 1
    assert res["normal_form_summaries"][0]["highest_normal_form"] == "2NF"
    assert res["normal_form_summaries"][0]["chase_3nf_lossless"] is True
    assert "shipments.carrier_status" in out
    assert "Normal-Form Decomposition & Tableau Chase Verification" in out


def test_cli_normalize_command_postgres_and_mssql(tmp_path: Path) -> None:
    schema_payload = {
        "name": "orders_denorm",
        "attributes": [
            "order_id",
            "customer_id",
            "customer_email",
            "region_id",
            "region_name",
            "amount",
        ],
        "functional_dependencies": [
            {
                "determinant": ["order_id"],
                "dependent": ["customer_id", "amount"],
            },
            {
                "determinant": ["customer_id"],
                "dependent": ["customer_email", "region_id"],
            },
            {
                "determinant": ["region_id"],
                "dependent": ["region_name"],
            },
        ],
        "column_types": {
            "order_id": "INTEGER",
            "customer_id": "INTEGER",
            "customer_email": "VARCHAR(255)",
            "region_id": "INTEGER",
            "region_name": "VARCHAR(100)",
            "amount": "NUMERIC(12,2)",
        },
    }
    schema_file = tmp_path / "orders_denorm.json"
    schema_file.write_text(json.dumps(schema_payload), encoding="utf-8")

    buf_json = io.StringIO()
    with redirect_stdout(buf_json):
        main(
            [
                "normalize",
                str(schema_file),
                "--dialect",
                "postgres",
                "--format",
                "json",
            ]
        )
    parsed = json.loads(buf_json.getvalue())
    assert parsed["dialect"] == "postgres"
    assert len(parsed["relations"]) == 1
    rel_rep = parsed["relations"][0]
    assert rel_rep["highest_normal_form"] == "2NF"
    assert rel_rep["synthesis_3nf"]["is_lossless"] is True
    assert rel_rep["decomposition_bcnf"]["is_lossless"] is True
    assert "CREATE TABLE" in rel_rep["synthesis_3nf"]["ddl"]

    buf_md = io.StringIO()
    with redirect_stdout(buf_md):
        run_normalize(str(schema_file), dialect="mssql", output_format="markdown")
    md_text = buf_md.getvalue()
    assert "CREATE TABLE orders_denorm_3nf_" in md_text
    assert "Tableau Chase Lossless" in md_text


def test_cli_subcommands_and_data_room_doc_parity(tmp_path: Path) -> None:
    """
    Update 7 + Test 9:
    1. Exercises `python -m smplcache` and `smplcache.cli.main` for `extract`
       (both single-table `MIN`/`SUM` and multi-table `JOIN`), `certify`,
       `stream` (including a `wal2json` v1 + `SAVEPOINT` stream), `tune`
       (verifying `0` oracle mismatches and `supported` E4 extremum suggestion),
       and `audit-cdc`.
    2. Verifies that every CLI subcommand documented in
       `docs/ACQUIRER_DUE_DILIGENCE_DATA_ROOM.md` is registered in `smplcache.cli`,
       every `smplcache/*.py` file listed in the Data Room module table exists on
       disk, and Python / `sqlglot` version strings in the Data Room match
       `pyproject.toml`.
    3. Audits `README.md`, `docs/ACQUIRER_DUE_DILIGENCE_DATA_ROOM.md`,
       `docs/EXPERIMENTS.md`, `docs/MUTATIONS.md`,
       `docs/cdc_evidence_and_store_contracts.md`, and
       `docs/quickstart_15_minute_adoption.md` for zero forbidden Claim Hygiene
       words.
    """
    import re
    import subprocess
    import sys

    repo_root = Path(__file__).resolve().parent.parent

    # --- 1a. CLI `extract`: single-table MIN and multi-table JOIN ---
    buf_ext_min = io.StringIO()
    with redirect_stdout(buf_ext_min):
        main(
            [
                "extract",
                "SELECT customer_id, MIN(amount) FROM orders WHERE status = 'paid' GROUP BY customer_id",
                "--allow-extremum",
                "--name",
                "min_paid_orders",
                "--format",
                "json",
            ]
        )
    ext_min = json.loads(buf_ext_min.getvalue())
    assert ext_min["is_supported"] is True
    assert ext_min["shape_type"] == "single_table"
    assert ext_min["agg_fn"] == "min"
    assert ext_min["relations"] == ["orders"]
    assert ext_min["fingerprint"] == "amount,customer_id,status"

    # Also invoke via `python -m smplcache extract ...`
    proc_ext_join = subprocess.run(
        [
            sys.executable,
            "-m",
            "smplcache",
            "extract",
            "SELECT c.tier, SUM(o.amount) FROM orders o JOIN customers c ON o.customer_id = c.id WHERE o.status = 'paid' GROUP BY c.tier",
            "--format",
            "json",
        ],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=True,
    )
    ext_join = json.loads(proc_ext_join.stdout)
    assert ext_join["is_supported"] is True
    assert ext_join["shape_type"] == "join"
    assert ext_join["relations"] == ["customers", "orders"]

    # --- 1b. CLI `certify` ---
    evt_payload = {
        "relation": "orders",
        "old": {"id": 1, "customer_id": 10, "status": "paid", "amount": 50},
        "new": {"id": 1, "customer_id": 10, "status": "paid", "amount": 80},
        "event_id": "evt_cli_cert_1",
    }
    buf_cert = io.StringIO()
    with redirect_stdout(buf_cert):
        main(
            [
                "certify",
                "--sql",
                "SELECT customer_id, SUM(amount) FROM orders WHERE status = 'paid' GROUP BY customer_id",
                "--event",
                json.dumps(evt_payload),
                "--format",
                "json",
            ]
        )
    cert_res = json.loads(buf_cert.getvalue())
    assert cert_res["total_certificates"] == 1
    assert cert_res["decision_counts"]["repair"] == 1
    assert cert_res["certificates"][0]["decision"] == "repair"

    # Certify MIN query with `--allow-extremum`
    buf_cert_min = io.StringIO()
    with redirect_stdout(buf_cert_min):
        main(
            [
                "certify",
                "--sql",
                "SELECT customer_id, MIN(amount) FROM orders WHERE status = 'paid' GROUP BY customer_id",
                "--allow-extremum",
                "--event",
                json.dumps(
                    {
                        "relation": "orders",
                        "old": {},
                        "new": {
                            "id": 2,
                            "customer_id": 10,
                            "status": "paid",
                            "amount": 25,
                        },
                        "event_id": "evt_cli_cert_min_ins",
                    }
                ),
                "--format",
                "json",
            ]
        )
    cert_min_res = json.loads(buf_cert_min.getvalue())
    assert cert_min_res["total_certificates"] == 1
    assert cert_min_res["decision_counts"]["repair"] == 1
    assert cert_min_res["certificates"][0]["decision"] == "repair"

    # --- 1c. CLI `stream` with wal2json v1 + SAVEPOINTs ---
    stream_payload = {
        "sql": "SELECT customer_id, SUM(amount) FROM orders WHERE status = 'paid' GROUP BY customer_id",
        "initial_tables": {
            "orders": [
                {
                    "id": 1,
                    "customer_id": 10,
                    "status": "paid",
                    "amount": 50,
                    "memo": "m1",
                }
            ]
        },
        "records": [
            {"status": "BEGIN", "id": "tx_s1", "lsn": "0/10"},
            {
                "kind": "update",
                "table": "orders",
                "xid": "tx_s1",
                "lsn": "0/11",
                "columnnames": ["id", "customer_id", "status", "amount", "memo"],
                "columnvalues": [1, 10, "paid", 80, "m1"],
                "oldkeys": {
                    "keynames": ["id", "customer_id", "status", "amount", "memo"],
                    "keyvalues": [1, 10, "paid", 50, "m1"],
                },
            },
            {"status": "SAVEPOINT", "id": "tx_s1", "savepoint": "sp_a", "lsn": "0/12"},
            {
                "kind": "insert",
                "table": "orders",
                "xid": "tx_s1",
                "lsn": "0/13",
                "columnnames": ["id", "customer_id", "status", "amount", "memo"],
                "columnvalues": [2, 10, "paid", 999, "m2"],
            },
            {
                "status": "ROLLBACK_TO_SAVEPOINT",
                "id": "tx_s1",
                "savepoint": "sp_a",
                "lsn": "0/14",
            },
            {"status": "COMMIT", "id": "tx_s1", "lsn": "0/15"},
        ],
    }
    stream_file = tmp_path / "wal_stream.json"
    stream_file.write_text(json.dumps(stream_payload), encoding="utf-8")

    buf_stream = io.StringIO()
    with redirect_stdout(buf_stream):
        main(
            [
                "stream",
                str(stream_file),
                "--complete-relations",
                "orders",
                "--format",
                "json",
            ]
        )
    stream_res = json.loads(buf_stream.getvalue())
    assert stream_res["total_wal_messages"] == 6
    # 1 preserve from savepoint_rollback + 1 repair from committed update
    assert stream_res["decision_counts"]["preserve"] == 1
    assert stream_res["decision_counts"]["repair"] == 1
    assert stream_res["decision_counts"]["invalidate"] == 0

    # --- 1d. CLI `tune` ---
    buf_tune = io.StringIO()
    with redirect_stdout(buf_tune):
        main(
            [
                "tune",
                "--seed",
                "1",
                "--writes",
                "300",
                "--only",
                "e4",
                "--min-max-window-k",
                "16",
                "--format",
                "json",
            ]
        )
    tune_res = json.loads(buf_tune.getvalue())
    assert tune_res["total_oracle_mismatches"] == 0
    assert tune_res["all_receipt_chains_intact"] is True
    e4_suggestions = tune_res["sections"]["e4"]["suggestions"]
    admit = [s for s in e4_suggestions if s["kind"] == "admit_shape"]
    assert len(admit) == 1
    assert admit[0]["verdict"]["status"] == "supported"
    assert admit[0]["verdict"]["evidence"]["oracle_mismatches"] == 0

    # --- 1e. CLI `audit-cdc` ---
    incomplete_wal_file = tmp_path / "incomplete_wal.json"
    incomplete_wal_file.write_text(
        json.dumps(
            {
                "xid": 500,
                "nextlsn": "0/99",
                "change": [
                    {
                        "kind": "update",
                        "table": "orders",
                        "columnnames": ["id", "customer_id", "status", "amount"],
                        "columnvalues": [1, 10, "paid", 95],
                        "oldkeys": {"keynames": ["id"], "keyvalues": [1]},
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    buf_audit = io.StringIO()
    with redirect_stdout(buf_audit):
        main(
            [
                "audit-cdc",
                str(incomplete_wal_file),
                "--sql",
                "SELECT customer_id, SUM(amount) FROM orders WHERE status = 'paid' GROUP BY customer_id",
                "--format",
                "json",
            ]
        )
    audit_res = json.loads(buf_audit.getvalue())
    assert audit_res["total_events"] == 1
    assert audit_res["incomplete_events"] == 1
    assert "ALTER TABLE orders REPLICA IDENTITY FULL;" in audit_res["recommendations"]

    # Audit a mixed stream with transaction control markers, a complete Debezium UPDATE,
    # and a deeply nested JSON payload (> 64 levels):
    deep_val: Any = "leaf"
    for _ in range(66):
        deep_val = [deep_val]
    mixed_audit_file = tmp_path / "mixed_audit.json"
    mixed_audit_file.write_text(
        json.dumps(
            [
                {"status": "BEGIN", "id": "tx_a1", "lsn": "0/1"},
                {
                    "op": "u",
                    "source": {"table": "orders", "lsn": "0/2"},
                    "before": {
                        "id": 1,
                        "customer_id": 10,
                        "status": "paid",
                        "amount": 50,
                    },
                    "after": {
                        "id": 1,
                        "customer_id": 10,
                        "status": "paid",
                        "amount": 75,
                    },
                },
                {
                    "relation": "orders",
                    "old": {
                        "id": 2,
                        "customer_id": 10,
                        "status": "paid",
                        "amount": 20,
                        "meta": deep_val,
                    },
                    "new": {
                        "id": 2,
                        "customer_id": 10,
                        "status": "paid",
                        "amount": 30,
                        "meta": "flat",
                    },
                    "event_id": "evt_deep_json",
                },
                {"status": "COMMIT", "id": "tx_a1", "lsn": "0/3"},
            ]
        ),
        encoding="utf-8",
    )
    buf_audit_mixed = io.StringIO()
    with redirect_stdout(buf_audit_mixed):
        main(["audit-cdc", str(mixed_audit_file), "--format", "json"])
    audit_mixed = json.loads(buf_audit_mixed.getvalue())
    assert audit_mixed["total_events"] == 2
    assert audit_mixed["complete_events"] == 1
    assert audit_mixed["incomplete_events"] == 1
    assert audit_mixed["deep_json_events"] == 1
    assert audit_mixed["events"][0]["is_complete"] is True
    assert audit_mixed["events"][1]["is_complete"] is False
    assert audit_mixed["events"][1]["deep_json_or_unsupported_value"] is True

    # Additional edge cases: unsupported extract, JOIN certify, MIN stream, markdown formats
    buf_ext_unsup = io.StringIO()
    with redirect_stdout(buf_ext_unsup):
        main(
            [
                "extract",
                "SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id HAVING SUM(amount) > 100",
                "--format",
                "json",
            ]
        )
    ext_unsup = json.loads(buf_ext_unsup.getvalue())
    assert ext_unsup["is_supported"] is False

    buf_cert_join = io.StringIO()
    with redirect_stdout(buf_cert_join):
        main(
            [
                "certify",
                "--sql",
                "SELECT c.tier, SUM(o.amount) FROM orders o JOIN customers c ON o.customer_id = c.id WHERE o.status = 'paid' GROUP BY c.tier",
                "--event",
                json.dumps(evt_payload),
                "--format",
                "json",
            ]
        )
    cert_join_res = json.loads(buf_cert_join.getvalue())
    assert cert_join_res["total_certificates"] == 1
    assert cert_join_res["decision_counts"]["invalidate"] == 1

    evt_join_disjoint = {
        "relation": "orders",
        "old": {
            "id": 1,
            "customer_id": 10,
            "status": "paid",
            "amount": 50,
            "memo": "a",
        },
        "new": {
            "id": 1,
            "customer_id": 10,
            "status": "paid",
            "amount": 50,
            "memo": "b",
        },
        "event_id": "evt_cli_cert_join_disjoint",
    }
    buf_cert_join_pres = io.StringIO()
    with redirect_stdout(buf_cert_join_pres):
        main(
            [
                "certify",
                "--sql",
                "SELECT c.tier, SUM(o.amount) FROM orders o JOIN customers c ON o.customer_id = c.id WHERE o.status = 'paid' GROUP BY c.tier",
                "--event",
                json.dumps(evt_join_disjoint),
                "--format",
                "json",
            ]
        )
    cert_join_pres = json.loads(buf_cert_join_pres.getvalue())
    assert cert_join_pres["decision_counts"]["preserve"] == 1

    stream_min_payload = {
        "sql": "SELECT customer_id, MIN(amount) FROM orders WHERE status = 'paid' GROUP BY customer_id",
        "initial_tables": {
            "orders": [
                {"id": 1, "customer_id": 10, "status": "paid", "amount": 50},
                {"id": 2, "customer_id": 10, "status": "paid", "amount": 80},
            ]
        },
        "records": [
            {
                "xid": 601,
                "nextlsn": "0/200",
                "change": [
                    {
                        "kind": "insert",
                        "table": "orders",
                        "columnnames": ["id", "customer_id", "status", "amount"],
                        "columnvalues": [3, 10, "paid", 30],
                    }
                ],
            }
        ],
    }
    stream_min_file = tmp_path / "wal_stream_min.json"
    stream_min_file.write_text(json.dumps(stream_min_payload), encoding="utf-8")
    buf_stream_min = io.StringIO()
    with redirect_stdout(buf_stream_min):
        main(
            [
                "stream",
                str(stream_min_file),
                "--complete-relations",
                "orders",
                "--format",
                "json",
            ]
        )
    stream_min_res = json.loads(buf_stream_min.getvalue())
    assert stream_min_res["decision_counts"]["repair"] == 1
    assert stream_min_res["final_cache_values"]["10"] == "30"

    # --- 2. Data Room & pyproject.toml Parity ---
    data_room_path = repo_root / "docs" / "ACQUIRER_DUE_DILIGENCE_DATA_ROOM.md"
    pyproject_path = repo_root / "pyproject.toml"
    data_room_text = data_room_path.read_text(encoding="utf-8")
    pyproject_text = pyproject_path.read_text(encoding="utf-8")

    assert 'requires-python = ">=3.10"' in pyproject_text
    assert "sqlglot>=20.0" in pyproject_text
    assert ">=3.10" in data_room_text
    assert "sqlglot>=20.0" in data_room_text

    # Every `smplcache/*.py` path referenced in the Data Room exists on disk
    rel_py_paths = set(re.findall(r"`(smplcache/[A-Za-z0-9_/]+\.py)`", data_room_text))
    assert len(rel_py_paths) >= 8
    for rel_p in rel_py_paths:
        assert (repo_root / rel_p).is_file(), f"Missing documented module: {rel_p}"

    # Every CLI subcommand is documented in the Data Room
    expected_cli_subcommands = {
        "report",
        "compare",
        "doctor",
        "matrix",
        "ingest",
        "normalize",
        "extract",
        "certify",
        "stream",
        "tune",
        "audit-cdc",
    }
    for cmd_name in expected_cli_subcommands:
        assert (
            f"`{cmd_name}`" in data_room_text
        ), f"Subcommand {cmd_name} missing from Data Room"

    # --- 3. Claim Hygiene Forbidden Words Audit ---
    forbidden_patterns = [
        r"\bproves\b",
        r"\bguarantees\b",
        r"\bmathematically\s+verifies\b",
        r"\bfundamentally\b",
        r"\btrue\s+intelligence\b",
        r"\bimpossible\b",
        r"\buniversal\b",
        r"\bflawless\b",
        r"\bperfectly\b",
        r"\bclearly\b",
        r"\bobviously\b",
        r"\bsimply\b",
        r"\bmerely\b",
        r"\bweaponized\b",
    ]
    audited_docs = [
        repo_root / "README.md",
        repo_root / "docs" / "ACQUIRER_DUE_DILIGENCE_DATA_ROOM.md",
        repo_root / "docs" / "EXPERIMENTS.md",
        repo_root / "docs" / "MUTATIONS.md",
        repo_root / "docs" / "cdc_evidence_and_store_contracts.md",
        repo_root / "docs" / "quickstart_15_minute_adoption.md",
    ]
    for doc_file in audited_docs:
        assert doc_file.is_file(), f"Expected doc file {doc_file}"
        doc_content = doc_file.read_text(encoding="utf-8")
        for pat in forbidden_patterns:
            m = re.search(pat, doc_content, flags=re.IGNORECASE)
            assert (
                m is None
            ), f"Forbidden claim hygiene word {m.group(0)!r} in {doc_file.name}"
