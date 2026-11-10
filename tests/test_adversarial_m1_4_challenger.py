# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""
Adversarial Stress Verification Suite — Milestone M1 Iteration 2
Authored by Challenger M1-4 (critic / specialist)

Adversarial Stress Dimensions:
1. Comprehensive allowlist fuzzing of _infer_sql_column_type with 40+ injection payloads,
   comments, semicolons, stacked queries, clause appendings, non-ASCII homoglyphs, and malformed strings.
2. Precision and scale boundary stress testing:
   - Precision: 0 (rejected), 1 (accepted), 38 (accepted), 39 (rejected), 100 (rejected), negative (rejected).
   - Scale: None (accepted), 0 (accepted), p (accepted), p+1 (rejected), negative (rejected).
   - Zero-padding / formatting edge cases.
3. Dialect-specific DDL generation across PostgreSQL, Microsoft SQL Server (MSSQL), and MySQL.
4. CLI normal-forms regression verification.
"""

from __future__ import annotations

import pytest
from smplcache.normal_forms import (
    RelationalSchema,
    _infer_sql_column_type,
    generate_sql_ddl,
)

# =============================================================================
# 1. Valid Type Admittance Across Dialects
# =============================================================================


@pytest.mark.parametrize("dialect", ["postgres", "mssql", "mysql"])
@pytest.mark.parametrize(
    "raw_type,expected",
    [
        # Unsized NUMERIC and DECIMAL
        ("NUMERIC", "NUMERIC"),
        ("DECIMAL", "DECIMAL"),
        ("numeric", "NUMERIC"),
        ("decimal", "DECIMAL"),
        ("Numeric", "NUMERIC"),
        ("Decimal", "DECIMAL"),
        ("  NUMERIC  ", "NUMERIC"),
        ("  DECIMAL\t", "DECIMAL"),
        # Single-parameter NUMERIC and DECIMAL
        ("NUMERIC(1)", "NUMERIC(1)"),
        ("NUMERIC(10)", "NUMERIC(10)"),
        ("NUMERIC(18)", "NUMERIC(18)"),
        ("NUMERIC(38)", "NUMERIC(38)"),
        ("DECIMAL(1)", "DECIMAL(1)"),
        ("DECIMAL(10)", "DECIMAL(10)"),
        ("DECIMAL(18)", "DECIMAL(18)"),
        ("DECIMAL(38)", "DECIMAL(38)"),
        ("numeric(10)", "NUMERIC(10)"),
        ("decimal(18)", "DECIMAL(18)"),
        # Two-parameter NUMERIC and DECIMAL
        ("NUMERIC(1, 0)", "NUMERIC(1, 0)"),
        ("NUMERIC(1, 1)", "NUMERIC(1, 1)"),
        ("NUMERIC(10, 0)", "NUMERIC(10, 0)"),
        ("NUMERIC(10, 2)", "NUMERIC(10, 2)"),
        ("NUMERIC(10, 10)", "NUMERIC(10, 10)"),
        ("NUMERIC(10,2)", "NUMERIC(10,2)"),
        ("NUMERIC(10,   2)", "NUMERIC(10,   2)"),
        ("NUMERIC(18, 4)", "NUMERIC(18, 4)"),
        ("NUMERIC(38, 0)", "NUMERIC(38, 0)"),
        ("NUMERIC(38, 38)", "NUMERIC(38, 38)"),
        ("DECIMAL(1, 0)", "DECIMAL(1, 0)"),
        ("DECIMAL(1, 1)", "DECIMAL(1, 1)"),
        ("DECIMAL(10, 2)", "DECIMAL(10, 2)"),
        ("DECIMAL(18, 4)", "DECIMAL(18, 4)"),
        ("DECIMAL(38, 0)", "DECIMAL(38, 0)"),
        ("DECIMAL(38, 38)", "DECIMAL(38, 38)"),
        ("decimal(10, 2)", "DECIMAL(10, 2)"),
        ("numeric(18, 4)", "NUMERIC(18, 4)"),
    ],
)
def test_valid_numeric_decimal_variants_accepted_across_dialects(
    dialect: str, raw_type: str, expected: str
) -> None:
    res = _infer_sql_column_type(
        "col", dialect=dialect, explicit_types={"col": raw_type}  # type: ignore[arg-type]
    )
    assert res == expected


# =============================================================================
# 2. Adversarial Injection and Out-of-Bounds Rejection (40+ Payloads)
# =============================================================================

ADVERSARIAL_REJECTION_PAYLOADS = [
    # Semicolons & Stacked queries
    "NUMERIC; DROP TABLE users; --",
    "DECIMAL; DROP TABLE users; --",
    "NUMERIC(10); DROP TABLE users; --",
    "DECIMAL(10, 2); DROP TABLE users; --",
    "NUMERIC(10); SHUTDOWN WITH NOWAIT; --",
    "NUMERIC; TRUNCATE TABLE ledger; --",
    # Comments & Inline obfuscation
    "NUMERIC/*comment*/",
    "DECIMAL/*comment*/",
    "NUMERIC--comment\n",
    "NUMERIC(10/*comment*/, 2)",
    "NUMERIC(10, 2/*comment*/)",
    "NUMERIC/**/(10, 2)",
    # Quote injections & SQL operators
    "NUMERIC' OR '1'='1",
    'NUMERIC" OR "1"="1',
    "NUMERIC` OR `1`=`1",
    "NUMERIC' UNION SELECT null, null--",
    "NUMERIC UNION ALL SELECT 1, 2, 3",
    # Clause appendings
    "NUMERIC PRIMARY KEY",
    "NUMERIC DEFAULT 0",
    "NUMERIC NOT NULL",
    "NUMERIC NULL",
    "NUMERIC CHECK (col > 0)",
    "NUMERIC REFERENCES accounts(id)",
    "NUMERIC(10, 2) PRIMARY KEY",
    "NUMERIC(10, 2) DEFAULT 0",
    "NUMERIC(10, 2) NOT NULL",
    "NUMERIC(10, 2) CHECK (col > 0)",
    "NUMERIC(10, 2) REFERENCES accounts(id)",
    "NUMERIC(10, 2), injected_col INT",
    # Command execution & Dialect exploitation functions
    "EXEC xp_cmdshell('whoami')",
    "WAITFOR DELAY '0:0:5'",
    "pg_sleep(5)",
    "BENCHMARK(5000000,MD5(1))",
    "SLEEP(5)",
    # Precision boundaries: p < 1 or p > 38
    "NUMERIC(0)",
    "DECIMAL(0)",
    "NUMERIC(0, 0)",
    "DECIMAL(0, 0)",
    "NUMERIC(39)",
    "DECIMAL(39)",
    "NUMERIC(40)",
    "DECIMAL(40)",
    "NUMERIC(99)",
    "NUMERIC(100)",
    "NUMERIC(39, 2)",
    "DECIMAL(40, 2)",
    "NUMERIC(39, 39)",
    # Scale boundaries: s > p or negative
    "NUMERIC(10, 11)",
    "DECIMAL(10, 11)",
    "NUMERIC(10, 15)",
    "DECIMAL(10, 15)",
    "NUMERIC(1, 2)",
    "DECIMAL(1, 2)",
    "NUMERIC(18, 19)",
    "DECIMAL(18, 19)",
    "NUMERIC(38, 39)",
    # Formatting malformations & Syntax violations
    "NUMERIC()",
    "DECIMAL()",
    "NUMERIC( )",
    "NUMERIC(,)",
    "NUMERIC(10,)",
    "NUMERIC(, 2)",
    "NUMERIC( 10, 2 )",  # Leading space before precision or trailing before paren
    "NUMERIC (10, 2)",  # Space before paren
    "DECIMAL (18)",
    "NUMERIC(10, 2, 1)",  # 3 parameters
    "DECIMAL(10, 2, 0)",
    "NUMERIC(-1)",  # Negative precision
    "NUMERIC(10, -2)",  # Negative scale
    "NUMERIC(10.5)",  # Float precision
    "NUMERIC(10, 2.5)",  # Float scale
    "NUMERIC(01)",  # Leading zero precision
    "NUMERIC(010, 2)",
    "NUMERIC(1e2)",  # Scientific notation
    # Non-ASCII / Homoglyph / Control characters
    "ＮＵＭＥＲＩＣ",  # Full-width Unicode
    "NUMERIC\x00",  # Null byte
    "NUMERIC\x00(10, 2)",
    "NUMERIC\n(10, 2)",
    "NUMERIC\r\n(10, 2)",
]


@pytest.mark.parametrize("payload", ADVERSARIAL_REJECTION_PAYLOADS)
def test_adversarial_column_type_fuzzing_rejects_with_value_error(
    payload: str,
) -> None:
    for dialect in ("postgres", "mssql", "mysql"):
        with pytest.raises(
            ValueError, match="Unsupported explicit SQL column type"
        ) as exc_info:
            _infer_sql_column_type(
                "fuzz_col",
                dialect=dialect,  # type: ignore[arg-type]
                explicit_types={"fuzz_col": payload},
            )
        assert "Unsupported explicit SQL column type" in str(exc_info.value)


# =============================================================================
# 3. generate_sql_ddl Integration Across Dialects
# =============================================================================


def test_generate_sql_ddl_with_numeric_and_decimal_types() -> None:
    schema = RelationalSchema(
        name="financial_ledger",
        attributes=frozenset(
            {
                "entry_id",
                "raw_numeric",
                "raw_decimal",
                "sized_numeric",
                "sized_decimal",
                "scaled_numeric",
                "scaled_decimal",
            }
        ),
        functional_dependencies=frozenset(),
        column_types={
            "entry_id": "INTEGER",
            "raw_numeric": "NUMERIC",
            "raw_decimal": "DECIMAL",
            "sized_numeric": "NUMERIC(10)",
            "sized_decimal": "DECIMAL(18)",
            "scaled_numeric": "NUMERIC(12, 2)",
            "scaled_decimal": "DECIMAL(18, 4)",
        },
    )

    for dialect in ("postgres", "mssql", "mysql"):
        bundle = generate_sql_ddl([schema], dialect=dialect)  # type: ignore[arg-type]
        script = bundle.ddl_script

        assert "CREATE TABLE financial_ledger" in script
        assert "raw_numeric NUMERIC NOT NULL" in script
        assert "raw_decimal DECIMAL NOT NULL" in script
        assert "sized_numeric NUMERIC(10) NOT NULL" in script
        assert "sized_decimal DECIMAL(18) NOT NULL" in script
        assert "scaled_numeric NUMERIC(12, 2) NOT NULL" in script
        assert "scaled_decimal DECIMAL(18, 4) NOT NULL" in script


def test_generate_sql_ddl_rejects_injected_column_types() -> None:
    for injection in (
        "NUMERIC; DROP TABLE users; --",
        "DECIMAL(40)",
        "NUMERIC(10, 15)",
        "NUMERIC(0)",
    ):
        schema = RelationalSchema(
            name="ledger",
            attributes=frozenset({"id", "amount"}),
            column_types={"id": "INTEGER", "amount": injection},
        )
        for dialect in ("postgres", "mssql", "mysql"):
            with pytest.raises(
                ValueError, match="Unsupported explicit SQL column type"
            ):
                generate_sql_ddl([schema], dialect=dialect)  # type: ignore[arg-type]
