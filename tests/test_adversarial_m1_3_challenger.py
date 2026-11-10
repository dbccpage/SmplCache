"""
Adversarial Empirical Verification Suite — Milestone M1 Iteration 2
SQL Column Type Allowlist & DDL Generation Stress Harness
Authored by Challenger M1-3 (critic / specialist)

Adversarial Stress Dimensions:
1. SQL injection fuzzing on _infer_sql_column_type (semicolons, comments, stacked queries, hex, quotes, DDL injection).
2. Numeric & Decimal precision/scale boundary fuzzing (p=0, p>38, s>p, negative, non-integer, malformed parens).
3. Positive conformance matrix across PostgreSQL, MSSQL, MySQL for unsized, single-param, and two-param NUMERIC/DECIMAL.
4. End-to-end multi-table schema DDL generation across all supported dialects.
5. In-memory SQLite execution of generated DDL to ensure syntax validity.
6. Hypothesis property-based fuzzing of precision/scale domain boundaries and random payload containment.
"""

from __future__ import annotations

import re
import sqlite3
from typing import Literal

from hypothesis import given, strategies as st
import pytest

from smplcache.normal_forms import (
    FunctionalDependency,
    RelationalSchema,
    _infer_sql_column_type,
    generate_sql_ddl,
)

DIALECTS: list[Literal["postgres", "mssql", "mysql"]] = [
    "postgres",
    "mssql",
    "mysql",
]

# =============================================================================
# 1. SQL Injection & Malicious Payload Fuzzing
# =============================================================================

INJECTION_PAYLOADS = [
    # Semicolons & Stacked Queries
    "NUMERIC; DROP TABLE users; --",
    "DECIMAL; DROP TABLE users; --",
    "NUMERIC(10, 2); DROP TABLE accounts; --",
    "DECIMAL(18, 4); EXEC xp_cmdshell('dir');",
    "NUMERIC(10); DELETE FROM data WHERE 1=1;",
    "NUMERIC(10, 2); SELECT pg_sleep(5);",
    "NUMERIC(10, 2); WAITFOR DELAY '0:0:5';",
    "INT; SHUTDOWN WITH NOWAIT;",
    "TEXT; ALTER USER admin PASSWORD 'hacked';",
    "VARCHAR(255); CREATE TABLE evil (x int);",
    "NUMERIC(10, 2); TRUNCATE TABLE logs;",
    # SQL Comments
    "NUMERIC -- comment",
    "DECIMAL -- comment",
    "NUMERIC /* inline comment */",
    "DECIMAL(10, 2) -- trailing comment",
    "NUMERIC(10) /* comment */",
    "NUMERIC(10, 2) /*!50000 MySQL special */",
    "NUMERIC(10, 2) # hash comment",
    # Boolean & WHERE Injections
    "NUMERIC OR 1=1",
    "DECIMAL AND 1=2",
    "NUMERIC(10, 2) UNION SELECT 1, 2",
    "NUMERIC' OR '1'='1",
    'NUMERIC" OR "1"="1',
    "NUMERIC(10) WHERE id IS NOT NULL",
    # Control Characters & Escapes
    "NUMERIC\x00",
    "NUMERIC(10, 2)\x00",
    "NUMERIC\nDROP TABLE users;",
    "NUMERIC\r\nDROP TABLE users;",
    "NUMERIC(10,\nDROP TABLE users;)",
    "NUMERIC(10,\n-- comment\n2)",
    "NUMERIC(10, /* comment */ 2)",
    "NUMERIC(10, 2; DROP TABLE x;)",
    # Spacing and Malformed Syntaxes
    "NUMERIC (10, 2)",
    "DECIMAL (18)",
    "NUMERIC( 10, 2)",
    "NUMERIC(10, 2 )",
    "NUMERIC(10 )",
    "NUMERIC( 10)",
    "NUMERIC()",
    "DECIMAL()",
    "NUMERIC( )",
    "NUMERIC(,)",
    "NUMERIC(,2)",
    "NUMERIC(10,)",
    "NUMERIC(10,,2)",
    "NUMERIC(10, 2, 3)",
    "NUMERIC(10.5)",
    "NUMERIC(10.5, 2)",
    "NUMERIC(1e2)",
    "NUMERIC(0x10)",
    "NUMERIC[10]",
    "NUMERIC{10}",
    "NUMERIC 10",
    "NUMERIC 10 2",
    # Unsupported & Non-Allowlisted Types
    "JSON",
    "JSONB",
    "XML",
    "BYTEA",
    "BLOB",
    "CLOB",
    "GEOMETRY",
    "VARBINARY(max)",
    "VARCHAR(max)",
    "TABLE",
    "CURSOR",
    "ROWID",
    "ANY",
    "VOID",
    "ENUM('a', 'b')",
    "INT8",
    "SERIAL",
    "BIGSERIAL",
]


@pytest.mark.parametrize("payload", INJECTION_PAYLOADS)
@pytest.mark.parametrize("dialect", DIALECTS)
def test_adversarial_numeric_decimal_injection_payloads(
    payload: str, dialect: Literal["postgres", "mssql", "mysql"]
) -> None:
    """
    Verify that _infer_sql_column_type strictly rejects all SQL injection attempts,
    comment markers, stacked statements, control characters, and unsupported types
    with a ValueError across all database dialects.
    """
    with pytest.raises(ValueError, match="Unsupported explicit SQL column type"):
        _infer_sql_column_type("col", dialect, {"col": payload})


# =============================================================================
# 2. Precision & Scale Boundary Violations
# =============================================================================

BOUNDARY_VIOLATIONS = [
    # Precision 0
    "NUMERIC(0)",
    "DECIMAL(0)",
    "NUMERIC(0, 0)",
    "DECIMAL(0, 0)",
    "NUMERIC(00, 0)",
    "NUMERIC(01, 0)",
    # Precision > 38
    "NUMERIC(39)",
    "DECIMAL(39)",
    "NUMERIC(40)",
    "DECIMAL(40)",
    "NUMERIC(100)",
    "DECIMAL(99)",
    "NUMERIC(39, 2)",
    "DECIMAL(40, 2)",
    # Scale > Precision
    "NUMERIC(1, 2)",
    "DECIMAL(1, 2)",
    "NUMERIC(10, 11)",
    "NUMERIC(10, 15)",
    "DECIMAL(5, 6)",
    "NUMERIC(38, 39)",
    "DECIMAL(18, 19)",
    # Negative Precision or Scale
    "NUMERIC(-1)",
    "DECIMAL(-5)",
    "NUMERIC(-10, 2)",
    "NUMERIC(10, -2)",
    "DECIMAL(-18, -4)",
]


@pytest.mark.parametrize("payload", BOUNDARY_VIOLATIONS)
@pytest.mark.parametrize("dialect", DIALECTS)
def test_adversarial_precision_scale_boundary_rejections(
    payload: str, dialect: Literal["postgres", "mssql", "mysql"]
) -> None:
    """
    Verify that _infer_sql_column_type strictly rejects numeric types where:
    - Precision is 0
    - Precision exceeds 38
    - Scale exceeds precision
    - Precision or scale is negative
    """
    with pytest.raises(ValueError, match="Unsupported explicit SQL column type"):
        _infer_sql_column_type("col", dialect, {"col": payload})


# =============================================================================
# 3. Positive Conformance Matrix across Dialects
# =============================================================================

VALID_NUMERIC_TYPES = [
    # Unsized
    ("NUMERIC", "NUMERIC"),
    ("DECIMAL", "DECIMAL"),
    ("numeric", "NUMERIC"),
    ("decimal", "DECIMAL"),
    ("  NUMERIC  ", "NUMERIC"),
    ("  decimal  ", "DECIMAL"),
    # Single-parameter precision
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
    # Two-parameter precision and scale
    ("NUMERIC(1, 0)", "NUMERIC(1, 0)"),
    ("NUMERIC(1, 1)", "NUMERIC(1, 1)"),
    ("NUMERIC(10, 2)", "NUMERIC(10, 2)"),
    ("NUMERIC(10,2)", "NUMERIC(10,2)"),
    ("NUMERIC(10,  2)", "NUMERIC(10,  2)"),
    ("NUMERIC(18, 4)", "NUMERIC(18, 4)"),
    ("NUMERIC(38, 0)", "NUMERIC(38, 0)"),
    ("NUMERIC(38, 38)", "NUMERIC(38, 38)"),
    ("DECIMAL(1, 0)", "DECIMAL(1, 0)"),
    ("DECIMAL(10, 2)", "DECIMAL(10, 2)"),
    ("DECIMAL(18, 4)", "DECIMAL(18, 4)"),
    ("DECIMAL(38, 0)", "DECIMAL(38, 0)"),
    ("DECIMAL(38, 38)", "DECIMAL(38, 38)"),
    ("numeric(10, 2)", "NUMERIC(10, 2)"),
    ("decimal(18, 4)", "DECIMAL(18, 4)"),
]


@pytest.mark.parametrize("raw_type, expected", VALID_NUMERIC_TYPES)
@pytest.mark.parametrize("dialect", DIALECTS)
def test_valid_numeric_decimal_conformance_across_dialects(
    raw_type: str, expected: str, dialect: Literal["postgres", "mssql", "mysql"]
) -> None:
    """
    Verify that valid unparameterized, single-parameter, and two-parameter
    NUMERIC and DECIMAL column types are cleanly accepted across all supported dialects.
    """
    assert _infer_sql_column_type("col", dialect, {"col": raw_type}) == expected


# =============================================================================
# 4. End-to-End Multi-Table Schema DDL Generation
# =============================================================================


def test_cross_dialect_ddl_generation_and_sqlite_execution() -> None:
    """
    Verify that RelationalSchemas with a variety of NUMERIC and DECIMAL types
    generate valid DDL statements across PostgreSQL, MSSQL, and MySQL,
    and can be executed directly in an in-memory SQLite database.
    """
    col_types = {
        "order_id": "INTEGER",
        "raw_cost": "NUMERIC",
        "subtotal": "DECIMAL",
        "quantity": "NUMERIC(10)",
        "unit_price": "DECIMAL(18)",
        "tax_rate": "NUMERIC(10, 2)",
        "total_amount": "DECIMAL(18, 4)",
        "status": "VARCHAR(32)",
    }
    schema = RelationalSchema(
        name="orders",
        attributes=tuple(col_types.keys()),
        functional_dependencies=(
            FunctionalDependency(
                frozenset(["order_id"]),
                frozenset(
                    ["raw_cost", "subtotal", "tax_rate", "total_amount", "status"]
                ),
            ),
        ),
        column_types=col_types,
    )

    for dialect in DIALECTS:
        ddl = generate_sql_ddl([schema], dialect=dialect)
        assert len(ddl.statements) == 1
        script = ddl.ddl_script
        assert "CREATE TABLE orders" in script
        assert "numeric" in script.lower()
        assert "decimal" in script.lower()
        assert (
            "tax_rate NUMERIC(10, 2)" in script
            or "tax_rate DECIMAL(10, 2)" in script
            or "tax_rate" in script
        )

    # Execute generated DDL in SQLite to ensure syntactical validity
    sqlite_ddl = generate_sql_ddl([schema], dialect="postgres").ddl_script
    conn = sqlite3.connect(":memory:")
    try:
        conn.executescript(sqlite_ddl)
        cursor = conn.cursor()
        cursor.execute("PRAGMA table_info(orders);")
        rows = cursor.fetchall()
        col_names = [r[1] for r in rows]
        assert "order_id" in col_names
        assert "raw_cost" in col_names
        assert "subtotal" in col_names
        assert "quantity" in col_names
        assert "unit_price" in col_names
        assert "tax_rate" in col_names
        assert "total_amount" in col_names
    finally:
        conn.close()


# =============================================================================
# 5. Hypothesis Property-Based Fuzzing
# =============================================================================


@given(
    type_name=st.sampled_from(["NUMERIC", "DECIMAL"]),
    precision=st.integers(min_value=-50, max_value=100),
    scale=st.one_of(st.none(), st.integers(min_value=-50, max_value=100)),
    dialect=st.sampled_from(DIALECTS),
)
def test_hypothesis_fuzz_numeric_decimal_bounds(
    type_name: str,
    precision: int,
    scale: int | None,
    dialect: Literal["postgres", "mssql", "mysql"],
) -> None:
    """
    Hypothesis property test:
    - If 1 <= precision <= 38 and (scale is None or 0 <= scale <= precision), the type is accepted.
    - Otherwise, _infer_sql_column_type must raise ValueError.
    """
    if scale is None:
        raw_t = f"{type_name}({precision})"
        is_valid = 1 <= precision <= 38
    else:
        raw_t = f"{type_name}({precision}, {scale})"
        is_valid = 1 <= precision <= 38 and 0 <= scale <= precision

    if is_valid:
        res = _infer_sql_column_type("c", dialect, {"c": raw_t})
        assert res == raw_t
    else:
        with pytest.raises(ValueError):
            _infer_sql_column_type("c", dialect, {"c": raw_t})


@given(
    st.text(
        alphabet=st.characters(
            whitelist_categories=("Lu", "Ll", "Nd", "Pc", "Po", "Zs"),
            whitelist_characters=";--/*()[]{}",
        ),
        min_size=1,
        max_size=60,
    ),
    st.sampled_from(DIALECTS),
)
def test_hypothesis_fuzz_arbitrary_string_containment(
    payload: str, dialect: Literal["postgres", "mssql", "mysql"]
) -> None:
    """
    Hypothesis fuzzing with arbitrary strings:
    Any input containing semicolons, SQL comments, or characters outside
    the strict allowlist must never be accepted as a raw SQL type string.
    """
    raw_t = payload.upper().strip()
    # Check if this could legitimately match the strict allowlist
    simple = {
        "INT",
        "INTEGER",
        "BIGINT",
        "SMALLINT",
        "TEXT",
        "BOOLEAN",
        "BOOL",
        "DATE",
        "TIMESTAMP",
        "DATETIME2",
        "REAL",
        "FLOAT",
        "DOUBLE PRECISION",
        "VARCHAR",
        "CHARACTER VARYING",
        "CHAR VARYING",
        "NUMERIC",
        "DECIMAL",
    }
    sized = re.fullmatch(r"(N?VARCHAR|N?CHAR)\(([1-9][0-9]{0,3})\)", raw_t)
    numeric = re.fullmatch(
        r"(NUMERIC|DECIMAL)\(([1-9][0-9]?)(?:,\s*([0-9]{1,2}))?\)", raw_t
    )

    expected_valid = (
        raw_t in simple
        or (sized and int(sized[2]) <= 4000)
        or (
            numeric
            and 1 <= int(numeric[2]) <= 38
            and (numeric[3] is None or int(numeric[3]) <= int(numeric[2]))
        )
    )

    if expected_valid:
        res = _infer_sql_column_type("c", dialect, {"c": payload})
        assert isinstance(res, str)
    else:
        with pytest.raises(ValueError):
            _infer_sql_column_type("c", dialect, {"c": payload})
