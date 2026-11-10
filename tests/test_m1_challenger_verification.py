"""
Adversarial empirical verification harness for Milestone M1 (Challenger M1-2).
Tests:
1. SQL column type injection fuzzing.
2. Identifier validation fuzzing (regex, digits, characters, lengths).
3. Case collision fuzzing (tables and columns).
4. Functional dependency membership validation.
5. Clean DDL generation across dialects (postgres, mysql, mssql) and unsupported dialects.
"""

import re
import sqlite3
import pytest
from smplcache.normal_forms import (
    RelationalSchema,
    FunctionalDependency,
    generate_sql_ddl,
    _sanitize_sql_ident,
    _infer_sql_column_type,
)


def test_column_type_injection_fuzzing() -> None:
    injection_payloads = [
        "INT; DROP TABLE users; --",
        "INTEGER; DROP TABLE users; --",
        "TEXT; SELECT 1;",
        "VARCHAR(50); EXEC xp_cmdshell('dir');",
        "INT -- comment",
        "TEXT /* comment */",
        "VARCHAR(50) /*! MySQL */",
        "VARCHAR(0)",
        "VARCHAR(4001)",
        "VARCHAR(50000)",
        "VARCHAR(-1)",
        "VARCHAR(100); DROP TABLE x;",
        "NVARCHAR(5000)",
        "CHAR(0)",
        "NCHAR(9999)",
        "NUMERIC(0, 0)",
        "NUMERIC(39, 0)",
        "NUMERIC(10, 11)",
        "NUMERIC(10, -1)",
        "NUMERIC(10, 2); DROP TABLE x; --",
        "DECIMAL(40, 2)",
        "DECIMAL(10, 20)",
        "EXEC sp_executesql",
        "CURSOR",
        "TABLE",
        "JSONB",
        "GEOMETRY",
        "CLOB",
        "BLOB",
        "XML",
        "VARIANT",
        "ENUM('a', 'b')",
        "ARRAY",
        "INT[]",
        "VECTOR(1536)",
        "INT\x00",
        "INT\nDROP TABLE users",
        "' or '1'='1",
        "1; DELETE FROM users WHERE 1=1;",
        "VARCHAR(100) UNION SELECT * FROM users",
        "TEXT; SHUTDOWN WITH NOWAIT; --",
        "VARCHAR( 100 )",
    ]

    for payload in injection_payloads:
        with pytest.raises(ValueError, match="Unsupported explicit SQL column type"):
            generate_sql_ddl(
                [RelationalSchema("t", ["id"], column_types={"id": payload})]
            )


def test_valid_column_types_accepted() -> None:
    valid_types = [
        ("id", "INT"),
        ("col_int", "INTEGER"),
        ("col_big", "BIGINT"),
        ("col_small", "SMALLINT"),
        ("col_text", "TEXT"),
        ("col_bool", "BOOLEAN"),
        ("col_bool2", "BOOL"),
        ("col_date", "DATE"),
        ("col_ts", "TIMESTAMP"),
        ("col_dt", "DATETIME2"),
        ("col_real", "REAL"),
        ("col_flt", "FLOAT"),
        ("col_dbl", "DOUBLE PRECISION"),
        ("col_vc", "VARCHAR"),
        ("col_cv", "CHARACTER VARYING"),
        ("col_chv", "CHAR VARYING"),
        ("col_vc_sized", "VARCHAR(255)"),
        ("col_nvc_sized", "NVARCHAR(4000)"),
        ("col_char_sized", "CHAR(10)"),
        ("col_nchar_sized", "NCHAR(1)"),
        ("col_num", "NUMERIC(10, 2)"),
        ("col_num_max", "NUMERIC(38, 38)"),
        ("col_num_int", "NUMERIC(1, 0)"),
        ("col_dec", "DECIMAL(18, 4)"),
    ]

    attrs = [c for c, _ in valid_types]
    col_types = {c: t for c, t in valid_types}
    schema = RelationalSchema("valid_table", attrs, column_types=col_types)
    res = generate_sql_ddl([schema], dialect="postgres")
    assert len(res.statements) == 1
    for c, t in valid_types:
        assert c in res.ddl_script


def test_identifier_validation_fuzzing() -> None:
    invalid_identifiers = [
        "",
        " ",
        "   ",
        "\t",
        "\n",
        "1",
        "0",
        "1col",
        "99table",
        "col-name",
        "col.name",
        "col$name",
        "col name",
        "col#name",
        "col@name",
        "col%name",
        "col'name",
        'col"name',
        "col`name",
        "col[name]",
        "col; DROP TABLE;",
        "col--comment",
        "col/*comment*/",
        "col\x00name",
        "col_α",
        "táble",
        "колонна",
        "user_🚀",
        "a" * 64,  # exactly 64 characters (exceeds 63 limit)
        "a" * 65,  # 65 characters
        "a" * 100,
        "a" * 1000,
    ]

    for ident in invalid_identifiers:
        # Test directly via _sanitize_sql_ident
        with pytest.raises(ValueError, match="Unsupported SQL identifier"):
            _sanitize_sql_ident(ident)

        # For non-whitespace invalid identifiers, test via generate_sql_ddl
        if ident.strip():
            # Test as table name in generate_sql_ddl
            with pytest.raises(ValueError, match="Unsupported SQL identifier"):
                generate_sql_ddl([RelationalSchema(ident, ["id"])])

            # Test as column name in generate_sql_ddl
            with pytest.raises(ValueError, match="Unsupported SQL identifier"):
                generate_sql_ddl([RelationalSchema("valid_tbl", [ident])])

    # For empty string explicitly assigned
    empty_schema = RelationalSchema("x", ["id"])
    object.__setattr__(empty_schema, "name", "")
    with pytest.raises(ValueError, match="Unsupported SQL identifier"):
        generate_sql_ddl([empty_schema])


def test_identifier_valid_boundary_lengths() -> None:
    # 1 character
    assert _sanitize_sql_ident("a") == "a"
    assert _sanitize_sql_ident("_") == "_"
    assert _sanitize_sql_ident("Z") == "z"

    # Exactly 63 characters
    ident_63 = "a" + "0" * 62
    assert len(ident_63) == 63
    assert _sanitize_sql_ident(ident_63) == ident_63

    schema = RelationalSchema(ident_63, [ident_63])
    bundle = generate_sql_ddl([schema])
    assert ident_63 in bundle.ddl_script


def test_case_collision_fuzzing() -> None:
    # 1. Table name collisions
    colliding_tables = [
        ["users", "Users"],
        ["USERS", "users"],
        ["t_alpha", "T_ALPHA"],
        ["Table1", "table1"],
    ]
    for pair in colliding_tables:
        schemas = [RelationalSchema(pair[0], ["id"]), RelationalSchema(pair[1], ["id"])]
        with pytest.raises(
            ValueError, match="SQL relation names collide after case normalization"
        ):
            generate_sql_ddl(schemas)

    # 2. Attribute collisions within the same table
    colliding_attrs = [
        ["id", "ID"],
        ["User_Id", "user_id"],
        ["amount", "AMOUNT"],
        ["Col_A", "COL_A"],
    ]
    for attrs in colliding_attrs:
        schema = RelationalSchema("test_table", attrs)
        with pytest.raises(
            ValueError, match="SQL attribute names collide after case normalization"
        ):
            generate_sql_ddl([schema])

    # 3. Legitimate column sharing across distinct tables (e.g. FK references) MUST succeed
    orders = RelationalSchema(
        "orders",
        ["order_id", "customer_id", "amount"],
        ["order_id -> customer_id, amount"],
    )
    customers = RelationalSchema(
        "customers",
        ["customer_id", "name"],
        ["customer_id -> name"],
    )
    bundle = generate_sql_ddl([orders, customers])
    assert bundle.table_order == ("customers", "orders")
    assert len(bundle.foreign_keys) == 1
    assert bundle.foreign_keys[0].child_table == "orders"
    assert bundle.foreign_keys[0].parent_table == "customers"


def test_functional_dependency_membership_validation() -> None:
    # 1. Unknown determinant
    with pytest.raises(
        ValueError, match="Functional dependency references unknown attributes"
    ):
        generate_sql_ddl([RelationalSchema("t", ["a", "b"], ["ghost -> a"])])

    # 2. Unknown dependent
    with pytest.raises(
        ValueError, match="Functional dependency references unknown attributes"
    ):
        generate_sql_ddl([RelationalSchema("t", ["a", "b"], ["a -> ghost"])])

    # 3. Compound FD with partially unknown determinant
    with pytest.raises(
        ValueError, match="Functional dependency references unknown attributes"
    ):
        generate_sql_ddl([RelationalSchema("t", ["a", "b", "c"], ["a, ghost -> b"])])

    # 4. Compound FD with partially unknown dependent
    with pytest.raises(
        ValueError, match="Functional dependency references unknown attributes"
    ):
        generate_sql_ddl([RelationalSchema("t", ["a", "b", "c"], ["a -> b, ghost"])])

    # 5. Completely unknown attributes
    with pytest.raises(
        ValueError, match="Functional dependency references unknown attributes"
    ):
        generate_sql_ddl([RelationalSchema("t", ["a", "b"], ["x -> y"])])

    # 6. Valid FDs within attributes set succeed
    valid_schema = RelationalSchema("t", ["a", "b", "c"], ["a -> b", "b -> c"])
    bundle = generate_sql_ddl([valid_schema])
    assert len(bundle.statements) == 1


def test_clean_ddl_generation_across_dialects() -> None:
    schema = RelationalSchema(
        "orders",
        ["order_id", "customer_id", "amount", "notes"],
        ["order_id -> customer_id, amount, notes"],
        column_types={
            "order_id": "INTEGER",
            "customer_id": "INTEGER",
            "amount": "NUMERIC(10, 2)",
            "notes": "TEXT",
        },
    )

    # 1. Unsupported dialects MUST raise ValueError
    for unsupported in ["sqlite", "oracle", "snowflake", "redshift", "bigquery", ""]:
        with pytest.raises(ValueError, match="Unsupported SQL dialect"):
            generate_sql_ddl([schema], dialect=unsupported)  # type: ignore

    # 2. PostgreSQL
    pg_bundle = generate_sql_ddl([schema], dialect="postgres")
    assert pg_bundle.dialect == "postgres"
    assert "CREATE TABLE orders (" in pg_bundle.ddl_script
    assert "order_id INTEGER NOT NULL" in pg_bundle.ddl_script
    assert "amount NUMERIC(10, 2) NOT NULL" in pg_bundle.ddl_script
    assert "notes TEXT NOT NULL" in pg_bundle.ddl_script
    assert "CONSTRAINT pk_orders PRIMARY KEY (order_id)" in pg_bundle.ddl_script
    assert not pg_bundle.ddl_script.endswith("ENGINE=InnoDB;")

    # 3. MSSQL (T-SQL)
    ms_bundle = generate_sql_ddl([schema], dialect="mssql")
    assert ms_bundle.dialect == "mssql"
    assert "CREATE TABLE orders (" in ms_bundle.ddl_script
    assert "amount NUMERIC(10, 2) NOT NULL" in ms_bundle.ddl_script
    assert (
        "notes NVARCHAR(128) NOT NULL" in ms_bundle.ddl_script
    )  # TEXT converted to NVARCHAR(128)
    assert "CONSTRAINT pk_orders PRIMARY KEY (order_id)" in ms_bundle.ddl_script

    # 4. MySQL
    my_bundle = generate_sql_ddl([schema], dialect="mysql")
    assert my_bundle.dialect == "mysql"
    assert "CREATE TABLE orders (" in my_bundle.ddl_script
    assert (
        "notes VARCHAR(128) NOT NULL" in my_bundle.ddl_script
    )  # TEXT converted to VARCHAR(128)
    assert ") ENGINE=InnoDB;" in my_bundle.ddl_script


def test_e2e_sqlite_execution_of_complex_decomposed_schema() -> None:
    # Create multi-table relational schema with BCNF decomposition
    schema = RelationalSchema(
        "shipments",
        [
            "shipment_id",
            "carrier_id",
            "carrier_name",
            "destination_zip",
            "destination_city",
            "shipping_cost",
        ],
        [
            "shipment_id -> carrier_id, destination_zip, shipping_cost",
            "carrier_id -> carrier_name",
            "destination_zip -> destination_city",
        ],
    )

    from smplcache.normal_forms import decompose_bcnf

    decomp = decompose_bcnf(schema)
    assert len(decomp.relations) == 3

    # Generate postgres DDL and execute against in-memory SQLite
    bundle = generate_sql_ddl(decomp.relations, dialect="postgres")
    assert len(bundle.foreign_keys) == 2
    assert len(bundle.statements) >= 3

    conn = sqlite3.connect(":memory:")
    conn.execute("PRAGMA foreign_keys = ON;")
    for stmt in bundle.statements:
        conn.execute(stmt)

    # Verify tables created in SQLite
    cursor = conn.cursor()
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name;")
    tables = [row[0] for row in cursor.fetchall()]
    for rel_name in bundle.table_order:
        assert rel_name in tables

    conn.close()


from hypothesis import given, strategies as st, settings


@settings(max_examples=1000)
@given(st.text())
def test_hypothesis_fuzz_identifier_sanitization(text: str) -> None:
    """
    For ANY arbitrary input string:
    Either _sanitize_sql_ident raises ValueError, or the returned string:
    - is strictly lowercase ASCII matching ^[a-z_][a-z0-9_]{0,62}$
    - has length between 1 and 63 inclusive
    - contains NO whitespace, semicolons, comments, quotes, or special characters.
    """
    try:
        ident = _sanitize_sql_ident(text)
        assert re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", ident) is not None
        assert 1 <= len(ident) <= 63
        assert ";" not in ident
        assert "--" not in ident
        assert "/*" not in ident
        assert "'" not in ident
        assert '"' not in ident
    except ValueError as e:
        assert "Unsupported SQL identifier" in str(e)


@settings(max_examples=1000)
@given(st.text(), st.sampled_from(["postgres", "mssql", "mysql"]))
def test_hypothesis_fuzz_column_type_allowlist(raw_type: str, dialect: str) -> None:
    """
    For ANY arbitrary raw type string:
    Either _infer_sql_column_type raises ValueError, or the returned type string:
    - contains NO semicolons
    - contains NO comments (-- or /*)
    - contains NO quotes or parentheses outside permitted sized types
    """
    try:
        sql_t = _infer_sql_column_type("col", dialect, {"col": raw_type})  # type: ignore
        assert ";" not in sql_t
        assert "--" not in sql_t
        assert "/*" not in sql_t
        assert "'" not in sql_t
        assert '"' not in sql_t
        assert "`" not in sql_t
    except ValueError as e:
        assert "Unsupported explicit SQL column type" in str(e)
