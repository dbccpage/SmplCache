# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Read-only recursive CTE admission with an unconditional reread boundary."""

from __future__ import annotations

from dataclasses import dataclass

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from smplcache.smplcache import Certificate, Decision, DecisionKind, WriteEvent


@dataclass(frozen=True)
class RecursiveShape:
    sql: str
    dialect: str
    name: str = "recursive_shape"

    def certify(self, event: WriteEvent) -> Decision:
        cert = Certificate(
            self.name,
            str(event.event_id),
            event.relation,
            DecisionKind.INVALIDATE,
            "",
            boundary_clock=event.boundary_clock,
            operation=event.operation,
            old_image_complete=bool(event.old_image_complete),
            new_image_complete=bool(event.new_image_complete),
            changed_cols_complete=bool(event.changed_cols_complete),
        )
        return Decision.invalidate("recursive_cte_reread", cert)


@dataclass(frozen=True)
class RecursiveExtractorResult:
    is_supported: bool
    reason: str = ""
    shape: RecursiveShape | None = None


def parse_recursive_sql(
    sql: str, *, dialect: str = "postgres", name: str = "recursive_shape"
) -> RecursiveExtractorResult:
    from smplcache.extractor import _has_sql_comment_outside_strings

    dialect = "tsql" if dialect == "mssql" else dialect
    allowed = {
        exp.Select,
        exp.From,
        exp.Table,
        exp.TableAlias,
        exp.With,
        exp.CTE,
        exp.Union,
        exp.Join,
        exp.Column,
        exp.Identifier,
        exp.Literal,
        exp.Alias,
        exp.Where,
        exp.EQ,
        exp.NEQ,
        exp.And,
        exp.Or,
        exp.Is,
        exp.Null,
        exp.Add,
        exp.Sub,
        exp.LT,
        exp.LTE,
        exp.GT,
        exp.GTE,
        exp.Neg,
        exp.Paren,
        exp.Star,
        exp.Sum,
        exp.Count,
    }
    try:
        if not isinstance(sql, str) or not sql.strip():
            raise ValueError("EmptyStatement")
        if _has_sql_comment_outside_strings(sql):
            raise ValueError("Comment")
        statements = sqlglot.parse(
            sql, read=dialect, error_level=sqlglot.ErrorLevel.RAISE
        )
        if len(statements) != 1 or type(statements[0]) is not exp.Select:
            raise ValueError("recursive_single_select_required")
        root = statements[0]
        assert isinstance(root, exp.Select)
        for node in root.walk():
            if type(node) not in allowed or node.comments:
                raise ValueError("recursive_node_not_admitted:" + type(node).__name__)
            if type(node) is exp.Identifier and node.quoted:
                raise ValueError("QuotedIdentifier")
            if type(node) is exp.Literal and not node.is_int:
                raise ValueError("recursive_integer_literal_required")
            if type(node) is exp.Select and any(
                v
                for k, v in node.args.items()
                if k not in {"expressions", "from", "from_", "where", "joins", "with_"}
            ):
                raise ValueError("recursive_select_modifier_not_admitted")
            if type(node) is exp.Table and (
                type(node.this) is not exp.Identifier
                or any(
                    v for k, v in node.args.items() if k not in {"this", "db", "alias"}
                )
            ):
                raise ValueError("recursive_table_not_admitted")
            if type(node) is exp.Join and (
                node.args.get("side")
                or node.args.get("kind") not in (None, "INNER")
                or not node.args.get("on")
            ):
                raise ValueError("recursive_inner_join_required")
        with_ = root.args.get("with_")
        if type(with_) is not exp.With or len(with_.expressions) != 1:
            raise ValueError("recursive_one_cte_required")
        if any(
            v for k, v in with_.args.items() if k not in {"expressions", "recursive"}
        ):
            raise ValueError("recursive_with_modifier_not_admitted")
        cte = with_.expressions[0]
        if any(v for k, v in cte.args.items() if k not in {"this", "alias"}):
            raise ValueError("recursive_cte_modifier_not_admitted")
        body = cte.this
        if (
            type(body) is not exp.Union
            or body.args.get("distinct") is not False
            or any(
                v
                for k, v in body.args.items()
                if k not in {"this", "expression", "distinct"}
            )
        ):
            raise ValueError("recursive_anchor_union_all_required")
        if type(body.this) is not exp.Select or type(body.expression) is not exp.Select:
            raise ValueError("recursive_two_select_members_required")
        cte_name = cte.alias.lower()
        if not cte_name:
            raise ValueError("recursive_cte_name_required")

        def references(node: exp.Expression) -> int:
            return sum(
                1
                for t in node.find_all(exp.Table)
                if not t.db and t.name.lower() == cte_name
            )

        outer = root.copy()
        outer.set("with_", None)
        if (
            references(body.this) != 0
            or references(body.expression) != 1
            or references(outer) != 1
        ):
            raise ValueError("recursive_self_reference_required")
        if (
            len(list(root.find_all(exp.With))) != 1
            or len(list(root.find_all(exp.Select))) != 3
        ):
            raise ValueError("recursive_nested_scope_not_admitted")
        if dialect == "postgres" and not with_.args.get("recursive"):
            raise ValueError("recursive_keyword_required")
        return RecursiveExtractorResult(
            True, shape=RecursiveShape(root.sql(dialect=dialect), dialect, name)
        )
    except (SqlglotError, TypeError, ValueError) as exc:
        return RecursiveExtractorResult(False, str(exc))
