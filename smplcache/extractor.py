# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""
AST allowlist SQL extractor for SmplCache (Upgrade 1a).

Parses SQL with `sqlglot` (dialect configurable: postgres, tsql, sqlite),
requires a single `Select` statement, walks the AST against an explicit
node-type allowlist, resolves schema qualifiers and table aliases, normalizes
identifier case, and returns a typed `QueryShape` or an explicit `unsupported`
reason.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
import re
from typing import Any, Callable, Iterable, Mapping

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from smplcache.join import JoinClause, JoinType, MultiTableJoinShape
from smplcache.context import ContextParam, rewrite_session_parameters
from smplcache.rewrites import inline_ctes
from smplcache.stateful_spec import AGGREGATE_VALUE, OrderTerm, TopKSpec
from smplcache.normal_forms import (
    ForeignKeySpec,
    extract_schema_foreign_keys,
    extract_schema_primary_keys,
)
from smplcache.smplcache import AggFn, Predicate, QueryShape, normalize_relation
from smplcache.predicates import (
    AggregateFilter,
    And,
    Or,
    Not,
    Cmp,
    In,
    NotIn,
    Between,
    Like,
    ILike,
    IsNull,
    IsNotNull,
    Constant,
    Expr,
)

ALLOWED_AST_NODE_TYPES = {
    exp.Select,
    exp.From,
    exp.Table,
    exp.TableAlias,
    exp.Where,
    exp.Group,
    exp.Identifier,
    exp.Alias,
    exp.Paren,
    exp.Column,
    exp.Literal,
    exp.Neg,
    exp.EQ,
    exp.NEQ,
    exp.GT,
    exp.GTE,
    exp.LT,
    exp.LTE,
    exp.And,
    exp.Sum,
    exp.Count,
    exp.Avg,
    exp.Min,
    exp.Max,
    exp.Star,
}

ALLOWED_JOIN_AST_NODE_TYPES = (ALLOWED_AST_NODE_TYPES - {exp.Min, exp.Max}) | {exp.Join}

# The join extractor retains its original, independently checked predicate fragment.
ALLOWED_AST_NODE_TYPES |= {
    exp.Or,
    exp.Not,
    exp.In,
    exp.Between,
    exp.Like,
    exp.ILike,
    exp.Escape,
    exp.Is,
    exp.Null,
    exp.Boolean,
    exp.Cast,
    exp.DataType,
    exp.Case,
    exp.If,
    exp.Filter,
    exp.Placeholder,
    exp.Having,
    exp.Distinct,
    exp.Order,
    exp.Ordered,
    exp.Limit,
}

COMPARISON_NODE_TYPES = (
    exp.EQ,
    exp.NEQ,
    exp.GT,
    exp.GTE,
    exp.LT,
    exp.LTE,
)

FLIP_OP: dict[str, str] = {
    "=": "=",
    "!=": "!=",
    ">": "<",
    ">=": "<=",
    "<": ">",
    "<=": ">=",
}


@dataclass
class ExtractorResult:
    is_supported: bool
    relation: str = ""
    predicate_cols: set[str] = field(default_factory=set)
    aggregate_cols: set[str] = field(default_factory=set)
    group_cols: set[str] = field(default_factory=set)
    projection_cols: set[str] = field(default_factory=set)
    join_cols: set[str] = field(default_factory=set)
    reason: str = ""
    shape: QueryShape | None = None


def _has_sql_comment_outside_strings(sql: str) -> bool:
    stripped = re.sub(r"'(?:''|[^'])*'", "''", sql)
    return "--" in stripped or "/*" in stripped or "*/" in stripped


def _extract_literal_value(node: Any) -> tuple[bool, Any, str]:
    if type(node) is exp.Placeholder and isinstance(
        node.meta.get("smpl_context_param"), ContextParam
    ):
        return True, node.meta["smpl_context_param"], ""
    if type(node) is exp.Null:
        return True, None, ""
    if type(node) is exp.Boolean:
        return True, bool(node.this), ""
    if type(node) is exp.Cast:
        target = node.args.get("to")
        if type(target) is not exp.DataType or target.args.get("expressions"):
            return False, None, "cast_semantics_unverified"
        dtype = str(target.this).rsplit(".", 1)[-1]
        ok, value, _ = _extract_literal_value(node.this)
        widths = {"SMALLINT": 16, "INT": 32, "BIGINT": 64}
        if ok and type(value) is int and dtype in widths:
            width = widths[dtype]
            if -(2 ** (width - 1)) <= value < 2 ** (width - 1):
                return True, value, ""
        return False, None, "cast_semantics_unverified"
    if type(node) is exp.Neg:
        inner = node.this
        if type(inner) is not exp.Literal or not inner.is_number:
            return False, None, "Neg"
        raw_num = str(inner.this)
        try:
            if "." in raw_num or "e" in raw_num.lower():
                return True, Decimal(raw_num).copy_negate(), ""
            return True, -int(raw_num), ""
        except (ValueError, InvalidOperation):
            return False, None, "Literal"

    if type(node) is exp.Literal:
        if node.is_string:
            return True, str(node.this), ""
        if node.is_number:
            raw_num = str(node.this)
            try:
                if "." in raw_num or "e" in raw_num.lower():
                    return True, Decimal(raw_num), ""
                return True, int(raw_num), ""
            except (ValueError, InvalidOperation):
                return False, None, "Literal"

    return False, None, type(node).__name__


def _parse_predicate(
    node: Any,
    resolve: Callable[[exp.Column], tuple[bool, str, str]],
    *,
    dialect: str,
    text_profile: str | None,
) -> Expr:
    def recurse(child: Any) -> Expr:
        return _parse_predicate(
            child, resolve, dialect=dialect, text_profile=text_profile
        )

    def column(child: Any) -> str:
        if type(child) is not exp.Column:
            raise ValueError("predicate_operand_not_column")
        ok, name, error = resolve(child)
        if not ok:
            raise ValueError(error)
        return name

    def literal(child: Any) -> Any:
        while type(child) is exp.Paren:
            child = child.this
        ok, value, error = _extract_literal_value(child)
        if not ok:
            raise ValueError(error)
        return value

    while type(node) is exp.Paren:
        node = node.this
    if type(node) in (exp.And, exp.Or):
        return (And if type(node) is exp.And else Or)(
            recurse(node.left), recurse(node.right)
        )
    if type(node) is exp.Not:
        child = recurse(node.this)
        if type(child) is In:
            return NotIn(child.col, child.literals)
        if type(child) is IsNull:
            return IsNotNull(child.col)
        return Not(child)
    if isinstance(node, COMPARISON_NODE_TYPES):
        left, right = node.left, node.right
        while type(left) is exp.Paren:
            left = left.this
        while type(right) is exp.Paren:
            right = right.this
        op = _comparison_op_symbol(node)
        if type(left) is exp.Column:
            return Cmp(column(left), op, literal(right))
        if type(right) is exp.Column:
            return Cmp(column(right), FLIP_OP[op], literal(left))
        raise ValueError("NonColumnComparison")
    if type(node) is exp.In:
        if any(v for k, v in node.args.items() if k not in ("this", "expressions")):
            raise ValueError("in_subquery_not_admitted")
        return In(column(node.this), tuple(literal(x) for x in node.expressions))
    if type(node) is exp.Between:
        if node.args.get("symmetric"):
            raise ValueError("between_symmetric_not_admitted")
        return Between(
            column(node.this),
            literal(node.args.get("low")),
            literal(node.args.get("high")),
        )
    if type(node) is exp.Is:
        if type(node.expression) is not exp.Null:
            raise ValueError("is_operand_not_null")
        return (IsNotNull if node.args.get("negate") else IsNull)(column(node.this))
    if type(node) in (exp.Like, exp.ILike, exp.Escape):
        if text_profile not in ("ascii_binary", "ascii_ci"):
            raise ValueError("text_collation_unverified")
        escape = "\\" if dialect == "postgres" else ""
        if type(node) is exp.Escape:
            escape = literal(node.expression)
            node = node.this
        if type(node) not in (exp.Like, exp.ILike):
            raise ValueError("escape_operand_not_like")
        pattern = literal(node.expression)
        if not isinstance(pattern, str) or (dialect == "tsql" and "[" in pattern):
            raise ValueError("like_pattern_outside_profile")
        if type(node) is exp.ILike and dialect == "tsql":
            raise ValueError("ilike_not_native_tsql")
        if any(
            v for k, v in node.args.items() if k not in ("this", "expression", "negate")
        ):
            raise ValueError("like_modifier_not_admitted")
        cls = ILike if type(node) is exp.ILike or text_profile == "ascii_ci" else Like
        match = cls(column(node.this), pattern, escape)
        return Not(match) if node.args.get("negate") else match
    if type(node) is exp.Boolean:
        return Constant(bool(node.this))
    if type(node) is exp.Null:
        return Constant(None)
    raise ValueError(type(node).__name__)


def _comparison_op_symbol(node: exp.Expression) -> str:
    if type(node) is exp.EQ:
        return "="
    if type(node) is exp.NEQ:
        return "!="
    if type(node) is exp.GT:
        return ">"
    if type(node) is exp.GTE:
        return ">="
    if type(node) is exp.LT:
        return "<"
    if type(node) is exp.LTE:
        return "<="
    raise ValueError(f"Unsupported comparison node: {type(node).__name__}")


def _parse_having(
    node: exp.Expression,
    selected_aggregate: exp.Expression,
    *,
    dialect: str,
    text_profile: str | None,
) -> Predicate:
    def params(tree: exp.Expression) -> list[Any]:
        return [
            n.meta.get("smpl_context_param")
            for n in tree.walk()
            if type(n) is exp.Placeholder
        ]

    def replace_aggregate(child: exp.Expression) -> exp.Expression:
        if isinstance(child, exp.AggFunc) or type(child) is exp.Filter:
            if child != selected_aggregate or params(child) != params(
                selected_aggregate
            ):
                raise ValueError("having_aggregate_not_maintained")
            column = exp.column(AGGREGATE_VALUE)
            column.meta["smpl_having_value"] = True
            return column
        return child

    def resolve(column: exp.Column) -> tuple[bool, str, str]:
        if column.meta.get("smpl_having_value"):
            return True, AGGREGATE_VALUE, ""
        return False, "", "having_aggregate_not_maintained"

    rewritten = node.transform(replace_aggregate)
    return Predicate(
        expression=_parse_predicate(
            rewritten, resolve, dialect=dialect, text_profile=text_profile
        )
    )


def _resolve_schema_columns(
    schema: Mapping[str, Any] | Iterable[str] | None,
    relation: str,
) -> list[str] | None:
    if schema is None:
        return None
    if isinstance(schema, Mapping):
        lower_map = {str(k).lower(): v for k, v in schema.items()}
        if relation in lower_map:
            entry = lower_map[relation]
            if isinstance(entry, Mapping):
                cols_obj = entry.get("columns", entry)
                if isinstance(cols_obj, Mapping):
                    return [str(c).lower() for c in cols_obj.keys()]
                if isinstance(cols_obj, Iterable) and not isinstance(
                    cols_obj, (str, bytes)
                ):
                    return [str(c).lower() for c in cols_obj]
            elif isinstance(entry, Iterable) and not isinstance(entry, (str, bytes)):
                return [str(c).lower() for c in entry]
            return None
        # Fallback if `schema` is directly a mapping of column_name -> col_spec
        if (
            all(isinstance(v, (str, Mapping)) for v in lower_map.values())
            and relation not in lower_map
        ):
            return None
        return None
    if isinstance(schema, Iterable) and not isinstance(schema, (str, bytes)):
        cols = [str(c).lower() for c in schema]
        return cols if cols else None
    return None


def parse_sql(
    sql: str,
    *,
    dialect: str = "postgres",
    schema: Mapping[str, Any] | Iterable[str] | None = None,
    name: str = "extracted_shape",
    security_cols: Iterable[str] = (),
    allow_extremum: bool = False,
    text_profile: str | None = None,
    context_bindings: Mapping[str, str] | None = None,
    unique_key: Iterable[str] = (),
    topk_buffer: int | None = None,
) -> ExtractorResult:
    if not sql or not isinstance(sql, str) or not sql.strip():
        return ExtractorResult(False, reason="EmptyStatement")

    if _has_sql_comment_outside_strings(sql):
        return ExtractorResult(False, reason="Comment")

    try:
        statements = sqlglot.parse(
            sql, read=dialect, error_level=sqlglot.ErrorLevel.RAISE
        )
    except SqlglotError as exc:
        return ExtractorResult(False, reason=f"ParseError: {exc}")

    if len(statements) != 1:
        return ExtractorResult(False, reason="MultiStatement")

    stmt = statements[0]
    if stmt is None:
        return ExtractorResult(False, reason="EmptyStatement")

    if type(stmt) is not exp.Select:
        return ExtractorResult(False, reason=type(stmt).__name__)

    stmt = rewrite_session_parameters(stmt, dialect, sql)
    try:
        stmt = inline_ctes(stmt)
    except (ValueError, TypeError) as exc:
        return ExtractorResult(False, reason=str(exc))

    # Check disallowed Select-level clauses first so specific clause names are reported
    allowed_select_args = {
        "expressions",
        "from",
        "from_",
        "where",
        "group",
        "having",
        "order",
        "limit",
    }
    for arg_key, arg_val in stmt.args.items():
        if arg_key not in allowed_select_args and arg_val:
            if isinstance(arg_val, list) and arg_val:
                return ExtractorResult(False, reason=type(arg_val[0]).__name__)
            if isinstance(arg_val, exp.Expression):
                return ExtractorResult(False, reason=type(arg_val).__name__)
            return ExtractorResult(False, reason=str(arg_key))

    # Walk the entire AST against the strict node allowlist
    for node in stmt.walk():
        if getattr(node, "comments", None):
            return ExtractorResult(False, reason="Comment")
        if type(node) not in ALLOWED_AST_NODE_TYPES:
            return ExtractorResult(False, reason=type(node).__name__)
        if type(node) is exp.Placeholder and not isinstance(
            node.meta.get("smpl_context_param"), ContextParam
        ):
            return ExtractorResult(False, reason="UnboundParameter")
        if type(node) is exp.Identifier and node.quoted:
            return ExtractorResult(False, reason="QuotedIdentifier")
        if type(node) is exp.Neg:
            if type(node.this) is not exp.Literal or not node.this.is_number:
                return ExtractorResult(False, reason="Neg")

    from_clause = stmt.args.get("from") or stmt.args.get("from_")
    if from_clause is None or type(from_clause) is not exp.From:
        return ExtractorResult(False, reason="MissingFrom")

    if any(k != "this" and v for k, v in from_clause.args.items()):
        return ExtractorResult(False, reason="FromClauseModifier")

    table_node = from_clause.this
    if type(table_node) is not exp.Table:
        return ExtractorResult(
            False,
            reason=type(table_node).__name__ if table_node else "MissingTable",
        )

    for disallowed_tbl_arg in ("catalog", "joins", "pivots", "hints", "when", "sample"):
        if table_node.args.get(disallowed_tbl_arg):
            return ExtractorResult(False, reason=disallowed_tbl_arg)

    if not table_node.name:
        return ExtractorResult(False, reason="MissingTableName")

    raw_table = table_node.name.lower()
    schema_name = table_node.db.lower() if table_node.db else ""
    alias_name = ""
    alias_node = table_node.args.get("alias")
    if alias_node is not None:
        if type(alias_node) is exp.TableAlias:
            if alias_node.args.get("columns"):
                return ExtractorResult(False, reason="TableAliasColumns")
            alias_name = alias_node.name.lower()
        elif type(alias_node) is exp.Identifier:
            alias_name = alias_node.name.lower()
        else:
            return ExtractorResult(False, reason=type(alias_node).__name__)

    allowed_qualifiers = {raw_table}
    if alias_name:
        allowed_qualifiers.add(alias_name)

    def resolve_column(col_node: exp.Column) -> tuple[bool, str, str]:
        if col_node.args.get("catalog"):
            return False, "", "CatalogQualifier"
        if col_node.args.get("db"):
            col_db = col_node.db.lower()
            if not schema_name or col_db != schema_name:
                return False, "", "UnknownSchemaQualifier"
        if col_node.table:
            col_tbl = col_node.table.lower()
            if col_tbl not in allowed_qualifiers:
                return False, "", "UnknownTableQualifier"
        if type(col_node.this) is exp.Identifier:
            return True, col_node.this.name.lower(), ""
        return False, "", type(col_node.this).__name__

    if not stmt.expressions:
        return ExtractorResult(False, reason="EmptySelect")

    agg_fn: AggFn | None = None
    agg_col: str | None = None
    projection_cols: list[str] = []
    aggregate_filter: AggregateFilter | None = None
    count_distinct = False
    selected_aggregate: exp.Expression | None = None

    for expr in stmt.expressions:
        target = expr.this if type(expr) is exp.Alias else expr
        original_target = target
        filter_pred: Predicate | None = None
        if type(target) is exp.Filter:
            if dialect == "tsql":
                return ExtractorResult(False, reason="filter_not_native_tsql")
            clause = target.expression
            if type(clause) is not exp.Where:
                return ExtractorResult(False, reason="filter_not_where")
            try:
                filter_pred = Predicate(
                    expression=_parse_predicate(
                        clause.this,
                        resolve_column,
                        dialect=dialect,
                        text_profile=text_profile,
                    )
                )
            except (ValueError, TypeError) as exc:
                return ExtractorResult(False, reason=str(exc))
            target = target.this
            if type(target) not in (exp.Sum, exp.Count, exp.Avg):
                return ExtractorResult(False, reason="filter_aggregate_not_admitted")

        if type(target) is exp.Star or (
            type(target) is exp.Column and type(target.this) is exp.Star
        ):
            if type(target) is exp.Column and target.table:
                if target.table.lower() not in allowed_qualifiers:
                    return ExtractorResult(False, reason="UnknownTableQualifier")
            schema_cols = _resolve_schema_columns(schema, raw_table)
            if not schema_cols:
                return ExtractorResult(False, reason="Star")
            for sc in schema_cols:
                projection_cols.append(sc)
        elif type(target) is exp.Column:
            ok, c_name, err = resolve_column(target)
            if not ok:
                return ExtractorResult(False, reason=err)
            projection_cols.append(c_name)
        elif type(target) in (exp.Sum, exp.Count, exp.Avg, exp.Min, exp.Max):
            if agg_fn is not None:
                return ExtractorResult(False, reason="MultipleAggregates")
            if any(
                k not in ("this", "expressions", "big_int") and v
                for k, v in target.args.items()
            ):
                return ExtractorResult(False, reason="AggregateModifier")
            if target.args.get("expressions"):
                return ExtractorResult(False, reason="AggregateArguments")

            selected_aggregate = original_target

            inner = target.this
            if type(inner) is exp.Distinct:
                if (
                    type(target) is not exp.Count
                    or len(inner.expressions) != 1
                    or type(inner.expressions[0]) is not exp.Column
                    or any(v for k, v in inner.args.items() if k != "expressions")
                ):
                    return ExtractorResult(
                        False, reason="distinct_aggregate_not_admitted"
                    )
                count_distinct = True
                inner = inner.expressions[0]
            conditional_literal = False
            conditional_value: Any = None
            if type(inner) is exp.Case:
                arms = inner.args.get("ifs") or []
                default = inner.args.get("default")
                if (
                    filter_pred is not None
                    or inner.this is not None
                    or len(arms) != 1
                    or type(arms[0]) is not exp.If
                ):
                    return ExtractorResult(
                        False, reason="conditional_aggregate_not_admitted"
                    )
                arm = arms[0]
                try:
                    condition = Predicate(
                        expression=_parse_predicate(
                            arm.this,
                            resolve_column,
                            dialect=dialect,
                            text_profile=text_profile,
                        )
                    )
                except (ValueError, TypeError) as exc:
                    return ExtractorResult(False, reason=str(exc))
                then = arm.args.get("true")
                if type(target) is exp.Sum:
                    ok, zero, _ = _extract_literal_value(default)
                    if not ok or type(zero) is not int or zero != 0:
                        return ExtractorResult(
                            False, reason="sum_case_requires_else_zero"
                        )
                    if type(then) is not exp.Column:
                        ok, conditional_value, _ = _extract_literal_value(then)
                        if not ok or type(conditional_value) not in (int, Decimal):
                            return ExtractorResult(
                                False, reason="case_value_not_exact_numeric"
                            )
                        conditional_literal = True
                elif type(target) is exp.Count:
                    ok, one, _ = _extract_literal_value(then)
                    if (
                        not ok
                        or type(one) is not int
                        or one != 1
                        or (default is not None and type(default) is not exp.Null)
                    ):
                        return ExtractorResult(
                            False, reason="count_case_requires_one_and_null"
                        )
                    conditional_literal, conditional_value = True, 1
                else:
                    return ExtractorResult(
                        False, reason="conditional_aggregate_not_admitted"
                    )
                aggregate_filter = AggregateFilter(
                    condition,
                    conditional_literal,
                    conditional_value,
                    type(target) is exp.Sum,
                )
                inner = then
            if conditional_literal:
                agg_fn = "sum" if type(target) is exp.Sum else "count"
                agg_col = None
            elif type(target) is exp.Count and type(inner) is exp.Star:
                agg_fn = "count_star"
                agg_col = None
            elif type(inner) is exp.Column:
                ok, c_name, err = resolve_column(inner)
                if not ok:
                    return ExtractorResult(False, reason=err)
                agg_col = c_name
                if type(target) is exp.Sum:
                    agg_fn = "sum"
                elif type(target) is exp.Count:
                    agg_fn = "count"
                elif type(target) is exp.Avg:
                    agg_fn = "avg"
                elif type(target) is exp.Min:
                    agg_fn = "min"
                else:
                    agg_fn = "max"
            else:
                return ExtractorResult(
                    False,
                    reason=type(inner).__name__ if inner else "EmptyAggregate",
                )
        else:
            return ExtractorResult(False, reason=type(target).__name__)
        if filter_pred is not None:
            is_star = agg_fn == "count_star"
            aggregate_filter = AggregateFilter(
                filter_pred, is_star, 1 if is_star else None
            )
            if is_star:
                agg_fn = "count"

    group_cols_list: list[str] = []
    group_node = stmt.args.get("group")
    if group_node is not None:
        if any(k != "expressions" and v for k, v in group_node.args.items()):
            return ExtractorResult(False, reason="GroupModifier")
        if not group_node.expressions:
            return ExtractorResult(False, reason="EmptyGroup")
        for g_expr in group_node.expressions:
            if type(g_expr) is not exp.Column:
                return ExtractorResult(False, reason=type(g_expr).__name__)
            ok, c_name, err = resolve_column(g_expr)
            if not ok:
                return ExtractorResult(False, reason=err)
            if c_name not in group_cols_list:
                group_cols_list.append(c_name)

    if group_cols_list and agg_fn is None:
        return ExtractorResult(False, reason="GroupWithoutAggregate")

    if agg_fn is not None and not (set(projection_cols) <= set(group_cols_list)):
        return ExtractorResult(False, reason="UngroupedProjectionInAggregate")

    where_node = stmt.args.get("where")
    try:
        pred = (
            Predicate(
                expression=_parse_predicate(
                    where_node.this,
                    resolve_column,
                    dialect=dialect,
                    text_profile=text_profile,
                )
            )
            if where_node is not None
            else Predicate()
        )
    except (ValueError, TypeError) as exc:
        return ExtractorResult(False, reason=str(exc))
    having: Predicate | None = None
    if stmt.args.get("having") is not None:
        if selected_aggregate is None:
            return ExtractorResult(False, reason="having_requires_aggregate")
        if agg_fn in ("min", "max"):
            return ExtractorResult(False, reason="having_extremum_not_admitted")
        if agg_fn == "avg":
            return ExtractorResult(
                False, reason="having_avg_rounding_profile_unverified"
            )
        try:
            having = _parse_having(
                stmt.args["having"].this,
                selected_aggregate,
                dialect=dialect,
                text_profile=text_profile,
            )
        except (ValueError, TypeError) as exc:
            return ExtractorResult(False, reason=str(exc))
    topk = None
    order_node, limit_node = stmt.args.get("order"), stmt.args.get("limit")
    if order_node is not None or limit_node is not None:
        if any(type(expr) is exp.Alias for expr in stmt.expressions):
            return ExtractorResult(False, reason="topk_projection_alias_not_admitted")
        if order_node is None or limit_node is None:
            return ExtractorResult(False, reason="topk_order_and_limit_required")
        if agg_fn is not None or group_cols_list or having is not None:
            return ExtractorResult(False, reason="topk_aggregate_not_admitted")
        # TSQL supports TOP; sqlglot also accepts non-native LIMIT/NULLS syntax.
        if dialect == "tsql":
            if not limit_node.meta.get("top"):
                return ExtractorResult(False, reason="topk_limit_not_native_tsql")
            tokens = sqlglot.Dialect.get_or_raise(dialect).tokenize(sql)
            if any(
                a.text.upper() == "NULLS"
                and str(a.token_type).endswith(".VAR")
                and b.text.upper() in ("FIRST", "LAST")
                for a, b in zip(tokens, tokens[1:])
            ):
                return ExtractorResult(False, reason="topk_null_order_not_native_tsql")
        if any(v for k, v in limit_node.args.items() if k != "expression"):
            return ExtractorResult(False, reason="topk_limit_modifier")
        if any(v for k, v in order_node.args.items() if k != "expressions"):
            return ExtractorResult(False, reason="topk_order_modifier")
        ok, limit, _ = _extract_literal_value(limit_node.expression)
        if not ok or type(limit) is not int or limit < 1:
            return ExtractorResult(False, reason="topk_limit_not_positive_integer")
        terms = []
        for term in order_node.expressions:
            if type(term) is not exp.Ordered or type(term.this) is not exp.Column:
                return ExtractorResult(
                    False, reason="topk_order_expression_not_admitted"
                )
            if any(
                v
                for k, v in term.args.items()
                if k not in ("this", "desc", "nulls_first")
            ):
                return ExtractorResult(False, reason="topk_order_modifier")
            ok, col, err = resolve_column(term.this)
            if not ok:
                return ExtractorResult(False, reason=err)
            terms.append(
                OrderTerm(
                    col, bool(term.args.get("desc")), bool(term.args.get("nulls_first"))
                )
            )
        try:
            topk = TopKSpec(
                tuple(projection_cols),
                tuple(terms),
                tuple(unique_key),
                limit,
                limit if topk_buffer is None else topk_buffer,
                text_profile,
            )
        except (TypeError, ValueError) as exc:
            return ExtractorResult(False, reason=str(exc))
    is_extremum = agg_fn in ("min", "max")
    supported = (not is_extremum) or bool(allow_extremum)
    reason = (
        "min_max_requires_auxiliary_state"
        if (is_extremum and not allow_extremum)
        else ""
    )
    shape = QueryShape(
        relation=f"{schema_name}.{raw_table}" if schema_name else raw_table,
        agg_fn=agg_fn,
        agg_col=agg_col,
        group_cols=tuple(group_cols_list),
        predicate=pred,
        aggregate_filter=aggregate_filter,
        having=having,
        count_distinct=count_distinct,
        distinct_text_profile=text_profile,
        topk=topk,
        projection_cols=frozenset(projection_cols),
        security_cols=frozenset(str(c).lower() for c in security_cols),
        context_bindings=context_bindings,
        name=name,
        is_supported=supported,
        unsupported_reason=reason,
    )

    return ExtractorResult(
        is_supported=supported,
        relation=shape.relation,
        predicate_cols=set(shape.predicate_cols),
        aggregate_cols={agg_col} if agg_col is not None else set(),
        group_cols=set(group_cols_list),
        projection_cols=set(projection_cols),
        join_cols=set(),
        reason=reason,
        shape=shape,
    )


@dataclass
class JoinExtractorResult:
    is_supported: bool
    reason: str = ""
    shape: MultiTableJoinShape | None = None


def parse_join_sql(
    sql: str,
    *,
    dialect: str = "postgres",
    name: str = "extracted_join_shape",
    security_cols: Iterable[tuple[str, str]] = (),
    primary_keys: Mapping[str, str] | None = None,
    ddl_sql: str | None = None,
    foreign_keys: Iterable[ForeignKeySpec] | None = None,
    text_profile: str | None = None,
) -> JoinExtractorResult:
    """
    AST allowlist extractor for Upgrade 3 foreign-key `INNER JOIN` and `LEFT JOIN`
    queries. Requires explicit table/alias qualification on all column references
    and `ON left.col = right.col` equijoin predicates.

    Each right join key must be the declared primary key. The default is `id`;
    pass `primary_keys` or `ddl_sql` for other names and use the same mapping
    when seeding. When `ddl_sql` or `foreign_keys` is supplied with foreign-key
    constraints, each join predicate is also checked against the declared
    `ForeignKeySpec` metadata.
    """
    if not sql or not isinstance(sql, str) or not sql.strip():
        return JoinExtractorResult(False, reason="EmptyStatement")

    if _has_sql_comment_outside_strings(sql):
        return JoinExtractorResult(False, reason="Comment")

    read_dialect = "tsql" if dialect.lower() == "mssql" else dialect
    try:
        statements = sqlglot.parse(
            sql, read=read_dialect, error_level=sqlglot.ErrorLevel.RAISE
        )
    except SqlglotError as exc:
        return JoinExtractorResult(False, reason=f"ParseError: {exc}")

    if len(statements) != 1:
        return JoinExtractorResult(False, reason="MultiStatement")

    stmt = statements[0]
    if stmt is None:
        return JoinExtractorResult(False, reason="EmptyStatement")

    if type(stmt) is not exp.Select:
        return JoinExtractorResult(False, reason=type(stmt).__name__)

    if any(
        type(n) is exp.Exists or (type(n) is exp.In and n.args.get("query") is not None)
        for n in stmt.walk()
    ):
        from smplcache.membership_extract import extract_membership

        if ddl_sql is not None or foreign_keys is not None:
            return JoinExtractorResult(
                False, reason="membership_use_explicit_primary_keys"
            )
        try:
            return JoinExtractorResult(
                True,
                shape=extract_membership(
                    stmt,
                    dialect=read_dialect,
                    name=name,
                    security_cols=security_cols,
                    primary_keys=primary_keys,
                    text_profile=text_profile,
                ),
            )
        except (ValueError, TypeError) as exc:
            return JoinExtractorResult(False, reason=str(exc))

    allowed_select_args = {
        "expressions",
        "from",
        "from_",
        "joins",
        "where",
        "group",
    }
    for arg_key, arg_val in stmt.args.items():
        if arg_key not in allowed_select_args and arg_val:
            if isinstance(arg_val, list) and arg_val:
                return JoinExtractorResult(False, reason=type(arg_val[0]).__name__)
            if isinstance(arg_val, exp.Expression):
                return JoinExtractorResult(False, reason=type(arg_val).__name__)
            return JoinExtractorResult(False, reason=str(arg_key))

    for node in stmt.walk():
        if getattr(node, "comments", None):
            return JoinExtractorResult(False, reason="Comment")
        if type(node) not in ALLOWED_JOIN_AST_NODE_TYPES:
            return JoinExtractorResult(False, reason=type(node).__name__)
        if type(node) is exp.Identifier and node.quoted:
            return JoinExtractorResult(False, reason="QuotedIdentifier")
        if type(node) is exp.Neg:
            if type(node.this) is not exp.Literal or not node.this.is_number:
                return JoinExtractorResult(False, reason="Neg")

    from_clause = stmt.args.get("from") or stmt.args.get("from_")
    if from_clause is None or type(from_clause) is not exp.From:
        return JoinExtractorResult(False, reason="MissingFrom")

    if any(k != "this" and v for k, v in from_clause.args.items()):
        return JoinExtractorResult(False, reason="FromClauseModifier")

    base_node = from_clause.this
    if type(base_node) is not exp.Table or not base_node.name:
        return JoinExtractorResult(False, reason="MissingBaseTable")

    for disallowed_tbl_arg in ("catalog", "joins", "pivots", "hints", "when", "sample"):
        if base_node.args.get(disallowed_tbl_arg):
            return JoinExtractorResult(False, reason=disallowed_tbl_arg)

    base_rel = base_node.name.lower()
    base_alias: str | None = None
    base_alias_node = base_node.args.get("alias")
    if base_alias_node is not None:
        if type(base_alias_node) is exp.TableAlias:
            if base_alias_node.args.get("columns"):
                return JoinExtractorResult(False, reason="TableAliasColumns")
            base_alias = base_alias_node.name.lower()
        elif type(base_alias_node) is exp.Identifier:
            base_alias = base_alias_node.name.lower()
        else:
            return JoinExtractorResult(False, reason=type(base_alias_node).__name__)

    base_full_rel = f"{base_node.db.lower()}.{base_rel}" if base_node.db else base_rel
    base_canonical_qual = base_alias or base_rel
    qualifier_to_canonical: dict[str, str] = {
        base_rel: base_canonical_qual,
        base_canonical_qual: base_canonical_qual,
    }
    canonical_to_relation: dict[str, str] = {
        base_canonical_qual: base_full_rel,
        base_rel: base_full_rel,
    }
    used_canonical_quals: set[str] = {base_canonical_qual}
    used_relations: set[str] = {base_rel}

    def _rel_matches(a: str, b: str) -> bool:
        na = normalize_relation(a)
        nb = normalize_relation(b)
        if na == nb:
            return True
        if ("." not in na or "." not in nb) and na.split(".")[-1] == nb.split(".")[-1]:
            return True
        return False

    ddl_pks = extract_schema_primary_keys(ddl_sql, dialect=dialect) if ddl_sql else {}
    ddl_fks = (
        list(extract_schema_foreign_keys(ddl_sql, dialect=dialect)) if ddl_sql else []
    )
    eff_fks: list[ForeignKeySpec] = ddl_fks + list(foreign_keys or ())
    pk_map: dict[str, str] = dict(ddl_pks)
    for fk in eff_fks:
        if len(fk.parent_columns) == 1:
            pk_map.setdefault(
                normalize_relation(fk.parent_table), fk.parent_columns[0].lower()
            )
    for k, v in (primary_keys or {}).items():
        pk_map[normalize_relation(k)] = v.lower()

    raw_joins = stmt.args.get("joins")
    if not raw_joins or not isinstance(raw_joins, list):
        return JoinExtractorResult(False, reason="MissingJoinClause")

    join_clauses: list[JoinClause] = []
    for j_node in raw_joins:
        if type(j_node) is not exp.Join:
            return JoinExtractorResult(False, reason=type(j_node).__name__)

        for disallowed_j_arg in (
            "using",
            "method",
            "global",
            "pivots",
            "hints",
            "when",
        ):
            if j_node.args.get(disallowed_j_arg):
                return JoinExtractorResult(False, reason=f"Join_{disallowed_j_arg}")

        side = str(j_node.side or "").upper()
        kind = str(j_node.kind or "").upper()
        if kind == "CROSS":
            return JoinExtractorResult(False, reason="CrossJoin")
        if side == "" and kind in ("", "INNER"):
            j_type: JoinType = "INNER"
        elif side == "LEFT" and kind in ("", "OUTER"):
            j_type = "LEFT"
        else:
            return JoinExtractorResult(False, reason=f"UnsupportedJoin:{side}_{kind}")

        r_node = j_node.this
        if type(r_node) is not exp.Table or not r_node.name:
            return JoinExtractorResult(False, reason="MissingJoinTable")

        for disallowed_tbl_arg in (
            "catalog",
            "joins",
            "pivots",
            "hints",
            "when",
            "sample",
        ):
            if r_node.args.get(disallowed_tbl_arg):
                return JoinExtractorResult(False, reason=disallowed_tbl_arg)

        r_rel = r_node.name.lower()
        r_alias: str | None = None
        r_alias_node = r_node.args.get("alias")
        if r_alias_node is not None:
            if type(r_alias_node) is exp.TableAlias:
                if r_alias_node.args.get("columns"):
                    return JoinExtractorResult(False, reason="TableAliasColumns")
                r_alias = r_alias_node.name.lower()
            elif type(r_alias_node) is exp.Identifier:
                r_alias = r_alias_node.name.lower()
            else:
                return JoinExtractorResult(False, reason=type(r_alias_node).__name__)

        r_canonical_qual = r_alias or r_rel
        if r_canonical_qual in used_canonical_quals:
            return JoinExtractorResult(False, reason="DuplicateJoinQualifier")
        if r_rel in used_relations:
            return JoinExtractorResult(False, reason="DuplicateJoinRelation")

        on_expr = j_node.args.get("on")
        if on_expr is None:
            return JoinExtractorResult(False, reason="MissingJoinOn")
        while type(on_expr) is exp.Paren:
            on_expr = on_expr.this
        if type(on_expr) is not exp.EQ:
            return JoinExtractorResult(False, reason="NonEquiJoin")

        on_left = on_expr.left
        on_right = on_expr.right
        while type(on_left) is exp.Paren:
            on_left = on_left.this
        while type(on_right) is exp.Paren:
            on_right = on_right.this

        if type(on_left) is not exp.Column or type(on_right) is not exp.Column:
            return JoinExtractorResult(False, reason="NonColumnJoinOn")

        if not on_left.table or not on_right.table:
            return JoinExtractorResult(False, reason="UnqualifiedJoinColumn")

        q_left = on_left.table.lower()
        c_left = (
            on_left.this.name.lower() if type(on_left.this) is exp.Identifier else ""
        )
        q_right = on_right.table.lower()
        c_right = (
            on_right.this.name.lower() if type(on_right.this) is exp.Identifier else ""
        )
        if not c_left or not c_right:
            return JoinExtractorResult(False, reason="InvalidJoinColumn")

        r_valid_quals = {r_canonical_qual, r_rel}
        if q_left in qualifier_to_canonical and q_right in r_valid_quals:
            resolved_left_qual = qualifier_to_canonical[q_left]
            resolved_left_key = c_left
            resolved_right_key = c_right
        elif q_right in qualifier_to_canonical and q_left in r_valid_quals:
            resolved_left_qual = qualifier_to_canonical[q_right]
            resolved_left_key = c_right
            resolved_right_key = c_left
        else:
            return JoinExtractorResult(False, reason="UnresolvedJoinQualifiers")

        right_relation = f"{r_node.db.lower()}.{r_rel}" if r_node.db else r_rel
        norm_right_rel = normalize_relation(right_relation)
        expected_pk = pk_map.get(norm_right_rel)
        if expected_pk is None:
            for pk_tbl, pk_col in pk_map.items():
                if _rel_matches(pk_tbl, norm_right_rel):
                    expected_pk = pk_col
                    break
        if resolved_right_key != (expected_pk or "id"):
            return JoinExtractorResult(False, reason="RightJoinKeyNotPrimaryKey")

        if eff_fks or foreign_keys is not None:
            left_rel = normalize_relation(
                canonical_to_relation.get(resolved_left_qual, resolved_left_qual)
            )
            fk_matched = any(
                (
                    _rel_matches(fk.child_table, left_rel)
                    and _rel_matches(fk.parent_table, norm_right_rel)
                    and tuple(c.lower() for c in fk.columns) == (resolved_left_key,)
                    and tuple(c.lower() for c in fk.parent_columns)
                    == (resolved_right_key,)
                )
                or (
                    _rel_matches(fk.parent_table, left_rel)
                    and _rel_matches(fk.child_table, norm_right_rel)
                    and tuple(c.lower() for c in fk.parent_columns)
                    == (resolved_left_key,)
                    and tuple(c.lower() for c in fk.columns) == (resolved_right_key,)
                )
                for fk in eff_fks
            )
            if not fk_matched:
                return JoinExtractorResult(False, reason="UndeclaredForeignKeyJoin")

        join_clauses.append(
            JoinClause(
                right_relation=right_relation,
                left_qualifier=resolved_left_qual,
                left_key=resolved_left_key,
                right_key=resolved_right_key,
                join_type=j_type,
                right_alias=r_alias or r_rel,
            )
        )
        used_canonical_quals.add(r_canonical_qual)
        used_relations.add(r_rel)
        qualifier_to_canonical[r_canonical_qual] = r_canonical_qual
        canonical_to_relation[r_canonical_qual] = right_relation
        canonical_to_relation[r_rel] = right_relation
        if r_rel not in qualifier_to_canonical:
            qualifier_to_canonical[r_rel] = r_canonical_qual

    def resolve_join_col(col_node: exp.Column) -> tuple[bool, tuple[str, str], str]:
        if col_node.args.get("catalog"):
            return False, ("", ""), "CatalogQualifier"
        if not col_node.table:
            return False, ("", ""), "UnqualifiedJoinColumn"
        raw_q = col_node.table.lower()
        if raw_q not in qualifier_to_canonical:
            return False, ("", ""), "UnknownTableQualifier"
        if type(col_node.this) is not exp.Identifier:
            return False, ("", ""), type(col_node.this).__name__
        return True, (qualifier_to_canonical[raw_q], col_node.this.name.lower()), ""

    if not stmt.expressions:
        return JoinExtractorResult(False, reason="EmptySelect")

    agg_fn: AggFn | None = None
    agg_col: tuple[str, str] | None = None
    proj_cols: list[tuple[str, str]] = []

    for expr in stmt.expressions:
        target = expr.this if type(expr) is exp.Alias else expr
        if type(target) is exp.Star or (
            type(target) is exp.Column and type(target.this) is exp.Star
        ):
            return JoinExtractorResult(False, reason="Star")
        if type(target) is exp.Column:
            ok, qc, err = resolve_join_col(target)
            if not ok:
                return JoinExtractorResult(False, reason=err)
            if qc not in proj_cols:
                proj_cols.append(qc)
        elif type(target) in (exp.Sum, exp.Count, exp.Avg):
            if agg_fn is not None:
                return JoinExtractorResult(False, reason="MultipleAggregates")
            if any(
                k not in ("this", "expressions", "big_int") and v
                for k, v in target.args.items()
            ):
                return JoinExtractorResult(False, reason="AggregateModifier")
            if target.args.get("expressions"):
                return JoinExtractorResult(False, reason="AggregateArguments")

            inner = target.this
            if type(target) is exp.Count and type(inner) is exp.Star:
                agg_fn = "count_star"
                agg_col = None
            elif type(inner) is exp.Column:
                ok, qc, err = resolve_join_col(inner)
                if not ok:
                    return JoinExtractorResult(False, reason=err)
                agg_col = qc
                if type(target) is exp.Sum:
                    agg_fn = "sum"
                elif type(target) is exp.Count:
                    agg_fn = "count"
                else:
                    agg_fn = "avg"
            else:
                return JoinExtractorResult(
                    False,
                    reason=type(inner).__name__ if inner else "EmptyAggregate",
                )
        else:
            return JoinExtractorResult(False, reason=type(target).__name__)

    group_cols_list: list[tuple[str, str]] = []
    group_node = stmt.args.get("group")
    if group_node is not None:
        if any(k != "expressions" and v for k, v in group_node.args.items()):
            return JoinExtractorResult(False, reason="GroupModifier")
        if not group_node.expressions:
            return JoinExtractorResult(False, reason="EmptyGroup")
        for g_expr in group_node.expressions:
            if type(g_expr) is not exp.Column:
                return JoinExtractorResult(False, reason=type(g_expr).__name__)
            ok, qc, err = resolve_join_col(g_expr)
            if not ok:
                return JoinExtractorResult(False, reason=err)
            if qc not in group_cols_list:
                group_cols_list.append(qc)

    if group_cols_list and agg_fn is None:
        return JoinExtractorResult(False, reason="GroupWithoutAggregate")

    if agg_fn is not None and not (set(proj_cols) <= set(group_cols_list)):
        return JoinExtractorResult(False, reason="UngroupedProjectionInAggregate")

    pred_terms: list[tuple[str, str, str, Any]] = []
    where_node = stmt.args.get("where")
    if where_node is not None:

        def parse_join_where(w_expr: Any) -> tuple[bool, str]:
            while type(w_expr) is exp.Paren:
                w_expr = w_expr.this
            if type(w_expr) is exp.And:
                ok_l, err_l = parse_join_where(w_expr.left)
                if not ok_l:
                    return False, err_l
                return parse_join_where(w_expr.right)
            if isinstance(w_expr, COMPARISON_NODE_TYPES):
                left = w_expr.left
                right = w_expr.right
                while type(left) is exp.Paren:
                    left = left.this
                while type(right) is exp.Paren:
                    right = right.this
                op_sym = _comparison_op_symbol(w_expr)

                if type(left) is exp.Column and type(right) is not exp.Column:
                    ok_c, qc, err_c = resolve_join_col(left)
                    if not ok_c:
                        return False, err_c
                    ok_lit, lit_val, err_lit = _extract_literal_value(right)
                    if not ok_lit:
                        return False, err_lit
                    pred_terms.append((qc[0], qc[1], op_sym, lit_val))
                    return True, ""
                if type(right) is exp.Column and type(left) is not exp.Column:
                    ok_c, qc, err_c = resolve_join_col(right)
                    if not ok_c:
                        return False, err_c
                    ok_lit, lit_val, err_lit = _extract_literal_value(left)
                    if not ok_lit:
                        return False, err_lit
                    pred_terms.append((qc[0], qc[1], FLIP_OP[op_sym], lit_val))
                    return True, ""
                return False, "NonLiteralWhereComparison"
            return False, type(w_expr).__name__

        ok_w, err_w = parse_join_where(where_node.this)
        if not ok_w:
            return JoinExtractorResult(False, reason=err_w)

    norm_sec = frozenset(
        (qualifier_to_canonical.get(q.lower(), q.lower()), c.lower())
        for q, c in security_cols
    )

    join_shape = MultiTableJoinShape(
        base_relation=(
            f"{base_node.db.lower()}.{base_rel}" if base_node.db else base_rel
        ),
        base_alias=base_alias or base_rel,
        joins=tuple(join_clauses),
        agg_fn=agg_fn,
        agg_col=agg_col,
        group_cols=tuple(group_cols_list),
        predicate_terms=tuple(pred_terms),
        projection_cols=tuple(proj_cols),
        security_cols=norm_sec,
        name=name,
    )
    for column in stmt.find_all(exp.Column):
        if column.catalog:
            return JoinExtractorResult(False, reason="CatalogQualifier")
        if column.db:
            qualifier = qualifier_to_canonical.get(column.table.lower(), "")
            relation = join_shape.qualifier_to_relation(qualifier)
            if "." not in relation or column.db.lower() != relation.rsplit(".", 1)[0]:
                return JoinExtractorResult(False, reason="UnknownSchemaQualifier")
    return JoinExtractorResult(is_supported=True, reason="", shape=join_shape)
