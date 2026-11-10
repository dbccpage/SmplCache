# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Scope-checked lowering of one IN/EXISTS conjunct to a counted join."""

from __future__ import annotations

from typing import Iterable, Mapping
from sqlglot import exp

from smplcache.join import JoinClause, MultiTableJoinShape
from smplcache.membership import MembershipSpec, validate_membership


def _unparen(node: exp.Expression) -> exp.Expression:
    while type(node) is exp.Paren:
        node = node.this
    return node


def _conjuncts(node: exp.Expression) -> list[exp.Expression]:
    node = _unparen(node)
    if type(node) is exp.And:
        return _conjuncts(node.this) + _conjuncts(node.expression)
    return [node]


def _where(select: exp.Select, terms: list[exp.Expression]) -> None:
    condition: exp.Expression | None = None
    for term in terms:
        condition = (
            term.copy()
            if condition is None
            else exp.And(this=condition, expression=term.copy())
        )
    select.set("where", exp.Where(this=condition) if condition is not None else None)


def extract_membership(
    stmt: exp.Select,
    *,
    dialect: str,
    name: str,
    security_cols: Iterable[tuple[str, str]],
    primary_keys: Mapping[str, str] | None,
    text_profile: str | None,
) -> MultiTableJoinShape:
    from smplcache.extractor import parse_sql

    for node in stmt.walk():
        if getattr(node, "comments", None) or (
            type(node) is exp.Identifier and node.quoted
        ):
            raise ValueError("membership_quoted_or_commented_sql")
    if stmt.args.get("joins") or stmt.args.get("with_") or stmt.args.get("with"):
        raise ValueError("membership_composition_not_admitted")
    where = stmt.args.get("where")
    if where is None:
        raise ValueError("membership_where_required")
    terms = _conjuncts(where.this)
    candidates = []
    for index, term in enumerate(terms):
        core = _unparen(term.this) if type(term) is exp.Not else term
        if type(core) is exp.Exists or (
            type(core) is exp.In and core.args.get("query") is not None
        ):
            candidates.append((index, term, core))
    if len(candidates) != 1:
        raise ValueError("membership_single_conjunct_required")
    index, term, core = candidates[0]
    is_in = type(core) is exp.In
    mode = ("NOT " if type(term) is exp.Not else "") + ("IN" if is_in else "EXISTS")
    sub = core.args.get("query") if is_in else core.this
    if type(sub) is exp.Subquery:
        if any(v for k, v in sub.args.items() if k != "this"):
            raise ValueError("membership_subquery_modifier")
        sub = sub.this
    if type(sub) is not exp.Select:
        raise ValueError("membership_select_required")
    if any(
        v
        for k, v in sub.args.items()
        if k not in ("expressions", "from", "from_", "where")
    ):
        raise ValueError("membership_right_shape_not_admitted")

    def source(select: exp.Select) -> tuple[exp.Table, str]:
        from_ = select.args.get("from_") or select.args.get("from")
        if type(from_) is not exp.From or type(from_.this) is not exp.Table:
            raise ValueError("membership_single_source_required")
        table = from_.this
        return table, (table.alias or table.name).lower()

    left_table, left_qual = source(stmt)
    right_table, right_qual = source(sub)
    if left_qual == right_qual:
        raise ValueError("membership_distinct_scopes_required")

    def owned_column(node: exp.Expression, table: exp.Table, qualifier: str) -> str:
        if type(node) is not exp.Column or type(node.this) is not exp.Identifier:
            raise ValueError("membership_key_must_be_column")
        if (
            node.catalog
            or (node.db and node.db.lower() != table.db.lower())
            or (node.table and node.table.lower() != qualifier)
        ):
            raise ValueError("membership_unknown_qualifier")
        return node.name.lower()

    right_terms = _conjuncts(sub.args["where"].this) if sub.args.get("where") else []
    correlations: list[tuple[int, str, str]] = []
    for pos, cond in enumerate(right_terms):
        if (
            type(cond) is exp.EQ
            and type(cond.this) is exp.Column
            and type(cond.expression) is exp.Column
        ):
            a, b = cond.this, cond.expression
            if a.table.lower() == right_qual and b.table.lower() == left_qual:
                a, b = b, a
            if a.table.lower() == left_qual and b.table.lower() == right_qual:
                correlations.append(
                    (
                        pos,
                        owned_column(a, left_table, left_qual),
                        owned_column(b, right_table, right_qual),
                    )
                )
    uncorrelated = False
    if is_in:
        if (
            correlations
            or len(sub.expressions) != 1
            or any(v for k, v in core.args.items() if k not in ("this", "query"))
        ):
            raise ValueError("membership_in_shape_not_admitted")
        left_key = owned_column(core.this, left_table, left_qual)
        right_key = owned_column(sub.expressions[0], right_table, right_qual)
    else:
        if len(sub.expressions) != 1 or not (
            type(sub.expressions[0]) is exp.Star
            or (type(sub.expressions[0]) is exp.Literal and sub.expressions[0].is_int)
        ):
            raise ValueError("membership_exists_projection_not_admitted")
        if len(correlations) > 1:
            raise ValueError("membership_single_equality_required")
        if correlations:
            pos, left_key, right_key = correlations[0]
            right_terms.pop(pos)
        else:
            uncorrelated = True

            def pk(table: exp.Table) -> str:
                rel = f"{table.db}.{table.name}" if table.db else table.name
                return (primary_keys or {}).get(rel.lower(), "id").lower()

            left_key, right_key = pk(left_table), pk(right_table)

    outer = stmt.copy()
    _where(outer, [t for i, t in enumerate(terms) if i != index])
    inner = sub.copy()
    inner.set("expressions", [exp.Count(this=exp.Star())])
    _where(inner, right_terms)
    left = parse_sql(
        outer.sql(dialect=dialect),
        dialect=dialect,
        name=name,
        text_profile=text_profile,
    )
    right = parse_sql(
        inner.sql(dialect=dialect), dialect=dialect, text_profile=text_profile
    )
    if not left.is_supported or left.shape is None:
        raise ValueError("membership_left:" + left.reason)
    if not right.is_supported or right.shape is None:
        raise ValueError("membership_right:" + right.reason)
    l, r = left.shape, right.shape
    if l.context_keys or r.context_keys:
        raise ValueError("membership_context_requires_scoped_owner")
    if (
        l.having is not None
        or l.topk is not None
        or l.count_distinct
        or l.aggregate_filter is not None
    ):
        raise ValueError("membership_aggregate_composition_not_admitted")
    projection_bag = l.agg_fn is None
    # Keep projection order/duplicates. parse_sql's frozenset is dependency metadata.
    projection = (
        tuple(
            owned_column(t.this if type(t) is exp.Alias else t, left_table, left_qual)
            for t in stmt.expressions
        )
        if projection_bag
        else ()
    )
    if projection_bag and l.group_cols:
        raise ValueError("membership_projection_group_not_admitted")
    result = MultiTableJoinShape(
        base_relation=l.relation,
        base_alias=left_qual,
        joins=(
            JoinClause(
                right_relation=r.relation,
                right_alias=right_qual,
                left_qualifier=left_qual,
                left_key=left_key,
                right_key=right_key,
                join_type="ANTI" if mode.startswith("NOT") else "SEMI",
            ),
        ),
        agg_fn="count_star" if projection_bag else l.agg_fn,
        agg_col=(left_qual, l.agg_col) if l.agg_col else None,
        group_cols=tuple(
            (left_qual, c) for c in (projection if projection_bag else l.group_cols)
        ),
        projection_cols=tuple((left_qual, c) for c in projection),
        security_cols=frozenset(security_cols),
        name=name,
        membership=MembershipSpec(
            mode, l.predicate, r.predicate, uncorrelated, text_profile, projection_bag
        ),
    )
    validate_membership(result)
    return result
