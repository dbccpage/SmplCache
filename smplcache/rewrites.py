# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Conservative, scope-aware rewrites before SQL admission.

Only single-use pipelines of pure one-table projections and filters are flattened.
Final admission still checks every retained predicate/expression with the ordinary
extractor. No aggregate, ordering, volatility or materialization boundary is moved.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from sqlglot import exp


@dataclass
class _FlatCte:
    table: exp.Table
    outputs: dict[str, str]
    predicate: exp.Expression | None


def inline_ctes(stmt: exp.Expression) -> exp.Expression:
    with_node = stmt.args.get("with_") or stmt.args.get("with")
    if with_node is None:
        return stmt
    if type(stmt) is not exp.Select or type(with_node) is not exp.With:
        raise ValueError("cte_outer_shape_not_admitted")
    if with_node.args.get("recursive"):
        raise ValueError("recursive_cte_not_admitted")
    if any(
        v for k, v in with_node.args.items() if k not in ("expressions", "recursive")
    ):
        raise ValueError("cte_with_modifier_not_admitted")
    for node in stmt.walk():
        if getattr(node, "comments", None):
            raise ValueError("Comment")
        if type(node) is exp.Identifier and node.quoted:
            raise ValueError("QuotedIdentifier")
    definitions = with_node.expressions
    names = [cte.alias.lower() for cte in definitions]
    if not names or any(not name for name in names) or len(names) != len(set(names)):
        raise ValueError("cte_duplicate_or_missing_name")
    name_set = set(names)
    references = {name: 0 for name in names}
    for table in stmt.find_all(exp.Table):
        if not table.db and not table.catalog and table.name.lower() in references:
            references[table.name.lower()] += 1
    if any(count != 1 for count in references.values()):
        raise ValueError("cte_requires_single_reference")

    flattened: dict[str, _FlatCte] = {}

    def flatten(select: exp.Select, *, definition: bool) -> tuple[exp.Select, _FlatCte]:
        select = select.copy()
        if (
            select.args.get("with_")
            or select.args.get("with")
            or select.args.get("joins")
        ):
            raise ValueError("cte_nested_scope_not_admitted")
        if len(list(select.find_all(exp.Select))) != 1:
            raise ValueError("cte_nested_scope_not_admitted")
        if definition and any(
            v
            for k, v in select.args.items()
            if k not in ("expressions", "from", "from_", "where")
        ):
            raise ValueError("cte_definition_not_pure_projection")
        source = select.args.get("from_") or select.args.get("from")
        if type(source) is not exp.From or any(
            v for k, v in source.args.items() if k != "this"
        ):
            raise ValueError("cte_single_source_required")
        table = source.this
        if type(table) is not exp.Table or not table.name:
            raise ValueError("cte_single_source_required")
        if any(v for k, v in table.args.items() if k not in ("this", "db", "alias")):
            raise ValueError("cte_table_modifier_not_admitted")
        alias = table.args.get("alias")
        if alias is not None and (
            type(alias) is not exp.TableAlias
            or any(v for k, v in alias.args.items() if k != "this")
        ):
            raise ValueError("cte_column_alias_list_not_admitted")
        relation = table.name.lower()
        qualifier = table.alias.lower() if table.alias else relation
        cte_input = flattened.get(relation) if not table.db else None
        if not table.db and relation in name_set and cte_input is None:
            raise ValueError("cte_self_or_forward_reference")

        def resolve(column: exp.Column) -> str:
            if column.catalog or (column.db and column.db.lower() != table.db.lower()):
                raise ValueError("cte_unknown_qualifier")
            if column.table and column.table.lower() != qualifier:
                raise ValueError("cte_unknown_qualifier")
            if type(column.this) is not exp.Identifier:
                raise ValueError("cte_star_not_admitted")
            name = column.name.lower()
            if cte_input is not None:
                if name not in cte_input.outputs:
                    raise ValueError("cte_unknown_output_column")
                return cte_input.outputs[name]
            return name

        outputs: dict[str, str] = {}
        if definition:
            for target in select.expressions:
                column = target.this if type(target) is exp.Alias else target
                if type(column) is not exp.Column:
                    raise ValueError("cte_projection_must_be_column")
                output = (
                    target.alias.lower()
                    if type(target) is exp.Alias
                    else column.name.lower()
                )
                if not output or output in outputs:
                    raise ValueError("cte_duplicate_output_column")
                outputs[output] = resolve(column)
            if len(set(outputs.values())) != len(outputs):
                raise ValueError("cte_duplicate_source_projection")

        # SELECT * can only expand a CTE's explicit ordered output list.
        expanded: list[exp.Expression] = []
        for target in select.expressions:
            if type(target) is exp.Star:
                if cte_input is None:
                    raise ValueError("cte_star_not_admitted")
                expanded.extend(exp.column(name) for name in cte_input.outputs)
            else:
                expanded.append(target)
        select.set("expressions", expanded)
        for column in list(select.find_all(exp.Column)):
            column.replace(exp.column(resolve(column)))
        physical = cte_input.table.copy() if cte_input else table.copy()
        physical.set("alias", None)
        source.set("this", physical)
        own_where = select.args.get("where")
        own_pred = own_where.this if own_where is not None else None
        inherited = cte_input.predicate if cte_input else None
        pred: exp.Expression | None = own_pred
        if inherited is not None:
            pred = (
                exp.And(this=inherited.copy(), expression=own_pred.copy())
                if own_pred is not None
                else inherited.copy()
            )
        select.set("where", exp.Where(this=pred) if pred is not None else None)
        return select, _FlatCte(physical, outputs, pred)

    for cte, name in zip(definitions, names):
        if type(cte) is not exp.CTE or type(cte.this) is not exp.Select:
            raise ValueError("cte_select_definition_required")
        if cte.args.get("materialized") is not None or any(
            v for k, v in cte.args.items() if k not in ("this", "alias", "materialized")
        ):
            raise ValueError("cte_materialization_or_modifier_not_admitted")
        alias = cte.args.get("alias")
        if type(alias) is not exp.TableAlias or any(
            v for k, v in alias.args.items() if k != "this"
        ):
            raise ValueError("cte_column_alias_list_not_admitted")
        _, flat = flatten(cte.this, definition=True)
        flattened[name] = flat
    result = stmt.copy()
    result.set("with_", None)
    result.set("with", None)
    result, _ = flatten(result, definition=False)
    return result
