# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Immutable row-local expressions. None denotes SQL UNKNOWN, never False.

Text matching has an explicit ASCII profile, not an inferred database collation.
The extractor requires callers to declare that profile before admitting LIKE.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Callable, Mapping

Truth = bool | None


class SourceTypeRefused(TypeError):
    """Source evidence whose type the exact fold does not admit.

    Raised by cold-rebuild paths when the source types would make the cached
    answer differ from the origin query (a string the SQL engine coerced into
    a number, mixed join-key types, an unsupported predicate type). ``reason``
    names the refusal; ``process_or_rebuild`` turns it into an UNSUPPORTED
    ``uncacheable_source_type`` outcome so the caller answers from origin.
    """

    reason = "invalid_evidence_type"

    def __init__(self, message: str, *, reason: str | None = None) -> None:
        super().__init__(message)
        # An empty or non-text reason names nothing (and cannot be restored
        # from a checkpoint): the class's own reason is the fallback.
        if type(reason) is str and reason:
            self.reason = reason


class FloatNotExact(SourceTypeRefused, ValueError):
    """A binary float was offered where an exact value is required.

    Floats are admitted as source values: they pass through and compare by
    IEEE equality. They are never converted to ``Decimal`` for arithmetic,
    grouping, comparison or keys, because ``Decimal(str(x))`` shows a short
    decimal that is not the float's value, and a repaired float SUM would not
    equal the engine's order-dependent binary sum. Repair paths turn this into
    an INVALIDATE decision with reason ``float_not_exact``; cold rebuilds turn
    it into an uncacheable outcome; the result is recomputed from origin.

    Both classes live here, the lowest layer, so every float refusal (group
    keys, predicate values, join keys, extremum values) can raise it. It is a
    ``TypeError`` (through ``SourceTypeRefused``) and a ``ValueError`` because
    the sites it replaced raised one or the other, so older handlers still
    fail closed.
    """

    reason = "float_not_exact"


def sql_not(value: Truth) -> Truth:
    return None if value is None else not value


def sql_and(left: Truth, right: Truth) -> Truth:
    if left is False or right is False:
        return False
    return None if left is None or right is None else True


def sql_or(left: Truth, right: Truth) -> Truth:
    if left is True or right is True:
        return True
    return None if left is None or right is None else False


def scalar(value: Any) -> Any:
    if isinstance(value, float):
        raise FloatNotExact("Float predicate evidence is unsupported")
    if value is None or type(value) in (bool, int, str):
        return value
    if isinstance(value, Decimal) and value.is_finite():
        return value
    raise SourceTypeRefused(
        "Only finite Decimal/integer, boolean, text or NULL predicate evidence is supported"
    )


def compare(left: Any, op: str, right: Any) -> Truth:
    scalar(left)
    scalar(right)
    if left is None or right is None:
        return None
    numeric = lambda x: type(x) is int or isinstance(x, Decimal)
    if not ((numeric(left) and numeric(right)) or type(left) is type(right)):
        raise SourceTypeRefused(
            "Incompatible predicate types; implicit SQL coercion is not admitted",
            reason="incompatible_source_types",
        )
    if op in ("=", "=="):
        return bool(left == right)
    if op in ("!=", "<>"):
        return bool(left != right)
    if op == "<":
        return bool(left < right)
    if op == "<=":
        return bool(left <= right)
    if op == ">":
        return bool(left > right)
    if op == ">=":
        return bool(left >= right)
    raise ValueError(f"Unsupported predicate operator: {op}")


class Expr:
    @property
    def columns(self) -> frozenset[str]:
        raise NotImplementedError

    def evaluate(self, row: Mapping[str, Any]) -> Truth:
        raise NotImplementedError


@dataclass(frozen=True)
class Constant(Expr):
    value: Truth

    @property
    def columns(self) -> frozenset[str]:
        return frozenset()

    def evaluate(self, row: Mapping[str, Any]) -> Truth:
        if self.value is not None and type(self.value) is not bool:
            raise TypeError("A predicate constant must be boolean or UNKNOWN")
        return self.value


@dataclass(frozen=True)
class And(Expr):
    left: Expr
    right: Expr

    @property
    def columns(self) -> frozenset[str]:
        return self.left.columns | self.right.columns

    def evaluate(self, row: Mapping[str, Any]) -> Truth:
        return sql_and(self.left.evaluate(row), self.right.evaluate(row))


@dataclass(frozen=True)
class Or(And):
    def evaluate(self, row: Mapping[str, Any]) -> Truth:
        return sql_or(self.left.evaluate(row), self.right.evaluate(row))


@dataclass(frozen=True)
class Not(Expr):
    child: Expr

    @property
    def columns(self) -> frozenset[str]:
        return self.child.columns

    def evaluate(self, row: Mapping[str, Any]) -> Truth:
        return sql_not(self.child.evaluate(row))


@dataclass(frozen=True)
class ColumnExpr(Expr):
    col: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "col", str(self.col).lower())

    @property
    def columns(self) -> frozenset[str]:
        return frozenset((self.col,))


@dataclass(frozen=True)
class Cmp(ColumnExpr):
    op: str
    literal: Any

    def evaluate(self, row: Mapping[str, Any]) -> Truth:
        return compare(row.get(self.col), self.op, self.literal)


@dataclass(frozen=True)
class In(ColumnExpr):
    literals: tuple[Any, ...]

    def __post_init__(self) -> None:
        super().__post_init__()
        object.__setattr__(self, "literals", tuple(self.literals))
        if not self.literals:
            raise ValueError("Empty IN list is not portable SQL")

    def evaluate(self, row: Mapping[str, Any]) -> Truth:
        result: Truth = False
        for literal in self.literals:
            result = sql_or(result, compare(row.get(self.col), "=", literal))
        return result


@dataclass(frozen=True)
class NotIn(In):
    def evaluate(self, row: Mapping[str, Any]) -> Truth:
        return sql_not(super().evaluate(row))


@dataclass(frozen=True)
class Between(ColumnExpr):
    lo: Any
    hi: Any

    def evaluate(self, row: Mapping[str, Any]) -> Truth:
        value = row.get(self.col)
        return sql_and(compare(value, ">=", self.lo), compare(value, "<=", self.hi))


@dataclass(frozen=True)
class IsNull(ColumnExpr):
    def evaluate(self, row: Mapping[str, Any]) -> Truth:
        scalar(row.get(self.col))
        return row.get(self.col) is None


@dataclass(frozen=True)
class IsNotNull(IsNull):
    def evaluate(self, row: Mapping[str, Any]) -> Truth:
        return not super().evaluate(row)


@dataclass(frozen=True)
class Like(ColumnExpr):
    pattern: str
    escape: str = ""

    def __post_init__(self) -> None:
        super().__post_init__()
        if (
            not isinstance(self.pattern, str)
            or not self.pattern.isascii()
            or "\0" in self.pattern
        ):
            raise ValueError("LIKE requires the declared ASCII text profile")
        if (
            not isinstance(self.escape, str)
            or len(self.escape) > 1
            or not self.escape.isascii()
            or "\0" in self.escape
        ):
            raise ValueError("LIKE escape must be zero or one ASCII character")
        self.tokens()

    def tokens(self) -> tuple[tuple[str, str], ...]:
        tokens: list[tuple[str, str]] = []
        escaped = False
        for char in self.pattern:
            if escaped:
                tokens.append(("literal", char))
                escaped = False
            elif self.escape and char == self.escape:
                escaped = True
            elif char in ("%", "_"):
                tokens.append((char, ""))
            else:
                tokens.append(("literal", char))
        if escaped:
            raise ValueError("Trailing LIKE escape is not admitted")
        return tuple(tokens)

    def evaluate(self, row: Mapping[str, Any]) -> Truth:
        value = scalar(row.get(self.col))
        if value is None:
            return None
        if not isinstance(value, str) or not value.isascii() or "\0" in value:
            raise TypeError("LIKE evidence is outside the declared ASCII profile")
        insensitive = isinstance(self, ILike)
        if insensitive:
            value = value.lower()
        # Dynamic programming: bounded O(pattern * value), no regex backtracking.
        previous = [True] + [False] * len(value)
        for kind, char in self.tokens():
            if insensitive:
                char = char.lower()
            current = [previous[0] if kind == "%" else False]
            for index, actual in enumerate(value, 1):
                current.append(
                    (previous[index] or current[index - 1])
                    if kind == "%"
                    else previous[index - 1] and (kind == "_" or actual == char)
                )
            previous = current
        return previous[-1]


@dataclass(frozen=True)
class ILike(Like):
    pass


@dataclass(frozen=True, init=False)
class Predicate:
    expression: Expr

    def __init__(
        self,
        terms: tuple[tuple[str, str, Any], ...] = (),
        *,
        expression: Expr | None = None,
    ) -> None:
        if expression is not None and terms:
            raise ValueError("Supply terms or expression, not both")
        if expression is None:
            expression = Constant(True)
            for col, op, literal in terms:
                node = Cmp(col, str(op), literal)
                expression = (
                    node if expression == Constant(True) else And(expression, node)
                )
        if not isinstance(expression, Expr):
            raise TypeError("Predicate expression must be an Expr")
        object.__setattr__(self, "expression", expression)

    @classmethod
    def from_eq(cls, col: str, val: Any) -> Predicate:
        return cls(terms=((str(col).lower(), "=", val),))

    @property
    def terms(self) -> tuple[tuple[str, str, Any], ...]:
        """Legacy conjunction view; refuse to silently drop a richer expression."""

        def flatten(expr: Expr) -> tuple[tuple[str, str, Any], ...]:
            if type(expr) is Constant and expr.value is True:
                return ()
            if type(expr) is Cmp:
                return ((expr.col, expr.op, expr.literal),)
            if type(expr) is And:
                return flatten(expr.left) + flatten(expr.right)
            raise ValueError("This predicate is not a conjunction of comparison terms")

        return flatten(self.expression)

    @property
    def columns(self) -> frozenset[str]:
        return self.expression.columns

    @property
    def has_text_pattern(self) -> bool:
        def contains(expr: Expr) -> bool:
            if isinstance(expr, Like):
                return True
            if isinstance(expr, (And, Or)):
                return contains(expr.left) or contains(expr.right)
            return isinstance(expr, Not) and contains(expr.child)

        return contains(self.expression)

    def matches(self, row: Mapping[str, Any]) -> bool:
        normalized = {str(k).lower(): v for k, v in row.items()}
        for col in self.columns:
            scalar(normalized.get(col))
        return self.expression.evaluate(normalized) is True


def sql_literal(value: Any) -> str:
    value = scalar(value)
    if value is None:
        return "NULL"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if type(value) is bool:
        return "1" if value else "0"
    return str(value)


def predicate_sql(
    expr: Expr,
    *,
    column: Callable[[str, Any], str] | None = None,
    dialect: str = "sqlite",
) -> str:
    """Render the admitted AST, preserving UNKNOWN and explicit escape rules."""
    col = column or (lambda name, literal: '"' + name.replace('"', '""') + '"')
    render = lambda child: predicate_sql(child, column=column, dialect=dialect)
    if isinstance(expr, Constant):
        return sql_literal(expr.value)
    if isinstance(expr, (And, Or)):
        op = "OR" if isinstance(expr, Or) else "AND"
        return f"({render(expr.left)} {op} {render(expr.right)})"
    if isinstance(expr, Not):
        return f"(NOT {render(expr.child)})"
    if isinstance(expr, Cmp):
        if expr.op not in ("=", "==", "!=", "<>", "<", "<=", ">", ">="):
            raise ValueError("Unsupported comparison")
        return f"({col(expr.col, expr.literal)} {'=' if expr.op == '==' else expr.op} {sql_literal(expr.literal)})"
    if isinstance(expr, In):
        op = "NOT IN" if isinstance(expr, NotIn) else "IN"
        sample = next((x for x in expr.literals if x is not None), None)
        return f"({col(expr.col, sample)} {op} ({', '.join(sql_literal(x) for x in expr.literals)}))"
    if isinstance(expr, Between):
        return f"({col(expr.col, expr.lo)} BETWEEN {sql_literal(expr.lo)} AND {sql_literal(expr.hi)})"
    if isinstance(expr, IsNull):
        return f"({col(expr.col, None)} IS {'NOT ' if isinstance(expr, IsNotNull) else ''}NULL)"
    if isinstance(expr, Like):
        target = col(expr.col, expr.pattern)
        pattern = expr.pattern
        if isinstance(expr, ILike):
            target = f"LOWER({target})"
            pattern = pattern.lower()
        # SQLite defaults to ASCII-insensitive LIKE. Use a GLOB translation for
        # the binary profile; GLOB escaping is independent of LIKE ESCAPE.
        if dialect == "sqlite":
            glob = ""
            for kind, char in expr.tokens():
                if isinstance(expr, ILike):
                    char = char.lower()
                glob += (
                    "*"
                    if kind == "%"
                    else (
                        "?"
                        if kind == "_"
                        else {"*": "[*]", "?": "[?]", "[": "[[]"}.get(char, char)
                    )
                )
            return f"({target} GLOB {sql_literal(glob)})"
        pattern = ""
        for kind, char in expr.tokens():
            if isinstance(expr, ILike):
                char = char.lower()
            pattern += (
                kind
                if kind in ("%", "_")
                else ("!" if char in ("%", "_", "!") else "") + char
            )
        return f"({target} LIKE {sql_literal(pattern)} ESCAPE '!')"
    raise TypeError(f"Unsupported predicate expression: {type(expr).__name__}")


@dataclass(frozen=True)
class AggregateFilter:
    """An aggregate-local input; WHERE still controls group row existence."""

    predicate: Predicate
    use_literal: bool = False
    literal: Any = None
    else_zero: bool = False

    def value(self, row: Mapping[str, Any], agg_col: str | None) -> Any:
        if not self.predicate.matches(row):
            return 0 if self.else_zero else None
        return self.literal if self.use_literal else row.get(agg_col or "")

    def to_sql(
        self,
        agg_col: str | None,
        *,
        dialect: str = "sqlite",
        column: Callable[[str, Any], str] | None = None,
    ) -> str:
        col = column or (lambda name, literal: '"' + name.replace('"', '""') + '"')
        value = (
            sql_literal(self.literal) if self.use_literal else col(agg_col or "", None)
        )
        pred = predicate_sql(self.predicate.expression, column=column, dialect=dialect)
        return f"CASE WHEN {pred} THEN {value} ELSE {'0' if self.else_zero else 'NULL'} END"
