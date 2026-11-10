# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Explicit, immutable read identity and a bounded session-expression compiler.

Context is supplied by the trusted database/authentication boundary. This module
does not authenticate JWTs or discover/apply arbitrary database RLS policies.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from copy import copy
from dataclasses import dataclass, fields, is_dataclass, replace
from decimal import Decimal
import hashlib
import json
import re
from typing import TYPE_CHECKING, Any

from sqlglot import Dialect, exp
from sqlglot.tokens import TokenType

from smplcache.predicates import Expr, Predicate, scalar

if TYPE_CHECKING:
    from smplcache.smplcache import QueryShape


class MissingReadContext(ValueError):
    """A scoped operation did not supply all of its trusted read context."""


def _typed(value: Any) -> Any:
    """Canonical, typed encoding; no lossy JSON number coercion or repr fallback."""
    if value is None:
        return ["null"]
    if type(value) is bool:
        return ["bool", value]
    if type(value) is int:
        return ["int", str(value)]
    if type(value) is str:
        return ["str", value]
    if isinstance(value, Decimal) and value.is_finite():
        # as_tuple preserves exact digits independently of the Decimal context.
        sign, digits, exponent = value.as_tuple()
        return ["decimal", sign, list(digits), exponent]
    if isinstance(value, (tuple, list)):
        return ["sequence", [_typed(x) for x in value]]
    if isinstance(value, (frozenset, set)):
        return ["set", sorted((_typed(x) for x in value), key=_json)]
    if isinstance(value, Mapping):
        return [
            "mapping",
            sorted(([_typed(k), _typed(v)] for k, v in value.items()), key=_json),
        ]
    if is_dataclass(value) and not isinstance(value, type):
        return [
            type(value).__name__,
            [[f.name, _typed(getattr(value, f.name))] for f in fields(value)],
        ]
    raise TypeError(f"Unsupported identity value: {type(value).__name__}")


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=True, separators=(",", ":"))


def _digest(value: Any) -> str:
    return hashlib.sha256(_json(value).encode("utf-8")).hexdigest()


@dataclass(frozen=True, init=False)
class ReadContext(Mapping[str, Any]):
    _items: tuple[tuple[str, Any], ...]
    source_id: str
    schema_version: str
    policy_version: str

    def __init__(
        self,
        values: Mapping[str, Any],
        *,
        source_id: str = "default",
        schema_version: str = "1",
        policy_version: str = "1",
    ) -> None:
        for name, value in (
            ("source_id", source_id),
            ("schema_version", schema_version),
            ("policy_version", policy_version),
        ):
            if type(value) is not str or not value:
                raise ValueError(f"{name} must be a nonempty identity string")
            object.__setattr__(self, name, value)
        if any(type(k) is not str or not k for k in values):
            raise ValueError("Context keys must be nonempty strings")
        object.__setattr__(
            self, "_items", tuple(sorted((k, scalar(v)) for k, v in values.items()))
        )

    def __getitem__(self, key: str) -> Any:
        for k, value in self._items:
            if key == k:
                return value
        raise KeyError(key)

    def __iter__(self) -> Iterator[str]:
        return (key for key, _ in self._items)

    def __len__(self) -> int:
        return len(self._items)

    @property
    def digest(self) -> str:
        return _digest(
            [
                self.source_id,
                self.schema_version,
                self.policy_version,
                _typed(self._items),
            ]
        )


@dataclass(frozen=True)
class ContextParam:
    key: str
    kind: str = "scalar"
    cast: str | None = None

    def resolve(self, context: ReadContext) -> Any:
        if self.key not in context:
            raise MissingReadContext(f"Missing context key: {self.key}")
        value = context[self.key]
        if value is None:
            return None
        if self.cast is not None:
            widths = {"SMALLINT": 16, "INT": 32, "BIGINT": 64}
            width = widths.get(self.cast)
            if width is None:
                raise ValueError("context_cast_unverified")
            if type(value) is str and re.fullmatch(r"[+-]?[0-9]+", value):
                value = int(value)
            if type(value) is not int or not -(2 ** (width - 1)) <= value < 2 ** (
                width - 1
            ):
                raise ValueError("context_cast_out_of_range_or_type")
            return value
        if self.kind == "text" and type(value) is not str:
            raise TypeError(f"Context key {self.key} requires SQL text")
        return scalar(value)


def context_params(value: Any) -> tuple[ContextParam, ...]:
    if isinstance(value, ContextParam):
        return (value,)
    if isinstance(value, (tuple, list)):
        return tuple(p for item in value for p in context_params(item))
    if is_dataclass(value) and not isinstance(value, type):
        return tuple(
            p for f in fields(value) for p in context_params(getattr(value, f.name))
        )
    return ()


def context_columns(expr: Expr) -> frozenset[str]:
    if not context_params(expr):
        return frozenset()
    if hasattr(expr, "col"):
        return frozenset((expr.col,))
    if not is_dataclass(expr):
        raise TypeError("Context expressions must have a declared structure")
    return frozenset(
        col
        for f in fields(expr)
        for child in [getattr(expr, f.name)]
        if isinstance(child, Expr)
        for col in context_columns(child)
    )


def _bind(value: Any, context: ReadContext) -> Any:
    if isinstance(value, ContextParam):
        return value.resolve(context)
    if isinstance(value, Predicate):
        return Predicate(expression=_bind(value.expression, context))
    if isinstance(value, tuple):
        return tuple(_bind(x, context) for x in value)
    if is_dataclass(value) and not isinstance(value, type):
        return replace(
            value,
            **{
                f.name: _bind(getattr(value, f.name), context)
                for f in fields(value)
                if f.init
            },
        )
    return value


class ScopedCacheKey(str):
    """Internal typed key. Raw scoped strings cannot use the public read path."""


def semantic_identity(shape: QueryShape) -> str:
    """Bind auxiliary state to the complete current query and scoped identity."""
    return _digest(
        [
            [
                [f.name, _typed(getattr(shape, f.name))]
                for f in fields(shape)
                if f.name not in ("context_identity", "bound_context_key")
            ],
            (
                str(shape.bound_context_key)
                if shape.bound_context_key is not None
                else None
            ),
        ]
    )


def cache_key(
    shape: QueryShape, context: ReadContext | None = None, group: Any = None
) -> str:
    if shape.bound_context_key is not None and context is None:
        raise MissingReadContext("A bound shape still requires its read context")
    if shape.context_keys:
        if (
            not isinstance(context, ReadContext)
            or not shape.context_keys <= context.keys()
        ):
            missing = sorted(
                shape.context_keys - (context.keys() if context else set())
            )
            raise MissingReadContext(f"Missing read context: {', '.join(missing)}")
    if context is None and not shape.context_keys and group is None:
        if shape.name.startswith("smplctx:"):
            raise MissingReadContext(
                "An unscoped shape cannot name a scoped cache entry"
            )
        return shape.name
    if not isinstance(context, ReadContext):
        raise MissingReadContext("A typed ReadContext is required")
    identity = shape.context_identity or _digest(
        [
            [f.name, _typed(getattr(shape, f.name))]
            for f in fields(shape)
            if f.name not in ("context_identity", "bound_context_key")
        ]
    )
    result = ScopedCacheKey(
        f"smplctx:v1:{identity}:{context.digest}:{_digest(_typed(group))}"
    )
    if (
        shape.bound_context_key is not None
        and str(result).rsplit(":", 1)[0]
        != str(shape.bound_context_key).rsplit(":", 1)[0]
    ):
        raise MissingReadContext("Bound shape belongs to a different context")
    return result


def bind_context(shape: QueryShape, context: ReadContext) -> QueryShape:
    key = cache_key(shape, context)
    bound = copy(shape)
    object.__setattr__(bound, "predicate", _bind(shape.predicate, context))
    object.__setattr__(
        bound, "aggregate_filter", _bind(shape.aggregate_filter, context)
    )
    object.__setattr__(bound, "having", _bind(shape.having, context))
    object.__setattr__(bound, "context_identity", str(key).split(":")[2])
    object.__setattr__(bound, "bound_context_key", key)
    return bound


def require_bound(shape: QueryShape) -> None:
    if shape.context_keys and shape.bound_context_key is None:
        raise MissingReadContext("Bind the shape to a ReadContext before evaluation")


def store_key(
    key: str | QueryShape, context: ReadContext | None = None, group: Any = None
) -> str:
    if not isinstance(key, str):
        return cache_key(key, context, group)
    if context is not None or group is not None:
        raise TypeError("Contextual store access requires a QueryShape")
    if key.startswith("smplctx:") and not isinstance(key, ScopedCacheKey):
        raise MissingReadContext(
            "Scoped reads require a shape/context or a typed cache_key"
        )
    return key


def _unwrap(node: Any) -> Any:
    while type(node) is exp.Paren:
        node = node.this
    return node


def _text(node: Any) -> str | None:
    if type(node) is exp.National or (type(node) is exp.Literal and node.is_string):
        return str(node.this)
    return None


def _plain_cast(node: Any) -> bool:
    return (
        type(node) is exp.Cast
        and not any(
            value for key, value in node.args.items() if key not in ("this", "to")
        )
        and type(node.args.get("to")) is exp.DataType
        and not node.args["to"].expressions
    )


def _jwt_path(node: Any, *, terminal: bool = True) -> tuple[str, ...] | None:
    node = _unwrap(node)
    if type(node) is exp.JSONExtractScalar and not terminal:
        return None
    if type(node) in (exp.JSONExtract, exp.JSONExtractScalar):
        path = node.expression
        if type(path) is not exp.JSONPath:
            return None
        parts = path.expressions
        if (
            len(parts) != 2
            or type(parts[0]) is not exp.JSONPathRoot
            or type(parts[1]) is not exp.JSONPathKey
        ):
            return None
        key = str(parts[1].this)
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
            return None
        parent = _jwt_path(node.this, terminal=False)
        return None if parent is None else (*parent, key)
    if _plain_cast(node) and str(node.args["to"].this).rsplit(".", 1)[-1] in (
        "JSON",
        "JSONB",
    ):
        base = _unwrap(node.this)
        if (
            type(base) is exp.Anonymous
            and base.name.lower() == "current_setting"
            and len(base.expressions) == 1
            and _text(base.expressions[0]) == "request.jwt.claims"
        ):
            return ()
    return None


def _session_param(node: Any, dialect: str, sql: str) -> ContextParam | None:
    if type(node) is exp.Cast:
        if not _plain_cast(node):
            return None
        inner = _session_param(_unwrap(node.this), dialect, sql)
        target = node.args.get("to")
        if (
            inner is not None
            and inner.cast is None
            and type(target) is exp.DataType
            and not target.expressions
        ):
            dtype = str(target.this).rsplit(".", 1)[-1]
            if dtype in ("SMALLINT", "INT", "BIGINT"):
                return replace(inner, cast=dtype)
        return None
    if dialect == "postgres":
        if type(node) is exp.JSONExtractScalar:
            path = _jwt_path(node)
            if path:
                return ContextParam("jwt." + ".".join(path), "text")
        if type(node) is exp.CurrentUser and not any(node.args.values()):
            return ContextParam("role", "text")
        if type(node) is exp.SessionUser:
            return ContextParam("session_user", "text")
        if (
            type(node) is exp.Column
            and not node.table
            and node.name.lower() == "current_role"
            and not node.this.quoted
        ):
            return ContextParam("role", "text")
        if type(node) is exp.Anonymous and node.name.lower() == "current_setting":
            args = node.expressions
            if (
                len(args) in (1, 2)
                and bool(_text(args[0]))
                and (
                    len(args) == 1
                    or type(args[1]) is exp.Boolean
                    and args[1].this is True
                )
            ):
                key = str(_text(args[0]))
                if key in ("role", "session_user", "login_role") or key.startswith(
                    ("jwt.", "session.", "setting.")
                ):
                    key = "setting." + key
                return ContextParam(key, "text")
    if dialect == "tsql":
        if type(node) is exp.Anonymous:
            if (
                node.name.lower() == "session_context"
                and len(node.expressions) == 1
                and bool(_text(node.expressions[0]))
            ):
                return ContextParam("session." + str(_text(node.expressions[0])))
            if node.name.lower() == "user_name" and not node.expressions:
                return ContextParam("role", "text")
        if type(node) is exp.CurrentUser and not any(node.args.values()):
            # sqlglot also maps SYSTEM_USER/CURRENT_USER to CurrentUser. Admit
            # only the requested spelling: their database identities differ.
            start, end = node.meta.get("start"), node.meta.get("end")
            if (
                start is not None
                and end is not None
                and sql[start : end + 1].lower() == "suser_sname"
            ):
                return ContextParam("login_role", "text")
    return None


def rewrite_session_parameters(
    stmt: exp.Expression, dialect: str, sql: str
) -> exp.Expression:
    # sqlglot can erase JSON(n) type modifiers during parsing. Do not turn
    # such an unverified source expression into a trusted context parameter.
    tokens = Dialect.get_or_raise(dialect).tokenize(sql)
    if any(
        token.token_type in (TokenType.JSON, TokenType.JSONB)
        and tokens[index + 1].token_type == TokenType.L_PAREN
        for index, token in enumerate(tokens[:-1])
    ):
        return stmt

    def visit(node: exp.Expression) -> exp.Expression:
        param = _session_param(node, dialect, sql)
        if param is None:
            return node
        replacement = exp.Placeholder()
        replacement.meta["smpl_context_param"] = param
        return replacement

    return stmt.transform(visit)
