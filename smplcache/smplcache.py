# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""
smplcache: Shape-driven, default-deny cache repair and invalidation certifier.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation, localcontext
from enum import Enum
import math
import re
from typing import Any, Iterable, Literal, Mapping, Sequence

from smplcache.predicates import (
    AggregateFilter,
    FloatNotExact as FloatNotExact,
    Predicate as Predicate,
    SourceTypeRefused as SourceTypeRefused,
)
from smplcache.stateful_spec import AGGREGATE_VALUE, TopKSpec, exact_value_key


class _NullGroupKey:
    """Sentinel representing a SQL NULL group key."""

    _instance: _NullGroupKey | None = None

    def __new__(cls) -> _NullGroupKey:
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self) -> str:
        return "NULL_GROUP_KEY"

    def __str__(self) -> str:
        return "NULL"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _NullGroupKey)

    def __hash__(self) -> int:
        return hash("__smplcache_null_group_key__")


NULL_GROUP_KEY = _NullGroupKey()


class FingerprintSet(frozenset):  # type: ignore[type-arg]
    """
    A frozenset of column names that is also callable (`shape.fingerprint()`),
    satisfying both `shape.fingerprint()` (method) and `shape.fingerprint` (property).
    """

    def __call__(self) -> frozenset[str]:
        return frozenset(self)


def normalize_relation(relation: str) -> str:
    """Normalize an unquoted relation identifier without erasing its namespace."""
    if not relation or not isinstance(relation, str):
        return ""
    cleaned = relation.strip()
    if not cleaned:
        return ""
    parts = [p.strip() for p in cleaned.split(".") if p.strip()]
    return ".".join(parts).lower() if parts else ""


def _ambiguous_relation(left: str, right: str) -> bool:
    """An unqualified name cannot identify a qualified table without a binding."""
    return (
        left != right
        and left.rsplit(".", 1)[-1] == right.rsplit(".", 1)[-1]
        and ("." not in left or "." not in right)
    )


def _is_numeric_non_bool(val: Any) -> bool:
    return isinstance(val, (int, float, Decimal)) and not isinstance(val, bool)


# Decision reason when a cold rebuild refuses float evidence: the query is not
# cacheable and the caller answers it from the origin query instead.
UNCACHEABLE_FLOAT_AGGREGATE = "uncacheable_float_aggregate"
# Decision reason for any other refused source type; the cache's
# ``uncacheable_reason`` carries the specific refusal.
UNCACHEABLE_SOURCE_TYPE = "uncacheable_source_type"


@dataclass(frozen=True)
class FloatKey:
    """Identity key for a float value normalized by ``_normalize_group_atom``.

    Tagged so a float key matches only an IEEE-equal float key (``0.0`` and
    ``-0.0`` match), never an int or Decimal: the same type-strict rule as
    ``_values_equal``. Seeded join and primary keys never take this form
    (``JoinAuxState.from_tables`` refuses float keys as ``float_not_exact``),
    and neither do certified GROUP BY keys (``_checked_group_atom`` refuses
    them). It does key ``AggregateCache`` values built directly with float
    keys (``AggregateCache(values=...)``, ``add``, ``sub``), so the store wire
    format encodes it as ``float_key``.
    """

    value: float

    def canonical_value(self) -> float:
        """The one spelling of this key: ``-0.0`` equals ``0.0`` and hashes
        alike, so wire forms write zero unsigned (a choice, not arithmetic)."""
        return 0.0 if self.value == 0 else self.value

    def finite_wire_value(self) -> float:
        """``canonical_value()`` for a wire, refusing what no wire may carry.

        Shared by every wire that writes or reads a float key (the production
        state blob and the store adapter's typed entries): a key must hold a
        float, and a finite one (JSON has no NaN or Infinity).
        """
        if type(self.value) is not float:
            raise TypeError("invalid_float_key")
        if not math.isfinite(self.value):
            raise ValueError("nonfinite_float_key")
        return self.canonical_value()


def _to_decimal(val: Any) -> Decimal:
    if isinstance(val, bool):
        raise SourceTypeRefused(
            "Boolean is not a valid numeric aggregate value (invalid_evidence_type)",
            reason="invalid_evidence_type",
        )
    if isinstance(val, Decimal):
        if val.is_nan() or val.is_infinite():
            raise ValueError("NaN or infinite Decimal is not supported")
        if val == 0 and val.is_signed():
            return abs(val)
        return val
    if isinstance(val, int):
        return Decimal(val)
    if isinstance(val, float):
        raise FloatNotExact("Float has no exact Decimal (float_not_exact)")
    # Text (or anything else) is not a number the exact fold may parse: a
    # named refusal, still a TypeError for the callers that catch one.
    raise SourceTypeRefused(
        f"Expected numeric value, got {type(val).__name__} (invalid_evidence_type)",
        reason="invalid_evidence_type",
    )


def _decimal_add(left: Decimal, right: Decimal) -> Decimal:
    """Add finite decimal sums without rounding away low-order contributions."""
    left, right = _to_decimal(left), _to_decimal(right)
    if not left:
        return right
    if not right:
        return left
    exponent = min(int(left.as_tuple().exponent), int(right.as_tuple().exponent))
    precision = max(left.adjusted(), right.adjusted()) - exponent + 2
    with localcontext() as ctx:
        ctx.prec = max(ctx.prec, precision)
        return left + right


def _normalize_group_atom(val: Any) -> Any:
    if val is None:
        return NULL_GROUP_KEY
    if isinstance(val, float):
        # Key identity only, never arithmetic, and never across types.
        if val != val or val in (float("inf"), float("-inf")):
            raise ValueError("Nonfinite group keys are unsupported")
        # A float subclass (numpy.float64) is keyed by its exact float value:
        # the wires accept exactly ``float``.
        return FloatKey(float(val))
    if isinstance(val, Decimal):
        if not val.is_finite():
            raise ValueError("Nonfinite group keys are unsupported")
        if val == val.to_integral_value():
            return int(val)
    return val


def _checked_group_atom(val: Any) -> Any:
    # Python dicts equate True with 1; database group semantics vary by type.
    # Float grouping also depends on the database's numeric representation.
    if isinstance(val, float):
        raise FloatNotExact("Boolean and float group keys are unsupported")
    if isinstance(val, bool):
        raise TypeError("Boolean and float group keys are unsupported")
    return _normalize_group_atom(val)


def _aggregate_decimal(val: Any) -> Decimal:
    # Decimal(str(float)) does not reproduce a database's binary float SUM.
    if isinstance(val, float):
        raise FloatNotExact("Float SUM/AVG evidence is not exact (float_not_exact)")
    return _to_decimal(val)


def _supported_row_value(val: Any, depth: int = 0) -> bool:
    if depth > 64:
        return False
    val_type = type(val)
    if val is None or val_type in (bool, int, str):
        return True
    if isinstance(val, Decimal):
        return val.is_finite()
    if val_type is float:
        return not (val != val or val == float("inf") or val == float("-inf"))
    if val_type in (list, tuple):
        return all(_supported_row_value(item, depth + 1) for item in val)
    if val_type is dict:
        return all(
            type(k) is str and _supported_row_value(v, depth + 1)
            for k, v in val.items()
        )
    return False


def _values_equal(a: Any, b: Any, depth: int = 0) -> bool:
    if depth > 64:
        return False
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is type(b) and a == b
    if type(a) is dict and type(b) is dict:
        return a.keys() == b.keys() and all(
            _values_equal(v, b[k], depth + 1) for k, v in a.items()
        )
    if type(a) in (list, tuple) and type(b) is type(a):
        return len(a) == len(b) and all(
            _values_equal(x, y, depth + 1) for x, y in zip(a, b)
        )
    if _is_numeric_non_bool(a) and _is_numeric_non_bool(b):
        if isinstance(a, float) or isinstance(b, float):
            # IEEE equality between two floats; a float never equals an
            # exact number here (no conversion, so no fake equality).
            return type(a) is type(b) and a == b
        try:
            return _to_decimal(a) == _to_decimal(b)
        except (TypeError, ValueError, InvalidOperation):
            return False
    if type(a) is not type(b):
        return False
    return bool(a == b)


class DecisionKind(str, Enum):
    PRESERVE = "preserve"
    REPAIR = "repair"
    INVALIDATE = "invalidate"
    UNSUPPORTED = "unsupported"


@dataclass
class Certificate:
    shape: str
    event_id: str
    relation: str
    decision_kind: DecisionKind
    reason_code: str
    required_evidence: list[str] = field(default_factory=list)
    available_evidence: list[str] = field(default_factory=list)
    repair_program: str | None = None
    boundary_clock: str | None = None
    operation: str = "UNKNOWN"
    old_image_complete: bool = False
    new_image_complete: bool = False
    changed_cols_complete: bool = False
    context_cache_key: str | None = None


@dataclass(frozen=True)
class Decision:
    kind: DecisionKind
    reason: str
    certificate: Certificate

    @classmethod
    def preserve(cls, reason: str, cert: Certificate) -> Decision:
        cert.decision_kind = DecisionKind.PRESERVE
        cert.reason_code = reason
        return cls(DecisionKind.PRESERVE, reason, cert)

    @classmethod
    def repair(cls, reason: str, cert: Certificate) -> Decision:
        cert.decision_kind = DecisionKind.REPAIR
        cert.reason_code = reason
        return cls(DecisionKind.REPAIR, reason, cert)

    @classmethod
    def invalidate(cls, reason: str, cert: Certificate) -> Decision:
        cert.decision_kind = DecisionKind.INVALIDATE
        cert.reason_code = reason
        cert.repair_program = None
        return cls(DecisionKind.INVALIDATE, reason, cert)

    @classmethod
    def unsupported(cls, reason: str, cert: Certificate) -> Decision:
        cert.decision_kind = DecisionKind.UNSUPPORTED
        cert.reason_code = reason
        cert.repair_program = None
        return cls(DecisionKind.UNSUPPORTED, reason, cert)

    def __str__(self) -> str:
        return self.reason


AggFn = Literal["sum", "count", "count_star", "avg", "min", "max"]


@dataclass(frozen=True, init=False)
class QueryShape:
    relation: str
    agg_fn: AggFn | None
    agg_col: str | None
    group_cols: tuple[str, ...]
    predicate: Predicate
    aggregate_filter: AggregateFilter | None
    having: Predicate | None
    count_distinct: bool
    distinct_text_profile: str | None
    topk: TopKSpec | None
    projection_cols: frozenset[str]
    security_cols: frozenset[str]
    context_keys: frozenset[str]
    context_columns: frozenset[str] = field(init=False)
    context_identity: str | None
    bound_context_key: str | None
    name: str
    is_supported: bool = True
    unsupported_reason: str = ""
    _extra_predicate_cols: frozenset[str] = field(
        default_factory=frozenset, init=False, repr=False
    )
    _has_unparsed_predicate: bool = field(default=False, init=False, repr=False)
    _join_cols: frozenset[str] = field(
        default_factory=frozenset, init=False, repr=False
    )
    _explicit_projection_cols: frozenset[str] = field(
        default_factory=frozenset, init=False, repr=False
    )

    def __init__(
        self,
        relation: str = "",
        agg_fn: AggFn | str | None = None,
        agg_col: str | None = None,
        group_cols: Iterable[str] = (),
        predicate: Predicate | None = None,
        projection_cols: Iterable[str] = frozenset(),
        security_cols: Iterable[str] = frozenset(),
        *,
        aggregate_filter: AggregateFilter | None = None,
        having: Predicate | None = None,
        count_distinct: bool = False,
        distinct_text_profile: str | None = None,
        topk: TopKSpec | None = None,
        context_keys: Iterable[str] = (),
        context_bindings: Mapping[str, str] | None = None,
        context_identity: str | None = None,
        bound_context_key: str | None = None,
        name: str = "unnamed_shape",
        predicate_cols: Iterable[str] | None = None,
        aggregate_cols: Iterable[str] | None = None,
        join_cols: Iterable[str] | None = None,
        aggregate_function: str | None = None,
        predicate_equals: Mapping[str, Any] | None = None,
        is_supported: bool = True,
        unsupported_reason: str = "",
    ) -> None:
        if context_identity is not None or bound_context_key is not None:
            from smplcache.context import MissingReadContext

            raise MissingReadContext(
                "Bind the original template; replacing a bound shape is unsafe"
            )
        if agg_fn is None and aggregate_function is not None:
            agg_fn = aggregate_function
        if predicate is None and predicate_equals is not None:
            predicate = Predicate(
                tuple((str(k).lower(), "=", v) for k, v in predicate_equals.items())
            )
        norm_rel = normalize_relation(relation)
        norm_groups = tuple(str(c).lower() for c in group_cols)
        explicit_projs = frozenset(str(c).lower() for c in projection_cols)
        norm_projs = explicit_projs
        norm_secs = frozenset(str(c).lower() for c in security_cols)

        supported = is_supported
        reason = unsupported_reason

        norm_joins: frozenset[str] = frozenset()
        if join_cols:
            norm_joins = frozenset(str(c).lower() for c in join_cols)
            if norm_joins:
                supported = False
                reason = reason or "join_not_supported"
                norm_projs = norm_projs | norm_joins

        resolved_agg_fn: str | None = (
            str(agg_fn).lower() if agg_fn is not None else None
        )
        resolved_agg_col: str | None = (
            str(agg_col).lower() if agg_col is not None else None
        )
        if aggregate_filter is not None and (
            resolved_agg_fn not in ("sum", "count", "avg")
            or (not aggregate_filter.use_literal and resolved_agg_col is None)
        ):
            supported = False
            reason = reason or "conditional_aggregate_not_admitted"
        if count_distinct and (resolved_agg_fn != "count" or resolved_agg_col is None):
            supported = False
            reason = reason or "distinct_aggregate_not_admitted"
        if having is not None and (
            resolved_agg_fn is None or not having.columns <= {AGGREGATE_VALUE}
        ):
            supported = False
            reason = reason or "having_aggregate_not_maintained"
        if having is not None and resolved_agg_fn in ("avg", "min", "max"):
            supported = False
            reason = reason or (
                "having_avg_rounding_profile_unverified"
                if resolved_agg_fn == "avg"
                else "having_extremum_not_admitted"
            )
        if topk is not None and (resolved_agg_fn is not None or having is not None):
            supported = False
            reason = reason or "topk_aggregate_not_admitted"

        if aggregate_cols is not None:
            agg_list = [str(a).lower() for a in aggregate_cols]
            for a in agg_list:
                if re.match(r"^\s*(?:min|max)\s*\(", a):
                    supported = False
                    reason = reason or "min_max_requires_auxiliary_state"
            if len(agg_list) == 1 and resolved_agg_col is None:
                resolved_agg_col = agg_list[0]
                if resolved_agg_fn is None and supported:
                    resolved_agg_fn = "sum"
            elif len(agg_list) > 1:
                supported = False
                reason = reason or "multiple_aggregates"

        has_unparsed_pred = False
        extra_pred_cols: frozenset[str] = frozenset()
        if predicate is not None:
            resolved_pred = predicate
        elif predicate_cols is not None:
            p_cols = frozenset(str(c).lower() for c in predicate_cols)
            extra_pred_cols = p_cols
            resolved_pred = Predicate(())
            if p_cols:
                has_unparsed_pred = True
        else:
            resolved_pred = Predicate(())

        from smplcache.context import ContextParam, context_columns, context_params
        from smplcache.predicates import And, Cmp

        for col, key in (context_bindings or {}).items():
            if not col or not key:
                raise ValueError("Context bindings require a column and context key")
            resolved_pred = Predicate(
                expression=And(
                    resolved_pred.expression,
                    Cmp(str(col).lower(), "=", ContextParam(key)),
                )
            )
        params = (
            context_params(resolved_pred)
            + context_params(aggregate_filter)
            + context_params(having)
        )
        ctx_keys = frozenset(context_keys) | frozenset(p.key for p in params)
        if any(type(k) is not str or not k for k in ctx_keys):
            raise ValueError("Context keys must be nonempty strings")
        ctx_cols = context_columns(resolved_pred.expression)
        if aggregate_filter is not None:
            ctx_cols |= context_columns(aggregate_filter.predicate.expression)

        object.__setattr__(self, "relation", norm_rel)
        object.__setattr__(self, "agg_fn", resolved_agg_fn)
        object.__setattr__(self, "agg_col", resolved_agg_col)
        object.__setattr__(self, "group_cols", norm_groups)
        object.__setattr__(self, "predicate", resolved_pred)
        object.__setattr__(self, "aggregate_filter", aggregate_filter)
        object.__setattr__(self, "having", having)
        object.__setattr__(self, "count_distinct", bool(count_distinct))
        object.__setattr__(self, "distinct_text_profile", distinct_text_profile)
        object.__setattr__(self, "topk", topk)
        object.__setattr__(self, "projection_cols", norm_projs)
        object.__setattr__(self, "security_cols", norm_secs)
        object.__setattr__(self, "context_keys", ctx_keys)
        object.__setattr__(self, "context_columns", ctx_cols)
        object.__setattr__(self, "context_identity", None)
        object.__setattr__(self, "bound_context_key", None)
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "is_supported", supported)
        object.__setattr__(self, "unsupported_reason", reason)
        object.__setattr__(self, "_extra_predicate_cols", extra_pred_cols)
        object.__setattr__(self, "_has_unparsed_predicate", has_unparsed_pred)
        object.__setattr__(self, "_join_cols", norm_joins)
        object.__setattr__(self, "_explicit_projection_cols", explicit_projs)

    @property
    def join_cols(self) -> frozenset[str]:
        return self._join_cols

    @property
    def predicate_cols(self) -> frozenset[str]:
        return (
            self.predicate.columns
            | self._extra_predicate_cols
            | (
                self.aggregate_filter.predicate.columns
                if self.aggregate_filter
                else frozenset()
            )
        )

    @property
    def aggregate_cols(self) -> frozenset[str]:
        return frozenset({self.agg_col}) if self.agg_col else frozenset()

    def dependency_set(self) -> dict[str, frozenset[str]]:
        topk_cols = (
            frozenset(self.topk.columns) | frozenset(t.column for t in self.topk.order)
            if self.topk is not None
            else frozenset()
        )
        return {
            "read_cols": self.aggregate_cols
            | self._explicit_projection_cols
            | topk_cols,
            "join_keys": self._join_cols,
            "filter_cols": self.predicate_cols,
            "group_cols": frozenset(self.group_cols),
            "security_cols": self.security_cols,
        }

    @property
    def fingerprint(self) -> FingerprintSet:
        deps = self.dependency_set()
        return FingerprintSet(
            deps["read_cols"]
            | deps["join_keys"]
            | deps["filter_cols"]
            | deps["group_cols"]
            | deps["security_cols"]
        )

    def required_evidence(self) -> frozenset[str]:
        cols: set[str] = set()
        if self.topk is not None:
            cols.update(self.topk.columns)
            cols.update(t.column for t in self.topk.order)
        if self.agg_col is not None:
            cols.add(self.agg_col)
        cols.update(self.group_cols)
        cols.update(self.predicate_cols)
        return frozenset(cols)

    def extract_group_key(self, row: Mapping[str, Any]) -> Any:
        lower_row = {str(k).lower(): v for k, v in row.items()}
        if not self.group_cols:
            return ()
        if len(self.group_cols) == 1:
            return _checked_group_atom(lower_row.get(self.group_cols[0]))
        return tuple(_checked_group_atom(lower_row.get(col)) for col in self.group_cols)


@dataclass(init=False)
class WriteEvent:
    relation: str
    changed_cols: set[str]
    old: dict[str, Any]
    new: dict[str, Any]
    event_id: str
    explicit_operation: str | None
    unavailable_cols: set[str]
    schema_change: bool
    boundary_clock: str | None
    old_image_complete: bool | None
    new_image_complete: bool | None
    changed_cols_complete: bool | None

    def __init__(
        self,
        relation: str,
        changed_cols: set[str] | Iterable[str] | None = None,
        old: dict[str, Any] | None = None,
        new: dict[str, Any] | None = None,
        event_id: str = "unknown",
        explicit_operation: str | None = None,
        unavailable_cols: set[str] | Iterable[str] | None = None,
        schema_change: bool = False,
        boundary_clock: str | None = None,
        *,
        operation: str | None = None,
        old_image_complete: bool | None = None,
        new_image_complete: bool | None = None,
        changed_cols_complete: bool | None = None,
    ) -> None:
        for flag_name, flag_val in (
            ("old_image_complete", old_image_complete),
            ("new_image_complete", new_image_complete),
            ("changed_cols_complete", changed_cols_complete),
            ("schema_change", schema_change),
        ):
            if flag_val is not None and type(flag_val) is not bool:
                raise TypeError(f"{flag_name} requires an exact bool")

        if operation is not None:
            if type(operation) is not str:
                raise TypeError("operation must be a string")
            op_upper = operation.upper()
            if op_upper not in {
                "INSERT",
                "UPDATE",
                "DELETE",
                "UNKNOWN",
                "TRUNCATE",
                "SCHEMA_CHANGE",
                "DDL",
                "TX_VIOLATION",
                "BEGIN",
                "COMMIT",
                "ROLLBACK",
                "SAVEPOINT",
                "ROLLBACK_TO_SAVEPOINT",
                "RELEASE_SAVEPOINT",
            }:
                raise ValueError("unsupported operation")
            explicit_operation = op_upper

        self.relation = relation
        self.changed_cols = set(changed_cols) if changed_cols is not None else set()
        self.old = dict(old) if old is not None else {}
        self.new = dict(new) if new is not None else {}
        self.event_id = event_id
        self.explicit_operation = explicit_operation
        self.unavailable_cols = (
            set(unavailable_cols) if unavailable_cols is not None else set()
        )
        self.schema_change = schema_change
        self.boundary_clock = boundary_clock
        self.old_image_complete = old_image_complete
        self.new_image_complete = new_image_complete
        self.changed_cols_complete = changed_cols_complete

    @property
    def operation(self) -> str:
        if self.explicit_operation:
            return self.explicit_operation.upper()
        if self.schema_change:
            return "SCHEMA_CHANGE"
        if not self.old and self.new:
            return "INSERT"
        if self.old and not self.new:
            return "DELETE"
        return "UPDATE"

    def derived_changed_cols(self) -> frozenset[str]:
        old_map = {str(k).lower(): v for k, v in (self.old or {}).items()}
        new_map = {str(k).lower(): v for k, v in (self.new or {}).items()}
        unavail = frozenset(str(c).lower() for c in (self.unavailable_cols or set()))
        if not old_map and new_map:
            return frozenset(new_map.keys()) | unavail
        if old_map and not new_map:
            return frozenset(old_map.keys()) | unavail
        if old_map and new_map:
            return (
                frozenset(
                    k
                    for k in (old_map.keys() | new_map.keys())
                    if k not in old_map
                    or k not in new_map
                    or not _values_equal(old_map[k], new_map[k])
                )
                | unavail
            )
        return frozenset(str(c).lower() for c in (self.changed_cols or set())) | unavail


@dataclass
class AggregateCache:
    values: dict[Any, Any] = field(default_factory=dict)
    _group_state: dict[Any, tuple[Decimal, int, int]] = field(
        default_factory=dict, init=False, repr=False
    )
    _from_rows: bool = field(default=False, init=False, repr=False)
    _count_distinct: bool = field(default=False, init=False, repr=False)
    _distinct_counts: dict[Any, dict[tuple[str, Any], int]] = field(
        default_factory=dict, init=False, repr=False
    )
    _having: Predicate | None = field(default=None, init=False, repr=False)
    _feature_identity: str | None = field(default=None, init=False, repr=False)
    # Set when a cold rebuild refused the query (e.g. "float_not_exact"):
    # ``values`` then certify nothing and the answer comes from origin.
    uncacheable_reason: str | None = field(default=None, init=False)

    def _drop_state(self, uncacheable_reason: str | None = None) -> None:
        """Empty and unseed the cache so no stale value stays servable.

        With a reason, the query is marked uncacheable: ``process_event`` then
        never PRESERVEs or REPAIRs it, so every event leads to a rebuild.
        """
        self.values.clear()
        self._group_state.clear()
        self._distinct_counts.clear()
        self._from_rows = False
        self.uncacheable_reason = uncacheable_reason

    def _set_shape_profile(self, shape: QueryShape) -> None:
        from smplcache.context import semantic_identity

        if shape.topk is not None:
            raise ValueError("topk_requires_auxiliary_state")
        if (
            shape.count_distinct or shape.having is not None
        ) and not shape.is_supported:
            raise ValueError(shape.unsupported_reason)
        self._count_distinct = shape.count_distinct
        self._having = shape.having
        self._feature_identity = (
            semantic_identity(shape)
            if (shape.count_distinct or shape.having is not None)
            else None
        )

    def _change_distinct(
        self, shape: QueryShape, group: Any, row: Mapping[str, Any], delta: int
    ) -> None:
        raw = (
            shape.aggregate_filter.value(row, shape.agg_col)
            if shape.aggregate_filter
            else row.get(shape.agg_col or "")
        )
        if raw is None:
            return
        key = exact_value_key(raw, shape.distinct_text_profile)
        counts = self._distinct_counts.setdefault(group, {})
        new_count = counts.get(key, 0) + delta
        if new_count < 0:
            raise ValueError("distinct_refcount_underflow")
        if new_count == 0:
            counts.pop(key, None)
            if not counts:
                self._distinct_counts.pop(group, None)
        else:
            counts[key] = new_count

    def _apply_having(self, keys: Iterable[Any] | None = None) -> None:
        if self._having is not None:
            for key in list(self.values) if keys is None else keys:
                if key in self.values and not self._having.matches(
                    {AGGREGATE_VALUE: self.values[key]}
                ):
                    self.values.pop(key)

    def __post_init__(self) -> None:
        if not isinstance(self.values, Mapping):
            self.values = {}
            return
        normalized_values: dict[Any, Any] = {}
        for k, v in list(self.values.items()):
            norm_k = k if isinstance(k, tuple) else _normalize_group_atom(k)
            if isinstance(v, tuple) and len(v) == 2:
                s_dec = _to_decimal(v[0])
                n_int = int(v[1])
                self._group_state[norm_k] = (s_dec, n_int, max(1, n_int))
                normalized_values[norm_k] = (
                    (s_dec / Decimal(n_int)) if n_int > 0 else None
                )
            elif v is None:
                self._group_state[norm_k] = (Decimal(0), 0, 1)
                normalized_values[norm_k] = None
            else:
                d_val = _to_decimal(v)
                self._group_state[norm_k] = (d_val, 1, 1)
                normalized_values[norm_k] = d_val
        self.values = normalized_values

    @classmethod
    def from_rows(
        cls,
        shape: QueryShape,
        rows: Sequence[Mapping[str, Any]],
    ) -> AggregateCache:
        from smplcache.context import require_bound

        require_bound(shape)
        cache = cls()
        cache._set_shape_profile(shape)
        cache._from_rows = True
        if shape.agg_fn is None:
            return cache

        is_grouped = len(shape.group_cols) > 0
        if not is_grouped:
            cache._group_state[()] = (Decimal(0), 0, 0)

        for r in rows:
            lower_row = {str(k).lower(): v for k, v in r.items()}
            if not shape.required_evidence() <= lower_row.keys():
                raise ValueError("Incomplete aggregate seed evidence")
            matches, amount, non_null = _row_contribution(shape, lower_row)
            if not matches:
                continue
            g_key = shape.extract_group_key(lower_row)
            if shape.count_distinct:
                cache._change_distinct(shape, g_key, lower_row, 1)
            s_cur, n_cur, r_cur = cache._group_state.get(g_key, (Decimal(0), 0, 0))
            r_cur += 1
            n_cur += non_null
            s_cur = _decimal_add(s_cur, amount)
            cache._group_state[g_key] = (s_cur, n_cur, r_cur)

        for g_key in list(cache._group_state.keys()):
            cache._refresh_group_value(g_key, shape.agg_fn, is_grouped)
        cache._apply_having()
        return cache

    @classmethod
    def from_group_state(
        cls,
        shape: Any,
        group_stats: (
            Mapping[Any, tuple[Any, int, int] | tuple[Any, int] | Mapping[str, Any]]
            | Sequence[Mapping[str, Any]]
        ),
    ) -> AggregateCache:
        """
        Seed an `AggregateCache` with `_from_rows = True` directly from pre-aggregated
        group statistics `(sum_val, non_null_count, row_count)` computed by an external
        SQL engine (e.g., DuckDB, SQLite, PostgreSQL, or SQL Server) without pulling raw
        base rows into Python memory.
        """
        if isinstance(shape, QueryShape):
            from smplcache.context import require_bound

            require_bound(shape)
        cache = cls()
        if isinstance(shape, QueryShape):
            cache._set_shape_profile(shape)
            if shape.count_distinct:
                raise ValueError("distinct_refcounts_required")
        cache._from_rows = True
        agg_fn: AggFn | None = getattr(shape, "agg_fn", None)
        if agg_fn is None:
            return cache

        group_cols = tuple(getattr(shape, "group_cols", ()))
        is_grouped = len(group_cols) > 0
        if not is_grouped:
            cache._group_state[()] = (Decimal(0), 0, 0)

        def _norm_key(raw_k: Any) -> Any:
            if not is_grouped and raw_k in ((), None):
                return ()
            if isinstance(raw_k, tuple):
                if len(raw_k) == 0:
                    return ()
                if len(raw_k) == 1 and len(group_cols) == 1:
                    return _checked_group_atom(raw_k[0])
                return tuple(_checked_group_atom(x) for x in raw_k)
            return _checked_group_atom(raw_k)

        def _parse_stats_entry(entry: Any) -> tuple[Decimal, int, int]:
            if isinstance(entry, tuple):
                if len(entry) == 3:
                    raw_s, raw_n, raw_r = entry
                elif len(entry) == 2:
                    raw_s, raw_n = entry
                    raw_r = raw_n
                else:
                    raise ValueError(
                        "group_stats tuple must have 2 or 3 elements: (sum_val, non_null_count[, row_count])"
                    )
            elif isinstance(entry, Mapping):
                lower_e = {str(k).lower(): v for k, v in entry.items()}
                raw_s = lower_e.get(
                    "sum_val", lower_e.get("sum", lower_e.get("__sum_val", Decimal(0)))
                )
                raw_n = lower_e.get(
                    "non_null_count",
                    lower_e.get("count", lower_e.get("__non_null_count", 0)),
                )
                raw_r = lower_e.get(
                    "row_count",
                    lower_e.get("count_star", lower_e.get("__row_count", raw_n)),
                )
            else:
                raise TypeError(
                    f"Unsupported group_stats entry type: {type(entry).__name__}"
                )

            s_dec = Decimal(0) if raw_s is None else _aggregate_decimal(raw_s)
            n_int = 0 if raw_n is None else int(raw_n)
            r_int = 0 if raw_r is None else int(raw_r)
            if n_int < 0 or r_int < 0 or n_int > r_int:
                raise ValueError(
                    f"Invalid group state counts: non_null_count={n_int}, row_count={r_int}"
                )
            return (s_dec, n_int, r_int)

        if isinstance(group_stats, Mapping):
            for raw_k, entry in group_stats.items():
                norm_k = _norm_key(raw_k)
                hash(norm_k)
                s_dec, n_int, r_int = _parse_stats_entry(entry)
                if is_grouped and r_int <= 0:
                    continue
                cache._group_state[norm_k] = (s_dec, n_int, r_int)
        elif isinstance(group_stats, Sequence):
            col_names: list[str] = []
            for gc in group_cols:
                if isinstance(gc, tuple) and len(gc) == 2:
                    col_names.append(str(gc[1]).lower())
                else:
                    col_names.append(str(gc).lower())
            for row in group_stats:
                if not isinstance(row, Mapping):
                    raise TypeError("Sequence group_stats entries must be mappings")
                lower_row = {str(k).lower(): v for k, v in row.items()}
                if not is_grouped:
                    norm_k = ()
                elif len(col_names) == 1:
                    c0 = col_names[0]
                    raw_val = lower_row.get(c0, lower_row.get("__group_0"))
                    norm_k = _checked_group_atom(raw_val)
                else:
                    vals = [
                        _checked_group_atom(
                            lower_row.get(c, lower_row.get(f"__group_{idx}"))
                        )
                        for idx, c in enumerate(col_names)
                    ]
                    norm_k = tuple(vals)
                hash(norm_k)
                s_dec, n_int, r_int = _parse_stats_entry(lower_row)
                if is_grouped and r_int <= 0:
                    continue
                cache._group_state[norm_k] = (s_dec, n_int, r_int)
        else:
            raise TypeError(
                "group_stats must be a Mapping or Sequence of group state mappings"
            )

        for g_key in list(cache._group_state.keys()):
            cache._refresh_group_value(g_key, agg_fn, is_grouped)
        cache._apply_having()
        return cache

    def _refresh_group_value(
        self, g_key: Any, agg_fn: AggFn | None, is_grouped: bool
    ) -> None:
        s_val, n_cnt, r_cnt = self._group_state.get(g_key, (Decimal(0), 0, 0))
        if is_grouped and r_cnt <= 0:
            self._group_state.pop(g_key, None)
            self._distinct_counts.pop(g_key, None)
            self.values.pop(g_key, None)
            return

        if not is_grouped and r_cnt <= 0:
            if agg_fn in ("count", "count_star"):
                self.values[g_key] = Decimal(0)
            else:
                self.values[g_key] = None
            return

        if agg_fn == "count_star":
            self.values[g_key] = Decimal(r_cnt)
        elif agg_fn == "count":
            self.values[g_key] = Decimal(
                len(self._distinct_counts.get(g_key, {}))
                if self._count_distinct
                else n_cnt
            )
        elif agg_fn == "sum":
            self.values[g_key] = s_val if n_cnt > 0 else None
        elif agg_fn == "avg":
            self.values[g_key] = (s_val / Decimal(n_cnt)) if n_cnt > 0 else None

    def add(self, key: Any, amount: int | float | Decimal) -> None:
        if self._count_distinct or self._having is not None:
            raise ValueError("stateful_operator_requires_event")
        norm_k = key if isinstance(key, tuple) else _normalize_group_atom(key)
        d_amt = _to_decimal(amount)
        cur = _to_decimal(self.values.get(norm_k, Decimal(0)) or Decimal(0))
        new_val = cur + d_amt
        self.values[norm_k] = new_val
        s_cur, n_cur, r_cur = self._group_state.get(norm_k, (Decimal(0), 0, 0))
        self._group_state[norm_k] = (s_cur + d_amt, n_cur + 1, r_cur + 1)

    def sub(self, key: Any, amount: int | float | Decimal) -> None:
        if self._count_distinct or self._having is not None:
            raise ValueError("stateful_operator_requires_event")
        norm_k = key if isinstance(key, tuple) else _normalize_group_atom(key)
        d_amt = _to_decimal(amount)
        cur = _to_decimal(self.values.get(norm_k, Decimal(0)) or Decimal(0))
        new_val = cur - d_amt
        self.values[norm_k] = new_val
        s_cur, n_cur, r_cur = self._group_state.get(norm_k, (cur, 1, 1))
        self._group_state[norm_k] = (
            s_cur - d_amt,
            max(0, n_cur - 1),
            max(0, r_cur - 1),
        )


def row_matches_paid(row: Mapping[str, Any]) -> bool:
    """Legacy helper retained for backward-compatible imports."""
    return row.get("status") == "paid"


def _row_contribution(
    shape: QueryShape, row: Mapping[str, Any]
) -> tuple[bool, Decimal, int]:
    """
    Returns (matches_predicate, sum_delta, non_null_delta) for `row`.
    Raises TypeError/ValueError/InvalidOperation if types are invalid.
    """
    matches = shape.predicate.matches(row)
    if not matches:
        return False, Decimal(0), 0

    if shape.agg_fn == "count_star":
        return True, Decimal(0), 1

    raw_val = (
        shape.aggregate_filter.value(row, shape.agg_col)
        if shape.aggregate_filter
        else row.get(shape.agg_col) if shape.agg_col is not None else None
    )
    if raw_val is None:
        return True, Decimal(0), 0

    if shape.agg_fn == "count":
        return True, Decimal(0), 1

    if shape.agg_fn in ("sum", "avg"):
        return True, _aggregate_decimal(raw_val), 1

    raise ValueError(f"Unsupported aggregate function: {shape.agg_fn}")


def certify_event(shape: QueryShape, event: WriteEvent) -> Decision:
    from smplcache.context import require_bound

    require_bound(shape)
    shape_rel = normalize_relation(shape.relation)
    event_rel = normalize_relation(event.relation)

    resolved_clock = event.boundary_clock or (
        str(event.event_id)
        if event.event_id and str(event.event_id) != "unknown"
        else None
    )
    cert = Certificate(
        shape=shape.name,
        event_id=str(event.event_id),
        relation=event_rel or event.relation,
        decision_kind=DecisionKind.PRESERVE,
        reason_code="",
        boundary_clock=resolved_clock,
        context_cache_key=shape.bound_context_key,
    )

    if not shape.is_supported:
        if (
            "min" in shape.unsupported_reason.lower()
            or "max" in shape.unsupported_reason.lower()
        ):
            cert.required_evidence = ["auxiliary_extremum_state"]
            return Decision.unsupported("min_max_requires_auxiliary_state", cert)
        return Decision.unsupported(
            shape.unsupported_reason or "unsupported_shape", cert
        )

    if shape.topk is not None:
        return Decision.unsupported("topk_requires_auxiliary_state", cert)

    if shape.agg_fn is not None and shape.agg_fn not in (
        "sum",
        "count",
        "count_star",
        "avg",
    ):
        if "min" in str(shape.agg_fn).lower() or "max" in str(shape.agg_fn).lower():
            cert.required_evidence = ["auxiliary_extremum_state"]
            return Decision.unsupported("min_max_requires_auxiliary_state", cert)
        return Decision.unsupported(f"unsupported_agg_fn: {shape.agg_fn}", cert)

    # Schema evolution or transaction boundary violations on wildcard/target relation fail closed
    explicit_op = event.explicit_operation.upper() if event.explicit_operation else None
    if event.schema_change or explicit_op in ("SCHEMA_CHANGE", "DDL"):
        if _ambiguous_relation(shape_rel, event_rel):
            return Decision.invalidate("ambiguous_relation", cert)
        if event.relation.strip() in ("*", "") or event_rel == shape_rel:
            return Decision.invalidate("schema_evolution", cert)
        return Decision.preserve("unrelated_relation", cert)

    if explicit_op == "TX_VIOLATION":
        if _ambiguous_relation(shape_rel, event_rel):
            return Decision.invalidate("ambiguous_relation", cert)
        if event.relation.strip() in ("*", "") or event_rel == shape_rel:
            return Decision.invalidate("transaction_boundary_violation", cert)
        return Decision.preserve("unrelated_relation", cert)

    # Rule 1: Relation mismatch after normalization -> preserve unrelated_relation
    if event_rel in ("", "*") or _ambiguous_relation(shape_rel, event_rel):
        return Decision.invalidate("ambiguous_relation", cert)
    if event_rel != shape_rel:
        return Decision.preserve("unrelated_relation", cert)

    if explicit_op == "TRUNCATE":
        return Decision.invalidate("truncate_event", cert)

    has_completeness_flags = (
        event.old_image_complete is not None
        or event.new_image_complete is not None
        or event.changed_cols_complete is not None
    )
    if has_completeness_flags:
        cert.operation = event.operation
        cert.old_image_complete = bool(event.old_image_complete)
        cert.new_image_complete = bool(event.new_image_complete)
        cert.changed_cols_complete = bool(event.changed_cols_complete)

    if explicit_op == "UNKNOWN":
        return Decision.invalidate("unknown_operation", cert)

    if explicit_op and explicit_op not in ("INSERT", "UPDATE", "DELETE"):
        return Decision.invalidate("unsupported_event_operation", cert)

    old_map = {str(k).lower(): v for k, v in (event.old or {}).items()}
    new_map = {str(k).lower(): v for k, v in (event.new or {}).items()}
    caller_cols = frozenset(str(c).lower() for c in (event.changed_cols or set()))
    unavail_cols = frozenset(str(c).lower() for c in (event.unavailable_cols or set()))

    if (
        shape.context_columns
        and (explicit_op in ("UPDATE", "DELETE") or old_map)
        and (
            not shape.context_columns <= old_map.keys()
            or bool(shape.context_columns & unavail_cols)
            or event.old_image_complete is False
        )
    ):
        cert.required_evidence = sorted(shape.context_columns)
        cert.available_evidence = sorted(old_map.keys())
        return Decision.invalidate("context_column_changed", cert)

    if (explicit_op == "UPDATE" or (old_map and new_map)) and not (
        shape.predicate_cols <= old_map.keys()
    ):
        try:
            shape.predicate.terms
            extended_predicate = shape.aggregate_filter is not None
        except ValueError:
            extended_predicate = True
        if extended_predicate and shape.predicate_cols & (
            new_map.keys() | caller_cols | unavail_cols
        ):
            cert.required_evidence = sorted(shape.required_evidence())
            cert.available_evidence = sorted(old_map.keys() & new_map.keys())
            return Decision.invalidate("old_image_incomplete", cert)

    for row in (old_map, new_map):
        group_vals = [row.get(col) for col in shape.group_cols]
        agg_val = (
            row.get(shape.agg_col)
            if shape.agg_fn in ("sum", "avg") and shape.agg_col is not None
            else None
        )
        if any(isinstance(v, bool) for v in group_vals) or isinstance(agg_val, bool):
            return Decision.invalidate("invalid_evidence_type", cert)
        if (
            any(isinstance(v, float) for v in group_vals)
            or isinstance(agg_val, float)
            or any(isinstance(row.get(col), float) for col in shape.predicate_cols)
        ):
            return Decision.invalidate(FloatNotExact.reason, cert)

    if not (
        all(_supported_row_value(v) for v in old_map.values())
        and all(_supported_row_value(v) for v in new_map.values())
    ):
        return Decision.invalidate("unsupported_row_value", cert)

    if has_completeness_flags:
        eff_op = explicit_op or event.operation
        if eff_op == "UPDATE":
            if not (event.old_image_complete and event.new_image_complete):
                return Decision.invalidate("incomplete_update_images", cert)
            if event.changed_cols_complete is False:
                return Decision.invalidate("unknown_changed_columns", cert)
            if not (shape.fingerprint() <= old_map.keys()):
                return Decision.invalidate("missing_evidence_old", cert)
            if not (shape.fingerprint() <= new_map.keys()):
                return Decision.invalidate("missing_evidence_new", cert)
        elif eff_op == "INSERT":
            if old_map or not event.new_image_complete:
                return Decision.invalidate(
                    "incomplete_or_conflicting_insert_image", cert
                )
            if not (shape.fingerprint() <= new_map.keys()):
                return Decision.invalidate("missing_evidence_new", cert)
        elif eff_op == "DELETE":
            if new_map or not event.old_image_complete:
                return Decision.invalidate(
                    "incomplete_or_conflicting_delete_image", cert
                )
            if not (shape.fingerprint() <= old_map.keys()):
                return Decision.invalidate("missing_evidence_old", cert)

    if unavail_cols & shape.security_cols:
        return Decision.invalidate("security_column_changed", cert)

    if unavail_cols & shape.fingerprint():
        cert.required_evidence = sorted(
            shape.required_evidence() or shape.fingerprint()
        )
        cert.available_evidence = sorted(
            (old_map.keys() & new_map.keys())
            if (old_map and new_map)
            else (new_map.keys() or old_map.keys())
        )
        return Decision.invalidate("missing_evidence_for_repair", cert)

    if explicit_op:
        op = explicit_op
        if op == "INSERT" and (old_map or not new_map):
            return Decision.invalidate("invalid_event_payload", cert)
        if op == "DELETE" and (new_map or not old_map):
            return Decision.invalidate("invalid_event_payload", cert)
        if op == "UPDATE" and (not old_map or not new_map):
            cert.required_evidence = sorted(shape.required_evidence())
            cert.available_evidence = sorted(old_map.keys() & new_map.keys())
            return Decision.invalidate("missing_evidence_for_repair", cert)
    else:
        if not old_map and new_map:
            op = "INSERT"
        elif old_map and not new_map:
            op = "DELETE"
        elif old_map and new_map:
            op = "UPDATE"
        else:
            op = "EMPTY"

    # Rule 2: Derive changed_cols from old/new; if caller supplies it and they disagree -> invalidate
    if op == "INSERT":
        derived_cols = frozenset(new_map.keys()) | unavail_cols
        if caller_cols and (caller_cols - unavail_cols) != frozenset(new_map.keys()):
            return Decision.invalidate("changed_cols_mismatch", cert)
    elif op == "DELETE":
        derived_cols = frozenset(old_map.keys()) | unavail_cols
        if caller_cols and (caller_cols - unavail_cols) != frozenset(old_map.keys()):
            return Decision.invalidate("changed_cols_mismatch", cert)
    elif op == "UPDATE":
        common_keys = old_map.keys() & new_map.keys()
        known_diff = frozenset(
            k for k in common_keys if not _values_equal(old_map[k], new_map[k])
        )
        known_same = frozenset(
            k for k in common_keys if _values_equal(old_map[k], new_map[k])
        )
        sym_diff = frozenset(old_map.keys() ^ new_map.keys())
        derived_cols = known_diff | sym_diff | unavail_cols | caller_cols
        if caller_cols:
            non_unavail_caller = caller_cols - unavail_cols
            if not (known_diff <= non_unavail_caller) or (
                non_unavail_caller & known_same
            ):
                return Decision.invalidate("changed_cols_mismatch", cert)
            if not sym_diff and non_unavail_caller != known_diff:
                return Decision.invalidate("changed_cols_mismatch", cert)
    else:
        derived_cols = unavail_cols

    if op == "EMPTY":
        if not caller_cols and not unavail_cols:
            return Decision.invalidate("missing_evidence_for_repair", cert)
        effective_changed = caller_cols | unavail_cols
    else:
        effective_changed = derived_cols

    # Rule 3: INSERT or DELETE on the relation is never disjoint; go to the repair check.
    # Rule 4: Changed columns disjoint from fingerprint() -> preserve disjoint_columns.
    if op not in ("INSERT", "DELETE"):
        if not (effective_changed & shape.fingerprint()):
            return Decision.preserve("disjoint_columns", cert)

    # Rule 5: Any changed column in security_cols or projection_cols (non-aggregate shape) -> invalidate
    if (effective_changed & shape.security_cols) or (
        op in ("INSERT", "DELETE") and shape.security_cols
    ):
        return Decision.invalidate("security_column_changed", cert)

    if shape.agg_fn is None:
        return Decision.invalidate("shape_intersected", cert)

    if shape._has_unparsed_predicate:
        cert.required_evidence = sorted(shape.required_evidence())
        cert.available_evidence = sorted(
            (old_map.keys() & new_map.keys())
            if op == "UPDATE"
            else (new_map.keys() if op == "INSERT" else old_map.keys())
        )
        return Decision.invalidate("missing_evidence_for_repair", cert)

    # Rule 6: Repair only if agg_fn has a repair program and required_evidence() is covered
    # on old and new separately (not on their union).
    req = shape.required_evidence()
    cert.required_evidence = sorted(req)

    if op == "UPDATE":
        avail_old = set(old_map.keys())
        avail_new = set(new_map.keys())
        cert.available_evidence = sorted(avail_old & avail_new)
        if not (req <= avail_old and req <= avail_new):
            return Decision.invalidate("missing_evidence_for_repair", cert)
    elif op == "INSERT":
        avail_new = set(new_map.keys())
        cert.available_evidence = sorted(avail_new)
        if not (req <= avail_new):
            return Decision.invalidate("missing_evidence_for_repair", cert)
    elif op == "DELETE":
        avail_old = set(old_map.keys())
        cert.available_evidence = sorted(avail_old)
        if not (req <= avail_old):
            return Decision.invalidate("missing_evidence_for_repair", cert)
    else:
        cert.available_evidence = []
        return Decision.invalidate("missing_evidence_for_repair", cert)

    try:
        old_in, old_sum, old_n = (
            _row_contribution(shape, old_map)
            if op in ("UPDATE", "DELETE")
            else (False, Decimal(0), 0)
        )
        new_in, new_sum, new_n = (
            _row_contribution(shape, new_map)
            if op in ("UPDATE", "INSERT")
            else (False, Decimal(0), 0)
        )
        for row in (old_map, new_map):
            if row:
                hash(shape.extract_group_key(row))
    except FloatNotExact:
        return Decision.invalidate(FloatNotExact.reason, cert)
    except (TypeError, ValueError, InvalidOperation):
        return Decision.invalidate("invalid_evidence_type", cert)

    cert.repair_program = (
        f"{'count_distinct' if shape.count_distinct else shape.agg_fn}_by_group"
    )
    if shape.having is not None:
        cert.repair_program += "_then_having"

    if op == "UPDATE":
        old_group = shape.extract_group_key(old_map)
        new_group = shape.extract_group_key(new_map)

        if not old_in and not new_in:
            cert.repair_program = None
            return Decision.preserve("noop_update", cert)

        if (
            old_in
            and new_in
            and _values_equal(old_group, new_group)
            and old_sum == new_sum
            and old_n == new_n
            and not shape.count_distinct
        ):
            cert.repair_program = None
            return Decision.preserve("noop_update", cert)

        if not old_in and new_in:
            return Decision.repair("predicate_entry", cert)
        if old_in and not new_in:
            return Decision.repair("predicate_exit", cert)
        if not _values_equal(old_group, new_group):
            return Decision.repair("group_move", cert)
        return Decision.repair("value_change", cert)

    if op == "INSERT":
        return Decision.repair("insert", cert)
    return Decision.repair("delete", cert)


def _keeps_refused_cache(uncacheable_reason: str | None, decision: Decision) -> bool:
    """Whether ``decision`` would PRESERVE or REPAIR a refused cache.

    A cache whose rebuild refused the source evidence holds nothing to
    preserve or repair; only a clean rebuild may make the query cacheable
    again, so the caller turns such a decision into an INVALIDATE naming the
    refusal.
    """
    return uncacheable_reason is not None and decision.kind in (
        DecisionKind.PRESERVE,
        DecisionKind.REPAIR,
    )


def process_event(
    shape: QueryShape, cache: AggregateCache, event: WriteEvent
) -> Decision:
    decision = certify_event(shape, event)
    if _keeps_refused_cache(cache.uncacheable_reason, decision):
        return Decision.invalidate(str(cache.uncacheable_reason), decision.certificate)
    if decision.kind in (DecisionKind.PRESERVE, DecisionKind.REPAIR) and (
        shape.count_distinct
        or shape.having is not None
        or cache._feature_identity is not None
    ):
        from smplcache.context import semantic_identity

        if cache._feature_identity != semantic_identity(shape):
            cache.values.clear()
            cache._group_state.clear()
            cache._distinct_counts.clear()
            cache._from_rows = False
            return Decision.invalidate("stateful_shape_mismatch", decision.certificate)

        if not cache._from_rows:
            return Decision.invalidate("missing_aggregate_state", decision.certificate)

    if decision.kind != DecisionKind.REPAIR:
        if (
            decision.kind in (DecisionKind.INVALIDATE, DecisionKind.UNSUPPORTED)
            and cache._feature_identity is not None
        ):
            cache.values.clear()
            cache._group_state.clear()
            cache._distinct_counts.clear()
            cache._from_rows = False
        return decision

    if not cache._from_rows:
        return Decision.invalidate("missing_aggregate_state", decision.certificate)

    try:
        old_map = {str(k).lower(): v for k, v in (event.old or {}).items()}
        new_map = {str(k).lower(): v for k, v in (event.new or {}).items()}
        op = event.operation

        old_in, old_sum, old_n = (
            _row_contribution(shape, old_map)
            if op in ("UPDATE", "DELETE")
            else (False, Decimal(0), 0)
        )
        new_in, new_sum, new_n = (
            _row_contribution(shape, new_map)
            if op in ("UPDATE", "INSERT")
            else (False, Decimal(0), 0)
        )

        is_grouped = len(shape.group_cols) > 0
        touched_groups: list[Any] = []

        if old_in:
            old_group = shape.extract_group_key(old_map)
            if shape.count_distinct:
                cache._change_distinct(shape, old_group, old_map, -1)
            if old_group not in cache._group_state and old_group in cache.values:
                init_v = cache.values[old_group]
                if shape.agg_fn in ("count", "count_star"):
                    cnt_v = int(_to_decimal(init_v))
                    cache._group_state[old_group] = (Decimal(0), cnt_v, cnt_v)
                else:
                    cache._group_state[old_group] = (
                        _to_decimal(init_v),
                        1,
                        1,
                    )
            s_cur, n_cur, r_cur = cache._group_state.get(old_group, (Decimal(0), 0, 0))
            cache._group_state[old_group] = (
                _decimal_add(s_cur, old_sum.copy_negate()),
                n_cur - old_n,
                r_cur - 1,
            )
            touched_groups.append(old_group)

        if new_in:
            new_group = shape.extract_group_key(new_map)
            if shape.count_distinct:
                cache._change_distinct(shape, new_group, new_map, 1)
            if new_group not in cache._group_state and new_group in cache.values:
                init_v = cache.values[new_group]
                if shape.agg_fn in ("count", "count_star"):
                    cnt_v = int(_to_decimal(init_v))
                    cache._group_state[new_group] = (Decimal(0), cnt_v, cnt_v)
                else:
                    cache._group_state[new_group] = (
                        _to_decimal(init_v),
                        1,
                        1,
                    )
            s_cur, n_cur, r_cur = cache._group_state.get(new_group, (Decimal(0), 0, 0))
            cache._group_state[new_group] = (
                _decimal_add(s_cur, new_sum),
                n_cur + new_n,
                r_cur + 1,
            )
            if new_group not in touched_groups:
                touched_groups.append(new_group)

        for g_key in touched_groups:
            cache._refresh_group_value(g_key, shape.agg_fn, is_grouped)
        cache._apply_having(touched_groups)

    except (TypeError, ValueError, InvalidOperation, ZeroDivisionError) as exc:
        reason = (
            FloatNotExact.reason
            if isinstance(exc, FloatNotExact)
            else "repair_type_error"
        )
        if shape.count_distinct or shape.having is not None:
            cache.values.clear()
            cache._group_state.clear()
            cache._distinct_counts.clear()
            cache._from_rows = False
        return Decision.invalidate(reason, decision.certificate)

    return decision
