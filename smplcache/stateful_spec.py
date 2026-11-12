# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Immutable admission profiles for stateful SQL operators."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from .predicates import FloatNotExact, SourceTypeRefused

AGGREGATE_VALUE = "__smpl_aggregate_value"
POSTGRES_C_PROFILE = "postgres_c"
"""PostgreSQL 16 text/varchar under the built-in "C" collation, UTF-8 database."""


def exact_value_key(value: Any, text_profile: str | None = None) -> tuple[str, Any]:
    if type(value) is int:
        return ("number", Decimal(value))
    if isinstance(value, Decimal) and value.is_finite():
        return ("number", value)
    if (
        type(value) is str
        and text_profile == "ascii_binary"
        and value.isascii()
        and "\x00" not in value
        and not value.endswith(" ")
    ):
        # SQL Server comparison padding is outside this common binary profile.
        return ("text", value)
    if type(value) is str and text_profile == POSTGRES_C_PROFILE and _utf8(value):
        # PostgreSQL "C" compares raw UTF-8 bytes and keeps trailing spaces. The
        # code point order of a Python str is that byte order (UTF-8 is order
        # preserving), and str equality is exact, so the value is its own key.
        return ("text", value)
    if isinstance(value, float):
        # A binary float is not an exact key; refuse it as a named outcome.
        # The message is the reason code: top-k and set handlers report it.
        raise FloatNotExact("float_not_exact")
    raise SourceTypeRefused(
        "stateful_value_type_or_collation_unverified",
        reason="stateful_value_type_or_collation_unverified",
    )


def _utf8(value: str) -> bool:
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return "\x00" not in value


@dataclass(frozen=True)
class OrderTerm:
    column: str
    descending: bool = False
    nulls_first: bool = False

    def __post_init__(self) -> None:
        if (
            type(self.column) is not str
            or not self.column
            or type(self.descending) is not bool
            or type(self.nulls_first) is not bool
        ):
            raise ValueError("topk_order_term_not_admitted")
        object.__setattr__(self, "column", self.column.lower())


@dataclass(frozen=True)
class TopKSpec:
    columns: tuple[str, ...]
    order: tuple[OrderTerm, ...]
    unique_key: tuple[str, ...]
    limit: int
    buffer: int
    text_profile: str | None = None

    def __post_init__(self) -> None:
        if any(
            type(c) is not str or not c for c in (*self.columns, *self.unique_key)
        ) or any(not isinstance(t, OrderTerm) for t in self.order):
            raise ValueError("topk_columns_not_admitted")
        object.__setattr__(self, "columns", tuple(c.lower() for c in self.columns))
        object.__setattr__(
            self, "unique_key", tuple(c.lower() for c in self.unique_key)
        )
        object.__setattr__(self, "order", tuple(self.order))
        if len({term.column for term in self.order}) != len(self.order):
            raise ValueError("topk_duplicate_order_column")
        if type(self.limit) is not int or self.limit < 1:
            raise ValueError("topk_limit_not_positive_integer")
        if type(self.buffer) is not int or self.buffer < 0:
            raise ValueError("topk_buffer_not_nonnegative_integer")
        if (
            not self.columns
            or not self.order
            or not self.unique_key
            or not set(self.unique_key) <= {term.column for term in self.order}
        ):
            raise ValueError("topk_total_order_required")
