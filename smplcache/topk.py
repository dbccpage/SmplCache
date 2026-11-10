# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Exact bounded top-k over a declared, non-NULL unique ordering key.

The retained prefix is always ahead of every unknown row. A monotone frontier
prevents worse insertions from filling holes left by deletes. Exhaustion requires
a new consistent snapshot. The source must enforce the declared unique key and
deliver an ordered, gap-free, exactly-once stream (the WAL/registry owner handles
duplicate delivery). Seed sorting costs O(N log N); retained state is O(k+B),
with O(k+B) list shifts and comparisons per event.
"""

from __future__ import annotations

from copy import copy
from functools import cmp_to_key
from typing import Any, Mapping, Sequence

from smplcache.context import require_bound, semantic_identity
from smplcache.smplcache import (
    Certificate,
    Decision,
    DecisionKind,
    QueryShape,
    WriteEvent,
    certify_event,
)
from smplcache.stateful_spec import exact_value_key


class TopKCache:
    def __init__(self, shape: QueryShape) -> None:
        require_bound(shape)
        if not shape.is_supported or shape.topk is None:
            raise ValueError("topk_shape_required")
        self.shape = shape
        self.spec = shape.topk
        self._identity = semantic_identity(shape)
        self._rows: list[dict[str, Any]] = []
        self._frontier: dict[str, Any] | None = None
        self._total = 0
        self.is_invalidated = True
        self.values: dict[int, tuple[Any, ...]] = {}

    def _row(self, row: Mapping[str, Any]) -> dict[str, Any]:
        lower = {str(k).lower(): v for k, v in row.items()}
        if not self.shape.required_evidence() <= lower.keys():
            raise ValueError("topk_incomplete_evidence")
        result = {c: lower[c] for c in self.shape.required_evidence()}
        for c in set(self.spec.columns) | {t.column for t in self.spec.order}:
            if result[c] is not None:
                exact_value_key(result[c], self.spec.text_profile)
        self._key(result)
        return result

    def _key(self, row: Mapping[str, Any]) -> tuple[Any, ...]:
        if any(row[c] is None for c in self.spec.unique_key):
            raise ValueError("topk_unique_key_null")
        return tuple(
            exact_value_key(row[c], self.spec.text_profile)
            for c in self.spec.unique_key
        )

    def _compare(self, a: Mapping[str, Any], b: Mapping[str, Any]) -> int:
        for term in self.spec.order:
            av, bv = a[term.column], b[term.column]
            if av is None or bv is None:
                if av is bv:
                    continue
                return (
                    (-1 if term.nulls_first else 1)
                    if av is None
                    else (1 if term.nulls_first else -1)
                )
            ak, bk = exact_value_key(av, self.spec.text_profile), exact_value_key(
                bv, self.spec.text_profile
            )
            if ak[0] != bk[0]:
                raise ValueError("topk_mixed_order_types")
            sign = (ak[1] > bk[1]) - (ak[1] < bk[1])
            if sign:
                return -sign if term.descending else sign
        return 0

    def _publish(self) -> None:
        self.values = {
            i: tuple(row[c] for c in self.spec.columns)
            for i, row in enumerate(self._rows[: self.spec.limit])
        }

    @classmethod
    def from_rows(
        cls, shape: QueryShape, rows: Sequence[Mapping[str, Any]]
    ) -> TopKCache:
        cache = cls(shape)
        cache.rebuild(rows)
        return cache

    def rebuild(self, rows: Sequence[Mapping[str, Any]]) -> None:
        self.invalidate()
        candidate = TopKCache(self.shape)
        seen = set()
        for raw in rows:
            lower = {str(k).lower(): v for k, v in raw.items()}
            if not self.shape.required_evidence() <= lower.keys():
                raise ValueError("topk_incomplete_evidence")
            if not self.shape.predicate.matches(lower):
                continue
            row = candidate._row(lower)
            key = candidate._key(row)
            if key in seen:
                raise ValueError("topk_unique_key_duplicate")
            seen.add(key)
            candidate._rows.append(row)
        candidate._rows.sort(key=cmp_to_key(candidate._compare))
        candidate._total = len(candidate._rows)
        capacity = self.spec.limit + self.spec.buffer
        if candidate._total > capacity:
            candidate._frontier = candidate._rows[capacity]
            candidate._rows = candidate._rows[:capacity]
        candidate.is_invalidated = False
        candidate._publish()
        self.__dict__.update(candidate.__dict__)

    def invalidate(self) -> None:
        self.is_invalidated = True
        self.values.clear()
        self._rows.clear()
        self._frontier = None
        self._total = 0

    def _remove(self, row: dict[str, Any]) -> None:
        key = self._key(row)
        found = next((i for i, r in enumerate(self._rows) if self._key(r) == key), None)
        if found is not None:
            if self._rows[found] != row:
                raise ValueError("topk_old_image_disagrees")
            self._rows.pop(found)
        elif (
            self._frontier is None
            or self._compare(row, self._frontier) < 0
            or self._total <= len(self._rows)
        ):
            raise ValueError("topk_old_row_missing")
        self._total -= 1
        if self._total == len(self._rows):
            self._frontier = None

    def _insert(self, row: dict[str, Any]) -> None:
        key = self._key(row)
        if any(self._key(r) == key for r in self._rows):
            raise ValueError("topk_unique_key_duplicate")
        self._total += 1
        if self._frontier is not None and self._compare(row, self._frontier) >= 0:
            return
        index = next(
            (i for i, r in enumerate(self._rows) if self._compare(row, r) < 0),
            len(self._rows),
        )
        self._rows.insert(index, row)
        if len(self._rows) > self.spec.limit + self.spec.buffer:
            removed = self._rows.pop()
            if self._frontier is None or self._compare(removed, self._frontier) < 0:
                self._frontier = removed

    def process(self, event: WriteEvent) -> Decision:
        # Reuse the existing event, schema, security, context and row-evidence gate.
        shadow = copy(self.shape)
        # Private classifier view; never mutate the caller's frozen/bound shape.
        object.__setattr__(shadow, "topk", None)
        object.__setattr__(shadow, "agg_fn", "count_star")
        object.__setattr__(
            shadow, "_explicit_projection_cols", self.shape.fingerprint()
        )
        decision = certify_event(shadow, event)
        cert = decision.certificate
        if semantic_identity(self.shape) != self._identity:
            decision = Decision.invalidate("stateful_shape_mismatch", cert)
        if decision.kind in (DecisionKind.INVALIDATE, DecisionKind.UNSUPPORTED):
            self.invalidate()
            return decision
        if self.is_invalidated:
            return Decision.invalidate("topk_state_invalidated", cert)
        if decision.kind == DecisionKind.PRESERVE and decision.reason != "noop_update":
            return decision
        cert.required_evidence = sorted(self.shape.required_evidence())
        try:
            old = self._row(event.old) if event.old else None
            new = self._row(event.new) if event.new else None
            if old is not None and self.shape.predicate.matches(old):
                self._remove(old)
            if new is not None and self.shape.predicate.matches(new):
                self._insert(new)
            if self._total < len(self._rows):
                raise ValueError("topk_population_disagrees")
            if self._total > len(self._rows) and len(self._rows) < self.spec.limit:
                self.invalidate()
                return Decision.invalidate("topk_buffer_exhausted", cert)
            self._publish()
        except (TypeError, ValueError, KeyError) as exc:
            self.invalidate()
            return Decision.invalidate(str(exc) or "topk_invalid_evidence", cert)
        cert.repair_program = "topk_bounded_prefix"
        return Decision.repair("topk_delta", cert)

    def checkpoint_state(self) -> dict[str, Any]:
        from smplcache.store_adapter import _encode_typed_item

        return {
            "type": "TopKCache",
            "identity": self._identity,
            "rows": _encode_typed_item(self._rows),
            "frontier": _encode_typed_item(self._frontier),
            "total": self._total,
            "is_invalidated": self.is_invalidated,
        }

    def restore_checkpoint(self, state: Mapping[str, Any]) -> None:
        from smplcache.store_adapter import _decode_typed_item

        if state.get(
            "identity"
        ) != self._identity or self._identity != semantic_identity(self.shape):
            raise ValueError("checkpoint topk identity mismatch")
        candidate = TopKCache(self.shape)
        rows, frontier = _decode_typed_item(state["rows"]), _decode_typed_item(
            state["frontier"]
        )
        total, invalid = state["total"], state["is_invalidated"]
        if (
            type(total) is not int
            or total < 0
            or type(invalid) is not bool
            or not isinstance(rows, list)
        ):
            raise ValueError("checkpoint topk evidence invalid")
        candidate._rows = [candidate._row(r) for r in rows]
        candidate._frontier = candidate._row(frontier) if frontier is not None else None
        candidate._total, candidate.is_invalidated = total, invalid
        if invalid:
            if rows or frontier is not None or total != 0:
                raise ValueError("checkpoint invalid topk retains evidence")
        else:
            if not len(rows) <= min(total, self.spec.limit + self.spec.buffer):
                raise ValueError("checkpoint topk population invalid")
            if len({candidate._key(r) for r in candidate._rows}) != len(rows):
                raise ValueError("checkpoint topk duplicate key")
            if any(
                candidate._compare(a, b) >= 0
                for a, b in zip(candidate._rows, candidate._rows[1:])
            ):
                raise ValueError("checkpoint topk order invalid")
            if any(not self.shape.predicate.matches(r) for r in candidate._rows):
                raise ValueError("checkpoint topk membership invalid")
            if total > len(rows):
                if (
                    frontier is None
                    or len(rows) < self.spec.limit
                    or any(
                        candidate._compare(r, frontier) >= 0 for r in candidate._rows
                    )
                ):
                    raise ValueError("checkpoint topk frontier invalid")
            elif frontier is not None:
                raise ValueError("checkpoint topk unexpected frontier")
            candidate._publish()
        self.__dict__.update(candidate.__dict__)
