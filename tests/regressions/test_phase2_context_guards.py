# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
import pytest

from smplcache import (
    InMemoryStoreAdapter,
    QueryShape,
    ReadContext,
    RedisStoreAdapter,
    cache_key,
    parse_sql,
)
from smplcache.context import MissingReadContext


@pytest.mark.parametrize("store_type", [InMemoryStoreAdapter, RedisStoreAdapter])
def test_contextless_shape_cannot_alias_a_scoped_key(store_type):
    shape = QueryShape(
        "orders",
        agg_fn="sum",
        agg_col="amount",
        context_bindings={"tenant_id": "tenant_id"},
    )
    context = ReadContext({"tenant_id": 7})
    key = cache_key(shape, context)
    store = store_type()
    store.set(key, {"tenant": 7})
    assert store.get(shape, context) == {"tenant": 7}
    impostor = QueryShape("orders", name=str(key))
    with pytest.raises(MissingReadContext):
        store.get(impostor)


@pytest.mark.parametrize("target", ["json(1)", "jsonb(1)"])
def test_jwt_cast_modifiers_are_not_discarded(target):
    result = parse_sql(
        f"SELECT SUM(amount) FROM orders WHERE tenant = (current_setting('request.jwt.claims')::{target} ->> 'tenant')"
    )
    assert not result.is_supported


@pytest.mark.parametrize("target", ["json", "jsonb"])
def test_plain_jwt_cast_is_still_admitted(target):
    result = parse_sql(
        f"SELECT SUM(amount) FROM orders WHERE tenant = (current_setting('request.jwt.claims')::{target} ->> 'tenant')"
    )
    assert result.is_supported


def test_modifier_text_inside_a_setting_name_is_not_a_type_modifier():
    result = parse_sql(
        "SELECT SUM(amount) FROM orders WHERE tenant = CAST(current_setting('json(1)') AS INT)"
    )
    assert result.is_supported


def test_cold_context_requires_binding_before_reading_rows():
    from unittest.mock import patch
    from smplcache import ColdRebuildSubstrate

    shape = parse_sql(
        "SELECT SUM(amount) FROM orders WHERE tenant = CAST(current_setting('tenant') AS INT)"
    ).shape
    assert shape is not None
    substrate = ColdRebuildSubstrate()
    try:
        with patch.object(
            substrate,
            "fetch_table_rows",
            side_effect=AssertionError("unbound row read"),
        ):
            with pytest.raises(MissingReadContext):
                substrate.rebuild_aggregate_cache(shape)
    finally:
        substrate.close()
