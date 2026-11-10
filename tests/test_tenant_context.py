# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Context isolation, typed identities, and independent SQLite delta oracles."""

from dataclasses import FrozenInstanceError, replace
from decimal import Decimal, localcontext
from functools import lru_cache
import sqlite3

import fakeredis

from hypothesis import given, settings, strategies as st
import pytest

from smplcache import (
    AggregateCache,
    ContextPartitionedCache,
    DecisionKind,
    MissingReadContext,
    QueryShape,
    ReadContext,
    WriteEvent,
    bind_context,
    cache_key,
    certify_event,
    parse_sql,
    process_event,
)
from smplcache.context import ContextParam, context_params
from smplcache.store_adapter import (
    InMemoryStoreAdapter,
    RedisStoreAdapter,
    RegisteredShapesRegistry,
    StoreApplicationError,
)
from tests.oracle import query_oracle

# SQL remains independent from the production predicate renderer and binder.
CASES = {
    "policy_tenant": ("postgres", "", "app.tenant_id", "tenant_id", [7, 8], True),
    "policy_jwt": ("postgres", "", "jwt.sub", "owner", ["u7", "u8"], True),
    "policy_session": ("tsql", "", "session.tenant", "tenant_id", [7, 8], True),
    "pg_setting": (
        "postgres",
        "tenant_id = current_setting('app.tenant_id')::int",
        "app.tenant_id",
        "tenant_id",
        [7, 8],
        False,
    ),
    "pg_setting_text": (
        "postgres",
        "owner = current_setting('app.owner', true)",
        "app.owner",
        "owner",
        ["u7", "u8"],
        False,
    ),
    "pg_user": (
        "postgres",
        "owner = current_user",
        "role",
        "owner",
        ["u7", "u8"],
        False,
    ),
    "pg_role": (
        "postgres",
        "owner = current_role",
        "role",
        "owner",
        ["u7", "u8"],
        False,
    ),
    "pg_session_user": (
        "postgres",
        "owner = session_user",
        "session_user",
        "owner",
        ["u7", "u8"],
        False,
    ),
    "jwt_sub": (
        "postgres",
        "owner = current_setting('request.jwt.claims')::jsonb ->> 'sub'",
        "jwt.sub",
        "owner",
        ["u7", "u8"],
        False,
    ),
    "jwt_nested": (
        "postgres",
        "owner = (current_setting('request.jwt.claims')::json -> 'a') ->> 'b'",
        "jwt.a.b",
        "owner",
        ["u7", "u8"],
        False,
    ),
    "tsql_session": (
        "tsql",
        "tenant_id = SESSION_CONTEXT(N'tenant')",
        "session.tenant",
        "tenant_id",
        [7, 8],
        False,
    ),
    "tsql_user": ("tsql", "owner = USER_NAME()", "role", "owner", ["u7", "u8"], False),
    "tsql_login": (
        "tsql",
        "owner = SUSER_SNAME()",
        "login_role",
        "owner",
        ["u7", "u8"],
        False,
    ),
}


@lru_cache(maxsize=None)
def case_shape(case, aggregate="COUNT(*)"):
    dialect, pred, key, col, values, policy = CASES[case]
    sql = f"SELECT {aggregate} FROM orders" + (" WHERE " + pred if pred else "")
    parsed = parse_sql(
        sql, dialect=dialect, context_bindings={col: key} if policy else None
    )
    assert parsed.is_supported, parsed.reason
    assert parsed.shape is not None
    assert parsed.shape.context_keys == frozenset((key,))
    assert context_params(parsed.shape.predicate)
    return parsed.shape


ROW = st.fixed_dictionaries(
    {
        "tenant_id": st.sampled_from([None, 7, 8, 9]),
        "owner": st.sampled_from([None, "u7", "u8", "u9"]),
        "amount": st.one_of(st.none(), st.integers(-20, 20)),
    }
)
STREAM = st.lists(
    st.tuples(st.sampled_from(["put", "delete"]), st.integers(0, 3), ROW),
    min_size=1,
    max_size=9,
)


def sqlite_value(rows, aggregate, col, value):
    with sqlite3.connect(":memory:") as db:
        db.execute(
            "CREATE TABLE orders (id INTEGER, tenant_id INTEGER, owner TEXT, amount INTEGER)"
        )
        db.executemany(
            "INSERT INTO orders VALUES (?, ?, ?, ?)",
            [(r["id"], r["tenant_id"], r["owner"], r["amount"]) for r in rows],
        )
        return db.execute(
            f"SELECT {aggregate} FROM orders WHERE {col} = ?", (value,)
        ).fetchone()[0]


@pytest.mark.parametrize("case", CASES)
@settings(max_examples=1000, deadline=None)
@given(
    initial=st.lists(ROW, max_size=3),
    stream=STREAM,
    aggregate=st.sampled_from(["COUNT(*)", "COUNT(amount)", "SUM(amount)"]),
)
def test_context_partition_stream_oracle(case, initial, stream, aggregate):
    shape = case_shape(case, aggregate)
    _, _, key, col, values, _ = CASES[case]
    contexts = [ReadContext({key: value}) for value in values]
    rows = {i: dict(r, id=i) for i, r in enumerate(initial)}
    engine = ContextPartitionedCache()
    for ctx in contexts:
        engine.register(shape, ctx, list(rows.values()))
    with pytest.raises(MissingReadContext):
        engine.get(shape)
    for number, (kind, pk, row) in enumerate(stream):
        before = rows.get(pk, {})
        if kind == "delete":
            if not before:
                continue
            after = {}
            rows.pop(pk)
        else:
            after = dict(row, id=pk)
            rows[pk] = after
        event = WriteEvent(
            "orders",
            old=before,
            new=after,
            event_id=str(number),
            operation=(
                "UPDATE" if before and after else "DELETE" if before else "INSERT"
            ),
        )
        decisions = engine.apply(event)
        assert all(
            d.kind in (DecisionKind.REPAIR, DecisionKind.PRESERVE)
            for d in decisions.values()
        )
        for ctx in contexts:
            expected = sqlite_value(list(rows.values()), aggregate, col, ctx[key])
            assert engine.get(shape, ctx) == {(): expected}
        # Same event cannot apply a second delta to any context partition.
        assert engine.apply(event) == decisions
        for ctx in contexts:
            assert engine.get(shape, ctx) == {
                (): sqlite_value(list(rows.values()), aggregate, col, ctx[key])
            }


@pytest.mark.parametrize("adapter", [InMemoryStoreAdapter, RedisStoreAdapter])
@pytest.mark.parametrize("case", ["policy_tenant", "policy_jwt", "policy_session"])
def test_identical_sql_tenants_and_store_guards(adapter, case):
    shape = case_shape(case)
    _, _, key, col, values, _ = CASES[case]
    a, b = [ReadContext({key: x}) for x in values]
    store = adapter()
    store.set(shape.name, {(): 999})  # A legacy unscoped entry must never be used.
    engine = ContextPartitionedCache(store=store)
    rows = [{"id": 1, col: values[0]}, {"id": 2, col: values[1]}]
    engine.register(shape, a, rows)
    engine.register(shape, b, rows)
    for i, value in enumerate([values[0], values[1], values[0]]):
        engine.apply(
            WriteEvent("orders", new={"id": 3 + i, col: value}, event_id=f"insert-{i}")
        )
    assert engine.get(shape, a) == store.get(shape, a) == {(): 3}
    assert engine.get(shape, b) == store.get(shape, b) == {(): 2}
    for missing in [None, ReadContext({}), ReadContext({"irrelevant": 7})]:
        with pytest.raises(MissingReadContext):
            store.get(shape, missing)
        with pytest.raises(MissingReadContext):
            engine.get(shape, missing)
    for action in [
        lambda: store.get(str(cache_key(shape, a))),
        lambda: store.set(str(cache_key(shape, a)), {}),
        lambda: store.delete(str(cache_key(shape, a))),
    ]:
        with pytest.raises(MissingReadContext):
            action()
    result = engine.get(shape, a)
    result[()] = 10000
    assert engine.get(shape, a) == {(): 3}


def test_read_context_is_frozen_and_type_safe():
    raw = {"tenant": 7}
    context = ReadContext(raw)
    raw["tenant"] = 8
    assert context["tenant"] == 7
    with pytest.raises(FrozenInstanceError):
        context.source_id = "changed"
    for value in [
        1.0,
        float("nan"),
        Decimal("NaN"),
        Decimal("Infinity"),
        [],
        {},
        object(),
    ]:
        with pytest.raises(TypeError):
            ReadContext({"x": value})
    for values in [{1: "bad"}, {"": 7}]:
        with pytest.raises(ValueError):
            ReadContext(values)


def test_key_canonicalization_preserves_type_policy_source_and_query():
    shape = QueryShape("orders", "count_star", context_keys=["x"], name="same")
    contexts = [ReadContext({"x": v}) for v in [None, False, 0, "0", Decimal(0)]]
    assert len({cache_key(shape, c) for c in contexts}) == 5
    a = ReadContext({"x": 7, "y": "u7"})
    b = ReadContext({"y": "u7", "x": 7})
    assert cache_key(shape, a) == cache_key(shape, b)
    with localcontext() as ctx:
        ctx.prec = 2
        first = ReadContext({"x": Decimal("123.456789")}).digest
    assert first == ReadContext({"x": Decimal("123.456789")}).digest
    for kw in [
        {"source_id": "other"},
        {"schema_version": "2"},
        {"policy_version": "2"},
    ]:
        assert cache_key(shape, a) != cache_key(shape, ReadContext(dict(a), **kw))
    assert cache_key(shape, a, group=1) != cache_key(shape, a, group="1")
    other = QueryShape(
        "orders",
        "count_star",
        predicate_equals={"amount": 4},
        context_keys=["x"],
        name="same",
    )
    assert cache_key(shape, a) != cache_key(other, a)
    bound = bind_context(shape, a)
    assert cache_key(bound, a) == cache_key(shape, a)
    with pytest.raises(MissingReadContext):
        cache_key(bound, ReadContext({"x": 8}))
    with pytest.raises(MissingReadContext):
        cache_key(bound, ReadContext({"x": 8}), group=1)
    assert cache_key(bound, a, group=1) == cache_key(shape, a, group=1)


@pytest.mark.parametrize("adapter", [InMemoryStoreAdapter, RedisStoreAdapter])
def test_receipt_cannot_cross_context_or_query(adapter):
    shape = case_shape("policy_tenant")
    a, b = ReadContext({"app.tenant_id": 7}), ReadContext({"app.tenant_id": 8})
    bound = bind_context(shape, a)
    cache = AggregateCache.from_rows(bound, [])
    decision = process_event(
        bound, cache, WriteEvent("orders", new={"tenant_id": 7}, event_id="e1")
    )
    store = adapter()
    for wrong_key in [
        cache_key(shape, b),
        shape.name,
        cache_key(case_shape("policy_tenant", "SUM(amount)"), a),
    ]:
        with pytest.raises(StoreApplicationError, match="decision_context_mismatch"):
            store.apply_certified_decision(
                wrong_key, decision, repaired_value=cache.values
            )
    store.apply_certified_decision(
        cache_key(shape, a), decision, repaired_value=cache.values
    )
    assert store.get(shape, a) == {(): 1}
    assert store.get(shape, b) is None


def test_unbound_shape_cannot_seed_or_certify_or_use_unscoped_registry():
    shape = case_shape("policy_tenant")
    event = WriteEvent("orders", new={"tenant_id": 7}, event_id="e")
    for operation in [
        lambda: AggregateCache.from_rows(shape, []),
        lambda: AggregateCache.from_group_state(shape, {}),
        lambda: certify_event(shape, event),
        lambda: RegisteredShapesRegistry().register_shape(
            shape, initial_value={(): 999}
        ),
    ]:
        with pytest.raises(MissingReadContext):
            operation()


@pytest.mark.parametrize("kind", ["UPDATE", "DELETE"])
def test_incomplete_old_context_invalidates_all_partitions(kind):
    shape = case_shape("policy_tenant")
    a, b = ReadContext({"app.tenant_id": 7}), ReadContext({"app.tenant_id": 8})
    engine = ContextPartitionedCache()
    for ctx in [a, b]:
        engine.register(shape, ctx, [{"id": 1, "tenant_id": 7}])
    decisions = engine.apply(
        WriteEvent(
            "orders",
            old={"id": 1},
            new={"id": 1, "tenant_id": 8} if kind == "UPDATE" else {},
            operation=kind,
            event_id="bad",
        )
    )
    assert all(
        d.kind == DecisionKind.INVALIDATE and d.reason == "context_column_changed"
        for d in decisions.values()
    )
    assert engine.get(shape, a) is None and engine.get(shape, b) is None


def test_existing_security_column_rule_is_preserved():
    shape = parse_sql(
        "SELECT count(*) FROM orders",
        context_bindings={"tenant_id": "tenant"},
        security_cols=["permission"],
    ).shape
    bound = bind_context(shape, ReadContext({"tenant": 7}))
    event = WriteEvent(
        "orders",
        old={"tenant_id": 7, "permission": "a"},
        new={"tenant_id": 7, "permission": "b"},
        event_id="e",
    )
    assert certify_event(bound, event).reason == "security_column_changed"


def test_context_role_identities_do_not_collapse():
    pg = parse_sql(
        "SELECT count(*) FROM orders WHERE owner=current_user OR owner=current_role OR owner=session_user"
    ).shape
    assert pg.context_keys == frozenset(("role", "session_user"))
    sqlserver = parse_sql(
        "SELECT count(*) FROM orders WHERE owner=USER_NAME() OR owner=SUSER_SNAME()",
        dialect="tsql",
    ).shape
    assert sqlserver.context_keys == frozenset(("role", "login_role"))
    with pytest.raises(MissingReadContext):
        bind_context(sqlserver, ReadContext({"role": "dbo"}))
    bound = bind_context(sqlserver, ReadContext({"role": "dbo", "login_role": "sa"}))
    assert AggregateCache.from_rows(
        bound, [{"owner": "dbo"}, {"owner": "sa"}, {"owner": "x"}]
    ).values == {(): 2}


def test_setting_names_cannot_alias_identity_or_jwt_namespaces():
    parsed = parse_sql(
        "SELECT count(*) FROM orders WHERE owner=current_user OR owner=current_setting('role') OR owner=current_setting('setting.role') OR owner=current_setting('jwt.sub') OR owner=current_setting('request.jwt.claims')::jsonb ->> 'sub'"
    )
    assert parsed.is_supported, parsed.reason
    assert parsed.shape.context_keys == frozenset(
        {"role", "setting.role", "setting.setting.role", "setting.jwt.sub", "jwt.sub"}
    )


@pytest.mark.parametrize(
    "expression",
    [
        "current_setting('')",
        "(current_setting('request.jwt.claims')::jsonb ->> 'a') ->> 'b'",
    ],
)
def test_context_path_and_empty_setting_boundaries(expression):
    assert not parse_sql(
        f"SELECT count(*) FROM orders WHERE owner={expression}"
    ).is_supported


def test_nested_context_cast_cannot_erase_intermediate_range_check():
    result = parse_sql(
        "SELECT count(*) FROM orders WHERE tenant_id=(current_setting('app.tenant_id')::smallint)::bigint"
    )
    assert not result.is_supported


def test_bound_shape_with_no_filter_still_requires_context():
    shape = QueryShape("orders", "count_star")
    bound = bind_context(shape, ReadContext({"role": "reader"}))
    with pytest.raises(MissingReadContext):
        cache_key(bound)


def test_dataclass_replace_preserves_templates_but_refuses_rebinding_literals():
    shape = case_shape("policy_tenant")
    copied = replace(shape, name="another-query")
    assert copied.context_keys == shape.context_keys
    assert copied.context_columns == shape.context_columns
    bound = bind_context(shape, ReadContext({"app.tenant_id": 7}))
    with pytest.raises(MissingReadContext, match="original template"):
        replace(bound, name="another-query")


@pytest.mark.parametrize(
    "dialect,expression",
    [
        ("postgres", "current_setting(x)"),
        ("postgres", "current_setting('x', false)"),
        ("postgres", "current_setting('x')::float"),
        ("postgres", "current_setting('x')::numeric(6,2)"),
        ("postgres", "current_setting('request.jwt.claims')::jsonb ->> 'a.b'"),
        ("postgres", "current_setting('request.jwt.claims')::jsonb ->> 0"),
        ("postgres", "random()"),
        ("postgres", "current_database()"),
        ("postgres", ":tenant"),
        ("tsql", "SESSION_CONTEXT(x)"),
        ("tsql", "USER_NAME(1)"),
        ("tsql", "SUSER_SNAME(1)"),
        ("tsql", "CURRENT_USER"),
        ("tsql", "SYSTEM_USER"),
        ("tsql", "ORIGINAL_LOGIN()"),
    ],
)
def test_session_expression_boundaries(dialect, expression):
    result = parse_sql(
        f"SELECT count(*) FROM orders WHERE owner={expression}", dialect=dialect
    )
    assert not result.is_supported


@pytest.mark.parametrize(
    "value", [True, Decimal(7), 7.0, "7.0", "7e0", " 7", 2**31, -(2**31) - 1]
)
def test_context_integer_cast_refuses_unverified_values(value):
    with pytest.raises((ValueError, TypeError)):
        bind_context(case_shape("pg_setting"), ReadContext({"app.tenant_id": value}))


@pytest.mark.parametrize("value", [7, "7", "+7", "007", None, -(2**31), 2**31 - 1])
def test_context_integer_cast_exact_values(value):
    bound = bind_context(
        case_shape("pg_setting"), ReadContext({"app.tenant_id": value})
    )
    expected = None if value is None else int(value)
    assert bound.predicate.expression.literal == expected


def test_failed_publication_blocks_reads_and_restart_requires_snapshot_protocol():
    class FailingStore(InMemoryStoreAdapter):
        fail = False

        def apply_certified_decision(self, key, decision, **kwargs):
            if self.fail:
                raise StoreApplicationError("injected publication failure")
            self.fail = True
            return super().apply_certified_decision(key, decision, **kwargs)

    store = FailingStore()
    shape = case_shape("policy_tenant")
    contexts = [ReadContext({"app.tenant_id": i}) for i in [7, 8]]
    engine = ContextPartitionedCache(store=store)
    for ctx in contexts:
        engine.register(shape, ctx, [])
    with pytest.raises(StoreApplicationError, match="injected"):
        engine.apply(WriteEvent("orders", new={"tenant_id": 7}, event_id="e"))
    for ctx in contexts:
        with pytest.raises(StoreApplicationError, match="recovery_required"):
            engine.get(shape, ctx)
    restarted = ContextPartitionedCache(store=store)
    with pytest.raises(StoreApplicationError, match="fresh_snapshot"):
        restarted.register(shape, contexts[0], [])


@pytest.mark.parametrize("adapter", [InMemoryStoreAdapter, RedisStoreAdapter])
def test_evicted_context_cannot_restart_over_historical_receipts(adapter):
    store = adapter()
    shape = case_shape("policy_tenant")
    ctx = ReadContext({"app.tenant_id": 7})
    owner = ContextPartitionedCache(store=store)
    owner.register(shape, ctx, [{"tenant_id": 7}])
    owner.apply(WriteEvent("orders", operation="TRUNCATE", event_id="truncated"))
    assert store.get(shape, ctx) is None
    restarted = ContextPartitionedCache(store=store)
    with pytest.raises(StoreApplicationError, match="requires_recovery"):
        restarted.register(shape, ctx, [])


def test_redis_context_owner_claim_and_atomic_receipt_publication():
    client = fakeredis.FakeRedis()
    first_store = RedisStoreAdapter(client)
    second_store = RedisStoreAdapter(client)
    shape = case_shape("policy_tenant")
    ctx = ReadContext({"app.tenant_id": 7})
    owner = ContextPartitionedCache(store=first_store)
    owner.register(shape, ctx, [])
    event = WriteEvent(
        "orders", new={"tenant_id": 7}, event_id="e1", boundary_clock="0/10"
    )
    owner.apply(event)
    assert second_store.get(shape, ctx) == {(): 1}
    assert owner.apply(event)
    assert second_store.get(shape, ctx) == {(): 1}
    key = cache_key(shape, ctx)
    assert client.get(f"smpl:cert:{key}:e1") is not None
    first_store.delete(key)
    restarted = ContextPartitionedCache(store=second_store)
    with pytest.raises(StoreApplicationError, match="requires_recovery"):
        restarted.register(shape, ctx, [])


def test_source_event_conflict_and_registration_boundaries():
    shape = case_shape("policy_tenant")
    ctx = ReadContext({"app.tenant_id": 7}, source_id="db-a")
    engine = ContextPartitionedCache(source_id="db-a")
    with pytest.raises(ValueError, match="source_mismatch"):
        engine.register(shape, ReadContext(dict(ctx)), [])
    engine.register(shape, ctx, [])
    event = WriteEvent("orders", new={"tenant_id": 7}, event_id="e")
    with pytest.raises(ValueError, match="source_mismatch"):
        engine.apply(event)
    engine.apply(event, source_id="db-a")
    with pytest.raises(StoreApplicationError, match="fresh_snapshot"):
        engine.register(shape, ReadContext({"app.tenant_id": 8}, source_id="db-a"), [])
    with pytest.raises(StoreApplicationError, match="conflicting_context_event"):
        engine.apply(
            WriteEvent("orders", new={"tenant_id": 8}, event_id="e"), source_id="db-a"
        )
    with pytest.raises(StoreApplicationError, match="recovery_required"):
        engine.get(shape, ctx)


def test_numeric_event_ids_cannot_apply_a_second_delta():
    shape = case_shape("policy_tenant")
    ctx = ReadContext({"app.tenant_id": 7})
    engine = ContextPartitionedCache()
    engine.register(shape, ctx, [])
    event = WriteEvent("orders", new={"tenant_id": 7}, event_id=1)
    assert engine.apply(event) == engine.apply(event)
    engine.apply(WriteEvent("orders", new={"tenant_id": 7}, event_id=2))
    assert engine.get(shape, ctx) == {(): 2}
