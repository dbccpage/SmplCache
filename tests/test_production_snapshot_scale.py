# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""SUC-4 / SUC-5: per-binding non-finite numerics and linear snapshot encoding."""

from decimal import Decimal

import fakeredis
import pytest

import smplcache.production as production
import smplcache.production_runtime as runtime
from smplcache import ReadContext, parse_sql
from smplcache.production import (
    Authority,
    Identity,
    Publisher,
    RedisMirror,
    binary_fingerprint,
)
from smplcache.production_runtime import Binding, RuntimeCatalog

COLUMNS = [
    ["id", "int4", -1, True],
    ["tenant_id", "int4", -1, True],
    ["amount", "numeric", -1, False],
]


def shape(relation):
    parsed = parse_sql(
        f"SELECT SUM(amount) FROM {relation} WHERE tenant_id = current_setting('app.tenant_id')::int",
        dialect="postgres",
    )
    assert parsed.is_supported, parsed.reason
    return parsed.shape


def make(tmp_path, bindings):
    cat = RuntimeCatalog(bindings)
    identity = Identity(
        "pg",
        "instance",
        "slot",
        cat.fingerprint,
        "schema",
        "policy",
        binary_fingerprint(),
    )
    tmp_path.mkdir(parents=True, exist_ok=True)
    authority = Authority.sqlite(str(tmp_path / "state.db"), "scale")
    lease = authority.acquire(identity, "worker", 300_000)
    return cat, Publisher(
        authority, identity, lease, RedisMirror(fakeredis.FakeRedis(), "scale")
    )


def tenant_bindings(count, relation="public.items"):
    return [
        Binding(
            f"tenant-{t}",
            shape(relation),
            ReadContext({"app.tenant_id": t}, source_id="pg"),
        )
        for t in range(count)
    ]


def rows(count):
    return [
        {"id": i, "tenant_id": i % 4, "amount": Decimal(i)} for i in range(1, count + 1)
    ]


def encoded_bytes(monkeypatch):
    seen = {"calls": 0, "bytes": 0}
    for module in (runtime, production):
        original = module.encode

        def counting(value, limits=production.Limits(), _original=original):
            blob = _original(value, limits)
            seen["calls"] += 1
            seen["bytes"] += len(blob)
            return blob

        monkeypatch.setattr(module, "encode", counting)
    return seen


def test_bootstrap_encoding_work_grows_linearly_with_bindings(tmp_path, monkeypatch):
    work = {}
    for count in (8, 16, 32):
        cat, p = make(tmp_path / str(count), tenant_bindings(count))
        seen = encoded_bytes(monkeypatch)
        cat.bootstrap(p, {"public.items": rows(40)}, 10, lambda _: None)
        work[count] = dict(seen)
    # Quadratic re-encoding of the accumulated outputs would give ~4x per
    # doubling; linear work gives ~2x.
    assert work[32]["bytes"] <= 2.5 * work[16]["bytes"], work
    assert work[16]["bytes"] <= 2.5 * work[8]["bytes"], work
    assert work[32]["calls"] <= 2 * work[16]["calls"] + 8, work


def test_apply_encoding_work_grows_linearly_with_bindings(tmp_path, monkeypatch):
    work = {}
    for count in (8, 16, 32):
        cat, p = make(tmp_path / str(count), tenant_bindings(count))
        cat.bootstrap(p, {"public.items": rows(40)}, 10, lambda _: None)
        seen = encoded_bytes(monkeypatch)
        new = {"id": 99, "tenant_id": 1, "amount": 5}
        payload = {
            "xid": 20,
            "change": [
                {
                    "kind": "insert",
                    "schema": "public",
                    "table": "items",
                    "columnnames": ["id", "tenant_id", "amount"],
                    "columntypes": ["integer", "integer", "numeric"],
                    "columnvalues": [new["id"], new["tenant_id"], new["amount"]],
                }
            ],
        }
        cat.apply(p, payload, 20, 10, lambda _: None)
        work[count] = dict(seen)
    assert work[32]["bytes"] <= 2.5 * work[16]["bytes"], work
    assert work[16]["bytes"] <= 2.5 * work[8]["bytes"], work


def two_relation_catalog(tmp_path):
    bindings = [
        Binding(
            "a",
            shape("public.items"),
            ReadContext({"app.tenant_id": 1}, source_id="pg"),
        ),
        Binding(
            "b",
            shape("public.other"),
            ReadContext({"app.tenant_id": 1}, source_id="pg"),
        ),
    ]
    cat, p = make(tmp_path, bindings)
    metadata = {
        rel: {"columns": COLUMNS, "primary_key": ["id"]}
        for rel in ("public.items", "public.other")
    }
    return cat, p, metadata


def wal(table, new=None, old=None):
    result = {"kind": "update" if old else "insert", "schema": "public", "table": table}
    names = ["id", "tenant_id", "amount"]
    types = ["integer", "integer", "numeric"]
    result.update(columnnames=names, columntypes=types, columnvalues=new)
    if old:
        result["oldkeys"] = {"keynames": names, "keytypes": types, "keyvalues": old}
    return result


def test_bootstrap_nan_refuses_only_the_binding_on_that_relation(tmp_path):
    cat, p, _ = two_relation_catalog(tmp_path)
    tables = {
        "public.items": [{"id": 1, "tenant_id": 1, "amount": None}],
        "public.other": [{"id": 1, "tenant_id": 1, "amount": Decimal(4)}],
    }
    cat.bootstrap(
        p,
        tables,
        10,
        lambda _: None,
        poisoned={"public.items": "amount"},
    )
    manifest = p.authority.view()[0]["manifest"]
    assert manifest["outputs"]["a"]["valid"] is False
    assert manifest["outputs"]["a"]["value"] is None
    assert manifest["outputs"]["b"] == {
        "context": manifest["outputs"]["b"]["context"],
        "valid": True,
        "value": {(): Decimal(4)},
    }
    assert {
        "key": "a",
        "kind": "unsupported",
        "reason": "source_numeric_nonfinite",
        "relation": "public.items",
        "column": "amount",
    } in manifest["receipts"]


FINITE_CHECK = [
    "c",
    "CHECK (((amount > '-Infinity'::numeric) AND (amount < 'Infinity'::numeric)))",
    False,
]


def guarded(metadata, **columns):
    """Per relation: "not_null", "checked" or "open" for its amount column."""
    for relation, mode in columns.items():
        name = "public." + relation
        metadata[name] = dict(metadata[name])
        if mode == "not_null":
            metadata[name]["columns"] = [
                [*c[:3], True] if c[0] == "amount" else c for c in COLUMNS
            ]
        elif mode == "checked":
            metadata[name]["constraints"] = [["p", "PRIMARY KEY (id)", False]] + [
                FINITE_CHECK
            ]
    return metadata


def test_wal_null_is_nonfinite_in_not_null_and_sql_null_under_a_finite_check(tmp_path):
    cat, p, metadata = two_relation_catalog(tmp_path)
    cat.set_numeric_guard(guarded(metadata, items="checked", other="not_null"))
    cat.bootstrap(p, {"public.items": [], "public.other": []}, 10, lambda _: None)
    out = p.authority.view()[0]["manifest"]["outputs"]
    assert out["a"]["valid"] is True and out["b"]["valid"] is True
    # NOT NULL numeric column: wal2json's null can only be non-finite.
    cat.apply(
        p,
        {"xid": 1, "change": [wal("other", [1, 1, None])]},
        20,
        10,
        lambda _: None,
    )
    manifest = p.authority.view()[0]["manifest"]
    out = manifest["outputs"]
    assert out["b"]["valid"] is False and out["a"]["valid"] is True
    assert {
        "key": "b",
        "kind": "unsupported",
        "reason": "source_numeric_nonfinite",
        "relation": "public.other",
        "column": "amount",
    } in manifest["receipts"]
    # Nullable column whose CHECK proves it finite: a null is SQL NULL, and
    # the binding keeps its exact value (SUM ignores NULL).
    cat.apply(
        p,
        {
            "xid": 2,
            "change": [wal("items", [1, 1, None]), wal("items", [2, 1, 7])],
        },
        30,
        20,
        lambda _: None,
    )
    out = p.authority.view()[0]["manifest"]["outputs"]
    assert out["a"] == {
        "context": out["a"]["context"],
        "valid": True,
        "value": {(): Decimal(7)},
    }


AMBIGUOUS = {
    "key": "a",
    "kind": "unsupported",
    "reason": "source_numeric_null_ambiguous",
    "relation": "public.items",
    "column": "amount",
}


def _unproven_catalog(tmp_path):
    """items.amount nullable with no finiteness proof; other.amount checked.
    The snapshot already holds a SQL NULL (it tells NULL from NaN)."""
    cat, p, metadata = two_relation_catalog(tmp_path)
    cat.set_numeric_guard(guarded(metadata, other="checked"))
    tables = {
        "public.items": [
            {"id": 1, "tenant_id": 1, "amount": Decimal(3)},
            {"id": 9, "tenant_id": 1, "amount": None},
        ],
        "public.other": [{"id": 1, "tenant_id": 1, "amount": Decimal(4)}],
    }
    cat.bootstrap(p, tables, 10, lambda _: None)
    return cat, p


def test_nullable_numeric_without_proof_is_served_until_its_first_wal_null(tmp_path):
    """Bootstrap and finite changes are exact; a WAL null there could be NaN,
    and the table cannot be asked what it held at that commit."""
    cat, p = _unproven_catalog(tmp_path)
    manifest = p.authority.view()[0]["manifest"]
    assert manifest["outputs"]["a"]["valid"] is True
    assert manifest["outputs"]["a"]["value"] == {(): Decimal(3)}
    assert not [r for r in manifest["receipts"] if r.get("kind") == "unsupported"]
    cat.apply(
        p,
        {"xid": 1, "change": [wal("items", [2, 1, 5]), wal("other", [2, 1, 6])]},
        20,
        10,
        lambda _: None,
    )
    out = p.authority.view()[0]["manifest"]["outputs"]
    assert out["a"]["value"] == {(): Decimal(8)}
    assert out["b"]["value"] == {(): Decimal(10)}
    # The first null (new image) refuses the binding, even with finite rows
    # in the same transaction; the other relation keeps flowing.
    cat.apply(
        p,
        {
            "xid": 2,
            "change": [
                wal("items", [3, 1, None]),
                wal("items", [4, 1, 50]),
                wal("other", [3, 1, 1]),
            ],
        },
        30,
        20,
        lambda _: None,
    )
    manifest = p.authority.view()[0]["manifest"]
    assert manifest["outputs"]["a"] == {
        "context": manifest["outputs"]["a"]["context"],
        "valid": False,
        "value": None,
    }
    assert manifest["outputs"]["b"]["value"] == {(): Decimal(11)}
    assert [r for r in manifest["receipts"] if r.get("key") == "a"] == [AMBIGUOUS]
    # Later finite writes do not re-admit it.
    cat.apply(
        p, {"xid": 3, "change": [wal("items", [5, 1, 1])]}, 40, 30, lambda _: None
    )
    out = p.authority.view()[0]["manifest"]["outputs"]
    assert out["a"]["valid"] is False and out["a"]["value"] is None


def test_ambiguous_wal_null_in_the_old_image_refuses_the_binding(tmp_path):
    cat, p = _unproven_catalog(tmp_path)
    cat.apply(
        p,
        {"xid": 1, "change": [wal("items", [9, 1, 7], [9, 1, None])]},
        20,
        10,
        lambda _: None,
    )
    manifest = p.authority.view()[0]["manifest"]
    assert manifest["outputs"]["a"]["valid"] is False
    assert manifest["outputs"]["b"]["valid"] is True
    assert AMBIGUOUS in manifest["receipts"]


def test_wal_null_in_another_relation_or_a_non_numeric_column_is_not_ambiguous(
    tmp_path,
):
    cat, p = _unproven_catalog(tmp_path)
    change = wal("other", [2, 1, None])
    cat.apply(p, {"xid": 1, "change": [change]}, 20, 10, lambda _: None)
    out = p.authority.view()[0]["manifest"]["outputs"]
    assert out["a"]["valid"] is True and out["b"]["valid"] is True
    assert cat._ambiguous_numeric == {
        "public.items": frozenset({"amount"}),
        "public.other": frozenset(),
    }


def test_nonfinite_removal_does_not_heal_the_binding(tmp_path):
    cat, p, metadata = two_relation_catalog(tmp_path)
    cat.set_numeric_guard(guarded(metadata, items="not_null", other="not_null"))
    cat.bootstrap(p, {"public.items": [], "public.other": []}, 10, lambda _: None)
    cat.apply(
        p, {"xid": 1, "change": [wal("items", [2, 1, None])]}, 20, 10, lambda _: None
    )
    assert p.authority.view()[0]["manifest"]["outputs"]["a"]["valid"] is False
    # NaN replaced by a number: automatic recovery is not attempted; only a new
    # snapshot (bootstrap) re-admits the binding.
    cat.apply(
        p,
        {"xid": 3, "change": [wal("items", [2, 1, 7], [2, 1, None])]},
        40,
        20,
        lambda _: None,
    )
    out = p.authority.view()[0]["manifest"]["outputs"]
    assert out["a"]["valid"] is False and out["b"]["valid"] is True


@pytest.mark.parametrize(
    "definition, proves",
    [
        (
            "CHECK (((amount > '-Infinity'::numeric) AND (amount < 'Infinity'::numeric)))",
            True,
        ),
        (
            "CHECK (((amount < 'Infinity'::numeric) AND (amount > '-Infinity'::numeric)))",
            True,
        ),
        (
            "CHECK (((amount IS NULL) OR ((amount <> 'NaN'::numeric) AND (amount <> ALL"
            " (ARRAY['Infinity'::numeric, '-Infinity'::numeric])))))",
            True,
        ),
        # Not validated: existing rows were never checked.
        (
            "CHECK (((amount > '-Infinity'::numeric) AND (amount < 'Infinity'::numeric)))"
            " NOT VALID",
            False,
        ),
        # Another column, a weaker predicate, or an escape hatch prove nothing.
        (
            "CHECK (((other > '-Infinity'::numeric) AND (other < 'Infinity'::numeric)))",
            False,
        ),
        ("CHECK ((amount < 'Infinity'::numeric))", False),
        ("CHECK ((amount <> 'NaN'::numeric))", False),
        (
            "CHECK ((((amount > '-Infinity'::numeric) AND (amount < 'Infinity'::numeric))"
            " OR (tenant_id = 1)))",
            False,
        ),
    ],
)
def test_only_exact_validated_finite_checks_prove_a_column_finite(definition, proves):
    assert runtime._finite_checked("amount", [["c", definition, False]]) is proves
    # The same text on a non-CHECK constraint row is not a proof.
    assert runtime._finite_checked("amount", [["t", definition, False]]) is False


def test_a_wal_null_in_any_numeric_column_of_the_relation_counts(tmp_path):
    """Whole-relation rule: an unread nullable numeric column still counts."""
    cat, p, metadata = two_relation_catalog(tmp_path)
    metadata = guarded(metadata, items="checked", other="checked")
    metadata["public.items"]["columns"] = [*COLUMNS, ["rate", "numeric", -1, False]]
    cat.set_numeric_guard(metadata)
    assert cat._ambiguous_numeric["public.items"] == frozenset({"rate"})
    cat.bootstrap(p, {"public.items": [], "public.other": []}, 10, lambda _: None)
    out = p.authority.view()[0]["manifest"]["outputs"]
    assert out["a"]["valid"] is True and out["b"]["valid"] is True
    change = wal("items", [1, 1, 5])
    change["columnnames"] = [*change["columnnames"], "rate"]
    change["columntypes"] = [*change["columntypes"], "numeric"]
    change["columnvalues"] = [*change["columnvalues"], None]
    cat.apply(p, {"xid": 1, "change": [change]}, 20, 10, lambda _: None)
    manifest = p.authority.view()[0]["manifest"]
    assert manifest["outputs"]["a"]["valid"] is False
    assert {**AMBIGUOUS, "column": "rate"} in manifest["receipts"]


# --- Review: tests killing surviving mutants -------------------------------


def test_wal_null_old_value_in_not_null_numeric_refuses_the_binding(tmp_path):
    """The pre-image counts too: an UPDATE/DELETE whose old NOT NULL numeric
    is null (a non-finite value under wal2json) refuses the binding."""
    cat, p, metadata = two_relation_catalog(tmp_path)
    cat.set_numeric_guard(guarded(metadata, items="checked", other="not_null"))
    cat.bootstrap(p, {"public.items": [], "public.other": []}, 10, lambda _: None)
    cat.apply(
        p,
        {"xid": 1, "change": [wal("other", [1, 1, 7], [1, 1, None])]},
        20,
        10,
        lambda _: None,
    )
    out = p.authority.view()[0]["manifest"]["outputs"]
    assert out["b"]["valid"] is False and out["a"]["valid"] is True


def test_binding_accounting_refuses_by_name_before_publish(tmp_path):
    """The per-binding running total is the early bound: a total exactly at
    ``max_bytes`` is admitted, anything past it is ``state_bytes_limit``."""
    outputs = {"k": {"context": "c", "valid": True, "value": {(): Decimal(1)}}}
    snapshots = {"k": {"aux": [1]}}
    piece = RuntimeCatalog._account(0, outputs, snapshots, "k", production.Limits())
    assert piece > 0
    limits = production.Limits(max_bytes=piece)
    assert RuntimeCatalog._account(0, outputs, snapshots, "k", limits) == piece
    with pytest.raises(production.ProductionError, match="state_bytes_limit"):
        RuntimeCatalog._account(piece, outputs, snapshots, "k", limits)


def _bootstrap_outcome(tmp_path, count, row_count, max_bytes):
    limits = production.Limits(max_bytes=max_bytes)
    cat = RuntimeCatalog(tenant_bindings(count))
    identity = Identity(
        "pg",
        "instance",
        "slot",
        cat.fingerprint,
        "schema",
        "policy",
        binary_fingerprint(),
    )
    tmp_path.mkdir(parents=True, exist_ok=True)
    authority = Authority.sqlite(str(tmp_path / "state.db"), "scale", limits=limits)
    lease = authority.acquire(identity, "worker", 300_000)
    publisher = Publisher(
        authority,
        identity,
        lease,
        RedisMirror(fakeredis.FakeRedis(), "scale", limits=limits),
    )
    table = [
        {"id": i, "tenant_id": i % count, "amount": Decimal(i)}
        for i in range(1, row_count + 1)
    ]
    try:
        cat.bootstrap(publisher, {"public.items": table}, 10, lambda _: None)
    except production.ProductionError as exc:
        return str(exc)
    return None


@pytest.mark.parametrize("count, row_count", [(1, 10), (64, 200), (128, 50)])
def test_per_binding_accounting_keeps_the_whole_generation_byte_limit(
    tmp_path, monkeypatch, count, row_count
):
    """The running per-binding total is only an early bound: the smallest
    ``max_bytes`` that admits a generation is the one the authority's
    whole-generation check sets, exactly, and one byte less is refused."""
    real = RuntimeCatalog._account
    with monkeypatch.context() as patched:
        # Reference: no early accounting at all, only Authority.publish.
        patched.setattr(
            RuntimeCatalog, "_account", staticmethod(lambda encoded, *_: encoded)
        )
        low, high = 1000, 8 * 1024 * 1024
        assert _bootstrap_outcome(tmp_path / "top", count, row_count, high) is None
        step = 0
        while low < high:
            middle = (low + high) // 2
            step += 1
            if _bootstrap_outcome(tmp_path / f"s{step}", count, row_count, middle):
                low = middle + 1
            else:
                high = middle
    assert RuntimeCatalog._account is real
    assert _bootstrap_outcome(tmp_path / "at", count, row_count, low) is None
    assert (
        _bootstrap_outcome(tmp_path / "under", count, row_count, low - 1)
        == "state_bytes_limit"
    )


def test_bootstrap_calls_keepalive_before_each_binding(tmp_path):
    cat, p = make(tmp_path, tenant_bindings(5))
    beats = []
    cat.bootstrap(
        p,
        {"public.items": rows(8)},
        10,
        lambda _: None,
        keepalive=lambda: beats.append(1),
    )
    assert len(beats) == 5


def test_bootstrap_keepalive_failure_publishes_nothing(tmp_path):
    cat, p = make(tmp_path, tenant_bindings(3))

    def lost():
        raise production.ProductionError("stale_or_expired_owner")

    with pytest.raises(production.ProductionError, match="stale_or_expired_owner"):
        cat.bootstrap(p, {"public.items": rows(8)}, 10, lambda _: None, keepalive=lost)
    assert p.authority.view()[0]["manifest"] is None
