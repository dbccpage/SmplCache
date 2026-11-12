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


def test_wal_null_in_not_null_numeric_is_nan_and_probe_decides_nullable(tmp_path):
    cat, p, metadata = two_relation_catalog(tmp_path)
    notnull = [[*c[:3], True] if c[0] == "amount" else c for c in COLUMNS]
    metadata["public.other"]["columns"] = notnull
    probed = []
    cat.set_numeric_guard(
        metadata, lambda relation, column: probed.append((relation, column)) or True
    )
    cat.bootstrap(p, {"public.items": [], "public.other": []}, 10, lambda _: None)
    # NOT NULL numeric column: wal2json's null can only be NaN, no probe needed.
    cat.apply(
        p,
        {"xid": 1, "change": [wal("other", [1, 1, None])]},
        20,
        10,
        lambda _: None,
    )
    out = p.authority.view()[0]["manifest"]["outputs"]
    assert out["b"]["valid"] is False and out["a"]["valid"] is True
    assert probed == []
    # Nullable numeric column: ambiguous null, the source probe is asked.
    cat.apply(
        p,
        {"xid": 2, "change": [wal("items", [1, 1, None])]},
        30,
        20,
        lambda _: None,
    )
    out = p.authority.view()[0]["manifest"]["outputs"]
    assert probed == [("public.items", "amount")]
    assert out["a"]["valid"] is False


def test_wal_nullable_null_without_nan_stays_valid_and_nan_removal_does_not_heal(
    tmp_path,
):
    cat, p, metadata = two_relation_catalog(tmp_path)
    state = {"nan": False}
    cat.set_numeric_guard(metadata, lambda relation, column: state["nan"])
    cat.bootstrap(p, {"public.items": [], "public.other": []}, 10, lambda _: None)
    cat.apply(
        p, {"xid": 1, "change": [wal("items", [1, 1, None])]}, 20, 10, lambda _: None
    )
    assert p.authority.view()[0]["manifest"]["outputs"]["a"]["valid"] is True
    state["nan"] = True
    cat.apply(
        p,
        {"xid": 2, "change": [wal("items", [2, 1, None])]},
        30,
        20,
        lambda _: None,
    )
    assert p.authority.view()[0]["manifest"]["outputs"]["a"]["valid"] is False
    # NaN replaced by a number: automatic recovery is not attempted; only a new
    # snapshot (bootstrap) re-admits the binding.
    state["nan"] = False
    cat.apply(
        p,
        {"xid": 3, "change": [wal("items", [2, 1, 7], [2, 1, None])]},
        40,
        30,
        lambda _: None,
    )
    out = p.authority.view()[0]["manifest"]["outputs"]
    assert out["a"]["valid"] is False and out["b"]["valid"] is True


# --- Review: tests killing surviving mutants -------------------------------


def test_wal_null_old_value_in_not_null_numeric_refuses_the_binding(tmp_path):
    """The pre-image counts too: an UPDATE/DELETE whose old NOT NULL numeric
    is null (a non-finite value under wal2json) refuses the binding."""
    cat, p, metadata = two_relation_catalog(tmp_path)
    notnull = [[*c[:3], True] if c[0] == "amount" else c for c in COLUMNS]
    metadata["public.other"]["columns"] = notnull
    cat.set_numeric_guard(metadata, lambda relation, column: False)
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
