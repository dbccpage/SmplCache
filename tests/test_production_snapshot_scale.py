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


def make(tmp_path, bindings, *, armed=True):
    cat = RuntimeCatalog(bindings)
    if armed:
        # No guarded column unless a test arms it from its own metadata.
        cat.set_numeric_guard({})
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
    # The receipt carries its own clock: the generation's commit offset.
    assert {
        "key": "a",
        "kind": "unsupported",
        "reason": "source_numeric_nonfinite",
        "relation": "public.items",
        "column": "amount",
        "offset": 10,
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
        "offset": 20,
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


REFUSAL = {k: AMBIGUOUS[k] for k in ("reason", "relation", "column")}


def at(offset, entry=None):
    """``entry`` (by default the ambiguous receipt) refused by the
    generation at commit offset ``offset``."""
    return {**(AMBIGUOUS if entry is None else entry), "offset": offset}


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
    refused = {
        "context": manifest["outputs"]["a"]["context"],
        "valid": False,
        "value": None,
        "refusal": at(30, REFUSAL),
    }
    assert manifest["outputs"]["a"] == refused
    assert manifest["outputs"]["b"]["value"] == {(): Decimal(11)}
    assert [r for r in manifest["receipts"] if r.get("key") == "a"] == [at(30)]
    # Later finite writes do not re-admit it, and the cause stays with it.
    cat.apply(
        p, {"xid": 3, "change": [wal("items", [5, 1, 1])]}, 40, 30, lambda _: None
    )
    manifest = p.authority.view()[0]["manifest"]
    assert manifest["outputs"]["a"] == refused
    assert not [r for r in manifest["receipts"] if r.get("kind") == "unsupported"]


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
    assert at(20) in manifest["receipts"]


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


def with_rate(change, value):
    """Add a second numeric column, ``rate``, that SUM(amount) never reads."""
    for names, types, values in (
        ("columnnames", "columntypes", "columnvalues"),
        ("keynames", "keytypes", "keyvalues"),
    ):
        image = change if names == "columnnames" else change.get("oldkeys")
        if image is not None:
            image[names] = [*image[names], "rate"]
            image[types] = [*image[types], "numeric"]
            image[values] = [*image[values], value]
    return change


@pytest.mark.parametrize("rate_not_null", [False, True])
def test_a_wal_null_in_a_numeric_column_the_binding_never_reads_is_ignored(
    tmp_path, rate_not_null
):
    """PR #61 review: the rule covers the columns a binding reads (here
    ``amount`` and ``tenant_id``), not every numeric column of its relation.
    A null in ``rate``, ambiguous or NOT NULL (so certainly non-finite),
    cannot change SUM(amount)."""
    cat, p, metadata = two_relation_catalog(tmp_path)
    metadata = guarded(metadata, items="not_null", other="checked")
    metadata["public.items"]["columns"] = [
        *metadata["public.items"]["columns"],
        ["rate", "numeric", -1, rate_not_null],
    ]
    cat.set_numeric_guard(metadata)
    assert cat._not_null_numeric["public.items"] == frozenset(
        {"amount", "rate"} if rate_not_null else {"amount"}
    )
    assert cat._ambiguous_numeric["public.items"] == frozenset(
        () if rate_not_null else {"rate"}
    )
    cat.bootstrap(p, {"public.items": [], "public.other": []}, 10, lambda _: None)
    cat.apply(
        p,
        {"xid": 1, "change": [with_rate(wal("items", [1, 1, 5]), None)]},
        20,
        10,
        lambda _: None,
    )
    # The old image counts the same way.
    cat.apply(
        p,
        {
            "xid": 2,
            "change": [with_rate(wal("items", [1, 1, 8], [1, 1, 5]), None)],
        },
        30,
        20,
        lambda _: None,
    )
    manifest = p.authority.view()[0]["manifest"]
    assert manifest["outputs"]["a"] == {
        "context": manifest["outputs"]["a"]["context"],
        "valid": True,
        "value": {(): Decimal(8)},
    }
    assert not [r for r in manifest["receipts"] if r.get("kind") == "unsupported"]
    # A null in the column it does read still refuses it, naming that column.
    cat.apply(
        p,
        {"xid": 3, "change": [with_rate(wal("items", [2, 1, None]), None)]},
        40,
        30,
        lambda _: None,
    )
    manifest = p.authority.view()[0]["manifest"]
    assert manifest["outputs"]["a"]["refusal"] == {
        "reason": "source_numeric_nonfinite",
        "relation": "public.items",
        "column": "amount",
        "offset": 40,
    }


def test_bootstrap_nan_in_a_column_the_binding_never_reads_is_ignored(tmp_path):
    cat, p, _ = two_relation_catalog(tmp_path)
    tables = {
        "public.items": [{"id": 1, "tenant_id": 1, "amount": Decimal(3), "rate": None}],
        "public.other": [{"id": 1, "tenant_id": 1, "amount": None, "rate": None}],
    }
    cat.bootstrap(
        p,
        tables,
        10,
        lambda _: None,
        poisoned={"public.items": {"rate"}, "public.other": {"rate", "amount"}},
    )
    manifest = p.authority.view()[0]["manifest"]
    assert manifest["outputs"]["a"]["valid"] is True
    assert manifest["outputs"]["a"]["value"] == {(): Decimal(3)}
    assert manifest["outputs"]["b"] == {
        "context": manifest["outputs"]["b"]["context"],
        "valid": False,
        "value": None,
        "refusal": {
            "reason": "source_numeric_nonfinite",
            "relation": "public.other",
            "column": "amount",
            "offset": 10,
        },
    }


def test_referenced_columns_cover_every_column_a_shape_reads():
    from smplcache import parse_join_sql, parse_set_sql

    def columns(parsed):
        assert parsed.is_supported, parsed.reason
        return runtime.referenced_columns(parsed.shape)

    assert columns(
        parse_sql(
            "SELECT region, SUM(amount) FILTER (WHERE qty > 1) FROM public.items"
            " WHERE tenant_id = 1 GROUP BY region",
            dialect="postgres",
        )
    ) == {"public.items": frozenset({"region", "amount", "qty", "tenant_id"})}
    assert columns(
        parse_sql(
            "SELECT id, amount FROM public.items WHERE tenant_id = 1"
            " ORDER BY amount DESC, id LIMIT 3",
            dialect="postgres",
            unique_key=("id",),
        )
    ) == {"public.items": frozenset({"id", "amount", "tenant_id"})}
    assert columns(
        parse_join_sql(
            "SELECT SUM(o.amount) FROM public.items o JOIN public.labels l"
            " ON o.tenant_id=l.id WHERE l.weight > 2"
        )
    ) == {
        "public.items": frozenset({"id", "amount", "tenant_id"}),
        "public.labels": frozenset({"id", "weight"}),
    }
    assert columns(
        parse_set_sql(
            "SELECT tenant_id FROM public.items WHERE amount > 1"
            " EXCEPT SELECT id FROM public.labels"
        )
    ) == {
        "public.items": frozenset({"id", "tenant_id", "amount"}),
        "public.labels": frozenset({"id"}),
    }

    class Unknown:
        def relations(self):
            return {"public.items"}

    # A shape kind this function does not know reads every column.
    assert runtime.referenced_columns(Unknown()) == {"public.items": None}


def test_an_unarmed_numeric_guard_refuses_every_apply_by_name(tmp_path):
    """PR #61 review: a catalog whose guard was never armed must not apply
    WAL nulls as SQL NULL (main's unsound behaviour)."""
    cat, p = make(tmp_path, tenant_bindings(2), armed=False)
    cat.bootstrap(p, {"public.items": rows(4)}, 10, lambda _: None)
    before = p.authority.view()[0]
    with pytest.raises(production.ProductionError, match="^numeric_guard_unarmed$"):
        cat.apply(
            p, {"xid": 1, "change": [wal("items", [9, 1, 5])]}, 20, 10, lambda _: None
        )
    with pytest.raises(production.ProductionError, match="^numeric_guard_unarmed$"):
        cat.numeric_report()
    assert p.authority.view()[0]["generation"] == before["generation"]


def test_refusal_cause_survives_later_generations_history_and_incident(tmp_path):
    """PR #61 review: the refusal receipt lives in one generation only. The
    cause is also kept with the output (with the refusing transaction's
    offset), in ``incident()`` and in the reader's result. Commit receipts
    and history entries keep exactly the audited commit fields (#57)."""
    cat, p = _unproven_catalog(tmp_path)
    assert p.authority.incident()["refused_outputs"] == []
    receipt = cat.apply(
        p, {"xid": 1, "change": [wal("items", [2, 1, None])]}, 20, 10, lambda _: None
    )
    cause = ["source_numeric_null_ambiguous", "public.items", "amount", 20, 1]
    assert set(receipt) == {"duplicate", *production.COMMIT_RECEIPT_FIELDS}
    assert p.authority.incident()["refused_outputs"] == [cause]
    for xid, offset in ((2, 30), (3, 40)):
        later = cat.apply(
            p,
            {"xid": xid, "change": [wal("other", [xid, 1, 1])]},
            offset,
            offset - 10,
            lambda _: None,
        )
        assert set(later) == {"duplicate", *production.COMMIT_RECEIPT_FIELDS}
    cat.advance_idle(p, 50, 40, lambda _: None)
    doc = p.authority.view()[0]
    assert doc["manifest"]["receipts"] == [
        {"reason": "verified_empty_native_peek", "offset": 50}
    ]
    assert doc["manifest"]["outputs"]["a"]["refusal"] == at(20, REFUSAL)
    assert "refusal" not in doc["manifest"]["outputs"]["b"]
    assert [h["offset"] for h in doc["history"]] == [10, 20, 30, 40, 50]
    assert all(set(h) == set(production.COMMIT_RECEIPT_FIELDS) for h in doc["history"])
    assert p.authority.incident()["refused_outputs"] == [cause]

    tokens = production.TokenAuthority(b"unit-test-key-only" * 2, "scale")
    reader = production.Reader(
        p.authority, p.identity, tokens, p.mirror, lambda subject, context: True
    )
    context = doc["manifest"]["outputs"]["a"]["context"]
    token = tokens.issue(
        p.identity, subject="role", context=context, policy_epoch=doc["policy_epoch"]
    )
    result = reader.read("a", token)
    assert (result.hit, result.reason) == (False, "output_invalidated")
    assert result.detail == at(20, REFUSAL)
    served = reader.read("b", token)
    assert served.hit and served.detail is None


def test_refused_generation_receipts_pass_the_audit_exporter(tmp_path):
    """#57 audits commit receipts by their exact fields. The publish result,
    every retained history entry and the manifest's refused-binding receipt
    of a generation that refused an output all export and verify."""
    import io

    from smplcache import audit

    cat, p = _unproven_catalog(tmp_path)
    published = cat.apply(
        p, {"xid": 1, "change": [wal("items", [2, 1, None])]}, 20, 10, lambda _: None
    )
    doc = p.authority.view()[0]
    unsupported = list(audit.manifest_receipts(doc["manifest"]))
    assert {
        "key": "a",
        "kind": "unsupported",
        "reason": "source_numeric_null_ambiguous",
        "relation": "public.items",
        "column": "amount",
        "offset": 20,
    } in [
        {k: r.get(k) for k in ("key", "kind", "reason", "relation", "column", "offset")}
        for r in unsupported
    ]
    for receipts in (unsupported, doc["history"], [published]):
        out = io.StringIO()
        exported = audit.export_certificates(receipts, out)
        assert exported["records"] == len(receipts)
        verified = audit.verify_certificates(io.StringIO(out.getvalue()))
        assert verified["head"] == exported["head"]


@pytest.mark.parametrize(
    "tamper, parses",
    [
        (lambda o, m: None, True),
        (lambda o, m: o["refusal"].update(offset=m["offset"] + 1), False),
        (lambda o, m: o["refusal"].update(offset=True), False),
        (lambda o, m: o["refusal"].pop("reason"), False),
        (lambda o, m: o["refusal"].update(extra="x"), False),
        (lambda o, m: o.update(valid=True), False),
    ],
)
def test_stored_manifest_admits_only_a_well_formed_refusal(tmp_path, tamper, parses):
    """#59 validates every stored manifest output by its exact fields. A
    refused output's ``refusal`` is admitted (else no refused generation could
    be read back) and checked like at publication."""
    import copy
    from types import SimpleNamespace

    cat, p = _unproven_catalog(tmp_path)
    cat.apply(
        p, {"xid": 1, "change": [wal("items", [2, 1, None])]}, 20, 10, lambda _: None
    )
    doc = copy.deepcopy(p.authority.view()[0])
    tamper(doc["manifest"]["outputs"]["a"], doc["manifest"])
    stub = SimpleNamespace(postgres=False, limits=p.authority.limits)
    raw = production.encode(doc, p.authority.limits)
    if parses:
        production.Authority._parse_document(stub, raw)
    else:
        with pytest.raises(
            production.ProductionError, match="invalid_authority_schema"
        ):
            production.Authority._parse_document(stub, raw)


def test_bootstrap_refusal_is_in_the_manifest_and_incident(tmp_path):
    cat, p, _ = two_relation_catalog(tmp_path)
    receipt = cat.bootstrap(
        p,
        {"public.items": [], "public.other": []},
        10,
        lambda _: None,
        poisoned={"public.items": "amount"},
    )
    cause = ["source_numeric_nonfinite", "public.items", "amount", 10, 1]
    doc = p.authority.view()[0]
    assert set(receipt) == {"duplicate", *production.COMMIT_RECEIPT_FIELDS}
    assert set(doc["history"][-1]) == set(production.COMMIT_RECEIPT_FIELDS)
    assert doc["manifest"]["outputs"]["a"]["refusal"]["offset"] == 10
    assert p.authority.incident()["refused_outputs"] == [cause]


@pytest.mark.parametrize(
    "output",
    [
        {"valid": True, "value": 1, "refusal": at(10, REFUSAL)},
        {"valid": False, "value": None, "refusal": {"relation": "public.items"}},
        {"valid": False, "value": None, "refusal": {}},
        {"valid": False, "value": None, "refusal": {**at(10, REFUSAL), "column": ""}},
        {"valid": False, "value": None, "refusal": {**at(10, REFUSAL), "column": 7}},
        {"valid": False, "value": None, "refusal": {**at(10, REFUSAL), "extra": "x"}},
        # The offset is required, an integer, and never above the generation's.
        {"valid": False, "value": None, "refusal": REFUSAL},
        {"valid": False, "value": None, "refusal": at("10", REFUSAL)},
        {"valid": False, "value": None, "refusal": at(True, REFUSAL)},
        {"valid": False, "value": None, "refusal": at(-1, REFUSAL)},
        {"valid": False, "value": None, "refusal": at(11, REFUSAL)},
        {"valid": False, "value": None, "refusal": "source_numeric_nonfinite"},
        {"valid": False, "value": None, "why": REFUSAL},
    ],
)
def test_output_refusal_schema_is_validated(tmp_path, output):
    cat, p = make(tmp_path, tenant_bindings(1))
    with pytest.raises(
        production.ProductionError, match="invalid_output_(refusal|schema)"
    ):
        p.authority.publish(
            p.lease,
            p.identity,
            expected_generation=0,
            previous_offset=None,
            offset=10,
            transaction_id="snapshot:10:0",
            payload_hash="0" * 64,
            outputs={"tenant-0": {"context": "c", **output}},
            snapshot={"tenant-0": {}},
            receipts=[],
            bootstrap=True,
        )


def test_numeric_report_classifies_columns_and_warns_per_binding(tmp_path):
    """PR #61 review: ``check`` and bootstrap name, per binding, every
    referenced nullable numeric column whose first NULL will refuse it."""
    cat, p, metadata = two_relation_catalog(tmp_path)
    metadata = guarded(metadata, other="checked")
    metadata["public.items"]["columns"] = [
        *COLUMNS,
        ["rate", "numeric", -1, False],
        ["fee", "numeric", -1, True],
    ]
    cat.set_numeric_guard(metadata)
    report = cat.numeric_report()
    assert report["numeric_columns"] == {
        "public.items": {
            "not_null": ["fee"],
            "finite_check": [],
            "ambiguous": ["amount", "rate"],
        },
        "public.other": {"not_null": [], "finite_check": ["amount"], "ambiguous": []},
    }
    # ``rate`` is ambiguous but unread; ``other.amount`` is proven finite.
    # Every nullable column, checked or not, is named for the old-image rule.
    assert report["warnings"] == [
        {
            "key": "a",
            "relation": "public.items",
            "column": "amount",
            "rule": "source_numeric_null_ambiguous",
            "warning": runtime.NULL_AMBIGUOUS_WARNING,
        },
        {
            "key": "a",
            "relation": "public.items",
            "columns": ["amount", "rate"],
            "rule": "old_image_null",
            "warning": runtime.OLD_IMAGE_NULL_WARNING,
        },
        {
            "key": "b",
            "relation": "public.other",
            "columns": ["amount"],
            "rule": "old_image_null",
            "warning": runtime.OLD_IMAGE_NULL_WARNING,
        },
    ]
    for needle in ("NULL", "source_numeric_null_ambiguous", "NOT NULL", "CHECK"):
        assert needle in runtime.NULL_AMBIGUOUS_WARNING
    for needle in ("UPDATE or DELETE", "old image", "context_column_changed"):
        assert needle in runtime.OLD_IMAGE_NULL_WARNING
    # With every column NOT NULL there is nothing to warn about.
    strict = {
        rel: {"columns": [[*c[:3], True] for c in COLUMNS], "primary_key": ["id"]}
        for rel in ("public.items", "public.other")
    }
    cat.set_numeric_guard(strict)
    assert cat.numeric_report()["warnings"] == []


def test_runtime_invalidation_reason_is_kept_with_the_output(tmp_path):
    """PR #61 review (d): wal2json leaves a SQL NULL column out of the
    REPLICA IDENTITY FULL old image, and the runtime refuses the incomplete
    image, as before. That cause now stays with the output too."""
    cat, p, metadata = two_relation_catalog(tmp_path)
    cat.set_numeric_guard(guarded(metadata, items="checked", other="checked"))
    tables = {
        "public.items": [{"id": 1, "tenant_id": 1, "amount": None}],
        "public.other": [],
    }
    cat.bootstrap(p, tables, 10, lambda _: None)
    change = wal("items", [1, 1, 5], [1, 1])
    change["oldkeys"]["keynames"] = ["id", "tenant_id"]
    change["oldkeys"]["keytypes"] = ["integer", "integer"]
    cat.apply(
        p,
        {"xid": 1, "change": [wal("items", [2, 1, 4]), change]},
        20,
        10,
        lambda _: None,
    )
    cause = ["context_column_changed", None, None, 20, 1]
    assert p.authority.incident()["refused_outputs"] == [cause]
    cat.apply(
        p, {"xid": 2, "change": [wal("other", [1, 1, 2])]}, 30, 20, lambda _: None
    )
    manifest = p.authority.view()[0]["manifest"]
    assert manifest["outputs"]["a"] == {
        "context": manifest["outputs"]["a"]["context"],
        "valid": False,
        "value": None,
        "refusal": {"reason": "context_column_changed", "offset": 20},
    }
    assert manifest["outputs"]["b"]["value"] == {(): Decimal(2)}
    assert p.authority.incident()["refused_outputs"] == [cause]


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


@pytest.mark.parametrize(
    "xid, snapshot, completed",
    [
        (700, "800:900:", True),  # below xmin
        (850, "800:900:", True),  # between, not in progress
        (850, "800:900:850,860", False),  # in progress
        (860, "800:900:850,860", False),
        (851, "800:900:850,860", True),
        # Widened with xmax's epoch: epoch 1, xid 5 -> 2**32 + 5.
        (5, f"{2**32}:{2**32 + 10}:{2**32 + 5}", False),
        (6, f"{2**32}:{2**32 + 10}:{2**32 + 5}", True),
        # An id above xmax's low bits belongs to the previous epoch.
        (2**32 - 3, f"{2**32 - 5}:{2**32 + 10}:{2**32 - 3}", False),
        (2**32 - 4, f"{2**32 - 5}:{2**32 + 10}:{2**32 - 3}", True),
        # xmax is one past the highest completed id: an id at or above it
        # is still in progress and is not listed in xip (native PostgreSQL
        # shows ``230140:230140:`` while 230140 is open).
        (900, "800:900:", False),
        (901, "800:900:", False),
        (230140, "230140:230140:", False),
        (230139, "230140:230140:", True),
        (10, f"{2**32 - 5}:{2**32 + 10}:", False),  # next epoch's low bits
        (2**32 - 6, f"{2**32 - 5}:{2**32 + 10}:", True),
    ],
)
def test_xid_completed_reads_a_64_bit_snapshot(xid, snapshot, completed):
    from smplcache.production_postgres import xid_completed

    assert xid_completed(xid, snapshot) is completed


def old_values_only(change):
    """The same change with its old image as ``oldnames``/``oldvalues``
    (also accepted by the wal2json decoder) instead of ``oldkeys``."""
    old = change.pop("oldkeys")
    change["oldnames"] = old["keynames"]
    change["oldtypes"] = old["keytypes"]
    change["oldvalues"] = old["keyvalues"]
    return change


@pytest.mark.parametrize(
    "mode, reason",
    [
        ("not_null", "source_numeric_nonfinite"),
        ("open", "source_numeric_null_ambiguous"),
    ],
)
@pytest.mark.parametrize("delete", [False, True])
def test_a_wal_null_in_an_oldvalues_old_image_refuses_the_binding(
    tmp_path, mode, reason, delete
):
    """PR #61 owner review: the guard covers every old-image representation
    the decoder accepts, ``oldnames``/``oldvalues`` as well as ``oldkeys``."""
    cat, p, metadata = two_relation_catalog(tmp_path)
    cat.set_numeric_guard(guarded(metadata, items=mode, other="checked"))
    tables = {
        "public.items": [{"id": 9, "tenant_id": 1, "amount": Decimal(1)}],
        "public.other": [],
    }
    cat.bootstrap(p, tables, 10, lambda _: None)
    change = old_values_only(wal("items", [9, 1, 7], [9, 1, None]))
    if delete:
        change["kind"] = "delete"
        for field in ("columnnames", "columntypes", "columnvalues"):
            del change[field]
    assert "oldkeys" not in change
    cat.apply(p, {"xid": 1, "change": [change]}, 20, 10, lambda _: None)
    manifest = p.authority.view()[0]["manifest"]
    assert manifest["outputs"]["a"]["refusal"] == {
        "reason": reason,
        "relation": "public.items",
        "column": "amount",
        "offset": 20,
    }
    assert manifest["outputs"]["b"]["valid"] is True
    assert p.authority.incident()["refused_outputs"] == [
        [reason, "public.items", "amount", 20, 1]
    ]


def test_a_finite_oldvalues_old_image_is_applied(tmp_path):
    cat, p, metadata = two_relation_catalog(tmp_path)
    cat.set_numeric_guard(guarded(metadata, items="not_null", other="checked"))
    tables = {
        "public.items": [{"id": 9, "tenant_id": 1, "amount": Decimal(1)}],
        "public.other": [],
    }
    cat.bootstrap(p, tables, 10, lambda _: None)
    change = old_values_only(wal("items", [9, 1, 7], [9, 1, 1]))
    cat.apply(p, {"xid": 1, "change": [change]}, 20, 10, lambda _: None)
    out = p.authority.view()[0]["manifest"]["outputs"]["a"]
    assert out["valid"] is True and out["value"] == {(): Decimal(7)}


class FakeAuthorityClock:
    """Drives the SQLite authority's clock (integer Unix ms) by hand."""

    def __init__(self, monkeypatch):
        import time

        self.now, self.monkeypatch = time.time_ns() // 1_000_000, monkeypatch
        self.advance(0)

    def advance(self, ms):
        self.now += ms
        self.monkeypatch.setattr(production, "SQLITE_NOW_MS_SQL", str(self.now))


def test_one_binding_build_outlasting_the_lease_refuses_the_publish(
    tmp_path, monkeypatch
):
    """PR #61 owner review: the lease is renewed between binding builds, not
    during one. A single build that outlasts the remaining lease is not
    protected; the publish is then refused with the lease reason and
    nothing is published."""
    clock = FakeAuthorityClock(monkeypatch)
    cat, p = make(tmp_path, tenant_bindings(3))
    lease = p.lease
    p.authority.renew(lease, 1000)
    renewals = []

    def keepalive():
        # The worker's keepalive: the fenced renew, which fails by name once
        # the lease is gone.
        p.authority.renew(lease, 1000)
        renewals.append(clock.now)

    real = Binding.build
    built = []

    def stalled(self, tables):
        built.append(self.key)
        if len(built) == 2:
            clock.advance(5000)  # this one build outlasts the 1 s lease
        return real(self, tables)

    monkeypatch.setattr(Binding, "build", stalled)
    acknowledged = []
    with pytest.raises(production.ProductionError, match="^stale_or_expired_owner$"):
        cat.bootstrap(
            p,
            {"public.items": rows(8)},
            10,
            acknowledged.append,
            keepalive=keepalive,
        )
    # Renewed before the first two builds, never during the stalled one, and
    # the renewal after it is refused: nothing published or acknowledged.
    assert len(renewals) == 2 and acknowledged == []
    assert p.authority.view()[0]["manifest"] is None


def test_one_snapshot_fetch_outlasting_the_lease_refuses_the_bootstrap(
    tmp_path, monkeypatch
):
    """The same at the worker: the lease is renewed between fetched rows and
    between builds; a fetch that stalls past the lease is not renewed during
    it, and the bootstrap fails by the lease reason through the normal
    failed-bootstrap path (no publication, no slot acknowledgement)."""
    from contextlib import contextmanager

    from smplcache.production_postgres import PostgresWorker

    clock = FakeAuthorityClock(monkeypatch)
    cat, p = make(tmp_path, tenant_bindings(2), armed=False)
    p.authority.renew(p.lease, 1000)
    events = []

    class Source:
        relations = cat.relations
        limits = p.authority.limits
        persistent = False  # no owner session to bind (#59)

        def validate_catalog(self, catalog, schema):
            catalog.set_numeric_guard({})

        def control_origin_ids(self):
            return {}

        def control_origin_rows(self):
            return {}

        @contextmanager
        def snapshot(self, identity, keepalive, *, authority=None):
            for row in range(3):
                keepalive()
                if row == 1:
                    clock.advance(5000)  # one fetch stalls past the lease
                events.append(("row", row))
            yield {"public.items": rows(4)}, 10

        def acknowledge(self, *args):
            events.append(("ack", args))

    worker = PostgresWorker(Source(), cat, p, lease_ttl_ms=1000)
    with pytest.raises(production.ProductionError, match="^stale_or_expired_owner$"):
        worker.bootstrap()
    assert not [e for e in events if e[0] == "ack"]
    assert p.authority.view()[0]["manifest"] is None


def _guarded_pair(path):
    cat, p, metadata = two_relation_catalog(path)
    cat.set_numeric_guard(guarded(metadata, items="not_null", other="checked"))
    tables = {
        "public.items": [{"id": 1, "tenant_id": 1, "amount": Decimal(1)}],
        "public.other": [{"id": 1, "tenant_id": 1, "amount": Decimal(2)}],
    }
    cat.bootstrap(p, tables, 10, lambda _: None)
    return cat, p


@pytest.mark.parametrize(
    "first",
    [
        # A finite write, then the null: the refusal names the null's own
        # transaction offset, and the finite write is applied before it.
        {"xid": 1, "change": [wal("items", [2, 1, 5])]},
        # A runtime invalidation first: its cause stands, as per-transaction
        # publication would freeze the binding there.
        {
            "xid": 1,
            "change": [{"kind": "truncate", "schema": "public", "table": "items"}],
        },
    ],
)
def test_coalesced_refusals_match_per_transaction_publication(tmp_path, first):
    """A refused output (cause and offset) is the same whether its
    transactions are published one by one or coalesced into one generation:
    the offset is that of the refusing transaction."""
    txs = [
        (first, 20),
        ({"xid": 2, "change": [wal("items", [3, 1, None])]}, 30),
        ({"xid": 3, "change": [wal("other", [2, 1, 4])]}, 40),
    ]
    single_cat, single = _guarded_pair(tmp_path / "single")
    previous = 10
    for payload, offset in txs:
        single_cat.apply(single, payload, offset, previous, lambda _: None)
        previous = offset
    batched_cat, batched = _guarded_pair(tmp_path / "batched")
    batched_cat.apply_many(batched, txs, 10, lambda _: None)
    single_doc = single.authority.view()[0]
    batched_doc = batched.authority.view()[0]
    assert batched_doc["manifest"]["outputs"] == single_doc["manifest"]["outputs"]
    assert batched_doc["manifest"]["snapshot"] == single_doc["manifest"]["snapshot"]
    refusal = batched_doc["manifest"]["outputs"]["a"]["refusal"]
    assert refusal["offset"] == (30 if "columnnames" in first["change"][0] else 20)
    if "columnnames" in first["change"][0]:
        assert batched_doc["manifest"]["outputs"]["b"]["value"] == {(): Decimal(6)}
    # incident() names it at that offset too.
    assert [
        refusal["reason"],
        refusal.get("relation"),
        refusal.get("column"),
        refusal["offset"],
    ] in [cause[:4] for cause in batched.authority.incident()["refused_outputs"]]


@pytest.mark.parametrize(
    "relation, admitted",
    [
        ("s" * 63 + ".t", True),
        ("s." + "t" * 63, True),
        ("s" * 63 + "." + "t" * 63, True),
        ("s" * 64 + ".t", False),
        ("s." + "t" * 64, False),
        # 32 characters, 64 bytes in UTF-8 (and not a plain lowercase name).
        ("s." + "é" * 32, False),
        ("s." + "é" * 31 + "t", False),
    ],
)
def test_relation_name_parts_are_bounded_at_63_bytes(relation, admitted):
    """PR #61 review 4 (finding 7): PostgreSQL truncates an identifier to 63
    bytes, so a longer schema or relation name part would name another
    relation than the one bound. It is refused before any query."""
    from smplcache.production_postgres import PostgresSource

    def no_query(*args, **kwargs):
        pytest.fail("connected before validating the relation names")

    if admitted:
        source = PostgresSource("dsn", "slot", {relation}, connect=no_query)
        assert source.relations == {relation}
    else:
        with pytest.raises(
            production.ProductionError, match="^schema_qualified_relations_required$"
        ):
            PostgresSource("dsn", "slot", {relation, "s.ok"}, connect=no_query)
