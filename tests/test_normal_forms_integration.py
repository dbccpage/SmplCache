# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""
Milestone 2 verification suite for smplcache/normal_forms.py:
- FunctionalDependency, attribute_closure, minimal_cover, candidate_keys
- classify_normal_form (UNF / 1NF / 2NF / 3NF / E-KNF / BCNF)
- synthesize_3nf (Bernstein) and decompose_bcnf (Tsou-Fischer)
- tableau_chase lossless-join verification and spurious-tuple counterexample generation
- generate_sql_ddl topological ordering and foreign-key enforcement
- detect_fd_redundant_group_cols (Class D group-key reduction)
- SortedMultisetExtremumCache exact MIN/MAX maintenance and bounded window fallback
- Hypothesis property-based tests for closure axioms, minimal cover equivalence, and lossless decompositions
"""

from __future__ import annotations

from decimal import Decimal
import sqlite3
from typing import Any

from hypothesis import given, settings, strategies as st
import pytest

from smplcache import (
    DecisionKind,
    FunctionalDependency,
    Predicate,
    QueryShape,
    RelationalSchema,
    SortedMultisetExtremumCache,
    WriteEvent,
    attribute_closure,
    candidate_keys,
    classify_normal_form,
    decompose_bcnf,
    detect_fd_redundant_group_cols,
    generate_sql_ddl,
    minimal_cover,
    parse_sql,
    synthesize_3nf,
    tableau_chase,
)


def test_normal_form_classification_hierarchy() -> None:
    # 1. UNF (non-atomic list value in tuple)
    unf_schema = RelationalSchema(
        "orders_unf",
        ["order_id", "tags"],
        ["order_id -> tags"],
        tuples=[{"order_id": 1, "tags": ["urgent", "vip"]}],
    )
    rep_unf = classify_normal_form(unf_schema)
    assert rep_unf.highest_normal_form == "UNF"
    assert rep_unf.is_1nf is False

    # 2. 1NF (violates 2NF via partial dependency on composite key)
    schema_1nf = RelationalSchema(
        "order_lines",
        ["order_id", "item_id", "customer_id", "qty"],
        [
            "order_id, item_id -> customer_id, qty",
            "order_id -> customer_id",
        ],
    )
    rep_1nf = classify_normal_form(schema_1nf)
    assert rep_1nf.is_1nf is True
    assert rep_1nf.is_2nf is False
    assert rep_1nf.highest_normal_form == "1NF"

    # 3. 2NF (violates 3NF via transitive dependency order_id -> customer_id -> customer_tier)
    schema_2nf = RelationalSchema(
        "orders_denorm",
        ["order_id", "customer_id", "customer_tier", "amount"],
        [
            "order_id -> customer_id, amount",
            "customer_id -> customer_tier",
        ],
    )
    rep_2nf = classify_normal_form(schema_2nf)
    assert rep_2nf.is_1nf is True
    assert rep_2nf.is_2nf is True
    assert rep_2nf.is_3nf is False
    assert rep_2nf.highest_normal_form == "2NF"

    # 4. 3NF that violates BCNF: (student, course -> instructor; instructor -> course)
    schema_3nf = RelationalSchema(
        "enrollments",
        ["student", "course", "instructor"],
        [
            "student, course -> instructor",
            "instructor -> course",
        ],
    )
    rep_3nf = classify_normal_form(schema_3nf)
    assert rep_3nf.is_3nf is True
    assert rep_3nf.is_bcnf is False
    assert rep_3nf.highest_normal_form == "3NF"

    # 5. BCNF
    schema_bcnf = RelationalSchema(
        "customers",
        ["customer_id", "customer_tier", "region"],
        ["customer_id -> customer_tier, region"],
    )
    rep_bcnf = classify_normal_form(schema_bcnf)
    assert rep_bcnf.is_bcnf is True
    assert rep_bcnf.highest_normal_form == "BCNF"


def test_bernstein_3nf_and_tsou_fischer_bcnf_with_tableau_chase() -> None:
    schema = RelationalSchema(
        "orders",
        [
            "order_id",
            "customer_id",
            "customer_tier",
            "warehouse_id",
            "warehouse_region",
            "amount",
        ],
        [
            "order_id -> customer_id, warehouse_id, amount",
            "customer_id -> customer_tier",
            "warehouse_id -> warehouse_region",
        ],
    )

    rels_3nf = synthesize_3nf(schema)
    assert len(rels_3nf) == 3
    for r in rels_3nf:
        rep = classify_normal_form(r)
        assert rep.is_3nf is True

    chase_3nf = tableau_chase(schema, rels_3nf)
    assert chase_3nf.is_lossless is True
    assert chase_3nf.winning_row_index is not None
    assert chase_3nf.spurious_tuple_counterexample is None

    bcnf_res = decompose_bcnf(schema)
    assert bcnf_res.dependency_preserving is True
    for r in bcnf_res.relations:
        rep = classify_normal_form(r)
        assert rep.is_bcnf is True

    chase_bcnf = tableau_chase(schema, bcnf_res.relations)
    assert chase_bcnf.is_lossless is True


def test_lossy_decomposition_generates_spurious_tuple_counterexample() -> None:
    """
    Decomposing R(A, B, C) with FD A -> B into R1(A, C) and R2(B, C) is lossy.
    Verify that tableau_chase detects is_lossless == False and returns a concrete
    2-tuple counterexample whose projection-join synthesizes the spurious tuple.
    """
    schema = RelationalSchema("R", ["A", "B", "C"], ["A -> B"])
    chase = tableau_chase(schema, [["A", "C"], ["B", "C"]])
    assert chase.is_lossless is False
    assert chase.winning_row_index is None
    ce = chase.spurious_tuple_counterexample
    assert ce is not None
    orig_rows = ce["original_instance"]
    spurious = ce["spurious_joined_tuple"]
    assert len(orig_rows) == 2
    assert spurious not in orig_rows

    # Verify natural join of projections Pi_{A,C}(orig) |><| Pi_{B,C}(orig) contains `spurious`
    proj_ac = {(r["A"], r["C"]) for r in orig_rows}
    proj_bc = {(r["B"], r["C"]) for r in orig_rows}
    joined = [
        {"A": a, "B": b, "C": c1}
        for (a, c1) in proj_ac
        for (b, c2) in proj_bc
        if c1 == c2
    ]
    assert spurious in joined


def test_generate_sql_ddl_topological_order_and_sqlite_execution() -> None:
    schema = RelationalSchema(
        "orders",
        [
            "order_id",
            "customer_id",
            "customer_tier",
            "warehouse_id",
            "warehouse_region",
            "amount",
        ],
        [
            "order_id -> customer_id, warehouse_id, amount",
            "customer_id -> customer_tier",
            "warehouse_id -> warehouse_region",
        ],
    )
    bcnf_res = decompose_bcnf(schema)
    pg_ddl = generate_sql_ddl(bcnf_res.relations, dialect="postgres")
    ms_ddl = generate_sql_ddl(bcnf_res.relations, dialect="mssql")

    assert len(pg_ddl.foreign_keys) >= 2
    assert "NUMERIC(12, 2)" in pg_ddl.ddl_script
    assert "DECIMAL(12, 2)" in ms_ddl.ddl_script
    assert "CREATE INDEX" in pg_ddl.ddl_script

    # Execute generated DDL in SQLite with foreign keys enabled to verify
    # topological creation order (parents created before referencing children)
    conn = sqlite3.connect(":memory:")
    conn.execute("PRAGMA foreign_keys = ON;")
    for stmt in pg_ddl.statements:
        conn.execute(stmt)
    conn.close()


def test_detect_fd_redundant_group_cols() -> None:
    parsed = parse_sql(
        "SELECT customer_id, customer_tier, region, SUM(amount) "
        "FROM orders WHERE status = 'PAID' "
        "GROUP BY customer_id, customer_tier, region"
    )
    assert parsed.is_supported and parsed.shape is not None
    report = detect_fd_redundant_group_cols(
        parsed.shape,
        [
            "customer_id -> customer_tier",
            "customer_tier -> region",
        ],
    )
    assert report.original_group_cols == (
        "customer_id",
        "customer_tier",
        "region",
    )
    assert report.minimal_group_cols == ("customer_id",)
    assert set(report.redundant_group_cols) == {"customer_tier", "region"}
    assert report.reduced_shape is not None
    assert report.reduced_shape.group_cols == ("customer_id",)


def test_sorted_multiset_extremum_cache_min_max_and_window_exhaustion() -> None:
    shape = QueryShape(
        relation="orders",
        agg_fn="min",
        agg_col="amount",
        group_cols=("region",),
        predicate=Predicate.from_eq("status", "PAID"),
        name="min_amount_by_region",
    )
    initial_rows = [
        {"id": 1, "region": "us", "status": "PAID", "amount": Decimal("20.00")},
        {"id": 2, "region": "us", "status": "PAID", "amount": Decimal("10.00")},
        {"id": 3, "region": "us", "status": "PAID", "amount": Decimal("30.00")},
    ]
    # Bounded window of size 2 per group: retains [10.00, 20.00], truncates 30.00
    cache = SortedMultisetExtremumCache.from_rows(
        shape, initial_rows, agg_fn="min", max_window_per_group=2
    )
    assert cache.values["us"] == Decimal("10.00")

    # Delete current minimum (10.00): window still has 20.00 -> REPAIR (FIX IN PLACE)!
    d1 = cache.process(
        WriteEvent(
            relation="orders",
            old={
                "id": 2,
                "region": "us",
                "status": "PAID",
                "amount": Decimal("10.00"),
            },
            event_id="del_10",
        )
    )
    assert d1.kind == DecisionKind.REPAIR
    assert cache.values["us"] == Decimal("20.00")

    # Delete second minimum (20.00): retained window is now empty while 1 truncated row (30.00)
    # still exists in group "us" -> must safely latch to INVALIDATE ("extremum_window_exhausted")!
    d2 = cache.process(
        WriteEvent(
            relation="orders",
            old={
                "id": 1,
                "region": "us",
                "status": "PAID",
                "amount": Decimal("20.00"),
            },
            event_id="del_20",
        )
    )
    assert d2.kind == DecisionKind.INVALIDATE
    assert d2.reason == "extremum_window_exhausted"


_ATTR_POOL = ("a", "b", "c", "d", "e")


@st.composite
def _fd_set_strategy(
    draw: st.DrawFn,
) -> tuple[frozenset[str], list[FunctionalDependency]]:
    n_attrs = draw(st.integers(min_value=2, max_value=5))
    attrs = frozenset(_ATTR_POOL[:n_attrs])
    attr_list = sorted(attrs)
    n_fds = draw(st.integers(min_value=1, max_value=5))
    fds: list[FunctionalDependency] = []
    for _ in range(n_fds):
        lhs = draw(
            st.sets(
                st.sampled_from(attr_list), min_size=1, max_size=max(1, n_attrs - 1)
            )
        )
        rhs = draw(
            st.sets(
                st.sampled_from(attr_list), min_size=1, max_size=max(1, n_attrs - 1)
            )
        )
        fds.append(FunctionalDependency(lhs, rhs))
    return attrs, fds


@given(_fd_set_strategy())
@settings(max_examples=50, deadline=None)
def test_property_minimal_cover_equivalence_and_lossless_synthesis(
    data: tuple[frozenset[str], list[FunctionalDependency]],
) -> None:
    attrs, fds = data
    cover = minimal_cover(fds)

    # 1. Minimal cover preserves attribute closure for every subset of attributes
    from itertools import combinations

    attr_list = sorted(attrs)
    for r in range(1, len(attr_list) + 1):
        for comb in combinations(attr_list, r):
            assert attribute_closure(comb, fds) == attribute_closure(comb, cover)

    # 2. Bernstein 3NF synthesis is lossless and every synthesized table satisfies 3NF
    schema = RelationalSchema("prop_rel", attrs, fds)
    rels_3nf = synthesize_3nf(schema)
    assert tableau_chase(schema, rels_3nf).is_lossless is True
    for r_3nf in rels_3nf:
        assert classify_normal_form(r_3nf).is_3nf is True

    # 3. Tsou-Fischer BCNF decomposition is lossless and every decomposed table satisfies BCNF
    bcnf_decomp = decompose_bcnf(schema)
    assert tableau_chase(schema, bcnf_decomp.relations).is_lossless is True
    for r_bcnf in bcnf_decomp.relations:
        assert classify_normal_form(r_bcnf).is_bcnf is True


def test_sorted_multiset_extremum_cache_truncation_frontier_never_corrupts_on_insert_after_delete() -> (
    None
):
    """
    Regression test for Bug 1 (SortedMultisetExtremumCache truncation frontier):
    With max_window_per_group=2 and initial values [10, 20, 30] (window=[10, 20],
    truncation_bound=30):
    1. DELETE(10) shrinks window to [20] (len(win) == 1 < 2, but truncated row 30 remains).
    2. INSERT(40) must NOT enter the retained window ahead of truncated row 30.
    3. DELETE(20) exhausts the retained window while {30, 40} remain in the group,
       so process() must return DecisionKind.INVALIDATE ("extremum_window_exhausted")
       rather than silently reporting 40 when the true minimum is 30.
    """
    shape = QueryShape(
        relation="orders",
        agg_fn="min",
        agg_col="amount",
        group_cols=("region",),
        predicate=Predicate.from_eq("status", "PAID"),
        name="min_amount_by_region",
    )
    cache = SortedMultisetExtremumCache.from_rows(
        shape,
        [
            {"id": 1, "region": "us", "status": "PAID", "amount": Decimal("10.00")},
            {"id": 2, "region": "us", "status": "PAID", "amount": Decimal("20.00")},
            {"id": 3, "region": "us", "status": "PAID", "amount": Decimal("30.00")},
        ],
        agg_fn="min",
        max_window_per_group=2,
    )
    assert cache.values["us"] == Decimal("10.00")

    # 1. Delete 10.00 -> window has [20.00]
    d1 = cache.process(
        WriteEvent(
            relation="orders",
            old={"id": 1, "region": "us", "status": "PAID", "amount": Decimal("10.00")},
            event_id="del_10",
        )
    )
    assert d1.kind == DecisionKind.REPAIR
    assert cache.values["us"] == Decimal("20.00")

    # 2. Insert 40.00 (>= truncation_bound 30.00) -> stays in truncated multiset
    d2 = cache.process(
        WriteEvent(
            relation="orders",
            new={"id": 4, "region": "us", "status": "PAID", "amount": Decimal("40.00")},
            event_id="ins_40",
        )
    )
    assert d2.kind == DecisionKind.REPAIR
    assert cache.values["us"] == Decimal("20.00")

    # 3. Atomic same-group UPDATE of 20.00 -> 15.00 (< truncation_bound 30.00) repairs in place!
    d3 = cache.process(
        WriteEvent(
            relation="orders",
            old={"id": 2, "region": "us", "status": "PAID", "amount": Decimal("20.00")},
            new={"id": 2, "region": "us", "status": "PAID", "amount": Decimal("15.00")},
            event_id="upd_20_to_15",
        )
    )
    assert d3.kind == DecisionKind.REPAIR
    assert cache.values["us"] == Decimal("15.00")

    # 4. Delete 15.00 -> window is now empty while {30.00, 40.00} remain -> INVALIDATE!
    d4 = cache.process(
        WriteEvent(
            relation="orders",
            old={"id": 2, "region": "us", "status": "PAID", "amount": Decimal("15.00")},
            event_id="del_15",
        )
    )
    assert d4.kind == DecisionKind.INVALIDATE
    assert d4.reason == "extremum_window_exhausted"


def test_zaniolo_eknf_classification() -> None:
    """
    Verify check_eknf classifies schemas using Zaniolo's (1982) Elementary Key Normal Form:
    Every non-trivial FD X -> A either has X as a superkey or A as an elementary key attribute.
    """
    # R(A, B, C) with AB -> C and C -> B: candidate keys are {A, B} and {A, C};
    # both are elementary keys, so B belongs to elementary key {A, B} -> satisfies 3NF and E-KNF,
    # but violates BCNF because C is not a superkey.
    schema = RelationalSchema("R", ["A", "B", "C"], ["A, B -> C", "C -> B"])
    rep = classify_normal_form(schema)
    assert rep.is_3nf is True
    assert rep.is_eknf is True
    assert rep.is_bcnf is False


def test_extremum_sql_extractor_top_k_substrate_and_tuning_e4() -> None:
    from unittest.mock import patch
    from smplcache import ColdRebuildSubstrate, HAS_DUCKDB, certify_event
    from smplcache.tuning.experiments import run_e4
    from smplcache.tuning.replay import generate_day, run_plain

    # 1. parse_sql extraction of MIN and MAX queries + SortedMultisetExtremumCache integration
    sql_min = (
        "SELECT region, MIN(amount) FROM orders WHERE status = 'PAID' GROUP BY region"
    )
    res_default = parse_sql(sql_min, name="min_paid_by_region")
    assert res_default.is_supported is False
    assert res_default.reason == "min_max_requires_auxiliary_state"
    assert res_default.shape is not None
    assert res_default.shape.agg_fn == "min"
    assert res_default.shape.agg_col == "amount"
    assert res_default.shape.group_cols == ("region",)

    res_allowed = parse_sql(
        "SELECT region, MAX(amount) FROM orders WHERE status = 'PAID' GROUP BY region",
        name="max_paid_by_region",
        allow_extremum=True,
    )
    assert res_allowed.is_supported is True
    assert res_allowed.shape is not None
    assert res_allowed.shape.agg_fn == "max"
    assert res_allowed.shape.agg_col == "amount"

    # Stateless certify_event still requires SortedMultisetExtremumCache
    stateless_dec = certify_event(
        res_allowed.shape,
        WriteEvent(
            relation="orders",
            new={"id": 1, "region": "us", "status": "PAID", "amount": Decimal("10.00")},
            operation="INSERT",
        ),
    )
    assert stateless_dec.kind == DecisionKind.UNSUPPORTED
    assert stateless_dec.reason == "min_max_requires_auxiliary_state"

    # 2. Top-K SQL window seeding in ColdRebuildSubstrate.rebuild_extremum_cache & process_or_rebuild
    seed_rows = [
        {"id": 1, "region": "us", "status": "PAID", "amount": Decimal("10.00")},
        {"id": 2, "region": "us", "status": "PAID", "amount": Decimal("20.00")},
        {"id": 3, "region": "us", "status": "PAID", "amount": Decimal("30.00")},
        {"id": 4, "region": "us", "status": "PAID", "amount": Decimal("40.00")},
        {"id": 5, "region": "us", "status": "PAID", "amount": Decimal("50.00")},
        {"id": 6, "region": "eu", "status": "PAID", "amount": Decimal("15.00")},
        {"id": 7, "region": "eu", "status": "PAID", "amount": Decimal("25.00")},
        {"id": 8, "region": "us", "status": "PENDING", "amount": Decimal("1.00")},
        {"id": 9, "region": "us", "status": "PAID", "amount": None},
    ]
    backends: list[str] = ["sqlite"] + (["duckdb"] if HAS_DUCKDB else [])
    for backend in backends:
        sub = ColdRebuildSubstrate(backend=backend, database=":memory:")  # type: ignore[arg-type]
        sub.create_and_seed_table("orders", seed_rows)
        ext_cache = SortedMultisetExtremumCache(shape=res_default.shape, window_size=2)
        with patch.object(
            sub,
            "fetch_table_rows",
            side_effect=AssertionError("full-table scan forbidden"),
        ):
            sub.rebuild_extremum_cache(ext_cache)

        assert ext_cache.values == {
            "us": Decimal("10.00"),
            "eu": Decimal("15.00"),
        }
        assert ext_cache._windows["us"] == [Decimal("10.00"), Decimal("20.00")]
        assert ext_cache._group_counts["us"] == 5
        assert "us" in ext_cache._truncated_groups
        assert ext_cache._truncation_bound["us"] == Decimal("30.00")
        assert ext_cache._windows["eu"] == [Decimal("15.00"), Decimal("25.00")]
        assert ext_cache._group_counts["eu"] == 2
        assert "eu" not in ext_cache._truncated_groups

        # Delete 10.00 -> in-place repair without cold rebuild
        d_rep, _, rebuilt_1 = sub.process_or_rebuild(
            res_default.shape,
            ext_cache,
            WriteEvent(
                relation="orders",
                old={
                    "id": 1,
                    "region": "us",
                    "status": "PAID",
                    "amount": Decimal("10.00"),
                },
                operation="DELETE",
            ),
            apply_to_substrate=True,
        )
        assert d_rep.kind == DecisionKind.REPAIR
        assert rebuilt_1 is False
        assert ext_cache.values["us"] == Decimal("20.00")
        assert ext_cache._group_counts["us"] == 4

        # Delete 20.00 -> exhausts K=2 window while 3 rows remain -> INVALIDATE + top-K cold rebuild
        with patch.object(
            sub,
            "fetch_table_rows",
            side_effect=AssertionError("full-table scan forbidden"),
        ):
            d_inv, _, rebuilt_2 = sub.process_or_rebuild(
                res_default.shape,
                ext_cache,
                WriteEvent(
                    relation="orders",
                    old={
                        "id": 2,
                        "region": "us",
                        "status": "PAID",
                        "amount": Decimal("20.00"),
                    },
                    operation="DELETE",
                ),
                apply_to_substrate=True,
            )
        assert d_inv.kind == DecisionKind.INVALIDATE
        assert d_inv.reason == "extremum_window_exhausted"
        assert rebuilt_2 is True
        assert ext_cache.values["us"] == Decimal("30.00")
        assert ext_cache._windows["us"] == [Decimal("30.00"), Decimal("40.00")]
        assert ext_cache._group_counts["us"] == 3
        assert ext_cache._truncation_bound["us"] == Decimal("50.00")
        sub.close()

    # 3. Experiment E4 (min_max_multiset) achieves supported status with 0 oracle mismatches
    day = generate_day(seed=7, writes=600, rows_per_table=80)
    plain = run_plain(day)
    e4_out = run_e4(day, plain, min_max_window_k=16)
    assert e4_out["receipt_chain_intact"] is True
    admit_suggestions = [s for s in e4_out["suggestions"] if s["kind"] == "admit_shape"]
    assert len(admit_suggestions) == 1
    admit_verdict = admit_suggestions[0]["verdict"]
    assert admit_verdict["status"] == "supported"
    assert admit_verdict["evidence"]["oracle_mismatches"] == 0
    assert admit_verdict["evidence"]["hits_after"] > 0
    assert admit_verdict["evidence"]["repairs_after"] > 0
    assert (
        admit_verdict["evidence"]["db_reads_after"]
        < admit_verdict["evidence"]["db_reads_before"]
    )
