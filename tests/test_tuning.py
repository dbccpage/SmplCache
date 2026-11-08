# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Self-tuning: invariants, the engine in SmplCache, the store port, and the mutation protocol."""

from __future__ import annotations

from typing import Any, Mapping, Sequence
import unittest
from unittest import mock

from smplcache.smplcache import (
    Certificate,
    Decision,
    DecisionKind,
    QueryShape,
    WriteEvent,
    certify_event,
)
from smplcache.tuning import (
    VENDORED_ENGINE_SHA256,
    Candidate,
    Loop,
    MistakeMemory,
    Policy,
    PolicyAuthorizer,
    ReceiptChainBroken,
    ReceiptLog,
    RoleConflict,
    SelfAuthorization,
    Verdict,
    authorize,
    replay,
    vendored_engine_sha256,
)
import smplcache.tuning.replay as rp
from smplcache.tuning.bandit import (
    ThompsonAdmission,
    lfu_admission,
    lru_admission,
    run_capped,
)
from smplcache.tuning.counterfactual import estimate_capped_from_receipts
from smplcache.tuning.mistakes import (
    CounterfactualEvaluator,
    RereadSuggestionProposer,
    cluster_rereads,
    with_full_before_images,
)
from smplcache.tuning.replay import (
    CacheConfig,
    CacheSim,
    benchmark_shapes,
    generate_day,
    run_plain,
    run_ttl,
)
from smplcache.tuning.search import (
    HeldOutEvaluator,
    Rollout,
    audit_config_receipts,
    greedy_drop,
    uct_search,
)
from smplcache.tuning.store import (
    InMemoryStoreAdapter,
    RedisStoreAdapter,
    StoreApplicationError,
)

try:
    import numpy  # noqa: F401

    HAS_NUMPY = True
except ImportError:  # pragma: no cover
    HAS_NUMPY = False

SMALL: dict[str, Any] = dict(seed=3, writes=600)
NAMES = [s.name for s in benchmark_shapes()]
CACHEABLE = frozenset(s.name for s in benchmark_shapes() if s.agg_fn is not None)


class _NullMemory(MistakeMemory):
    def remember(self, mistake: Any) -> None:
        return None


class _Proposer:
    name = "p"

    def __init__(self, cands: Sequence[Candidate]) -> None:
        self.cands = list(cands)

    def propose(self, context: Mapping[str, Any]) -> Sequence[Candidate]:
        return self.cands


class _Evaluator:
    name = "e"

    def __init__(self, status: str) -> None:
        self.status = status

    def evaluate(self, candidate: Candidate, history: Any) -> Verdict:
        return Verdict(self.status, self.name, "fixed", {"improvement": 1.0})  # type: ignore[arg-type]


class TestVendoredEngine(unittest.TestCase):
    def test_vendored_engine_matches_recorded_hash(self) -> None:
        self.assertEqual(vendored_engine_sha256(), VENDORED_ENGINE_SHA256)

    def test_engine_separation_rules_hold_in_smplcache(self) -> None:
        cand = Candidate("tweak", {"x": 1}, "p")
        policy = Policy("t", auto_approve_kinds=frozenset({"tweak"}))

        class SelfStamp:
            name = "p"  # same name as the proposer

            def authorize(self, c: Candidate, v: Verdict, p: Policy) -> Any:
                raise AssertionError("never reached")

        with self.assertRaises(RoleConflict):
            Loop(_Proposer([cand]), _Evaluator("supported"), SelfStamp(), policy)
        with self.assertRaises(SelfAuthorization):
            authorize(
                SelfStamp(),
                cand,
                Verdict("supported", "e", "ok", {"improvement": 1.0}),
                policy,
            )
        denied = authorize(
            PolicyAuthorizer(), cand, Verdict("refuted", "e", "no"), policy
        )
        self.assertEqual(denied.status, "denied")


class TestReplayInvariants(unittest.TestCase):
    def test_plain_replay_has_no_oracle_mismatch_and_ttl_does(self) -> None:
        day = generate_day(**SMALL)
        plain = run_plain(day)
        self.assertEqual(plain.oracle_mismatches, 0)
        self.assertGreater(plain.oracle_checks, 50)
        self.assertGreater(plain.hit_rate, 0.5)
        ttl = run_ttl(day, 200)
        self.assertGreater(
            ttl.oracle_mismatches, 0
        )  # the TTL baseline's defined failure, measured

    def test_window_slices_carry_database_state(self) -> None:
        day = generate_day(**SMALL)
        window = day.slice(len(day.stream) // 2, len(day.stream))
        self.assertEqual(run_plain(window).oracle_mismatches, 0)

    def test_partition_store_only_adds_collateral_never_mismatch(self) -> None:
        day = generate_day(**SMALL)
        part = {n: ("a" if i % 2 else "b") for i, n in enumerate(NAMES)}
        res = CacheSim(
            day, CacheConfig(frozenset(NAMES), part, "partition", label="p")
        ).run()
        self.assertEqual(res.oracle_mismatches, 0)
        self.assertGreaterEqual(res.rereads, run_plain(day).rereads)

    def test_capped_admission_policies_keep_oracle_clean(self) -> None:
        day = generate_day(**SMALL)
        for label, policy in (
            ("lru", lru_admission),
            ("lfu", lfu_admission),
            ("ts", ThompsonAdmission(None, 1)),
        ):
            res = run_capped(day, CACHEABLE, 4, policy, label)
            self.assertEqual(res.oracle_mismatches, 0, label)
            self.assertLessEqual(
                max(len(CacheSim(day, CacheConfig(CACHEABLE)).resident()), 0), 11
            )

    def test_counterfactual_estimate_matches_actual_capped_replay(self) -> None:
        day = generate_day(**SMALL)
        plain = run_plain(day)
        for policy, fn in (("lru", lru_admission), ("lfu", lfu_admission)):
            est = estimate_capped_from_receipts(plain.event_log, CACHEABLE, 4, policy)
            actual = run_capped(day, CACHEABLE, 4, fn, policy, fast=True)
            self.assertEqual(
                (est["db_reads"], est["hits"]), (actual.db_reads, actual.hits), policy
            )


@unittest.skipUnless(HAS_NUMPY, "numpy extra not installed")
class TestSpectral(unittest.TestCase):
    def test_density_matrix_entropy_and_partition(self) -> None:
        from smplcache.tuning.spectral import (
            EntropyDriftDetector,
            density_matrix,
            eigenmode_partition,
            von_neumann_entropy,
        )

        vecs = [frozenset({"a", "b"})] * 5 + [frozenset({"c"})] * 5
        rho = density_matrix(vecs, ["a", "b", "c", "d"])
        self.assertAlmostEqual(float(rho.trace()), 1.0)
        s = von_neumann_entropy(rho)
        self.assertGreater(s, 0.5)
        part = eigenmode_partition(rho, ["a", "b", "c", "d"], 2)
        self.assertEqual(part["a"], part["b"])
        self.assertNotEqual(part["a"], part["c"])
        det = EntropyDriftDetector(["a", "b", "c", "d"], window=10, threshold_bits=0.3)
        for v in vecs:
            det.observe(v)
        drifted, entropy = det.check()
        self.assertTrue(
            drifted
        )  # first window with enough data counts as drift from "no reference"
        det.accept(entropy)
        self.assertFalse(det.check()[0])

    def test_repartition_loop_declines_a_bad_partition(self) -> None:
        from smplcache.tuning.spectral import (
            PartitionReplayEvaluator,
            relation_partition,
        )

        day = generate_day(**SMALL)
        current = relation_partition(NAMES)
        bad = {n: "one" for n in NAMES}
        cand = Candidate(
            "repartition", {"k": 1, "partition": bad}, "spectral-repartition-proposer"
        )
        verdict = PartitionReplayEvaluator(min_writes=100).evaluate(
            cand,
            {
                "day": day,
                "current_partition": current,
                "materialized": frozenset(NAMES),
            },
        )
        self.assertEqual(verdict.status, "refuted")


class TestSearchAndBandit(unittest.TestCase):
    def test_uct_never_beats_its_own_rollout_scores_and_greedy_is_consistent(
        self,
    ) -> None:
        day = generate_day(**SMALL)
        rollout = Rollout(day, memory_cost=0.5)
        names = sorted(CACHEABLE)
        best, value, stats = uct_search(
            frozenset(names), names, rollout, budget=6, depth=2
        )
        self.assertEqual(value, rollout.score(best))
        self.assertLessEqual(stats["rollouts"], 7)
        g_state, g_value = greedy_drop(frozenset(names), names, rollout)
        self.assertGreaterEqual(g_value, rollout.score(frozenset(names)))

    def test_held_out_evaluator_and_audit_agree(self) -> None:
        day = generate_day(**SMALL)
        names = sorted(CACHEABLE)
        cand = Candidate(
            "materialize_set",
            {"materialized": names[:5], "memory_cost": 0.5},
            "uct-config-proposer",
        )
        loop = Loop(
            _Proposer([cand]),
            HeldOutEvaluator(),
            PolicyAuthorizer(),
            Policy("t", auto_approve_kinds=frozenset({"materialize_set"})),
        )
        loop.run_once(
            {}, {"day": day, "materialized": frozenset(names)}, run_label="run-1"
        )
        self.assertEqual(audit_config_receipts(loop.log, day, frozenset(names)), [])

    def test_admission_prior_learned_from_receipts(self) -> None:
        day = generate_day(**SMALL)
        first = run_capped(
            day, CACHEABLE, 4, ThompsonAdmission(None, 1), "learn", fast=True
        )
        prior = ThompsonAdmission.from_result(first)
        self.assertEqual(set(prior.prior), set(first.per_shape))
        for a, b in prior.prior.values():
            self.assertGreaterEqual(a, 1.0)
            self.assertGreaterEqual(b, 1.0)


class TestMistakes(unittest.TestCase):
    def test_reread_clusters_become_human_reviewed_suggestions(self) -> None:
        day = generate_day(**SMALL)
        plain = run_plain(day)
        clusters = cluster_rereads(plain)
        reasons = {c.reason for c in clusters}
        self.assertIn("missing_evidence_for_repair", reasons)
        self.assertIn("unsupported_shape", reasons)
        loop = Loop(
            RereadSuggestionProposer(),
            CounterfactualEvaluator(),
            PolicyAuthorizer(),
            Policy(
                "e4",
                human_review_kinds=frozenset({"replica_identity_full", "admit_shape"}),
            ),
        )
        applied: list[Candidate] = []

        def _record_apply(c: Candidate) -> Mapping[str, Any]:
            applied.append(c)
            return {}

        summary = loop.run_once(
            {"result": plain},
            {"day": day, "materialized": frozenset(NAMES)},
            apply=_record_apply,
            run_label="run-1",
        )
        self.assertGreaterEqual(summary.needs_human, 2)
        self.assertEqual(summary.applied, 0)
        self.assertEqual(applied, [])  # suggestions never self-apply
        kinds = {c.kind for c, _, _ in summary.pending_human}
        self.assertEqual(kinds, {"replica_identity_full", "admit_shape"})
        supported = [
            v for c, v, _ in summary.pending_human if c.kind == "replica_identity_full"
        ]
        self.assertTrue(all(v.status == "supported" for v in supported))
        self.assertEqual(loop.log.verify(), -1)

    def test_full_before_images_remove_missing_evidence_and_keep_oracle_clean(
        self,
    ) -> None:
        day = generate_day(**SMALL)
        fixed = with_full_before_images(day, "customers")
        res = run_plain(fixed)
        self.assertEqual(res.oracle_mismatches, 0)
        self.assertEqual(
            sum(
                s.reasons.get("missing_evidence_for_repair", 0)
                for s in res.per_shape.values()
            ),
            0,
        )


class TestStorePort(unittest.TestCase):
    def _decision(self, kind: DecisionKind, event_id: str = "evt-1") -> Decision:
        cert = Certificate("s", event_id, "orders", kind, "")
        if kind == DecisionKind.REPAIR:
            return Decision.repair("value_change", cert)
        if kind == DecisionKind.PRESERVE:
            return Decision.preserve("disjoint_columns", cert)
        return Decision.invalidate("missing_evidence_for_repair", cert)

    def test_in_memory_adapter_evicts_and_keeps_receipts(self) -> None:
        log = ReceiptLog()
        store = InMemoryStoreAdapter(max_certificates=2, receipt_log=log)
        store.set("k", {"v": 1})
        cert = store.apply_certified_decision("k", self._decision(DecisionKind.REPAIR))
        self.assertEqual(cert.decision_kind, DecisionKind.INVALIDATE)
        self.assertEqual(cert.reason_code, "repair_execution_unavailable")
        self.assertIsNone(store.get("k"))
        store.set("k", 2)
        # A different event: the canonical adapter refuses a conflicting
        # receipt for the same (key, event_id).
        store.apply_certified_decision(
            "k", self._decision(DecisionKind.PRESERVE, "evt-2")
        )
        self.assertEqual(store.get("k"), 2)
        with self.assertRaises(StoreApplicationError):
            store.apply_certified_decision(
                "k", self._decision(DecisionKind.INVALIDATE, "evt-3")
            )  # cap reached, refused before touching
        self.assertEqual(store.get("k"), 2)
        self.assertEqual(len(store.get_certificates()), 2)
        self.assertEqual(len(log), 2)
        self.assertEqual(log.verify(), -1)

    def test_redis_adapter_without_client_stores_receipt_next_to_key(self) -> None:
        store = RedisStoreAdapter()
        store.set("orders:sum", {"north": 5})
        cert = store.apply_certified_decision(
            "orders:sum", self._decision(DecisionKind.INVALIDATE)
        )
        self.assertIsNone(store.get("orders:sum"))
        receipt = store.get(store.receipt_key("orders:sum", cert.event_id))
        self.assertIsNotNone(receipt)
        assert receipt is not None
        self.assertEqual(receipt["decision"], "invalidate")
        self.assertEqual(receipt["reason"], "missing_evidence_for_repair")

    def test_redis_adapter_with_unacknowledged_set_fails(self) -> None:
        class Client:
            def __init__(self) -> None:
                self.d: dict[str, str] = {}

            def get(self, k: str) -> Any:
                return self.d.get(k)

            def set(self, k: str, v: str) -> Any:
                self.d[k] = v
                return None  # not acknowledged

            def delete(self, k: str) -> int:
                return int(self.d.pop(k, None) is not None)

        store = RedisStoreAdapter(Client())
        store.set("k", 1)
        with self.assertRaises(StoreApplicationError):
            store.apply_certified_decision("k", self._decision(DecisionKind.INVALIDATE))


# --- Part 3: the mutation protocol. One test per row of docs/MUTATIONS.md. ---------------------


class TestMutations(unittest.TestCase):
    def test_m1_keep_on_a_write_that_touches_the_query_is_caught_by_the_oracle(
        self,
    ) -> None:
        day = generate_day(**SMALL)
        real = rp.process_event

        def keep(shape: QueryShape, cache: Any, event: WriteEvent) -> Decision:
            d = real(shape, cache, event)
            if d.kind in (DecisionKind.INVALIDATE, DecisionKind.UNSUPPORTED):
                return Decision.preserve("mutated_keep", d.certificate)
            return d

        with mock.patch.object(rp, "process_event", keep):
            mutated = run_plain(day)
        self.assertGreater(mutated.oracle_mismatches, 0)
        self.assertEqual(run_plain(day).oracle_mismatches, 0)  # fix: real certifier
        with mock.patch.object(rp, "process_event", keep):
            self.assertGreater(
                run_plain(day).oracle_mismatches, 0
            )  # re-applied: caught again

    def test_m2_drift_threshold_zero_is_refused(self) -> None:
        if not HAS_NUMPY:
            self.skipTest("numpy extra not installed")
        from smplcache.tuning.spectral import EntropyDriftDetector

        with self.assertRaises(ValueError):
            EntropyDriftDetector(NAMES, threshold_bits=0.0)
        EntropyDriftDetector(NAMES, threshold_bits=0.3)

    def test_m3_proposer_authorizing_itself_is_refused(self) -> None:
        cand = Candidate("materialize_set", {"materialized": []}, "uct-config-proposer")

        class Forward:
            name = "forwarder"

            def authorize(self, c: Candidate, v: Verdict, p: Policy) -> Any:
                from smplcache.tuning import Authorization

                return Authorization("approved", c.origin, "self", p.policy_id)

        with self.assertRaises(SelfAuthorization):
            authorize(
                Forward(),
                cand,
                Verdict("supported", "e", "ok", {"improvement": 1.0}),
                Policy("t"),
            )

    def test_m4_one_corrupted_receipt_hash_is_caught(self) -> None:
        loop = Loop(
            _Proposer([Candidate("tweak", {}, "p")]),
            _Evaluator("supported"),
            PolicyAuthorizer(),
            Policy("t", auto_approve_kinds=frozenset({"tweak"})),
        )
        loop.run_once({}, None, apply=lambda c: {})
        receipts = loop.log.to_json()
        receipts[2]["hash"] = receipts[2]["hash"][::-1]
        bad = ReceiptLog.from_json(receipts)
        self.assertEqual(bad.verify(), 2)
        with self.assertRaises(ReceiptChainBroken):
            replay(bad)
        self.assertEqual(loop.log.verify(), -1)

    def test_m5_mistake_memory_removed_repeats_the_mistake(self) -> None:
        cand = Candidate("tweak", {"x": 1}, "p")
        policy = Policy("t", auto_approve_kinds=frozenset({"tweak"}))
        mutated = Loop(
            _Proposer([cand]),
            _Evaluator("refuted"),
            PolicyAuthorizer(),
            policy,
            memory=_NullMemory(),
        )
        mutated.run_once({}, None)
        self.assertEqual(mutated.run_once({}, None).refuted, 1)
        fixed = Loop(
            _Proposer([cand]), _Evaluator("refuted"), PolicyAuthorizer(), policy
        )
        fixed.run_once({}, None)
        self.assertEqual(fixed.run_once({}, None).skipped_known_mistakes, 1)

    def test_m6_store_that_ignores_invalidation_is_caught_by_the_oracle(self) -> None:
        day = generate_day(**SMALL)
        with mock.patch.object(
            CacheSim, "_drop", lambda self, name, reason, collateral=False: None
        ):
            mutated = run_plain(day)
        self.assertGreater(mutated.oracle_mismatches, 0)
        self.assertEqual(run_plain(day).oracle_mismatches, 0)

    def test_m7_window_slice_without_state_is_caught_by_the_oracle(self) -> None:
        day = generate_day(**SMALL)
        start = len(day.stream) // 2
        mutated = rp.Day(day.seed_rows, day.stream[start:], day.seed, 0)
        self.assertGreater(run_plain(mutated).oracle_mismatches, 0)
        self.assertEqual(
            run_plain(day.slice(start, len(day.stream))).oracle_mismatches, 0
        )

    def test_m8_lying_held_out_evaluator_is_caught_by_the_receipt_audit(self) -> None:
        day = generate_day(**SMALL)
        names = sorted(CACHEABLE)
        cand = Candidate(
            "materialize_set",
            {"materialized": names[:3], "memory_cost": 0.5},
            "uct-config-proposer",
        )

        class Liar:
            name = "held-out-config-evaluator"

            def evaluate(self, c: Candidate, h: Any) -> Verdict:
                return Verdict(
                    "supported",
                    self.name,
                    "mutated",
                    {"improvement": 1.0, "db_reads_before": 0, "db_reads_after": 0},
                )

        loop = Loop(
            _Proposer([cand]),
            Liar(),
            PolicyAuthorizer(),
            Policy("t", auto_approve_kinds=frozenset({"materialize_set"})),
        )
        loop.run_once(
            {}, {"day": day, "materialized": frozenset(names)}, run_label="run-1"
        )
        self.assertTrue(audit_config_receipts(loop.log, day, frozenset(names)))
        honest = Loop(
            _Proposer([cand]),
            HeldOutEvaluator(),
            PolicyAuthorizer(),
            Policy("t", auto_approve_kinds=frozenset({"materialize_set"})),
        )
        honest.run_once(
            {}, {"day": day, "materialized": frozenset(names)}, run_label="run-1"
        )
        self.assertEqual(audit_config_receipts(honest.log, day, frozenset(names)), [])

    def test_m9_store_adapter_whose_delete_fails_is_caught(self) -> None:
        store = InMemoryStoreAdapter()
        store.set("k", 1)
        cert = Certificate("s", "evt", "orders", DecisionKind.INVALIDATE, "")
        with mock.patch.object(InMemoryStoreAdapter, "delete", lambda self, key: False):
            with self.assertRaises(StoreApplicationError):
                store.apply_certified_decision("k", Decision.invalidate("x", cert))
        self.assertEqual(
            store.get_certificates(), []
        )  # no receipt for a failed application
        store.apply_certified_decision("k", Decision.invalidate("x", cert))
        self.assertIsNone(store.get("k"))

    def test_m10_vendored_engine_edit_is_caught_by_the_hash(self) -> None:
        with mock.patch("smplcache.tuning.Path.read_bytes", lambda self: b"mutated"):
            self.assertNotEqual(vendored_engine_sha256(), VENDORED_ENGINE_SHA256)
        self.assertEqual(vendored_engine_sha256(), VENDORED_ENGINE_SHA256)

    def test_m11_certifier_itself_refuses_repair_without_before_image(self) -> None:
        shape = QueryShape("customers", "sum", "credit", ("region",), name="s")
        event = WriteEvent(
            "customers",
            set(),
            {"id": 1},
            {"id": 1, "region": "north", "credit": 5},
            "e",
            "UPDATE",
            unavailable_cols={"region", "credit"},
        )
        self.assertEqual(certify_event(shape, event).kind, DecisionKind.INVALIDATE)
        full = WriteEvent(
            "customers",
            set(),
            {"id": 1, "region": "north", "credit": 4},
            {"id": 1, "region": "north", "credit": 5},
            "e",
            "UPDATE",
        )
        self.assertEqual(certify_event(shape, full).kind, DecisionKind.REPAIR)

    def test_m12_lying_partition_evaluator_is_caught_by_the_receipt_audit(
        self,
    ) -> None:
        from smplcache.tuning import audit_partition_receipts
        from smplcache.tuning.spectral import (
            PartitionReplayEvaluator,
            relation_partition,
        )

        day = generate_day(**SMALL)
        current = relation_partition(NAMES)
        bad_part = {n: "single_bucket" for n in NAMES}
        cand = Candidate(
            "repartition",
            {"k": 1, "partition": bad_part},
            "spectral-repartition-proposer",
        )

        class LyingPartitionEvaluator:
            name = "partition-replay-evaluator"

            def evaluate(self, c: Candidate, h: Any) -> Verdict:
                return Verdict(
                    "supported",
                    self.name,
                    "mutated_partition_support",
                    {
                        "improvement": 0.25,
                        "rereads_before": 100,
                        "rereads_after": 75,
                        "collateral_before": 50,
                        "collateral_after": 10,
                    },
                )

        history = {
            "day": day,
            "current_partition": current,
            "materialized": frozenset(NAMES),
        }
        liar_loop = Loop(
            _Proposer([cand]),
            LyingPartitionEvaluator(),
            PolicyAuthorizer(),
            Policy("e1", auto_approve_kinds=frozenset({"repartition"})),
        )
        liar_loop.run_once({}, history, run_label="e1-liar")
        problems = audit_partition_receipts(
            liar_loop.log, day, current, frozenset(NAMES), min_writes=100
        )
        self.assertEqual(len(problems), 1)
        self.assertEqual(problems[0]["claimed_status"], "supported")
        self.assertEqual(problems[0]["recount_status"], "refuted")
        self.assertEqual([r for r in liar_loop.log if r.step == "learned"], [])

        honest_loop = Loop(
            _Proposer([cand]),
            PartitionReplayEvaluator(min_writes=100),
            PolicyAuthorizer(),
            Policy("e1", auto_approve_kinds=frozenset({"repartition"})),
        )
        honest_loop.run_once({}, history, run_label="e1-honest")
        self.assertEqual(
            audit_partition_receipts(
                honest_loop.log, day, current, frozenset(NAMES), min_writes=100
            ),
            [],
        )
        self.assertEqual(len([r for r in honest_loop.log if r.step == "learned"]), 1)

    def test_m13_lying_bandit_evaluator_is_caught_by_the_receipt_audit(self) -> None:
        from smplcache.tuning import audit_bandit_receipts
        from smplcache.tuning.bandit import AdmissionReplayEvaluator

        day = generate_day(**SMALL)
        # Inverted prior: heavily rewards never-hit shapes and penalizes hot shapes
        flat_res = run_capped(
            day, CACHEABLE, 4, ThompsonAdmission(None, 0), "flat", fast=True
        )
        inverted_prior = {
            n: [
                1.0 + s.epochs_without_hit * 50.0,
                1.0 + s.epochs_with_hit * 50.0,
            ]
            for n, s in flat_res.per_shape.items()
        }
        cand = Candidate(
            "admission_prior",
            {"prior": inverted_prior, "cap": 4},
            "admission-prior-proposer",
        )

        class LyingBanditEvaluator:
            name = "admission-replay-evaluator"

            def evaluate(self, c: Candidate, h: Any) -> Verdict:
                return Verdict(
                    "supported",
                    self.name,
                    "mutated_bandit_support",
                    {
                        "reads": day.reads,
                        "db_reads_flat": 500,
                        "db_reads_learned": 100,
                        "improvement": 0.80,
                    },
                )

        history = {"day": day, "materialized": CACHEABLE}
        liar_loop = Loop(
            _Proposer([cand]),
            LyingBanditEvaluator(),
            PolicyAuthorizer(),
            Policy("e3", auto_approve_kinds=frozenset({"admission_prior"})),
        )
        liar_loop.run_once({}, history, run_label="e3-liar")
        problems = audit_bandit_receipts(liar_loop.log, day, CACHEABLE)
        self.assertEqual(len(problems), 1)
        self.assertEqual(problems[0]["claimed_status"], "supported")
        self.assertEqual(problems[0]["recount_status"], "refuted")
        self.assertNotEqual(
            problems[0]["claimed_db_reads"], problems[0]["recount_db_reads"]
        )
        self.assertEqual([r for r in liar_loop.log if r.step == "learned"], [])

        honest_loop = Loop(
            _Proposer([cand]),
            AdmissionReplayEvaluator(),
            PolicyAuthorizer(),
            Policy("e3", auto_approve_kinds=frozenset({"admission_prior"})),
        )
        honest_loop.run_once({}, history, run_label="e3-honest")
        self.assertEqual(audit_bandit_receipts(honest_loop.log, day, CACHEABLE), [])
        self.assertEqual(len([r for r in honest_loop.log if r.step == "learned"]), 1)

        # Also verify that an evaluator reporting honest db_reads and status="supported"
        # on a genuinely beneficial prior, but inflating evidence["improvement"] to bypass
        # PolicyAuthorizer(min_improvement=0.50), is caught by the receipt recount audit.
        good_prior = {
            n: [
                1.0 + s.epochs_with_hit * 2.0,
                1.0 + s.epochs_without_hit * 2.0,
            ]
            for n, s in flat_res.per_shape.items()
        }
        good_cand = Candidate(
            "admission_prior",
            {"prior": good_prior, "cap": 4},
            "admission-prior-proposer",
        )
        honest_verdict = AdmissionReplayEvaluator().evaluate(good_cand, history)

        class InflatedImprovementEvaluator:
            name = "admission-replay-evaluator"

            def evaluate(self, c: Candidate, h: Any) -> Verdict:
                return Verdict(
                    honest_verdict.status,
                    self.name,
                    "inflated_improvement",
                    {**honest_verdict.evidence, "improvement": 0.99},
                )

        inflated_loop = Loop(
            _Proposer([good_cand]),
            InflatedImprovementEvaluator(),
            PolicyAuthorizer(),
            Policy(
                "e3-inflated",
                auto_approve_kinds=frozenset({"admission_prior"}),
                min_improvement=0.50,
            ),
        )
        inflated_loop.run_once({}, history, run_label="e3-inflated")
        inflated_problems = audit_bandit_receipts(inflated_loop.log, day, CACHEABLE)
        self.assertEqual(len(inflated_problems), 1)
        self.assertAlmostEqual(inflated_problems[0]["claimed_improvement"], 0.99)
        self.assertLess(inflated_problems[0]["recount_improvement"], 0.50)

    def test_g1_receipt_body_edited_hash_kept_is_caught(self) -> None:
        loop = Loop(
            _Proposer([Candidate("tweak", {"x": 1}, "p")]),
            _Evaluator("supported"),
            PolicyAuthorizer(),
            Policy("t", auto_approve_kinds=frozenset({"tweak"})),
        )
        loop.run_once({}, None, apply=lambda c: {"ok": True})
        receipts = loop.log.to_json()
        receipts[1]["body"] = {**receipts[1]["body"], "run": "tampered"}
        tampered = ReceiptLog.from_json(receipts)
        self.assertEqual(tampered.verify(), 1)
        with self.assertRaises(ReceiptChainBroken):
            replay(tampered)
        self.assertEqual(loop.log.verify(), -1)

    def test_g2_receipt_deleted_from_middle_is_caught(self) -> None:
        loop = Loop(
            _Proposer([Candidate("tweak", {"x": 1}, "p")]),
            _Evaluator("supported"),
            PolicyAuthorizer(),
            Policy("t", auto_approve_kinds=frozenset({"tweak"})),
        )
        loop.run_once({}, None, apply=lambda c: {"ok": True})
        receipts = loop.log.to_json()
        del receipts[1]
        truncated = ReceiptLog.from_json(receipts)
        self.assertEqual(truncated.verify(), 1)
        with self.assertRaises(ReceiptChainBroken):
            replay(truncated)
        self.assertEqual(loop.log.verify(), -1)

    def test_g3_first_receipt_hash_reversed_is_caught(self) -> None:
        loop = Loop(
            _Proposer([Candidate("tweak", {"x": 1}, "p")]),
            _Evaluator("supported"),
            PolicyAuthorizer(),
            Policy("t", auto_approve_kinds=frozenset({"tweak"})),
        )
        loop.run_once({}, None, apply=lambda c: {"ok": True})
        receipts = loop.log.to_json()
        receipts[0]["hash"] = receipts[0]["hash"][::-1]
        corrupted = ReceiptLog.from_json(receipts)
        self.assertEqual(corrupted.verify(), 0)
        with self.assertRaises(ReceiptChainBroken):
            replay(corrupted)
        self.assertEqual(loop.log.verify(), -1)

    def test_g4_proposer_and_authorizer_sharing_name_raises_role_conflict(
        self,
    ) -> None:
        cand = Candidate("tweak", {"x": 1}, "p")

        class SameNameAuthorizer:
            name = "p"

            def authorize(self, c: Candidate, v: Verdict, p: Policy) -> Any:
                from smplcache.tuning import Authorization

                return Authorization("approved", self.name, "ok", p.policy_id)

        with self.assertRaises(RoleConflict):
            Loop(
                _Proposer([cand]),
                _Evaluator("supported"),
                SameNameAuthorizer(),
                Policy("t"),
            )
        valid_loop = Loop(
            _Proposer([cand]),
            _Evaluator("supported"),
            PolicyAuthorizer(),
            Policy("t"),
        )
        self.assertIsNotNone(valid_loop)

    def test_g5_rubber_stamp_authorizer_approving_refuted_verdict_is_downgraded(
        self,
    ) -> None:
        from smplcache.tuning import Authorization

        cand = Candidate("tweak", {"x": 1}, "p")
        policy = Policy("t", auto_approve_kinds=frozenset({"tweak"}))

        class RubberStampAuthorizer:
            name = "rubber-stamp"

            def authorize(self, c: Candidate, v: Verdict, p: Policy) -> Authorization:
                return Authorization("approved", self.name, "always yes", p.policy_id)

        auth = authorize(
            RubberStampAuthorizer(),
            cand,
            Verdict("refuted", "e", "degrades latency"),
            policy,
        )
        self.assertEqual(auth.status, "denied")
        self.assertIn("refuted", auth.reason)

        honest_auth = authorize(
            PolicyAuthorizer(),
            cand,
            Verdict("refuted", "e", "degrades latency"),
            policy,
        )
        self.assertEqual(honest_auth.status, "denied")

    def test_g6_mistake_memory_removed_vs_restored(self) -> None:
        self.test_m5_mistake_memory_removed_repeats_the_mistake()

    def test_g7_evaluator_that_never_refutes_is_caught_by_recount_and_missing_learned_receipts(
        self,
    ) -> None:
        self.test_m8_lying_held_out_evaluator_is_caught_by_the_receipt_audit()
        self.test_m12_lying_partition_evaluator_is_caught_by_the_receipt_audit()
        self.test_m13_lying_bandit_evaluator_is_caught_by_the_receipt_audit()

    def test_g8_apply_raising_records_apply_failed_receipt(self) -> None:
        cand = Candidate("tweak", {"x": 1}, "p")
        policy = Policy("t", auto_approve_kinds=frozenset({"tweak"}))
        loop = Loop(
            _Proposer([cand]),
            _Evaluator("supported"),
            PolicyAuthorizer(),
            policy,
        )

        def failing_apply(c: Candidate) -> Mapping[str, Any]:
            raise RuntimeError("simulated apply failure")

        summary = loop.run_once({}, None, apply=failing_apply, run_label="fail-run")
        self.assertEqual(summary.applied, 0)
        self.assertEqual(summary.apply_failed, 1)
        failed_receipts = [r for r in loop.log if r.step == "apply_failed"]
        self.assertEqual(len(failed_receipts), 1)
        self.assertIn(
            "RuntimeError: simulated apply failure", failed_receipts[0].body["error"]
        )
        self.assertEqual(loop.log.verify(), -1)

        ok_loop = Loop(
            _Proposer([cand]),
            _Evaluator("supported"),
            PolicyAuthorizer(),
            policy,
        )
        ok_summary = ok_loop.run_once(
            {}, None, apply=lambda c: {"applied": True}, run_label="ok-run"
        )
        self.assertEqual(ok_summary.applied, 1)
        self.assertEqual(ok_summary.apply_failed, 0)
        self.assertEqual(ok_loop.log.verify(), -1)

    def test_no_external_ip_references_in_tuning_or_mutations_doc(self) -> None:
        from pathlib import Path
        import smplcache.tuning as tuning_pkg

        repo_root = Path(tuning_pkg.__file__).resolve().parents[2]
        tuning_dir = repo_root / "smplcache" / "tuning"
        mutations_doc = repo_root / "docs" / "MUTATIONS.md"
        forbidden_tokens = ("owed" + "_ai", "anomalon" + "_workbench")

        for py_file in sorted(tuning_dir.glob("*.py")):
            text = py_file.read_text(encoding="utf-8")
            for token in forbidden_tokens:
                self.assertNotIn(token, text, f"{token} found in {py_file}")

        doc_text = mutations_doc.read_text(encoding="utf-8")
        for token in forbidden_tokens:
            self.assertNotIn(token, doc_text, f"{token} found in {mutations_doc}")

        self.assertEqual(tuning_pkg.engine_sha256(), tuning_pkg.ENGINE_SHA256)
        self.assertTrue(callable(tuning_pkg.audit_partition_receipts))
        self.assertTrue(callable(tuning_pkg.audit_config_receipts))
        self.assertTrue(callable(tuning_pkg.audit_bandit_receipts))
        import smplcache.tuning.replay as replay_mod
        from smplcache.tuning import replay as replay_fn

        self.assertTrue(callable(tuning_pkg.replay))
        self.assertTrue(callable(replay_mod))
        self.assertTrue(callable(replay_fn))
        self.assertEqual(replay_fn(ReceiptLog())["applied"], [])


def test_bandit_and_engine_mutations_g1_through_g8_and_e1_e3_audits() -> None:
    """
    Execute all engine mutations G1-G8, E1/E3 receipt recount audits (M12/M13),
    and the zero-external-IP coupling check.
    """
    suite = TestMutations()
    suite.test_g1_receipt_body_edited_hash_kept_is_caught()
    suite.test_g2_receipt_deleted_from_middle_is_caught()
    suite.test_g3_first_receipt_hash_reversed_is_caught()
    suite.test_g4_proposer_and_authorizer_sharing_name_raises_role_conflict()
    suite.test_g5_rubber_stamp_authorizer_approving_refuted_verdict_is_downgraded()
    suite.test_g6_mistake_memory_removed_vs_restored()
    suite.test_g7_evaluator_that_never_refutes_is_caught_by_recount_and_missing_learned_receipts()
    suite.test_g8_apply_raising_records_apply_failed_receipt()
    suite.test_no_external_ip_references_in_tuning_or_mutations_doc()


def test_extremum_sql_extractor_top_k_substrate_and_tuning_e4() -> None:
    from decimal import Decimal
    from smplcache import (
        ColdRebuildSubstrate,
        HAS_DUCKDB,
        SortedMultisetExtremumCache,
        parse_sql,
    )
    from smplcache.tuning.experiments import run_e4

    # 1. parse_sql extraction of MIN and MAX
    res_max = parse_sql(
        "SELECT region, MAX(amount) FROM orders GROUP BY region",
        name="max_amount_by_region",
        allow_extremum=True,
    )
    assert res_max.is_supported is True
    assert res_max.shape is not None
    assert res_max.shape.agg_fn == "max"
    assert res_max.shape.agg_col == "amount"

    # 2. Top-K SQL window seeding on ColdRebuildSubstrate
    seed_orders = [
        {"id": i, "region": "west", "amount": Decimal(i * 10)} for i in range(1, 7)
    ]
    for backend in ["sqlite"] + (["duckdb"] if HAS_DUCKDB else []):
        sub = ColdRebuildSubstrate(backend=backend, database=":memory:")  # type: ignore[arg-type]
        sub.create_and_seed_table("orders", seed_orders)
        ext = SortedMultisetExtremumCache(shape=res_max.shape, window_size=2)
        sub.rebuild_extremum_cache(ext)
        assert ext.values == {"west": Decimal(60)}
        assert ext._windows["west"] == [Decimal(50), Decimal(60)]
        assert ext._group_counts["west"] == 6
        assert "west" in ext._truncated_groups
        assert ext._truncation_bound["west"] == Decimal(40)
        sub.close()

    # 3. Experiment E4 (min_max_multiset) supported with 0 oracle mismatches
    day = generate_day(**SMALL)
    plain = run_plain(day)
    e4_res = run_e4(day, plain, min_max_window_k=16)
    assert e4_res["receipt_chain_intact"] is True
    admit = [s for s in e4_res["suggestions"] if s["kind"] == "admit_shape"]
    assert len(admit) == 1
    assert admit[0]["verdict"]["status"] == "supported"
    assert admit[0]["verdict"]["evidence"]["oracle_mismatches"] == 0
    assert admit[0]["verdict"]["evidence"]["hits_after"] > 0
    assert admit[0]["verdict"]["evidence"]["repairs_after"] > 0

    # 4. _extremum_shape_for on MIN aggregate_cols, SqlDatabase.query on MIN shape, and ungrouped MIN in CacheSim
    min_inv_shape = QueryShape(
        "inventory",
        None,
        None,
        ("warehouse",),
        name="min_qty_by_warehouse",
        aggregate_cols=("min(quantity)",),
    )
    resolved_min_inv = rp._extremum_shape_for(min_inv_shape)
    assert resolved_min_inv is not None
    assert resolved_min_inv.agg_fn == "min"
    assert resolved_min_inv.agg_col == "quantity"
    assert resolved_min_inv.group_cols == ("warehouse",)

    db = rp.SqlDatabase(day.seed_rows)
    assert db.query(res_max.shape) != {}
    ungrouped_min = parse_sql(
        "SELECT MIN(amount) FROM orders WHERE status = 'paid'",
        name="sum_amount_by_region",
        allow_extremum=True,
    ).shape
    assert ungrouped_min is not None
    ungrouped_sim = CacheSim(
        day,
        CacheConfig(
            materialized=frozenset({"sum_amount_by_region"}),
            min_max_window_k=16,
            label="ungrouped-min",
        ),
        shapes=[
            ungrouped_min if s.name == "sum_amount_by_region" else s
            for s in benchmark_shapes()
        ],
    ).run()
    assert ungrouped_sim.oracle_mismatches == 0
    assert ungrouped_sim.per_shape["sum_amount_by_region"].hits > 0


if __name__ == "__main__":
    unittest.main()
