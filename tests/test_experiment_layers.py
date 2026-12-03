"""户号级多实验层分流测试：粘性入组、冲突互斥、首批样本缺口、导入等价与回执作废。"""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, Tuple

from solarrebate.db_store import SolarGridLedger
from solarrebate.http_app import create_slr_http_server
from solarrebate.seed_loader import load_slr_baseline_seed
from solarrebate.tariff_catalog.service import TariffGuideCatalogService
from solarrebate.traffic_splitter.layer_breaker import slr_pick_domain_layer, slr_plan_arm_binding
from solarrebate.traffic_splitter.service import TariffGuideRankerService
from solarrebate.experiment_audit.service import TariffGuideAuditService, TariffGuideStaleReceiptError
from solarrebate.pipeline import RebateRouterPipeline

AT = "2026-12-02T10:00:00Z"


class TestHouseholdLayerSplit(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = SolarGridLedger(Path(self._tmp.name) / "solarrebate.sqlite3")
        load_slr_baseline_seed(self.store.connection)
        self.svc = TariffGuideRankerService(self.store.connection)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_sticky_pre_enrollment_preserved(self) -> None:
        """保留已入组农户：预入组户号重复分流仍返回原层原臂且结果确定。"""
        d1 = self.svc.resolve_slr_assignment("meter-7041", "price_display", AT)
        self.assertTrue(d1.slr_enrolled)
        self.assertTrue(d1.slr_sticky)
        self.assertEqual(d1.slr_arm, "treatment")
        self.assertEqual(d1.slr_source, "pre_enrolled")
        self.assertEqual(d1.slr_reason, "SLR_ENROLLED_STICKY")
        d2 = self.svc.resolve_slr_assignment("meter-7041", "price_display", AT)
        self.assertEqual((d1.slr_layer, d1.slr_arm), (d2.slr_layer, d2.slr_arm))

    def test_conflict_layer_excludes_household(self) -> None:
        """同一户号在冲突域内只能进一层：已入 price_display 的户号被 subsidy_check 排除。"""
        decision = self.svc.resolve_slr_assignment("meter-7041", "subsidy_check", AT)
        self.assertFalse(decision.slr_enrolled)
        self.assertTrue(decision.slr_excluded)
        self.assertEqual(decision.slr_excluded_by, "price_display")
        self.assertEqual(decision.slr_arm, "control")
        self.assertEqual(decision.slr_reason, "SLR_LAYER_CONFLICT_EXCLUDED")
        stored = self.svc._load_slr_assignment("meter-7041", "settle_entry")
        self.assertIsNotNone(stored)
        self.assertEqual(stored.slr_layer, "price_display")

    def test_new_household_deterministic_domain_pick(self) -> None:
        """新户号按冲突域哈希确定性入层，重复请求命中粘性记录且互不冲突层照常分桶。"""
        cfg = self.svc.load_slr_layer_config()
        self.assertIsNotNone(cfg)
        dom_layers = [ly for ly in cfg.slr_layers if ly.slr_domain == "settle_entry"]
        pick = slr_pick_domain_layer("meter-7047", "settle_entry", dom_layers)
        d1 = self.svc.resolve_slr_assignment("meter-7047", "subsidy_check", AT)
        if pick == "subsidy_check":
            self.assertTrue(d1.slr_enrolled)
            self.assertEqual(d1.slr_reason, "SLR_ENROLLED_NEW")
        else:
            self.assertTrue(d1.slr_excluded)
            self.assertEqual(d1.slr_excluded_by, pick)
        stored = self.svc._load_slr_assignment("meter-7047", "settle_entry")
        self.assertIsNotNone(stored)
        self.assertEqual(stored.slr_layer, pick)
        d2 = self.svc.resolve_slr_assignment("meter-7047", stored.slr_layer, AT)
        self.assertTrue(d2.slr_sticky)
        self.assertEqual(d2.slr_arm, stored.slr_arm)

    def test_non_conflicting_layer_buckets_independently(self) -> None:
        """互不冲突的层照常分桶：同一户号可在不同冲突域各自入组。"""
        d_settle = self.svc.resolve_slr_assignment("meter-7041", "price_display", AT)
        d_copy = self.svc.resolve_slr_assignment("meter-7041", "bill_wordage", AT)
        self.assertTrue(d_settle.slr_enrolled)
        self.assertTrue(d_copy.slr_enrolled)
        self.assertNotEqual(d_settle.slr_domain, d_copy.slr_domain)
        domains = {
            (a.slr_subject_id, a.slr_domain)
            for a in self.svc.list_slr_assignments()
            if a.slr_subject_id == "meter-7041"
        }
        self.assertIn(("meter-7041", "settle_entry"), domains)
        self.assertIn(("meter-7041", "copy_domain"), domains)

    def test_first_batch_shortfall_projected(self) -> None:
        """新实验只靠剩余户号凑不齐首批样本：缺口确定性投影并显式上报。"""
        projections = {p.slr_layer: p for p in self.svc.project_slr_samples()}
        self.assertIn("subsidy_check", projections)
        sub = projections["subsidy_check"]
        self.assertEqual(sub.slr_enrolled, 0)
        self.assertEqual(sub.slr_blocked, 3)
        self.assertEqual(sub.slr_remaining_pool, 5)
        self.assertGreater(sub.slr_shortfall, 0)
        self.assertEqual(sub.slr_projected + sub.slr_shortfall, sub.slr_min_first_batch)
        price = projections["price_display"]
        self.assertEqual(price.slr_enrolled, 3)
        self.assertEqual(price.slr_shortfall, 0)
        data = sub.serialize_slr_projection()
        self.assertEqual(data["sample_status"], "SLR_SAMPLE_SHORTFALL")
        self.assertEqual(price.serialize_slr_projection()["sample_status"], "SLR_SAMPLE_MET")

    def test_unknown_layer_falls_back_to_stateless_hash(self) -> None:
        """未配置实验层保持无状态哈希分桶且不落库。"""
        before = len(self.svc.list_slr_assignments())
        decision = self.svc.resolve_slr_assignment("meter-7099", "layer_primary", AT)
        self.assertFalse(decision.slr_known_layer)
        self.assertEqual(decision.slr_reason, "SLR_LAYER_UNCONFIGURED")
        self.assertEqual(len(self.svc.list_slr_assignments()), before)


class TestSeedPublishBindingParity(unittest.TestCase):
    """同一方案从种子导入或经目录发布，固定输入下的实验层和分桶臂一致。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _rows(self) -> list:
        return [
            {
                "item_id": "SLR-9001",
                "title": "户用分布式光伏余电上网结算 电价展示对照页",
                "zone": "鲁南农网",
                "code": "PV-PARITY-CTRL",
                "tags": ["户用分布式光伏余电上网结算", "对照组"],
                "base_metric": 0.009,
                "base_score": 0.88,
                "exposure_pos": 1,
                "is_new": False,
                "arm": "control",
                "layer": "price_display",
                "window_start": "2026-01-01T00:00:00Z",
                "window_end": "2027-06-01T00:00:00Z",
            },
            {
                "item_id": "SLR-9002",
                "title": "户用分布式光伏余电上网结算 补贴核对实验页",
                "zone": "鲁南农网",
                "code": "PV-PARITY-TRT",
                "tags": ["户用分布式光伏余电上网结算", "实验组"],
                "base_metric": 0.01,
                "base_score": 0.9,
                "exposure_pos": 2,
                "is_new": True,
                "window_start": "2026-01-01T00:00:00Z",
                "window_end": "2027-06-01T00:00:00Z",
            },
        ]

    def _seed_path_db(self) -> SolarGridLedger:
        store = SolarGridLedger(Path(self._tmp.name) / "seed_path.sqlite3")
        payload = {
            "seeded_at": "2026-12-01T00:00:00Z",
            "lexicon": [],
            "items": self._rows(),
            "restrictions": [],
            "telemetry": [],
        }
        seed_file = Path(self._tmp.name) / "mini_seed.json"
        seed_file.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        load_slr_baseline_seed(store.connection, seed_path=seed_file, force=True)
        return store

    def _publish_path_db(self) -> SolarGridLedger:
        store = SolarGridLedger(Path(self._tmp.name) / "publish_path.sqlite3")
        cat = TariffGuideCatalogService(store.connection)
        cat.stage_slr_batch("parity-b1", self._rows(), "2026-12-02T11:00:00Z")
        cat.publish_slr_batch("parity-b1", 1, "2026-12-02T11:01:00Z")
        return store

    def test_seed_and_publish_binding_parity(self) -> None:
        seed_store = self._seed_path_db()
        pub_store = self._publish_path_db()
        try:
            seed_items = {it.plan_id: it for it in TariffGuideCatalogService(seed_store.connection).list_slr_items()}
            pub_items = {it.plan_id: it for it in TariffGuideCatalogService(pub_store.connection).list_slr_items()}
            self.assertEqual(set(seed_items), set(pub_items))
            for plan_id in seed_items:
                self.assertEqual(seed_items[plan_id].slr_meta, pub_items[plan_id].slr_meta)
                seed_binding = slr_plan_arm_binding(plan_id, seed_items[plan_id].slr_meta)
                pub_binding = slr_plan_arm_binding(plan_id, pub_items[plan_id].slr_meta)
                self.assertEqual(seed_binding, pub_binding)
            self.assertEqual(seed_items["SLR-9001"].slr_meta.get("arm"), "control")
            self.assertEqual(seed_items["SLR-9001"].slr_meta.get("layer"), "price_display")
            derived = slr_plan_arm_binding("SLR-9002", seed_items["SLR-9002"].slr_meta)
            self.assertIn(derived, ("control", "treatment"))
            self.assertEqual(derived, slr_plan_arm_binding("SLR-9002", {}))
        finally:
            seed_store.close()
            pub_store.close()


class TestConflictRuleChangeReceipts(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = SolarGridLedger(Path(self._tmp.name) / "solarrebate.sqlite3")
        load_slr_baseline_seed(self.store.connection)
        self.pipe = RebateRouterPipeline(self.store)
        self.audit = TariffGuideAuditService(self.store.connection)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def _query_receipt(self) -> str:
        out = self.pipe.execute_slr_query(
            query_text="屋顶卖电核对 余电",
            at=AT,
            zone="鲁南农网",
            subject_id="meter-7041",
            layer="price_display",
        )
        return out["receipt"]["receipt_id"]

    def test_conflict_rule_change_invalidates_old_receipts(self) -> None:
        """冲突规则变化后，受影响的旧引导回执作废且反馈被拦截。"""
        rid = self._query_receipt()
        chk0 = self.audit.verify_slr_receipt(rid)
        self.assertTrue(chk0.slr_valid)
        ed0 = self.audit.read_slr_editions()

        res = self.pipe.configure_slr_experiment(
            {
                "layers": [
                    {"layer": "price_display", "domain": "settle_entry", "treatment_pct": 50, "traffic_pct": 60, "min_first_batch": 3},
                    {"layer": "subsidy_check", "domain": "settle_entry", "treatment_pct": 50, "traffic_pct": 40, "min_first_batch": 6},
                    {"layer": "bill_wordage", "domain": "copy_domain", "treatment_pct": 50, "traffic_pct": 100, "min_first_batch": 0},
                ]
            },
            "2026-12-02T12:00:00Z",
        )
        self.assertTrue(res["changed"])
        ed1 = self.audit.read_slr_editions()
        self.assertEqual(ed1.slr_exp_g, ed0.slr_exp_g + 1)

        chk1 = self.audit.verify_slr_receipt(rid)
        self.assertFalse(chk1.slr_valid)
        self.assertEqual(chk1.slr_block_reason, "SLR_STALE_EDITION_MISMATCH")
        self.assertIn("experiment", chk1.slr_mismatched)
        with self.assertRaises(TariffGuideStaleReceiptError):
            self.audit.submit_slr_feedback(rid, "late-note", "2026-12-02T12:05:00Z")

    def test_idempotent_config_keeps_receipts_valid(self) -> None:
        """固定输入重复发布同一冲突规则不推进世代，旧回执依然有效。"""
        rid = self._query_receipt()
        payload = {
            "layers": [
                {"layer": "price_display", "domain": "settle_entry", "treatment_pct": 50, "traffic_pct": 50, "min_first_batch": 3, "salt": "slr-exp-v1", "status": "active"},
                {"layer": "subsidy_check", "domain": "settle_entry", "treatment_pct": 50, "traffic_pct": 50, "min_first_batch": 6, "salt": "slr-exp-v1", "status": "active"},
                {"layer": "bill_wordage", "domain": "copy_domain", "treatment_pct": 50, "traffic_pct": 100, "min_first_batch": 0, "salt": "slr-exp-v1", "status": "active"},
            ],
            "households": [f"meter-704{i}" for i in range(1, 9)],
        }
        res = self.pipe.configure_slr_experiment(payload, "2026-12-02T12:00:00Z")
        self.assertFalse(res["changed"])
        chk = self.audit.verify_slr_receipt(rid)
        self.assertTrue(chk.slr_valid)

    def test_invalid_layer_config_rejected(self) -> None:
        with self.assertRaises(ValueError):
            self.pipe.configure_slr_experiment({"layers": []}, "2026-12-02T12:00:00Z")
        with self.assertRaises(ValueError):
            self.pipe.configure_slr_experiment(
                {"layers": [{"layer": "x", "domain": "d", "treatment_pct": 140}]},
                "2026-12-02T12:00:00Z",
            )


class TestPipelineGuidanceSorting(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = SolarGridLedger(Path(self._tmp.name) / "solarrebate.sqlite3")
        load_slr_baseline_seed(self.store.connection)
        self.pipe = RebateRouterPipeline(self.store)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_sorted_guides_with_experiment_block(self) -> None:
        """结算路由返回按分数降序的引导方案并附带户号分流裁决。"""
        out = self.pipe.execute_slr_query(
            query_text="屋顶卖电核对 余电",
            at=AT,
            zone="鲁南农网",
            subject_id="meter-7041",
            layer="price_display",
        )
        guides = out["settlement_guides"]
        self.assertGreaterEqual(len(guides), 1)
        scores = [g["final_score"] for g in guides]
        self.assertEqual(scores, sorted(scores, reverse=True))
        exp = out["experiment"]
        self.assertIsNotNone(exp)
        self.assertEqual(exp["layer"], "price_display")
        self.assertTrue(exp["enrolled"])
        self.assertTrue(exp["sticky"])
        self.assertEqual(exp["arm"], "treatment")
        self.assertIn("sample_projection", exp)
        sub = next(p for p in exp["sample_projection"] if p["layer"] == "subsidy_check")
        self.assertGreater(sub["shortfall"], 0)
        self.assertEqual(out["receipt"]["editions"]["experiment"], 1)

    def test_excluded_household_gets_control_guides(self) -> None:
        """被冲突层排除的户号回退对照组引导，决策理由可观测。"""
        out = self.pipe.execute_slr_query(
            query_text="屋顶卖电核对 余电",
            at=AT,
            zone="鲁南农网",
            subject_id="meter-7041",
            layer="subsidy_check",
        )
        self.assertEqual(out["experiment_arm"], "control")
        exp = out["experiment"]
        self.assertTrue(exp["excluded"])
        self.assertEqual(exp["excluded_by"], "price_display")
        self.assertFalse(exp["enrolled"])
        self.assertGreaterEqual(len(out["settlement_guides"]), 1)
        for guide in out["settlement_guides"]:
            self.assertEqual(guide["decision_reason"], "SLR_LAYER_CONFLICT_CONTROL")


class TestExperimentHttpEndpoints(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = SolarGridLedger(Path(self._tmp.name) / "solarrebate_http.sqlite3")
        load_slr_baseline_seed(self.store.connection)
        self.pipe = RebateRouterPipeline(self.store)
        self.server = create_slr_http_server("127.0.0.1", 0, self.pipe)
        self.port = int(self.server.server_address[1])
        self._thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        self._thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self._thread.join(timeout=2.0)
        self.store.close()
        self._tmp.cleanup()

    def _http(self, method: str, path: str, body: Dict[str, Any] | None = None) -> Tuple[int, Dict[str, Any]]:
        url = f"http://127.0.0.1:{self.port}{path}"
        data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=5.0) as resp:
                return int(resp.status), json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            return int(err.code), json.loads(err.read().decode("utf-8"))

    def test_http_split_experiment_flow(self) -> None:
        """HTTP 链路：分流查询、实验状态查询与冲突规则变更后的回执作废。"""
        st, qr = self._http(
            "POST",
            "/api/v1/rebates",
            {"text": "屋顶卖电核对 余电", "at": AT, "zone": "鲁南农网", "subject_id": "meter-7041", "layer": "subsidy_check"},
        )
        self.assertEqual(st, 200)
        self.assertTrue(qr["experiment"]["excluded"])
        self.assertEqual(qr["experiment"]["excluded_by"], "price_display")
        rid = qr["receipt"]["receipt_id"]

        st, exp = self._http("GET", "/api/v1/experiment")
        self.assertEqual(st, 200)
        self.assertTrue(exp["configured"])
        self.assertEqual(exp["experiment_generation"], 1)
        self.assertEqual(len(exp["assignments"]), 3)
        sub = next(p for p in exp["sample_projection"] if p["layer"] == "subsidy_check")
        self.assertGreater(sub["shortfall"], 0)

        st, cfg = self._http(
            "POST",
            "/api/v1/experiment/layers",
            {
                "layers": [
                    {"layer": "price_display", "domain": "settle_entry", "traffic_pct": 50, "min_first_batch": 3},
                    {"layer": "subsidy_check", "domain": "settle_entry", "traffic_pct": 50, "min_first_batch": 4},
                    {"layer": "bill_wordage", "domain": "copy_domain", "traffic_pct": 100},
                ],
                "at": "2026-12-02T12:00:00Z",
            },
        )
        self.assertEqual(st, 200)
        self.assertTrue(cfg["changed"])
        self.assertEqual(cfg["experiment_generation"], 2)

        st, chk = self._http("GET", f"/api/v1/receipts/{rid}")
        self.assertEqual(st, 409)
        self.assertIn("experiment", chk["mismatched_slots"])

        st_bad, _ = self._http("POST", "/api/v1/experiment/layers", {"layers": "not-a-list"})
        self.assertEqual(st_bad, 400)


if __name__ == "__main__":
    unittest.main()
