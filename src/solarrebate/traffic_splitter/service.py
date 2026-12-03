import json
import sqlite3
from typing import Any, Dict, List, Optional, Sequence

from solarrebate.tariff_catalog.contracts import TariffGuideCatalogItem
from solarrebate.plan_recall.contracts import TariffGuideRecallResult
from solarrebate.bucket_health.contracts import TariffGuideSignalBundle
from solarrebate.traffic_splitter.contracts import (
    TariffGuideAssignment,
    TariffGuideExperimentConfig,
    TariffGuideLayerSpec,
    TariffGuideRankingPlan,
    TariffGuideSplitDecision,
)
from solarrebate.traffic_splitter.layer_breaker import (
    slr_hash_bucket_arm,
    slr_pick_domain_layer,
    slr_project_layer_samples,
    slr_select_entries,
)

SLR_LAYER_CONFIG_KEY = "slr_experiment_layers"


class TariffGuideRankerService:
    def __init__(self, slr_conn: Optional[sqlite3.Connection] = None) -> None:
        self._slr_conn = slr_conn

    def is_slr_breaker_tripped(self) -> bool:
        if self._slr_conn is None:
            return False
        slr_row = self._slr_conn.execute(
            "SELECT slr_state_json FROM slr_runtime_state WHERE slr_state_key = ?",
            ("slr_experiment_breaker",),
        ).fetchone()
        return bool(json.loads(slr_row[0]).get("tripped", False)) if slr_row else False

    def trip_slr_breaker(self, slr_rsn: str, slr_at: str) -> Dict[str, Any]:
        if self._slr_conn is None:
            return {"tripped": True, "reason": slr_rsn}
        slr_doc = json.dumps({"tripped": True, "reason": slr_rsn}, ensure_ascii=False)
        with self._slr_conn:
            self._slr_conn.execute(
                "INSERT INTO slr_runtime_state (slr_state_key, slr_state_json, slr_updated_at) VALUES (?, ?, ?) "
                "ON CONFLICT(slr_state_key) DO UPDATE SET slr_state_json=excluded.slr_state_json, slr_updated_at=excluded.slr_updated_at",
                ("slr_experiment_breaker", slr_doc, slr_at),
            )
            self._slr_conn.execute(
                "UPDATE slr_edition_ledger SET slr_generation = slr_generation + 1, slr_updated_at = ? WHERE slr_domain_slot = ?",
                (slr_at, "restriction"),
            )
        return {"tripped": True, "reason": slr_rsn}

    def reset_slr_breaker(self, slr_at: str) -> Dict[str, Any]:
        if self._slr_conn is None:
            return {"tripped": False}
        slr_doc = json.dumps({"tripped": False, "reason": ""}, ensure_ascii=False)
        with self._slr_conn:
            self._slr_conn.execute(
                "INSERT INTO slr_runtime_state (slr_state_key, slr_state_json, slr_updated_at) VALUES (?, ?, ?) "
                "ON CONFLICT(slr_state_key) DO UPDATE SET slr_state_json=excluded.slr_state_json, slr_updated_at=excluded.slr_updated_at",
                ("slr_experiment_breaker", slr_doc, slr_at),
            )
        return {"tripped": False}

    def current_slr_exp_gen(self) -> int:
        if self._slr_conn is None:
            return 1
        slr_row = self._slr_conn.execute(
            "SELECT slr_generation FROM slr_edition_ledger WHERE slr_domain_slot = ?",
            ("experiment",),
        ).fetchone()
        return int(slr_row[0]) if slr_row else 1

    @staticmethod
    def _slr_canon_config_doc(slr_layers: Sequence[TariffGuideLayerSpec], slr_households: Sequence[str]) -> str:
        return json.dumps(
            {
                "layers": sorted((ly.serialize_slr_layer() for ly in slr_layers), key=lambda d: d["layer"]),
                "households": sorted(str(h) for h in slr_households),
            },
            ensure_ascii=False,
            sort_keys=True,
        )

    def load_slr_layer_config(self) -> Optional[TariffGuideExperimentConfig]:
        if self._slr_conn is None:
            return None
        slr_row = self._slr_conn.execute(
            "SELECT slr_state_json FROM slr_runtime_state WHERE slr_state_key = ?",
            (SLR_LAYER_CONFIG_KEY,),
        ).fetchone()
        if slr_row is None:
            return None
        slr_doc = json.loads(slr_row[0])
        return TariffGuideExperimentConfig(
            slr_version=int(slr_doc.get("version", 1)),
            slr_updated_at=str(slr_doc.get("updated_at", "")),
            slr_layers=tuple(
                TariffGuideLayerSpec(
                    slr_layer=str(ly["layer"]),
                    slr_domain=str(ly["domain"]),
                    slr_treatment_pct=int(ly.get("treatment_pct", 50)),
                    slr_traffic_pct=int(ly.get("traffic_pct", 50)),
                    slr_min_first_batch=int(ly.get("min_first_batch", 0)),
                    slr_status=str(ly.get("status", "active")),
                    slr_salt=str(ly.get("salt", "slr-exp-v1")),
                )
                for ly in slr_doc.get("layers", [])
            ),
            slr_households=tuple(str(h) for h in slr_doc.get("households", [])),
        )

    def save_slr_layer_config(
        self,
        slr_layers: Sequence[TariffGuideLayerSpec],
        slr_households: Sequence[str],
        slr_at: str,
        slr_bump: bool = True,
    ) -> Dict[str, Any]:
        """持久化实验层/冲突域规则；内容变化时推进 experiment 世代使旧回执作废。"""
        slr_new_doc = self._slr_canon_config_doc(slr_layers, slr_households)
        slr_old = self.load_slr_layer_config()
        slr_old_doc = (
            self._slr_canon_config_doc(slr_old.slr_layers, slr_old.slr_households) if slr_old is not None else ""
        )
        if slr_old is not None and slr_old_doc == slr_new_doc:
            return {
                "changed": False,
                "config_version": slr_old.slr_version,
                "experiment_generation": self.current_slr_exp_gen(),
                "layer_count": len(slr_old.slr_layers),
                "household_count": len(slr_old.slr_households),
            }
        slr_gen = self.current_slr_exp_gen()
        slr_version = slr_gen + 1 if slr_bump else slr_gen
        slr_payload = json.dumps(
            {
                "version": slr_version,
                "updated_at": slr_at,
                "layers": [ly.serialize_slr_layer() for ly in slr_layers],
                "households": sorted(str(h) for h in slr_households),
            },
            ensure_ascii=False,
        )
        if self._slr_conn is not None:
            with self._slr_conn:
                self._slr_conn.execute(
                    "INSERT INTO slr_runtime_state (slr_state_key, slr_state_json, slr_updated_at) VALUES (?, ?, ?) "
                    "ON CONFLICT(slr_state_key) DO UPDATE SET slr_state_json=excluded.slr_state_json, slr_updated_at=excluded.slr_updated_at",
                    (SLR_LAYER_CONFIG_KEY, slr_payload, slr_at),
                )
                if slr_bump:
                    self._slr_conn.execute(
                        "UPDATE slr_edition_ledger SET slr_generation = slr_generation + 1, slr_updated_at = ? WHERE slr_domain_slot = ?",
                        (slr_at, "experiment"),
                    )
        return {
            "changed": True,
            "config_version": slr_version,
            "experiment_generation": self.current_slr_exp_gen(),
            "layer_count": len(slr_layers),
            "household_count": len(slr_households),
        }

    def configure_slr_layers(self, slr_payload: Dict[str, Any], slr_at: str) -> Dict[str, Any]:
        """校验并发布新的实验层/冲突域规则集；已入组户号记录保持不变。"""
        slr_raw_layers = slr_payload.get("layers")
        if not isinstance(slr_raw_layers, list) or not slr_raw_layers:
            raise ValueError("SLR_EXPERIMENT_LAYERS_REQUIRED")
        slr_specs: List[TariffGuideLayerSpec] = []
        slr_seen = set()
        for slr_raw in slr_raw_layers:
            if not isinstance(slr_raw, dict):
                raise ValueError("SLR_LAYER_SPEC_INVALID")
            slr_name = str(slr_raw.get("layer", "")).strip()
            slr_domain = str(slr_raw.get("domain", "")).strip()
            if not slr_name or not slr_domain:
                raise ValueError("SLR_LAYER_SPEC_INVALID")
            if slr_name in slr_seen:
                raise ValueError(f"SLR_DUPLICATE_LAYER: {slr_name}")
            slr_seen.add(slr_name)
            slr_tp = int(slr_raw.get("treatment_pct", 50))
            slr_xp = int(slr_raw.get("traffic_pct", 50))
            slr_mb = int(slr_raw.get("min_first_batch", 0))
            if not (0 <= slr_tp <= 100) or not (0 <= slr_xp <= 100) or slr_mb < 0:
                raise ValueError("SLR_LAYER_PCT_INVALID")
            slr_specs.append(
                TariffGuideLayerSpec(
                    slr_layer=slr_name,
                    slr_domain=slr_domain,
                    slr_treatment_pct=slr_tp,
                    slr_traffic_pct=slr_xp,
                    slr_min_first_batch=slr_mb,
                    slr_status=str(slr_raw.get("status", "active")).strip() or "active",
                    slr_salt=str(slr_raw.get("salt", "slr-exp-v1")).strip() or "slr-exp-v1",
                )
            )
        slr_domains: Dict[str, int] = {}
        for slr_spec in slr_specs:
            if slr_spec.slr_status == "active":
                slr_domains[slr_spec.slr_domain] = slr_domains.get(slr_spec.slr_domain, 0) + slr_spec.slr_traffic_pct
        if any(v <= 0 for v in slr_domains.values()):
            raise ValueError("SLR_DOMAIN_TRAFFIC_EMPTY")
        slr_old = self.load_slr_layer_config()
        slr_households = slr_payload.get("households")
        if slr_households is None:
            slr_hhold_list = list(slr_old.slr_households) if slr_old is not None else []
        elif isinstance(slr_households, list):
            slr_hhold_list = [str(h).strip() for h in slr_households if str(h).strip()]
        else:
            raise ValueError("SLR_HOUSEHOLDS_MUST_BE_LIST")
        return self.save_slr_layer_config(slr_specs, slr_hhold_list, slr_at, slr_bump=True)

    def list_slr_assignments(self) -> List[TariffGuideAssignment]:
        if self._slr_conn is None:
            return []
        slr_rows = self._slr_conn.execute(
            "SELECT slr_subject_id, slr_domain, slr_layer, slr_arm, slr_config_version, slr_source, slr_assigned_at "
            "FROM slr_household_assignments ORDER BY slr_subject_id ASC, slr_domain ASC"
        ).fetchall()
        return [
            TariffGuideAssignment(
                slr_subject_id=r[0],
                slr_domain=r[1],
                slr_layer=r[2],
                slr_arm=r[3],
                slr_config_version=int(r[4]),
                slr_source=r[5],
                slr_assigned_at=r[6],
            )
            for r in slr_rows
        ]

    def _load_slr_assignment(self, slr_subject: str, slr_domain: str) -> Optional[TariffGuideAssignment]:
        if self._slr_conn is None:
            return None
        slr_row = self._slr_conn.execute(
            "SELECT slr_subject_id, slr_domain, slr_layer, slr_arm, slr_config_version, slr_source, slr_assigned_at "
            "FROM slr_household_assignments WHERE slr_subject_id = ? AND slr_domain = ?",
            (slr_subject, slr_domain),
        ).fetchone()
        if slr_row is None:
            return None
        return TariffGuideAssignment(
            slr_subject_id=slr_row[0],
            slr_domain=slr_row[1],
            slr_layer=slr_row[2],
            slr_arm=slr_row[3],
            slr_config_version=int(slr_row[4]),
            slr_source=slr_row[5],
            slr_assigned_at=slr_row[6],
        )

    def _save_slr_assignment(self, slr_assignment: TariffGuideAssignment) -> None:
        if self._slr_conn is None:
            return
        with self._slr_conn:
            self._slr_conn.execute(
                "INSERT OR IGNORE INTO slr_household_assignments "
                "(slr_subject_id, slr_domain, slr_layer, slr_arm, slr_config_version, slr_source, slr_assigned_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    slr_assignment.slr_subject_id,
                    slr_assignment.slr_domain,
                    slr_assignment.slr_layer,
                    slr_assignment.slr_arm,
                    slr_assignment.slr_config_version,
                    slr_assignment.slr_source,
                    slr_assignment.slr_assigned_at,
                ),
            )

    def resolve_slr_assignment(self, slr_subject: str, slr_req_layer: str, slr_at: str) -> TariffGuideSplitDecision:
        """裁决户号分流：粘性保留已入组，冲突域内仅入一层，未配置层走无状态哈希。"""
        slr_cfg = self.load_slr_layer_config()
        slr_cfg_ver = slr_cfg.slr_version if slr_cfg is not None else 0
        slr_spec: Optional[TariffGuideLayerSpec] = None
        if slr_cfg is not None:
            for slr_ly in slr_cfg.slr_layers:
                if slr_ly.slr_layer == slr_req_layer and slr_ly.slr_status == "active":
                    slr_spec = slr_ly
                    break
        if slr_spec is None:
            return TariffGuideSplitDecision(
                slr_subject=slr_subject or "anon",
                slr_requested_layer=slr_req_layer,
                slr_layer=slr_req_layer,
                slr_arm=slr_hash_bucket_arm(slr_subject or "anon", slr_req_layer),
                slr_source="legacy_hash",
                slr_reason="SLR_LAYER_UNCONFIGURED",
                slr_config_version=slr_cfg_ver,
                slr_known_layer=False,
            )
        slr_domain = slr_spec.slr_domain
        if not slr_subject:
            return TariffGuideSplitDecision(
                slr_subject="anon",
                slr_requested_layer=slr_req_layer,
                slr_layer=slr_req_layer,
                slr_domain=slr_domain,
                slr_arm=slr_hash_bucket_arm("anon", slr_req_layer, slr_spec.slr_salt, slr_spec.slr_treatment_pct),
                slr_source="legacy_hash",
                slr_reason="SLR_SUBJECT_ANONYMOUS",
                slr_config_version=slr_cfg_ver,
                slr_known_layer=True,
            )
        slr_stored = self._load_slr_assignment(slr_subject, slr_domain)
        if slr_stored is not None:
            if slr_stored.slr_layer == slr_req_layer:
                return TariffGuideSplitDecision(
                    slr_subject=slr_subject,
                    slr_requested_layer=slr_req_layer,
                    slr_layer=slr_stored.slr_layer,
                    slr_domain=slr_domain,
                    slr_arm=slr_stored.slr_arm,
                    slr_enrolled=True,
                    slr_sticky=True,
                    slr_source=slr_stored.slr_source,
                    slr_reason="SLR_ENROLLED_STICKY",
                    slr_config_version=slr_cfg_ver,
                    slr_known_layer=True,
                )
            return TariffGuideSplitDecision(
                slr_subject=slr_subject,
                slr_requested_layer=slr_req_layer,
                slr_domain=slr_domain,
                slr_arm="control",
                slr_excluded=True,
                slr_excluded_by=slr_stored.slr_layer,
                slr_source=slr_stored.slr_source,
                slr_reason="SLR_LAYER_CONFLICT_EXCLUDED",
                slr_config_version=slr_cfg_ver,
                slr_known_layer=True,
            )
        slr_dom_layers = [
            ly for ly in (slr_cfg.slr_layers if slr_cfg is not None else ())
            if ly.slr_domain == slr_domain and ly.slr_status == "active"
        ]
        slr_pick = slr_pick_domain_layer(slr_subject, slr_domain, slr_dom_layers)
        slr_pick_spec = next((ly for ly in slr_dom_layers if ly.slr_layer == slr_pick), slr_spec)
        slr_arm = slr_hash_bucket_arm(slr_subject, slr_pick, slr_pick_spec.slr_salt, slr_pick_spec.slr_treatment_pct)
        self._save_slr_assignment(
            TariffGuideAssignment(
                slr_subject_id=slr_subject,
                slr_domain=slr_domain,
                slr_layer=slr_pick,
                slr_arm=slr_arm,
                slr_config_version=slr_cfg_ver,
                slr_source="domain_hash",
                slr_assigned_at=slr_at,
            )
        )
        if slr_pick != slr_req_layer:
            return TariffGuideSplitDecision(
                slr_subject=slr_subject,
                slr_requested_layer=slr_req_layer,
                slr_domain=slr_domain,
                slr_arm="control",
                slr_excluded=True,
                slr_excluded_by=slr_pick,
                slr_source="domain_hash",
                slr_reason="SLR_LAYER_CONFLICT_EXCLUDED",
                slr_config_version=slr_cfg_ver,
                slr_known_layer=True,
            )
        return TariffGuideSplitDecision(
            slr_subject=slr_subject,
            slr_requested_layer=slr_req_layer,
            slr_layer=slr_pick,
            slr_domain=slr_domain,
            slr_arm=slr_arm,
            slr_enrolled=True,
            slr_source="domain_hash",
            slr_reason="SLR_ENROLLED_NEW",
            slr_config_version=slr_cfg_ver,
            slr_known_layer=True,
        )

    def project_slr_samples(self) -> List[Any]:
        slr_cfg = self.load_slr_layer_config()
        if slr_cfg is None:
            return []
        return slr_project_layer_samples(slr_cfg, self.list_slr_assignments())

    def rank_slr_candidates(
        self,
        slr_rec: TariffGuideRecallResult,
        tariff_plans: Sequence[TariffGuideCatalogItem],
        slr_bundle: TariffGuideSignalBundle,
        slr_limit: int = 5,
        slr_subj: str = "",
        slr_layer: str = "",
        slr_at: str = "2026-12-02T10:00:00Z",
    ) -> TariffGuideRankingPlan:
        if not slr_rec.slr_hits:
            slr_ref = "SLR_REFUSED_NO_AUTHORIZED_EVIDENCE" if "experiment" == "dialog_rag" else ""
            return TariffGuideRankingPlan(slr_outcome_code=slr_rec.slr_status, slr_entries=(), slr_answer=slr_ref)
        slr_imap = {it.plan_id: it for it in tariff_plans}
        slr_ptrip = self.is_slr_breaker_tripped()
        slr_trip = slr_ptrip or slr_bundle.slr_guardrail.slr_breached
        slr_rmsg = slr_bundle.slr_guardrail.slr_breach_msg or ("SLR_PERSISTED_BREAKER" if slr_ptrip else "")
        if slr_bundle.slr_guardrail.slr_breached and not slr_ptrip and self._slr_conn is not None:
            self.trip_slr_breaker(slr_rmsg, slr_at=slr_at)
        slr_req_layer = slr_layer or "slr_primary"
        slr_decision = self.resolve_slr_assignment(slr_subj, slr_req_layer, slr_at)
        slr_ents, slr_arm = slr_select_entries(
            slr_rec.slr_hits,
            slr_imap,
            slr_bundle.slr_signals,
            slr_limit=slr_limit,
            slr_subj=slr_subj or "anon",
            slr_layer=slr_req_layer,
            slr_tripped=slr_trip,
            slr_raw_arm=slr_decision.slr_arm,
            slr_excluded=slr_decision.slr_excluded,
        )
        return TariffGuideRankingPlan(
            slr_outcome_code="SLR_BREAKER_FALLBACK" if slr_trip else slr_rec.slr_status,
            slr_entries=tuple(slr_ents),
            slr_exp_arm=slr_arm,
            slr_tripped=slr_trip,
            slr_trip_msg=slr_rmsg,
            slr_split=slr_decision,
            slr_samples=tuple(self.project_slr_samples()),
        )
