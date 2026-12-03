from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Tuple


@dataclass(frozen=True)
class TariffGuideLayerSpec:
    """单个实验层规则：归属冲突域、分桶比例与首批样本要求。"""

    slr_layer: str
    slr_domain: str
    slr_treatment_pct: int = 50
    slr_traffic_pct: int = 50
    slr_min_first_batch: int = 0
    slr_status: str = "active"
    slr_salt: str = "slr-exp-v1"

    def serialize_slr_layer(self) -> Dict[str, Any]:
        return {
            "layer": self.slr_layer,
            "domain": self.slr_domain,
            "treatment_pct": self.slr_treatment_pct,
            "traffic_pct": self.slr_traffic_pct,
            "min_first_batch": self.slr_min_first_batch,
            "status": self.slr_status,
            "salt": self.slr_salt,
        }


@dataclass(frozen=True)
class TariffGuideExperimentConfig:
    """实验层与冲突域规则集快照，版本号与 experiment 世代对齐。"""

    slr_version: int
    slr_updated_at: str
    slr_layers: Tuple[TariffGuideLayerSpec, ...] = field(default_factory=tuple)
    slr_households: Tuple[str, ...] = field(default_factory=tuple)

    def serialize_slr_config(self) -> Dict[str, Any]:
        return {
            "config_version": self.slr_version,
            "updated_at": self.slr_updated_at,
            "layers": [ly.serialize_slr_layer() for ly in self.slr_layers],
            "households": list(self.slr_households),
        }


@dataclass(frozen=True)
class TariffGuideAssignment:
    """户号在冲突域内的粘性入组记录。"""

    slr_subject_id: str
    slr_domain: str
    slr_layer: str
    slr_arm: str
    slr_config_version: int
    slr_source: str
    slr_assigned_at: str

    def serialize_slr_assignment(self) -> Dict[str, Any]:
        return {
            "subject_id": self.slr_subject_id,
            "domain": self.slr_domain,
            "layer": self.slr_layer,
            "arm": self.slr_arm,
            "config_version": self.slr_config_version,
            "source": self.slr_source,
            "assigned_at": self.slr_assigned_at,
        }


@dataclass(frozen=True)
class TariffGuideSplitDecision:
    """单次请求的户号分流裁决：入组、粘性保留、冲突排除或匿名/未配置回退。"""

    slr_subject: str
    slr_requested_layer: str
    slr_layer: str = ""
    slr_domain: str = ""
    slr_arm: str = "control"
    slr_enrolled: bool = False
    slr_sticky: bool = False
    slr_excluded: bool = False
    slr_excluded_by: str = ""
    slr_source: str = "none"
    slr_reason: str = "SLR_LAYER_UNCONFIGURED"
    slr_config_version: int = 0
    slr_known_layer: bool = False

    def serialize_slr_decision(self) -> Dict[str, Any]:
        return {
            "subject_id": self.slr_subject,
            "requested_layer": self.slr_requested_layer,
            "layer": self.slr_layer,
            "domain": self.slr_domain,
            "arm": self.slr_arm,
            "enrolled": self.slr_enrolled,
            "sticky": self.slr_sticky,
            "excluded": self.slr_excluded,
            "excluded_by": self.slr_excluded_by,
            "source": self.slr_source,
            "reason_code": self.slr_reason,
            "config_version": self.slr_config_version,
            "known_layer": self.slr_known_layer,
        }


@dataclass(frozen=True)
class TariffGuideSampleProjection:
    """按户号池对实验层首批样本做的确定性投影与缺口上报。"""

    slr_layer: str
    slr_domain: str
    slr_min_first_batch: int
    slr_enrolled: int
    slr_blocked: int
    slr_remaining_pool: int
    slr_projected: int
    slr_shortfall: int

    def serialize_slr_projection(self) -> Dict[str, Any]:
        return {
            "layer": self.slr_layer,
            "domain": self.slr_domain,
            "min_first_batch": self.slr_min_first_batch,
            "enrolled": self.slr_enrolled,
            "blocked_by_conflict": self.slr_blocked,
            "remaining_pool": self.slr_remaining_pool,
            "projected_total": self.slr_projected,
            "shortfall": self.slr_shortfall,
            "sample_status": "SLR_SAMPLE_SHORTFALL" if self.slr_shortfall > 0 else "SLR_SAMPLE_MET",
        }


@dataclass(frozen=True)
class TariffGuideRankedEntry:
    plan_id: str
    rebate_title: str
    grid_county: str
    slr_score: float
    slr_prob: float
    slr_sig_val: float
    slr_sig_src: str
    slr_fb_reason: str
    slr_dec_reason: str
    slr_ood: bool = False
    slr_exp_arm: str = ""
    slr_quote: str = ""
    slr_qstart: int = -1
    slr_qend: int = -1
    slr_members: Tuple[str, ...] = field(default_factory=tuple)

    def serialize_slr_entry(self) -> Dict[str, Any]:
        slr_out: Dict[str, Any] = {
            "plan_id": self.plan_id,
            "title": self.rebate_title,
            "grid_county": self.grid_county,
            "final_score": round(self.slr_score, 6),
            "calibrated_prob": round(self.slr_prob, 6),
            "signal": {
                "value": round(self.slr_sig_val, 6),
                "unit": "ratio",
                "source": self.slr_sig_src,
                "fallback_reason": self.slr_fb_reason,
            },
            "decision_reason": self.slr_dec_reason,
            "ood_rejected": self.slr_ood,
        }
        if self.slr_exp_arm:
            slr_out["assigned_arm"] = self.slr_exp_arm
        if self.slr_quote:
            slr_out["citation"] = {
                "quote": self.slr_quote,
                "start": self.slr_qstart,
                "end": self.slr_qend,
            }
        if self.slr_members:
            slr_out["cluster_members"] = list(self.slr_members)
        return slr_out


@dataclass(frozen=True)
class TariffGuideRankingPlan:
    slr_outcome_code: str
    slr_entries: Tuple[TariffGuideRankedEntry, ...] = field(default_factory=tuple)
    slr_quotas: Dict[str, int] = field(default_factory=dict)
    slr_exp_arm: str = ""
    slr_tripped: bool = False
    slr_trip_msg: str = ""
    slr_answer: str = ""
    slr_split: Optional[TariffGuideSplitDecision] = None
    slr_samples: Tuple[TariffGuideSampleProjection, ...] = field(default_factory=tuple)

    def serialize_slr_plan(self) -> Dict[str, Any]:
        slr_experiment: Optional[Dict[str, Any]] = None
        if self.slr_split is not None:
            slr_experiment = self.slr_split.serialize_slr_decision()
            slr_experiment["sample_projection"] = [p.serialize_slr_projection() for p in self.slr_samples]
        return {
            "outcome_code": self.slr_outcome_code,
            "settlement_guides": [e.serialize_slr_entry() for e in self.slr_entries],
            "quota_allocation": dict(self.slr_quotas),
            "experiment_arm": self.slr_exp_arm,
            "breaker_tripped": self.slr_tripped,
            "breaker_reason": self.slr_trip_msg,
            "grounded_answer": self.slr_answer,
            "experiment": slr_experiment,
        }
