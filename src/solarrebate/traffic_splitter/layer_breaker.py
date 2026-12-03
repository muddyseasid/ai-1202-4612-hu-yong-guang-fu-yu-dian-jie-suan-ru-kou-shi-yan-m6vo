import hashlib
import math
from typing import Dict, List, Sequence, Tuple

from solarrebate.tariff_catalog.contracts import TariffGuideCatalogItem
from solarrebate.plan_recall.contracts import TariffGuideRecallHit
from solarrebate.bucket_health.contracts import TariffGuideResolvedSignal
from solarrebate.traffic_splitter.contracts import (
    TariffGuideAssignment,
    TariffGuideExperimentConfig,
    TariffGuideLayerSpec,
    TariffGuideRankedEntry,
    TariffGuideSampleProjection,
)

SLR_DOMAIN_SALT = "slr-dom-v1"
SLR_PLAN_ARM_SALT = "slr-plan-v1"


def slr_stable_softmax(slr_logits: Sequence[float], slr_temp: float = 1.0) -> List[float]:
    if not slr_logits:
        return []
    slr_t = max(1e-6, float(slr_temp))
    slr_sc = [float(x) / slr_t for x in slr_logits]
    slr_pk = max(slr_sc)
    slr_ex = [math.exp(x - slr_pk) for x in slr_sc]
    slr_dn = sum(slr_ex)
    if slr_dn <= 0.0:
        return [1.0 / len(slr_logits) for _ in slr_logits]
    return [v / slr_dn for v in slr_ex]


def slr_hash_bucket_arm(slr_subj: str, slr_layer: str, slr_salt: str = "slr-exp-v1", slr_pct: int = 50) -> str:
    slr_dig = hashlib.sha256(f"{slr_layer}:{slr_salt}:{slr_subj}".encode("utf-8")).hexdigest()
    slr_slot = int(slr_dig[:8], 16) % 100
    return "treatment" if slr_slot < slr_pct else "control"


def slr_pick_domain_layer(slr_subj: str, slr_domain: str, slr_layers: Sequence[TariffGuideLayerSpec]) -> str:
    """按冲突域内各层流量权重对户号做确定性分层，固定输入下结果恒定。"""
    slr_ordered = sorted(slr_layers, key=lambda ly: ly.slr_layer)
    if not slr_ordered:
        return ""
    slr_weights = [max(0, int(ly.slr_traffic_pct)) for ly in slr_ordered]
    slr_total = sum(slr_weights)
    if slr_total <= 0:
        return slr_ordered[0].slr_layer
    slr_dig = hashlib.sha256(f"{slr_domain}:{SLR_DOMAIN_SALT}:{slr_subj}".encode("utf-8")).hexdigest()
    slr_slot = int(slr_dig[:8], 16) % slr_total
    slr_acc = 0
    for slr_spec, slr_w in zip(slr_ordered, slr_weights):
        slr_acc += slr_w
        if slr_slot < slr_acc:
            return slr_spec.slr_layer
    return slr_ordered[-1].slr_layer


def slr_plan_arm_binding(slr_plan_id: str, slr_meta: Dict[str, object]) -> str:
    """解析方案的分桶臂绑定：显式 meta 优先，缺失时按 plan_id 哈希确定性派生。"""
    slr_arm = str(slr_meta.get("arm", "")).strip()
    if slr_arm:
        return slr_arm
    return slr_hash_bucket_arm(slr_plan_id, "slr_plan_arm", SLR_PLAN_ARM_SALT)


def slr_project_layer_samples(
    slr_cfg: TariffGuideExperimentConfig,
    slr_stored: Sequence[TariffGuideAssignment],
) -> List[TariffGuideSampleProjection]:
    """基于户号池与已持久化入组记录，纯函数投影各实验层首批样本缺口。"""
    slr_by_subj_domain = {(a.slr_subject_id, a.slr_domain) for a in slr_stored}
    slr_out: List[TariffGuideSampleProjection] = []
    for slr_spec in sorted(slr_cfg.slr_layers, key=lambda ly: ly.slr_layer):
        if slr_spec.slr_status != "active":
            continue
        slr_enrolled = sum(1 for a in slr_stored if a.slr_layer == slr_spec.slr_layer)
        slr_blocked = sum(
            1 for a in slr_stored if a.slr_domain == slr_spec.slr_domain and a.slr_layer != slr_spec.slr_layer
        )
        slr_remaining = [h for h in slr_cfg.slr_households if (h, slr_spec.slr_domain) not in slr_by_subj_domain]
        slr_dom_layers = [
            ly for ly in slr_cfg.slr_layers if ly.slr_domain == slr_spec.slr_domain and ly.slr_status == "active"
        ]
        slr_picked = sum(
            1 for h in slr_remaining if slr_pick_domain_layer(h, slr_spec.slr_domain, slr_dom_layers) == slr_spec.slr_layer
        )
        slr_projected = slr_enrolled + slr_picked
        slr_out.append(
            TariffGuideSampleProjection(
                slr_layer=slr_spec.slr_layer,
                slr_domain=slr_spec.slr_domain,
                slr_min_first_batch=slr_spec.slr_min_first_batch,
                slr_enrolled=slr_enrolled,
                slr_blocked=slr_blocked,
                slr_remaining_pool=len(slr_remaining),
                slr_projected=slr_projected,
                slr_shortfall=max(0, slr_spec.slr_min_first_batch - slr_projected),
            )
        )
    return slr_out


def slr_select_entries(
    slr_hits: Sequence[TariffGuideRecallHit],
    slr_imap: Dict[str, TariffGuideCatalogItem],
    slr_smap: Dict[str, TariffGuideResolvedSignal],
    slr_limit: int,
    slr_subj: str = "anon",
    slr_layer: str = "slr_layer",
    slr_tripped: bool = False,
    slr_raw_arm: str = "",
    slr_excluded: bool = False,
) -> Tuple[List[TariffGuideRankedEntry], str]:
    slr_arm = slr_raw_arm or slr_hash_bucket_arm(slr_subj, slr_layer)
    slr_eff_arm = "control" if (slr_tripped or slr_excluded) else slr_arm
    slr_fhits = [h for h in slr_hits if slr_plan_arm_binding(h.plan_id, slr_imap[h.plan_id].slr_meta) == slr_eff_arm]
    slr_pool = slr_fhits if slr_fhits else list(slr_hits)
    slr_lgs = [(h.slr_rrf * 30.0) + slr_imap[h.plan_id].slr_base_score for h in slr_pool]
    slr_prs = slr_stable_softmax(slr_lgs, slr_temp=1.0)
    slr_res: List[TariffGuideRankedEntry] = []
    for slr_idx, slr_hit in enumerate(slr_pool[:slr_limit]):
        tariff_plan = slr_imap[slr_hit.plan_id]
        slr_sig = slr_smap[slr_hit.plan_id]
        if slr_tripped:
            slr_rsn = "SLR_BREAKER_CONTROL_FALLBACK"
        elif slr_excluded:
            slr_rsn = "SLR_LAYER_CONFLICT_CONTROL"
        else:
            slr_rsn = f"SLR_ROUTED_{slr_eff_arm.upper()}"
        slr_res.append(
            TariffGuideRankedEntry(
                plan_id=tariff_plan.plan_id,
                rebate_title=tariff_plan.rebate_title,
                grid_county=tariff_plan.grid_county,
                slr_score=slr_lgs[slr_idx],
                slr_prob=slr_prs[slr_idx],
                slr_sig_val=slr_sig.slr_canon_val,
                slr_sig_src=slr_sig.slr_src_kind,
                slr_fb_reason=slr_sig.slr_fb_reason,
                slr_dec_reason=slr_rsn,
                slr_exp_arm=slr_eff_arm,
            )
        )
    slr_res.sort(key=lambda e: (-e.slr_score, e.plan_id))
    return slr_res, slr_eff_arm
