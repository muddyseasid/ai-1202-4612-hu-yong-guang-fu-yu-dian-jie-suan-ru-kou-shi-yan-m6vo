"""户用光伏余电结算入口实验基线样例数据与脏场景数据装载器。"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any, Dict, Optional

DEFAULT_SLR_SEED_REL = Path("sample_data/baseline_seed.json")
DEFAULT_SLR_DIRTY_REL = Path("sample_data/dirty_scenario.json")

# 与 tariff_catalog.plan_editions.slr_validate_stage_rows 相同的标准字段集：
# 种子导入与目录发布对同一方案行产出一致的 extra_meta（含 arm/layer 绑定）。
_SLR_SEED_STD_KEYS = {
    "plan_id", "item_id", "title", "rebate_title", "grid_county", "zone",
    "spec_code", "code", "tags", "settle_error_rate", "base_metric",
    "slr_base_score", "base_score", "exposure_pos", "is_new",
    "window_start", "window_end", "extra_meta",
}


def locate_slr_asset(rel_path: Path) -> Path:
    """从当前工作目录或包上级目录定位样例 JSON 文件。"""
    if rel_path.is_file():
        return rel_path
    pkg_root = Path(__file__).resolve().parents[2]
    candidate = pkg_root / rel_path
    if candidate.is_file():
        return candidate
    raise FileNotFoundError(f"SLR_ASSET_NOT_FOUND:{rel_path}")


def load_slr_dirty_bundle(path: Optional[Path] = None) -> Dict[str, Any]:
    """读取脏数据演练包（含脏查询、零结果查询与含坏行的暂存批次）。"""
    target = Path(path) if path is not None else locate_slr_asset(DEFAULT_SLR_DIRTY_REL)
    return json.loads(target.read_text(encoding="utf-8"))


def _seed_slr_is_populated(conn: sqlite3.Connection) -> bool:
    row = conn.execute("SELECT COUNT(1) FROM slr_active_rebates").fetchone()
    return bool(row and int(row[0]) > 0)


def load_slr_baseline_seed(
    conn: sqlite3.Connection,
    seed_path: Optional[Path] = None,
    force: bool = False,
) -> Dict[str, Any]:
    """幂等装载户用光伏余电结算入口实验基线词典、主目录、限制项、授权与遥测读数。"""
    if _seed_slr_is_populated(conn) and not force:
        cat_cnt = int(conn.execute("SELECT COUNT(1) FROM slr_active_rebates").fetchone()[0])
        return {"seeded": False, "reason": "already_populated", "rebates_count": cat_cnt}

    target = Path(seed_path) if seed_path is not None else locate_slr_asset(DEFAULT_SLR_SEED_REL)
    payload = json.loads(target.read_text(encoding="utf-8"))
    init_at = str(payload.get("seeded_at", "2026-12-01T00:00:00Z"))

    with conn:
        if force:
            for tbl in (
                "slr_lexicon_rules",
                "slr_active_rebates",
                "slr_staged_rebates",
                "slr_catalog_snapshots",
                "slr_restriction_rules",
                "slr_telemetry_feed",
                "slr_issued_receipts",
                "slr_runtime_state",
                "slr_household_assignments",
            ):
                conn.execute(f"DELETE FROM {tbl}")
            for slot in ("lexicon", "catalog", "restriction", "telemetry", "experiment"):
                conn.execute(
                    "INSERT OR REPLACE INTO slr_edition_ledger (slr_domain_slot, slr_generation, slr_updated_at) VALUES (?, ?, ?)",
                    (slot, 1, init_at),
                )

        for rule in payload.get("lexicon", []):
            conn.execute(
                "INSERT OR REPLACE INTO slr_lexicon_rules "
                "(slr_rule_id, slr_alias_src, slr_canon_dst, slr_rule_prio, slr_equiv_grp, slr_eff_start, slr_eff_end) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    str(rule["rule_id"]),
                    str(rule["source"]),
                    str(rule["canonical"]),
                    int(rule.get("priority", 10)),
                    str(rule.get("equiv_group", "")),
                    str(rule.get("eff_start", "2026-01-01T00:00:00Z")),
                    str(rule.get("eff_end", "2027-01-01T00:00:00Z")),
                ),
            )

        snapshot_items = []
        for row in payload.get("items", []):
            extra = dict(row.get("extra_meta", {})) if isinstance(row.get("extra_meta"), dict) else {}
            for slr_mk, slr_mv in row.items():
                if slr_mk not in _SLR_SEED_STD_KEYS:
                    extra[slr_mk] = slr_mv
            tags = list(row.get("tags", []))
            conn.execute(
                "INSERT OR REPLACE INTO slr_active_rebates "
                "(plan_id, rebate_title, grid_county, rebate_code, rebate_tags_json, settle_error_rate, "
                "slr_base_score, rebate_exp_pos, rebate_is_new, slr_win_start, slr_win_end, rebate_meta_json) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    str(row["item_id"]),
                    str(row["title"]),
                    str(row["zone"]),
                    str(row["code"]),
                    json.dumps(tags, ensure_ascii=False),
                    float(row["base_metric"]),
                    float(row["base_score"]),
                    int(row.get("exposure_pos", 1)),
                    1 if row.get("is_new", False) else 0,
                    str(row.get("window_start", "2026-01-01T00:00:00Z")),
                    str(row.get("window_end", "2027-06-01T00:00:00Z")),
                    json.dumps(extra, ensure_ascii=False),
                ),
            )
            snapshot_items.append(
                {
                    "plan_id": str(row["item_id"]),
                    "title": str(row["title"]),
                    "grid_county": str(row["zone"]),
                    "spec_code": str(row["code"]),
                    "tags": tags,
                    "settle_error_rate": float(row["base_metric"]),
                    "slr_base_score": float(row["base_score"]),
                    "exposure_pos": int(row.get("exposure_pos", 1)),
                    "is_new": bool(row.get("is_new", False)),
                    "window_start": str(row.get("window_start", "2026-01-01T00:00:00Z")),
                    "window_end": str(row.get("window_end", "2027-06-01T00:00:00Z")),
                    "extra_meta": extra,
                }
            )

        conn.execute(
            "INSERT OR REPLACE INTO slr_catalog_snapshots (slr_generation, slr_source_action, slr_updated_at, slr_snapshot_json) "
            "VALUES (?, ?, ?, ?)",
            (1, "seed_baseline", init_at, json.dumps(snapshot_items, ensure_ascii=False)),
        )

        for rest in payload.get("restrictions", []):
            conn.execute(
                "INSERT OR REPLACE INTO slr_restriction_rules "
                "(plan_id, slr_block_reason, slr_win_start, slr_win_end, slr_is_blocked) "
                "VALUES (?, ?, ?, ?, ?)",
                (
                    str(rest["item_id"]),
                    str(rest.get("reason", "SLR_HOLD")),
                    str(rest.get("win_start", "2026-01-01T00:00:00Z")),
                    str(rest.get("win_end", "2027-01-01T00:00:00Z")),
                    1 if rest.get("suspended", True) else 0,
                ),
            )

        for grant in payload.get("grants", []):
            uid = str(grant["user_id"]).strip()
            if uid:
                conn.execute(
                    "INSERT OR REPLACE INTO slr_runtime_state (slr_state_key, slr_state_json, slr_updated_at) "
                    "VALUES (?, ?, ?)",
                    (f"slr_grant:{uid}", json.dumps(grant, ensure_ascii=False), init_at),
                )

        for pt in payload.get("telemetry", []):
            conn.execute(
                "INSERT INTO slr_telemetry_feed "
                "(plan_id, slr_obs_val, slr_obs_unit, slr_schema_ver, slr_sampled_at, slr_arrived_at, "
                "slr_exp_arm, slr_arm_impr, slr_arm_fail) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    str(pt["item_id"]),
                    float(pt["value"]),
                    str(pt.get("unit", "ratio")),
                    str(pt.get("schema_ver", "v2")),
                    str(pt.get("sampled_at", init_at)),
                    str(pt.get("ingested_at", init_at)),
                    str(pt.get("arm", "")),
                    int(pt.get("exposures", 0)),
                    int(pt.get("failures", 0)),
                ),
            )

        conn.execute(
            "INSERT OR REPLACE INTO slr_runtime_state (slr_state_key, slr_state_json, slr_updated_at) VALUES (?, ?, ?)",
            ("slr_telemetry_schema", "v2", init_at),
        )

        exp_payload = payload.get("experiment", {})
        exp_layers = list(exp_payload.get("layers", []))
        exp_households = sorted(str(h).strip() for h in exp_payload.get("households", []) if str(h).strip())
        exp_pre = list(exp_payload.get("pre_enrollments", []))
        if exp_layers:
            slr_has_cfg = conn.execute(
                "SELECT 1 FROM slr_runtime_state WHERE slr_state_key = ?",
                ("slr_experiment_layers",),
            ).fetchone()
            if slr_has_cfg is None:
                slr_cfg_doc = {
                    "version": 1,
                    "updated_at": init_at,
                    "layers": [
                        {
                            "layer": str(ly["layer"]),
                            "domain": str(ly["domain"]),
                            "treatment_pct": int(ly.get("treatment_pct", 50)),
                            "traffic_pct": int(ly.get("traffic_pct", 50)),
                            "min_first_batch": int(ly.get("min_first_batch", 0)),
                            "status": str(ly.get("status", "active")),
                            "salt": str(ly.get("salt", "slr-exp-v1")),
                        }
                        for ly in exp_layers
                    ],
                    "households": exp_households,
                }
                conn.execute(
                    "INSERT INTO slr_runtime_state (slr_state_key, slr_state_json, slr_updated_at) VALUES (?, ?, ?)",
                    ("slr_experiment_layers", json.dumps(slr_cfg_doc, ensure_ascii=False), init_at),
                )
            layer_domain = {str(ly["layer"]): str(ly["domain"]) for ly in exp_layers}
            for enr in exp_pre:
                sid = str(enr.get("subject_id", "")).strip()
                lyr = str(enr.get("layer", "")).strip()
                if not sid or lyr not in layer_domain:
                    continue
                conn.execute(
                    "INSERT OR IGNORE INTO slr_household_assignments "
                    "(slr_subject_id, slr_domain, slr_layer, slr_arm, slr_config_version, slr_source, slr_assigned_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        sid,
                        layer_domain[lyr],
                        lyr,
                        str(enr.get("arm", "control")).strip() or "control",
                        1,
                        "pre_enrolled",
                        init_at,
                    ),
                )

    return {
        "seeded": True,
        "lexicon_count": len(payload.get("lexicon", [])),
        "rebates_count": len(payload.get("items", [])),
        "restriction_count": len(payload.get("restrictions", [])),
        "telemetry_count": len(payload.get("telemetry", [])),
        "grant_count": len(payload.get("grants", [])),
        "experiment_layer_count": len(payload.get("experiment", {}).get("layers", [])),
        "pre_enrollment_count": len(payload.get("experiment", {}).get("pre_enrollments", [])),
    }
