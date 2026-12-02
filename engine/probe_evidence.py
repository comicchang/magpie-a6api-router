"""Tiered probe coverage and local claim drafts; never submit a complaint."""
from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path

TIER0_PROBES = {"tokenizer", "cache"}


def probe_tier(probe_id: str) -> str:
    return "Tier-0" if probe_id in TIER0_PROBES else "Tier-1"


def plan_tiers(probes: list[dict], repetitions: int, endpoints: int) -> dict:
    counts = {"Tier-0": 0, "Tier-1": 0, "Tier-2": 0}
    for probe in probes:
        counts[probe_tier(probe["id"])] += (1 if probe["id"] == "cache" else repetitions)*endpoints
    return {"primary_request_counts": counts,
            "Tier-0": "response usage/model echo, cache sequence, exact-text token differential; new API calls may be billed",
            "Tier-1": "capabilities, context limits, cutoff, refusal and style; all responses also retain Tier-0 usage",
            "Tier-2": "offline independent-ledger reconciliation and local claim draft; no automatic submission",
            "identity_status": "UNVERIFIED_at_every_tier"}


def summarize_tiers(records: list[dict], analysis: dict, billing_supplied: bool) -> dict:
    ok = [r for r in records if not r.get("error")]
    billing = analysis.get("billing", [])
    return {
        "Tier-0": {"usage_echo_records": sum(isinstance(r.get("raw_usage"), dict) for r in ok),
                   "usable_total_input_records": sum(r.get("usage", {}).get("total_input") is not None
                       and not r.get("usage", {}).get("flags") for r in ok),
                   "invalid_usage_records": sum(bool(r.get("usage", {}).get("flags")) for r in ok),
                   "token_differential_comparisons": sum(c.get("output_token_ratio_only_same_text") is not None
                       or c.get("input_token_ratio_only_same_protocol") is not None for c in analysis.get("comparisons", [])),
                   "status": "UNVERIFIED_self_reported_counters_are_not_identity_proof"},
        "Tier-1": {"probe_ids": sorted({r["probe_id"] for r in records if probe_tier(r["probe_id"]) == "Tier-1"}),
                   "behavior_comparisons": sum(c["probe_id"] not in TIER0_PROBES for c in analysis.get("comparisons", [])),
                   "status": "UNVERIFIED_behavioral_screening_only"},
        "Tier-2": {"billing_supplied": billing_supplied, "ledger_records": len(billing),
                   "complete_reconciliations": sum("within_1pct_or_1micro_usd" in b for b in billing),
                   "billing_mismatches": sum(b.get("within_1pct_or_1micro_usd") is False for b in billing),
                   "claim_draft_command": "probe_channels.py claim",
                   "status": "UNVERIFIED_independent_ledger_and_contract_evidence_required"}}


def artifact_manifest(path: str | Path) -> dict:
    p = Path(path)
    data = p.read_bytes()
    return {"path": str(p), "sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}


def _amount(value: float | None, field: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
        raise ValueError(f"{field} must be a finite nonnegative USD amount")
    return float(value)


def claim_draft(records: list[dict], analysis: dict, artifacts: list[str | Path], *,
                claimed_cap_usd: float | None = None, policy_source: str | None = None,
                requested_usd: float | None = None, issue: str | None = None) -> dict:
    """Freeze evidence and questions. A claimed policy cap is never verified here."""
    if not records:
        raise ValueError("claim draft requires probe records")
    cap = _amount(claimed_cap_usd, "claimed_cap_usd")
    requested = _amount(requested_usd, "requested_usd")
    if policy_source is not None and (not isinstance(policy_source, str) or not policy_source.strip()):
        raise ValueError("policy_source must be a nonempty reference")
    billing_by_id = {b["record_id"]: b for b in analysis.get("billing", [])}
    routes = {}
    requests = []
    for r in records:
        routes.setdefault(r["endpoint"], {"role": r["role"], "channel_id_claim": r.get("channel_id"),
            "routing_mode": r.get("routing_mode", "UNVERIFIED"),
            "routing_evidence": r.get("routing_evidence", "UNVERIFIED")})
        requests.append({"record_id": r["record_id"], "upstream_request_id": r.get("request_id"),
            "endpoint": r["endpoint"], "requested_model": r.get("requested_model"),
            "started_at": r.get("started_at"), "probe_id": r["probe_id"],
            "request_body_sha256": r.get("request_body_sha256"),
            "stimulus_sha256": r.get("stimulus_sha256"), "error": r.get("error"),
            "billing": billing_by_id.get(r["record_id"])})
    gaps = []
    if not analysis.get("billing"):
        gaps.append("no_independent_request_ledger")
    if cap is not None and not policy_source:
        gaps.append("claimed_compensation_cap_has_no_policy_source")
    if any(v["role"] == "candidate" and (v["routing_mode"].startswith("unpinned") or v["channel_id_claim"] is None)
           for v in routes.values()):
        gaps.append("cannot_attribute_token_results_to_a_specific_channel")
    if requested is not None and cap is not None and requested > cap:
        gaps.append("requested_amount_exceeds_unverified_claimed_cap")
    if not any(Path(p).suffix.lower() in (".png", ".jpg", ".jpeg", ".pdf", ".html", ".txt") for p in artifacts):
        gaps.append("no_policy_or_route_capture_attachment")
    excess = sum(max(0, b["absolute_difference_usd"]) for b in analysis.get("billing", [])
                 if b.get("within_1pct_or_1micro_usd") is False)
    question = issue or "请核查以下请求的实际路由、缓存计数及扣费一致性；模型身份尚未确认。"
    return {"schema_version": 1, "status": "UNVERIFIED", "tier": "Tier-2",
            "submission_state": "local_draft_not_submitted", "run_nonce": analysis.get("run_nonce"),
            "issue": question, "routes": routes, "requests": requests,
            "artifacts": [artifact_manifest(p) for p in artifacts],
            "analysis_sha256": hashlib.sha256(json.dumps(analysis, sort_keys=True, ensure_ascii=False,
                                                         allow_nan=False).encode()).hexdigest(),
            "ledger_excess_against_supplied_tariffs_usd": excess,
            "compensation_policy": {"claimed_cap_usd": cap, "source": policy_source,
                "status": "UNVERIFIED_not_inferred_from_badge_or_display_tier"},
            "requested_compensation_usd": requested,
            "automatic_compensation_calculation": "not_performed_contract_terms_unverified",
            "evidence_gaps": gaps,
            "draft_text_zh": question + "\n附件保留原始 JSONL、计划、独立账单及其 SHA-256。"
                "请提供请求 ID 对应的真实渠道、上游模型版本和 cache read/write 扣费明细。"
                "差分或缓存字段异常只是待核查现象，不构成模型替换的结论。"
                "赔付范围、倍率及上限以适用合同和已核实保障条款为准。"}
