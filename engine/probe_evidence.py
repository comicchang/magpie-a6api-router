"""Tiered probe coverage; never submit a complaint."""
from __future__ import annotations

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
            "Tier-2": "offline independent-ledger reconciliation; no automatic submission",
            "identity_status": "UNVERIFIED_at_every_tier"}
