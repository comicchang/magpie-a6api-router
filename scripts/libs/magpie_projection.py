"""Minimal standalone compatibility surface for optional Magpie projection helpers.

The full projection layer belongs to a Magpie/OMP workspace and is only needed when the
billing layer rewrites agent model routes. The A6API Router's dashboard, account registry,
market refresh, pool planning, and billing ledgers do not depend on it.

Standalone defaults:
- No models are disabled by an OMP catalog.
- Provider uids fold to the operator segment (lowercase, first hyphen segment).
- No temporary route overrides are active.
"""
from __future__ import annotations

import re

SUBSCRIPTION_UPSTREAM_IDS: dict[str, str] = {"openai-codex": "codex"}
TEMP_ROUTE_OVERRIDES: dict[str, str] = {}
DISABLED_MODEL_IDS: frozenset[str] = frozenset()


def _operator_uid(provider_key: str) -> str:
    """Provider key -> operator uid (lowercase first hyphen segment)."""
    uid = re.sub(r"\s+", "-", str(provider_key).strip()).lower()
    if uid == "mify-home":
        return uid
    return uid.split("-", 1)[0]
