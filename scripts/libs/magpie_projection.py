"""Minimal standalone compatibility surface for optional Magpie projection helpers.

The full projection layer belongs to a Magpie/OMP workspace and is only needed when the
billing layer rewrites agent model routes. The A6API Router's dashboard, account registry,
market refresh, pool planning, and billing ledgers do not depend on it.

Standalone defaults:
- No models are disabled by an OMP catalog.
- Provider uids fold to the operator segment (lowercase, first hyphen segment).
"""
from __future__ import annotations

import re

SUBSCRIPTION_UPSTREAM_IDS: dict[str, str] = {"openai-codex": "codex"}


def _operator_uid(provider_key: str) -> str:
    """Provider key -> operator uid (lowercase first hyphen segment).

    Stations listed in the overlay's `preserve_uid_stations` keep their full uid verbatim.
    """
    uid = re.sub(r"\s+", "-", str(provider_key).strip()).lower()
    try:
        from engine._compat import load_stations_overlay

        preserve = load_stations_overlay().get("preserve_uid_stations") or frozenset()
        if uid in preserve:
            return uid
    except Exception:  # noqa: BLE001 — standalone fallback keeps default folding behavior
        pass
    return uid.split("-", 1)[0]
