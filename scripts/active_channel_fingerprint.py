#!/usr/bin/env python3
"""Compatibility entrypoint for ``engine/cli/active_channel_fingerprint.py``."""
from __future__ import annotations

import sys
from pathlib import Path

_REPO_ROOT = str(Path(__file__).resolve().parents[1])
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from scripts.routing._plugin_engine import load_cli_module

_MOD = load_cli_module("active_channel_fingerprint", alias=__name__ if __name__ != "__main__" else None)

if __name__ == "__main__":
    raise SystemExit(_MOD.main())
else:
    sys.modules[__name__] = _MOD
