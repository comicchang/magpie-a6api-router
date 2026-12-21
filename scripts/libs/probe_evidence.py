"""Engine shim for ``engine/probe_evidence.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("probe_evidence", alias=__name__)
