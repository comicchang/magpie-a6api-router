"""Engine shim for ``engine/latency_gate.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("latency_gate", alias=__name__)
