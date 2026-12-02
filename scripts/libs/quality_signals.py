"""Engine shim for ``engine/quality_signals.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("quality_signals", alias=__name__)
