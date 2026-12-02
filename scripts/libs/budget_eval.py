"""Engine shim for ``engine/budget_eval.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("budget_eval", alias=__name__)
