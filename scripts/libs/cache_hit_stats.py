"""Engine shim for ``engine/cache_hit_stats.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("cache_hit_stats", alias=__name__)
