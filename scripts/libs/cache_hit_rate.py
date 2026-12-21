"""Engine shim for ``engine/cache_hit_rate.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("cache_hit_rate", alias=__name__)
