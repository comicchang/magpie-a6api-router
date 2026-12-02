"""Engine shim for ``engine/hot_route.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("hot_route", alias=__name__)
