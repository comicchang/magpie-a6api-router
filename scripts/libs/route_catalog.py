"""Engine shim for ``engine/route_catalog.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("route_catalog", alias=__name__)
