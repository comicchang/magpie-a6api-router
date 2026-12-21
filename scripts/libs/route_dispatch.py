"""Engine shim for ``engine/route_dispatch.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("route_dispatch", alias=__name__)
