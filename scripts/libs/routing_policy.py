"""Engine shim for ``engine/routing_policy.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("routing_policy", alias=__name__)
