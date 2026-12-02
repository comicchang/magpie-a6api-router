"""Engine shim for ``engine/a6api_pool_ops.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("a6api_pool_ops", alias=__name__)
