"""Engine shim for ``engine/pool_preview.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("pool_preview", alias=__name__)
