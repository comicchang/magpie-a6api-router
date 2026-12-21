"""Engine shim for ``engine/a6api_apply_helpers.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("a6api_apply_helpers", alias=__name__)
