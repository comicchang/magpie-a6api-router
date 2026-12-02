"""Engine shim for ``engine/billing_guard.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("billing_guard", alias=__name__)
