"""Engine shim for ``engine/billing_adapters.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("billing_adapters", alias=__name__)
