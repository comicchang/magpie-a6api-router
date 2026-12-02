"""Engine shim for ``engine/billing_events.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("billing_events", alias=__name__)
