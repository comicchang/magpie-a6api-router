"""Engine shim for ``engine/switch_roles.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("switch_roles", alias=__name__)
