"""Engine shim for ``engine/model_probe.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("model_probe", alias=__name__)
