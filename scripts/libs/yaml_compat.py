"""Engine shim for ``engine/_yaml_compat.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("_yaml_compat", alias=__name__)
