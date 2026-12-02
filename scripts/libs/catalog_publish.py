"""Engine shim for ``engine/catalog_publish.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("catalog_publish", alias=__name__)
