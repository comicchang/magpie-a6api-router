"""Engine shim for ``engine/channel_ranker.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("channel_ranker", alias=__name__)
