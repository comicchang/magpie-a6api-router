"""Engine shim for ``engine/channel_fingerprint.py``."""
from __future__ import annotations

import sys

from scripts.routing._plugin_engine import load_engine_module

sys.modules[__name__] = load_engine_module("channel_fingerprint", alias=__name__)
