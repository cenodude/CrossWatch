# conftest.py
# CrossWatch - Gives every test run its own config folder, so tests never touch the real config.json
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import os
import tempfile

_TEST_CONFIG = tempfile.TemporaryDirectory(prefix="crosswatch-tests-", ignore_cleanup_errors=True)
os.environ["CONFIG_BASE"] = _TEST_CONFIG.name
