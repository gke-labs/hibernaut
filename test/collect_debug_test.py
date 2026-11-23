#!/usr/bin/env python3
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Discovery entrypoint under test/ for hack/collect_debug_test.py."""

from __future__ import annotations

import importlib.util
import pathlib
import unittest

_IMPL_PATH = pathlib.Path(__file__).resolve().parents[1] / "hack" / "collect_debug_test.py"
_SPEC = importlib.util.spec_from_file_location("hack_collect_debug_test", _IMPL_PATH)
assert _SPEC is not None and _SPEC.loader is not None
_MOD = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MOD)

CollectDebugRedactionTest = _MOD.CollectDebugRedactionTest

if __name__ == "__main__":
    unittest.main()
