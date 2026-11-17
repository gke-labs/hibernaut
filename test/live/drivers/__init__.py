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
"""Parameterized live GKE reference smoke test drivers for GKE Hibernaut.

Full internal release-candidate gate records are stored under `test/live/results/`.
"""

from __future__ import annotations

from typing import Any, Callable

from .common import EXPECTED_RUNTIME_DIGEST, DriverConfig
from .gate1_confinement_upgrades import run_gate1
from .gate2_workloads_kueue_ab import run_gate2
from .gate3_ha_8gpu_multikueue import run_gate3
from .gate4_csi_gcsfuse_statefulset import run_gate4
from .gate5_datacenter_skus import run_gate5
from .rc15_tier_a_regressions import run_rc15_tier_a
from .rc15_tier_b_8gpu_matrix import run_rc15_tier_b_8gpu

DISPATCH_TABLE: dict[str, Callable[[DriverConfig], dict[str, Any]]] = {
    "gate1": run_gate1,
    "gate2": run_gate2,
    "gate3": run_gate3,
    "gate4": run_gate4,
    "gate5": run_gate5,
    "rc15-tier-a": run_rc15_tier_a,
    "rc15-tier-b-8gpu": run_rc15_tier_b_8gpu,
}

__all__ = ["DISPATCH_TABLE", "DriverConfig", "EXPECTED_RUNTIME_DIGEST"]
