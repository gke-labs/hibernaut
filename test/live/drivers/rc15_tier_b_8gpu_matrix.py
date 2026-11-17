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
"""Tier B reference smoke test driver: optional 8-GPU / 16-GPU (> T4) Spot hardware sweep."""

from __future__ import annotations

import os
from typing import Any

from .common import ClusterClient, DriverConfig, execute_smoke_gate
from .gate5_datacenter_skus import run_single_sku_leg

GATE_KEY = "rc15-tier-b-8gpu"
GATE_NAME = "rc15-tier-b-8gpu-datacenter-sweep"
DEFAULT_CLUSTERS = ["usc1", "use5", "euw4"]

TIER_B_SKU_MATRIX: list[dict[str, Any]] = [
    {
        "leg": "B1",
        "tag": "tierb_h100_8g",
        "job": "tierb-a3-highgpu-8g",
        "machine_type": "a3-highgpu-8g",
        "accelerator": "nvidia-h100-80gb",
        "gpu_count": 8,
        "title": "A3 High: 8x NVIDIA H100-80GB (a3-highgpu-8g) GCE Spot maintenance warm restore",
    },
    {
        "leg": "B2",
        "tag": "tierb_h100_mega_8g",
        "job": "tierb-a3-megagpu-8g",
        "machine_type": "a3-megagpu-8g",
        "accelerator": "nvidia-h100-mega-80gb",
        "gpu_count": 8,
        "title": "A3 Mega: 8x NVIDIA H100-80GB Mega (a3-megagpu-8g) GCE Spot maintenance warm restore",
    },
    {
        "leg": "B3",
        "tag": "tierb_h200_8g",
        "job": "tierb-a3-ultragpu-8g",
        "machine_type": "a3-ultragpu-8g",
        "accelerator": "nvidia-h200-141gb",
        "gpu_count": 8,
        "title": "A3 Ultra: 8x NVIDIA H200-141GB (a3-ultragpu-8g) GCE Spot maintenance warm restore",
    },
    {
        "leg": "B4",
        "tag": "tierb_b200_8g",
        "job": "tierb-a4-highgpu-8g",
        "machine_type": "a4-highgpu-8g",
        "accelerator": "nvidia-b200",
        "gpu_count": 8,
        "title": "A4 High: 8x NVIDIA B200-180GB (a4-highgpu-8g) GCE Spot maintenance warm restore",
    },
    {
        "leg": "B5",
        "tag": "tierb_l4_8g",
        "job": "tierb-g2-standard-96",
        "machine_type": "g2-standard-96",
        "accelerator": "nvidia-l4",
        "gpu_count": 8,
        "title": "G2: 8x NVIDIA L4 (g2-standard-96) GCE Spot maintenance warm restore",
    },
    {
        "leg": "B6",
        "tag": "tierb_rtx_pro_6000_8g",
        "job": "tierb-g4-standard-384",
        "machine_type": "g4-standard-384",
        "accelerator": "nvidia-rtx-pro-6000",
        "gpu_count": 8,
        "title": "G4: 8x NVIDIA RTX PRO 6000 Blackwell (g4-standard-384) GCE Spot maintenance warm restore",
    },
    {
        "leg": "B7",
        "tag": "tierb_a100_40gb_8g",
        "job": "tierb-a2-highgpu-8g",
        "machine_type": "a2-highgpu-8g",
        "accelerator": "nvidia-tesla-a100",
        "gpu_count": 8,
        "title": "A2 High: 8x NVIDIA A100-40GB (a2-highgpu-8g) GCE Spot maintenance warm restore",
    },
    {
        "leg": "B8",
        "tag": "tierb_a100_80gb_8g",
        "job": "tierb-a2-ultragpu-8g",
        "machine_type": "a2-ultragpu-8g",
        "accelerator": "nvidia-a100-80gb",
        "gpu_count": 8,
        "title": "A2 Ultra: 8x NVIDIA A100-80GB NVSwitch (a2-ultragpu-8g) GCE Spot maintenance warm restore",
    },
    {
        "leg": "B9",
        "tag": "tierb_a100_mega_16g",
        "job": "tierb-a2-megagpu-16g",
        "machine_type": "a2-megagpu-16g",
        "accelerator": "nvidia-tesla-a100",
        "gpu_count": 16,
        "title": "A2 Mega: 16x NVIDIA A100-40GB (a2-megagpu-16g) GCE Spot maintenance warm restore",
    },
]


def run_rc15_tier_b_8gpu(cfg: DriverConfig) -> dict[str, Any]:
    """Executes selected Tier B 8-GPU/16-GPU smoke legs or emits a NOT_RUN dry-run specification."""
    env_codes = [
        s.strip().upper()
        for s in os.environ.get("HIBERNAUT_TIER_B_LEGS", "B1,B2,B3,B4,B5,B6,B7,B8,B9").split(",")
        if s.strip()
    ]
    cluster_short = os.environ.get("HIBERNAUT_TIER_B_CLUSTER", "usc1")
    client = ClusterClient(cfg, cluster_short)
    runners = {
        spec["leg"]: (lambda s=spec: run_single_sku_leg(client, cfg, s, gpu_count=int(s["gpu_count"])))
        for spec in TIER_B_SKU_MATRIX
    }
    return execute_smoke_gate(
        cfg=cfg,
        gate_key=GATE_KEY,
        gate_name=GATE_NAME,
        default_clusters=DEFAULT_CLUSTERS,
        leg_specs=TIER_B_SKU_MATRIX,
        implemented_runners=runners,
        setup_fn=client.helm_upgrade_install,
        default_requested_codes=env_codes,
    )
