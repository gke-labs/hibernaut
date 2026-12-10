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
"""Gate 2 reference smoke test driver (smoke leg 2E)."""

from __future__ import annotations

import json
import re
from typing import Any

from .common import (
    ClusterClient,
    DriverConfig,
    build_cuinterpose_ab_job_manifest,
    execute_smoke_gate,
    wait_until,
)

GATE_KEY = "gate2"
GATE_NAME = "gate2-workloads-spot-kueue-memthrottle-cuinterpose-ab"
DEFAULT_CLUSTERS = ["euw1", "euw4"]

LEG_SPECS: list[dict[str, Any]] = [
    {
        "leg": "2A",
        "title": "cuinterpose-gpu-tests suite including >=16 MiB pre-graph CUDAGraph host-carrier demotion",
        "assertions": ["All cuinterpose-gpu-tests integration cases pass on live NVIDIA GPU hardware"],
    },
    {
        "leg": "2B",
        "title": "S1 Spot warm restore across Job (CUDAGraph + kubectl exec /dev/shm), JobSet, and PyTorchJob DDP",
        "assertions": [
            "Job, JobSet, and PyTorchJob warm-restore across GCE Spot maintenance with 0 bit errors and 0 cold restarts",
            "kubectl exec and readinessProbe.exec observe synchronized /dev/shm in PlaceholderMntNS",
        ],
    },
    {
        "leg": "2C",
        "title": "L4 -> T4 IncompatibleAcceleratorFallback timeout handling",
        "assertions": ["Workload cleanly falls back to ColdRestart onto T4 when L4 capacity is unavailable past timeout"],
    },
    {
        "leg": "2D",
        "title": "S2 Kueue LiveTail WorkloadPriorityClass preemption and plain PriorityClass preemption",
        "assertions": ["Low-priority workload checkpoints without node cordoning and warm-restores on re-admission"],
    },
    {
        "leg": "2E",
        "title": "Tight 16Gi active_file memory.reclaim, g2-standard-4 2-hop, and 500-step CuInterpose steady-state A/B benchmark",
        "assertions": [
            "Clean page-cache active_file (>8 GiB) reclaims via memory.reclaim with 0 OOMKills",
            "500-step compute-bound single-GPU L4 training loop exhibits no detectable steady-state CuInterpose throughput overhead",
        ],
    },
]


def _run_ab_benchmark_leg(client: ClusterClient, cfg: DriverConfig) -> dict[str, Any]:
    ns = client.create_isolated_namespace("gate2e")
    results: dict[str, dict[str, Any]] = {}
    for label, enabled in (("baseline", False), ("cuinterpose", True)):
        jname = f"gate2e-ab-{label}"
        client.kubectl(["-n", ns, "delete", "job", jname, "--ignore-not-found"], check=False)
        manifest = build_cuinterpose_ab_job_manifest(
            jname,
            ns,
            cfg.bench_image,
            enable_hibernaut=enabled,
            compute_class=cfg.resolve_compute_class("nvidia-l4", gpu_count=1),
        )
        client.kubectl(["apply", "-f", "-"], input_str=json.dumps(manifest))

        def _done(jn: str = jname) -> bool:
            job = client.kubectl_json(["-n", ns, "get", "job", jn])
            return int(job.get("status", {}).get("succeeded", 0) or 0) >= 1

        wait_until(_done, timeout_s=900, interval_s=4.0, description=f"{jname} completion")
        pods = client.kubectl_json(["-n", ns, "get", "pods", "-l", f"job-name={jname}"]).get("items", [])
        logs = client.kubectl(["-n", ns, "logs", pods[0]["metadata"]["name"]], check=False)
        m = re.search(r"CUINTERPOSE_AB_RESULT\s+(\{.*\})", logs)
        if not m:
            raise RuntimeError(f"Missing CUINTERPOSE_AB_RESULT in {jname} logs")
        results[label] = json.loads(m.group(1))

    client.kubectl(["delete", "namespace", ns, "--ignore-not-found"], check=False)
    base_sps = float(results["baseline"]["steps_per_sec"])
    cui_sps = float(results["cuinterpose"]["steps_per_sec"])
    delta_pct = round(((cui_sps - base_sps) / base_sps) * 100.0, 4) if base_sps > 0 else 0.0
    passed = results["cuinterpose"].get("ld_preload_present") is True and abs(delta_pct) < 2.0
    return {
        "leg": "2E",
        "executed": True,
        "baseline": results["baseline"],
        "cuinterpose": results["cuinterpose"],
        "steps_per_sec_delta_pct": delta_pct,
        "passed": passed,
    }


def run_gate2(cfg: DriverConfig) -> dict[str, Any]:
    """Executes Gate 2 reference smoke leg (2E) or emits a NOT_RUN dry-run specification."""
    euw1 = ClusterClient(cfg, "euw1")
    return execute_smoke_gate(
        cfg=cfg,
        gate_key=GATE_KEY,
        gate_name=GATE_NAME,
        default_clusters=DEFAULT_CLUSTERS,
        leg_specs=LEG_SPECS,
        implemented_runners={"2E": lambda: _run_ab_benchmark_leg(euw1, cfg)},
        setup_fn=euw1.helm_upgrade_install,
    )
