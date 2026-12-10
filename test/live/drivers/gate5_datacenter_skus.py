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
"""Gate 5 reference smoke test driver: Multi-SKU Datacenter Accelerators (smoke legs 5A and 5B)."""

from __future__ import annotations

import json
from typing import Any

from .common import (
    BIT_EXACT_TRAINER_PY,
    ClusterClient,
    DriverConfig,
    GPU_SPOT_TOLERATIONS,
    build_gpu_spot_node_selector,
    execute_smoke_gate,
    parse_step_progress,
    wait_until,
)

GATE_KEY = "gate5"
GATE_NAME = "gate5-multi-sku-datacenter-accelerators"
DEFAULT_CLUSTERS = ["usc1"]

SKU_LEGS: list[dict[str, Any]] = [
    {
        "leg": "5A",
        "tag": "gate5a_a100_80gb",
        "job": "gate5a-a100-80gb-bench",
        "accelerator": "nvidia-a100-80gb",
        "title": "NVIDIA A100-80GB (a2-ultragpu-1g) live GCE Spot warm restore (8 GiB VRAM + 4 GiB RAM + 64 MiB /dev/shm)",
        "assertions": [
            "pauseNvmlCollectors=auto pauses dcgm/nvml collectors cleanly with 0 Xid errors",
            "Bit-exact 8 GiB VRAM + 4 GiB host RAM + 64 MiB /dev/shm verification passes with 0 bit errors",
        ],
    },
    {
        "leg": "5B",
        "tag": "gate5b_h100_80gb",
        "job": "gate5b-h100-80gb-bench",
        "accelerator": "nvidia-h100-80gb",
        "title": "NVIDIA H100-80GB (a3-highgpu-1g) live GCE Spot warm restore (8 GiB VRAM + 4 GiB RAM + 64 MiB /dev/shm)",
        "assertions": [
            "Bit-exact 8 GiB VRAM + 4 GiB host RAM + 64 MiB /dev/shm verification passes with 0 bit errors",
        ],
    },
]


def build_single_sku_job_manifest(
    namespace: str,
    image: str,
    spec: dict[str, Any],
    gpu_count: int = 1,
    compute_class: str = "",
) -> dict[str, Any]:
    jname = spec["job"]
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": jname, "namespace": namespace, "labels": {"hibernaut.gke.io/enabled": "true"}},
        "spec": {
            "backoffLimit": 4,
            "template": {
                "metadata": {"labels": {"hibernaut.gke.io/enabled": "true"}},
                "spec": {
                    "restartPolicy": "Never",
                    "terminationGracePeriodSeconds": 180,
                    "nodeSelector": build_gpu_spot_node_selector(
                        accelerator=spec["accelerator"],
                        compute_class=compute_class,
                        gpu_count=gpu_count,
                    ),
                    "tolerations": GPU_SPOT_TOLERATIONS,
                    "volumes": [{"name": "dshm", "emptyDir": {"medium": "Memory", "sizeLimit": "512Mi"}}],
                    "containers": [
                        {
                            "name": "trainer",
                            "image": image,
                            "command": ["python3", "-u", "-c", BIT_EXACT_TRAINER_PY],
                            "env": [
                                {"name": "GATE_TAG", "value": spec["tag"]},
                                {"name": "TOTAL_STEPS", "value": "36"},
                                {"name": "STEP_SLEEP", "value": "1.5"},
                            ],
                            "volumeMounts": [{"name": "dshm", "mountPath": "/dev/shm"}],
                            "resources": {
                                "requests": {
                                    "nvidia.com/gpu": str(gpu_count),
                                    "cpu": str(max(6, gpu_count * 4)),
                                    "memory": f"{max(24, gpu_count * 16)}Gi",
                                },
                                "limits": {
                                    "nvidia.com/gpu": str(gpu_count),
                                    "cpu": str(max(10, gpu_count * 6)),
                                    "memory": f"{max(32, gpu_count * 20)}Gi",
                                },
                            },
                        }
                    ],
                },
            },
        },
    }


def run_single_sku_leg(
    client: ClusterClient,
    cfg: DriverConfig,
    spec: dict[str, Any],
    gpu_count: int = 1,
) -> dict[str, Any]:
    ns = client.create_isolated_namespace(f"sku-{spec['leg'].lower()}")
    jname = spec["job"]
    client.kubectl(["-n", ns, "delete", "job", jname, "--ignore-not-found"], check=False)
    manifest = build_single_sku_job_manifest(
        namespace=ns,
        image=cfg.bench_image,
        spec=spec,
        gpu_count=gpu_count,
        compute_class=cfg.resolve_compute_class(
            spec["accelerator"],
            gpu_count=gpu_count,
            spec_compute_class=str(spec.get("compute_class", "")),
        ),
    )
    client.kubectl(["apply", "-f", "-"], input_str=json.dumps(manifest))

    def _step_10_pod() -> dict[str, Any] | None:
        for pod in client.kubectl_json(["-n", ns, "get", "pods", "-l", f"job-name={jname}"]).get("items", []):
            if pod.get("status", {}).get("phase") == "Running" and not pod["metadata"].get("deletionTimestamp"):
                logs = client.kubectl(["-n", ns, "logs", pod["metadata"]["name"]], check=False)
                if parse_step_progress(logs) >= 10:
                    return pod
        return None

    pod0 = wait_until(_step_10_pod, timeout_s=1200, interval_s=3.0, description=f"{jname} step >= 10")
    node0 = pod0["spec"]["nodeName"]
    node0_obj = client.kubectl_json(["get", "node", node0])
    zone0 = node0_obj["metadata"]["labels"]["topology.kubernetes.io/zone"]
    boot0 = node0_obj.get("status", {}).get("nodeInfo", {}).get("bootID", "")
    pool_nodes = [
        n["metadata"]["name"]
        for n in client.kubectl_json(
            ["get", "nodes", "-l", f"cloud.google.com/gke-accelerator={spec['accelerator']}"]
        ).get("items", [])
    ]
    client.simulate_maintenance_event(node0, zone0)

    def _completed() -> bool:
        job = client.kubectl_json(["-n", ns, "get", "job", jname])
        return int(job.get("status", {}).get("succeeded", 0) or 0) >= 1

    wait_until(_completed, timeout_s=1200, interval_s=5.0, description=f"{jname} post-restore completion")
    pods = client.kubectl_json(["-n", ns, "get", "pods", "-l", f"job-name={jname}"]).get("items", [])
    succ_pods = [p for p in pods if p.get("status", {}).get("phase") == "Succeeded"]
    target_pod = succ_pods[-1] if succ_pods else pods[-1]
    node1 = target_pod.get("spec", {}).get("nodeName", "")
    boot1 = ""
    if node1:
        node1_obj = client.kubectl_json(["get", "node", node1])
        boot1 = node1_obj.get("status", {}).get("nodeInfo", {}).get("bootID", "")
    hb_items = client.kubectl_json(["-n", ns, "get", "hibernauts"]).get("items", [])
    hb_status = hb_items[0].get("status", {}) if hb_items else {}
    logs_all = "\n".join(client.kubectl(["-n", ns, "logs", p["metadata"]["name"]], check=False) for p in pods)
    passed = "bit_errors=0 pass=True" in logs_all
    client.kubectl(["delete", "namespace", ns, "--ignore-not-found"], check=False)
    return {
        "leg": spec["leg"],
        "executed": True,
        "accelerator": spec["accelerator"],
        "gpu_count": gpu_count,
        "pool_nodes": len(pool_nodes),
        "source_node": node0,
        "target_node": node1,
        "distinct_node": bool(node0 and node1 and node0 != node1),
        "different_boot_id": bool(boot0 and boot1 and boot0 != boot1),
        "last_capture_duration": hb_status.get("lastCaptureDuration", ""),
        "last_restore_duration": hb_status.get("lastRestoreDuration", ""),
        "passed": passed,
    }


def run_gate5(cfg: DriverConfig) -> dict[str, Any]:
    """Executes Gate 5 reference smoke legs (5A, 5B) or emits a NOT_RUN dry-run specification."""
    usc1 = ClusterClient(cfg, "usc1")
    runners = {
        spec["leg"]: (lambda s=spec: run_single_sku_leg(usc1, cfg, s, gpu_count=1))
        for spec in SKU_LEGS
    }
    return execute_smoke_gate(
        cfg=cfg,
        gate_key=GATE_KEY,
        gate_name=GATE_NAME,
        default_clusters=DEFAULT_CLUSTERS,
        leg_specs=SKU_LEGS,
        implemented_runners=runners,
        setup_fn=usc1.helm_upgrade_install,
    )
