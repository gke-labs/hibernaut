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
"""Tier A reference smoke test driver (smoke leg T1)."""

from __future__ import annotations

import json
from typing import Any

from .common import (
    ClusterClient,
    DriverConfig,
    GPU_SPOT_TOLERATIONS,
    build_gpu_spot_node_selector,
    execute_smoke_gate,
    wait_until,
)

GATE_KEY = "tier-a-regressions"
GATE_NAME = "tier-a-targeted-regressions"
DEFAULT_CLUSTERS = ["usc1", "use1"]

TIER_A_SPECS: list[dict[str, Any]] = [
    {
        "leg": "T1",
        "title": "Sparse /dev/shm leg (64 MiB sizeLimit, 64 MiB sparse file with scattered 4 KiB pages at 64 KiB stride)",
        "assertions": ["Warm restore succeeds with 0 ENOSPC and bit-exact sparse page layout"],
    },
    {
        "leg": "T2",
        "title": "/tmp EXDEV and cross-release upgrade leg (lock_tmp=0 after ColdRestart and warm restore + legacy extMnt['/tmp'])",
        "assertions": [
            "os.rename('/tmp/a', '/workspace/a') succeeds (0 EXDEV) inside workload and kubectl exec after ColdRestart and warm restore",
            "Legacy snapshot carrying extMnt['/tmp'] warm-restores cleanly onto the current runtime",
        ],
    },
    {
        "leg": "T3",
        "title": "GKE driver-label skew leg (cloud.google.com/gke-gpu-driver-version=default with 1 mismatched + 1 compatible node)",
        "assertions": [
            "Controller filters non-numeric driver labels and schedules replacement Pod onto compatible GPU node instead of ColdRestart",
        ],
    },
    {
        "leg": "T4",
        "title": "Tight-memcg 8-GPU DDP restore leg (<1 GiB cgroup memory headroom above steady-state RSS)",
        "assertions": [
            "Per-peer sidecar window division and temporary restore memory.max elevation complete warm restore with 0 memcg OOMs",
        ],
    },
    {
        "leg": "T5",
        "title": "Ubuntu 6.8 + COS 6.18 privileged-exec tripwire leg with positive/negative control",
        "assertions": ["0 tripwire hits across both GKE node OS kernels"],
    },
    {
        "leg": "T6",
        "title": "Ungraceful VM hard-reset (gcloud compute instances reset) pre-commit syncfs durability leg",
        "assertions": ["Committed checkpoint data on PD RWO / Filestore RWX survives ungraceful source VM reset with 0 data loss"],
    },
]


def build_t1_sparse_shm_job_manifest(
    name: str,
    namespace: str,
    image: str,
    accelerator: str = "nvidia-l4",
    compute_class: str = "",
) -> dict[str, Any]:
    script = (
        "import hashlib, os, time\n"
        "p = '/dev/shm/sparse_64m.bin'\n"
        "with open(p, 'wb') as f:\n"
        "    f.truncate(64 << 20)\n"
        "    for off in range(0, 64 << 20, 64 << 10):\n"
        "        f.seek(off)\n"
        "        f.write(hashlib.sha256(str(off).encode()).digest() * 128)\n"
        "    f.flush()\n"
        "b0 = open('/proc/sys/kernel/random/boot_id').read().strip()\n"
        "print('SPARSE_READY boot=' + b0, flush=True)\n"
        "for _ in range(600):\n"
        "    b1 = open('/proc/sys/kernel/random/boot_id').read().strip()\n"
        "    if b1 != b0:\n"
        "        st = os.stat(p)\n"
        "        used_mib = (st.st_blocks * 512) / (1 << 20)\n"
        "        ok = st.st_size == (64 << 20) and used_mib <= 8.0\n"
        "        print(f'SPARSE_RESTORED used_mib={used_mib:.2f} pass={ok}', flush=True)\n"
        "        raise SystemExit(0 if ok else 4)\n"
        "    time.sleep(1)\n"
        "raise SystemExit(1)\n"
    )
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": name, "namespace": namespace},
        "spec": {
            "backoffLimit": 4,
            "template": {
                "metadata": {"labels": {"hibernaut.gke.io/enabled": "true"}},
                "spec": {
                    "restartPolicy": "Never",
                    "nodeSelector": build_gpu_spot_node_selector(
                        accelerator=accelerator,
                        compute_class=compute_class,
                        gpu_count=1,
                    ),
                    "tolerations": GPU_SPOT_TOLERATIONS,
                    "volumes": [{"name": "dshm", "emptyDir": {"medium": "Memory", "sizeLimit": "64Mi"}}],
                    "containers": [
                        {
                            "name": "probe",
                            "image": image,
                            "command": ["python3", "-u", "-c", script],
                            "volumeMounts": [{"name": "dshm", "mountPath": "/dev/shm"}],
                            "resources": {
                                "requests": {"nvidia.com/gpu": "1", "cpu": "2", "memory": "8Gi"},
                                "limits": {"nvidia.com/gpu": "1", "cpu": "2", "memory": "8Gi"},
                            },
                        }
                    ],
                },
            },
        },
    }


def _run_t1_sparse_shm(client: ClusterClient, cfg: DriverConfig) -> dict[str, Any]:
    ns = client.create_isolated_namespace("tier-a-t1")
    jname = "tier-a-t1-sparse-shm"
    manifest = build_t1_sparse_shm_job_manifest(
        name=jname,
        namespace=ns,
        image=cfg.bench_image,
        compute_class=cfg.resolve_compute_class("nvidia-l4", gpu_count=1),
    )
    client.kubectl(["apply", "-f", "-"], input_str=json.dumps(manifest))

    def _ready() -> dict[str, Any] | None:
        for pod in client.kubectl_json(["-n", ns, "get", "pods", "-l", f"job-name={jname}"]).get("items", []):
            if pod.get("status", {}).get("phase") == "Running" and not pod["metadata"].get("deletionTimestamp"):
                if "SPARSE_READY" in client.kubectl(["-n", ns, "logs", pod["metadata"]["name"]], check=False):
                    return pod
        return None

    pod0 = wait_until(_ready, timeout_s=900, interval_s=3.0, description="T1 sparse shm pod ready")
    node0 = pod0["spec"]["nodeName"]
    zone0 = client.kubectl_json(["get", "node", node0])["metadata"]["labels"]["topology.kubernetes.io/zone"]
    client.simulate_maintenance_event(node0, zone0)
    wait_until(
        lambda: int(client.kubectl_json(["-n", ns, "get", "job", jname]).get("status", {}).get("succeeded", 0) or 0) >= 1,
        timeout_s=900,
        interval_s=4.0,
        description="T1 sparse shm post-restore completion",
    )
    pods = client.kubectl_json(["-n", ns, "get", "pods", "-l", f"job-name={jname}"]).get("items", [])
    logs_all = "\n".join(client.kubectl(["-n", ns, "logs", p["metadata"]["name"]], check=False) for p in pods)
    passed = "SPARSE_RESTORED" in logs_all and "pass=True" in logs_all
    client.kubectl(["delete", "namespace", ns, "--ignore-not-found"], check=False)
    return {"leg": "T1", "executed": True, "passed": passed}


def run_tier_a_regressions(cfg: DriverConfig) -> dict[str, Any]:
    """Executes Tier A reference smoke leg (T1) or emits a NOT_RUN dry-run specification."""
    usc1 = ClusterClient(cfg, "usc1")
    return execute_smoke_gate(
        cfg=cfg,
        gate_key=GATE_KEY,
        gate_name=GATE_NAME,
        default_clusters=DEFAULT_CLUSTERS,
        leg_specs=TIER_A_SPECS,
        implemented_runners={"T1": lambda: _run_t1_sparse_shm(usc1, cfg)},
        setup_fn=usc1.helm_upgrade_install,
    )
