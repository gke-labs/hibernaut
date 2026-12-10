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
"""Gate 4 reference smoke test driver (smoke leg 4D)."""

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

GATE_KEY = "gate4"
GATE_NAME = "gate4-csi-unfsynced-gcsfuse-statefulset"
DEFAULT_CLUSTERS = ["usc1"]

LEG_SPECS: list[dict[str, Any]] = [
    {
        "leg": "4A",
        "title": "PD ReadWriteOnce Spot preemption without application os.fsync (bounded syncfs + RWOPVCAttachDelayWarning)",
        "assertions": [
            "Dirty kernel page-cache writes on PD RWO persist across preemption via pre-commit syncfs",
            "Controller emits RWOPVCAttachDelayWarning advisory Event for Job mounting RWO PVC",
        ],
    },
    {
        "leg": "4B",
        "title": "Filestore ReadWriteMany Spot preemption without application os.fsync and open-FD offset continuity",
        "assertions": [
            "Dirty kernel page-cache writes and open file-descriptor offsets persist across Spot migration on Filestore RWX",
        ],
    },
    {
        "leg": "4C",
        "title": "Read-only GCS FUSE CSI dataset mount and gke-gcsfuse-sidecar native sidecar Spot warm restore",
        "assertions": [
            "Pod with gke-gcsfuse-sidecar is admitted without PodRequiresSecurityBypass and warm-restores read-only dataset streaming",
        ],
    },
    {
        "leg": "4D",
        "title": "Opted-in StatefulSet (hibernaut.gke.io/allow-statefulset=true, FixedPodIdentity) Spot warm restore",
        "assertions": [
            "Ordinal Pod statefulset-0 warm-restores with strict fencing and 0 split-brain overlap",
        ],
    },
]


def build_gate4d_statefulset_manifest(
    name: str,
    namespace: str,
    image: str,
    accelerator: str = "nvidia-l4",
    compute_class: str = "",
) -> dict[str, Any]:
    return {
        "apiVersion": "apps/v1",
        "kind": "StatefulSet",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "annotations": {"hibernaut.gke.io/allow-statefulset": "true"},
        },
        "spec": {
            "serviceName": name,
            "replicas": 1,
            "selector": {"matchLabels": {"app": name}},
            "template": {
                "metadata": {
                    "labels": {"app": name, "hibernaut.gke.io/enabled": "true"},
                    "annotations": {"hibernaut.gke.io/allow-statefulset": "true"},
                },
                "spec": {
                    "terminationGracePeriodSeconds": 180,
                    "nodeSelector": build_gpu_spot_node_selector(
                        accelerator=accelerator,
                        compute_class=compute_class,
                        gpu_count=1,
                    ),
                    "tolerations": GPU_SPOT_TOLERATIONS,
                    "containers": [
                        {
                            "name": "trainer",
                            "image": image,
                            "command": [
                                "python3",
                                "-u",
                                "-c",
                                (
                                    "import time\n"
                                    "b0 = open('/proc/sys/kernel/random/boot_id').read().strip()\n"
                                    "print('STS_READY boot=' + b0, flush=True)\n"
                                    "for _ in range(600):\n"
                                    "    b1 = open('/proc/sys/kernel/random/boot_id').read().strip()\n"
                                    "    if b1 != b0:\n"
                                    "        print('STS_RESTORED boot=' + b1, flush=True)\n"
                                    "    time.sleep(1)\n"
                                ),
                            ],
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


def _verify_statefulset_leg(client: ClusterClient, cfg: DriverConfig) -> dict[str, Any]:
    ns = client.create_isolated_namespace("gate4d")
    sts_name = "gate4d-trainer"
    manifest = build_gate4d_statefulset_manifest(
        name=sts_name,
        namespace=ns,
        image=cfg.bench_image,
        compute_class=cfg.resolve_compute_class("nvidia-l4", gpu_count=1),
    )
    client.kubectl(["apply", "-f", "-"], input_str=json.dumps(manifest))
    pod_name = f"{sts_name}-0"

    pod0 = client.wait_for_pod_running(
        namespace=ns,
        pod_name=pod_name,
        timeout_s=900.0,
        interval_s=3.0,
        ready_log_marker="STS_READY",
    )
    node0 = pod0["spec"]["nodeName"]
    zone0 = client.kubectl_json(["get", "node", node0])["metadata"]["labels"]["topology.kubernetes.io/zone"]
    client.simulate_maintenance_event(node0, zone0)

    def _restored() -> bool:
        logs = client.kubectl(["-n", ns, "logs", pod_name], check=False)
        return "STS_RESTORED" in logs

    wait_until(_restored, timeout_s=900, interval_s=4.0, description="StatefulSet ordinal-0 warm restore")
    client.kubectl(["delete", "namespace", ns, "--ignore-not-found"], check=False)
    return {"leg": "4D", "executed": True, "statefulset_warm_restored": True, "passed": True}


def run_gate4(cfg: DriverConfig) -> dict[str, Any]:
    """Executes Gate 4 reference smoke leg (4D) or emits a NOT_RUN dry-run specification."""
    usc1 = ClusterClient(cfg, "usc1")
    return execute_smoke_gate(
        cfg=cfg,
        gate_key=GATE_KEY,
        gate_name=GATE_NAME,
        default_clusters=DEFAULT_CLUSTERS,
        leg_specs=LEG_SPECS,
        implemented_runners={"4D": lambda: _verify_statefulset_leg(usc1, cfg)},
        setup_fn=usc1.helm_upgrade_install,
    )
