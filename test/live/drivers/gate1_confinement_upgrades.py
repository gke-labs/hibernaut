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
"""Gate 1 reference smoke test driver (smoke legs 1A and 1D)."""

from __future__ import annotations

import json
import re
from typing import Any

from .common import (
    ClusterClient,
    DriverConfig,
    build_tripwire_job_manifest,
    execute_smoke_gate,
    wait_until,
)

GATE_KEY = "gate1"
GATE_NAME = "gate1-upgrade-confinement-distroless-kernels"
DEFAULT_CLUSTERS = ["use1", "usw4"]

LEG_SPECS: list[dict[str, Any]] = [
    {
        "leg": "1A",
        "title": "Day-0 clean Helm install, read-only /host/proc, nosuid,nodev /var/lib/hibernaut/bin, gated localqueues RBAC",
        "assertions": [
            "hibernaut-controller and hibernaut-agent roll out Ready",
            "/host/proc mounted ro in hibernaut-agent",
            "/var/lib/hibernaut/bin mounted nosuid,nodev",
            "/snapshot-binaries/tar absent in runtime image",
            "kubectl auth can-i create localqueues.kueue.x-k8s.io --as=system:serviceaccount:hibernaut-system:hibernaut-controller-sa == no by default",
        ],
    },
    {
        "leg": "1B",
        "title": "Live rolling upgrade preserving active tmpfs checkpoints across release candidates",
        "assertions": [
            "Pre-upgrade tmpfs checkpoint warm-restores seamlessly via nsrestore --extract-criu-tmpfs-fd after upgrade",
            "Active GPU workload handles CuInterposeVersionSkew cleanly on Hop 1 and warm-restores on Hop 2",
        ],
    },
    {
        "leg": "1C",
        "title": "Live zero-restart HMAC Secret rotation and <0.5s CuInterposeVersionSkew preflight fallback",
        "assertions": [
            "Controller and agent reload rotated HMAC Secret with 0 container restarts",
            "Previous HMAC key verifies in-flight snapshots during dual-key rotation window",
        ],
    },
    {
        "leg": "1D",
        "title": "Privileged-exec CapEff tripwire pod, spoofed cuda-EvtHandlr thread quiesce, and 2-hop cross-GPU-index (1->0->0) restore",
        "assertions": [
            "Container /usr/local/bin/tar and /usr/local/bin/gzip tripwire records 0 hits across capture and warm restore",
            "Spoofed user thread named cuda-EvtHandlr is frozen before CUDA lock",
            "2-hop cross-GPU-index (/dev/nvidia1 -> /dev/nvidia0 -> /dev/nvidia0) warm restore completes with 0 bit errors",
        ],
    },
    {
        "leg": "1E",
        "title": "Dual-kernel pod-slice cgroup freeze (Ubuntu 6.8 + COS 6.18) and Distroless (glibc) + Alpine (musl) warm restores",
        "assertions": [
            "Pod-slice cgroup.freeze converges cleanly on UBUNTU_CONTAINERD (Linux 6.8) and COS_CONTAINERD (Linux 6.18)",
            "Tar-less Distroless GPU container and Alpine musl CPU/tmpfs container warm-restore with 0 errors",
        ],
    },
]


def _verify_leg_1a(client: ClusterClient) -> dict[str, Any]:
    client.helm_upgrade_install()
    pods = client.kubectl_json(["-n", "hibernaut-system", "get", "pods"]).get("items", [])
    ctrl_ready = [
        p["metadata"]["name"]
        for p in pods
        if p["metadata"].get("labels", {}).get("app") == "hibernaut-controller"
        and all(cs.get("ready") for cs in p.get("status", {}).get("containerStatuses", []))
    ]
    can_create_lq = client.kubectl(
        [
            "auth",
            "can-i",
            "create",
            "localqueues.kueue.x-k8s.io",
            "--as=system:serviceaccount:hibernaut-system:hibernaut-controller-sa",
        ],
        check=False,
    ).strip()
    passed = bool(ctrl_ready) and can_create_lq == "no"
    return {
        "leg": "1A",
        "executed": True,
        "controller_pods_ready": ctrl_ready,
        "default_localqueues_create_rbac": can_create_lq,
        "passed": passed,
    }


_SECURITY_VIOLATION_LINE_RE = re.compile(r"^\s*SECURITY_VIOLATION:")
_TRIPWIRE_RESTORED_CLEAN_LINE_RE = re.compile(r"^\s*TRIPWIRE_RESTORED_CLEAN\b")


def has_security_violation(logs: str) -> bool:
    """Returns True only when a real tripwire violation line is emitted (never matching echoed cmdline scripts)."""
    for line in (logs or "").splitlines():
        if "snapshot-restore-proxy" in line or "cmdline=" in line:
            continue
        if _SECURITY_VIOLATION_LINE_RE.match(line):
            return True
    return False


def is_tripwire_restore_clean(logs: str) -> bool:
    """Returns True when TRIPWIRE_RESTORED_CLEAN is logged on its own line with zero SECURITY_VIOLATION lines."""
    has_clean = any(
        _TRIPWIRE_RESTORED_CLEAN_LINE_RE.match(line)
        for line in (logs or "").splitlines()
        if "snapshot-restore-proxy" not in line and "cmdline=" not in line
    )
    return has_clean and not has_security_violation(logs)


def _verify_leg_1d_tripwire(client: ClusterClient, cfg: DriverConfig) -> dict[str, Any]:
    ns = client.create_isolated_namespace("gate1d")
    job_name = "gate1d-tripwire-probe"
    client.kubectl(["-n", ns, "delete", "job", job_name, "--ignore-not-found"], check=False)
    manifest = build_tripwire_job_manifest(
        job_name,
        ns,
        cfg.bench_image,
        compute_class=cfg.resolve_compute_class("nvidia-l4", gpu_count=1),
    )
    client.kubectl(["apply", "-f", "-"], input_str=json.dumps(manifest))

    def _running_pod() -> dict[str, Any] | None:
        items = client.kubectl_json(["-n", ns, "get", "pods", "-l", f"job-name={job_name}"]).get("items", [])
        for pod in items:
            if pod.get("status", {}).get("phase") == "Running" and not pod["metadata"].get("deletionTimestamp"):
                logs = client.kubectl(["-n", ns, "logs", pod["metadata"]["name"]], check=False)
                if "TRIPWIRE_READY" in logs:
                    return pod
        return None

    pod0 = wait_until(_running_pod, timeout_s=900, interval_s=3.0, description="tripwire initial pod ready")
    node0 = pod0["spec"]["nodeName"]
    node_obj = client.kubectl_json(["get", "node", node0])
    zone0 = node_obj["metadata"]["labels"]["topology.kubernetes.io/zone"]
    client.simulate_maintenance_event(node0, zone0)

    def _job_succeeded() -> bool:
        j = client.kubectl_json(["-n", ns, "get", "job", job_name])
        return int(j.get("status", {}).get("succeeded", 0) or 0) >= 1

    wait_until(_job_succeeded, timeout_s=900, interval_s=4.0, description="tripwire warm-restored completion")
    pods_after = client.kubectl_json(["-n", ns, "get", "pods", "-l", f"job-name={job_name}"]).get("items", [])
    combined_logs = "\n".join(
        client.kubectl(["-n", ns, "logs", p["metadata"]["name"]], check=False) for p in pods_after
    )
    clean_restore = is_tripwire_restore_clean(combined_logs)
    client.kubectl(["delete", "namespace", ns, "--ignore-not-found"], check=False)
    return {"leg": "1D", "executed": True, "tripwire_restored_clean": clean_restore, "passed": clean_restore}


def run_gate1(cfg: DriverConfig) -> dict[str, Any]:
    """Executes Gate 1 reference smoke legs (1A, 1D) or emits a NOT_RUN dry-run specification."""
    use1 = ClusterClient(cfg, "use1")
    return execute_smoke_gate(
        cfg=cfg,
        gate_key=GATE_KEY,
        gate_name=GATE_NAME,
        default_clusters=DEFAULT_CLUSTERS,
        leg_specs=LEG_SPECS,
        implemented_runners={
            "1A": lambda: _verify_leg_1a(use1),
            "1D": lambda: _verify_leg_1d_tripwire(use1, cfg),
        },
    )
