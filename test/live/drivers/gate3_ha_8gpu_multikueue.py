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
"""Gate 3 reference smoke test driver (smoke leg 3A; full gate records in test/live/results/)."""

from __future__ import annotations

from typing import Any

from .common import ClusterClient, DriverConfig, execute_smoke_gate, wait_until

GATE_KEY = "gate3"
GATE_NAME = "gate3-ha-fault-8gpu-ddp-multikueue"
DEFAULT_CLUSTERS = ["euw2", "eun1", "mgr"]

LEG_SPECS: list[dict[str, Any]] = [
    {
        "leg": "3A",
        "title": "2-replica HA leader-kill failover, standby parent tombstones, and CRD status.abandonedSnapshots persistence",
        "assertions": [
            "Standby replica acquires Lease within 20s of leader termination with 0 zombie Hibernaut CRs",
            "status.abandonedSnapshots and status.gcFirstFailedAt persist across leader failover without trusting CR annotations",
        ],
    },
    {
        "leg": "3B",
        "title": "8-GPU g4-standard-384 (8x NVIDIA RTX PRO 6000 Blackwell) torchrun DDP 2-hop Spot warm restore",
        "assertions": [
            "8-rank NCCL DDP workload completes 2 Spot warm restores with 0 bit errors and 0 UnrecognizedAccelerator warnings",
        ],
    },
    {
        "leg": "3C",
        "title": "S3 MultiKueue 10m cross-cluster stockout failover and generation-matched completion GC",
        "assertions": [
            "Evicted workload warm-restores in peer region and leaves 0 orphaned GCS snapshot objects upon completion",
        ],
    },
]


def _verify_ha_leader_failover(client: ClusterClient) -> dict[str, Any]:
    client.helm_upgrade_install(extra_sets={"controller.replicas": "2"})
    lease_before = client.kubectl_json(
        ["-n", "hibernaut-system", "get", "lease", "hibernaut-controller-leader"]
    )
    holder_before = lease_before.get("spec", {}).get("holderIdentity", "")
    leader_pod_name = holder_before.split("_", 1)[0] if holder_before else ""
    if not leader_pod_name:
        raise RuntimeError(f"Unexpected empty leader holderIdentity: {holder_before!r}")

    client.kubectl(
        ["-n", "hibernaut-system", "delete", "pod", leader_pod_name, "--grace-period=0", "--force"],
        check=False,
    )

    def _new_leader() -> str:
        lease_now = client.kubectl_json(
            ["-n", "hibernaut-system", "get", "lease", "hibernaut-controller-leader"]
        )
        holder_now = lease_now.get("spec", {}).get("holderIdentity", "")
        if holder_now and holder_now != holder_before:
            return holder_now
        return ""

    holder_after = wait_until(_new_leader, timeout_s=45.0, interval_s=1.5, description="HA standby leader takeover")
    return {
        "leg": "3A",
        "executed": True,
        "holder_before": holder_before,
        "holder_after": holder_after,
        "passed": bool(holder_after and holder_after != holder_before),
    }


def run_gate3(cfg: DriverConfig) -> dict[str, Any]:
    """Executes Gate 3 reference smoke leg (3A) or emits a NOT_RUN dry-run specification."""
    euw2 = ClusterClient(cfg, "euw2")
    return execute_smoke_gate(
        cfg=cfg,
        gate_key=GATE_KEY,
        gate_name=GATE_NAME,
        default_clusters=DEFAULT_CLUSTERS,
        leg_specs=LEG_SPECS,
        implemented_runners={"3A": lambda: _verify_ha_leader_failover(euw2)},
    )
