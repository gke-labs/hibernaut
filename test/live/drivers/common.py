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
"""Shared parameterized helpers for GKE Hibernaut reference live smoke test drivers.

Note: The modules under `test/live/drivers/` are parameterized reference smoke tests
covering representative live cluster legs.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import json
import os
import pathlib
import re
import subprocess
import time
from typing import Any, Callable

REPO_ROOT = pathlib.Path(__file__).resolve().parents[3]
CHART_DIR = REPO_ROOT / "deploy" / "charts" / "gke-hibernaut"
CRD_PATH = CHART_DIR / "crds" / "hibernauts.yaml"
VALUES_PATH = CHART_DIR / "values.yaml"
SETUP_TESTER_NS_SCRIPT = REPO_ROOT / "hack" / "setup-tester-namespace.sh"

_VALUES_DIGEST_RE = re.compile(r'^\s*digest:\s*["\']?(sha256:[0-9a-f]{64})["\']?\s*$')


def _load_expected_runtime_digest() -> str:
    """Loads the expected runtime image digest from env or deploy/charts/gke-hibernaut/values.yaml."""
    env_digest = os.environ.get("HIBERNAUT_EXPECTED_DIGEST", "").strip()
    if env_digest:
        return env_digest
    if VALUES_PATH.is_file():
        for line in VALUES_PATH.read_text(encoding="utf-8").splitlines():
            match = _VALUES_DIGEST_RE.match(line)
            if match:
                return match.group(1)
    return ""


EXPECTED_RUNTIME_DIGEST: str = _load_expected_runtime_digest()

GPU_SPOT_TOLERATIONS: list[dict[str, str]] = [
    {"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule"},
    {"key": "cloud.google.com/gke-spot", "operator": "Exists", "effect": "NoSchedule"},
    {"key": "cloud.google.com/gke-flex-start", "operator": "Exists"},
    {"key": "cloud.google.com/gke-queued", "operator": "Exists"},
]

ACCELERATOR_TO_COMPUTE_CLASS: dict[str, str] = {
    "nvidia-l4": "hibernaut-spot-l4",
    "nvidia-rtx-pro-6000": "hibernaut-spot-rtx-pro-6000",
    "nvidia-tesla-a100": "hibernaut-spot-a100",
    "nvidia-a100-80gb": "hibernaut-spot-a100-80gb",
    "nvidia-h100-80gb": "hibernaut-spot-h100",
    "nvidia-h100-mega-80gb": "hibernaut-spot-h100-mega",
    "nvidia-h200-141gb": "hibernaut-spot-h200",
    "nvidia-b200": "hibernaut-spot-b200",
}


def default_compute_class_for_accelerator(accelerator: str, gpu_count: int = 1) -> str:
    """Maps a GKE GPU accelerator identifier (and GPU count) to its turnkey Hibernaut ComputeClass."""
    accel = (accelerator or "").strip()
    if accel == "nvidia-tesla-a100" and int(gpu_count) >= 16:
        return "hibernaut-spot-a100-mega"
    return ACCELERATOR_TO_COMPUTE_CLASS.get(accel, "")


def build_gpu_spot_node_selector(
    accelerator: str = "nvidia-l4",
    compute_class: str = "",
    gpu_count: int = 1,
) -> dict[str, str]:
    """Builds a GKE GPU Spot nodeSelector supporting native cloud.google.com/compute-class selection.

    When compute_class is provided (explicit name, or "auto" to map accelerator via
    ACCELERATOR_TO_COMPUTE_CLASS), emits strictly {"cloud.google.com/compute-class": <name>}
    so Pods schedule natively on NAP-disabled ComputeClass fleets. Otherwise falls back to
    legacy gke-accelerator + gke-spot selectors.
    """
    cc = (compute_class or "").strip()
    if not cc:
        cc = os.environ.get("HIBERNAUT_COMPUTE_CLASS", "").strip()
    if cc.lower() == "auto":
        cc = default_compute_class_for_accelerator(accelerator, gpu_count=gpu_count)
    if cc:
        return {"cloud.google.com/compute-class": cc}
    return {
        "cloud.google.com/gke-accelerator": accelerator,
        "cloud.google.com/gke-spot": "true",
    }

WORKER_REGIONS: dict[str, str] = {
    "usc1": "us-central1",
    "use1": "us-east1",
    "use5": "us-east5",
    "use7": "us-east7",
    "uss1": "us-south1",
    "usw2": "us-west2",
    "usw4": "us-west4",
    "euw1": "europe-west1",
    "euw2": "europe-west2",
    "euw4": "europe-west4",
    "eun1": "europe-north1",
    "ase1": "asia-southeast1",
    "mgr": "us-central1",
}

BIT_EXACT_TRAINER_PY = r"""
import hashlib, os, random, sys, time
import torch

TAG = os.environ["GATE_TAG"]
TOTAL_STEPS = int(os.environ.get("TOTAL_STEPS", "36"))
STEP_SLEEP = float(os.environ.get("STEP_SLEEP", "1.5"))
SEED = int(os.environ.get("SEED", "20261115"))
VRAM_GIB = int(os.environ.get("VRAM_GIB", "8"))
HOST_GIB = int(os.environ.get("HOST_GIB", "4"))
SHM_MIB = int(os.environ.get("SHM_MIB", "64"))

def boot_id():
    with open("/proc/sys/kernel/random/boot_id", encoding="utf-8") as fh:
        return fh.read().strip()

torch.backends.cuda.matmul.allow_tf32 = False
torch.manual_seed(SEED)
local_rank = int(os.environ.get("LOCAL_RANK", "0"))
dev = torch.device(f"cuda:{local_rank}")

n_gpu = (VRAM_GIB << 30) // 8
mul = 2685821657736338717
gpu_buf = torch.arange(n_gpu, device=dev, dtype=torch.int64) * mul + SEED + local_rank
torch.cuda.synchronize()

n_host = (HOST_GIB << 30) // 8
host_buf = torch.arange(n_host, dtype=torch.int64, device="cpu") + SEED + local_rank

shm_path = f"/dev/shm/{TAG}_rank{local_rank}.bin"
shm_blocks = max(1, SHM_MIB // 4)
shm_blk_bytes = 4 << 20
shm_hashes = []
with open(shm_path, "wb") as sf:
    for b_idx in range(shm_blocks):
        blk = random.Random((SEED << 16) ^ (local_rank << 8) ^ b_idx).randbytes(shm_blk_bytes)
        shm_hashes.append(hashlib.sha256(blk).hexdigest())
        sf.write(blk)
    sf.flush()

def verify_state(cum_delta):
    vram_bad = 0
    slice_elems = min(n_gpu, 1 << 26)
    for g0 in range(0, n_gpu, slice_elems):
        g1 = min(n_gpu, g0 + slice_elems)
        exp_g = torch.arange(g0, g1, device=dev, dtype=torch.int64) * mul + SEED + local_rank + cum_delta
        vram_bad += int((gpu_buf[g0:g1] != exp_g).sum().item())
    host_bad = int((host_buf != (torch.arange(n_host, dtype=torch.int64) + SEED + local_rank + cum_delta)).sum().item())
    shm_bad = 0
    with open(shm_path, "rb") as sf:
        for b_idx in range(shm_blocks):
            blk = sf.read(shm_blk_bytes)
            if len(blk) != shm_blk_bytes or hashlib.sha256(blk).hexdigest() != shm_hashes[b_idx]:
                shm_bad += 1
    return vram_bad, host_bad, shm_bad

b0 = boot_id()
print(f"[{TAG}] START rank={local_rank} pid={os.getpid()} boot={b0[:12]}", flush=True)
cum_delta = 0
last_boot = b0
restores = 0

for step in range(1, TOTAL_STEPS + 1):
    delta = step * 104729 + 17
    cum_delta += delta
    gpu_buf.add_(delta)
    host_buf.add_(delta)
    torch.cuda.synchronize()
    vram_bad, host_bad, shm_bad = verify_state(cum_delta)
    cur_boot = boot_id()
    if cur_boot != last_boot:
        restores += 1
        print(f"[{TAG}] RESTORE_DETECTED rank={local_rank} step={step} restores={restores} prev_boot={last_boot[:12]} boot={cur_boot[:12]}", flush=True)
        last_boot = cur_boot
    if vram_bad or host_bad or shm_bad:
        print(f"[{TAG}] INTEGRITY_FAILURE step={step} vram_bad={vram_bad} host_bad={host_bad} shm_bad={shm_bad}", flush=True)
        os._exit(5)
    print(f"[STEP={step}] rank={local_rank} restores={restores} boot={cur_boot[:12]}", flush=True)
    if step < TOTAL_STEPS:
        time.sleep(STEP_SLEEP)

print(f"[{TAG}] FINAL rank={local_rank} steps={TOTAL_STEPS} restores={restores} bit_errors=0 pass={restores >= 1}", flush=True)
sys.exit(0 if restores >= 1 else 3)
"""


def now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def build_tripwire_job_manifest(
    name: str,
    namespace: str,
    image: str,
    gpu_count: int = 1,
    accelerator: str = "nvidia-l4",
    compute_class: str = "",
) -> dict[str, Any]:
    """Builds the privileged-execution CapEff tripwire Job manifest.

    The container plants wrapper scripts at /usr/local/bin/tar and /usr/local/bin/gzip
    that inspect /proc/self/status CapEff. If CRIU ever executes container binaries
    with host capabilities during checkpoint or restore, a tripwire marker is written
    and the workload exits non-zero.
    """
    script = (
        "set -eu\n"
        "mkdir -p /usr/local/bin /dev/shm/tripwire\n"
        "cat <<'EOF' > /usr/local/bin/tar\n"
        "#!/bin/sh\n"
        "CAP=$(awk '/^CapEff:/{print $2}' /proc/self/status 2>/dev/null || echo 0)\n"
        "echo \"TRIPWIRE_EXEC bin=tar cap_eff=${CAP} pid=$$\" >> /dev/shm/tripwire/hits.log\n"
        "exit 97\n"
        "EOF\n"
        "cp /usr/local/bin/tar /usr/local/bin/gzip\n"
        "chmod 0755 /usr/local/bin/tar /usr/local/bin/gzip\n"
        "dd if=/dev/urandom of=/dev/shm/tripwire/payload.bin bs=1M count=8 status=none\n"
        "SHA0=$(sha256sum /dev/shm/tripwire/payload.bin | awk '{print $1}')\n"
        "BOOT0=$(cat /proc/sys/kernel/random/boot_id)\n"
        "echo \"TRIPWIRE_READY boot_id=${BOOT0} sha256=${SHA0}\"\n"
        "i=0\n"
        "while [ \"$i\" -lt 600 ]; do\n"
        "  if [ -f /dev/shm/tripwire/hits.log ]; then\n"
        "    echo \"SECURITY_VIOLATION: $(cat /dev/shm/tripwire/hits.log)\"\n"
        "    exit 42\n"
        "  fi\n"
        "  BOOT_NOW=$(cat /proc/sys/kernel/random/boot_id)\n"
        "  if [ \"${BOOT_NOW}\" != \"${BOOT0}\" ]; then\n"
        "    SHA_NOW=$(sha256sum /dev/shm/tripwire/payload.bin | awk '{print $1}')\n"
        "    [ \"${SHA_NOW}\" = \"${SHA0}\" ] || { echo 'SHM_CORRUPTION'; exit 43; }\n"
        "    echo \"TRIPWIRE_RESTORED_CLEAN boot_id=${BOOT_NOW} sha256=${SHA_NOW} hits=0\"\n"
        "    exit 0\n"
        "  fi\n"
        "  i=$((i + 1))\n"
        "  sleep 1\n"
        "done\n"
        "echo 'TIMEOUT_WAITING_FOR_RESTORE'\n"
        "exit 1\n"
    )
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": name, "namespace": namespace},
        "spec": {
            "backoffLimit": 4,
            "template": {
                "metadata": {
                    "labels": {"hibernaut.gke.io/enabled": "true"},
                },
                "spec": {
                    "restartPolicy": "Never",
                    "nodeSelector": build_gpu_spot_node_selector(
                        accelerator=accelerator,
                        compute_class=compute_class,
                        gpu_count=gpu_count,
                    ),
                    "tolerations": GPU_SPOT_TOLERATIONS,
                    "containers": [
                        {
                            "name": "trainer",
                            "image": image,
                            "command": ["/bin/sh", "-c", script],
                            "resources": {
                                "limits": {"nvidia.com/gpu": str(gpu_count), "memory": "8Gi", "cpu": "2"},
                                "requests": {"nvidia.com/gpu": str(gpu_count), "memory": "8Gi", "cpu": "2"},
                            },
                        }
                    ],
                },
            },
        },
    }


def build_cuinterpose_ab_job_manifest(
    name: str,
    namespace: str,
    image: str,
    enable_hibernaut: bool,
    steps: int = 500,
    warmup_steps: int = 25,
    accelerator: str = "nvidia-l4",
    compute_class: str = "",
) -> dict[str, Any]:
    """Builds the 500-step steady-state PyTorch GPU training A/B throughput benchmark Job."""
    bench_py = (
        "import json, os, time, torch\n"
        "import torch.nn as nn\n"
        "torch.manual_seed(20261114)\n"
        "dev = torch.device('cuda:0')\n"
        "ld_preload = os.environ.get('LD_PRELOAD', '')\n"
        "dim, batch, layers = 4096, 128, 8\n"
        "model = nn.Sequential(*[nn.Sequential(nn.Linear(dim, dim, bias=False), nn.GELU()) for _ in range(layers)]).to(dev, dtype=torch.bfloat16)\n"
        "opt = torch.optim.AdamW(model.parameters(), lr=1e-4)\n"
        "x = torch.randn(batch, dim, device=dev, dtype=torch.bfloat16)\n"
        "target = torch.randn(batch, dim, device=dev, dtype=torch.bfloat16)\n"
        f"warmup, steps = {int(warmup_steps)}, {int(steps)}\n"
        "for _ in range(warmup):\n"
        "    opt.zero_grad(set_to_none=True)\n"
        "    loss = nn.functional.mse_loss(model(x), target)\n"
        "    loss.backward()\n"
        "    opt.step()\n"
        "torch.cuda.synchronize()\n"
        "lat_ms = []\n"
        "t0 = time.perf_counter()\n"
        "for _ in range(steps):\n"
        "    s0 = time.perf_counter()\n"
        "    opt.zero_grad(set_to_none=True)\n"
        "    loss = nn.functional.mse_loss(model(x), target)\n"
        "    loss.backward()\n"
        "    opt.step()\n"
        "    torch.cuda.synchronize()\n"
        "    lat_ms.append((time.perf_counter() - s0) * 1000.0)\n"
        "wall_s = time.perf_counter() - t0\n"
        "lat_ms.sort()\n"
        "out = {\n"
        "    'hibernaut_enabled': bool(ld_preload),\n"
        "    'ld_preload_present': 'libcuinterpose.so' in ld_preload,\n"
        "    'steps': steps,\n"
        "    'warmup_steps': warmup,\n"
        "    'wall_seconds': round(wall_s, 4),\n"
        "    'steps_per_sec': round(steps / wall_s, 4),\n"
        "    'mean_step_ms': round(sum(lat_ms) / len(lat_ms), 4),\n"
        "    'p50_step_ms': round(lat_ms[len(lat_ms) // 2], 4),\n"
        "    'p99_step_ms': round(lat_ms[int(len(lat_ms) * 0.99)], 4),\n"
        "    'final_loss': round(float(loss.item()), 6),\n"
        "}\n"
        "print('CUINTERPOSE_AB_RESULT ' + json.dumps(out), flush=True)\n"
    )
    labels = {"app": name}
    if enable_hibernaut:
        labels["hibernaut.gke.io/enabled"] = "true"
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": name, "namespace": namespace},
        "spec": {
            "backoffLimit": 1,
            "template": {
                "metadata": {"labels": labels},
                "spec": {
                    "restartPolicy": "Never",
                    "nodeSelector": build_gpu_spot_node_selector(
                        accelerator=accelerator,
                        compute_class=compute_class,
                        gpu_count=1,
                    ),
                    "tolerations": GPU_SPOT_TOLERATIONS,
                    "containers": [
                        {
                            "name": "bench",
                            "image": image,
                            "command": ["python3", "-u", "-c", bench_py],
                            "resources": {
                                "limits": {"nvidia.com/gpu": "1", "memory": "16Gi", "cpu": "4"},
                                "requests": {"nvidia.com/gpu": "1", "memory": "16Gi", "cpu": "4"},
                            },
                        }
                    ],
                },
            },
        },
    }


@dataclasses.dataclass
class DriverConfig:
    """Parameterized runtime configuration passed to every reference smoke test driver."""

    project: str
    cluster_prefix: str
    bucket_prefix: str
    image: str
    bench_image: str
    results_dir: pathlib.Path
    kubeconfig_dir: pathlib.Path = pathlib.Path("/tmp/hibernaut-kubeconfigs")
    node_service_account: str = dataclasses.field(
        default_factory=lambda: os.environ.get("HIBERNAUT_NODE_SA", "")
    )
    tester_email: str = dataclasses.field(
        default_factory=lambda: os.environ.get("HIBERNAUT_TESTER_EMAIL", "evaluator@example.com")
    )
    extra_project_numbers: tuple[str, ...] = ()
    requested_legs: tuple[str, ...] = ()
    dry_run: bool = False
    compute_class: str = dataclasses.field(
        default_factory=lambda: os.environ.get("HIBERNAUT_COMPUTE_CLASS", "").strip()
    )

    def resolve_compute_class(
        self,
        accelerator: str = "nvidia-l4",
        gpu_count: int = 1,
        spec_compute_class: str = "",
    ) -> str:
        """Resolves the ComputeClass name for a leg, supporting explicit names or 'auto'."""
        if spec_compute_class and spec_compute_class.strip():
            return spec_compute_class.strip()
        cc = (self.compute_class or "").strip()
        if cc.lower() == "auto":
            return default_compute_class_for_accelerator(accelerator, gpu_count=gpu_count)
        return cc

    @property
    def image_digest(self) -> str:
        if "@sha256:" in self.image:
            return "sha256:" + self.image.split("@sha256:", 1)[1]
        return EXPECTED_RUNTIME_DIGEST

    @property
    def image_repo_and_tag(self) -> tuple[str, str]:
        without_digest = self.image.split("@", 1)[0]
        if ":" in without_digest.rsplit("/", 1)[-1]:
            repo, tag = without_digest.rsplit(":", 1)
            return repo, tag
        return without_digest, "latest"

    def cluster_name(self, short: str) -> str:
        return f"{self.cluster_prefix}-{short}"

    def region_for(self, short: str) -> str:
        return WORKER_REGIONS[short]

    def bucket_name(self, short: str) -> str:
        return f"{self.bucket_prefix}-{short}"

    def kubeconfig_for(self, short: str) -> pathlib.Path:
        self.kubeconfig_dir.mkdir(parents=True, exist_ok=True)
        return self.kubeconfig_dir / f"kubeconfig-{short}"


class ClusterClient:
    """Thin retrying wrapper around gcloud, kubectl, and helm for a single cluster."""

    def __init__(self, cfg: DriverConfig, short: str) -> None:
        self.cfg = cfg
        self.short = short
        self.cluster = cfg.cluster_name(short)
        self.region = cfg.region_for(short)
        self.bucket = cfg.bucket_name(short)
        self.kubeconfig = cfg.kubeconfig_for(short)

    def _env(self) -> dict[str, str]:
        return {**os.environ, "KUBECONFIG": str(self.kubeconfig)}

    def run(
        self,
        cmd: list[str],
        input_str: str | None = None,
        check: bool = True,
        timeout: int = 180,
        retries: int = 3,
    ) -> subprocess.CompletedProcess[str]:
        last_err: Exception | None = None
        for attempt in range(retries):
            try:
                proc = subprocess.run(
                    cmd,
                    input=input_str,
                    env=self._env(),
                    text=True,
                    capture_output=True,
                    timeout=timeout,
                )
            except subprocess.TimeoutExpired as exc:
                last_err = exc
                time.sleep(1.0 + attempt)
                continue
            if not check or proc.returncode == 0:
                return proc
            last_err = subprocess.CalledProcessError(proc.returncode, cmd, output=proc.stdout, stderr=proc.stderr)
            time.sleep(1.0 + attempt)
        if isinstance(last_err, subprocess.CalledProcessError):
            raise RuntimeError(
                f"Command failed rc={last_err.returncode}: {' '.join(cmd)}\nstdout={last_err.stdout}\nstderr={last_err.stderr}"
            )
        raise RuntimeError(f"Command timed out: {' '.join(cmd)}")

    def ensure_credentials(self) -> None:
        if self.kubeconfig.is_file():
            return
        self.run(
            [
                "gcloud",
                "container",
                "clusters",
                "get-credentials",
                self.cluster,
                f"--location={self.region}",
                f"--project={self.cfg.project}",
            ],
            retries=2,
        )

    def kubectl(self, args: list[str], input_str: str | None = None, check: bool = True, timeout: int = 120) -> str:
        self.ensure_credentials()
        return self.run(["kubectl", "--request-timeout=60s", *args], input_str=input_str, check=check, timeout=timeout).stdout

    def kubectl_json(self, args: list[str], timeout: int = 120) -> Any:
        return json.loads(self.kubectl([*args, "-o", "json"], timeout=timeout))

    def wait_for_pod_running(
        self,
        namespace: str,
        pod_name: str,
        timeout_s: float = 900.0,
        interval_s: float = 3.0,
        ready_log_marker: str = "",
    ) -> dict[str, Any]:
        """Waits for a named Pod to be created and reach phase=Running before returning its JSON object.

        Tolerates initial NotFound responses while controllers (such as StatefulSet or Job)
        asynchronously create the Pod after manifest apply.
        """
        self.ensure_credentials()

        def _poll() -> dict[str, Any] | None:
            proc = self.run(
                ["kubectl", "--request-timeout=60s", "-n", namespace, "get", "pod", pod_name, "-o", "json"],
                check=False,
                timeout=60,
                retries=1,
            )
            if proc.returncode != 0 or not proc.stdout.strip():
                return None
            try:
                pod = json.loads(proc.stdout)
            except json.JSONDecodeError:
                return None
            if pod.get("metadata", {}).get("deletionTimestamp"):
                return None
            if pod.get("status", {}).get("phase") != "Running":
                return None
            if ready_log_marker:
                logs = self.kubectl(["-n", namespace, "logs", pod_name], check=False)
                if ready_log_marker not in logs:
                    return None
            return pod

        return wait_until(
            _poll,
            timeout_s=timeout_s,
            interval_s=interval_s,
            description=f"pod {namespace}/{pod_name} running"
            + (f" ({ready_log_marker})" if ready_log_marker else ""),
        )

    def helm_image_set_args(self) -> list[str]:
        """Returns explicit --set image.repository/tag/digest flags validated for non-empty repo."""
        repo, tag = self.cfg.image_repo_and_tag
        if not repo or repo.startswith("<"):
            raise ValueError(
                "DriverConfig.image must specify an explicit OCI image repository (<repo>:<tag>@sha256:<hex>)"
            )
        digest = self.cfg.image_digest
        args = [
            "--set",
            f"image.repository={repo}",
            "--set",
            f"image.tag={tag}",
        ]
        if digest:
            args.extend(["--set", f"image.digest={digest}"])
        return args

    def helm_template(self, extra_sets: dict[str, str] | None = None, release: str = "gke-hibernaut") -> str:
        """Renders Helm chart manifests locally with explicit image.repository and bucket overrides."""
        cmd = [
            "helm",
            "template",
            release,
            str(CHART_DIR),
            "--namespace",
            "hibernaut-system",
            *self.helm_image_set_args(),
            "--set",
            f"gcs.localBucket={self.bucket}",
            "--set",
            "gcs.namespaceIsolation=true",
        ]
        for k, v in (extra_sets or {}).items():
            cmd.extend(["--set", f"{k}={v}"])
        return self.run(cmd, timeout=120, retries=1).stdout

    def helm_upgrade_install(
        self,
        extra_sets: dict[str, str] | None = None,
        release: str = "gke-hibernaut",
        apply_crd: bool = True,
    ) -> None:
        self.ensure_credentials()
        image_args = self.helm_image_set_args()
        if apply_crd and CRD_PATH.is_file():
            self.kubectl(["apply", "-f", str(CRD_PATH)])
        cmd = [
            "helm",
            "upgrade",
            "--install",
            release,
            str(CHART_DIR),
            "--namespace",
            "hibernaut-system",
            "--create-namespace",
            "--wait",
            "--timeout",
            "5m",
            *image_args,
            "--set",
            f"gcs.localBucket={self.bucket}",
            "--set",
            "gcs.namespaceIsolation=true",
        ]
        for k, v in (extra_sets or {}).items():
            cmd.extend(["--set", f"{k}={v}"])
        self.run(cmd, timeout=360, retries=2)

    def create_isolated_namespace(self, ldap_slug: str, with_kueue: bool = False) -> str:
        self.ensure_credentials()
        args = [
            "bash",
            str(SETUP_TESTER_NS_SCRIPT),
            "--ldap",
            ldap_slug,
            "--email",
            self.cfg.tester_email,
            "--max-gpus",
            "16",
        ]
        if with_kueue:
            args.append("--with-kueue")
        self.run(args, timeout=90, retries=2)
        return f"tester-{ldap_slug}"

    def simulate_maintenance_event(self, node_name: str, zone: str) -> None:
        self.run(
            [
                "gcloud",
                "compute",
                "instances",
                "simulate-maintenance-event",
                node_name,
                f"--zone={zone}",
                f"--project={self.cfg.project}",
                "--with-extended-notifications=False",
            ],
            timeout=180,
            retries=2,
        )

    def hard_reset_instance(self, node_name: str, zone: str) -> None:
        self.run(
            [
                "gcloud",
                "compute",
                "instances",
                "reset",
                node_name,
                f"--zone={zone}",
                f"--project={self.cfg.project}",
                "--quiet",
            ],
            timeout=180,
            retries=2,
        )


def wait_until(fn: Callable[[], Any], timeout_s: float, interval_s: float = 2.0, description: str = "condition") -> Any:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        val = fn()
        if val:
            return val
        time.sleep(interval_s)
    raise TimeoutError(f"Timed out after {timeout_s}s waiting for {description}")


def parse_step_progress(logs: str) -> int:
    matches = [int(m.group(1)) for m in re.finditer(r"\[STEP=(\d+)\]", logs or "")]
    return matches[-1] if matches else 0


def build_dry_run_report(
    cfg: DriverConfig,
    gate_key: str,
    gate_name: str,
    clusters: list[str],
    leg_specs: list[dict[str, Any]],
    implemented_legs: set[str] | None = None,
) -> dict[str, Any]:
    """Produces a deterministic NOT_RUN dry-run plan for a reference smoke test driver."""
    rendered_legs: list[dict[str, Any]] = []
    for spec in leg_specs:
        entry = dict(spec)
        if implemented_legs is not None and "implemented_in_smoke_driver" not in entry:
            entry["implemented_in_smoke_driver"] = str(spec.get("leg", "")).upper() in implemented_legs
        entry["executed"] = False
        entry["status"] = "NOT_RUN"
        entry["passed"] = None
        rendered_legs.append(entry)

    return {
        "gate": gate_key,
        "name": gate_name,
        "suite_role": "reference-smoke-test",
        "mode": "dry-run",
        "status": "NOT_RUN",
        "passed": None,
        "generated_at": now_iso(),
        "project": cfg.project,
        "target_clusters": [cfg.cluster_name(c) for c in clusters],
        "target_buckets": [cfg.bucket_name(c) for c in clusters if c != "mgr"],
        "image": cfg.image,
        "image_digest": cfg.image_digest or f"sha256:{'0' * 64}",
        "legs": rendered_legs,
        "criteria_passed": 0,
        "criteria_total": len(rendered_legs),
        "all_passed": None,
    }


def execute_smoke_gate(
    cfg: DriverConfig,
    gate_key: str,
    gate_name: str,
    default_clusters: list[str],
    leg_specs: list[dict[str, Any]],
    implemented_runners: dict[str, Callable[[], dict[str, Any]]],
    setup_fn: Callable[[], None] | None = None,
    default_requested_codes: list[str] | None = None,
) -> dict[str, Any]:
    """Runs a reference smoke test gate or emits a NOT_RUN dry-run plan.

    Fails closed (`passed: False`, `all_passed: False`) during live `--run` execution
    whenever any requested leg is unknown, unimplemented in the smoke driver, or skipped.
    """
    normalized_runners = {code.upper(): fn for code, fn in implemented_runners.items()}
    spec_by_code = {str(spec["leg"]).upper(): spec for spec in leg_specs}

    if cfg.requested_legs:
        target_codes = [c.strip().upper() for c in cfg.requested_legs if c.strip()]
    elif default_requested_codes is not None:
        target_codes = [c.strip().upper() for c in default_requested_codes if c.strip()]
    else:
        target_codes = [str(spec["leg"]).upper() for spec in leg_specs]

    planned_specs: list[dict[str, Any]] = []
    for code in target_codes:
        if code in spec_by_code:
            planned_specs.append(dict(spec_by_code[code]))
        else:
            planned_specs.append({"leg": code, "title": f"Unknown leg '{code}'"})

    if cfg.dry_run:
        return build_dry_run_report(
            cfg,
            gate_key,
            gate_name,
            default_clusters,
            planned_specs,
            implemented_legs=set(normalized_runners.keys()),
        )

    has_runnable = any(code in normalized_runners and code in spec_by_code for code in target_codes)
    if has_runnable and setup_fn is not None:
        setup_fn()

    legs_out: list[dict[str, Any]] = []
    skipped_or_unimplemented: list[str] = []
    available_smoke_legs = sorted(normalized_runners.keys())

    for code in target_codes:
        if code not in spec_by_code:
            skipped_or_unimplemented.append(code)
            legs_out.append(
                {
                    "leg": code,
                    "executed": False,
                    "status": "UNKNOWN_LEG",
                    "passed": False,
                    "reason": f"Leg {code} is not defined in {gate_key}.",
                }
            )
            continue
        if code not in normalized_runners:
            skipped_or_unimplemented.append(code)
            legs_out.append(
                {
                    "leg": code,
                    "title": spec_by_code[code].get("title", ""),
                    "executed": False,
                    "status": "SKIPPED_UNIMPLEMENTED_IN_SMOKE_DRIVER",
                    "passed": False,
                    "reason": (
                        f"Leg {code} belongs to the extended verification specification and is not "
                        f"automated in this reference smoke driver; "
                        f"pass --legs with implemented smoke legs ({','.join(available_smoke_legs)})."
                    ),
                }
            )
            continue

        raw_result = dict(normalized_runners[code]())
        executed = bool(raw_result.get("executed", True))
        raw_status = str(raw_result.get("status", "")).strip()
        is_skipped = (not executed) or raw_status.upper().startswith("SKIP")
        leg_passed = (not is_skipped) and (raw_result.get("passed") is True)
        if is_skipped:
            skipped_or_unimplemented.append(code)
        raw_result["leg"] = code
        raw_result["executed"] = executed
        raw_result["status"] = raw_status or ("PASS" if leg_passed else ("SKIPPED" if is_skipped else "FAIL"))
        raw_result["passed"] = leg_passed
        legs_out.append(raw_result)

    passed_count = sum(1 for item in legs_out if item.get("executed") is True and item.get("passed") is True)
    all_passed = bool(legs_out) and passed_count == len(legs_out) and not skipped_or_unimplemented
    return {
        "gate": gate_key,
        "name": gate_name,
        "suite_role": "reference-smoke-test",
        "mode": "live-run",
        "status": "PASS" if all_passed else "FAIL",
        "passed": all_passed,
        "generated_at": now_iso(),
        "image_digest": cfg.image_digest,
        "implemented_smoke_legs": available_smoke_legs,
        "requested_legs": target_codes,
        "skipped_legs": skipped_or_unimplemented,
        "legs": legs_out,
        "criteria_passed": passed_count,
        "criteria_total": len(legs_out),
        "all_passed": all_passed,
    }
