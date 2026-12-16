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
"""Reference live smoke test dispatcher and result sanitizer/verifier for GKE Hibernaut.

Provides:
  1. Parameterized live execution (`--run`) and NOT_RUN dry-run planning (`--dry-run`)
     for the reference smoke test drivers under `test/live/drivers/` (`gate1`..`gate5`,
     `tier-a-regressions`, and `tier-b-8gpu`). Live `--run` fails closed
     (exit code 1, `passed: false`) if any requested leg is skipped or unimplemented.
  2. Re-exported canonical workload/probe manifest generators (`build_tripwire_job_manifest`,
     `build_cuinterpose_ab_job_manifest`) and `EXPECTED_RUNTIME_DIGEST` from `drivers.common`.
  3. Deterministic JSON sanitization (`--sanitize`) enforcing zero RFC1918 private IPs,
     GCP project IDs/numbers, GKE robot service accounts, 13-digit NVIDIA GPU serials,
     internal cluster/bucket prefixes, owner LDAPs, corporate emails, legacy codenames,
     workstation paths, or em/en dashes, including inside underscore-delimited identifiers.
  4. Single-digest result verification (`--verify-results`) checking digest invariance,
     pass status, honest unexecuted leg reporting (`executed: false` -> `passed != true`),
     and sanitization across `gate*.json` + `summary.json`.
  5. Zero-leak cluster hygiene checks (`--audit-zero-leaks`).
"""

from __future__ import annotations

import argparse
import dataclasses
from dataclasses import dataclass
import datetime as dt
import json
import os
import pathlib
import re
import subprocess
import sys
import threading
from typing import Any

_THIS_DIR = pathlib.Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

from drivers.common import (  # pylint: disable=wrong-import-position
    EXPECTED_RUNTIME_DIGEST,
    GPU_SPOT_TOLERATIONS,
    DriverConfig,
    build_cuinterpose_ab_job_manifest,
    build_tripwire_job_manifest,
)

REPO_ROOT = _THIS_DIR.parents[1]
CHART_DIR = REPO_ROOT / "deploy" / "charts" / "gke-hibernaut"
VERSION_STR = (REPO_ROOT / "VERSION").read_text(encoding="utf-8").strip()

DEFAULT_WORKER_REGIONS: dict[str, str] = {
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
}

CPU_POOL_PINNED_CLUSTERS = {"usw2", "euw1"}
SYSTEM_NAMESPACES = {
    "cert-manager",
    "default",
    "gmp-public",
    "gmp-system",
    "gke-managed-ccc",
    "gke-managed-cim",
    "gke-managed-filestorecsi",
    "gke-managed-gcsfusecsi",
    "gke-managed-lustrecsi",
    "gke-managed-networking-dra-driver",
    "gke-managed-pod-snapshots",
    "gke-managed-system",
    "gke-managed-volumepopulator",
    "hibernaut-system",
    "jobset-system",
    "k8s-bridge-system",
    "kube-node-lease",
    "kube-public",
    "kube-system",
    "kubeflow",
    "kueue-system",
    "slinky",
    "slurm",
    "training-operator",
}

GATE_DEFINITIONS: dict[str, dict[str, Any]] = {
    "gate1": {
        "name": "gate1-upgrade-confinement-distroless-kernels",
        "driver_module": "gate1_confinement_upgrades",
        "implemented_smoke_legs": ["1A", "1D"],
        "default_clusters": ["use1", "usw4"],
        "legs": [
            "1A: Day-0 clean Helm install, webhook readiness, read-only /host/proc, nosuid,nodev /var/lib/hibernaut/bin, gated localqueues RBAC",
            "1B: Live rolling upgrade preserving active tmpfs checkpoints across versions",
            "1C: Live zero-restart HMAC Secret rotation + CuInterposeVersionSkew fast-fail (<0.5s ColdRestartFallback)",
            "1D: Privileged-exec tripwire attack pod (CAP_SYS_ADMIN sensor on tar/gzip/ld.so.preload, 0 /snapshot-binaries/tar) + spoofed cuda-EvtHandlr thread quiesce + 2-hop cross-GPU-index (1->0->0) restore",
            "1E: Dual-kernel pod-slice cgroup freeze (Ubuntu 6.8 + COS 6.18) + live Distroless (glibc, tar-less) GPU and Alpine (musl) warm restores",
        ],
    },
    "gate2": {
        "name": "gate2-workloads-spot-kueue-memthrottle-cuinterpose-ab",
        "driver_module": "gate2_workloads_kueue_ab",
        "implemented_smoke_legs": ["2E"],
        "default_clusters": ["euw1", "euw4"],
        "legs": [
            "2A: cuinterpose-gpu-tests suite (including >=16 MiB pre-graph CUDAGraph demotion test)",
            "2B: S1 Spot maintenance warm restore across Job, JobSet, and PyTorchJob DDP + >=16 MiB pre-graph CUDAGraph + live kubectl exec & readinessProbe.exec /dev/shm visibility",
            "2C: L4 -> T4 IncompatibleAcceleratorFallback (3m default timeout)",
            "2D: S2 Kueue LiveTail priority preemption + readmission + plain PriorityClass preemption",
            "2E: Tight 16Gi 2-epoch active_file (>8 GiB) + mmap page-cache capture/restore + g2-standard-4 2-hop benchmark + 500-step CuInterpose steady-state A/B throughput benchmark",
        ],
    },
    "gate3": {
        "name": "gate3-ha-fault-8gpu-ddp-multikueue",
        "driver_module": "gate3_ha_8gpu_multikueue",
        "implemented_smoke_legs": ["3A"],
        "default_clusters": ["euw2", "eun1", "mgr"],
        "legs": [
            "3A: 2-replica HA leader-kill failover (standby parent tombstones, CRD status.abandonedSnapshots & gcFirstFailedAt, 15s hydration pass budget)",
            "3B: 8-GPU g4-standard-384 (8x RTX PRO 6000, 0 UnrecognizedAccelerator warnings) torchrun DDP 2-hop tmpfs restore",
            "3C: S3 MultiKueue 10m cross-cluster stockout failover + generation-matched workload completion GC",
        ],
    },
    "gate4": {
        "name": "gate4-csi-unfsynced-gcsfuse-statefulset",
        "driver_module": "gate4_csi_gcsfuse_statefulset",
        "implemented_smoke_legs": ["4D"],
        "default_clusters": ["usc1"],
        "legs": [
            "4A: PD ReadWriteOnce Spot preemption WITHOUT application os.fsync (bounded syncfs durability + Job RWO PVC advisory Event)",
            "4B: Filestore ReadWriteMany Spot preemption WITHOUT application os.fsync (bounded syncfs durability + open-FD offset continuity)",
            "4C: Read-only GCS FUSE CSI dataset mount + gke-gcsfuse-sidecar Spot warm restore",
            "4D: StatefulSet (allow-statefulset=true, FixedPodIdentity fencing) Spot warm restore",
        ],
    },
    "gate5": {
        "name": "gate5-multi-sku-datacenter-accelerators",
        "driver_module": "gate5_datacenter_skus",
        "implemented_smoke_legs": ["5A", "5B"],
        "default_clusters": ["usc1"],
        "legs": [
            "5A: NVIDIA A100-80GB (a2-ultragpu-1g) live Spot warm restore",
            "5B: NVIDIA H100-80GB (a3-highgpu-1g) live Spot warm restore",
        ],
    },
    "tier-a-regressions": {
        "name": "tier-a-targeted-regressions",
        "driver_module": "tier_a_regressions",
        "implemented_smoke_legs": ["T1"],
        "default_clusters": ["usc1", "use1"],
        "legs": [
            "T1: Sparse /dev/shm leg (64 MiB sizeLimit, 64 MiB sparse file with 4 KiB pages at 64 KiB stride, 0 ENOSPC)",
            "T2: /tmp EXDEV & cross-release upgrade leg (ColdRestart + warm restore os.rename('/tmp/a', '/workspace/a') 0 EXDEV + legacy extMnt['/tmp'] compatibility)",
            "T3: GKE driver-label skew leg (cloud.google.com/gke-gpu-driver-version=default with 1 mismatched + 1 matching node -> warm restore)",
            "T4: Tight-memcg 8-GPU DDP restore leg (<1 GiB cgroup headroom above steady-state RSS -> 0 memcg OOMs)",
            "T5: Ubuntu 6.8 + COS 6.18 privileged-exec tripwire leg with positive/negative control",
            "T6: Ungraceful VM hard-reset (gcloud compute instances reset) syncfs durability leg on PD RWO and Filestore RWX",
        ],
    },
    "tier-b-8gpu": {
        "name": "tier-b-8gpu-datacenter-sweep",
        "driver_module": "tier_b_8gpu_matrix",
        "implemented_smoke_legs": ["B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9"],
        "default_clusters": ["usc1", "use5", "euw4"],
        "legs": [
            "B1: a3-highgpu-8g (8x NVIDIA H100-80GB) GCE Spot maintenance warm restore",
            "B2: a3-megagpu-8g (8x NVIDIA H100-80GB Mega) GCE Spot maintenance warm restore",
            "B3: a3-ultragpu-8g (8x NVIDIA H200-141GB) GCE Spot maintenance warm restore",
            "B4: a4-highgpu-8g (8x NVIDIA B200-180GB) GCE Spot maintenance warm restore",
            "B5: g2-standard-96 (8x NVIDIA L4), g4-standard-384 (8x RTX PRO 6000), a2-highgpu-8g (8x A100-40GB), a2-ultragpu-8g (8x A100-80GB), and optional a2-megagpu-16g (16x A100-40GB)",
        ],
    },
}

ALLOWED_IPS = {"127.0.0.1", "169.254.169.254"}
_RFC1918_RE = re.compile(
    r"(?<![0-9.])(?:10\.(?:25[0-5]|2[0-4]\d|1?\d?\d)|172\.(?:1[6-9]|2\d|3[01])|192\.168)"
    r"\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)(?![0-9.])"
)
_ROBOT_SA_RE = re.compile(r"(?<![0-9])[0-9]{8,20}(?=@container-engine-robot\.iam\.gserviceaccount\.com(?![A-Za-z0-9-]))")
_COMPUTE_SA_RE = re.compile(r"(?<![0-9])[0-9]{8,20}(?=-compute@developer\.gserviceaccount\.com(?![A-Za-z0-9-]))")
_PROJECT_NUM_PATH_RE = re.compile(r"(?<=projects/)[0-9]{8,20}(?![0-9])")
_GPU_SERIAL_RE = re.compile(r"(?<![0-9])13207\d{8}(?![0-9])")
_TMP_GATE_RE = re.compile(r"/tmp/(?:rc1[0-9]|hibernaut)[^\s\"']*")
_GENERIC_SNAPSHOT_BUCKET_RE = re.compile(r"(?<![A-Za-z0-9-])[a-z0-9-]+-(?:spot|test)-snapshots(?:-[a-z0-9-]+)?(?![A-Za-z0-9-])")
_DEFAULT_INTERNAL_PATTERNS_PATH = REPO_ROOT / "docs/internal/internal-compliance-patterns.json"


@dataclass(frozen=True)
class SanitizeProfile:
    internal_project_id: str = ""
    internal_team_bucket: str = ""
    internal_cluster_base: str = ""
    internal_spot_training_base: str = ""
    internal_owner_ldap: str = ""
    internal_gke_repo: str = ""
    internal_sso_scheme: str = ""
    corp_email_domain: str = ""
    legacy_codename_word: str = ""
    internal_home_prefix: str = ""
    internal_project_numbers: tuple[str, ...] = ()


def load_default_sanitize_profile() -> SanitizeProfile:
    cfg_override = os.environ.get("HIBERNAUT_SANITIZE_CONFIG", "").strip()
    cfg_path = pathlib.Path(cfg_override) if cfg_override else _DEFAULT_INTERNAL_PATTERNS_PATH
    if not cfg_path.is_file():
        return SanitizeProfile()
    raw = json.loads(cfg_path.read_text(encoding="utf-8"))
    return SanitizeProfile(
        internal_project_id=str(raw.get("internal_project_id", "")),
        internal_team_bucket=str(raw.get("internal_team_bucket", "")),
        internal_cluster_base=str(raw.get("internal_cluster_base", "")),
        internal_spot_training_base=str(raw.get("internal_spot_training_base", "")),
        internal_owner_ldap=str(raw.get("internal_owner_ldap", "")),
        internal_gke_repo=str(raw.get("internal_gke_repo", "")),
        internal_sso_scheme=str(raw.get("internal_sso_scheme", "")),
        corp_email_domain=str(raw.get("corp_email_domain", "")),
        legacy_codename_word=str(raw.get("legacy_codename_word", "")),
        internal_home_prefix=str(raw.get("internal_home_prefix", "")),
        internal_project_numbers=tuple(str(x) for x in raw.get("internal_project_numbers", []) if x),
    )


DEFAULT_SANITIZE_PROFILE = load_default_sanitize_profile()


def _home_path_re(profile: SanitizeProfile) -> re.Pattern[str]:
    prefixes = ["home"]
    if profile.internal_home_prefix:
        prefixes.insert(0, re.escape(profile.internal_home_prefix.strip("/")))
    return re.compile(rf"/(?:{'|'.join(prefixes)})/[^\s\"']+")


def _sep_variant_pat(value: str) -> str:
    """Escapes `value` so hyphen and underscore separators match interchangeably."""
    return r"[-_]".join(re.escape(part) for part in re.split(r"[-_]", str(value)))


def _truncated_prefix_re(values: tuple[str, ...], min_len: int = 8) -> re.Pattern[str] | None:
    """Builds a regex matching truncated proper prefixes (>= min_len chars) of configured internal bases."""
    prefixes: set[str] = set()
    for raw in values:
        val = str(raw).strip()
        for n in range(min_len, len(val)):
            prefixes.add(val[:n])
    if not prefixes:
        return None
    alts = "|".join(_sep_variant_pat(p) for p in sorted(prefixes, key=len, reverse=True))
    return re.compile(rf"(?<![A-Za-z0-9_-])(?:{alts})(?=$|[\"'\\]|\\[nr])", re.IGNORECASE)


def now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def sanitize_text(
    text: str,
    extra_project_numbers: tuple[str, ...] = (),
    profile: SanitizeProfile | None = None,
) -> str:
    """Redacts internal IPs, project IDs/numbers, GPU serials, cluster/bucket prefixes, owners, emails, codenames, paths, and dashes."""
    prof = DEFAULT_SANITIZE_PROFILE if profile is None else profile
    s = text.replace("\u2014", "-").replace("\u2013", "-")
    s = _ROBOT_SA_RE.sub("<REDACTED_PROJECT_NUMBER>", s)
    s = _COMPUTE_SA_RE.sub("<REDACTED_PROJECT_NUMBER>", s)
    s = _PROJECT_NUM_PATH_RE.sub("<REDACTED_PROJECT_NUMBER>", s)
    for pnum in (*prof.internal_project_numbers, *extra_project_numbers):
        if pnum:
            s = s.replace(pnum, "<REDACTED_PROJECT_NUMBER>")
    s = _GPU_SERIAL_RE.sub("<REDACTED_GPU_SERIAL>", s)
    if prof.corp_email_domain:
        email_re = re.compile(
            rf"(?<![A-Za-z0-9._%+-])[A-Za-z0-9._%+-]+@(?:[A-Za-z0-9-]+\.)*{re.escape(prof.corp_email_domain)}(?![A-Za-z0-9-])",
            re.IGNORECASE,
        )
        s = email_re.sub("<REDACTED_EMAIL>", s)
    if prof.internal_owner_ldap:
        owner_re = re.compile(rf"(?<![A-Za-z0-9]){re.escape(prof.internal_owner_ldap)}(?![A-Za-z0-9])", re.IGNORECASE)
        s = owner_re.sub("<REDACTED_OWNER>", s)
    if prof.internal_sso_scheme:
        sso_re = re.compile(rf"{re.escape(prof.internal_sso_scheme)}[^\s\"']+", re.IGNORECASE)
        s = sso_re.sub("<REDACTED_INTERNAL_URI>", s)
    if prof.internal_gke_repo:
        repo_re = re.compile(rf"(?<![A-Za-z0-9]){_sep_variant_pat(prof.internal_gke_repo)}(?![A-Za-z0-9])", re.IGNORECASE)
        s = repo_re.sub("<REDACTED_INTERNAL_REPO>", s)
    if prof.internal_cluster_base:
        cb_pat = _sep_variant_pat(prof.internal_cluster_base)
        bkt_re = re.compile(
            rf"(?<![A-Za-z0-9_-])(?:{cb_pat}[-_]test[-_]snapshots(?:[-_][a-z0-9_-]+)?|"
            rf"[a-z0-9-]+-(?:spot|test)-snapshots(?:-[a-z0-9-]+)?)(?![A-Za-z0-9_-])"
        )
        s = bkt_re.sub("<REDACTED_SNAPSHOT_BUCKET>", s)
    else:
        s = _GENERIC_SNAPSHOT_BUCKET_RE.sub("<REDACTED_SNAPSHOT_BUCKET>", s)
    if prof.internal_project_id:
        proj_re = re.compile(rf"(?<![A-Za-z0-9]){_sep_variant_pat(prof.internal_project_id)}(?![A-Za-z0-9])")
        s = proj_re.sub("<REDACTED_GCP_PROJECT>", s)
    if prof.internal_spot_training_base:
        spot_re = re.compile(
            rf"(?<![A-Za-z0-9]){_sep_variant_pat(prof.internal_spot_training_base)}[a-z0-9-]*(?![A-Za-z0-9])",
            re.IGNORECASE,
        )
        s = spot_re.sub("hibernaut-eval-cluster", s)
    if prof.internal_cluster_base:
        cb_pat = _sep_variant_pat(prof.internal_cluster_base)
        cl_hyph_re = re.compile(rf"(?<![A-Za-z0-9]){cb_pat}(?:[-_]t(?:e(?:s(?:t)?)?)?)?(?=[-_][a-z0-9_-])")
        cl_bare_re = re.compile(rf"(?<![A-Za-z0-9]){cb_pat}(?:[-_]t(?:e(?:s(?:t)?)?)?)?(?![A-Za-z0-9])")
        s = cl_hyph_re.sub(
            lambda m: "hibernaut_eval" if "_" in m.group(0) and "-" not in m.group(0) else "hibernaut-eval",
            s,
        )
        s = cl_bare_re.sub(
            lambda m: "hibernaut_eval" if "_" in m.group(0) and "-" not in m.group(0) else "hibernaut-eval",
            s,
        )
    if prof.legacy_codename_word:
        lw = re.escape(prof.legacy_codename_word)
        s = re.sub(rf"\s*\((?:pod[-_ ]?)?{lw}\)", "", s, flags=re.IGNORECASE)
        s = re.sub(rf"(?<![A-Za-z0-9])Pod[ ]{re.escape(prof.legacy_codename_word.capitalize())}(?![A-Za-z0-9])", "GKE Hibernaut", s)
        s = re.sub(rf"(?<![A-Za-z0-9])(?:pod[-_ ]?)?{lw}(?![A-Za-z0-9])", "gke-hibernaut", s, flags=re.IGNORECASE)
    s = _home_path_re(prof).sub("<REDACTED_WORKSTATION_PATH>", s)
    s = _TMP_GATE_RE.sub("<REDACTED_SCRATCH_DIR>", s)

    def _replace_ip(match: re.Match[str]) -> str:
        lit = match.group(0)
        return lit if lit in ALLOWED_IPS else "<REDACTED_INTERNAL_IP>"

    return _RFC1918_RE.sub(_replace_ip, s)


def sanitize_and_truncate_line(
    line: str,
    max_chars: int,
    extra_project_numbers: tuple[str, ...] = (),
    profile: SanitizeProfile | None = None,
) -> str:
    """Sanitizes a full log line before truncating so internal tokens are never cut into partial prefixes."""
    cleaned = sanitize_text(line, extra_project_numbers=extra_project_numbers, profile=profile)
    if max_chars < 0:
        return cleaned
    return cleaned[:max_chars]


def sanitize_obj(
    obj: Any,
    extra_project_numbers: tuple[str, ...] = (),
    profile: SanitizeProfile | None = None,
) -> Any:
    """Recursively sanitizes a JSON-serializable Python object."""
    if isinstance(obj, str):
        return sanitize_text(obj, extra_project_numbers=extra_project_numbers, profile=profile)
    if isinstance(obj, list):
        return [sanitize_obj(item, extra_project_numbers=extra_project_numbers, profile=profile) for item in obj]
    if isinstance(obj, dict):
        out: dict[Any, Any] = {}
        seen_json_keys: set[str] = set()
        for k, v in obj.items():
            new_k = sanitize_obj(k, extra_project_numbers=extra_project_numbers, profile=profile)
            if isinstance(new_k, str):
                json_k = new_k
            elif new_k is None:
                json_k = "null"
            elif new_k is True:
                json_k = "true"
            elif new_k is False:
                json_k = "false"
            else:
                json_k = str(new_k)
            if new_k in out or json_k in seen_json_keys:
                raise ValueError(
                    f"Sanitization dict-key collision: multiple distinct keys mapped to {json_k!r}"
                )
            seen_json_keys.add(json_k)
            out[new_k] = sanitize_obj(v, extra_project_numbers=extra_project_numbers, profile=profile)
        return out
    return obj


def validate_sanitized_json_text(
    text: str,
    source_label: str = "<json>",
    profile: SanitizeProfile | None = None,
) -> list[str]:
    """Returns a list of compliance errors if unsanitized tokens or dashes remain."""
    prof = DEFAULT_SANITIZE_PROFILE if profile is None else profile
    errors: list[str] = []
    if "\u2014" in text:
        errors.append(f"{source_label}: contains forbidden em dash (U+2014)")
    if "\u2013" in text:
        errors.append(f"{source_label}: contains forbidden en dash (U+2013)")
    if _ROBOT_SA_RE.search(text):
        errors.append(f"{source_label}: contains unredacted GKE robot service account project number")
    if _COMPUTE_SA_RE.search(text):
        errors.append(f"{source_label}: contains unredacted Compute default service account project number")
    if _PROJECT_NUM_PATH_RE.search(text):
        errors.append(f"{source_label}: contains unredacted GCP project number in resource path")
    for pnum in prof.internal_project_numbers:
        if pnum and re.search(rf"(?<![0-9]){re.escape(pnum)}(?![0-9])", text):
            errors.append(f"{source_label}: contains unredacted internal GCP project number")
            break
    if _GPU_SERIAL_RE.search(text):
        errors.append(f"{source_label}: contains unredacted 13-digit NVIDIA GPU serial number")
    if prof.corp_email_domain:
        email_re = re.compile(
            rf"(?<![A-Za-z0-9._%+-])[A-Za-z0-9._%+-]+@(?:[A-Za-z0-9-]+\.)*{re.escape(prof.corp_email_domain)}(?![A-Za-z0-9-])",
            re.IGNORECASE,
        )
        if email_re.search(text):
            errors.append(f"{source_label}: contains unredacted internal email address")
    if prof.internal_owner_ldap and re.search(
        rf"(?<![A-Za-z0-9]){re.escape(prof.internal_owner_ldap)}(?![A-Za-z0-9])", text, re.IGNORECASE
    ):
        errors.append(f"{source_label}: contains unredacted internal owner identifier")
    if (
        prof.internal_sso_scheme
        and re.search(rf"{re.escape(prof.internal_sso_scheme)}[^\s\"']+", text, re.IGNORECASE)
    ) or (
        prof.internal_gke_repo
        and re.search(rf"(?<![A-Za-z0-9]){_sep_variant_pat(prof.internal_gke_repo)}(?![A-Za-z0-9])", text, re.IGNORECASE)
    ):
        errors.append(f"{source_label}: contains unredacted internal repository URI")
    bkt_check_re = (
        re.compile(
            rf"(?<![A-Za-z0-9_-])(?:{_sep_variant_pat(prof.internal_cluster_base)}[-_]test[-_]snapshots(?:[-_][a-z0-9_-]+)?|"
            rf"[a-z0-9-]+-(?:spot|test)-snapshots(?:-[a-z0-9-]+)?)(?![A-Za-z0-9_-])"
        )
        if prof.internal_cluster_base
        else _GENERIC_SNAPSHOT_BUCKET_RE
    )
    if bkt_check_re.search(text):
        errors.append(f"{source_label}: contains unredacted snapshot bucket identifier")
    if prof.internal_project_id and re.search(rf"(?<![A-Za-z0-9]){_sep_variant_pat(prof.internal_project_id)}(?![A-Za-z0-9])", text):
        errors.append(f"{source_label}: contains unredacted internal GCP project ID")
    if (
        prof.internal_cluster_base
        and re.search(rf"(?<![A-Za-z0-9]){_sep_variant_pat(prof.internal_cluster_base)}[a-z0-9_-]*", text)
    ) or (
        prof.internal_spot_training_base
        and re.search(rf"(?<![A-Za-z0-9]){_sep_variant_pat(prof.internal_spot_training_base)}[a-z0-9_-]*(?![A-Za-z0-9])", text, re.IGNORECASE)
    ):
        errors.append(f"{source_label}: contains unredacted internal test cluster/node prefix")
    if prof.legacy_codename_word and re.search(
        rf"(?<![A-Za-z0-9])(?:pod[-_ ]?)?{re.escape(prof.legacy_codename_word)}(?![A-Za-z0-9])", text, re.IGNORECASE
    ):
        errors.append(f"{source_label}: contains legacy internal codename")
    trunc_re = _truncated_prefix_re(
        (
            prof.internal_cluster_base,
            prof.internal_spot_training_base,
            prof.internal_project_id,
            prof.internal_team_bucket,
            prof.internal_gke_repo,
        )
    )
    if trunc_re is not None and trunc_re.search(text):
        errors.append(f"{source_label}: contains truncated internal identifier prefix")
    if _home_path_re(prof).search(text):
        errors.append(f"{source_label}: contains unredacted workstation path")
    for match in _RFC1918_RE.finditer(text):
        if match.group(0) not in ALLOWED_IPS:
            errors.append(f"{source_label}: contains unredacted RFC1918 IP literal '{match.group(0)}'")
            break
    return errors


def save_sanitized_json(
    path: pathlib.Path | str,
    obj: Any,
    extra_project_numbers: tuple[str, ...] = (),
    profile: SanitizeProfile | None = None,
) -> None:
    """Sanitizes `obj`, validates zero compliance leaks, and writes formatted JSON."""
    target = pathlib.Path(path)
    cleaned = sanitize_obj(obj, extra_project_numbers=extra_project_numbers, profile=profile)
    rendered = json.dumps(cleaned, indent=2, ensure_ascii=False) + "\n"
    errs = validate_sanitized_json_text(rendered, str(target), profile=profile)
    if errs:
        raise ValueError("Refusing to write unsanitized JSON:\n  " + "\n  ".join(errs))
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(rendered, encoding="utf-8")


def verify_results_dir(results_dir: pathlib.Path, expected_digest: str = "") -> list[str]:
    """Verifies single-digest invariance, pass status, honest unexecuted legs, and sanitization."""
    errors: list[str] = []
    if not results_dir.is_dir():
        return [f"{results_dir}: directory does not exist"]

    json_files = sorted(results_dir.glob("*.json"))
    if not json_files:
        return [f"{results_dir}: contains zero JSON files"]

    summary_path = results_dir / "summary.json"
    if not summary_path.is_file():
        errors.append(f"{results_dir}: missing summary.json")

    seen_digests: set[str] = set()
    gate_files = [p for p in json_files if p.name != "summary.json"]
    if not gate_files:
        errors.append(f"{results_dir}: contains zero gate*.json files alongside summary.json")

    for jf in json_files:
        raw = jf.read_text(encoding="utf-8")
        errors.extend(validate_sanitized_json_text(raw, str(jf)))
        try:
            doc = json.loads(raw)
        except json.JSONDecodeError as exc:
            errors.append(f"{jf}: invalid JSON: {exc}")
            continue
        if not isinstance(doc, dict):
            errors.append(f"{jf}: root JSON value must be an object")
            continue

        digest = (
            doc.get("image_digest")
            or (doc.get("build_identity") or {}).get("image_digest")
            or (doc.get("release_identity") or {}).get("image_digest")
            or ""
        )
        if not digest or not str(digest).startswith("sha256:"):
            errors.append(f"{jf.name}: missing top-level or build_identity 'image_digest' (sha256:...)")
        else:
            seen_digests.add(str(digest))

        if doc.get("all_passed") is not True:
            errors.append(f"{jf.name}: all_passed is {doc.get('all_passed')!r} (expected True)")

        raw_legs = doc.get("legs")
        if isinstance(raw_legs, list):
            for leg in raw_legs:
                if isinstance(leg, dict) and leg.get("executed") is False and leg.get("passed") is True:
                    errors.append(
                        f"{jf.name}: unexecuted leg {leg.get('leg')!r} has passed=True (expected null or false)"
                    )

    if len(seen_digests) > 1:
        errors.append(f"{results_dir}: single-digest violation across JSON files: {sorted(seen_digests)}")
    elif expected_digest and seen_digests and expected_digest not in seen_digests:
        errors.append(
            f"{results_dir}: recorded digest {sorted(seen_digests)[0]} does not match expected {expected_digest}"
        )

    return errors


@dataclasses.dataclass
class GateContext:
    """Parameterized execution context for live reference smoke test commands."""

    project: str
    cluster_prefix: str = "hibernaut-eval"
    snapshot_bucket_prefix: str = ""
    image: str = ""
    bench_image: str = "pytorch/pytorch:2.8.0-cuda12.8-cudnn9-runtime"
    results_dir: pathlib.Path = dataclasses.field(
        default_factory=lambda: pathlib.Path(f"/tmp/hibernaut-smoke-results/v{VERSION_STR}")
    )
    kubeconfig_dir: pathlib.Path = pathlib.Path("/tmp/hibernaut-kubeconfigs")
    requested_legs: tuple[str, ...] = ()
    _lock: threading.Lock = dataclasses.field(default_factory=threading.Lock, repr=False)

    def cluster_full_name(self, short: str) -> str:
        return f"{self.cluster_prefix}-{short}"

    def bucket_for_cluster(self, short: str) -> str:
        prefix = self.snapshot_bucket_prefix or f"{self.cluster_prefix}-snapshots"
        return f"{prefix}-{short}"

    def kubeconfig_path(self, short: str) -> pathlib.Path:
        self.kubeconfig_dir.mkdir(parents=True, exist_ok=True)
        return self.kubeconfig_dir / f"kubeconfig-{short}"

    def ensure_kubeconfig(self, short: str, location: str) -> pathlib.Path:
        kcfg = self.kubeconfig_path(short)
        if kcfg.is_file():
            return kcfg
        env = {**os.environ, "KUBECONFIG": str(kcfg)}
        subprocess.run(
            [
                "gcloud",
                "container",
                "clusters",
                "get-credentials",
                self.cluster_full_name(short),
                f"--location={location}",
                f"--project={self.project}",
            ],
            env=env,
            check=True,
            capture_output=True,
            text=True,
        )
        return kcfg

    def kubectl_json(self, short: str, args: list[str], timeout: int = 90) -> Any:
        env = {**os.environ, "KUBECONFIG": str(self.kubeconfig_path(short))}
        proc = subprocess.run(
            ["kubectl", "--request-timeout=60s", *args, "-o", "json"],
            env=env,
            check=True,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        return json.loads(proc.stdout)


def print_dry_run_plan(
    gates: list[str],
    project: str,
    cluster_prefix: str,
    bucket_prefix: str,
    image: str,
    results_dir: pathlib.Path,
    requested_legs: tuple[str, ...] = (),
) -> None:
    try:
        rel_results_dir = str(results_dir.resolve().relative_to(REPO_ROOT.resolve()))
    except ValueError:
        rel_results_dir = sanitize_text(str(results_dir))
    plan = {
        "harness": "test/live/single_digest_gates.py",
        "drivers_package": "test/live/drivers/",
        "suite_role": "reference-smoke-test",
        "mode": "dry-run",
        "status": "NOT_RUN",
        "passed": None,
        "all_passed": None,
        "version": f"v{VERSION_STR}",
        "expected_runtime_digest": EXPECTED_RUNTIME_DIGEST or None,
        "project": project or "<gcp-project-id>",
        "cluster_prefix": cluster_prefix or "<cluster-prefix>",
        "bucket_prefix": bucket_prefix or f"{cluster_prefix or '<cluster-prefix>'}-snapshots",
        "target_image": image or f"<registry>/gke-hibernaut:v{VERSION_STR}@sha256:<digest>",
        "requested_legs": list(requested_legs),
        "results_dir": rel_results_dir,
        "single_digest_invariant": (
            "Zero product source edits after Commit A Cloud Build; if any gate fails due to a "
            "product defect, cut a new Commit A and re-run all selected gates on the single final digest."
        ),
        "gates": {
            g: {
                **GATE_DEFINITIONS[g],
                "status": "NOT_RUN",
                "passed": None,
            }
            for g in gates
        },
    }
    print(json.dumps(plan, indent=2))


def run_selected_gates(
    gates: list[str],
    ctx: GateContext,
    dry_run: bool = False,
    extra_project_numbers: tuple[str, ...] = (),
) -> int:
    """Dispatches selected reference smoke test gates to `test/live/drivers/`.

    On `--dry-run`, reports `status: "NOT_RUN"` and `passed: null`.
    On live `--run`, fails closed (returns exit code 1) if any requested leg fails, is skipped,
    or is not implemented in the reference smoke driver.
    """
    from drivers import DISPATCH_TABLE  # pylint: disable=import-outside-toplevel

    if not dry_run:
        if not ctx.project:
            print("ERROR: --project (or GCP_PROJECT) is required for --run", file=sys.stderr)
            return 2
        if not ctx.image or "@sha256:" not in ctx.image:
            print(
                "ERROR: --image (or HIBERNAUT_IMAGE) must specify a digest-pinned image URI (<repo>:<tag>@sha256:<hex>) for --run",
                file=sys.stderr,
            )
            return 2

    dcfg = DriverConfig(
        project=ctx.project or "<gcp-project-id>",
        cluster_prefix=ctx.cluster_prefix,
        bucket_prefix=ctx.snapshot_bucket_prefix or f"{ctx.cluster_prefix}-snapshots",
        image=ctx.image or f"<registry>/gke-hibernaut:v{VERSION_STR}@sha256:{'0' * 64}",
        bench_image=ctx.bench_image,
        results_dir=ctx.results_dir,
        kubeconfig_dir=ctx.kubeconfig_dir,
        extra_project_numbers=extra_project_numbers,
        requested_legs=ctx.requested_legs,
        dry_run=dry_run,
    )

    executed_reports: list[dict[str, Any]] = []
    all_ok = True
    for gate_key in gates:
        driver_fn = DISPATCH_TABLE[gate_key]
        report = driver_fn(dcfg)
        executed_reports.append(report)
        if not dry_run:
            skipped = report.get("skipped_legs") or []
            legs = report.get("legs") or []
            has_unexecuted_or_failed_leg = (not legs) or any(
                item.get("executed") is not True or item.get("passed") is not True for item in legs
            )
            if report.get("all_passed") is not True or skipped or has_unexecuted_or_failed_leg:
                all_ok = False
            out_file = ctx.results_dir / f"{GATE_DEFINITIONS[gate_key]['name']}.json"
            save_sanitized_json(out_file, report, extra_project_numbers=extra_project_numbers)

    if dry_run:
        print(
            json.dumps(
                {
                    "suite_role": "reference-smoke-test",
                    "mode": "driver-dry-run",
                    "status": "NOT_RUN",
                    "passed": None,
                    "all_passed": None,
                    "gates": executed_reports,
                },
                indent=2,
            )
        )
        return 0

    summary = {
        "suite_role": "reference-smoke-test",
        "version": f"v{VERSION_STR}",
        "generated_at": now_iso(),
        "image_digest": dcfg.image_digest,
        "gates_executed": gates,
        "status": "PASS" if all_ok else "FAIL",
        "passed": all_ok,
        "gate_summaries": [
            {
                "gate": rep.get("gate"),
                "name": rep.get("name"),
                "status": rep.get("status"),
                "passed": rep.get("passed"),
                "all_passed": rep.get("all_passed"),
                "skipped_legs": rep.get("skipped_legs", []),
                "criteria_passed": rep.get("criteria_passed", 0),
                "criteria_total": rep.get("criteria_total", 0),
            }
            for rep in executed_reports
        ],
        "all_passed": all_ok,
    }
    save_sanitized_json(ctx.results_dir / "summary.json", summary, extra_project_numbers=extra_project_numbers)
    return 0 if all_ok else 1


def audit_zero_leaks(ctx: GateContext, mgr_location: str = "us-central1-a") -> dict[str, Any]:
    """Checks 0 GPU nodes and 0 non-system namespaces across all worker + manager clusters."""
    report: dict[str, Any] = {"checked_at": now_iso(), "clusters": {}, "all_clean": True}
    discovered_locs: dict[str, str] = {}
    if ctx.project and ctx.cluster_prefix:
        proc = subprocess.run(
            [
                "gcloud",
                "container",
                "clusters",
                "list",
                f"--project={ctx.project}",
                f"--filter=name~^{ctx.cluster_prefix}-",
                "--format=json",
            ],
            check=False,
            capture_output=True,
            text=True,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            for item in json.loads(proc.stdout):
                cname = item.get("name", "")
                if cname.startswith(f"{ctx.cluster_prefix}-"):
                    discovered_locs[cname[len(ctx.cluster_prefix) + 1 :]] = item.get("location", "")
    targets = [(k, discovered_locs.get(k, v)) for k, v in sorted(DEFAULT_WORKER_REGIONS.items())] + [
        ("mgr", discovered_locs.get("mgr", mgr_location))
    ]
    for short, loc in targets:
        ctx.ensure_kubeconfig(short, loc)
        nodes = ctx.kubectl_json(short, ["get", "nodes"]).get("items", [])
        gpu_nodes = [
            n["metadata"]["name"]
            for n in nodes
            if int((n.get("status", {}).get("capacity") or {}).get("nvidia.com/gpu", "0") or 0) > 0
            or "cloud.google.com/gke-accelerator" in (n.get("metadata", {}).get("labels") or {})
        ]
        namespaces = [
            ns["metadata"]["name"]
            for ns in ctx.kubectl_json(short, ["get", "namespaces"]).get("items", [])
            if ns["metadata"]["name"] not in SYSTEM_NAMESPACES
        ]
        clean = not gpu_nodes and not namespaces
        if not clean:
            report["all_clean"] = False
        report["clusters"][short] = {
            "total_nodes": len(nodes),
            "gpu_nodes": gpu_nodes,
            "extra_namespaces": namespaces,
            "clean": clean,
        }
    return report


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="GKE Hibernaut reference live smoke test dispatcher and result sanitizer/verifier."
    )
    parser.add_argument(
        "--gate",
        choices=[*GATE_DEFINITIONS.keys(), "all", "standard-5"],
        default="standard-5",
        help="Gate(s) to execute or preview: gate1..gate5, tier-a-regressions, tier-b-8gpu, standard-5, or all (default: standard-5).",
    )
    parser.add_argument(
        "--legs",
        default=os.environ.get("HIBERNAUT_GATE_LEGS", ""),
        help="Optional comma-separated leg codes to run/preview (for example: 1A,1D or 4D). Live --run fails closed if any requested leg is skipped or unimplemented.",
    )
    parser.add_argument(
        "--run",
        action="store_true",
        help="Execute the selected reference smoke test driver(s) in test/live/drivers/ (combine with --dry-run to preview NOT_RUN driver specs).",
    )
    parser.add_argument("--dry-run", action="store_true", help="Print the NOT_RUN execution plan without contacting GCP or GKE.")
    parser.add_argument(
        "--sanitize",
        type=pathlib.Path,
        help="Sanitize a JSON file or directory of JSON files in place.",
    )
    parser.add_argument(
        "--project-number",
        action="append",
        default=[],
        help="Additional GCP project number(s) to redact during --sanitize or --run.",
    )
    parser.add_argument(
        "--verify-results",
        type=pathlib.Path,
        help="Verify single-digest invariance, pass status, and sanitization in a results/<ver> directory.",
    )
    parser.add_argument(
        "--expected-digest",
        default=EXPECTED_RUNTIME_DIGEST,
        help="Expected sha256:... image digest when running --verify-results (defaults to EXPECTED_RUNTIME_DIGEST from drivers/common.py).",
    )
    parser.add_argument(
        "--audit-zero-leaks",
        action="store_true",
        help="Verify 0 GPU nodes and 0 leftover test namespaces across all fleet clusters.",
    )
    parser.add_argument("--project", default=os.environ.get("GCP_PROJECT", ""), help="Target GCP project ID.")
    parser.add_argument(
        "--cluster-prefix",
        default=os.environ.get("HIBERNAUT_CLUSTER_PREFIX", "hibernaut-eval"),
        help="Fleet GKE cluster name prefix (env: HIBERNAUT_CLUSTER_PREFIX; default: hibernaut-eval).",
    )
    parser.add_argument(
        "--bucket-prefix",
        default=os.environ.get("HIBERNAUT_BUCKET_PREFIX", ""),
        help="Regional GCS snapshot bucket prefix (env: HIBERNAUT_BUCKET_PREFIX; default: <cluster-prefix>-snapshots).",
    )
    parser.add_argument(
        "--image",
        default=os.environ.get("HIBERNAUT_IMAGE", ""),
        help="Digest-pinned GKE Hibernaut runtime image URI (env: HIBERNAUT_IMAGE).",
    )
    parser.add_argument(
        "--bench-image",
        default=os.environ.get("HIBERNAUT_BENCH_IMAGE", "pytorch/pytorch:2.8.0-cuda12.8-cudnn9-runtime"),
        help="PyTorch CUDA workload image for live smoke legs (env: HIBERNAUT_BENCH_IMAGE).",
    )
    parser.add_argument(
        "--results-dir",
        type=pathlib.Path,
        default=pathlib.Path(f"/tmp/hibernaut-smoke-results/v{VERSION_STR}"),
        help="Output directory for sanitized gate JSON reports (defaults to /tmp/hibernaut-smoke-results/v<VERSION> so smoke runs never overwrite committed results).",
    )
    return parser.parse_args(argv)


def _resolve_gate_list(gate_arg: str) -> list[str]:
    if gate_arg == "standard-5":
        return ["gate1", "gate2", "gate3", "gate4", "gate5"]
    if gate_arg == "all":
        return list(GATE_DEFINITIONS.keys())
    return [gate_arg]


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    selected_gates = _resolve_gate_list(args.gate)
    pnums = tuple(args.project_number)
    requested_legs = tuple(s.strip().upper() for s in args.legs.split(",") if s.strip())

    if args.sanitize:
        target: pathlib.Path = args.sanitize
        files = sorted(target.rglob("*.json")) if target.is_dir() else [target]
        for jf in files:
            data = json.loads(jf.read_text(encoding="utf-8"))
            save_sanitized_json(jf, data, extra_project_numbers=pnums)
        print(f"Sanitized {len(files)} JSON file(s) under {target}")
        return 0

    if args.verify_results:
        errs = verify_results_dir(args.verify_results, expected_digest=args.expected_digest)
        if errs:
            for err in errs:
                print(f"ERROR: {err}", file=sys.stderr)
            return 1
        print(f"OK: {args.verify_results} passed single-digest, pass-status, and sanitization checks.")
        return 0

    ctx = GateContext(
        project=args.project,
        cluster_prefix=args.cluster_prefix,
        snapshot_bucket_prefix=args.bucket_prefix,
        image=args.image,
        bench_image=args.bench_image,
        results_dir=args.results_dir,
        requested_legs=requested_legs,
    )

    if args.audit_zero_leaks:
        if not ctx.project:
            print("ERROR: --project (or GCP_PROJECT) is required for --audit-zero-leaks", file=sys.stderr)
            return 2
        rep = audit_zero_leaks(ctx)
        print(json.dumps(rep, indent=2))
        return 0 if rep["all_clean"] else 1

    if args.run:
        return run_selected_gates(selected_gates, ctx, dry_run=args.dry_run, extra_project_numbers=pnums)

    print_dry_run_plan(
        selected_gates,
        ctx.project,
        ctx.cluster_prefix,
        ctx.snapshot_bucket_prefix,
        ctx.image,
        ctx.results_dir,
        requested_legs=requested_legs,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
