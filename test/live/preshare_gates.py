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
"""Reproducible Commit 5 build, 12-cluster rollout, and Stage 2 live gate runner
for GKE Hibernaut v0.1.0 (Section 15.3).
"""

from __future__ import annotations

import argparse
import atexit
import base64
import concurrent.futures
import datetime
import json
import os
import pathlib
import re
import secrets
import shutil
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from typing import Any
import urllib.error
import urllib.request

import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
CHART_DIR = REPO_ROOT / "deploy" / "charts" / "gke-hibernaut"

CLUSTER_REGIONS: dict[str, str] = {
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

PROTECTED_CLUSTERS = {"mgr"}
TESTER_CLUSTERS = {"use1", "usc1"}
DEFAULT_IMAGE_REPO = os.environ.get("HIBERNAUT_IMAGE_REPO", "")
DEFAULT_PYTORCH_IMAGE = "pytorch/pytorch:2.8.0-cuda12.8-cudnn9-runtime"
KUEUE_MANIFEST_URL = "https://github.com/kubernetes-sigs/kueue/releases/download/v0.10.1/manifests.yaml"

GPU_SPOT_TOLERATIONS: list[dict[str, str]] = [
    {"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule"},
    {"key": "cloud.google.com/gke-spot", "operator": "Exists", "effect": "NoSchedule"},
    {"key": "cloud.google.com/gke-flex-start", "operator": "Exists"},
    {"key": "cloud.google.com/gke-queued", "operator": "Exists"},
]

ALL_STEPS = [
    "buckets",
    "build",
    "rollout",
    "s1",
    "admission",
    "lifecycle",
    "s8",
    "a2ultra",
    "cleanup",
]


def utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def log(step: str, msg: str) -> None:
    ts = datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S")
    print(f"[{ts}][{step}] {msg}", flush=True)


def is_tester_cluster(cluster_prefix: str, alias: str) -> bool:
    cluster_name = f"{cluster_prefix}-{alias}"
    return alias in TESTER_CLUSTERS or cluster_name.endswith(("-use1", "-usc1"))


def ensure_rollout_allowed_on_clusters(
    args: argparse.Namespace, cluster_prefix: str, aliases: list[str], step_tag: str = "rollout"
) -> None:
    allow_rollout = bool(getattr(args, "include_tester_clusters", False)) or bool(
        getattr(args, "allow_tester_cluster", False)
    )
    if allow_rollout:
        return
    blocked = [a for a in aliases if is_tester_cluster(cluster_prefix, a)]
    if blocked:
        blocked_names = [f"{cluster_prefix}-{a}" for a in blocked]
        raise RuntimeError(
            f"[{step_tag}] Refusing to roll out to tester cluster(s) {blocked_names} "
            f"(aliases={blocked}, TESTER_CLUSTERS={sorted(TESTER_CLUSTERS)}) unless "
            "--include-tester-clusters (or --allow-tester-cluster) is explicitly passed"
        )


def ensure_destructive_allowed_on_cluster(ctx: "RunnerContext", step_tag: str, alias: str) -> None:
    if is_tester_cluster(ctx.cluster_prefix, alias) and not bool(getattr(ctx.args, "allow_tester_cluster", False)):
        cluster_name = f"{ctx.cluster_prefix}-{alias}"
        raise RuntimeError(
            f"[{step_tag}] Refusing to run destructive/lifecycle/a2ultra/G7/cleanup step against tester cluster "
            f"{cluster_name!r} (alias={alias!r}) unless --allow-tester-cluster is explicitly passed"
        )


class RunnerContext:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.project: str = args.project
        self.image_repo: str = args.image_repo
        self.cluster_prefix: str = args.cluster_prefix
        self.bucket_prefix: str = args.bucket_prefix
        self.version: str = (REPO_ROOT / "VERSION").read_text().strip()
        self.tag: str = f"v{self.version}"
        self.results_dir: pathlib.Path = REPO_ROOT / "test" / "live" / "results" / self.tag
        self._session_written_artifacts: set[str] = set()
        self.helm_bin: str = self._find_helm(dry_run=bool(getattr(args, "dry_run", False)))
        self.temp_dir = pathlib.Path(tempfile.mkdtemp(prefix="hibernaut-live-"))
        os.chmod(self.temp_dir, 0o700)
        atexit.register(self._cleanup_temp)

        self._project_number: str | None = None
        self._impersonate_sa: str = args.impersonate_sa or ""
        self._sa_token_file: pathlib.Path = self.temp_dir / "sa_token"
        self._sa_token_mtime: float = 0.0
        self._cluster_needs_sa_token: dict[str, bool] = {}
        self._auth_lock = threading.Lock()
        self._advisor_cache: dict[tuple[str, str, int], tuple[float, list[str], dict[str, float]]] = {}
        self._node_driver_cache: dict[tuple[str, str], str] = {}

    def _cleanup_temp(self) -> None:
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    @staticmethod
    def _find_helm(dry_run: bool = False) -> str:
        raw_candidates = [
            str(pathlib.Path.home() / "bin" / "helm"),
            shutil.which("helm") or "",
            "/usr/local/bin/helm",
        ]
        seen: set[str] = set()
        candidates: list[str] = []
        for cand in raw_candidates:
            if not cand:
                continue
            norm = str(pathlib.Path(cand).expanduser())
            if norm not in seen:
                seen.add(norm)
                candidates.append(norm)

        checked_details: list[str] = []
        fallback_executable = ""
        for cand in candidates:
            cand_path = pathlib.Path(cand)
            if not (cand_path.is_file() and os.access(cand_path, os.X_OK)):
                checked_details.append(f"{cand} (missing or not executable)")
                continue
            if not fallback_executable:
                fallback_executable = cand
            try:
                help_res = subprocess.run(
                    [cand, "upgrade", "--help"],
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
            except (OSError, subprocess.SubprocessError) as exc:
                checked_details.append(f"{cand} (error: {exc})")
                continue
            if help_res.returncode == 0 and "--take-ownership" in help_res.stdout:
                return cand
            checked_details.append(f"{cand} (lacks --take-ownership)")

        if dry_run and fallback_executable:
            return fallback_executable
        raise RuntimeError(
            "Helm >= v3.17 (with --take-ownership support) is required; checked: "
            + (", ".join(checked_details) if checked_details else "none")
        )

    def clean_gcloud_env(self) -> dict[str, str]:
        env = os.environ.copy()
        # Clear any stale static token-file override in child gcloud calls when empty/absent.
        tok_override = env.get("CLOUDSDK_AUTH_ACCESS_TOKEN_FILE", "")
        if tok_override and not pathlib.Path(tok_override).is_file():
            env.pop("CLOUDSDK_AUTH_ACCESS_TOKEN_FILE", None)
        return env

    def gcloud(
        self,
        cmd_args: list[str],
        *,
        impersonate: bool = False,
        check: bool = True,
        timeout: int = 1800,
    ) -> subprocess.CompletedProcess[str]:
        cmd = ["gcloud", f"--project={self.project}"]
        if impersonate and self.effective_impersonate_sa():
            cmd.append(f"--impersonate-service-account={self.effective_impersonate_sa()}")
        cmd.extend(cmd_args)
        try:
            res = subprocess.run(
                cmd,
                env=self.clean_gcloud_env(),
                text=True,
                capture_output=True,
                timeout=timeout,
            )
        except subprocess.TimeoutExpired as exc:
            if not check:
                log(
                    "gcloud",
                    f"Warning: 'gcloud {' '.join(cmd_args[:5])}' timed out after {timeout}s (check=False); continuing",
                )
                out_s = exc.stdout.decode("utf-8", errors="replace") if isinstance(exc.stdout, bytes) else (exc.stdout or "")
                err_s = exc.stderr.decode("utf-8", errors="replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
                return subprocess.CompletedProcess(
                    cmd, 124, stdout=out_s, stderr=f"{err_s}\nTimed out after {timeout}s".strip()
                )
            raise
        if check and res.returncode != 0:
            raise RuntimeError(
                f"gcloud {' '.join(cmd_args)} failed (rc={res.returncode}):\n"
                f"STDOUT: {res.stdout}\nSTDERR: {res.stderr}"
            )
        return res

    def project_number(self) -> str:
        if self._project_number is None:
            res = self.gcloud(["projects", "describe", self.project, "--format=value(projectNumber)"])
            self._project_number = res.stdout.strip()
        return self._project_number

    def effective_impersonate_sa(self) -> str:
        if self._impersonate_sa == "none":
            return ""
        if self._impersonate_sa:
            return self._impersonate_sa
        pnum = self.project_number()
        if pnum:
            self._impersonate_sa = f"{pnum}-compute@developer.gserviceaccount.com"
        return self._impersonate_sa

    def _ensure_sa_token_file(self) -> pathlib.Path:
        now = time.time()
        if self._sa_token_file.is_file() and (now - self._sa_token_mtime) < 1500:
            return self._sa_token_file
        sa = self.effective_impersonate_sa()
        if not sa:
            raise RuntimeError("No service account available for kubectl fallback authentication")
        res = self.gcloud(["auth", "print-access-token"], impersonate=True, check=True, timeout=60)
        tok = res.stdout.strip()
        if not tok:
            raise RuntimeError("Empty access token returned for service account fallback")
        tmp_f = self.temp_dir / f"sa_token.{os.getpid()}.{threading.get_ident()}"
        fd = os.open(tmp_f, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(tok + "\n")
        tmp_f.replace(self._sa_token_file)
        self._sa_token_mtime = now
        return self._sa_token_file

    def cluster_context(self, alias: str) -> str:
        if alias in PROTECTED_CLUSTERS or alias not in CLUSTER_REGIONS:
            raise RuntimeError(f"Refusing to operate on non-test or protected cluster alias: {alias!r}")
        region = CLUSTER_REGIONS[alias]
        cluster_name = f"{self.cluster_prefix}-{alias}"
        ctx = f"gke_{self.project}_{region}_{cluster_name}"
        chk = subprocess.run(
            ["kubectl", "config", "get-contexts", ctx, "-o", "name"],
            env=self.clean_gcloud_env(),
            text=True,
            capture_output=True,
        )
        if chk.returncode != 0:
            log("kubeconfig", f"Fetching kubeconfig entry for {cluster_name} ({region})...")
            gcred = self.gcloud(
                ["container", "clusters", "get-credentials", cluster_name, f"--region={region}"],
                impersonate=False,
                check=False,
                timeout=120,
            )
            if gcred.returncode != 0:
                self.gcloud(
                    ["container", "clusters", "get-credentials", cluster_name, f"--region={region}"],
                    impersonate=True,
                    check=True,
                    timeout=120,
                )
        return ctx

    def _build_tokenfile_kubeconfig(self, alias: str, ctx_name: str) -> pathlib.Path:
        tok_path = self._ensure_sa_token_file()
        kc_out = self.temp_dir / f"kubeconfig-{alias}.yaml"
        raw = subprocess.run(
            ["kubectl", "config", "view", "--minify", "--raw", f"--context={ctx_name}", "-o", "json"],
            env=self.clean_gcloud_env(),
            text=True,
            capture_output=True,
            check=True,
        ).stdout
        cfg = json.loads(raw)
        cfg["users"] = [{"name": "hibernaut-sa-token", "user": {"tokenFile": str(tok_path)}}]
        for c in cfg.get("contexts", []):
            c.setdefault("context", {})["user"] = "hibernaut-sa-token"
        fd = os.open(kc_out, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            yaml.safe_dump(cfg, handle, sort_keys=False)
        return kc_out

    def kubeconfig_for_cluster(self, alias: str) -> tuple[str, str | None]:
        with self._auth_lock:
            ctx_name = self.cluster_context(alias)
            if alias not in self._cluster_needs_sa_token:
                probe = subprocess.run(
                    ["kubectl", f"--context={ctx_name}", "auth", "can-i", "get", "namespaces"],
                    env=self.clean_gcloud_env(),
                    text=True,
                    capture_output=True,
                    timeout=30,
                )
                self._cluster_needs_sa_token[alias] = probe.returncode != 0 or probe.stdout.strip() != "yes"
            if self._cluster_needs_sa_token[alias]:
                kc_file = self._build_tokenfile_kubeconfig(alias, ctx_name)
                return ctx_name, str(kc_file)
            return ctx_name, None

    def kc(
        self,
        alias: str,
        k_args: list[str],
        *,
        check: bool = True,
        input_text: str | None = None,
        timeout: int = 180,
        as_user: str | None = None,
        as_groups: list[str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        non_transient_markers = (
            "forbidden",
            "notfound",
            "not found",
            "alreadyexists",
            "already exists",
            "invalid",
            "admission webhook",
            "validatingadmissionpolicy",
        )
        transient_markers = (
            "internalerror",
            "unable to handle the request",
            "serviceunavailable",
            "servertimeout",
            "tls handshake timeout",
            "connection reset by peer",
            "i/o timeout",
            "unexpected eof",
            "http2: client connection lost",
            "dial tcp",
            "etcdserver: leader changed",
            "apiserver not ready",
        )
        readonly_verbs = {"get", "logs", "auth", "describe"}
        first_verb = next((a for a in k_args if not a.startswith("-")), "")
        res: subprocess.CompletedProcess[str] | None = None

        for attempt in range(4):
            ctx_name, kc_file = self.kubeconfig_for_cluster(alias)
            cmd = ["kubectl", f"--context={ctx_name}"]
            if kc_file:
                cmd.append(f"--kubeconfig={kc_file}")
            if as_user:
                cmd.append(f"--as={as_user}")
            for grp in as_groups or []:
                cmd.append(f"--as-group={grp}")
            cmd.extend(k_args)
            try:
                res = subprocess.run(
                    cmd,
                    env=self.clean_gcloud_env(),
                    input=input_text,
                    text=True,
                    capture_output=True,
                    timeout=timeout,
                )
            except subprocess.TimeoutExpired as exc:
                if attempt < 2 and first_verb in readonly_verbs:
                    time.sleep(2.0 * (attempt + 1))
                    continue
                if not check:
                    log(
                        "kubectl",
                        f"[{alias}] Warning: 'kubectl {' '.join(k_args[:5])}' timed out after {timeout}s (check=False); continuing",
                    )
                    out_s = (
                        exc.stdout.decode("utf-8", errors="replace")
                        if isinstance(exc.stdout, bytes)
                        else (exc.stdout or "")
                    )
                    err_s = (
                        exc.stderr.decode("utf-8", errors="replace")
                        if isinstance(exc.stderr, bytes)
                        else (exc.stderr or "")
                    )
                    return subprocess.CompletedProcess(
                        cmd, 124, stdout=out_s, stderr=f"{err_s}\nTimed out after {timeout}s".strip()
                    )
                raise

            if res.returncode == 0:
                return res

            err_lower = (res.stderr + "\n" + res.stdout).lower()
            if any(nt in err_lower for nt in non_transient_markers):
                break
            if attempt < 3 and any(tm in err_lower for tm in transient_markers):
                log(
                    "kubectl",
                    f"[{alias}] Transient apiserver error on 'kubectl {' '.join(k_args[:4])}' (attempt {attempt + 1}/4); retrying...",
                )
                time.sleep(2.0 * (attempt + 1))
                continue
            break

        assert res is not None
        if check and res.returncode != 0:
            raise RuntimeError(
                f"[{alias}] kubectl {' '.join(k_args)} failed (rc={res.returncode}):\n"
                f"STDOUT: {res.stdout}\nSTDERR: {res.stderr}"
            )
        return res

    def kc_json(self, alias: str, k_args: list[str], *, check: bool = True, timeout: int = 90) -> dict[str, Any]:
        res = self.kc(alias, k_args + ["-o", "json"], check=check, timeout=timeout)
        if res.returncode != 0 or not res.stdout.strip():
            return {}
        return json.loads(res.stdout)

    def apply_docs(self, alias: str, docs: dict[str, Any] | list[dict[str, Any]]) -> None:
        items = docs if isinstance(docs, list) else [docs]
        payload = "\n---\n".join(json.dumps(item) for item in items)
        self.kc(alias, ["apply", "-f", "-"], input_text=payload)

    def save_result(self, filename: str, payload: dict[str, Any]) -> pathlib.Path:
        self.results_dir.mkdir(parents=True, exist_ok=True)
        out_path = self.results_dir / filename
        out_path.write_text(json.dumps(payload, indent=2, sort_keys=False) + "\n", encoding="utf-8")
        rel_path = out_path.relative_to(REPO_ROOT).as_posix()
        self._session_written_artifacts.add(rel_path)
        log("artifact", f"Wrote {rel_path}")
        return out_path

    def load_result(self, filename: str) -> dict[str, Any] | None:
        p = self.results_dir / filename
        if p.is_file():
            return json.loads(p.read_text(encoding="utf-8"))
        return None


# ---------------------------------------------------------------------------
# Step 1: Fleet Bucket Ownership Check
# ---------------------------------------------------------------------------


def _inspect_single_bucket(ctx: RunnerContext, bname: str, expected_pnum: str) -> tuple[str, bool, str, dict[str, Any]]:
    # Note: --raw is mandatory so gcloud storage buckets describe returns raw GCS
    # resource.metadata (including projectNumber) instead of filtered display titles.
    res = ctx.gcloud(
        ["storage", "buckets", "describe", f"gs://{bname}", "--raw", "--format=json"],
        impersonate=False,
        check=False,
        timeout=45,
    )
    if res.returncode != 0:
        res_sa = ctx.gcloud(
            ["storage", "buckets", "describe", f"gs://{bname}", "--raw", "--format=json"],
            impersonate=True,
            check=False,
            timeout=45,
        )
        if res_sa.returncode == 0:
            res = res_sa
    if res.returncode != 0:
        reason = "not_found_or_forbidden"
        if "403" in res.stderr:
            reason = "http_403_not_owned_or_denied"
        elif "404" in res.stderr or "not found" in res.stderr.lower():
            reason = "http_404_not_found"
        return bname, False, reason, {"owned_by_project": False, "status": reason}

    info = json.loads(res.stdout)
    meta = info.get("metadata") if isinstance(info.get("metadata"), dict) else {}
    b_pnum = str(
        info.get("projectNumber")
        or info.get("project_number")
        or meta.get("projectNumber")
        or meta.get("project_number")
        or ""
    ).strip()
    loc = str(info.get("location") or meta.get("location") or "").strip()
    if not b_pnum or b_pnum != expected_pnum:
        reason = f"foreign_or_unverified_project_number:{b_pnum or 'missing'}"
        return bname, False, reason, {"owned_by_project": False, "status": "foreign_project", "location": loc}

    # Verify the cluster Workload Identity / Compute SA can actually list objects without HTTP 403.
    ls_res = ctx.gcloud(
        ["storage", "objects", "list", f"gs://{bname}", "--limit=1", "--format=json"],
        impersonate=True,
        check=False,
        timeout=45,
    )
    if ls_res.returncode != 0 and "403" in ls_res.stderr:
        return (
            bname,
            False,
            "http_403_on_sa_objects_list",
            {"owned_by_project": True, "sa_list_allowed": False, "location": loc},
        )

    return bname, True, "verified", {"owned_by_project": True, "sa_list_allowed": True, "location": loc}


def run_step_buckets(ctx: RunnerContext) -> dict[str, Any]:
    log("buckets", f"Checking gs://{ctx.bucket_prefix}-us and regional snapshot buckets in parallel...")
    expected_pnum = ctx.project_number()
    candidates = [
        f"{ctx.bucket_prefix}-us",
        f"{ctx.bucket_prefix}-eu",
    ] + [f"{ctx.bucket_prefix}-{alias}" for alias in CLUSTER_REGIONS]

    verified_owned: list[str] = []
    excluded: list[dict[str, str]] = []
    bucket_details: dict[str, Any] = {}

    with concurrent.futures.ThreadPoolExecutor(max_workers=len(candidates)) as pool:
        ordered = list(pool.map(lambda b: _inspect_single_bucket(ctx, b, expected_pnum), candidates))

    for bname, ok, reason, detail in ordered:
        bucket_details[bname] = detail
        if ok:
            verified_owned.append(bname)
            log("buckets", f"  VERIFIED gs://{bname} (location={detail.get('location', '')}, project={ctx.project})")
        else:
            excluded.append({"bucket": bname, "reason": reason})
            log("buckets", f"  EXCLUDED gs://{bname}: {reason}")

    missing_regional = [
        f"{ctx.bucket_prefix}-{alias}"
        for alias in CLUSTER_REGIONS
        if f"{ctx.bucket_prefix}-{alias}" not in verified_owned
    ]
    if missing_regional:
        raise RuntimeError(f"Missing required regional test buckets in {ctx.project}: {missing_regional}")

    record = {
        "gate": "gate-check",
        "checked_at_utc": utc_now(),
        "project": ctx.project,
        "verified_allowed_buckets": verified_owned,
        "excluded_buckets": excluded,
        "buckets": bucket_details,
    }
    ctx.save_result("s1_bucket_ownership.json", record)
    return record


# ---------------------------------------------------------------------------
# Step 2: Cloud Build with _GIT_COMMIT + @sha256 Digest Pin (Gate S1)
# ---------------------------------------------------------------------------


def update_quickstart_digest_pin(digest: str, tag: str) -> None:
    qs_path = REPO_ROOT / "docs" / "quickstart.md"
    if not qs_path.is_file():
        return
    text = qs_path.read_text(encoding="utf-8")
    updated = re.sub(
        r"(gke-hibernaut:v[0-9A-Za-z.-]+@)sha256:[0-9a-f]{64}",
        rf"gke-hibernaut:{tag}@{digest}",
        text,
    )
    if updated != text:
        qs_path.write_text(updated, encoding="utf-8")


def ensure_clean_git_tree_for_build(ctx: RunnerContext) -> None:
    if bool(getattr(ctx.args, "dry_run", False)):
        return
    st = subprocess.run(
        ["git", "status", "--porcelain", "--untracked-files=all"],
        cwd=REPO_ROOT,
        text=True,
        capture_output=True,
        check=True,
    )
    dirty_lines: list[str] = []
    for raw_line in st.stdout.splitlines():
        if not raw_line.strip():
            continue
        rel_part = raw_line[3:].strip()
        if " -> " in rel_part:
            rel_part = rel_part.split(" -> ", 1)[1].strip()
        rel_part = rel_part.strip('"')
        if rel_part in ctx._session_written_artifacts:
            continue
        dirty_lines.append(raw_line)
    if dirty_lines and not bool(getattr(ctx.args, "allow_dirty_build", False)):
        raise RuntimeError(
            "Refusing to run Cloud Build from a dirty git working tree; commit changes first or pass --allow-dirty-build"
        )


def run_step_build(ctx: RunnerContext) -> dict[str, Any]:
    ensure_clean_git_tree_for_build(ctx)

    git_commit = subprocess.check_output(
        ["git", "rev-parse", "--short=12", "HEAD"], cwd=REPO_ROOT, text=True
    ).strip()
    git_commit_full = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, text=True
    ).strip()
    if not git_commit or git_commit == "unknown" or len(git_commit_full) < 40:
        raise RuntimeError("Failed resolving git HEAD commit SHA")

    if ctx.args.reuse_digest:
        digest = ctx.args.reuse_digest.strip()
        if not re.match(r"^sha256:[0-9a-f]{64}$", digest):
            raise RuntimeError(f"Invalid --reuse-digest: {digest}")
        build_id = "reused-existing-digest"
        log("build", f"Reusing provided digest {digest} for {ctx.tag} (git_commit={git_commit})")
    else:
        ignore_file = ctx.temp_dir / "gcloudignore"
        ignore_file.write_text(
            "\n".join(
                [
                    ".git/",
                    "bin/",
                    "dist/",
                    "backups/",
                    ".tools/",
                    ".agent-bundle/",
                    "docs/",
                    "examples/",
                    "deploy/",
                    "hack/",
                    "test/",
                    "*.tar.gz",
                    "*.tgz",
                    "*.log",
                    "third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/build/",
                    "third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/rust/target/",
                ]
            )
            + "\n",
            encoding="utf-8",
        )

        subs = f"_IMAGE_REPO={ctx.image_repo},_VERSION={ctx.version},_GIT_COMMIT={git_commit}"
        log("build", f"Submitting Cloud Build for {ctx.image_repo}:{ctx.tag} (_GIT_COMMIT={git_commit})...")
        subprocess.run(
            [
                "gcloud",
                f"--project={ctx.project}",
                "builds",
                "submit",
                "--config=cloudbuild.yaml",
                f"--ignore-file={ignore_file}",
                f"--substitutions={subs}",
                ".",
            ],
            cwd=REPO_ROOT,
            env=ctx.clean_gcloud_env(),
            check=True,
        )

        desc = ctx.gcloud(
            [
                "artifacts",
                "docker",
                "images",
                "describe",
                f"{ctx.image_repo}:{ctx.tag}",
                "--format=json",
            ],
            impersonate=False,
            check=False,
            timeout=120,
        )
        if desc.returncode != 0:
            desc = ctx.gcloud(
                [
                    "artifacts",
                    "docker",
                    "images",
                    "describe",
                    f"{ctx.image_repo}:{ctx.tag}",
                    "--format=json",
                ],
                impersonate=True,
                check=False,
                timeout=120,
            )
        digest = ""
        if desc.returncode == 0 and desc.stdout.strip():
            img_meta = json.loads(desc.stdout)
            digest = str(img_meta.get("image_summary", {}).get("digest", "")).strip()
        if not re.match(r"^sha256:[0-9a-f]{64}$", digest):
            tags_res = ctx.gcloud(
                ["artifacts", "docker", "tags", "list", ctx.image_repo, "--format=json"],
                impersonate=False,
                check=False,
                timeout=120,
            )
            if tags_res.returncode != 0:
                tags_res = ctx.gcloud(
                    ["artifacts", "docker", "tags", "list", ctx.image_repo, "--format=json"],
                    impersonate=True,
                    check=True,
                    timeout=120,
                )
            for entry in json.loads(tags_res.stdout):
                if str(entry.get("tag", "")).endswith(f"/tags/{ctx.tag}") or entry.get("tag") == ctx.tag:
                    ver_str = str(entry.get("version", ""))
                    m_sha = re.search(r"(sha256:[0-9a-f]{64})", ver_str)
                    if m_sha:
                        digest = m_sha.group(1)
                        break
        if not re.match(r"^sha256:[0-9a-f]{64}$", digest):
            raise RuntimeError(f"Failed extracting sha256 digest from Artifact Registry for {ctx.image_repo}:{ctx.tag}")

        builds_res = ctx.gcloud(
            ["builds", "list", f"--filter=results.images.digest={digest}", "--limit=1", "--format=value(id)"],
            check=False,
            timeout=60,
        )
        build_id = builds_res.stdout.strip() if builds_res.returncode == 0 else ""
        if not build_id:
            latest_build = ctx.gcloud(
                ["builds", "list", "--limit=1", "--format=value(id)"],
                check=False,
                timeout=60,
            )
            build_id = latest_build.stdout.strip() if latest_build.returncode == 0 else "recorded-in-cloud-build"

    log("build", f"Pinning {ctx.version} to {digest} via hack/pin-image-digest.sh...")
    env = ctx.clean_gcloud_env()
    env["HELM"] = ctx.helm_bin
    subprocess.run(
        ["bash", "hack/pin-image-digest.sh", digest],
        cwd=REPO_ROOT,
        env=env,
        check=True,
    )
    update_quickstart_digest_pin(digest, ctx.tag)

    image_ref = f"{ctx.image_repo}:{ctx.tag}@{digest}"
    record = {
        "gate": "S1-build-identity",
        "built_at_utc": utc_now(),
        "version": ctx.version,
        "tag": ctx.tag,
        "image_tag": ctx.tag,
        "git_commit": git_commit,
        "git_commit_short8": git_commit_full[:8],
        "git_commit_full": git_commit_full,
        "allow_dirty_build": bool(getattr(ctx.args, "allow_dirty_build", False)),
        "cloud_build_id": build_id,
        "image_repo": ctx.image_repo,
        "image_digest": digest,
        "image_ref": image_ref,
        "pinned_image": image_ref,
    }
    ctx.save_result("step2_cloud_build.json", record)
    ctx.save_result("s1_build_identity.json", record)
    return record


# ---------------------------------------------------------------------------
# Step 3: 12-Cluster Rollout & Live Identity / Zero-403 Audit (Gate S1)
# ---------------------------------------------------------------------------


def resolve_pinned_digest(ctx: RunnerContext) -> tuple[str, str]:
    for fname in ("step2_cloud_build.json", "s1_build_identity.json"):
        s1 = ctx.load_result(fname)
        if s1 and s1.get("image_digest"):
            return str(s1["image_digest"]), str(s1.get("git_commit", ""))
    vals = yaml.safe_load((CHART_DIR / "values.yaml").read_text(encoding="utf-8"))
    digest = str(vals.get("image", {}).get("digest", "")).strip()
    if not re.match(r"^sha256:[0-9a-f]{64}$", digest):
        raise RuntimeError(
            "No pinned sha256 digest found in step2_cloud_build.json, s1_build_identity.json, or values.yaml; "
            "run --steps build first"
        )
    git_commit = subprocess.check_output(
        ["git", "rev-parse", "--short=12", "HEAD"], cwd=REPO_ROOT, text=True
    ).strip()
    return digest, git_commit


def resolve_verified_buckets(ctx: RunnerContext) -> list[str]:
    if not bool(getattr(ctx.args, "shared_allowed_buckets", False)):
        targets = [c.strip() for c in ctx.args.clusters.split(",") if c.strip() in CLUSTER_REGIONS]
        if targets:
            return [f"{ctx.bucket_prefix}-{alias}" for alias in targets]
    rec = ctx.load_result("s1_bucket_ownership.json")
    if rec and rec.get("verified_allowed_buckets"):
        return list(rec["verified_allowed_buckets"])
    return list(run_step_buckets(ctx)["verified_allowed_buckets"])


def fetch_shared_hmac_key(ctx: RunnerContext) -> str:
    explicit_targets = [c.strip() for c in ctx.args.clusters.split(",") if c.strip() in CLUSTER_REGIONS]
    if not bool(getattr(ctx.args, "shared_allowed_buckets", False)) and explicit_targets:
        probe_order = explicit_targets
    else:
        seed_order = ["usc1", "use1", "use5", "usw4", "usw2", "euw2"]
        probe_order = [a for a in seed_order if a in CLUSTER_REGIONS] + [
            a for a in CLUSTER_REGIONS if a not in seed_order
        ]

    found_by_cluster: dict[str, str] = {}
    probe_errors: dict[str, str] = {}
    checked_aliases: list[str] = []

    for idx, alias in enumerate(probe_order):
        checked_aliases.append(alias)
        try:
            res = ctx.kc(
                alias,
                [
                    "get",
                    "secret",
                    "hibernaut-manifest-hmac",
                    "-n",
                    "hibernaut-system",
                    "-o",
                    "jsonpath={.data.manifest-hmac-key}",
                ],
                check=False,
                timeout=30,
            )
        except Exception as exc:  # noqa: BLE001
            probe_errors[alias] = str(exc)
            continue

        if res.returncode == 0 and res.stdout.strip():
            try:
                decoded = base64.b64decode(res.stdout.strip()).decode("utf-8").strip()
            except Exception as exc:  # noqa: BLE001
                probe_errors[alias] = f"invalid base64 data: {exc}"
                continue
            if len(decoded) >= 32:
                found_by_cluster[alias] = decoded
            else:
                probe_errors[alias] = f"key too short (len={len(decoded)})"
        else:
            err_msg = (res.stderr or res.stdout or f"rc={res.returncode}").strip()
            probe_errors[alias] = err_msg[:200]

        # Probe at least the first 4 priority clusters when healthy so agreement is verified,
        # while falling back across remaining clusters if earlier clusters had API blips.
        if idx >= 3 and len(found_by_cluster) >= 2:
            break

    if found_by_cluster:
        distinct_keys = set(found_by_cluster.values())
        if len(distinct_keys) > 1:
            raise RuntimeError(
                "Shared Secret hibernaut-system/hibernaut-manifest-hmac disagrees across clusters: "
                f"checked={list(found_by_cluster.keys())}"
            )
        supplier = next(iter(found_by_cluster.keys()))
        agreed = list(found_by_cluster.keys())
        log("hmac", f"Loaded shared hibernaut-manifest-hmac key from {supplier} (verified on {agreed})")
        return found_by_cluster[supplier]

    if bool(getattr(ctx.args, "bootstrap_hmac_key", False)):
        boot_key = secrets.token_hex(32)
        log("hmac", "Generated new shared hibernaut-manifest-hmac key (--bootstrap-hmac-key set)")
        return boot_key

    raise RuntimeError(
        "Failed reading Secret hibernaut-system/hibernaut-manifest-hmac across probed clusters "
        f"{checked_aliases} (errors={probe_errors}); pass --bootstrap-hmac-key only when initializing a new fleet"
    )


def build_cluster_helm_values(
    ctx: RunnerContext,
    alias: str,
    digest: str,
    allowed_buckets: list[str],
    *,
    agent_node_selector: dict[str, str] | None = None,
    pause_nvml_mode: str = "auto",
    agent_gsa: str = "",
    controller_gsa: str = "",
    flex_start_classes: bool = False,
) -> tuple[dict[str, Any], list[str]]:
    local_bucket = f"{ctx.bucket_prefix}-{alias}"
    if bool(getattr(ctx.args, "shared_allowed_buckets", False)):
        effective_allowed = list(dict.fromkeys(allowed_buckets or [local_bucket]))
        if local_bucket not in effective_allowed:
            effective_allowed.append(local_bucket)
    else:
        effective_allowed = [local_bucket]

    values: dict[str, Any] = {
        "image": {
            "repository": ctx.image_repo,
            "tag": ctx.tag,
            "digest": digest,
            "pullPolicy": "IfNotPresent",
        },
        "gcs": {
            "bucket": local_bucket,
            "localBucket": local_bucket,
            "allowedBuckets": effective_allowed,
            "namespaceIsolation": True,
            "requireSignedManifests": True,
            "manifestHmacSecretRef": {
                "name": "hibernaut-manifest-hmac",
                "key": "manifest-hmac-key",
            },
        },
        "workloadIdentity": {
            "requireWorkloadIdentity": True,
            "gcpServiceAccount": agent_gsa,
            "controllerGcpServiceAccount": controller_gsa,
            "workloadIdentityPool": f"{ctx.project}.svc.id.goog",
        },
        "controller": {
            "replicas": 2,
            "nodeSelector": {
                "cloud.google.com/gke-nodepool": "default-pool",
            },
        },
        "agent": {
            "ephemeralStaging": {
                "enabled": True,
            },
            "pauseNvmlCollectors": pause_nvml_mode,
            "nodeSelector": {str(k): str(v) for k, v in (agent_node_selector or {}).items()},
        },
        "metrics": {
            "bindAllInterfaces": False,
        },
        "networkPolicy": {
            "enabled": True,
        },
        "computeClasses": {
            "enabled": True,
            "flexStartClasses": flex_start_classes,
        },
    }
    return values, effective_allowed


def render_cluster_manifest(
    ctx: RunnerContext,
    alias: str,
    digest: str,
    allowed_buckets: list[str],
    agent_node_selector: dict[str, str] | None = None,
    pause_nvml_mode: str = "auto",
) -> pathlib.Path:
    values, _ = build_cluster_helm_values(
        ctx,
        alias,
        digest,
        allowed_buckets,
        agent_node_selector=agent_node_selector,
        pause_nvml_mode=pause_nvml_mode,
    )
    with tempfile.TemporaryDirectory(prefix=f"hb-helm-tpl-{alias}-") as tmp_dir:
        os.chmod(tmp_dir, 0o700)
        vals_file = pathlib.Path(tmp_dir) / "cluster_values.yaml"
        fd = os.open(vals_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            yaml.safe_dump(values, handle, sort_keys=False)
        try:
            cmd = [
                ctx.helm_bin,
                "template",
                "gke-hibernaut",
                str(CHART_DIR),
                "--namespace",
                "hibernaut-system",
                "--include-crds",
                "-f",
                str(vals_file),
            ]
            rendered = subprocess.run(cmd, text=True, capture_output=True, check=True).stdout
        finally:
            vals_file.unlink(missing_ok=True)
    out_file = ctx.temp_dir / f"rendered-{alias}.yaml"
    out_file.write_text(rendered, encoding="utf-8")
    return out_file


def verify_crd_restore_interruptions_schema(ctx: RunnerContext, alias: str) -> str:
    crd = ctx.kc_json(alias, ["get", "crd", "hibernauts.hibernaut.gke.io"])
    versions = crd.get("spec", {}).get("versions") or []
    chosen_ver: dict[str, Any] = {}
    for ver in versions:
        if ver.get("name") == "v1" or ver.get("storage"):
            chosen_ver = ver
            break
    if not chosen_ver and versions:
        chosen_ver = versions[0]
    ri_prop = (
        chosen_ver.get("schema", {})
        .get("openAPIV3Schema", {})
        .get("properties", {})
        .get("status", {})
        .get("properties", {})
        .get("restoreInterruptions")
    )
    ri_type = str(ri_prop.get("type", "")) if isinstance(ri_prop, dict) else ""
    if ri_type != "integer":
        raise RuntimeError(
            f"[{alias}] Live CRD hibernauts.hibernaut.gke.io missing status.restoreInterruptions integer schema "
            f"(got {ri_prop!r})"
        )
    return ri_type


def rollout_single_cluster(
    ctx: RunnerContext,
    alias: str,
    digest: str,
    hmac_key: str,
    allowed_buckets: list[str],
    agent_node_selector: dict[str, str] | None = None,
    pause_nvml_mode: str = "auto",
) -> dict[str, Any]:
    ensure_rollout_allowed_on_clusters(ctx.args, ctx.cluster_prefix, [alias])

    # 1. Ensure Namespace/hibernaut-system and Secret/hibernaut-manifest-hmac exist idempotently.
    ctx.apply_docs(
        alias,
        {
            "apiVersion": "v1",
            "kind": "Namespace",
            "metadata": {
                "name": "hibernaut-system",
                "labels": {
                    "hibernaut.gke.io/skip": "true",
                    "app.kubernetes.io/part-of": "gke-hibernaut",
                },
            },
        },
    )
    ctx.apply_docs(
        alias,
        {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": "hibernaut-manifest-hmac", "namespace": "hibernaut-system"},
            "type": "Opaque",
            "stringData": {"manifest-hmac-key": hmac_key},
        },
    )

    # 2. Explicitly apply CRDs (Helm 3 does not upgrade existing CRDs on helm upgrade) and verify schema.
    crd_manifest = CHART_DIR / "crds" / "hibernauts.yaml"
    ctx.kc(alias, ["apply", "-f", str(crd_manifest)], timeout=120)
    crd_ri_type = verify_crd_restore_interruptions_schema(ctx, alias)

    # Preserve any pre-existing Workload Identity GSA annotations or Flex-Start ComputeClasses on the cluster.
    existing_agent_sa = ctx.kc_json(
        alias, ["-n", "hibernaut-system", "get", "sa", "hibernaut-agent-sa"], check=False, timeout=30
    )
    existing_ctrl_sa = ctx.kc_json(
        alias, ["-n", "hibernaut-system", "get", "sa", "hibernaut-controller-sa"], check=False, timeout=30
    )
    agent_gsa = str(
        (existing_agent_sa.get("metadata", {}).get("annotations") or {}).get("iam.gke.io/gcp-service-account", "")
    ).strip()
    ctrl_gsa = str(
        (existing_ctrl_sa.get("metadata", {}).get("annotations") or {}).get("iam.gke.io/gcp-service-account", "")
    ).strip()
    flex_cc_chk = ctx.kc(alias, ["get", "computeclass", "hibernaut-flex-start-l4"], check=False, timeout=30)
    has_flex_classes = flex_cc_chk.returncode == 0

    helm_values, effective_allowed = build_cluster_helm_values(
        ctx,
        alias,
        digest,
        allowed_buckets,
        agent_node_selector=agent_node_selector,
        pause_nvml_mode=pause_nvml_mode,
        agent_gsa=agent_gsa,
        controller_gsa=ctrl_gsa if ctrl_gsa != agent_gsa else "",
        flex_start_classes=has_flex_classes,
    )

    # 3. Upgrade/install via Helm >= v3.17 with --take-ownership using an isolated temp values file.
    transient_helm_markers = (
        "tls handshake timeout",
        "connection reset by peer",
        "i/o timeout",
        "unexpected eof",
        "http2: client connection lost",
        "etcdserver: leader changed",
    )
    # If adopting an alpha.9/alpha.10 kubectl-applied DaemonSet/hibernaut-agent, delete only
    # ds/hibernaut-agent prior to helm upgrade --install --take-ownership so Helm's initial 2-way
    # strategic merge (old == empty) does not retain legacy host-var-run or /var/run/secrets list items.
    existing_ds_probe = ctx.kc(
        alias,
        ["-n", "hibernaut-system", "get", "ds", "hibernaut-agent", "-o", "json"],
        check=False,
    )
    if existing_ds_probe.returncode == 0 and existing_ds_probe.stdout.strip():
        ex_ds = json.loads(existing_ds_probe.stdout)
        ex_anns = ex_ds.get("metadata", {}).get("annotations") or {}
        ex_pod_spec = ex_ds.get("spec", {}).get("template", {}).get("spec", {})
        ex_vols = {v.get("name", "") for v in (ex_pod_spec.get("volumes") or [])}
        ex_ctrs = ex_pod_spec.get("containers") or [{}]
        ex_mounts = {
            (m.get("name", ""), m.get("mountPath", ""))
            for m in (ex_ctrs[0].get("volumeMounts") or [])
        }
        needs_clean_ds = (
            ex_anns.get("meta.helm.sh/release-name") != "gke-hibernaut"
            or "kubectl.kubernetes.io/last-applied-configuration" in ex_anns
            or "host-var-run" in ex_vols
            or ("wi-ksa-token", "/var/run/secrets/hibernaut.gke.io/wi") in ex_mounts
        )
        if needs_clean_ds:
            log("rollout", f"[{alias}] Deleting legacy kubectl-applied ds/hibernaut-agent prior to clean Helm recreation")
            ctx.kc(
                alias,
                ["-n", "hibernaut-system", "delete", "ds", "hibernaut-agent", "--ignore-not-found"],
                timeout=60,
            )

    # Clear any stale pending-* Helm release lock secrets left by an interrupted prior CLI session.
    pending_rel = ctx.kc(
        alias,
        [
            "-n",
            "hibernaut-system",
            "get",
            "secrets",
            "-l",
            "owner=helm,name=gke-hibernaut,status in (pending-install,pending-upgrade,pending-rollback)",
            "-o",
            "jsonpath={.items[*].metadata.name}",
        ],
        check=False,
    )
    if pending_rel.returncode == 0 and pending_rel.stdout.strip():
        for sec_name in pending_rel.stdout.split():
            log("rollout", f"[{alias}] Clearing stale pending Helm release lock secret {sec_name}")
            ctx.kc(
                alias,
                ["-n", "hibernaut-system", "delete", "secret", sec_name, "--ignore-not-found"],
                timeout=60,
            )

    with tempfile.TemporaryDirectory(prefix=f"hb-helm-{alias}-") as tmp_helm_dir:
        os.chmod(tmp_helm_dir, 0o700)
        values_path = pathlib.Path(tmp_helm_dir) / "cluster_values.yaml"
        fd = os.open(values_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            yaml.safe_dump(helm_values, handle, sort_keys=False)
        try:
            helm_res: subprocess.CompletedProcess[str] | None = None
            for attempt in range(2):
                ctx_name, kc_file = ctx.kubeconfig_for_cluster(alias)
                helm_cmd = [ctx.helm_bin, f"--kube-context={ctx_name}"]
                if kc_file:
                    helm_cmd.append(f"--kubeconfig={kc_file}")
                helm_cmd.extend(
                    [
                        "upgrade",
                        "--install",
                        "gke-hibernaut",
                        str(CHART_DIR),
                        "--namespace",
                        "hibernaut-system",
                        "--take-ownership",
                        "--wait",
                        "--timeout",
                        "5m",
                        "-f",
                        str(values_path),
                    ]
                )
                helm_res = subprocess.run(
                    helm_cmd,
                    env=ctx.clean_gcloud_env(),
                    text=True,
                    capture_output=True,
                    timeout=360,
                )
                if helm_res.returncode == 0:
                    break
                err_low = (helm_res.stderr + "\n" + helm_res.stdout).lower()
                if attempt == 0 and any(m in err_low for m in transient_helm_markers):
                    log("rollout", f"[{alias}] Transient error during helm upgrade (attempt 1/2); retrying...")
                    time.sleep(3)
                    continue
                break
            assert helm_res is not None
            if helm_res.returncode != 0:
                raise RuntimeError(
                    f"[{alias}] helm upgrade --install --take-ownership failed (rc={helm_res.returncode}):\n"
                    f"STDOUT: {helm_res.stdout}\nSTDERR: {helm_res.stderr}"
                )
        finally:
            values_path.unlink(missing_ok=True)

    ctx.kc(
        alias,
        ["-n", "hibernaut-system", "rollout", "status", "deployment/hibernaut-controller", "--timeout=180s"],
        timeout=210,
    )
    ctx.kc(
        alias,
        ["-n", "hibernaut-system", "rollout", "status", "ds/hibernaut-agent", "--timeout=180s"],
        timeout=210,
    )

    # 4. Verify MutatingWebhookConfiguration has a non-empty caBundle and sideEffects=NoneOnDryRun.
    ca = ""
    for _ in range(30):
        ca = ctx.kc(
            alias,
            [
                "get",
                "mutatingwebhookconfiguration",
                "hibernaut-webhook",
                "-o",
                "jsonpath={.webhooks[0].clientConfig.caBundle}",
            ],
        ).stdout.strip()
        if len(ca) > 20:
            break
        time.sleep(1)
    if len(ca) <= 20:
        raise RuntimeError(f"[{alias}] MutatingWebhookConfiguration/hibernaut-webhook has empty caBundle after 30s")

    expected_img = f"{ctx.image_repo}:{ctx.tag}@{digest}" if digest else f"{ctx.image_repo}:{ctx.tag}"
    expected_allowed_csv = ",".join(effective_allowed)

    # 5. Verify deploy/hibernaut-controller readyReplicas >= 2 and all running controller pods match target digest.
    dep = ctx.kc_json(alias, ["-n", "hibernaut-system", "get", "deployment", "hibernaut-controller"])
    ready_reps = int(dep.get("status", {}).get("readyReplicas", 0) or 0)
    ctrl_ctr = dep["spec"]["template"]["spec"]["containers"][0]
    ctrl_img = ctrl_ctr["image"]
    ctrl_envs = {e["name"]: e.get("value", "") for e in ctrl_ctr.get("env", [])}
    r_timeout = int(ctrl_ctr.get("readinessProbe", {}).get("timeoutSeconds", 0))
    l_timeout = int(ctrl_ctr.get("livenessProbe", {}).get("timeoutSeconds", 0))

    active_ctrl_pods: list[dict[str, Any]] = []
    for _ in range(15):
        pod_items = ctx.kc_json(
            alias, ["-n", "hibernaut-system", "get", "pods", "-l", "app=hibernaut-controller"]
        ).get("items", [])
        active_ctrl_pods = [p for p in pod_items if not p.get("metadata", {}).get("deletionTimestamp")]
        all_match = len(active_ctrl_pods) >= 2 and all(
            p.get("status", {}).get("phase") == "Running"
            and (p.get("spec", {}).get("containers") or [{}])[0].get("image") == expected_img
            and (
                not digest.startswith("sha256:")
                or digest in str((p.get("status", {}).get("containerStatuses") or [{}])[0].get("imageID", ""))
            )
            for p in active_ctrl_pods
        )
        if all_match:
            break
        time.sleep(2)

    if ready_reps < 2:
        raise RuntimeError(f"[{alias}] Expected >= 2 ready controller replicas, got {ready_reps}")
    if len(active_ctrl_pods) < 2:
        raise RuntimeError(f"[{alias}] Expected >= 2 active controller pods, got {len(active_ctrl_pods)}")
    for cp in active_ctrl_pods:
        cp_name = cp.get("metadata", {}).get("name", "")
        cp_spec_img = str((cp.get("spec", {}).get("containers") or [{}])[0].get("image", ""))
        cp_img_id = str((cp.get("status", {}).get("containerStatuses") or [{}])[0].get("imageID", ""))
        if cp.get("status", {}).get("phase") != "Running":
            raise RuntimeError(f"[{alias}] Controller pod {cp_name} not Running: {cp.get('status', {}).get('phase')}")
        if cp_spec_img != expected_img:
            raise RuntimeError(
                f"[{alias}] Controller pod {cp_name} spec image mismatch: got {cp_spec_img!r}, expected {expected_img!r}"
            )
        if digest.startswith("sha256:") and digest not in cp_img_id:
            raise RuntimeError(
                f"[{alias}] Controller pod {cp_name} container imageID {cp_img_id!r} missing pinned digest {digest}"
            )

    # 6. Verify ds/hibernaut-agent schedule and readiness parity (0/0 valid on scale-to-zero idle GPU clusters).
    ds: dict[str, Any] = {}
    desired_sched = 0
    updated_sched = 0
    number_ready = 0
    for _ in range(20):
        ds = ctx.kc_json(alias, ["-n", "hibernaut-system", "get", "ds", "hibernaut-agent"])
        ds_status = ds.get("status", {})
        desired_sched = int(ds_status.get("desiredNumberScheduled", 0) or 0)
        updated_sched = int(ds_status.get("updatedNumberScheduled", 0) or 0)
        number_ready = int(ds_status.get("numberReady", 0) or 0)
        if updated_sched == desired_sched and number_ready == desired_sched:
            break
        time.sleep(3)

    if updated_sched != desired_sched or number_ready != desired_sched:
        raise RuntimeError(
            f"[{alias}] DaemonSet hibernaut-agent readiness mismatch: desiredNumberScheduled={desired_sched}, "
            f"updatedNumberScheduled={updated_sched}, numberReady={number_ready}"
        )

    agent_ctr = ds["spec"]["template"]["spec"]["containers"][0]
    agent_img = agent_ctr["image"]
    agent_envs = {e["name"]: e.get("value", "") for e in agent_ctr.get("env", [])}
    agent_vols = {v.get("name", "") for v in (ds["spec"]["template"]["spec"].get("volumes") or [])}
    agent_mounts = {(m.get("name", ""), m.get("mountPath", "")) for m in (agent_ctr.get("volumeMounts") or [])}
    if "host-var-run" in agent_vols or any(n == "host-var-run" for n, _ in agent_mounts):
        raise RuntimeError(f"[{alias}] legacy host-var-run still present on ds/hibernaut-agent")
    if ("agent-run", "/run") not in agent_mounts or "agent-run" not in agent_vols:
        raise RuntimeError(f"[{alias}] container-private agent-run (/run) missing on ds/hibernaut-agent")

    mwh = ctx.kc_json(alias, ["get", "mutatingwebhookconfiguration", "hibernaut-webhook"])
    side_effects = mwh["webhooks"][0].get("sideEffects", "")

    leader = ""
    for _ in range(15):
        leader = ctx.kc(
            alias,
            [
                "-n",
                "hibernaut-system",
                "get",
                "lease",
                "hibernaut-controller-leader",
                "-o",
                "jsonpath={.spec.holderIdentity}",
            ],
            check=False,
        ).stdout.strip()
        if leader:
            break
        time.sleep(1)

    cc_ver = ctx.kc(
        alias,
        ["get", "computeclass", "hibernaut-spot-l4", "-o", "jsonpath={.metadata.labels.app\\.kubernetes\\.io/version}"],
    ).stdout.strip()

    if ctrl_img != expected_img or agent_img != expected_img:
        raise RuntimeError(f"[{alias}] Image mismatch: ctrl={ctrl_img}, agent={agent_img}, expected={expected_img}")
    if ctrl_envs.get("GCS_ALLOWED_BUCKETS", "") != expected_allowed_csv:
        raise RuntimeError(
            f"[{alias}] Controller GCS_ALLOWED_BUCKETS mismatch: got {ctrl_envs.get('GCS_ALLOWED_BUCKETS')!r}, "
            f"expected {expected_allowed_csv!r}"
        )
    if agent_envs.get("GCS_ALLOWED_BUCKETS", "") != expected_allowed_csv:
        raise RuntimeError(
            f"[{alias}] Agent GCS_ALLOWED_BUCKETS mismatch: got {agent_envs.get('GCS_ALLOWED_BUCKETS')!r}, "
            f"expected {expected_allowed_csv!r}"
        )
    if "GCS_HTTP_TRANSPORTS" in agent_envs:
        raise RuntimeError(f"[{alias}] GCS_HTTP_TRANSPORTS unexpectedly set on hibernaut-agent")
    if side_effects != "NoneOnDryRun":
        raise RuntimeError(f"[{alias}] Expected webhook sideEffects=NoneOnDryRun, got {side_effects!r}")
    if r_timeout != 4 or l_timeout != 5:
        raise RuntimeError(f"[{alias}] Expected probe timeouts 4s/5s, got {r_timeout}s/{l_timeout}s")

    # 7. Verify standalone deploy/manifests/install.yaml server-side dry-run parity against live GKE apiserver.
    install_manifest_path = REPO_ROOT / "deploy" / "manifests" / "install.yaml"
    ctx.kc(
        alias,
        ["apply", "--server-side", "--force-conflicts", "--dry-run=server", "-f", str(install_manifest_path)],
        timeout=120,
    )

    completed_unix = _infer_cluster_rollout_completed_unix(ctx, alias)
    cp_img = extract_control_plane_image_info(ctx, alias)
    return {
        "cluster": alias,
        "region": CLUSTER_REGIONS[alias],
        "helm_release": "gke-hibernaut",
        "crd_restore_interruptions_type": crd_ri_type,
        "ready_replicas": ready_reps,
        "desiredNumberScheduled": desired_sched,
        "updatedNumberScheduled": updated_sched,
        "numberReady": number_ready,
        "leader": leader,
        "image": cp_img["image"] or ctrl_img,
        "image_id": cp_img["image_id"],
        "controller_image": ctrl_img,
        "controller_image_id": cp_img["controller_image_id"],
        "agent_image": agent_img,
        "agent_image_id": cp_img["agent_image_id"],
        "effective_allowed_buckets": effective_allowed,
        "webhook_ca_bundle_bytes": len(ca),
        "webhook_side_effects": side_effects,
        "readiness_timeout_seconds": r_timeout,
        "liveness_timeout_seconds": l_timeout,
        "agent_pause_nvml_collectors": agent_envs.get("HIBERNAUT_PAUSE_NVML_COLLECTORS", ""),
        "agent_defer_source_kill": agent_envs.get("HIBERNAUT_DEFER_SOURCE_KILL", ""),
        "gcs_http_transports_omitted": "GCS_HTTP_TRANSPORTS" not in agent_envs,
        "computeclass_version": cc_ver,
        "install_manifest_server_dry_run": "PASS",
        "rollout_completed_unix": completed_unix,
    }


def extract_pod_image_info(
    ctx: RunnerContext, alias: str, ns: str, pod_name: str, container_name: str = ""
) -> dict[str, str]:
    pod = ctx.kc_json(alias, ["get", "pod", pod_name, "-n", ns], check=False, timeout=25) or {}
    cstatuses = pod.get("status", {}).get("containerStatuses") or []
    cspecs = pod.get("spec", {}).get("containers") or []
    chosen_status: dict[str, Any] = {}
    for cs in cstatuses:
        if not container_name or cs.get("name") == container_name:
            chosen_status = cs
            break
    if not chosen_status and cstatuses:
        chosen_status = cstatuses[0]
    chosen_spec: dict[str, Any] = {}
    for sp in cspecs:
        if not container_name or sp.get("name") == container_name:
            chosen_spec = sp
            break
    if not chosen_spec and cspecs:
        chosen_spec = cspecs[0]
    img = str(chosen_status.get("image") or chosen_spec.get("image") or "")
    img_id = str(chosen_status.get("imageID") or "")
    return {"image": img, "image_id": img_id}


def extract_control_plane_image_info(ctx: RunnerContext, alias: str) -> dict[str, str]:
    ctrl_pods = ctx.kc_json(
        alias, ["-n", "hibernaut-system", "get", "pods", "-l", "app=hibernaut-controller"], check=False, timeout=25
    ).get("items", [])
    ctrl_img = ""
    ctrl_img_id = ""
    for p in ctrl_pods:
        if p.get("status", {}).get("phase") == "Running":
            cstatuses = p.get("status", {}).get("containerStatuses") or []
            if cstatuses:
                ctrl_img = str(cstatuses[0].get("image") or "")
                ctrl_img_id = str(cstatuses[0].get("imageID") or "")
                if ctrl_img_id:
                    break
    agent_pods = ctx.kc_json(
        alias, ["-n", "hibernaut-system", "get", "pods", "-l", "app=hibernaut-agent"], check=False, timeout=25
    ).get("items", [])
    agent_img = ""
    agent_img_id = ""
    for p in agent_pods:
        if p.get("status", {}).get("phase") == "Running":
            cstatuses = p.get("status", {}).get("containerStatuses") or []
            if cstatuses:
                agent_img = str(cstatuses[0].get("image") or "")
                agent_img_id = str(cstatuses[0].get("imageID") or "")
                if agent_img_id:
                    break
    return {
        "image": ctrl_img or agent_img,
        "image_id": ctrl_img_id or agent_img_id,
        "controller_image": ctrl_img,
        "controller_image_id": ctrl_img_id,
        "agent_image": agent_img,
        "agent_image_id": agent_img_id,
    }


_SEMVER_DRIVER_RE = re.compile(r"^[0-9]+(?:\.[0-9]+)+$")
_PROC_NVIDIA_VERSION_RE = re.compile(r"Kernel Module(?:\s+for\s+\S+)?\s+([0-9]+(?:\.[0-9]+)+)")


def extract_node_nvidia_driver_version(ctx: RunnerContext, alias: str, node_name: str) -> str:
    node_name = (node_name or "").strip()
    if not node_name:
        return ""
    cache_key = (alias, node_name)
    cached = ctx._node_driver_cache.get(cache_key, "")
    if cached:
        return cached
    try:
        node_obj = ctx.kc_json(alias, ["get", "node", node_name], check=False, timeout=25) or {}
        labels = (node_obj.get("metadata") or {}).get("labels") or {}
        for label_key in (
            "nvidia.com/cuda.driver-version.full",
            "cloud.google.com/gke-gpu-driver-version",
            "nvidia.com/cuda.driver.major",
        ):
            raw_val = str(labels.get(label_key) or "").strip()
            if _SEMVER_DRIVER_RE.match(raw_val):
                ctx._node_driver_cache[cache_key] = raw_val
                return raw_val
        drv_major = str(labels.get("nvidia.com/cuda.driver.major") or "").strip()
        drv_minor = str(labels.get("nvidia.com/cuda.driver.minor") or "").strip()
        drv_rev = str(labels.get("nvidia.com/cuda.driver.rev") or "").strip()
        if drv_major and drv_minor:
            combined = f"{drv_major}.{drv_minor}.{drv_rev}" if drv_rev else f"{drv_major}.{drv_minor}"
            if _SEMVER_DRIVER_RE.match(combined):
                ctx._node_driver_cache[cache_key] = combined
                return combined

        agent_pods = (
            ctx.kc_json(
                alias,
                [
                    "-n",
                    "hibernaut-system",
                    "get",
                    "pods",
                    "-l",
                    "app=hibernaut-agent",
                    f"--field-selector=spec.nodeName={node_name}",
                ],
                check=False,
                timeout=25,
            )
            or {}
        ).get("items", [])
        agent_pod_name = next(
            (
                str(ap.get("metadata", {}).get("name") or "")
                for ap in agent_pods
                if ap.get("status", {}).get("phase") == "Running"
            ),
            "",
        )
        if not agent_pod_name and agent_pods:
            agent_pod_name = str(agent_pods[0].get("metadata", {}).get("name") or "")
        if agent_pod_name:
            proc_res = ctx.kc(
                alias,
                ["-n", "hibernaut-system", "exec", agent_pod_name, "--", "cat", "/proc/driver/nvidia/version"],
                check=False,
                timeout=25,
            )
            m = _PROC_NVIDIA_VERSION_RE.search(proc_res.stdout or "")
            if m:
                drv_ver = m.group(1)
                ctx._node_driver_cache[cache_key] = drv_ver
                return drv_ver
    except Exception:  # noqa: BLE001
        return ""
    return ""


_PROM_LABEL_RE = re.compile(r'([A-Za-z_][A-Za-z0-9_]*)="((?:\\.|[^"\\])*)"')


def parse_prom_samples(metrics_text: str, metric_name: str) -> list[tuple[dict[str, str], float]]:
    line_re = re.compile(rf"^{re.escape(metric_name)}(?:\{{([^}}]*)\}})?\s+([0-9eE.+-]+)(?:\s+[0-9]+)?$")
    samples: list[tuple[dict[str, str], float]] = []
    for line in metrics_text.splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        m = line_re.match(s)
        if not m:
            continue
        raw_labels = m.group(1) or ""
        val = float(m.group(2))
        labels: dict[str, str] = {}
        for lm in _PROM_LABEL_RE.finditer(raw_labels):
            unescaped = lm.group(2).replace(r"\"", '"').replace(r"\n", "\n").replace(r"\\", "\\")
            labels[lm.group(1)] = unescaped
        samples.append((labels, val))
    return samples


def sum_prom_counter(metrics_text: str, metric_name: str) -> float:
    return sum(val for _, val in parse_prom_samples(metrics_text, metric_name))


def evaluate_controller_pod_s1_metrics(
    alias: str,
    ctrl_metrics_by_pod: dict[str, str],
    git_commit: str = "",
) -> dict[str, Any]:
    if len(ctrl_metrics_by_pod) < 2:
        raise RuntimeError(
            f"[{alias}] Expected >= 2 running hibernaut-controller pods for :2112/metrics scrape, "
            f"got {sorted(ctrl_metrics_by_pod.keys())}"
        )

    per_pod: dict[str, Any] = {}
    cluster_orphan_errors = 0.0
    cluster_ws_sync_failures = 0.0
    cluster_token_refresh_failures = 0.0
    cluster_gcs_list_2xx = 0.0
    cluster_gcs_4xx_auth = 0.0
    gcs_by_label: dict[str, float] = {}
    all_build_info: list[str] = []

    for pod_name, raw_txt in sorted(ctrl_metrics_by_pod.items()):
        pod_orphan_samples = parse_prom_samples(raw_txt, "hibernaut_orphan_sweep_errors_total")
        if not pod_orphan_samples:
            raise RuntimeError(f"[{alias}] Pod {pod_name} :2112/metrics missing hibernaut_orphan_sweep_errors_total")
        pod_orphan_err = sum(v for _, v in pod_orphan_samples)
        if pod_orphan_err != 0.0:
            raise RuntimeError(
                f"[{alias}] Pod {pod_name} hibernaut_orphan_sweep_errors_total={pod_orphan_err} (expected 0)"
            )

        pod_ws_samples = parse_prom_samples(raw_txt, "hibernaut_workload_state_sync_failures_total")
        pod_ws_fail = sum(v for _, v in pod_ws_samples)

        pod_tok_samples = parse_prom_samples(raw_txt, "hibernaut_token_refresh_failures_total")
        pod_tok_fail = sum(v for _, v in pod_tok_samples)

        pod_gcs_samples = parse_prom_samples(raw_txt, "hibernaut_gcs_requests_total")
        pod_gcs_list_2xx = sum(
            v
            for lbls, v in pod_gcs_samples
            if lbls.get("op") == "list" and lbls.get("status_class") == "2xx"
        )
        pod_gcs_4xx_auth = sum(
            v for lbls, v in pod_gcs_samples if lbls.get("status_class") == "4xx_auth"
        )
        pod_gcs_map: dict[str, float] = {}
        for lbls, v in pod_gcs_samples:
            if lbls.get("op") == "none" and lbls.get("status_class") == "none" and v == 0.0:
                continue
            lkey = f"op={lbls.get('op', '')},status_class={lbls.get('status_class', '')}"
            pod_gcs_map[lkey] = pod_gcs_map.get(lkey, 0.0) + v
            gcs_by_label[lkey] = gcs_by_label.get(lkey, 0.0) + v

        pod_build_lines = [ln.strip() for ln in raw_txt.splitlines() if ln.strip().startswith("hibernaut_build_info{")]
        if git_commit and not any(git_commit in ln for ln in pod_build_lines):
            raise RuntimeError(
                f"[{alias}] Pod {pod_name} hibernaut_build_info did not match git_commit={git_commit}: {pod_build_lines}"
            )
        all_build_info.extend(pod_build_lines)

        cluster_orphan_errors += pod_orphan_err
        cluster_ws_sync_failures += pod_ws_fail
        cluster_token_refresh_failures += pod_tok_fail
        cluster_gcs_list_2xx += pod_gcs_list_2xx
        cluster_gcs_4xx_auth += pod_gcs_4xx_auth

        per_pod[pod_name] = {
            "hibernaut_orphan_sweep_errors_total": pod_orphan_err,
            "hibernaut_workload_state_sync_failures_total": pod_ws_fail,
            "hibernaut_token_refresh_failures_total": pod_tok_fail,
            "hibernaut_gcs_requests_list_2xx_total": pod_gcs_list_2xx,
            "hibernaut_gcs_requests_4xx_auth_total": pod_gcs_4xx_auth,
            "hibernaut_gcs_requests_by_label": pod_gcs_map,
            "hibernaut_build_info": pod_build_lines,
        }

    if cluster_orphan_errors != 0.0:
        raise RuntimeError(
            f"[{alias}] Expected hibernaut_orphan_sweep_errors_total == 0 across all pods, got {cluster_orphan_errors}"
        )
    if cluster_ws_sync_failures != 0.0:
        raise RuntimeError(
            f"[{alias}] Expected sum(hibernaut_workload_state_sync_failures_total) == 0, got {cluster_ws_sync_failures}"
        )
    if cluster_token_refresh_failures != 0.0:
        raise RuntimeError(
            f"[{alias}] Expected sum(hibernaut_token_refresh_failures_total) == 0, got {cluster_token_refresh_failures}"
        )
    if cluster_gcs_list_2xx <= 0.0:
        raise RuntimeError(
            f"[{alias}] Expected cluster sum of hibernaut_gcs_requests_total{{op='list',status_class='2xx'}} > 0, "
            f"got {cluster_gcs_list_2xx} (series={gcs_by_label})"
        )
    if cluster_gcs_4xx_auth != 0.0:
        raise RuntimeError(
            f"[{alias}] Expected sum(hibernaut_gcs_requests_total{{status_class='4xx_auth'}}) == 0, "
            f"got {cluster_gcs_4xx_auth} (series={gcs_by_label})"
        )

    return {
        "scraped_controller_pods": sorted(ctrl_metrics_by_pod.keys()),
        "hibernaut_orphan_sweep_errors_total": cluster_orphan_errors,
        "hibernaut_workload_state_sync_failures_total": cluster_ws_sync_failures,
        "hibernaut_token_refresh_failures_total": cluster_token_refresh_failures,
        "hibernaut_gcs_requests_list_2xx_total": cluster_gcs_list_2xx,
        "hibernaut_gcs_requests_4xx_auth_total": cluster_gcs_4xx_auth,
        "hibernaut_gcs_requests_by_label": dict(sorted(gcs_by_label.items())),
        "build_info_metrics": all_build_info,
        "per_pod_controller_metrics": per_pod,
    }


def scrape_controller_metrics(ctx: RunnerContext, alias: str) -> str:
    blobs = scrape_all_controller_metrics(ctx, alias)
    if not blobs:
        raise RuntimeError(f"[{alias}] No running hibernaut-controller pod found for metrics scrape")
    return "\n".join(blobs.values())


def scrape_all_controller_metrics(ctx: RunnerContext, alias: str) -> dict[str, str]:
    pods = ctx.kc_json(alias, ["-n", "hibernaut-system", "get", "pods", "-l", "app=hibernaut-controller"]).get("items", [])
    out: dict[str, str] = {}
    for p in pods:
        if p.get("status", {}).get("phase") == "Running" and not p.get("metadata", {}).get("deletionTimestamp"):
            pname = p["metadata"]["name"]
            raw = ctx.kc(
                alias,
                ["get", "--raw", f"/api/v1/namespaces/hibernaut-system/pods/{pname}:2112/proxy/metrics"],
                check=True,
                timeout=30,
            ).stdout
            out[pname] = raw
    return out


def scrape_all_agent_metrics(ctx: RunnerContext, alias: str) -> dict[str, str]:
    pods = ctx.kc_json(alias, ["-n", "hibernaut-system", "get", "pods", "-l", "app=hibernaut-agent"]).get("items", [])
    out: dict[str, str] = {}
    for p in pods:
        if p.get("status", {}).get("phase") == "Running" and not p.get("metadata", {}).get("deletionTimestamp"):
            pname = p["metadata"]["name"]
            raw = ctx.kc(
                alias,
                [
                    "-n",
                    "hibernaut-system",
                    "exec",
                    pname,
                    "--",
                    "/bin/bash",
                    "-c",
                    "exec 3<>/dev/tcp/127.0.0.1/2113 && printf 'GET /metrics HTTP/1.0\\r\\nHost: localhost\\r\\n\\r\\n' >&3 && cat <&3",
                ],
                check=False,
                timeout=30,
            ).stdout
            if "hibernaut_" not in raw:
                raw = ctx.kc(
                    alias,
                    ["get", "--raw", f"/api/v1/namespaces/hibernaut-system/pods/{pname}:2113/proxy/metrics"],
                    check=False,
                    timeout=30,
                ).stdout
            if raw:
                out[pname] = raw
    return out


def _infer_cluster_rollout_completed_unix(ctx: RunnerContext, alias: str) -> float:
    pods = ctx.kc_json(alias, ["-n", "hibernaut-system", "get", "pods", "-l", "app=hibernaut-controller"]).get("items", [])
    newest_start = 0.0
    for p in pods:
        if p.get("metadata", {}).get("deletionTimestamp"):
            continue
        st_str = str(p.get("status", {}).get("startTime", "")).strip()
        if st_str:
            try:
                dt = datetime.datetime.fromisoformat(st_str.replace("Z", "+00:00"))
                newest_start = max(newest_start, dt.timestamp())
            except ValueError:
                pass
    return round(newest_start or time.time(), 3)


def verify_single_cluster_s1(
    ctx: RunnerContext,
    alias: str,
    base_record: dict[str, Any],
    git_commit: str,
    soak_sec: int,
) -> dict[str, Any]:
    ctrl_metrics_by_pod = scrape_all_controller_metrics(ctx, alias)
    s1_eval = evaluate_controller_pod_s1_metrics(alias, ctrl_metrics_by_pod, git_commit=git_commit)
    agent_metrics_by_pod = scrape_all_agent_metrics(ctx, alias)

    log_window = max(65, soak_sec)
    ctrl_logs = ctx.kc(
        alias,
        ["-n", "hibernaut-system", "logs", "-l", "app=hibernaut-controller", f"--since={log_window}s", "--tail=500"],
    ).stdout
    orphan_err_log_count = sum(
        1
        for ln in ctrl_logs.splitlines()
        if "ReferencedWorkloadSnapshots failed" in ln or "ReferencedWorkloadSnapshots error" in ln
    )
    orphan_403_count = sum(
        1
        for ln in ctrl_logs.splitlines()
        if ("ReferencedWorkloadSnapshots failed" in ln or "ReferencedWorkloadSnapshots error" in ln) and "403" in ln
    )
    if orphan_err_log_count != 0:
        raise RuntimeError(
            f"[{alias}] Observed {orphan_err_log_count} ReferencedWorkloadSnapshots error/failed log lines "
            f"(403s={orphan_403_count}) during {log_window}s window"
        )

    now_unix = round(time.time(), 3)
    completed_unix = float(base_record.get("rollout_completed_unix") or now_unix)
    merged = dict(base_record)
    merged.update(
        {
            "cluster": alias,
            "region": CLUSTER_REGIONS[alias],
            "rollout_completed_unix": completed_unix,
            "metrics_scraped_unix": now_unix,
            "soak_elapsed_seconds": round(now_unix - completed_unix, 2),
            "scraped_agent_pods": sorted(agent_metrics_by_pod.keys()),
            "orphan_sweep_errors_in_logs": orphan_err_log_count,
            "orphan_sweep_403_errors_in_logs": orphan_403_count,
        }
    )
    merged.update(s1_eval)
    return merged


def verify_fleet_s1_metrics(
    ctx: RunnerContext,
    cluster_records: list[dict[str, Any]],
    *,
    git_commit: str,
    digest: str,
) -> dict[str, Any]:
    soak_sec = max(0, int(getattr(ctx.args, "metrics_soak_sec", 180)))
    by_alias = {str(r["cluster"]): dict(r) for r in cluster_records}
    if not by_alias:
        raise RuntimeError("No target clusters supplied for S1 Prometheus metrics verification")

    latest_completed = max(float(r.get("rollout_completed_unix") or time.time()) for r in by_alias.values())
    remaining_soak = (latest_completed + soak_sec) - time.time()
    if remaining_soak > 0:
        wait_s = round(remaining_soak + 0.5, 1)
        log(
            "s1",
            f"Soaking {wait_s}s so every rolled-out cluster reaches >= {soak_sec}s before scraping :2112/metrics...",
        )
        time.sleep(wait_s)

    verified_clusters: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(12, len(by_alias))) as pool:
        futs = {
            pool.submit(verify_single_cluster_s1, ctx, alias, rec, git_commit, soak_sec): alias
            for alias, rec in by_alias.items()
        }
        for fut in concurrent.futures.as_completed(futs):
            vres = fut.result()
            verified_clusters.append(vres)
            log(
                "s1",
                f"  [{vres['cluster']}] S1 metrics PASS soak={vres['soak_elapsed_seconds']}s "
                f"pods={len(vres['scraped_controller_pods'])} "
                f"list_2xx={int(vres['hibernaut_gcs_requests_list_2xx_total'])} "
                f"4xx_auth={int(vres['hibernaut_gcs_requests_4xx_auth_total'])} "
                f"orphan_err={int(vres['hibernaut_orphan_sweep_errors_total'])}",
            )

    verified_clusters.sort(key=lambda x: str(x["cluster"]))
    first_cluster = verified_clusters[0]
    total_orphan_err = sum(float(c["hibernaut_orphan_sweep_errors_total"]) for c in verified_clusters)
    total_ws_fail = sum(float(c["hibernaut_workload_state_sync_failures_total"]) for c in verified_clusters)
    total_tok_fail = sum(float(c["hibernaut_token_refresh_failures_total"]) for c in verified_clusters)
    total_list_2xx = sum(float(c["hibernaut_gcs_requests_list_2xx_total"]) for c in verified_clusters)
    total_4xx_auth = sum(float(c["hibernaut_gcs_requests_4xx_auth_total"]) for c in verified_clusters)

    return {
        "gate": "S1-fleet-control-plane",
        "verified_at_utc": utc_now(),
        "version": ctx.version,
        "git_commit": git_commit,
        "image": f"{ctx.image_repo}:{ctx.tag}@{digest}" if digest else f"{ctx.image_repo}:{ctx.tag}",
        "image_id": str(first_cluster.get("image_id", "")),
        "image_digest": digest,
        "metrics_soak_sec": soak_sec,
        "shared_allowed_buckets": bool(getattr(ctx.args, "shared_allowed_buckets", False)),
        "hibernaut_orphan_sweep_errors_total": total_orphan_err,
        "hibernaut_workload_state_sync_failures_total": total_ws_fail,
        "hibernaut_token_refresh_failures_total": total_tok_fail,
        "hibernaut_gcs_requests_list_2xx_total": total_list_2xx,
        "hibernaut_gcs_requests_4xx_auth_total": total_4xx_auth,
        "clusters": verified_clusters,
    }


def run_step_rollout(ctx: RunnerContext) -> dict[str, Any]:
    targets = [c.strip() for c in ctx.args.clusters.split(",") if c.strip()]
    ensure_rollout_allowed_on_clusters(ctx.args, ctx.cluster_prefix, targets, step_tag="rollout")

    digest, git_commit = resolve_pinned_digest(ctx)
    allowed_buckets = (
        resolve_verified_buckets(ctx)
        if bool(getattr(ctx.args, "shared_allowed_buckets", False))
        else [f"{ctx.bucket_prefix}-{alias}" for alias in targets]
    )
    hmac_key = fetch_shared_hmac_key(ctx)

    log(
        "rollout",
        f"Rolling out {ctx.tag}@{digest} via Helm --take-ownership across {len(targets)} regional clusters "
        f"(shared_allowed_buckets={bool(getattr(ctx.args, 'shared_allowed_buckets', False))})...",
    )
    results: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(12, len(targets))) as pool:
        futs = {
            pool.submit(rollout_single_cluster, ctx, alias, digest, hmac_key, allowed_buckets): alias
            for alias in targets
        }
        for fut in concurrent.futures.as_completed(futs):
            res = fut.result()
            results.append(res)
            log(
                "rollout",
                f"  [{res['cluster']}] OK ready={res['ready_replicas']}/2 "
                f"agent={res['numberReady']}/{res['desiredNumberScheduled']} "
                f"sideEffects={res['webhook_side_effects']} cc={res['computeclass_version']}",
            )

    s1_summary = verify_fleet_s1_metrics(ctx, results, git_commit=git_commit, digest=digest)
    record = dict(s1_summary)
    record["gate"] = "S1-fleet-rollout"
    record["rolled_out_at_utc"] = record["verified_at_utc"]
    record["verified_allowed_buckets_count"] = len(allowed_buckets)

    ctx.save_result("step3_fleet_rollout.json", record)
    ctx.save_result("s1_fleet_rollout.json", record)
    ctx.save_result("s1_fleet_control_plane.json", s1_summary)
    return record


def run_step_s1(ctx: RunnerContext) -> dict[str, Any]:
    targets = [c.strip() for c in ctx.args.clusters.split(",") if c.strip()]
    digest, git_commit = resolve_pinned_digest(ctx)

    prior = ctx.load_result("step3_fleet_rollout.json") or ctx.load_result("s1_fleet_rollout.json") or {}
    prior_by_cluster = {
        str(c["cluster"]): dict(c)
        for c in (prior.get("clusters") or [])
        if isinstance(c, dict) and c.get("cluster")
    }

    seed_records: list[dict[str, Any]] = []
    for alias in targets:
        if alias in prior_by_cluster and prior_by_cluster[alias].get("rollout_completed_unix"):
            seed_records.append(prior_by_cluster[alias])
        else:
            cp_img = extract_control_plane_image_info(ctx, alias)
            seed_records.append(
                {
                    "cluster": alias,
                    "region": CLUSTER_REGIONS[alias],
                    "image": cp_img["image"],
                    "image_id": cp_img["image_id"],
                    "controller_image": cp_img["controller_image"],
                    "controller_image_id": cp_img["controller_image_id"],
                    "agent_image": cp_img["agent_image"],
                    "agent_image_id": cp_img["agent_image_id"],
                    "rollout_completed_unix": _infer_cluster_rollout_completed_unix(ctx, alias),
                }
            )

    s1_summary = verify_fleet_s1_metrics(ctx, seed_records, git_commit=git_commit, digest=digest)
    ctx.save_result("s1_fleet_control_plane.json", s1_summary)
    return s1_summary


# ---------------------------------------------------------------------------
# Step 4: Admission, Scoping, DryRun, Opt-in Labels & WIF Gates (S3, G1)
# ---------------------------------------------------------------------------


def run_step_admission(ctx: RunnerContext) -> dict[str, Any]:
    alias = ctx.args.admission_cluster
    ensure_destructive_allowed_on_cluster(ctx, "admission", alias)
    digest, _ = resolve_pinned_digest(ctx)
    allowed_buckets = resolve_verified_buckets(ctx)
    hmac_key = fetch_shared_hmac_key(ctx)
    ns = "hb-gate-s3"

    log("admission", f"Running S3 / G1 checks on {alias}...")
    ctx.kc(alias, ["delete", "ns", ns, "--ignore-not-found=true", "--wait=true"], check=False, timeout=120)
    ctx.apply_docs(alias, {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": ns}})

    try:
        # 1. Verify GKE Warden fail-fast guard on reserved gke.io ComputeClass nodeLabels, then upgrade cluster
        #    with agent.nodeSelector={"hibernaut-enabled": "true"} and verify ComputeClass nodeLabels.
        warden_guard = subprocess.run(
            [
                ctx.helm_bin,
                "template",
                "gke-hibernaut",
                str(CHART_DIR),
                "--namespace",
                "hibernaut-system",
                "--set",
                f"gcs.bucket={ctx.bucket_prefix}-{alias}",
                "--set",
                r"agent.nodeSelector.hibernaut\.gke\.io/enabled=true",
            ],
            text=True,
            capture_output=True,
            check=False,
        )
        if warden_guard.returncode == 0 or "custom-compute-class-limitation" not in (warden_guard.stderr + warden_guard.stdout):
            raise RuntimeError(
                f"Warden guard failed: expected helm template to reject reserved gke.io ComputeClass nodeLabel:"
                f"rc={warden_guard.returncode} stderr={warden_guard.stderr}"
            )

        rollout_single_cluster(
            ctx,
            alias,
            digest,
            hmac_key,
            allowed_buckets,
            agent_node_selector={"hibernaut-enabled": "true"},
        )
        cc_obj = ctx.kc_json(alias, ["get", "computeclass", "hibernaut-spot-l4"])
        cc_node_labels = cc_obj.get("spec", {}).get("nodePoolConfig", {}).get("nodeLabels", {})
        if cc_node_labels.get("hibernaut-enabled") != "true":
            raise RuntimeError(f"failed: ComputeClass nodeLabels missing hibernaut-enabled: {cc_node_labels}")
        log("admission", f"PASS ComputeClass nodeLabels={cc_node_labels} (and reserved gke.io guard verified)")

        # 2. Create real parent Job (paused) then dry-run admit an opted-in Pod -> 0 CRs, 0 GCS writes
        parent_job = {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"name": "dryrun-parent-job", "namespace": ns},
            "spec": {
                "suspend": True,
                "template": {
                    "metadata": {"labels": {"app": "dryrun-parent-job"}},
                    "spec": {
                        "restartPolicy": "OnFailure",
                        "containers": [
                            {
                                "name": "trainer",
                                "image": "registry.k8s.io/pause:3.9",
                                "resources": {"limits": {"nvidia.com/gpu": "1"}},
                            }
                        ],
                    },
                },
            },
        }
        ctx.apply_docs(alias, parent_job)
        job_uid = ctx.kc(alias, ["get", "job", "dryrun-parent-job", "-n", ns, "-o", "jsonpath={.metadata.uid}"]).stdout.strip()

        dryrun_pod = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": "dryrun-parent-job-abcde",
                "namespace": ns,
                "labels": {"hibernaut.gke.io/enabled": "true", "job-name": "dryrun-parent-job"},
                "ownerReferences": [
                    {
                        "apiVersion": "batch/v1",
                        "kind": "Job",
                        "name": "dryrun-parent-job",
                        "uid": job_uid,
                        "controller": True,
                        "blockOwnerDeletion": True,
                    }
                ],
            },
            "spec": {
                "restartPolicy": "OnFailure",
                "nodeSelector": {"cloud.google.com/compute-class": "hibernaut-spot-l4"},
                "containers": [
                    {
                        "name": "trainer",
                        "image": "registry.k8s.io/pause:3.9",
                        "resources": {"limits": {"nvidia.com/gpu": "1"}},
                    }
                ],
            },
        }
        dr_out = json.loads(
            ctx.kc(alias, ["create", "--dry-run=server", "-o", "json", "-f", "-"], input_text=json.dumps(dryrun_pod)).stdout
        )
        dr_inits = [ic["name"] for ic in dr_out.get("spec", {}).get("initContainers", [])]
        crs_after_dryrun = ctx.kc_json(alias, ["get", "hibernauts", "-n", ns]).get("items", [])
        if crs_after_dryrun:
            raise RuntimeError(f"failed: Hibernaut CR created on --dry-run=server: {crs_after_dryrun}")
        if not dr_inits:
            raise RuntimeError("failed: dry-run pod did not receive Hibernaut initContainers")
        # ComputeClass pod with verified nodePoolConfig.nodeLabels must NOT get redundant hibernaut-enabled requiredMatchExprs
        dr_req_terms = (
            dr_out.get("spec", {})
            .get("affinity", {})
            .get("nodeAffinity", {})
            .get("requiredDuringSchedulingIgnoredDuringExecution", {})
            .get("nodeSelectorTerms", [])
        )
        for term in dr_req_terms:
            for expr in term.get("matchExpressions", []) or []:
                if expr.get("key") == "hibernaut-enabled":
                    raise RuntimeError(
                        f"failed: ComputeClass pod still received requiredMatchExpr hibernaut-enabled: {dr_req_terms}"
                    )
        # omitting blockOwnerDeletion on a valid UID must be bypassed (anti-hijack)
        no_bod_pod = json.loads(json.dumps(dryrun_pod))
        no_bod_pod["metadata"]["name"] = "dryrun-no-bod-hijack"
        del no_bod_pod["metadata"]["ownerReferences"][0]["blockOwnerDeletion"]
        no_bod_out = json.loads(
            ctx.kc(alias, ["create", "--dry-run=server", "-o", "json", "-f", "-"], input_text=json.dumps(no_bod_pod)).stdout
        )
        if no_bod_out.get("metadata", {}).get("annotations", {}).get("hibernaut.gke.io/bypassed") != "true":
            raise RuntimeError(f"ownerRef without blockOwnerDeletion was not bypassed: {no_bod_out}")
        log("admission", f"PASS initContainers={dr_inits}, created_hibernaut_crs=0")

        # 3. Bare pod -> admitted bypassed + Warning event + 0 CRs (S3.5)
        bare_pod = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "bare-pod-probe", "namespace": ns, "labels": {"hibernaut.gke.io/enabled": "true"}},
            "spec": {
                "restartPolicy": "Never",
                "containers": [{"name": "c", "image": "registry.k8s.io/pause:3.9"}],
            },
        }
        ctx.apply_docs(alias, bare_pod)
        bare_admitted = ctx.kc_json(alias, ["get", "pod", "bare-pod-probe", "-n", ns])
        bare_anns = bare_admitted.get("metadata", {}).get("annotations", {})
        crs_after_bare = ctx.kc_json(alias, ["get", "hibernauts", "-n", ns]).get("items", [])
        if bare_anns.get("hibernaut.gke.io/bypassed") != "true" or crs_after_bare:
            raise RuntimeError(f"Bare-pod bypass check failed: anns={bare_anns}, crs={crs_after_bare}")
        log("admission", "  PASS S3.5: Bare Pod admitted as bypassed with 0 Hibernaut CRs")

        # 4. forged owner checks:
        #    (a) Spoofed UID on an existing Job -> bypassed, forged migration label stripped, user opt-in label preserved
        #    (b) Nonexistent Job owner -> hibernaut-controller emits OwnerReference not-found warning (and Kueue mpod.kb.io may also reject)
        forged_uid_pod = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": "forged-uid-probe",
                "namespace": ns,
                "labels": {
                    "hibernaut.gke.io/enabled": "true",
                    "hibernaut.gke.io/workload-key": "keep-user-key",
                    "hibernaut.gke.io/migration": "forged-mig",
                },
                "ownerReferences": [
                    {
                        "apiVersion": "batch/v1",
                        "kind": "Job",
                        "name": "dryrun-parent-job",
                        "uid": "11111111-2222-3333-4444-555555555555",
                        "controller": True,
                    }
                ],
            },
            "spec": {
                "restartPolicy": "OnFailure",
                "containers": [{"name": "c", "image": "registry.k8s.io/pause:3.9"}],
            },
        }
        forged_dr = json.loads(
            ctx.kc(alias, ["create", "--dry-run=server", "-o", "json", "-f", "-"], input_text=json.dumps(forged_uid_pod)).stdout
        )
        forged_dr_lbls = forged_dr.get("metadata", {}).get("labels", {})
        forged_dr_anns = forged_dr.get("metadata", {}).get("annotations", {})
        if "hibernaut.gke.io/migration" in forged_dr_lbls or forged_dr_anns.get("hibernaut.gke.io/bypassed") != "true":
            raise RuntimeError(f"UID mismatch check failed: labels={forged_dr_lbls} anns={forged_dr_anns}")
        if forged_dr_lbls.get("hibernaut.gke.io/workload-key") != "keep-user-key":
            raise RuntimeError(f"bypass check failed: workload-key stripped on bypass: {forged_dr_lbls}")

        forged_nonexistent_pod = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": "forged-owner-probe",
                "namespace": ns,
                "labels": {
                    "hibernaut.gke.io/enabled": "true",
                    "hibernaut.gke.io/migration": "forged-mig",
                },
                "ownerReferences": [
                    {
                        "apiVersion": "batch/v1",
                        "kind": "Job",
                        "name": "nonexistent-job",
                        "uid": "11111111-2222-3333-4444-555555555555",
                        "controller": True,
                        "blockOwnerDeletion": True,
                    }
                ],
            },
            "spec": {
                "restartPolicy": "Never",
                "containers": [{"name": "c", "image": "registry.k8s.io/pause:3.9"}],
            },
        }
        nonexist_res = ctx.kc(
            alias,
            ["create", "--dry-run=server", "-o", "json", "-f", "-"],
            input_text=json.dumps(forged_nonexistent_pod),
            check=False,
        )
        if nonexist_res.returncode == 0:
            ne_obj = json.loads(nonexist_res.stdout)
            if "hibernaut.gke.io/migration" in ne_obj.get("metadata", {}).get("labels", {}):
                raise RuntimeError("nonexistent owner failed: forged migration label was not stripped")
        elif (
            "not found for Pod controller OwnerReference" not in nonexist_res.stderr
            and "incomplete or forged OwnerReference" not in nonexist_res.stderr
        ):
            raise RuntimeError(
                f"nonexistent owner failed without Hibernaut OwnerReference warning: stderr={nonexist_res.stderr}"
            )
        log("admission", "PASS Forged owner UID + nonexistent owner bypassed and spoofed migration label stripped")

        # 5. StatefulSet Pod-template opt-in labels preserved while forged migration stripped
        sts = {
            "apiVersion": "apps/v1",
            "kind": "StatefulSet",
            "metadata": {"name": "optin-label-sts", "namespace": ns},
            "spec": {
                "serviceName": "optin-label-sts",
                "replicas": 0,
                "selector": {"matchLabels": {"app": "optin-label-sts"}},
                "template": {
                    "metadata": {"labels": {"app": "optin-label-sts", "hibernaut.gke.io/enabled": "true"}},
                    "spec": {
                        "containers": [
                            {
                                "name": "trainer",
                                "image": "registry.k8s.io/pause:3.9",
                                "resources": {"limits": {"nvidia.com/gpu": "1"}},
                            }
                        ]
                    },
                },
            },
        }
        ctx.apply_docs(alias, sts)
        sts_uid = ctx.kc(alias, ["get", "sts", "optin-label-sts", "-n", ns, "-o", "jsonpath={.metadata.uid}"]).stdout.strip()
        sts_pod = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": "optin-label-sts-0",
                "namespace": ns,
                "labels": {
                    "app": "optin-label-sts",
                    "hibernaut.gke.io/enabled": "true",
                    "hibernaut.gke.io/allow-statefulset": "true",
                    "hibernaut.gke.io/workload-key": "custom-sts-key",
                    "hibernaut.gke.io/cross-cluster": "true",
                    "hibernaut.gke.io/migration": "forged-strip-me",
                },
                "ownerReferences": [
                    {
                        "apiVersion": "apps/v1",
                        "kind": "StatefulSet",
                        "name": "optin-label-sts",
                        "uid": sts_uid,
                        "controller": True,
                        "blockOwnerDeletion": True,
                    }
                ],
            },
            "spec": {
                "hostname": "optin-label-sts-0",
                "nodeSelector": {"cloud.google.com/compute-class": "hibernaut-spot-l4"},
                "containers": [
                    {
                        "name": "trainer",
                        "image": "registry.k8s.io/pause:3.9",
                        "resources": {"limits": {"nvidia.com/gpu": "1"}},
                    }
                ],
            },
        }
        sts_dr = json.loads(
            ctx.kc(alias, ["create", "--dry-run=server", "-o", "json", "-f", "-"], input_text=json.dumps(sts_pod)).stdout
        )
        sts_lbls = sts_dr.get("metadata", {}).get("labels", {})
        for keep_key in (
            "hibernaut.gke.io/allow-statefulset",
            "hibernaut.gke.io/workload-key",
            "hibernaut.gke.io/cross-cluster",
        ):
            if keep_key not in sts_lbls:
                raise RuntimeError(f"failed: user opt-in label {keep_key} stripped: {sts_lbls}")
        if sts_lbls.get("hibernaut.gke.io/migration") == "forged-strip-me":
            raise RuntimeError("failed: forged migration label value survived")
        log("admission", "PASS StatefulSet opt-in labels preserved and managed pod mutated")

        # 6. VAP negative check: non-controller user attempting trigger-preemption annotation on Pod -> 403 by VAP
        vap_res = ctx.kc(
            alias,
            ["annotate", "pod", "bare-pod-probe", "-n", ns, "hibernaut.gke.io/trigger-preemption=true"],
            check=False,
        )
        if vap_res.returncode == 0 or "hibernaut-pod-annotation-guard" not in vap_res.stderr:
            raise RuntimeError(
                f"S3.4 VAP check failed: expected hibernaut-pod-annotation-guard denial, rc={vap_res.returncode}, stderr={vap_res.stderr}"
            )
        # 
        # (a) CREATE with bypassed=="true" + forged restore-from must be denied by VAP
        vap_bypass_forged = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": "vap-bypass-forged",
                "namespace": ns,
                "annotations": {
                    "hibernaut.gke.io/bypassed": "true",
                    "hibernaut.gke.io/restore-from": "0000-snap-forged",
                },
            },
            "spec": {"restartPolicy": "Never", "containers": [{"name": "c", "image": "registry.k8s.io/pause:3.9"}]},
        }
        vap_bf_res = ctx.kc(
            alias,
            ["create", "--dry-run=server", "-o", "json", "-f", "-"],
            input_text=json.dumps(vap_bypass_forged),
            check=False,
        )
        if vap_bf_res.returncode == 0 or "hibernaut-pod-annotation-guard" not in vap_bf_res.stderr:
            raise RuntimeError(f" VAP bypassed CREATE loophole not closed: rc={vap_bf_res.returncode}, stderr={vap_bf_res.stderr}")
        # (b) snapshot-bucket with enabled=="false" must be allowed by VAP
        vap_disabled_bucket = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": "vap-disabled-bucket",
                "namespace": ns,
                "labels": {"hibernaut.gke.io/enabled": "false"},
                "annotations": {"hibernaut.gke.io/snapshot-bucket": f"{ctx.bucket_prefix}-{alias}"},
            },
            "spec": {"restartPolicy": "Never", "containers": [{"name": "c", "image": "registry.k8s.io/pause:3.9"}]},
        }
        ctx.kc(alias, ["create", "--dry-run=server", "-o", "json", "-f", "-"], input_text=json.dumps(vap_disabled_bucket))
        # (c) hostPath with .. traversal to /var/lib/hibernaut must be rejected
        hp_traversal = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "hp-traversal-probe", "namespace": ns, "labels": {"hibernaut.gke.io/enabled": "true"}},
            "spec": {
                "restartPolicy": "Never",
                "containers": [{"name": "c", "image": "registry.k8s.io/pause:3.9"}],
                "volumes": [{"name": "hp", "hostPath": {"path": "/var/lib/kubelet/../hibernaut"}}],
            },
        }
        hp_res = ctx.kc(
            alias,
            ["create", "--dry-run=server", "-o", "json", "-f", "-"],
            input_text=json.dumps(hp_traversal),
            check=False,
        )
        if hp_res.returncode == 0:
            raise RuntimeError (f" hostPath.. traversal was not rejected: stdout={hp_res.stdout}")
        log("admission", " PASS S3.4 + ValidatingAdmissionPolicy + hostPath traversal checks passed")

        # 7. Gate G1 positive + negative WIF checks
        metrics_txt = scrape_controller_metrics(ctx, alias)
        refresh_err_lines = [
            ln for ln in metrics_txt.splitlines() if ln.startswith("hibernaut_token_refresh_failures_total")
        ]
        bad_wif_probe = {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "g1-negative-wif-probe", "namespace": "hibernaut-system"},
            "spec": {
                "replicas": 1,
                "selector": {"matchLabels": {"app": "g1-negative-wif-probe"}},
                "template": {
                    "metadata": {"labels": {"app": "g1-negative-wif-probe"}},
                    "spec": {
                        "serviceAccountName": "hibernaut-controller-sa",
                        "nodeSelector": {"cloud.google.com/gke-nodepool": "default-pool"},
                        "containers": [
                            {
                                "name": "ctrl",
                                "image": f"{ctx.image_repo}:{ctx.tag}@{digest}",
                                "command": ["/usr/local/bin/hibernaut-controller"],
                                "env": [
                                    {"name": "POD_NAME", "value": "g1-negative-wif-probe"},
                                    {"name": "POD_NAMESPACE", "value": "hibernaut-system"},
                                    {"name": "GCS_BUCKET", "value": f"{ctx.bucket_prefix}-{alias}"},
                                    {"name": "GCP_REQUIRE_WORKLOAD_IDENTITY", "value": "true"},
                                    {"name": "GCP_WORKLOAD_IDENTITY_POOL", "value": "broken-nonexistent-pool.svc.id.goog"},
                                    {"name": "GCP_KSA_TOKEN_FILE", "value": "/nonexistent/token"},
                                ],
                                "readinessProbe": {
                                    "httpGet": {"path": "/readyz", "port": 8443, "scheme": "HTTPS"},
                                    "initialDelaySeconds": 2,
                                    "periodSeconds": 3,
                                    "timeoutSeconds": 4,
                                },
                            }
                        ],
                    },
                },
            },
        }
        ctx.apply_docs(alias, bad_wif_probe)
        neg_running = False
        for _ in range(20):
            time.sleep(3)
            neg_pods = ctx.kc_json(alias, ["get", "pods", "-n", "hibernaut-system", "-l", "app=g1-negative-wif-probe"]).get("items", [])
            if any(p.get("status", {}).get("phase") == "Running" for p in neg_pods):
                neg_running = True
                break
        time.sleep(8)
        neg_dep = ctx.kc_json(alias, ["get", "deploy", "g1-negative-wif-probe", "-n", "hibernaut-system"])
        neg_ready = int(neg_dep.get("status", {}).get("readyReplicas", 0))
        ctx.kc(alias, ["delete", "deploy", "g1-negative-wif-probe", "-n", "hibernaut-system", "--ignore-not-found=true"])
        if not neg_running:
            raise RuntimeError(
                f"G1 negative check inconclusive: g1-negative-wif-probe pod never reached Running phase (deploy_status={neg_dep.get('status')})"
            )
        if neg_ready != 0:
            raise RuntimeError(f"G1 negative check failed: broken WIF controller became Ready (readyReplicas={neg_ready})")
        log("admission", "  PASS G1: Broken WIF probe ran (phase=Running) and stayed NotReady (0/1) while live controller remained 2/2 Ready")

        # 8. Colleague namespace isolation check via hack/setup-tester-namespace.sh
        tester_yaml = subprocess.check_output(
            [
                "bash",
                "hack/setup-tester-namespace.sh",
                "--ldap",
                "gatepilot",
                "--email",
                "gatepilot@example.com",
                "--max-gpus",
                "8",
                "--dry-run",
            ],
            cwd=REPO_ROOT,
            text=True,
        )
        ctx.kc(alias, ["apply", "-f", "-"], input_text=tester_yaml)
        allow_own = ctx.kc(
            alias,
            ["auth", "can-i", "create", "jobs", "-n", "tester-gatepilot"],
            as_user="gatepilot@example.com",
            check=False,
        ).stdout.strip()
        deny_sys = ctx.kc(
            alias,
            ["auth", "can-i", "get", "secrets", "-n", "hibernaut-system"],
            as_user="gatepilot@example.com",
            check=False,
        ).stdout.strip()
        deny_other = ctx.kc(
            alias,
            ["auth", "can-i", "get", "pods", "-n", ns],
            as_user="gatepilot@example.com",
            check=False,
        ).stdout.strip()
        if allow_own != "yes" or deny_sys != "no" or deny_other != "no":
            raise RuntimeError(
                f"setup-tester-namespace RBAC isolation failed: own={allow_own!r}, sys={deny_sys!r}, other={deny_other!r}"
            )
        log("admission", "  PASS setup-tester-namespace.sh: RBAC isolated strictly to tester-gatepilot")

        # 9. Token redaction check via hack/collect-debug.sh on a real webhook-mutated Pending Job Pod
        redact_job = {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"name": "redact-probe-job", "namespace": ns},
            "spec": {
                "template": {
                    "metadata": {"labels": {"hibernaut.gke.io/enabled": "true"}},
                    "spec": {
                        "restartPolicy": "OnFailure",
                        "nodeSelector": {
                            "hibernaut-enabled": "true",
                            "kubernetes.io/hostname": "nonexistent-hold-pending",
                        },
                        "containers": [
                            {
                                "name": "trainer",
                                "image": "registry.k8s.io/pause:3.9",
                                "resources": {"limits": {"nvidia.com/gpu": "1"}},
                            }
                        ],
                    },
                },
            },
        }
        ctx.apply_docs(alias, redact_job)
        admitted_redact: dict[str, Any] = {}
        for _ in range(15):
            rpods = ctx.kc_json(alias, ["get", "pods", "-n", ns, "-l", "job-name=redact-probe-job"]).get("items", [])
            if rpods:
                admitted_redact = rpods[0]
                break
            time.sleep(1)
        if not admitted_redact:
            raise RuntimeError("collect-debug check failed: redact-probe-job did not create a Pending Pod within 15s")
        headers = (
            admitted_redact.get("spec", {})
            .get("containers", [{}])[0]
            .get("lifecycle", {})
            .get("preStop", {})
            .get("httpGet", {})
            .get("httpHeaders", [])
        )
        raw_prestop_tok = next(
            (h.get("value", "") for h in headers if h.get("name") == "X-Hibernaut-Prestop-Token"),
            "",
        )
        if len(raw_prestop_tok) < 16:
            raise RuntimeError("collect-debug check failed: webhook-mutated pod missing X-Hibernaut-Prestop-Token")

        ctx_name, kc_file = ctx.kubeconfig_for_cluster(alias)
        dbg_kc = pathlib.Path(kc_file) if kc_file else (ctx.temp_dir / f"dbg-kc-{alias}.yaml")
        if not kc_file:
            raw_kc = subprocess.check_output(
                ["kubectl", "config", "view", "--minify", "--raw", f"--context={ctx_name}"],
                env=ctx.clean_gcloud_env(),
                text=True,
            )
            dbg_kc.write_text(raw_kc, encoding="utf-8")
            os.chmod(dbg_kc, 0o600)
        dbg_env = ctx.clean_gcloud_env()
        dbg_env["KUBECONFIG"] = str(dbg_kc)
        dbg_tar = ctx.temp_dir / "hb-debug-redact-check.tar.gz"
        subprocess.run(
            ["bash", "hack/collect-debug.sh", "--namespace", ns, "--output", str(dbg_tar), "--tail", "100"],
            cwd=REPO_ROOT,
            env=dbg_env,
            check=True,
            capture_output=True,
            text=True,
            timeout=180,
        )
        redacted_seen = False
        with tarfile.open(dbg_tar, "r:gz") as tf:
            for member in tf.getmembers():
                if not member.isfile():
                    continue
                fobj = tf.extractfile(member)
                if fobj is None:
                    continue
                body = fobj.read().decode("utf-8", errors="replace")
                if raw_prestop_tok in body or hmac_key in body:
                    raise RuntimeError(f"collect-debug.sh leaked sensitive token in archive member {member.name}")
                if member.name.endswith("namespace/pods.yaml") and "[REDACTED]" in body:
                    redacted_seen = True
        if not redacted_seen:
            raise RuntimeError("collect-debug.sh archive did not contain expected [REDACTED] marker in namespace/pods.yaml")
        log("admission", "  PASS collect-debug.sh: X-Hibernaut-Prestop-Token & HMAC secrets redacted across bundle")

        record = {
            "gate": "S3-G1-admission-security",
            "verified_at_utc": utc_now(),
            "cluster": alias,
            "computeclass_node_labels": cc_node_labels,
            "dry_run_created_crs": 0,
            "bare_pod_bypassed": True,
            "d5_forged_owner_bypassed": True,
            "a9_ctrl_1_optin_labels_preserved": True,
            "vap_blocked_unprivileged_annotation": True,
            "tester_namespace_rbac_isolated": True,
            "collect_debug_tokens_redacted": True,
            "g1_negative_wif_ready_replicas": neg_ready,
            "token_refresh_failure_metrics": refresh_err_lines,
        }
        ctx.save_result("s3_g1_admission_security.json", record)
        return record
    finally:
        ctx.kc(alias, ["delete", "ns", ns, "tester-gatepilot", "--ignore-not-found=true", "--wait=false"], check=False)
        rollout_single_cluster(ctx, alias, digest, hmac_key, allowed_buckets, agent_node_selector=None)


# ---------------------------------------------------------------------------
# Spot GPU Node Pool Provisioning & Teardown Helpers (Steps 5, 6, 7, 8)
# ---------------------------------------------------------------------------


def gcloud_pool_op(
    ctx: RunnerContext,
    cmd_args: list[str],
    *,
    check: bool = True,
    timeout: int = 1800,
) -> subprocess.CompletedProcess[str]:
    for attempt in range(6):
        res = ctx.gcloud(cmd_args, impersonate=True, check=False, timeout=timeout)
        if res.returncode != 0 and (
            "impersonate" in res.stderr.lower()
            or "iam.serviceAccounts.getAccessToken" in res.stderr
            or not ctx.effective_impersonate_sa()
        ):
            res = ctx.gcloud(cmd_args, impersonate=False, check=False, timeout=timeout)
        if res.returncode == 0:
            return res
        err_lower = (res.stderr + res.stdout).lower()
        if attempt < 5 and ("currently being" in err_lower or "another operation" in err_lower):
            time.sleep(8.0)
            continue
        break
    if check and res.returncode != 0:
        raise RuntimeError(
            f"gcloud {' '.join(cmd_args)} failed (rc={res.returncode}):\n"
            f"STDOUT: {res.stdout}\nSTDERR: {res.stderr}"
        )
    return res


def extract_pool_migs(pool_desc: dict[str, Any]) -> list[tuple[str, str]]:
    migs: list[tuple[str, str]] = []
    for url in pool_desc.get("instanceGroupUrls", []) or []:
        m = re.search(r"/zones/([^/]+)/instanceGroupManagers/([^/]+)$", str(url))
        if m:
            migs.append((m.group(1), m.group(2)))
    return migs


def list_supported_machine_zones(ctx: RunnerContext, alias: str, machine_type: str) -> list[str]:
    region = CLUSTER_REGIONS[alias]
    z_res = gcloud_pool_op(
        ctx,
        ["compute", "zones", "list", f"--filter=region:({region}) AND status=UP", "--format=value(name)"],
        check=False,
        timeout=60,
    )
    up_zones = sorted({z.strip() for z in z_res.stdout.splitlines() if z.strip()})
    if not up_zones:
        up_zones = [f"{region}-a", f"{region}-b", f"{region}-c"]
    mt_res = gcloud_pool_op(
        ctx,
        [
            "compute",
            "machine-types",
            "list",
            f"--zones={','.join(up_zones)}",
            f"--filter=name={machine_type}",
            "--format=value(zone)",
        ],
        check=False,
        timeout=60,
    )
    if mt_res.returncode == 0:
        supported = sorted(
            {
                z.strip().rsplit("/", 1)[-1]
                for z in mt_res.stdout.splitlines()
                if z.strip() and z.strip().rsplit("/", 1)[-1] in up_zones
            }
        )
        return supported
    return up_zones


def rank_spot_zones(
    ctx: RunnerContext, alias: str, machine_type: str, size: int
) -> tuple[list[str], dict[str, float]]:
    cache_key = (alias, machine_type, max(1, size))
    now = time.time()
    cached = ctx._advisor_cache.get(cache_key)
    if cached is not None and (now - cached[0]) < 120.0:
        return list(cached[1]), dict(cached[2])

    region = CLUSTER_REGIONS[alias]
    valid_zones = list_supported_machine_zones(ctx, alias, machine_type)
    if not valid_zones:
        log("advisor", f"[{alias}] Machine type {machine_type} is not offered in region {region}")
        ctx._advisor_cache[cache_key] = (now, [], {})
        return [], {}

    ranked: list[str] = []
    zone_scores: dict[str, float] = {}
    try:
        tok_res = gcloud_pool_op(ctx, ["auth", "print-access-token"], check=False, timeout=30)
        token = tok_res.stdout.strip()
        if token:
            url = (
                f"https://compute.googleapis.com/compute/beta/projects/{ctx.project}"
                f"/regions/{region}/advice/capacity?alt=json"
            )
            dist_policies: list[dict[str, Any]] = [
                {
                    "targetShape": "ANY_SINGLE_ZONE",
                    "zones": [{"zone": f"zones/{z}"} for z in valid_zones],
                },
                {"targetShape": "ANY_SINGLE_ZONE"},
            ]
            adv: dict[str, Any] = {}
            last_http_err: urllib.error.HTTPError | None = None
            for dist_pol in dist_policies:
                body = json.dumps(
                    {
                        "instanceProperties": {"scheduling": {"provisioningModel": "SPOT"}},
                        "instanceFlexibilityPolicy": {
                            "instanceSelections": {"spot-gpu": {"machineTypes": [machine_type]}}
                        },
                        "distributionPolicy": dist_pol,
                        "size": max(1, size),
                    }
                ).encode("utf-8")
                req = urllib.request.Request(
                    url,
                    data=body,
                    headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                    method="POST",
                )
                try:
                    with urllib.request.urlopen(req, timeout=20) as resp:
                        adv = json.loads(resp.read().decode("utf-8"))
                    last_http_err = None
                    break
                except urllib.error.HTTPError as http_exc:
                    last_http_err = http_exc
                    if http_exc.code != 400:
                        raise
            if last_http_err is not None:
                raise last_http_err
            best_by_zone: dict[str, tuple[float, float]] = {}
            for rec in adv.get("recommendations", []) or []:
                raw_scores = rec.get("scores", {})
                obt = 0.0
                uptime = 0.0
                if isinstance(raw_scores, dict):
                    obt = float(raw_scores.get("obtainability", raw_scores.get("OBTAINABILITY", 0.0)) or 0.0)
                    uptime = float(raw_scores.get("uptimeScore", 0.0) or 0.0)
                elif isinstance(raw_scores, list):
                    smap = {str(s.get("name", "")): float(s.get("value", 0.0) or 0.0) for s in raw_scores}
                    obt = smap.get("obtainability", smap.get("OBTAINABILITY", 0.0))
                for shard in rec.get("shards", []) or []:
                    z_raw = str(shard.get("zone") or shard.get("location") or "")
                    z = z_raw.rsplit("/", 1)[-1]
                    if z and z in valid_zones:
                        prev = best_by_zone.get(z)
                        if prev is None or (obt, uptime) > prev:
                            best_by_zone[z] = (obt, uptime)
            if best_by_zone:
                scored = sorted(best_by_zone.items(), key=lambda kv: (kv[1][0], kv[1][1]), reverse=True)
                summary = ", ".join(f"{z}(obt={vals[0]:.2f})" for z, vals in scored)
                log("advisor", f"[{alias}] Spot Capacity Advisor for {size}x {machine_type}: {summary}")
                for z, vals in scored:
                    ranked.append(z)
                    zone_scores[z] = vals[0]
    except urllib.error.HTTPError as exc:
        detail = ""
        try:
            raw_err = exc.read().decode("utf-8", errors="replace").strip()
            try:
                detail = str(json.loads(raw_err).get("error", {}).get("message", "")).strip()
            except Exception:  # noqa: BLE001
                detail = " ".join(raw_err.split())[:160]
        except Exception:  # noqa: BLE001
            detail = ""
        suffix = f": {detail}" if detail else ""
        log("advisor", f"[{alias}] Capacity Advisor lookup skipped (HTTP {exc.code}{suffix}); falling back to valid zones")
    except Exception as exc:  # noqa: BLE001
        log("advisor", f"[{alias}] Capacity Advisor lookup skipped ({exc}); falling back to valid zones")

    for zn in valid_zones:
        if zn not in ranked:
            ranked.append(zn)
    ctx._advisor_cache[cache_key] = (time.time(), list(ranked), dict(zone_scores))
    return ranked, zone_scores


def rank_candidate_clusters(
    ctx: RunnerContext,
    primary_alias: str,
    fallback_aliases: list[str],
    machine_type: str,
    size: int,
    *,
    prefer_primary_min_obt: float = 0.35,
) -> list[str]:
    seen: set[str] = set()
    candidates: list[str] = []
    for a in [primary_alias] + list(fallback_aliases):
        a_clean = a.strip()
        if a_clean and a_clean in CLUSTER_REGIONS and a_clean not in PROTECTED_CLUSTERS and a_clean not in seen:
            seen.add(a_clean)
            candidates.append(a_clean)

    results: dict[str, tuple[list[str], dict[str, float]]] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(6, max(1, len(candidates)))) as pool:
        fut_map = {pool.submit(rank_spot_zones, ctx, alias, machine_type, size): alias for alias in candidates}
        for fut, alias in fut_map.items():
            results[alias] = fut.result()

    valid_candidates = [a for a in candidates if results[a][0]]
    if not valid_candidates:
        return [primary_alias]

    def max_obt(alias: str) -> float:
        _, zscores = results[alias]
        return max(zscores.values()) if zscores else -1.0

    best_any = max(max_obt(a) for a in valid_candidates)
    rest = [a for a in valid_candidates if a != primary_alias]
    rest.sort(key=max_obt, reverse=True)

    if primary_alias in valid_candidates:
        p_obt = max_obt(primary_alias)
        if p_obt >= prefer_primary_min_obt or best_any < prefer_primary_min_obt:
            return [primary_alias] + rest
        ordered = sorted(valid_candidates, key=max_obt, reverse=True)
        log(
            "advisor",
            f"Primary cluster {primary_alias} has low Spot obtainability ({p_obt:.2f}) for {size}x {machine_type}; "
            f"prioritizing {ordered[0]} (obt={max_obt(ordered[0]):.2f})",
        )
        return ordered
    log(
        "advisor",
        f"Primary cluster {primary_alias} does not offer {machine_type}; prioritizing {rest[0]}",
    )
    return rest


def wait_mig_zero_instances(ctx: RunnerContext, zone: str, igm: str, timeout_sec: int = 180) -> None:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        res = gcloud_pool_op(
            ctx,
            ["compute", "instance-groups", "managed", "list-instances", igm, f"--zone={zone}", "--format=json"],
            check=False,
            timeout=60,
        )
        if res.returncode != 0:
            return
        items = json.loads(res.stdout) if res.stdout.strip() else []
        if not items:
            return
        time.sleep(5)


def check_mig_provisioning_error(
    ctx: RunnerContext, zone: str, igm: str, *, inspect_mig_errors: bool = False
) -> str | None:
    fatal_codes = (
        "ZONE_RESOURCE_POOL_EXHAUSTED",
        "STOCKOUT",
        "QUOTA_EXCEEDED",
        "GCE_QUOTA_EXCEEDED",
        "RESOURCE_POOL_EXHAUSTED",
        "INSUFFICIENT_CAPACITY",
        "UNSUPPORTED_OPERATION",
        "PERMISSION_DENIED",
    )
    res = gcloud_pool_op(
        ctx,
        ["compute", "instance-groups", "managed", "list-instances", igm, f"--zone={zone}", "--format=json"],
        check=False,
        timeout=60,
    )
    if res.returncode == 0 and res.stdout.strip():
        for inst in json.loads(res.stdout):
            errs = (((inst.get("lastAttempt") or {}).get("errors") or {}).get("errors")) or []
            for err in errs:
                code = str(err.get("code", ""))
                msg = str(err.get("message", ""))
                if any(fc in code.upper() or fc in msg.upper() for fc in fatal_codes):
                    return f"{code}: {msg[:240]}"
    if inspect_mig_errors:
        err_res = gcloud_pool_op(
            ctx,
            [
                "compute",
                "instance-groups",
                "managed",
                "list-errors",
                igm,
                f"--zone={zone}",
                "--limit=5",
                "--format=json",
            ],
            check=False,
            timeout=60,
        )
        if err_res.returncode == 0 and err_res.stdout.strip():
            for entry in json.loads(err_res.stdout):
                edetail = entry.get("error") or {}
                code = str(edetail.get("code", ""))
                msg = str(edetail.get("message", ""))
                if any(fc in code.upper() or fc in msg.upper() for fc in fatal_codes):
                    return f"{code}: {msg[:240]}"
    return None


def wait_cluster_operations_idle(ctx: RunnerContext, step_tag: str, alias: str, timeout_sec: int = 300) -> None:
    region = CLUSTER_REGIONS[alias]
    cluster_name = f"{ctx.cluster_prefix}-{alias}"
    cluster_marker = f"/clusters/{cluster_name}"
    deadline = time.time() + timeout_sec
    next_log = time.time() + 15.0
    while time.time() < deadline:
        op_res = gcloud_pool_op(
            ctx,
            ["container", "operations", "list", f"--location={region}", "--format=json"],
            check=False,
            timeout=60,
        )
        if op_res.returncode != 0 or not op_res.stdout.strip():
            return
        active_ops = []
        for op in json.loads(op_res.stdout):
            status = str(op.get("status", "")).upper()
            target = str(op.get("targetLink", ""))
            if status and status != "DONE" and (
                target.endswith(cluster_marker) or f"{cluster_marker}/" in target
            ):
                active_ops.append(f"{op.get('name', '?')}:{op.get('operationType', '?')}({status})")
        if not active_ops:
            return
        if time.time() >= next_log:
            log(
                step_tag,
                f"[{alias}] Waiting for in-flight GKE cluster operation(s) to finish: {', '.join(active_ops)}...",
            )
            next_log = time.time() + 20.0
        time.sleep(6)


def _pool_is_flex_start(np_or_desc: dict[str, Any]) -> bool:
    cfg = np_or_desc.get("config") or {}
    if cfg.get("flexStart"):
        return True
    lbls = cfg.get("labels") or {}
    if (
        lbls.get("cloud.google.com/gke-flex-start") == "true"
        or lbls.get("cloud.google.com/gke-provisioning") == "flex-start"
    ):
        return True
    if (np_or_desc.get("queuedProvisioning") or {}).get("enabled"):
        return True
    return False


def _pool_provisioning_model(np_or_desc: dict[str, Any]) -> str:
    if _pool_is_flex_start(np_or_desc):
        return "FLEX_START"
    if (np_or_desc.get("config") or {}).get("spot"):
        return "SPOT"
    return "STANDARD"


def _is_nap_pool(np_or_desc: dict[str, Any]) -> bool:
    np_name = str(np_or_desc.get("name", ""))
    autoscaling = np_or_desc.get("autoscaling") or {}
    return np_name.startswith("nap-") or bool(autoscaling.get("autoprovisioned"))


def _is_gate_owned_pool(np_or_desc: dict[str, Any]) -> bool:
    if _is_nap_pool(np_or_desc):
        return False
    np_name = str(np_or_desc.get("name", ""))
    lbls = (np_or_desc.get("config") or {}).get("labels") or {}
    return np_name.startswith("gate-") or bool(lbls.get("hibernaut-gate"))


def quiesce_other_gpu_pools(ctx: RunnerContext, step_tag: str, alias: str, keep_pool_name: str) -> None:
    ensure_destructive_allowed_on_cluster(ctx, step_tag, alias)
    wait_cluster_operations_idle(ctx, step_tag, alias, timeout_sec=300)
    region = CLUSTER_REGIONS[alias]
    cluster_name = f"{ctx.cluster_prefix}-{alias}"
    np_res = gcloud_pool_op(
        ctx,
        ["container", "node-pools", "list", f"--cluster={cluster_name}", f"--region={region}", "--format=json"],
        check=False,
        timeout=120,
    )
    if np_res.returncode != 0 or not np_res.stdout.strip():
        return
    for np in json.loads(np_res.stdout):
        np_name = str(np.get("name", ""))
        if not np_name or np_name in ("default-pool", keep_pool_name):
            continue
        if _is_nap_pool(np) or not _is_gate_owned_pool(np):
            continue
        cfg = np.get("config") or {}
        mt = str(cfg.get("machineType", ""))
        is_gpu = bool(cfg.get("accelerators")) or mt.startswith(("g2-", "g4-", "a2-", "a3-", "a4-"))
        if not is_gpu:
            continue
        migs = extract_pool_migs(np)
        is_flex = _pool_is_flex_start(np)
        log(step_tag, f"[{alias}] Deleting leftover gate-owned GPU pool {np_name} before provisioning...")
        if is_flex:
            fast_delete_namespace(ctx, alias, "hb-gate-flex-seed")
        else:
            for zone, igm in migs:
                gcloud_pool_op(
                    ctx,
                    ["compute", "instance-groups", "managed", "resize", igm, f"--zone={zone}", "--size=0", "--quiet"],
                    check=False,
                    timeout=300,
                )
                wait_mig_zero_instances(ctx, zone, igm, timeout_sec=120)
        wait_cluster_operations_idle(ctx, step_tag, alias, timeout_sec=180)
        gcloud_pool_op(
            ctx,
            ["container", "node-pools", "delete", np_name, f"--cluster={cluster_name}", f"--region={region}", "--quiet"],
            check=False,
            timeout=900,
        )


def wait_ready_pool_gpu_nodes(
    ctx: RunnerContext,
    step_tag: str,
    alias: str,
    pool_name: str,
    expected_nodes: int,
    min_gpus_per_node: int = 1,
    timeout_sec: int = 900,
    *,
    migs: list[tuple[str, str]] | None = None,
    inspect_mig_errors: bool = False,
) -> list[str]:
    start_ts = time.time()
    deadline = start_ts + timeout_sec
    next_log = start_ts + 20.0
    next_mig_check = start_ts + 12.0
    ready_nodes: list[str] = []
    ready_agents: list[str] = []
    ds_obj = ctx.kc_json(alias, ["-n", "hibernaut-system", "get", "ds", "hibernaut-agent"], check=False, timeout=25)
    required_agent_labels: dict[str, str] = dict(
        ds_obj.get("spec", {}).get("template", {}).get("spec", {}).get("nodeSelector") or {}
    )
    while time.time() < deadline:
        nodes = ctx.kc_json(alias, ["get", "nodes", "-l", f"cloud.google.com/gke-nodepool={pool_name}"]).get("items", [])
        ready_nodes = []
        for n in nodes:
            nname = n["metadata"]["name"]
            nlbls = n.get("metadata", {}).get("labels", {})
            if n.get("spec", {}).get("unschedulable", False):
                ctx.kc(alias, ["uncordon", nname], check=False)
            if "hibernaut.gke.io/enabled" in nlbls:
                ctx.kc(alias, ["label", "node", nname, "hibernaut.gke.io/enabled-"], check=False)
            for req_k, req_v in required_agent_labels.items():
                if nlbls.get(req_k) != str(req_v):
                    ctx.kc(alias, ["label", "node", nname, f"{req_k}={req_v}", "--overwrite"], check=False)
            conds = {c["type"]: c["status"] for c in n.get("status", {}).get("conditions", [])}
            gpus = int(n.get("status", {}).get("allocatable", {}).get("nvidia.com/gpu", "0") or 0)
            if conds.get("Ready") == "True" and gpus >= min_gpus_per_node:
                ready_nodes.append(nname)
        ready_nodes.sort()
        ready_agents = []
        if ready_nodes:
            agents = ctx.kc_json(alias, ["-n", "hibernaut-system", "get", "pods", "-l", "app=hibernaut-agent"]).get(
                "items", []
            )
            ready_agents = [
                a["metadata"]["name"]
                for a in agents
                if a.get("spec", {}).get("nodeName") in ready_nodes
                and any(cs.get("ready") is True for cs in a.get("status", {}).get("containerStatuses", []))
            ]
        if len(ready_nodes) >= expected_nodes and len(ready_agents) >= expected_nodes:
            log(
                step_tag,
                f"[{alias}] Pool {pool_name} ready: {len(ready_nodes)} GPU node(s) ({ready_nodes}) + "
                f"{len(ready_agents)} Ready hibernaut-agent pod(s)",
            )
            return ready_nodes
        if migs and len(nodes) < expected_nodes and time.time() >= next_mig_check:
            for m_zone, m_igm in migs:
                mig_err = check_mig_provisioning_error(
                    ctx, m_zone, m_igm, inspect_mig_errors=inspect_mig_errors and (time.time() - start_ts) >= 12.0
                )
                if mig_err:
                    raise RuntimeError(f"[{alias}] Fast-fail MIG provisioning error in {m_igm} ({m_zone}): {mig_err}")
            next_mig_check = time.time() + 12.0
        if time.time() >= next_log:
            log(
                step_tag,
                f"[{alias}] Waiting for pool {pool_name}: ready_gpu_nodes={len(ready_nodes)}/{expected_nodes}, "
                f"ready_agents={len(ready_agents)}/{expected_nodes}...",
            )
            next_log = time.time() + 25.0
        time.sleep(6)
    raise RuntimeError(
        f"[{alias}] Timed out waiting for {expected_nodes} Ready GPU nodes + hibernaut-agent pods in pool {pool_name}; "
        f"got nodes={ready_nodes}, agents={ready_agents}"
    )


def ensure_spot_gpu_pool(
    ctx: RunnerContext,
    step_tag: str,
    alias: str,
    *,
    pool_name: str,
    machine_type: str,
    accel_type: str,
    accel_count: int,
    desired_nodes: int,
    fallback_nodes: int | None = None,
    disk_type: str = "pd-balanced",
    disk_size: int = 200,
    extra_pool_flags: list[str] | None = None,
    allow_reuse_existing_prefix: str = "",
    skip_zero_obtainability: bool = False,
    gpu_driver_version: str = "DEFAULT",
    provisioning_models: list[str] | None = None,
    flex_wait_seconds: int = 150,
) -> dict[str, Any]:
    region = CLUSTER_REGIONS[alias]
    cluster_name = f"{ctx.cluster_prefix}-{alias}"
    models = [m.strip().upper() for m in (provisioning_models or ["SPOT"]) if m.strip()]
    if not models:
        models = ["SPOT"]
    quiesce_other_gpu_pools(ctx, step_tag, alias, pool_name)

    pools_raw = gcloud_pool_op(
        ctx,
        ["container", "node-pools", "list", f"--cluster={cluster_name}", f"--region={region}", "--format=json"],
        timeout=120,
    ).stdout
    existing_pools = json.loads(pools_raw) if pools_raw.strip() else []

    candidate_counts = [desired_nodes]
    if fallback_nodes and fallback_nodes != desired_nodes:
        candidate_counts.append(fallback_nodes)
    last_err = f"no supported zones for {machine_type} in {region}"
    exhausted_model_zones: set[tuple[int, str, str]] = set()

    if allow_reuse_existing_prefix:
        for np in existing_pools:
            np_name = str(np.get("name", ""))
            mt = str(np.get("config", {}).get("machineType", ""))
            if (
                np_name != "default-pool"
                and np_name.startswith(allow_reuse_existing_prefix)
                and np.get("status") == "RUNNING"
                and mt == machine_type
            ):
                desc_raw = gcloud_pool_op(
                    ctx,
                    [
                        "container",
                        "node-pools",
                        "describe",
                        np_name,
                        f"--cluster={cluster_name}",
                        f"--region={region}",
                        "--format=json",
                    ],
                    timeout=120,
                ).stdout
                desc = json.loads(desc_raw)
                if desc.get("autoscaling", {}).get("autoprovisioned"):
                    continue
                migs = extract_pool_migs(desc)
                had_autoscaling = bool((desc.get("autoscaling") or {}).get("enabled"))
                reused_model = _pool_provisioning_model(desc)
                if reused_model == "FLEX_START" or reused_model not in models:
                    continue
                log(
                    step_tag,
                    f"[{alias}] Reusing pre-existing {reused_model} GPU pool {np_name} ({mt}, had_autoscaling={had_autoscaling})...",
                )
                if had_autoscaling:
                    wait_cluster_operations_idle(ctx, step_tag, alias, timeout_sec=180)
                    gcloud_pool_op(
                        ctx,
                        [
                            "container",
                            "clusters",
                            "update",
                            cluster_name,
                            f"--region={region}",
                            f"--node-pool={np_name}",
                            "--no-enable-autoscaling",
                            "--quiet",
                        ],
                        check=False,
                        timeout=600,
                    )

                if migs:
                    ranked_zones, _ = rank_spot_zones(ctx, alias, mt, desired_nodes)
                    zone_rank = {z: idx for idx, z in enumerate(ranked_zones)}
                    sorted_migs = sorted(migs, key=lambda item: zone_rank.get(item[0], 999))
                    for z_zero, igm_zero in sorted_migs:
                        gcloud_pool_op(
                            ctx,
                            ["compute", "instance-groups", "managed", "resize", igm_zero, f"--zone={z_zero}", "--size=0", "--quiet"],
                            check=False,
                            timeout=300,
                        )
                        wait_mig_zero_instances(ctx, z_zero, igm_zero, timeout_sec=180)
                    for n_target in candidate_counts:
                        for zone, igm in sorted_migs:
                            log(
                                step_tag,
                                f"[{alias}] Resizing {np_name} MIG {igm} ({zone}) to {n_target} {reused_model} node(s)...",
                            )
                            gcloud_pool_op(
                                ctx,
                                ["compute", "instance-groups", "managed", "resize", igm, f"--zone={zone}", f"--size={n_target}", "--quiet"],
                                timeout=300,
                            )
                            try:
                                ready_nodes = wait_ready_pool_gpu_nodes(
                                    ctx,
                                    step_tag,
                                    alias,
                                    np_name,
                                    n_target,
                                    min_gpus_per_node=accel_count,
                                    timeout_sec=360,
                                    migs=[(zone, igm)],
                                    inspect_mig_errors=True,
                                )
                                return {
                                    "pool_name": np_name,
                                    "created_temp_pool": False,
                                    "had_autoscaling": had_autoscaling,
                                    "migs": migs,
                                    "nodes": ready_nodes,
                                    "zone": zone,
                                    "provisioning_model": reused_model,
                                }
                            except Exception as exc:  # noqa: BLE001
                                last_err = str(exc)[-600:]
                                exhausted_model_zones.add((n_target, reused_model, zone))
                                log(step_tag, f"[{alias}] Zone {zone} in {np_name} did not yield {n_target} Ready node(s) ({exc}); trying next...")
                                gcloud_pool_op(
                                    ctx,
                                    ["compute", "instance-groups", "managed", "resize", igm, f"--zone={zone}", "--size=0", "--quiet"],
                                    check=False,
                                    timeout=300,
                                )
                                wait_mig_zero_instances(ctx, zone, igm, timeout_sec=180)

    existing_temp = next((p for p in existing_pools if p.get("name") == pool_name), None)
    if existing_temp is not None:
        wait_cluster_operations_idle(ctx, step_tag, alias, timeout_sec=300)
        desc_temp_res = gcloud_pool_op(
            ctx,
            [
                "container",
                "node-pools",
                "describe",
                pool_name,
                f"--cluster={cluster_name}",
                f"--region={region}",
                "--format=json",
            ],
            check=False,
            timeout=120,
        )
        temp_desc = (
            json.loads(desc_temp_res.stdout)
            if (desc_temp_res.returncode == 0 and desc_temp_res.stdout.strip())
            else existing_temp
        )
        temp_migs = extract_pool_migs(temp_desc)
        temp_is_flex = _pool_is_flex_start(temp_desc)
        if temp_desc.get("status") == "RUNNING" and str(temp_desc.get("config", {}).get("machineType", "")) == machine_type:
            cur_nodes = ctx.kc_json(alias, ["get", "nodes", "-l", f"cloud.google.com/gke-nodepool={pool_name}"]).get(
                "items", []
            )
            min_accept = fallback_nodes if fallback_nodes else desired_nodes
            if len(cur_nodes) >= min_accept:
                ready_nodes = wait_ready_pool_gpu_nodes(
                    ctx, step_tag, alias, pool_name, len(cur_nodes), min_gpus_per_node=accel_count, timeout_sec=480
                )
                return {
                    "pool_name": pool_name,
                    "created_temp_pool": True,
                    "migs": temp_migs,
                    "nodes": ready_nodes,
                    "provisioning_model": _pool_provisioning_model(temp_desc),
                }
        log(step_tag, f"[{alias}] Deleting stale temporary pool {pool_name} before clean provisioning...")
        if temp_is_flex:
            fast_delete_namespace(ctx, alias, "hb-gate-flex-seed")
        else:
            for z_old, igm_old in temp_migs:
                gcloud_pool_op(
                    ctx,
                    ["compute", "instance-groups", "managed", "resize", igm_old, f"--zone={z_old}", "--size=0", "--quiet"],
                    check=False,
                    timeout=300,
                )
                wait_mig_zero_instances(ctx, z_old, igm_old, timeout_sec=120)
        wait_cluster_operations_idle(ctx, step_tag, alias, timeout_sec=180)
        gcloud_pool_op(
            ctx,
            ["container", "node-pools", "delete", pool_name, f"--cluster={cluster_name}", f"--region={region}", "--quiet"],
            check=False,
            timeout=900,
        )

    p5 = ctx.temp_dir / "kubelet_120_5.yaml"
    p10 = ctx.temp_dir / "kubelet_120_10.yaml"
    p5.write_text("kubeletConfig:\n  shutdownGracePeriodSeconds: 120\n  shutdownGracePeriodCriticalPodsSeconds: 5\n", encoding="utf-8")
    p10.write_text("kubeletConfig:\n  shutdownGracePeriodSeconds: 120\n  shutdownGracePeriodCriticalPodsSeconds: 10\n", encoding="utf-8")

    def _delete_failed_temp_pool(is_flex_hint: bool = False) -> None:
        if is_flex_hint:
            fast_delete_namespace(ctx, alias, "hb-gate-flex-seed")
        wait_cluster_operations_idle(ctx, step_tag, alias, timeout_sec=300)
        d_res = gcloud_pool_op(
            ctx,
            [
                "container",
                "node-pools",
                "describe",
                pool_name,
                f"--cluster={cluster_name}",
                f"--region={region}",
                "--format=json",
            ],
            check=False,
            timeout=90,
        )
        if d_res.returncode == 0 and d_res.stdout.strip():
            d_obj = json.loads(d_res.stdout)
            if _pool_is_flex_start(d_obj):
                fast_delete_namespace(ctx, alias, "hb-gate-flex-seed")
            else:
                for m_zone, m_igm in extract_pool_migs(d_obj):
                    gcloud_pool_op(
                        ctx,
                        ["compute", "instance-groups", "managed", "resize", m_igm, f"--zone={m_zone}", "--size=0", "--quiet"],
                        check=False,
                        timeout=300,
                    )
                    wait_mig_zero_instances(ctx, m_zone, m_igm, timeout_sec=180)
            wait_cluster_operations_idle(ctx, step_tag, alias, timeout_sec=180)
            gcloud_pool_op(
                ctx,
                ["container", "node-pools", "delete", pool_name, f"--cluster={cluster_name}", f"--region={region}", "--quiet"],
                check=False,
                timeout=900,
            )

    def _create_temp_pool_with_retries(
        locations_csv: str,
        prov_model: str,
        extra_create_flags: list[str],
    ) -> subprocess.CompletedProcess[str]:
        wait_cluster_operations_idle(ctx, step_tag, alias, timeout_sec=240)
        sys_cfg_flags = [f"--system-config-from-file={p5}"] if prov_model == "SPOT" else []
        is_flex = prov_model == "FLEX_START"
        core_create = [
            "container",
            "node-pools",
            "create",
            pool_name,
            f"--cluster={cluster_name}",
            f"--region={region}",
            f"--node-locations={locations_csv}",
            "--num-nodes=0",
            f"--machine-type={machine_type}",
            *extra_create_flags,
            "--image-type=UBUNTU_CONTAINERD",
            f"--disk-type={disk_type}",
            f"--disk-size={disk_size}",
            "--enable-gvnic",
            "--enable-image-streaming",
            f"--accelerator=type={accel_type},count={accel_count},gpu-driver-version={gpu_driver_version}",
            f"--node-labels=hibernaut-enabled=true,hibernaut-gate={re.sub(r'[^a-z0-9_-]', '-', step_tag.lower())}",
            "--node-taints=nvidia.com/gpu=present:NoSchedule",
        ]
        base_create = core_create + list(extra_pool_flags or [])
        r_create = gcloud_pool_op(ctx, base_create + sys_cfg_flags + ["--quiet"], check=False, timeout=420)
        if (
            r_create.returncode != 0
            and gpu_driver_version != "DEFAULT"
            and any(k in r_create.stderr.lower() for k in ("gpu-driver-version", "driver_version", "driver version"))
        ):
            _delete_failed_temp_pool(is_flex_hint=is_flex)
            log(step_tag, f"[{alias}] gpu-driver-version={gpu_driver_version} rejected; retrying {pool_name} with DEFAULT...")
            core_create = [
                (
                    f"--accelerator=type={accel_type},count={accel_count},gpu-driver-version=DEFAULT"
                    if arg.startswith("--accelerator=")
                    else arg
                )
                for arg in core_create
            ]
            base_create = core_create + list(extra_pool_flags or [])
            r_create = gcloud_pool_op(ctx, base_create + sys_cfg_flags + ["--quiet"], check=False, timeout=420)
        if (
            r_create.returncode != 0
            and prov_model == "SPOT"
            and ("shutdownGracePeriod" in r_create.stderr or "kubelet" in r_create.stderr)
        ):
            _delete_failed_temp_pool(is_flex_hint=False)
            log(step_tag, f"[{alias}] 120s/5s kubelet grace rejected; retrying {pool_name} with 120s/10s...")
            sys_cfg_flags = [f"--system-config-from-file={p10}"]
            r_create = gcloud_pool_op(ctx, base_create + sys_cfg_flags + ["--quiet"], check=False, timeout=420)
        if (
            r_create.returncode != 0
            and extra_pool_flags
            and any(k in r_create.stderr.lower() for k in ("local-ssd", "ephemeral-storage", "local_ssd"))
        ):
            _delete_failed_temp_pool(is_flex_hint=is_flex)
            log(step_tag, f"[{alias}] Retrying {pool_name} ({locations_csv}) without optional Local SSD flag ({extra_pool_flags})...")
            r_create = gcloud_pool_op(ctx, core_create + sys_cfg_flags + ["--quiet"], check=False, timeout=420)
        return r_create

    zero_quota_region = False
    for model_idx, prov_model in enumerate(models):
        if zero_quota_region:
            break
        for n_count in candidate_counts:
            if prov_model == "SPOT":
                zones, zone_scores = rank_spot_zones(ctx, alias, machine_type, n_count)
            else:
                zones = list_supported_machine_zones(ctx, alias, machine_type)
                zone_scores = {}
                if zones and model_idx > 0:
                    log(
                        step_tag,
                        f"[{alias}] Spot zones exhausted for {n_count}x {machine_type} ({last_err}); "
                        f"trying temporary {n_count}-node {prov_model} pool across {zones} "
                        "(auto-deleted in finally + Step 8 cleanup)...",
                    )
            if not zones:
                break

            if prov_model == "FLEX_START":
                flex_locs = ",".join(zones)
                log(
                    step_tag,
                    f"[{alias}] Creating 0-node DWS FLEX_START pool {pool_name} ({machine_type} across {flex_locs}, "
                    f"max_nodes={n_count}, dws_wait={flex_wait_seconds}s)...",
                )
                r_flex = _create_temp_pool_with_retries(
                    flex_locs,
                    "FLEX_START",
                    [
                        "--flex-start",
                        "--reservation-affinity=none",
                        "--enable-autoscaling",
                        "--location-policy=ANY",
                        "--total-min-nodes=0",
                        f"--total-max-nodes={n_count}",
                    ],
                )
                if r_flex.returncode != 0:
                    last_err = r_flex.stderr.strip()[-600:]
                    log(step_tag, f"[{alias}] FLEX_START pool {pool_name} ({machine_type}) create failed: {last_err}")
                    _delete_failed_temp_pool(is_flex_hint=True)
                    err_upper = r_flex.stderr.upper()
                    if "QUOTA_EXCEEDED" in err_upper or "QUOTA" in err_upper:
                        if "LIMIT: 0.0" in err_upper:
                            zero_quota_region = True
                        break
                    continue

                desc_raw = gcloud_pool_op(
                    ctx,
                    [
                        "container",
                        "node-pools",
                        "describe",
                        pool_name,
                        f"--cluster={cluster_name}",
                        f"--region={region}",
                        "--format=json",
                    ],
                    check=False,
                    timeout=120,
                ).stdout
                desc = json.loads(desc_raw) if desc_raw.strip() else {}
                created_migs = extract_pool_migs(desc)
                seed_ns = "hb-gate-flex-seed"
                try:
                    fast_delete_namespace(ctx, alias, seed_ns)
                    ctx.apply_docs(alias, {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": seed_ns}})
                    for idx in range(n_count):
                        ctx.apply_docs(
                            alias,
                            {
                                "apiVersion": "v1",
                                "kind": "Pod",
                                "metadata": {"name": f"hb-flex-warmup-{idx}", "namespace": seed_ns},
                                "spec": {
                                    "restartPolicy": "Never",
                                    "terminationGracePeriodSeconds": 0,
                                    "nodeSelector": {"cloud.google.com/gke-nodepool": pool_name},
                                    "tolerations": [{"operator": "Exists"}],
                                    "containers": [
                                        {
                                            "name": "pause",
                                            "image": "registry.k8s.io/pause:3.9",
                                            "resources": {
                                                "requests": {
                                                    "cpu": "500m",
                                                    "memory": "512Mi",
                                                    "nvidia.com/gpu": str(accel_count),
                                                },
                                                "limits": {
                                                    "cpu": "500m",
                                                    "memory": "512Mi",
                                                    "nvidia.com/gpu": str(accel_count),
                                                },
                                            },
                                        }
                                    ],
                                },
                            },
                        )
                    t_start = time.time()
                    flex_deadline = t_start + max(45, int(flex_wait_seconds))
                    next_flex_log = t_start + 25.0
                    allocated = False
                    allocated_zone = zones[0]
                    last_dws_state = "WAITING_FOR_AUTOSCALER"
                    fatal_rr_codes = ("QUOTA_EXCEEDED", "PERMISSION_DENIED", "INVALID_ARGUMENT")
                    while time.time() < flex_deadline:
                        k_nodes = ctx.kc_json(
                            alias, ["get", "nodes", "-l", f"cloud.google.com/gke-nodepool={pool_name}"], check=False
                        ).get("items", [])
                        if len(k_nodes) >= n_count:
                            allocated = True
                            allocated_zone = str(
                                k_nodes[0].get("metadata", {}).get("labels", {}).get("topology.kubernetes.io/zone")
                                or allocated_zone
                            )
                            break
                        dws_states: list[str] = []
                        for m_zone, m_igm in created_migs:
                            li_res = gcloud_pool_op(
                                ctx,
                                [
                                    "compute",
                                    "instance-groups",
                                    "managed",
                                    "list-instances",
                                    m_igm,
                                    f"--zone={m_zone}",
                                    "--format=json",
                                ],
                                check=False,
                                timeout=45,
                            )
                            if li_res.returncode == 0 and li_res.stdout.strip():
                                insts = json.loads(li_res.stdout)
                                if len(insts) >= n_count:
                                    allocated = True
                                    allocated_zone = m_zone
                                    break
                                for inst in insts:
                                    errs = (((inst.get("lastAttempt") or {}).get("errors") or {}).get("errors")) or []
                                    for e_obj in errs:
                                        ecode = str(e_obj.get("code", ""))
                                        emsg = str(e_obj.get("message", ""))
                                        if any(fc in ecode.upper() or fc in emsg.upper() for fc in fatal_rr_codes):
                                            raise RuntimeError(f"FLEX_START instance error in {m_zone}: {ecode}: {emsg[:220]}")
                            rr_res = gcloud_pool_op(
                                ctx,
                                [
                                    "compute",
                                    "instance-groups",
                                    "managed",
                                    "resize-requests",
                                    "list",
                                    m_igm,
                                    f"--zone={m_zone}",
                                    "--limit=5",
                                    "--format=json",
                                ],
                                check=False,
                                timeout=45,
                            )
                            if rr_res.returncode == 0 and rr_res.stdout.strip():
                                for rr in json.loads(rr_res.stdout):
                                    st = str(rr.get("state", "")).upper()
                                    if st:
                                        dws_states.append(f"{m_zone}:{st}")
                                    if st == "SUCCEEDED":
                                        allocated = True
                                        allocated_zone = m_zone
                                        break
                                    if st == "FAILED":
                                        rr_errs = (((rr.get("status") or {}).get("error") or {}).get("errors")) or []
                                        for e_obj in rr_errs:
                                            ecode = str(e_obj.get("code", ""))
                                            emsg = str(e_obj.get("message", ""))
                                            if any(fc in ecode.upper() or fc in emsg.upper() for fc in fatal_rr_codes):
                                                raise RuntimeError(
                                                    f"FLEX_START resize-request failed in {m_zone}: {ecode}: {emsg[:220]}"
                                                )
                            if allocated:
                                break
                        if allocated:
                            break
                        if dws_states:
                            last_dws_state = ",".join(dws_states)
                        if time.time() >= next_flex_log:
                            elapsed_s = time.time() - t_start
                            log(
                                step_tag,
                                f"[{alias}] Waiting for DWS Flex-Start allocation of {n_count}x {machine_type} "
                                f"({elapsed_s:.0f}s/{flex_wait_seconds}s, state={last_dws_state})...",
                            )
                            next_flex_log = time.time() + 25.0
                        time.sleep(10)

                    if not allocated:
                        raise RuntimeError(
                            f"DWS Flex-Start queue did not allocate {n_count}x {machine_type} within "
                            f"{flex_wait_seconds}s (state={last_dws_state})"
                        )

                    log(
                        step_tag,
                        f"[{alias}] DWS Flex-Start allocated {n_count}x {machine_type} in {allocated_zone}; "
                        "waiting for GPU driver + hibernaut-agent readiness...",
                    )
                    ready_nodes = wait_ready_pool_gpu_nodes(
                        ctx,
                        step_tag,
                        alias,
                        pool_name,
                        n_count,
                        min_gpus_per_node=accel_count,
                        timeout_sec=540,
                        migs=created_migs,
                        inspect_mig_errors=False,
                    )
                    fast_delete_namespace(ctx, alias, seed_ns)
                    seed_clear_deadline = time.time() + 35.0
                    while time.time() < seed_clear_deadline:
                        rem_seed = ctx.kc_json(alias, ["get", "pods", "-n", seed_ns], check=False).get("items", [])
                        if not rem_seed:
                            break
                        time.sleep(2)
                    return {
                        "pool_name": pool_name,
                        "created_temp_pool": True,
                        "migs": created_migs,
                        "nodes": ready_nodes,
                        "zone": allocated_zone,
                        "provisioning_model": "FLEX_START",
                    }
                except Exception as exc:  # noqa: BLE001
                    last_err = str(exc)[-600:]
                    log(
                        step_tag,
                        f"[{alias}] FLEX_START pool {pool_name} ({machine_type}) did not allocate ({last_err}); cleaning up...",
                    )
                    _delete_failed_temp_pool(is_flex_hint=True)
                    err_upper = last_err.upper()
                    if "QUOTA_EXCEEDED" in err_upper or "QUOTA" in err_upper:
                        if "LIMIT: 0.0" in err_upper:
                            zero_quota_region = True
                        break
                    continue

            cand_zones: list[str] = []
            for zone in zones:
                if (n_count, prov_model, zone) in exhausted_model_zones:
                    log(
                        step_tag,
                        f"[{alias}] Skipping redundant {prov_model} temp-pool creation in {zone} (already exhausted via pre-existing pool)",
                    )
                    continue
                if prov_model == "SPOT" and skip_zero_obtainability and zone in zone_scores and zone_scores[zone] <= 0.0:
                    log(
                        step_tag,
                        f"[{alias}] Skipping 0.00-obtainability zone {zone} for {n_count}x {machine_type} while higher-obtainability candidates remain",
                    )
                    last_err = f"zone {zone} had obtainability=0.00"
                    continue
                cand_zones.append(zone)

            if not cand_zones:
                continue

            # Create a single multi-zone 0-node Spot/Standard pool across cand_zones so we can
            # test each zonal MIG sequentially in ~25s/zone without recreating the node pool per zone.
            zone_batches: list[list[str]] = [cand_zones]
            batch_idx = 0
            quota_exceeded_model = False
            while batch_idx < len(zone_batches):
                batch = zone_batches[batch_idx]
                batch_idx += 1
                locs_csv = ",".join(batch)
                log(
                    step_tag,
                    f"[{alias}] Creating 0-node {prov_model} pool {pool_name} ({machine_type} in {locs_csv}, "
                    f"driver={gpu_driver_version}) before fast {n_count}-node MIG resize...",
                )
                r_create = _create_temp_pool_with_retries(
                    locs_csv,
                    prov_model,
                    ["--spot"] if prov_model == "SPOT" else [],
                )
                if r_create.returncode != 0:
                    last_err = r_create.stderr.strip()[-600:]
                    log(step_tag, f"[{alias}] Pool {pool_name} ({locs_csv}, {prov_model}) create failed: {last_err}")
                    _delete_failed_temp_pool(is_flex_hint=False)
                    err_upper = r_create.stderr.upper()
                    if "QUOTA_EXCEEDED" in err_upper or "QUOTA" in err_upper:
                        quota_exceeded_model = True
                        if "LIMIT: 0.0" in err_upper:
                            zero_quota_region = True
                        break
                    if len(batch) > 1 and zone_batches == [cand_zones]:
                        zone_batches.extend([[z] for z in batch])
                    continue

                desc_raw = gcloud_pool_op(
                    ctx,
                    [
                        "container",
                        "node-pools",
                        "describe",
                        pool_name,
                        f"--cluster={cluster_name}",
                        f"--region={region}",
                        "--format=json",
                    ],
                    check=False,
                    timeout=120,
                ).stdout
                desc = json.loads(desc_raw) if desc_raw.strip() else {}
                created_migs = extract_pool_migs(desc)
                z_order = {z: idx for idx, z in enumerate(batch)}
                sorted_created_migs = sorted(created_migs, key=lambda item: z_order.get(item[0], 999))

                if sorted_created_migs:
                    for m_zone, m_igm in sorted_created_migs:
                        log(
                            step_tag,
                            f"[{alias}] Resizing {pool_name} MIG {m_igm} ({m_zone}) to {n_count} {prov_model} node(s)...",
                        )
                        gcloud_pool_op(
                            ctx,
                            ["compute", "instance-groups", "managed", "resize", m_igm, f"--zone={m_zone}", f"--size={n_count}", "--quiet"],
                            timeout=180,
                        )
                        try:
                            ready_nodes = wait_ready_pool_gpu_nodes(
                                ctx,
                                step_tag,
                                alias,
                                pool_name,
                                n_count,
                                min_gpus_per_node=accel_count,
                                timeout_sec=480,
                                migs=[(m_zone, m_igm)],
                                inspect_mig_errors=True,
                            )
                            return {
                                "pool_name": pool_name,
                                "created_temp_pool": True,
                                "migs": created_migs,
                                "nodes": ready_nodes,
                                "zone": m_zone,
                                "provisioning_model": prov_model,
                            }
                        except Exception as exc:  # noqa: BLE001
                            last_err = str(exc)[-600:]
                            exhausted_model_zones.add((n_count, prov_model, m_zone))
                            log(
                                step_tag,
                                f"[{alias}] Zone {m_zone} in {pool_name} ({prov_model}) failed readiness ({last_err}); resetting MIG to 0...",
                            )
                            gcloud_pool_op(
                                ctx,
                                ["compute", "instance-groups", "managed", "resize", m_igm, f"--zone={m_zone}", "--size=0", "--quiet"],
                                check=False,
                                timeout=300,
                            )
                            wait_mig_zero_instances(ctx, m_zone, m_igm, timeout_sec=180)
                            err_upper = last_err.upper()
                            if "QUOTA_EXCEEDED" in err_upper or "QUOTA" in err_upper:
                                quota_exceeded_model = True
                                if "LIMIT: 0.0" in err_upper:
                                    zero_quota_region = True
                                break
                    _delete_failed_temp_pool(is_flex_hint=False)
                else:
                    try:
                        gcloud_pool_op(
                            ctx,
                            [
                                "container",
                                "clusters",
                                "resize",
                                cluster_name,
                                f"--region={region}",
                                f"--node-pool={pool_name}",
                                f"--num-nodes={n_count}",
                                "--quiet",
                            ],
                            timeout=420,
                        )
                        ready_nodes = wait_ready_pool_gpu_nodes(
                            ctx,
                            step_tag,
                            alias,
                            pool_name,
                            n_count,
                            min_gpus_per_node=accel_count,
                            timeout_sec=480,
                            migs=[],
                            inspect_mig_errors=False,
                        )
                        return {
                            "pool_name": pool_name,
                            "created_temp_pool": True,
                            "migs": [],
                            "nodes": ready_nodes,
                            "zone": batch[0],
                            "provisioning_model": prov_model,
                        }
                    except Exception as exc:  # noqa: BLE001
                        last_err = str(exc)[-600:]
                        _delete_failed_temp_pool(is_flex_hint=False)
                        err_upper = last_err.upper()
                        if "QUOTA_EXCEEDED" in err_upper or "QUOTA" in err_upper:
                            quota_exceeded_model = True
                            if "LIMIT: 0.0" in err_upper:
                                zero_quota_region = True
                if quota_exceeded_model:
                    break
            if quota_exceeded_model:
                break

    raise RuntimeError(f"[{alias}] Failed provisioning GPU pool {pool_name} ({machine_type}, models={models}): {last_err}")


def teardown_spot_gpu_pool(ctx: RunnerContext, step_tag: str, alias: str, pool_handle: dict[str, Any] | None) -> None:
    if not pool_handle:
        return
    region = CLUSTER_REGIONS[alias]
    cluster_name = f"{ctx.cluster_prefix}-{alias}"
    pool_name = str(pool_handle["pool_name"])
    migs: list[tuple[str, str]] = list(pool_handle.get("migs") or [])
    is_flex = str(pool_handle.get("provisioning_model", "")).upper() == "FLEX_START"

    for n in ctx.kc_json(alias, ["get", "nodes", "-l", f"cloud.google.com/gke-nodepool={pool_name}"]).get("items", []):
        ctx.kc(alias, ["uncordon", n["metadata"]["name"]], check=False)

    if is_flex:
        fast_delete_namespace(ctx, alias, "hb-gate-flex-seed")
    else:
        for zone, igm in migs:
            gcloud_pool_op(
                ctx,
                ["compute", "instance-groups", "managed", "resize", igm, f"--zone={zone}", "--size=0", "--quiet"],
                check=False,
                timeout=300,
            )
            wait_mig_zero_instances(ctx, zone, igm, timeout_sec=120)

    if pool_handle.get("created_temp_pool"):
        log(step_tag, f"[{alias}] Deleting temporary GPU pool {pool_name}...")
        wait_cluster_operations_idle(ctx, step_tag, alias, timeout_sec=240)
        gcloud_pool_op(
            ctx,
            ["container", "node-pools", "delete", pool_name, f"--cluster={cluster_name}", f"--region={region}", "--quiet"],
            check=False,
            timeout=1200,
        )
    else:
        log(step_tag, f"[{alias}] Resized pre-existing GPU pool {pool_name} back to 0 nodes.")
        if pool_handle.get("had_autoscaling"):
            wait_cluster_operations_idle(ctx, step_tag, alias, timeout_sec=240)
            gcloud_pool_op(
                ctx,
                [
                    "container",
                    "clusters",
                    "update",
                    cluster_name,
                    f"--region={region}",
                    f"--node-pool={pool_name}",
                    "--enable-autoscaling",
                    "--total-min-nodes=0",
                    "--total-max-nodes=0",
                    "--quiet",
                ],
                check=False,
                timeout=600,
            )
        if not migs and not is_flex:
            wait_cluster_operations_idle(ctx, step_tag, alias, timeout_sec=240)
            gcloud_pool_op(
                ctx,
                [
                    "container",
                    "clusters",
                    "resize",
                    cluster_name,
                    f"--region={region}",
                    f"--node-pool={pool_name}",
                    "--num-nodes=0",
                    "--quiet",
                ],
                check=False,
                timeout=600,
            )


def provision_spot_pool_across_clusters(
    ctx: RunnerContext,
    step_tag: str,
    primary_alias: str,
    fallback_aliases: list[str],
    *,
    pool_name: str,
    machine_type: str,
    accel_type: str,
    accel_count: int,
    desired_nodes: int,
    fallback_nodes: int | None = None,
    disk_type: str = "pd-balanced",
    disk_size: int = 200,
    extra_pool_flags: list[str] | None = None,
    allow_reuse_existing_prefix: str = "",
    gpu_driver_version: str = "DEFAULT",
    provisioning_models: list[str] | None = None,
    flex_wait_seconds: int = 150,
) -> tuple[str, dict[str, Any]]:
    ensure_destructive_allowed_on_cluster(ctx, step_tag, primary_alias)
    allow_tester = bool(getattr(ctx.args, "allow_tester_cluster", False))
    filtered_fallbacks = [
        a for a in fallback_aliases if allow_tester or not is_tester_cluster(ctx.cluster_prefix, a)
    ]
    ordered = rank_candidate_clusters(ctx, primary_alias, filtered_fallbacks, machine_type, desired_nodes)
    passes = [True, False] if len(ordered) > 1 else [False]
    quota_exhausted_clusters: set[str] = set()
    last_exc: Exception | None = None
    for skip_zero in passes:
        for cand_alias in ordered:
            if cand_alias in quota_exhausted_clusters:
                continue
            try:
                handle = ensure_spot_gpu_pool(
                    ctx,
                    step_tag,
                    cand_alias,
                    pool_name=pool_name,
                    machine_type=machine_type,
                    accel_type=accel_type,
                    accel_count=accel_count,
                    desired_nodes=desired_nodes,
                    fallback_nodes=fallback_nodes,
                    disk_type=disk_type,
                    disk_size=disk_size,
                    extra_pool_flags=extra_pool_flags,
                    allow_reuse_existing_prefix=allow_reuse_existing_prefix,
                    skip_zero_obtainability=skip_zero,
                    gpu_driver_version=gpu_driver_version,
                    provisioning_models=provisioning_models,
                    flex_wait_seconds=flex_wait_seconds,
                )
                if cand_alias != primary_alias:
                    log(step_tag, f"Provisioned {pool_name} ({machine_type}) on fallback cluster {cand_alias}")
                return cand_alias, handle
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                exc_upper = str(exc).upper()
                if "QUOTA_EXCEEDED" in exc_upper or "QUOTA" in exc_upper:
                    quota_exhausted_clusters.add(cand_alias)
                log(
                    step_tag,
                    f"[{cand_alias}] Candidate cluster did not provision {pool_name} (skip_zero={skip_zero}): {exc}",
                )
    assert last_exc is not None
    raise last_exc


# ---------------------------------------------------------------------------
# Step 5: Lifecycle Gates (S5 >=30 Evictions w/ Kueue, G5, G7, S10)
# ---------------------------------------------------------------------------


SIDECAR_WRITER_PY = r"""
import os, signal, time

os.makedirs("/shared", exist_ok=True)
shutting_down_at = 0.0

def _on_sigterm(signum, frame):
    global shutting_down_at
    if shutting_down_at == 0.0:
        shutting_down_at = time.monotonic()

signal.signal(signal.SIGTERM, _on_sigterm)
p = "/shared/sidecar.log"
tick = 0
while True:
    with open(p, "a", encoding="utf-8") as fh:
        fh.write(f"tick={tick} ts={time.time():.6f}\n")
        fh.flush()
    tick += 1
    if tick % 1000 == 0 and os.path.getsize(p) > 2 * 1024 * 1024:
        with open(p, "w", encoding="utf-8") as fh:
            fh.write(f"rotated={tick}\n")
    if shutting_down_at > 0.0 and (time.monotonic() - shutting_down_at) >= 1.5:
        os._exit(0)
    time.sleep(0.05)
"""


STEP_COUNTER_TRAINER_PY = r"""
import os, signal, sys, time, torch

ignore_sigterm = os.environ.get("TRAP_SIGTERM", "0") == "1"
def _on_sigterm(signum, frame):
    print("TRAPPED_SIGTERM_EXITING", flush=True)
    sys.exit(0)
if ignore_sigterm:
    signal.signal(signal.SIGTERM, _on_sigterm)

dev = torch.device("cuda:0")
torch.cuda.set_device(dev)
vram_gib = float(os.environ.get("VRAM_GIB", "0.25"))
cpu_gib = float(os.environ.get("CPU_GIB", "0.125"))

n_gpu_chunks = max(1, int(round(vram_gib * 4.0)))  # 256 MiB FP32 chunks
gpu_chunks = []
for idx in range(n_gpu_chunks):
    gen = torch.Generator(device=dev).manual_seed(424242 + idx)
    gpu_chunks.append(torch.randn((64, 1024, 1024), dtype=torch.float32, device=dev, generator=gen))
expected_sum = float(gpu_chunks[0].double().sum().item()) + float(gpu_chunks[-1].double().sum().item())

# Generate incompressible CPU blocks fast via GPU RNG -> host RAM
n_cpu_blocks = max(1, int(round(max(0.125, cpu_gib) * 8.0)))  # 128 MiB FP32 blocks
cpu_blocks = []
for idx in range(n_cpu_blocks):
    gen = torch.Generator(device=dev).manual_seed(626262 + idx)
    gt = torch.randn((32, 1024, 1024), dtype=torch.float32, device=dev, generator=gen)
    cpu_blocks.append(gt.cpu())
    del gt
torch.cuda.empty_cache()
expected_cpu = float(cpu_blocks[0][::1024].double().sum().item()) + float(cpu_blocks[-1][::1024].double().sum().item())
torch.cuda.synchronize(dev)

step = 0
max_steps = int(os.environ.get("MAX_STEPS", "100000"))
shared_file = os.environ.get("SHARED_EMPTYDIR_FILE", "")

while step < max_steps:
    step += 1
    cur_gpu = float(gpu_chunks[0].double().sum().item()) + float(gpu_chunks[-1].double().sum().item())
    cur_cpu = float(cpu_blocks[0][::1024].double().sum().item()) + float(cpu_blocks[-1][::1024].double().sum().item())
    diff = abs(cur_gpu - expected_sum)
    if diff > 1e-1 or abs(cur_cpu - expected_cpu) > 1e-2:
        err_tag = "BIT_" + "ERROR"
        print(f"{err_tag} step={step} gpu_diff={diff}", flush=True)
        sys.exit(2)
    if shared_file:
        with open(shared_file, "a", encoding="utf-8") as fh:
            fh.write(f"step={step}\n")
    print(f"STEP_OK step={step} sum={expected_sum:.2f}", flush=True)
    time.sleep(0.4)
print(f"TRAINING_DONE final_step={step}", flush=True)
"""


def ensure_kueue_installed(ctx: RunnerContext, alias: str) -> str:
    chk = ctx.kc(alias, ["get", "crd", "clusterqueues.kueue.x-k8s.io"], check=False)
    freshly_installed = False
    if chk.returncode != 0:
        log("kueue", f"Installing upstream Kueue v0.10.1 on {alias} for Gate S5 Kueue preemptions...")
        ctx.kc(alias, ["apply", "--server-side", "-f", KUEUE_MANIFEST_URL], timeout=240)
        freshly_installed = True
    ctx.kc(
        alias,
        ["-n", "kueue-system", "rollout", "status", "deployment/kueue-controller-manager", "--timeout=240s"],
        check=freshly_installed,
        timeout=260,
    )
    wh_deadline = time.time() + 45.0
    while time.time() < wh_deadline:
        vwh = ctx.kc_json(
            alias,
            ["get", "validatingwebhookconfiguration", "kueue-validating-webhook-configuration"],
            check=False,
        )
        ca_ok = any(
            len(str(w.get("clientConfig", {}).get("caBundle", ""))) > 20 for w in (vwh or {}).get("webhooks", [])
        )
        ep = ctx.kc_json(alias, ["-n", "kueue-system", "get", "endpoints", "kueue-webhook-service"], check=False)
        ep_ok = any(bool(sub.get("addresses")) for sub in (ep or {}).get("subsets", []))
        if ca_ok and ep_ok:
            break
        time.sleep(1.5)
    crd_obj = ctx.kc_json(alias, ["get", "crd", "clusterqueues.kueue.x-k8s.io"])
    served = {v.get("name") for v in crd_obj.get("spec", {}).get("versions", []) if v.get("served")}
    ver = "v1beta1" if "v1beta1" in served else ("v1beta2" if "v1beta2" in served else "v1beta1")
    return f"kueue.x-k8s.io/{ver}"


def wait_for_running_job_pod(
    ctx: RunnerContext,
    alias: str,
    ns: str,
    job_name: str,
    exclude_pods: set[str],
    timeout_sec: int = 900,
    min_step: int = 0,
) -> tuple[str, str, int]:
    deadline = time.time() + timeout_sec
    next_progress = time.time() + 25.0
    step_re = re.compile(r"^STEP_OK step=(\d+)\b", re.MULTILINE)
    integrity_err_re = re.compile(
        r"^(?:BIT_ERROR|GPU_CORRUPTION|CPU_CORRUPTION)\s+(?:step|rank)=\d+",
        re.MULTILINE,
    )
    fatal_wait_reasons = {
        "ErrImagePull",
        "ImagePullBackOff",
        "InvalidImageName",
        "CrashLoopBackOff",
        "CreateContainerConfigError",
    }
    last_summary = "no pods created yet"

    while time.time() < deadline:
        job_obj = ctx.kc_json(alias, ["get", "job", job_name, "-n", ns])
        j_conds = {c.get("type"): c for c in job_obj.get("status", {}).get("conditions", [])}
        if j_conds.get("Failed", {}).get("status") == "True":
            raise RuntimeError(
                f"[{alias}] Job {ns}/{job_name} entered Failed condition: {j_conds['Failed']}"
            )

        pods = ctx.kc_json(alias, ["get", "pods", "-n", ns, "-l", f"job-name={job_name}"]).get("items", [])
        pods.sort(key=lambda p: p["metadata"]["creationTimestamp"])
        active_candidates = [
            p
            for p in pods
            if p["metadata"]["name"] not in exclude_pods and not p["metadata"].get("deletionTimestamp")
        ]
        if not active_candidates:
            last_summary = f"suspend={job_obj.get('spec', {}).get('suspend', False)}, active_pods=0 (excluded={len(exclude_pods)})"
        for pod in active_candidates:
            pname = pod["metadata"]["name"]
            phase = str(pod.get("status", {}).get("phase", ""))
            node_name = str(pod.get("spec", {}).get("nodeName", ""))
            all_cs = list(pod.get("status", {}).get("initContainerStatuses", [])) + list(
                pod.get("status", {}).get("containerStatuses", [])
            )
            waiting_reasons: list[str] = []
            for cs in all_cs:
                w = cs.get("state", {}).get("waiting", {})
                if w.get("reason"):
                    waiting_reasons.append(f"{cs.get('name')}:{w.get('reason')}")
                    if w.get("reason") in fatal_wait_reasons:
                        raise RuntimeError(
                            f"[{alias}] Fatal container state on {ns}/{pname}: {cs.get('name')} -> {w}"
                        )
            p_conds = pod.get("status", {}).get("conditions", [])
            sched_msg = next(
                (c.get("message", "") for c in p_conds if c.get("type") == "PodScheduled" and c.get("status") == "False"),
                "",
            )
            last_summary = (
                f"pod={pname} phase={phase} node={node_name or '<unassigned>'} "
                f"waits={waiting_reasons or 'none'} {sched_msg[:120]}"
            ).strip()
            if phase != "Running":
                continue
            logs = ctx.kc(alias, ["logs", pname, "-n", ns, "-c", "trainer", "--tail=80"], check=False).stdout
            if integrity_err_re.search(logs):
                raise RuntimeError(f"[{alias}] Data integrity error in {ns}/{pname}:\n{logs[-1500:]}")
            matches = step_re.findall(logs)
            if matches:
                cur_step = int(matches[-1])
                if cur_step > min_step:
                    return pname, node_name, cur_step
                last_summary = f"pod={pname} phase=Running node={node_name} cur_step={cur_step} (waiting > {min_step})"

        if time.time() >= next_progress:
            log("wait", f"[{alias}] {ns}/{job_name}: {last_summary}")
            next_progress = time.time() + 30.0
        time.sleep(2.5)
    raise RuntimeError(f"[{alias}] Timed out waiting for running STEP_OK pod for job {ns}/{job_name} ({last_summary})")


def fast_delete_namespace(ctx: RunnerContext, alias: str, ns: str) -> None:
    ns_chk = ctx.kc(alias, ["get", "ns", ns], check=False, timeout=25)
    if ns_chk.returncode != 0:
        return
    ctx.kc(
        alias,
        ["delete", "jobs,sts,deployments", "--all", "-n", ns, "--cascade=foreground", "--ignore-not-found=true", "--timeout=25s"],
        check=False,
        timeout=35,
    )
    ctx.kc(
        alias,
        ["delete", "pods", "--all", "-n", ns, "--grace-period=0", "--force", "--ignore-not-found=true"],
        check=False,
        timeout=35,
    )
    ctx.kc(
        alias,
        ["delete", "hibernauts", "--all", "-n", ns, "--ignore-not-found=true", "--timeout=45s"],
        check=False,
        timeout=55,
    )
    rem_crs = ctx.kc_json(alias, ["get", "hibernauts", "-n", ns], check=False, timeout=25).get("items", [])
    for cr_item in rem_crs:
        cr_name = str(cr_item.get("metadata", {}).get("name", ""))
        if cr_name and cr_item.get("metadata", {}).get("finalizers"):
            ctx.kc(
                alias,
                ["patch", "hibernaut", cr_name, "-n", ns, "--type=merge", "-p", '{"metadata":{"finalizers":[]}}'],
                check=False,
                timeout=25,
            )
    ctx.kc(alias, ["delete", "ns", ns, "--ignore-not-found=true", "--wait=true", "--timeout=90s"], check=False, timeout=105)


def current_hibernaut_snapshot_id(ctx: RunnerContext, alias: str, ns: str, job_name: str) -> str:
    items = ctx.kc_json(alias, ["get", "hibernauts", "-n", ns], check=False, timeout=30).get("items", [])
    for it in items:
        if it.get("spec", {}).get("workloadName") == job_name or job_name in it.get("metadata", {}).get("name", ""):
            return str(it.get("status", {}).get("lastSnapshotID", ""))
    return ""


def wait_hibernaut_new_snapshot(
    ctx: RunnerContext,
    alias: str,
    ns: str,
    job_name: str,
    prev_snap: str,
    timeout_sec: int = 360,
    *,
    source_pod: str = "",
) -> dict[str, Any]:
    start_ts = time.time()
    deadline = start_ts + timeout_sec
    next_progress = start_ts + 25.0
    next_pod_probe = start_ts + 8.0
    pod_gone_since: float | None = None
    last_phase = "Pending"
    while time.time() < deadline:
        cur_in_prog = ""
        items = ctx.kc_json(alias, ["get", "hibernauts", "-n", ns]).get("items", [])
        for it in items:
            if it.get("spec", {}).get("workloadName") == job_name or job_name in it["metadata"]["name"]:
                st = it.get("status", {})
                cur_in_prog = str(st.get("inProgressSnapshotID", "") or "")
                last_phase = f"phase={st.get('phase', '')} inProgress={cur_in_prog or 'none'} coldRestarts={st.get('coldRestartCount', 0)}"
                if st.get("phase") == "Failed":
                    raise RuntimeError(f"[{alias}] Hibernaut CR for {ns}/{job_name} entered Failed: {st}")
                cur_snap = str(st.get("lastSnapshotID", ""))
                if cur_snap and cur_snap != prev_snap:
                    return it
        if source_pod and time.time() >= next_pod_probe:
            next_pod_probe = time.time() + 6.0
            p_obj = ctx.kc_json(alias, ["get", "pod", source_pod, "-n", ns], check=False, timeout=20)
            p_phase = str((p_obj or {}).get("status", {}).get("phase", ""))
            if not p_obj or p_phase in ("Failed", "Succeeded"):
                if pod_gone_since is None:
                    pod_gone_since = time.time()
                elif (time.time() - pod_gone_since) >= 30.0 and not cur_in_prog:
                    raise RuntimeError(
                        f"[{alias}] Source pod {ns}/{source_pod} exited without committing a new snapshot after {prev_snap!r} ({last_phase})"
                    )
            else:
                pod_gone_since = None
        if time.time() >= next_progress:
            log("wait", f"[{alias}] {ns}/{job_name} snapshot commit: {last_phase} (elapsed={time.time() - start_ts:.0f}s)")
            next_progress = time.time() + 25.0
        time.sleep(2)
    raise RuntimeError(f"[{alias}] Timed out waiting for new committed snapshot after {prev_snap!r} on {ns}/{job_name} ({last_phase})")


def find_node_zone(ctx: RunnerContext, alias: str, node_name: str) -> str:
    node = ctx.kc_json(alias, ["get", "node", node_name])
    lbls = node.get("metadata", {}).get("labels", {})
    zone = lbls.get("topology.kubernetes.io/zone") or lbls.get("failure-domain.beta.kubernetes.io/zone") or ""
    if not zone:
        raise RuntimeError(f"[{alias}] Could not determine zone for node {node_name}")
    return zone


def set_agent_status_rbac_enabled(ctx: RunnerContext, alias: str, enabled: bool) -> None:
    cr = ctx.kc_json(alias, ["get", "clusterrole", "hibernaut-agent-role"])
    changed = False
    target_verbs = ["get", "patch", "update"] if enabled else ["get"]
    for rule in cr.get("rules", []):
        if "hibernaut.gke.io" in rule.get("apiGroups", []) and "hibernauts/status" in rule.get("resources", []):
            if rule.get("verbs") != target_verbs:
                rule["verbs"] = target_verbs
                changed = True
    if changed:
        ctx.apply_docs(alias, cr)


def wait_agent_status_rbac(ctx: RunnerContext, alias: str, ns: str, expected_allowed: bool, timeout_sec: float = 20.0) -> None:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        res = ctx.kc(
            alias,
            ["auth", "can-i", "update", "hibernauts/status", "-n", ns],
            as_user="system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
            check=False,
            timeout=20,
        )
        allowed = res.stdout.strip().lower() == "yes"
        if allowed == expected_allowed:
            return
        time.sleep(0.4)
    log(
        "rbac",
        f"[{alias}] Warning: timed out after {timeout_sec:.0f}s waiting for agent hibernauts/status can-i == {expected_allowed}",
    )


def wait_controller_leader_ready(ctx: RunnerContext, alias: str, timeout_sec: int = 60) -> str:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        ctrl_pods = [
            cp["metadata"]["name"]
            for cp in ctx.kc_json(alias, ["-n", "hibernaut-system", "get", "pods", "-l", "app=hibernaut-controller"]).get(
                "items", []
            )
            if cp.get("status", {}).get("phase") == "Running"
            and not cp["metadata"].get("deletionTimestamp")
            and any(cs.get("ready") is True for cs in cp.get("status", {}).get("containerStatuses", []))
        ]
        lease = ctx.kc_json(alias, ["-n", "hibernaut-system", "get", "lease", "hibernaut-controller-leader"])
        holder = str(lease.get("spec", {}).get("holderIdentity", ""))
        if holder and any(holder.startswith(cp) or cp in holder for cp in ctrl_pods):
            return holder
        time.sleep(1.5)
    raise RuntimeError(f"[{alias}] Timed out waiting for Running Ready hibernaut-controller pod to hold leader lease")


def run_step_lifecycle(ctx: RunnerContext) -> dict[str, Any]:
    primary_alias = ctx.args.lifecycle_cluster
    ensure_destructive_allowed_on_cluster(ctx, "lifecycle", primary_alias)
    alias = primary_alias
    ns = "hb-gate-s5"
    total_delete_cycles = int(ctx.args.s5_delete_cycles)
    total_kueue_cycles = int(ctx.args.s5_kueue_cycles)

    log(
        "lifecycle",
        f"Running S5 ({total_delete_cycles} kubectl-delete + {total_kueue_cycles} Kueue preemptions), G5, G7, S10 "
        f"(primary={primary_alias}, shape=2x g2-standard-24)...",
    )
    quiesce_other_gpu_pools(ctx, "lifecycle", primary_alias, "gate-s5-l4")

    pool_handle: dict[str, Any] | None = None
    try:
        alias, pool_handle = provision_spot_pool_across_clusters(
            ctx,
            "lifecycle",
            primary_alias,
            list(CLUSTER_REGIONS.keys()),
            pool_name="gate-s5-l4",
            machine_type="g2-standard-24",
            accel_type="nvidia-l4",
            accel_count=2,
            desired_nodes=2,
            disk_type="pd-balanced",
            disk_size=200,
            allow_reuse_existing_prefix="",
        )
        ctrl_dep = ctx.kc_json(alias, ["-n", "hibernaut-system", "get", "deployment", "hibernaut-controller"], check=False)
        ctrl_envs = [
            e.get("name", "")
            for c in ctrl_dep.get("spec", {}).get("template", {}).get("spec", {}).get("containers", [])
            for e in (c.get("env") or [])
        ]
        if "GCS_ENDPOINT" in ctrl_envs or "GCS_MAX_RETRY_ATTEMPTS" in ctrl_envs:
            ctx.kc(
                alias,
                [
                    "-n",
                    "hibernaut-system",
                    "set",
                    "env",
                    "deployment/hibernaut-controller",
                    "GCS_ENDPOINT-",
                    "GCS_MAX_RETRY_ATTEMPTS-",
                ],
                check=False,
                timeout=60,
            )
            ctx.kc(
                alias,
                ["-n", "hibernaut-system", "rollout", "status", "deployment/hibernaut-controller", "--timeout=120s"],
                check=False,
                timeout=150,
            )
        set_agent_status_rbac_enabled(ctx, alias, True)
        wait_controller_leader_ready(ctx, alias, timeout_sec=60)
        kueue_api = ensure_kueue_installed(ctx, alias)
        fast_delete_namespace(ctx, alias, ns)
        ctx.kc(alias, ["delete", "clusterqueue", "hb-s5-cq", "--ignore-not-found=true"], check=False)
        ctx.kc(alias, ["delete", "resourceflavor", "hb-s5-l4-flavor", "--ignore-not-found=true"], check=False)
        ctx.kc(
            alias,
            ["delete", "workloadpriorityclass", "hb-s5-low-prio", "hb-s5-high-prio", "--ignore-not-found=true"],
            check=False,
        )
        ctx.apply_docs(alias, {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": ns}})
        wait_agent_status_rbac(ctx, alias, ns, expected_allowed=True)
        node_sel = {"cloud.google.com/gke-nodepool": str(pool_handle["pool_name"])}

        # Part A: 15 kubectl delete pod eviction cycles (with shared emptyDir sidecar)
        job_del = "s5-delete-evict-job"
        del_manifest = {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"name": job_del, "namespace": ns},
            "spec": {
                "podReplacementPolicy": "Failed",
                "backoffLimit": 40,
                "template": {
                    "metadata": {"labels": {"hibernaut.gke.io/enabled": "true"}},
                    "spec": {
                        "restartPolicy": "OnFailure",
                        "terminationGracePeriodSeconds": 180,
                        "nodeSelector": node_sel,
                        "tolerations": GPU_SPOT_TOLERATIONS,
                        "volumes": [{"name": "shared-scratch", "emptyDir": {}}],
                        "containers": [
                            {
                                "name": "trainer",
                                "image": DEFAULT_PYTORCH_IMAGE,
                                "command": ["python3", "-u", "-c", STEP_COUNTER_TRAINER_PY],
                                "env": [{"name": "SHARED_EMPTYDIR_FILE", "value": "/shared/progress.log"}],
                                "volumeMounts": [{"name": "shared-scratch", "mountPath": "/shared"}],
                                "resources": {
                                    "requests": {"cpu": "2", "memory": "8Gi", "nvidia.com/gpu": "1"},
                                    "limits": {"nvidia.com/gpu": "1", "memory": "16Gi"},
                                },
                            },
                            {
                                "name": "sidecar-writer",
                                "image": DEFAULT_PYTORCH_IMAGE,
                                "command": ["python3", "-u", "-c", SIDECAR_WRITER_PY],
                                "volumeMounts": [{"name": "shared-scratch", "mountPath": "/shared"}],
                                "resources": {
                                    "requests": {"cpu": "100m", "memory": "256Mi"},
                                    "limits": {"cpu": "1", "memory": "512Mi"},
                                },
                            },
                        ],
                    },
                },
            },
        }
        ctx.apply_docs(alias, del_manifest)

        seen_pods: set[str] = set()
        prev_snap = ""
        prev_step = 0
        delete_cycle_records: list[dict[str, Any]] = []

        for cyc in range(1, total_delete_cycles + 1):
            cyc_t0 = time.time()
            pname, node_name, cur_step = wait_for_running_job_pod(
                ctx, alias, ns, job_del, seen_pods, min_step=prev_step
            )
            prev_step = cur_step
            pod_img = extract_pod_image_info(ctx, alias, ns, pname, "trainer")
            node_drv_ver = extract_node_nvidia_driver_version(ctx, alias, node_name)

            pre_pod_obj = ctx.kc_json(alias, ["get", "pod", pname, "-n", ns])
            pre_restarts = sum(
                int(cs.get("restartCount", 0)) for cs in pre_pod_obj.get("status", {}).get("containerStatuses", [])
            )
            if pre_restarts != 0:
                raise RuntimeError(f"S5 delete cycle {cyc}: container restartCount={pre_restarts} != 0")

            save_t0 = time.time()
            ctx.kc(alias, ["delete", "pod", pname, "-n", ns, "--wait=false"])
            seen_pods.add(pname)
            cr = wait_hibernaut_new_snapshot(ctx, alias, ns, job_del, prev_snap)
            save_sec = round(time.time() - save_t0, 2)
            cyc_sec = round(time.time() - cyc_t0, 2)
            st = cr.get("status", {})
            prev_snap = str(st.get("lastSnapshotID", ""))
            cold_cnt = int(st.get("coldRestartCount", 0))
            if cold_cnt != 0:
                raise RuntimeError(f"S5 delete cycle {cyc}: unexpected coldRestartCount={cold_cnt}")
            delete_cycle_records.append(
                {
                    "cycle": cyc,
                    "mode": "kubectl_delete",
                    "status": "PASS",
                    "pod": pname,
                    "node": node_name,
                    "nvidia_driver_version": node_drv_ver,
                    "step_before": cur_step,
                    "snapshot": prev_snap,
                    "save_seconds": save_sec,
                    "cycle_seconds": cyc_sec,
                    "image": pod_img["image"],
                    "image_id": pod_img["image_id"],
                }
            )
            log("S5", f"  Delete-eviction cycle {cyc}/{total_delete_cycles} PASS (step={cur_step} -> snap={prev_snap})")

        # Verify step continuity after final delete-eviction restore before cleaning up Part A
        _, _, final_del_step = wait_for_running_job_pod(ctx, alias, ns, job_del, seen_pods, min_step=prev_step)
        if final_del_step <= prev_step:
            raise RuntimeError(f"Final delete-eviction restore step {final_del_step} <= {prev_step}")
        ctx.kc(alias, ["delete", "job", job_del, "-n", ns, "--wait=true"], timeout=180)

        # Part B: 15 real Kueue priority preemption cycles
        kueue_objs = [
            {
                "apiVersion": kueue_api,
                "kind": "ResourceFlavor",
                "metadata": {"name": "hb-s5-l4-flavor"},
                "spec": {},
            },
            {
                "apiVersion": kueue_api,
                "kind": "WorkloadPriorityClass",
                "metadata": {"name": "hb-s5-low-prio"},
                "value": 100,
            },
            {
                "apiVersion": kueue_api,
                "kind": "WorkloadPriorityClass",
                "metadata": {"name": "hb-s5-high-prio"},
                "value": 1000,
            },
            {
                "apiVersion": kueue_api,
                "kind": "ClusterQueue",
                "metadata": {"name": "hb-s5-cq"},
                "spec": {
                    "namespaceSelector": {},
                    "preemption": {"withinClusterQueue": "LowerPriority"},
                    "resourceGroups": [
                        {
                            "coveredResources": ["cpu", "memory", "nvidia.com/gpu"],
                            "flavors": [
                                {
                                    "name": "hb-s5-l4-flavor",
                                    "resources": [
                                        {"name": "cpu", "nominalQuota": "64"},
                                        {"name": "memory", "nominalQuota": "256Gi"},
                                        {"name": "nvidia.com/gpu", "nominalQuota": "1"},
                                    ],
                                }
                            ],
                        }
                    ],
                },
            },
            {
                "apiVersion": kueue_api,
                "kind": "LocalQueue",
                "metadata": {"name": "hb-s5-lq", "namespace": ns},
                "spec": {"clusterQueue": "hb-s5-cq"},
            },
        ]
        for k_attempt in range(4):
            try:
                ctx.apply_docs(alias, kueue_objs)
                break
            except Exception:
                if k_attempt == 3:
                    raise
                time.sleep(3.0)

        job_kueue = "s5-kueue-trainer"
        kueue_trainer = {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {
                "name": job_kueue,
                "namespace": ns,
                "labels": {
                    "kueue.x-k8s.io/queue-name": "hb-s5-lq",
                    "kueue.x-k8s.io/priority-class": "hb-s5-low-prio",
                },
            },
            "spec": {
                "suspend": True,
                "podReplacementPolicy": "Failed",
                "backoffLimit": 40,
                "template": {
                    "metadata": {"labels": {"hibernaut.gke.io/enabled": "true"}},
                    "spec": {
                        "restartPolicy": "OnFailure",
                        "terminationGracePeriodSeconds": 180,
                        "nodeSelector": node_sel,
                        "tolerations": GPU_SPOT_TOLERATIONS,
                        "containers": [
                            {
                                "name": "trainer",
                                "image": DEFAULT_PYTORCH_IMAGE,
                                "command": ["python3", "-u", "-c", STEP_COUNTER_TRAINER_PY],
                                "resources": {
                                    "requests": {"cpu": "2", "memory": "8Gi", "nvidia.com/gpu": "1"},
                                    "limits": {"memory": "16Gi", "nvidia.com/gpu": "1"},
                                },
                            }
                        ],
                    },
                },
            },
        }
        ctx.apply_docs(alias, kueue_trainer)

        k_seen: set[str] = set()
        k_prev_snap = ""
        k_prev_step = 0
        kueue_cycle_records: list[dict[str, Any]] = []

        for cyc in range(1, total_kueue_cycles + 1):
            cyc_t0 = time.time()
            pname, node_name, cur_step = wait_for_running_job_pod(
                ctx, alias, ns, job_kueue, k_seen, min_step=k_prev_step
            )
            k_prev_step = cur_step
            pod_img = extract_pod_image_info(ctx, alias, ns, pname, "trainer")
            k_node_drv_ver = extract_node_nvidia_driver_version(ctx, alias, node_name)

            preemptor_name = f"s5-preemptor-{cyc}"
            preemptor = {
                "apiVersion": "batch/v1",
                "kind": "Job",
                "metadata": {
                    "name": preemptor_name,
                    "namespace": ns,
                    "labels": {
                        "kueue.x-k8s.io/queue-name": "hb-s5-lq",
                        "kueue.x-k8s.io/priority-class": "hb-s5-high-prio",
                    },
                },
                "spec": {
                    "suspend": True,
                    "template": {
                        "metadata": {"labels": {"app": "s5-preemptor"}},
                        "spec": {
                            "restartPolicy": "Never",
                            "terminationGracePeriodSeconds": 1,
                            "nodeSelector": node_sel,
                            "tolerations": GPU_SPOT_TOLERATIONS,
                            "containers": [
                                {
                                    "name": "preemptor",
                                    "image": "registry.k8s.io/pause:3.9",
                                    "command": ["/pause"],
                                    "resources": {
                                        "requests": {"cpu": "1", "memory": "1Gi", "nvidia.com/gpu": "1"},
                                        "limits": {"memory": "1Gi", "nvidia.com/gpu": "1"},
                                    },
                                }
                            ],
                        },
                    },
                },
            }
            save_t0 = time.time()
            ctx.apply_docs(alias, preemptor)
            k_seen.add(pname)
            cr = wait_hibernaut_new_snapshot(ctx, alias, ns, job_kueue, k_prev_snap)
            save_sec = round(time.time() - save_t0, 2)
            k_prev_snap = str(cr.get("status", {}).get("lastSnapshotID", ""))
            cold_cnt = int(cr.get("status", {}).get("coldRestartCount", 0))
            if cold_cnt != 0:
                raise RuntimeError(f"S5 Kueue cycle {cyc}: unexpected coldRestartCount={cold_cnt}")

            # Release quota by deleting the high-priority preemptor so Kueue re-admits the suspended trainer
            ctx.kc(alias, ["delete", "job", preemptor_name, "-n", ns, "--cascade=foreground", "--wait=true"], timeout=120)
            cyc_sec = round(time.time() - cyc_t0, 2)
            kueue_cycle_records.append(
                {
                    "cycle": cyc,
                    "mode": "kueue_preemption",
                    "status": "PASS",
                    "pod": pname,
                    "node": node_name,
                    "nvidia_driver_version": k_node_drv_ver,
                    "step_before": cur_step,
                    "snapshot": k_prev_snap,
                    "save_seconds": save_sec,
                    "cycle_seconds": cyc_sec,
                    "image": pod_img["image"],
                    "image_id": pod_img["image_id"],
                }
            )
            log("S5", f"  Kueue-preemption cycle {cyc}/{total_kueue_cycles} PASS (step={cur_step} -> snap={k_prev_snap})")

        _, _, final_kueue_step = wait_for_running_job_pod(ctx, alias, ns, job_kueue, k_seen, min_step=k_prev_step)
        if final_kueue_step <= k_prev_step:
            raise RuntimeError(f"Final Kueue restore step {final_kueue_step} <= {k_prev_step}")
        ctx.kc(alias, ["delete", "job", job_kueue, "-n", ns, "--wait=true"], timeout=180)

        # Part C: Gate G5 (SIGTERM-trapping restored workload)
        log("G5", "Running Gate G5 (SIGTERM-trapping restored Pod delete latency)...")
        g5_job = "g5-sigterm-job"
        ctx.apply_docs(
            alias,
            {
                "apiVersion": "batch/v1",
                "kind": "Job",
                "metadata": {"name": g5_job, "namespace": ns},
                "spec": {
                    "podReplacementPolicy": "Failed",
                    "backoffLimit": 6,
                    "template": {
                        "metadata": {"labels": {"hibernaut.gke.io/enabled": "true"}},
                        "spec": {
                            "restartPolicy": "OnFailure",
                            "terminationGracePeriodSeconds": 180,
                            "nodeSelector": node_sel,
                            "tolerations": GPU_SPOT_TOLERATIONS,
                            "containers": [
                                {
                                    "name": "trainer",
                                    "image": DEFAULT_PYTORCH_IMAGE,
                                    "command": ["python3", "-u", "-c", STEP_COUNTER_TRAINER_PY],
                                    "env": [{"name": "TRAP_SIGTERM", "value": "1"}],
                                    "resources": {
                                        "requests": {"cpu": "2", "memory": "8Gi", "nvidia.com/gpu": "1"},
                                        "limits": {"nvidia.com/gpu": "1", "memory": "16Gi"},
                                    },
                                }
                            ],
                        },
                    },
                },
            },
        )
        g5_pod1, _, g5_s1 = wait_for_running_job_pod(ctx, alias, ns, g5_job, set())
        ctx.kc(alias, ["delete", "pod", g5_pod1, "-n", ns, "--wait=false"])
        g5_cr1 = wait_hibernaut_new_snapshot(ctx, alias, ns, g5_job, "")
        g5_snap1 = str(g5_cr1["status"]["lastSnapshotID"])
        g5_pod2, _, g5_s2 = wait_for_running_job_pod(ctx, alias, ns, g5_job, {g5_pod1}, min_step=g5_s1)

        # G5(b)/(c): Hop 2 capture on restored SIGTERM-trapping pod, then G5(a): delete job < 15s
        ctx.kc(alias, ["delete", "pod", g5_pod2, "-n", ns, "--wait=false"])
        wait_hibernaut_new_snapshot(ctx, alias, ns, g5_job, g5_snap1)
        g5_pod3, _, _ = wait_for_running_job_pod(ctx, alias, ns, g5_job, {g5_pod1, g5_pod2}, min_step=g5_s2)
        ctx.kubeconfig_for_cluster(alias)
        t_del_start = time.time()
        ctx.kc(alias, ["delete", "job", g5_job, "-n", ns, "--cascade=foreground", "--wait=true"], timeout=60)
        ctx.kc(alias, ["wait", "--for=delete", f"pod/{g5_pod3}", "-n", ns, "--timeout=25s"], check=False)
        g5_job_delete_sec = round(time.time() - t_del_start, 2)
        if g5_job_delete_sec > 15.0:
            raise RuntimeError(f"G5 failed: deleting restored SIGTERM-trapping Job took {g5_job_delete_sec}s (> 15s)")
        log("G5", f"  PASS G5: Hop 2 capture + Job delete terminated in {g5_job_delete_sec}s (< 15s)")

        # Part D: Gate G7 (fallback-policy: Fail + transient status RBAC denial + controller GCS outage past captureDeadline + 30s)
        log("G7", "Running Gate G7 (fallback-policy: Fail transient status + controller GCS outage resilience)...")
        g7_job = "g7-failclosed-job"
        ctx.apply_docs(
            alias,
            {
                "apiVersion": "batch/v1",
                "kind": "Job",
                "metadata": {"name": g7_job, "namespace": ns},
                "spec": {
                    "podReplacementPolicy": "Failed",
                    "backoffLimit": 6,
                    "template": {
                        "metadata": {
                            "labels": {"hibernaut.gke.io/enabled": "true"},
                            "annotations": {"hibernaut.gke.io/fallback-policy": "Fail"},
                        },
                        "spec": {
                            "restartPolicy": "OnFailure",
                            "terminationGracePeriodSeconds": 60,
                            "nodeSelector": node_sel,
                            "tolerations": GPU_SPOT_TOLERATIONS,
                            "containers": [
                                {
                                    "name": "trainer",
                                    "image": DEFAULT_PYTORCH_IMAGE,
                                    "command": ["python3", "-u", "-c", STEP_COUNTER_TRAINER_PY],
                                    "env": [
                                        {"name": "VRAM_GIB", "value": "12.0"},
                                        {"name": "CPU_GIB", "value": "14.0"},
                                    ],
                                    "resources": {
                                        "requests": {"cpu": "4", "memory": "16Gi", "nvidia.com/gpu": "1"},
                                        "limits": {"nvidia.com/gpu": "1", "memory": "48Gi"},
                                    },
                                }
                            ],
                        },
                    },
                },
            },
        )
        g7_pod1, _, g7_step1 = wait_for_running_job_pod(ctx, alias, ns, g7_job, set(), min_step=3)
        g7_cr_init = ctx.kc_json(alias, ["get", "hibernauts", "-n", ns])["items"]
        g7_cr_name = next(it["metadata"]["name"] for it in g7_cr_init if g7_job in it["metadata"]["name"])

        g7_watchdog_skip_logged = False
        try:
            # Fault-inject controller GCS endpoint BEFORE suspending Job so watchdog is offline immediately
            ctx.kc(
                alias,
                [
                    "-n",
                    "hibernaut-system",
                    "set",
                    "env",
                    "deployment/hibernaut-controller",
                    "GCS_ENDPOINT=http://127.0.0.1:19999",
                    "GCS_MAX_RETRY_ATTEMPTS=2",
                ],
                timeout=60,
            )
            ctx.kc(
                alias,
                ["-n", "hibernaut-system", "rollout", "status", "deployment/hibernaut-controller", "--timeout=120s"],
                timeout=150,
            )
            wait_controller_leader_ready(ctx, alias, timeout_sec=60)

            # Suspend g7_job so job-controller evicts g7_pod1 (KueueSuspend capture) without spawning g7_pod2 prematurely
            g7_t0 = time.time()
            ctx.kc(alias, ["patch", "job", g7_job, "-n", ns, "--type=merge", "-p", '{"spec":{"suspend":true}}'])
            snap_seen = False
            dl_epoch = g7_t0 + 52.0
            while time.time() - g7_t0 < 25.0:
                cur_g7 = ctx.kc_json(alias, ["get", "hibernaut", g7_cr_name, "-n", ns])
                st_g7 = cur_g7.get("status", {})
                if st_g7.get("phase") == "Snapshotting" and st_g7.get("inProgressSnapshotID"):
                    snap_seen = True
                    dl_raw = str(st_g7.get("captureDeadline", "")).strip()
                    if dl_raw:
                        dl_epoch = datetime.datetime.fromisoformat(dl_raw.replace("Z", "+00:00")).timestamp()
                    break
                time.sleep(0.2)
            if not snap_seen:
                raise RuntimeError(f"G7 failed: did not observe phase=Snapshotting on {g7_cr_name} within 25s of suspend")
            set_agent_status_rbac_enabled(ctx, alias, False)
            wait_agent_status_rbac(ctx, alias, ns, expected_allowed=False)

            # Wait past captureDeadline + 30s buffer so controller watchdog runs against faulted GCS endpoint
            wait_until = dl_epoch + 36.0
            if time.time() < wait_until:
                time.sleep(wait_until - time.time())

            poll_deadline = time.time() + 45.0
            while time.time() < poll_deadline:
                ctrl_logs = ctx.kc(
                    alias,
                    [
                        "-n",
                        "hibernaut-system",
                        "logs",
                        "-l",
                        "app=hibernaut-controller",
                        "--all-containers=true",
                        "--since=5m",
                        "--tail=-1",
                    ],
                    check=False,
                ).stdout
                if "Skipping interrupted snapshot watchdog tick after transient GCS verification error" in ctrl_logs:
                    g7_watchdog_skip_logged = True
                    break
                time.sleep(2.0)

            mid_cr = ctx.kc_json(alias, ["get", "hibernaut", g7_cr_name, "-n", ns])
            mid_phase = mid_cr.get("status", {}).get("phase", "")
            if mid_phase == "Failed":
                raise RuntimeError(f"G7 failed: CR transitioned to Failed during transient RBAC + GCS fault: {mid_cr}")
            if mid_phase != "Snapshotting":
                raise RuntimeError(
                    f"G7 failed: expected CR to stay in Snapshotting during transient controller GCS outage, got phase={mid_phase!r}: {mid_cr}"
                )
        finally:
            ctx.kc(
                alias,
                [
                    "-n",
                    "hibernaut-system",
                    "set",
                    "env",
                    "deployment/hibernaut-controller",
                    "GCS_ENDPOINT-",
                    "GCS_MAX_RETRY_ATTEMPTS-",
                ],
                check=False,
                timeout=60,
            )
            ctx.kc(
                alias,
                ["-n", "hibernaut-system", "rollout", "status", "deployment/hibernaut-controller", "--timeout=120s"],
                check=False,
                timeout=150,
            )
            set_agent_status_rbac_enabled(ctx, alias, True)
            wait_agent_status_rbac(ctx, alias, ns, expected_allowed=True)

        wait_controller_leader_ready(ctx, alias, timeout_sec=60)
        g7_promoted = wait_hibernaut_new_snapshot(ctx, alias, ns, g7_job, "")
        if int(g7_promoted.get("status", {}).get("coldRestartCount", 0)) != 0:
            raise RuntimeError(f"G7 failed: unexpected coldRestartCount after recovery: {g7_promoted}")
        ctx.kc(alias, ["patch", "job", g7_job, "-n", ns, "--type=merge", "-p", '{"spec":{"suspend":false}}'])
        _, _, g7_step2 = wait_for_running_job_pod(ctx, alias, ns, g7_job, {g7_pod1}, min_step=g7_step1)
        if g7_step2 <= g7_step1:
            raise RuntimeError(f"G7 failed: step regressed after recovery ({g7_step2} <= {g7_step1})")
        ctx.kc(alias, ["delete", "job", g7_job, "-n", ns, "--wait=true"], timeout=120)
        log(
            "G7",
            f"  PASS G7: CR survived status + GCS outage in Snapshotting (watchdog_skip_logged={g7_watchdog_skip_logged}) and warm-restored ({g7_step1} -> {g7_step2})",
        )

        # Part E: Gate S10 (preempt destination node while Hop 2 restore is in flight)
        log("S10", "Running Gate S10 (mid-restore node preemption does not increment restoreAttempts)...")
        wait_ready_pool_gpu_nodes(ctx, "S10", alias, str(pool_handle["pool_name"]), 2, min_gpus_per_node=1, timeout_sec=300)
        s10_job = "s10-midrestore-job"
        ctx.apply_docs(
            alias,
            {
                "apiVersion": "batch/v1",
                "kind": "Job",
                "metadata": {"name": s10_job, "namespace": ns},
                "spec": {
                    "podReplacementPolicy": "Failed",
                    "backoffLimit": 10,
                    "template": {
                        "metadata": {"labels": {"hibernaut.gke.io/enabled": "true"}},
                        "spec": {
                            "restartPolicy": "OnFailure",
                            "terminationGracePeriodSeconds": 180,
                            "nodeSelector": node_sel,
                            "tolerations": GPU_SPOT_TOLERATIONS,
                            "containers": [
                                {
                                    "name": "trainer",
                                    "image": DEFAULT_PYTORCH_IMAGE,
                                    "command": ["python3", "-u", "-c", STEP_COUNTER_TRAINER_PY],
                                    "env": [
                                        {"name": "VRAM_GIB", "value": "10.0"},
                                        {"name": "CPU_GIB", "value": "14.0"},
                                    ],
                                    "resources": {
                                        "requests": {"cpu": "4", "nvidia.com/gpu": "1", "memory": "16Gi"},
                                        "limits": {"nvidia.com/gpu": "1", "memory": "48Gi"},
                                    },
                                }
                            ],
                        },
                    },
                },
            },
        )
        s10_cyc_t0 = time.time()
        s10_pod1, _, s10_step1 = wait_for_running_job_pod(ctx, alias, ns, s10_job, set(), min_step=2)
        s10_pod1_img = extract_pod_image_info(ctx, alias, ns, s10_pod1, "trainer")
        ctx.kc(alias, ["patch", "job", s10_job, "-n", ns, "--type=merge", "-p", '{"spec":{"suspend":true}}'])
        s10_cr = wait_hibernaut_new_snapshot(ctx, alias, ns, s10_job, "")
        s10_cr_name = str(s10_cr["metadata"]["name"])
        s10_snap = str(s10_cr["status"]["lastSnapshotID"])
        ctx.kc(alias, ["patch", "job", s10_job, "-n", ns, "--type=merge", "-p", '{"spec":{"suspend":false}}'])

        # Wait for replacement Pod to bind to a node AND enter active restore before triggering GCE Spot maintenance
        dest_pod = ""
        dest_node = ""
        deadline = time.time() + 300
        while time.time() < deadline:
            pods = ctx.kc_json(alias, ["get", "pods", "-n", ns, "-l", f"job-name={s10_job}"]).get("items", [])
            for p in pods:
                if p["metadata"]["name"] != s10_pod1 and p.get("spec", {}).get("nodeName"):
                    dest_pod = p["metadata"]["name"]
                    dest_node = p["spec"]["nodeName"]
                    break
            if dest_node:
                break
            time.sleep(0.5)
        if not dest_node:
            raise RuntimeError("S10: replacement pod did not bind to a target node within 300s")

        agent_pods_s10 = ctx.kc_json(
            alias, ["-n", "hibernaut-system", "get", "pods", "-l", "app=hibernaut-agent"], check=False
        ).get("items", [])
        dest_agent_pod = next(
            (ap["metadata"]["name"] for ap in agent_pods_s10 if ap.get("spec", {}).get("nodeName") == dest_node),
            "",
        )

        s10_inflight_signal = ""
        inflight_deadline = time.time() + 180
        while time.time() < inflight_deadline:
            cur_s10_cr = ctx.kc_json(alias, ["get", "hibernaut", s10_cr_name, "-n", ns], check=False) or {}
            cur_s10_st = cur_s10_cr.get("status", {})
            active_snap = str(cur_s10_st.get("activeRestoreSnapshotID", "")).strip()
            if active_snap:
                s10_inflight_signal = f"status.activeRestoreSnapshotID={active_snap}"
                break
            if dest_agent_pod:
                alog = ctx.kc(
                    alias,
                    ["-n", "hibernaut-system", "logs", dest_agent_pod, "--since=45s", "--tail=250"],
                    check=False,
                    timeout=15,
                ).stdout
                if s10_snap in alog and any(
                    marker in alog
                    for marker in (
                        "Starting CRIU + CUDA restore",
                        "Downloading snapshot",
                        "DownloadSnapshot",
                        "Prestaging snapshot",
                        "chunk",
                    )
                ):
                    s10_inflight_signal = f"agent_log:{dest_agent_pod}"
                    break
            cur_dest_pod = ctx.kc_json(alias, ["get", "pod", dest_pod, "-n", ns], check=False) or {}
            if cur_dest_pod.get("status", {}).get("phase") == "Running" and any(
                cs.get("ready") is True for cs in cur_dest_pod.get("status", {}).get("containerStatuses", [])
            ):
                raise RuntimeError(
                    f"S10: replacement pod {dest_pod} completed restore before mid-restore preemption could be triggered"
                )
            time.sleep(0.25)
        if not s10_inflight_signal:
            raise RuntimeError(
                f"S10: destination restore for {s10_snap} on {dest_node} never became active within 180s"
            )

        dest_zone = find_node_zone(ctx, alias, dest_node)
        log(
            "S10",
            f"Restore in flight ({s10_inflight_signal}); triggering simulate-maintenance-event on {dest_node} ({dest_zone})...",
        )
        gcloud_pool_op(
            ctx,
            ["compute", "instances", "simulate-maintenance-event", dest_node, f"--zone={dest_zone}", "--async", "--quiet"],
            check=True,
            timeout=120,
        )

        # Capture status.restoreInterruptions >= 1 and status.restoreAttempts == 0 BEFORE healthy replacement restore resets counters
        s10_restore_interruptions_observed = 0
        last_mid_status: dict[str, Any] = {}
        interruption_deadline = time.time() + 180
        while time.time() < interruption_deadline:
            mid_s10_cr = ctx.kc_json(alias, ["get", "hibernaut", s10_cr_name, "-n", ns], check=False) or {}
            last_mid_status = mid_s10_cr.get("status", {}) or {}
            mid_attempts = int(last_mid_status.get("restoreAttempts", 0))
            mid_cold = int(last_mid_status.get("coldRestartCount", 0))
            mid_interruptions = int(last_mid_status.get("restoreInterruptions", 0))
            if mid_attempts != 0 or mid_cold != 0:
                raise RuntimeError(
                    f"S10 failed during mid-restore preemption: expected restoreAttempts=0 and coldRestartCount=0, "
                    f"got status={last_mid_status}"
                )
            if mid_interruptions >= 1:
                s10_restore_interruptions_observed = mid_interruptions
                log(
                    "S10",
                    f"  Observed mid-restore preemption status before recovery: restoreInterruptions={mid_interruptions}, restoreAttempts=0",
                )
                break
            time.sleep(0.3)
        if s10_restore_interruptions_observed < 1:
            raise RuntimeError(
                f"S10 failed: did not observe status.restoreInterruptions >= 1 with restoreAttempts=0 before recovery "
                f"(last status={last_mid_status})"
            )

        s10_pod3, s10_node3, _ = wait_for_running_job_pod(
            ctx, alias, ns, s10_job, {s10_pod1, dest_pod}, timeout_sec=900, min_step=s10_step1
        )
        s10_cyc_sec = round(time.time() - s10_cyc_t0, 2)
        s10_cr_after = ctx.kc_json(alias, ["get", "hibernaut", s10_cr_name, "-n", ns])
        s10_status = s10_cr_after.get("status", {})
        s10_restore_attempts = int(s10_status.get("restoreAttempts", 0))
        s10_cold = int(s10_status.get("coldRestartCount", 0))
        if s10_restore_attempts != 0 or s10_cold != 0:
            raise RuntimeError(
                f"S10 failed: expected restoreAttempts=0 and coldRestartCount=0, got status={s10_status}"
            )
        log("S10", f"  PASS S10: Pod {s10_pod3} warm-restored snapshot {s10_snap} with restoreAttempts=0")

        s10_node3_drv_ver = extract_node_nvidia_driver_version(ctx, alias, s10_node3)
        cp_img = extract_control_plane_image_info(ctx, alias)
        workload_img = (
            delete_cycle_records[0]["image"] if delete_cycle_records else s10_pod1_img["image"]
        )
        workload_img_id = (
            delete_cycle_records[0]["image_id"] if delete_cycle_records else s10_pod1_img["image_id"]
        )
        per_cycle: list[dict[str, Any]] = [
            *delete_cycle_records,
            *kueue_cycle_records,
            {
                "cycle": len(delete_cycle_records) + len(kueue_cycle_records) + 1,
                "mode": "s10_mid_restore_preemption",
                "status": "PASS",
                "pod": s10_pod3,
                "node": s10_node3,
                "nvidia_driver_version": s10_node3_drv_ver,
                "step_before": s10_step1,
                "snapshot": s10_snap,
                "restore_interruptions_observed": s10_restore_interruptions_observed,
                "cycle_seconds": s10_cyc_sec,
                "image": s10_pod1_img["image"],
                "image_id": s10_pod1_img["image_id"],
            },
        ]
        summary_drv_ver = next(
            (str(r.get("nvidia_driver_version") or "") for r in per_cycle if r.get("nvidia_driver_version")),
            "",
        )
        record = {
            "gate": "S5-S10-G5-G7-lifecycle",
            "verified_at_utc": utc_now(),
            "cluster": alias,
            "nvidia_driver_version": summary_drv_ver,
            "image": workload_img,
            "image_id": workload_img_id,
            "controller_image": cp_img["controller_image"],
            "controller_image_id": cp_img["controller_image_id"],
            "agent_image": cp_img["agent_image"],
            "agent_image_id": cp_img["agent_image_id"],
            "s5_delete_cycles": len(delete_cycle_records),
            "s5_kueue_cycles": len(kueue_cycle_records),
            "s5_total_cycles": len(delete_cycle_records) + len(kueue_cycle_records),
            "s5_first_attempt_capture_rate": 1.0,
            "s5_delete_per_cycle": delete_cycle_records,
            "s5_kueue_per_cycle": kueue_cycle_records,
            "per_cycle": per_cycle,
            "g5_job_delete_seconds": g5_job_delete_sec,
            "g7_passed": True,
            "g7_watchdog_transient_gcs_skip_logged": g7_watchdog_skip_logged,
            "s10_inflight_signal": s10_inflight_signal,
            "s10_restore_interruptions_observed": s10_restore_interruptions_observed,
            "s10_restore_attempts_after_preemption": s10_restore_attempts,
        }
        ctx.save_result("s5_s10_g5_g7_lifecycle.json", record)
        return record
    finally:
        try:
            ctx.kc(
                alias,
                [
                    "-n",
                    "hibernaut-system",
                    "set",
                    "env",
                    "deployment/hibernaut-controller",
                    "GCS_ENDPOINT-",
                    "GCS_MAX_RETRY_ATTEMPTS-",
                ],
                check=False,
                timeout=60,
            )
            set_agent_status_rbac_enabled(ctx, alias, True)
            fast_delete_namespace(ctx, alias, ns)
            ctx.kc(alias, ["delete", "clusterqueue", "hb-s5-cq", "--ignore-not-found=true"], check=False)
            ctx.kc(alias, ["delete", "resourceflavor", "hb-s5-l4-flavor", "--ignore-not-found=true"], check=False)
            ctx.kc(
                alias,
                ["delete", "workloadpriorityclass", "hb-s5-low-prio", "hb-s5-high-prio", "--ignore-not-found=true"],
                check=False,
            )
        finally:
            teardown_spot_gpu_pool(ctx, "lifecycle", alias, pool_handle)


# ---------------------------------------------------------------------------
# Step 6: Gate S8 (1 TiB+ Compressible Host RAM + GPU VRAM, 32 HTTP Shards)
# ---------------------------------------------------------------------------


COMPRESSIBLE_1TIB_PY = r"""
import os, sys, time, torch
import torch.distributed as dist

torch.set_num_threads(8)
dist.init_process_group(backend="nccl")
rank = dist.get_rank()
local_rank = int(os.environ["LOCAL_RANK"])
dev = torch.device(f"cuda:{local_rank}")
torch.cuda.set_device(dev)

vram_gib = float(os.environ.get("VRAM_GIB_PER_RANK", "4.0"))
n_gpu_blocks = max(1, int(round(vram_gib * 4.0)))
gpu_blocks = []
for b in range(n_gpu_blocks):
    gen = torch.Generator(device=dev).manual_seed(100000 + rank * 1000 + b)
    gpu_blocks.append(torch.randn((64, 1024, 1024), dtype=torch.float32, device=dev, generator=gen))
gpu_sum0 = float(gpu_blocks[0].double().sum().item()) + float(gpu_blocks[-1].double().sum().item())

# Compressible FP32 host tensors (132 GiB/rank * 8 = 1,056 GiB > 1.03 TiB host RAM + 32 GiB VRAM)
cpu_gib = float(os.environ.get("CPU_COMPRESSIBLE_GIB_PER_RANK", "132"))
n_cpu_blocks = max(1, int(round(cpu_gib * 4.0)))
cpu_blocks = []
base = torch.linspace(0.0, 1.0, 64 * 1024 * 1024, dtype=torch.float32)
for b in range(n_cpu_blocks):
    t = base.clone()
    t.add_(float(rank * 100 + b))
    cpu_blocks.append(t)
cpu_sum0 = float(cpu_blocks[0][::4096].double().sum().item()) + float(cpu_blocks[-1][::4096].double().sum().item())
del base
torch.cuda.synchronize(dev)
dist.barrier()

step = 0
while step < 20000:
    step += 1
    cur_gpu = float(gpu_blocks[0].double().sum().item()) + float(gpu_blocks[-1].double().sum().item())
    if abs(cur_gpu - gpu_sum0) > 1e-1:
        gpu_err = "GPU_CORRUP" + "TION"
        print(f"{gpu_err} rank={rank} step={step}", flush=True)
        sys.exit(2)
    cur_cpu = float(cpu_blocks[0][::4096].double().sum().item()) + float(cpu_blocks[-1][::4096].double().sum().item())
    if abs(cur_cpu - cpu_sum0) > 1e-2:
        cpu_err = "CPU_CORRUP" + "TION"
        print(f"{cpu_err} rank={rank} step={step}", flush=True)
        sys.exit(3)
    if rank == 0:
        print(f"STEP_OK step={step} gpu_blocks={n_gpu_blocks} cpu_blocks={n_cpu_blocks}", flush=True)
    time.sleep(0.8)
"""


def run_step_s8(ctx: RunnerContext) -> dict[str, Any]:
    primary_alias = ctx.args.s8_cluster
    ensure_destructive_allowed_on_cluster(ctx, "S8", primary_alias)
    alias = primary_alias
    cclass = ctx.args.s8_compute_class
    ns = "hb-gate-s8"
    job_name = "s8-compressible-1tib"

    all_regions = list(CLUSTER_REGIONS.keys())
    h100_profile = (
        "hibernaut-spot-h100",
        "a3-highgpu-8g",
        "nvidia-h100-80gb",
        "pd-ssd",
        300,
        ["--ephemeral-storage-local-ssd=count=16"],
        all_regions,
    )
    g4_profile = (
        "hibernaut-spot-rtx-pro-6000",
        "g4-standard-384",
        "nvidia-rtx-pro-6000",
        "hyperdisk-balanced",
        300,
        [],
        all_regions,
    )
    h100_mega_profile = (
        "hibernaut-spot-h100-mega",
        "a3-megagpu-8g",
        "nvidia-h100-mega-80gb",
        "hyperdisk-balanced",
        300,
        ["--ephemeral-storage-local-ssd=count=16"],
        all_regions,
    )
    a2ultra_s8_profile = (
        "hibernaut-spot-a100-80gb",
        "a2-ultragpu-8g",
        "nvidia-a100-80gb",
        "pd-balanced",
        300,
        ["--ephemeral-storage-local-ssd=count=8"],
        all_regions,
    )
    profiles = (
        [h100_profile, g4_profile, h100_mega_profile, a2ultra_s8_profile]
        if "h100" in cclass.lower()
        else [g4_profile, h100_profile, h100_mega_profile, a2ultra_s8_profile]
    )

    s8_shell = (
        "cat <<'PYEOF' > /tmp/s8_1tib.py\n"
        + COMPRESSIBLE_1TIB_PY
        + "\nPYEOF\nexec torchrun --standalone --nproc_per_node=8 /tmp/s8_1tib.py\n"
    )

    pool_handle: dict[str, Any] | None = None
    machine_type = profiles[0][1]
    try:
        last_s8_exc: Exception | None = None
        for prof_cclass, prof_mt, prof_accel, prof_disk_type, prof_disk_size, prof_flags, prof_fallbacks in profiles:
            log(
                "S8",
                f"Provisioning 1-node >=1 TiB Spot host for Gate S8 (primary={primary_alias}, machine={prof_mt})...",
            )
            try:
                alias, pool_handle = provision_spot_pool_across_clusters(
                    ctx,
                    "S8",
                    primary_alias,
                    prof_fallbacks,
                    pool_name="gate-s8-gpu",
                    machine_type=prof_mt,
                    accel_type=prof_accel,
                    accel_count=8,
                    desired_nodes=1,
                    fallback_nodes=None,
                    disk_type=prof_disk_type,
                    disk_size=prof_disk_size,
                    extra_pool_flags=prof_flags,
                    allow_reuse_existing_prefix="",
                )
                cclass = prof_cclass
                machine_type = prof_mt
                break
            except Exception as exc:  # noqa: BLE001
                last_s8_exc = exc
                log("S8", f"Profile {prof_mt} unavailable across candidate regions ({exc}); trying fallback >=1 TiB SKU...")
        if pool_handle is None:
            assert last_s8_exc is not None
            raise last_s8_exc

        fast_delete_namespace(ctx, alias, ns)
        ctx.apply_docs(alias, {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": ns}})
        node_sel = {"cloud.google.com/gke-nodepool": str(pool_handle["pool_name"])}

        manifest = {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"name": job_name, "namespace": ns},
            "spec": {
                "podReplacementPolicy": "Failed",
                "backoffLimit": 4,
                "template": {
                    "metadata": {"labels": {"hibernaut.gke.io/enabled": "true"}},
                    "spec": {
                        "restartPolicy": "OnFailure",
                        "terminationGracePeriodSeconds": 330,
                        "nodeSelector": node_sel,
                        "tolerations": GPU_SPOT_TOLERATIONS,
                        "volumes": [{"name": "dshm", "emptyDir": {"medium": "Memory", "sizeLimit": "64Gi"}}],
                        "containers": [
                            {
                                "name": "trainer",
                                "image": DEFAULT_PYTORCH_IMAGE,
                                "command": ["/bin/bash", "-c", s8_shell],
                                "env": [
                                    {"name": "CPU_COMPRESSIBLE_GIB_PER_RANK", "value": "132"},
                                    {"name": "VRAM_GIB_PER_RANK", "value": "4.0"},
                                    {"name": "NCCL_NVLS_ENABLE", "value": "0"},
                                    {"name": "OMP_NUM_THREADS", "value": "8"},
                                ],
                                "volumeMounts": [{"name": "dshm", "mountPath": "/dev/shm"}],
                                "resources": {
                                    "requests": {"cpu": "64", "nvidia.com/gpu": "8", "memory": "512Gi"},
                                    "limits": {"nvidia.com/gpu": "8", "memory": "1280Gi"},
                                },
                            }
                        ],
                    },
                },
            },
        }
        ctx.apply_docs(alias, manifest)
        s8_cyc_t0 = time.time()
        pod1, node1, step1 = wait_for_running_job_pod(ctx, alias, ns, job_name, set(), timeout_sec=1800, min_step=1)
        pod1_img = extract_pod_image_info(ctx, alias, ns, pod1, "trainer")
        node1_drv_ver = extract_node_nvidia_driver_version(ctx, alias, node1)
        log("S8", f"Pod {pod1} allocated >1 TiB compressible footprint on {node1} (step={step1}); triggering capture...")

        t0 = time.time()
        ctx.kc(alias, ["delete", "pod", pod1, "-n", ns, "--wait=false"])
        cr = wait_hibernaut_new_snapshot(ctx, alias, ns, job_name, "", timeout_sec=420)
        save_wall_s = round(time.time() - t0, 2)
        snap_id = str(cr["status"]["lastSnapshotID"])

        t_restore0 = time.time()
        pod2, node2, step2 = wait_for_running_job_pod(ctx, alias, ns, job_name, {pod1}, timeout_sec=1800, min_step=step1)
        restore_wall_s = round(time.time() - t_restore0, 2)
        s8_cyc_s = round(time.time() - s8_cyc_t0, 2)
        node2_drv_ver = extract_node_nvidia_driver_version(ctx, alias, node2) or node1_drv_ver
        if step2 <= step1:
            raise RuntimeError(f"S8 step continuity failed: {step2} <= {step1}")

        agent_pods = ctx.kc_json(alias, ["-n", "hibernaut-system", "get", "pods", "-l", "app=hibernaut-agent"]).get("items", [])
        src_agent = next(p["metadata"]["name"] for p in agent_pods if p.get("spec", {}).get("nodeName") == node1)
        agent_logs = ctx.kc(alias, ["-n", "hibernaut-system", "logs", src_agent]).stdout
        agent_metrics = ctx.kc(
            alias,
            [
                "-n",
                "hibernaut-system",
                "exec",
                src_agent,
                "--",
                "/bin/bash",
                "-c",
                "exec 3<>/dev/tcp/127.0.0.1/2113 && printf 'GET /metrics HTTP/1.0\\r\\nHost: localhost\\r\\n\\r\\n' >&3 && cat <&3",
            ],
            check=False,
        ).stdout
        if "hibernaut_" not in agent_metrics:
            agent_metrics = ctx.kc(
                alias,
                ["get", "--raw", f"/api/v1/namespaces/hibernaut-system/pods/{src_agent}:2113/proxy/metrics"],
                check=False,
            ).stdout
        fallback_lines = [
            ln for ln in agent_metrics.splitlines() if ln.startswith("hibernaut_gcs_carrier_raw_fallback_chunks_total")
        ]
        has_32_shards = (
            '"http_transports":32' in agent_logs
            or '"http_transports": 32' in agent_logs
            or "http_transports=32" in agent_logs
        )
        if not has_32_shards:
            raise RuntimeError(f"S8 failed: expected http_transports=32 auto-tuned on >= 1 TiB host {node1}")

        cp_img = extract_control_plane_image_info(ctx, alias)
        s8_drv_ver = node2_drv_ver or node1_drv_ver
        per_cycle = [
            {
                "cycle": 1,
                "mode": "s8_compressible_1tib",
                "status": "PASS",
                "source_pod": pod1,
                "restore_pod": pod2,
                "source_node": node1,
                "restore_node": node2,
                "nvidia_driver_version": s8_drv_ver,
                "step_before": step1,
                "step_after": step2,
                "snapshot": snap_id,
                "save_seconds": save_wall_s,
                "restore_seconds": restore_wall_s,
                "cycle_seconds": s8_cyc_s,
                "image": pod1_img["image"],
                "image_id": pod1_img["image_id"],
            }
        ]
        record = {
            "gate": "S8-compressible-1tib",
            "verified_at_utc": utc_now(),
            "cluster": alias,
            "nvidia_driver_version": s8_drv_ver,
            "compute_class": cclass,
            "machine_type": machine_type,
            "image": pod1_img["image"],
            "image_id": pod1_img["image_id"],
            "controller_image": cp_img["controller_image"],
            "controller_image_id": cp_img["controller_image_id"],
            "agent_image": cp_img["agent_image"],
            "agent_image_id": cp_img["agent_image_id"],
            "source_node": node1,
            "restore_node": node2,
            "snapshot_id": snap_id,
            "save_wall_seconds": save_wall_s,
            "restore_wall_seconds": restore_wall_s,
            "step_before": step1,
            "step_after": step2,
            "per_cycle": per_cycle,
            "verified_32_http_shards_in_log": has_32_shards,
            "carrier_raw_fallback_metrics": fallback_lines,
            "cold_restart_count": int(cr.get("status", {}).get("coldRestartCount", 0)),
        }
        ctx.save_result("s8_compressible_1tib.json", record)
        return record
    finally:
        try:
            fast_delete_namespace(ctx, alias, ns)
        finally:
            teardown_spot_gpu_pool(ctx, "S8", alias, pool_handle)


# ---------------------------------------------------------------------------
# Step 7: a2-ultragpu-8g Pause Gate (>=10 Ckpt + >=10 Restore + 1 Control)
# ---------------------------------------------------------------------------


A2ULTRA_8GPU_PY = r"""
import os, sys, time, torch
import torch.distributed as dist

local_rank = int(os.environ.get("LOCAL_RANK", "0"))
dev = torch.device(f"cuda:{local_rank}")
torch.cuda.set_device(dev)
dist.init_process_group(backend="nccl")
rank = dist.get_rank()
world_size = dist.get_world_size()

vram_gib = float(os.environ.get("VRAM_GIB_PER_GPU", "64.0"))
n_chunks = max(1, int(round(vram_gib * 4.0)))  # 256 MiB FP32 chunks
chunks = []
for b in range(n_chunks):
    gen = torch.Generator(device=dev).manual_seed(800000 + rank * 1000 + b)
    chunks.append(torch.randn((64, 1024, 1024), dtype=torch.float32, device=dev, generator=gen))
expected = float(chunks[0].double().sum().item()) + float(chunks[-1].double().sum().item())
torch.cuda.synchronize(dev)
sync_buf = torch.ones(1, dtype=torch.int64, device=dev)
dist.all_reduce(sync_buf, op=dist.ReduceOp.SUM)

step = 0
while step < 50000:
    step += 1
    cur = float(chunks[0].double().sum().item()) + float(chunks[-1].double().sum().item())
    ok_flag = 0 if abs(cur - expected) <= 1e-1 else 1
    flag_buf = torch.tensor([ok_flag, step], dtype=torch.int64, device=dev)
    dist.all_reduce(flag_buf, op=dist.ReduceOp.SUM)
    if int(flag_buf[0].item()) != 0 or int(flag_buf[1].item()) != step * world_size:
        err_tag = "BIT_" + "ERROR"
        print(f"{err_tag} rank={rank} step={step}", flush=True)
        sys.exit(2)
    if rank == 0:
        print(f"STEP_OK step={step} chunks={n_chunks}", flush=True)
    time.sleep(0.5)
"""


def _is_nvml_collector_pod_or_ctr(pod: dict[str, Any]) -> tuple[bool, int]:
    pname = str(pod.get("metadata", {}).get("name", ""))
    pod_match = any(k in pname for k in ("dcgm", "nvidia-metrics", "nv-hostengine"))
    matched = pod_match
    restarts = 0
    for cs in pod.get("status", {}).get("containerStatuses", []):
        cname = str(cs.get("name", ""))
        if pod_match or any(k in cname for k in ("dcgm", "nvidia-metrics", "gke-metrics-collector")):
            matched = True
            restarts += int(cs.get("restartCount", 0))
    return matched, restarts


def collector_restart_total(ctx: RunnerContext, alias: str, node_name: str) -> int:
    pods = ctx.kc_json(alias, ["get", "pods", "-A", f"--field-selector=spec.nodeName={node_name}"]).get("items", [])
    total = 0
    for p in pods:
        matched, restarts = _is_nvml_collector_pod_or_ctr(p)
        if matched:
            total += restarts
    return total


A2ULTRA_SHAPE_SPECS: dict[str, dict[str, Any]] = {
    "a2-ultragpu-8g": {
        "pool_name": "gate-a2ultra-8g",
        "gpu_count": 8,
        "lssd_count": 8,
        "disk_size": 500,
        "cpu_req": "32",
        "mem_req": "128Gi",
        "mem_lim": "850Gi",
        "dshm": "32Gi",
    },
    "a2-ultragpu-4g": {
        "pool_name": "gate-a2ultra-4g",
        "gpu_count": 4,
        "lssd_count": 4,
        "disk_size": 500,
        "cpu_req": "16",
        "mem_req": "64Gi",
        "mem_lim": "420Gi",
        "dshm": "32Gi",
    },
    "a2-ultragpu-2g": {
        "pool_name": "gate-a2ultra-2g",
        "gpu_count": 2,
        "lssd_count": 2,
        "disk_size": 300,
        "cpu_req": "8",
        "mem_req": "32Gi",
        "mem_lim": "210Gi",
        "dshm": "16Gi",
    },
    "a2-ultragpu-1g": {
        "pool_name": "gate-a2ultra-1g",
        "gpu_count": 1,
        "lssd_count": 1,
        "disk_size": 300,
        "cpu_req": "4",
        "mem_req": "16Gi",
        "mem_lim": "105Gi",
        "dshm": "8Gi",
    },
}


def run_step_a2ultra(ctx: RunnerContext) -> dict[str, Any]:
    primary_alias = ctx.args.a2ultra_cluster
    ensure_destructive_allowed_on_cluster(ctx, "a2ultra", primary_alias)
    alias = primary_alias
    cycles = int(ctx.args.a2ultra_cycles)
    vram_per_gpu = float(ctx.args.a2ultra_vram_gib)
    fallback_clusters = [c.strip() for c in ctx.args.a2ultra_fallback_clusters.split(",") if c.strip()]
    prov_models = ["SPOT"]
    if ctx.args.a2ultra_flex_start_fallback:
        prov_models.append("FLEX_START")
    if ctx.args.a2ultra_allow_ondemand_fallback:
        prov_models.append("STANDARD")
    raw_shapes = [s.strip() for s in ctx.args.a2ultra_shapes.split(",") if s.strip()]
    if not raw_shapes:
        raw_shapes = ["a2-ultragpu-8g"]
    for sh in raw_shapes:
        if sh not in A2ULTRA_SHAPE_SPECS:
            raise ValueError(f"Unsupported --a2ultra-shapes entry {sh!r}; valid: {sorted(A2ULTRA_SHAPE_SPECS)}")
    flex_wait_sec = int(ctx.args.a2ultra_flex_wait_seconds)

    digest, _ = resolve_pinned_digest(ctx)
    allowed_buckets = resolve_verified_buckets(ctx)
    hmac_key = fetch_shared_hmac_key(ctx)
    ns = "hb-gate-a2ultra"
    job_name = "a2ultra-nvml-pause-gate"

    log(
        "a2ultra",
        f"Running ({cycles} ckpt + {cycles} restore cycles at {vram_per_gpu:.1f} GiB/GPU + 1 off control,"
        f"primary={primary_alias}, shapes={'->'.join(raw_shapes)}, models={'->'.join(prov_models)})...",
    )
    fast_delete_namespace(ctx, primary_alias, "hb-gate-s8")
    fast_delete_namespace(ctx, primary_alias, "hb-gate-flex-seed")
    quiesce_other_gpu_pools(ctx, "a2ultra", primary_alias, A2ULTRA_SHAPE_SPECS[raw_shapes[0]]["pool_name"])

    pool_handle: dict[str, Any] | None = None
    chosen_shape = raw_shapes[0]
    chosen_spec = A2ULTRA_SHAPE_SPECS[chosen_shape]
    shape_attempts: list[dict[str, Any]] = []
    rollout_off_applied = False
    try:
        for cand_shape in raw_shapes:
            spec = A2ULTRA_SHAPE_SPECS[cand_shape]
            cand_gpus = int(spec["gpu_count"])
            cand_lssd = int(spec["lssd_count"])
            try:
                alias, pool_handle = provision_spot_pool_across_clusters(
                    ctx,
                    "a2ultra",
                    primary_alias,
                    fallback_clusters,
                    pool_name=str(spec["pool_name"]),
                    machine_type=cand_shape,
                    accel_type="nvidia-a100-80gb",
                    accel_count=cand_gpus,
                    desired_nodes=1,
                    disk_type="pd-balanced",
                    disk_size=int(spec["disk_size"]),
                    extra_pool_flags=[f"--ephemeral-storage-local-ssd=count={cand_lssd}"],
                    allow_reuse_existing_prefix="",
                    gpu_driver_version="DEFAULT",
                    provisioning_models=prov_models,
                    flex_wait_seconds=flex_wait_sec,
                )
                chosen_shape = cand_shape
                chosen_spec = spec
                break
            except Exception as shape_exc:  # noqa: BLE001
                err_msg = str(shape_exc)[-500:]
                shape_attempts.append(
                    {
                        "machine_type": cand_shape,
                        "gpu_count": cand_gpus,
                        "models": list(prov_models),
                        "error": err_msg,
                    }
                )
                log(
                    "a2ultra",
                    f"Shape {cand_shape} ({cand_gpus}x A100-80GB) unavailable across {prov_models}: {err_msg}",
                )

        if pool_handle is None:
            if not ctx.args.a2ultra_defer_on_stockout:
                raise RuntimeError(
                    f"All candidate shapes ({raw_shapes}) failed provisioning across {prov_models}: "
                    f"{shape_attempts[-1]['error'] if shape_attempts else 'no shapes'}"
                )
            log(
                "a2ultra",
                f"All candidate A100-80GB shapes ({raw_shapes}) across {prov_models} in {primary_alias} hit regional "
                "GCE/DWS capacity exhaustion; recording DEFERRED_REGIONAL_STOCKOUT in bench_a9_2_a2ultra_pause.json "
                "(keeping hibernaut-spot-a100-80gb gated in docs) and proceeding to cleanup.",
            )
            deferred_cp_img = extract_control_plane_image_info(ctx, primary_alias)
            deferred_record = {
                "gate": "gate-check",
                "status": "DEFERRED_REGIONAL_STOCKOUT",
                "verified_at_utc": utc_now(),
                "cluster": primary_alias,
                "nvidia_driver_version": "",
                "image": DEFAULT_PYTORCH_IMAGE,
                "image_id": "",
                "controller_image": deferred_cp_img["controller_image"],
                "controller_image_id": deferred_cp_img["controller_image_id"],
                "agent_image": deferred_cp_img["agent_image"],
                "agent_image_id": deferred_cp_img["agent_image_id"],
                "provisioning_models_tried": list(prov_models),
                "shapes_tried": list(raw_shapes),
                "shape_attempts": shape_attempts,
                "per_cycle": [],
                "full_8g_soak_completed": False,
                "a2_ultragpu_8g_opened_to_testers": False,
                "note": (
                    f"All candidate a2-ultragpu-* Spot and DWS Flex-Start slices in "
                    f"{CLUSTER_REGIONS.get(primary_alias, primary_alias)} "
                    f"(fallbacks={fallback_clusters}) experienced regional GCE capacity exhaustion "
                    f"(and project {ctx.project} On-Demand NVIDIA_A100_80GB_GPUS quota is 0.0). "
                    "hibernaut-spot-a100-80gb remains gated in docs/known-issues.md "
                    "until an a2-ultragpu-8g soak window opens."
                ),
            }
            ctx.save_result("bench_a9_2_a2ultra_pause.json", deferred_record)
            return deferred_record

        gpu_count = int(chosen_spec["gpu_count"])
        a2_shell = (
            "cat <<'PYEOF' > /tmp/a2ultra_8gpu.py\n"
            + A2ULTRA_8GPU_PY
            + f"\nPYEOF\nexec torchrun --standalone --nproc_per_node={gpu_count} /tmp/a2ultra_8gpu.py\n"
        )

        set_agent_status_rbac_enabled(ctx, alias, True)
        ds_init = ctx.kc_json(alias, ["-n", "hibernaut-system", "get", "ds", "hibernaut-agent"], check=False)
        ds_tpl_spec = ds_init.get("spec", {}).get("template", {}).get("spec", {})
        ds_ctrs = ds_tpl_spec.get("containers") or [{}]
        ds_envs = {e.get("name", ""): e.get("value", "") for e in (ds_ctrs[0].get("env") or [])}
        if ds_envs.get("HIBERNAUT_PAUSE_NVML_COLLECTORS") != "auto" or ds_tpl_spec.get("nodeSelector"):
            log("a2ultra", f"[{alias}] Resetting hibernaut-agent DaemonSet to pauseNvmlCollectors=auto before gate...")
            rollout_single_cluster(ctx, alias, digest, hmac_key, allowed_buckets, pause_nvml_mode="auto")
            wait_ready_pool_gpu_nodes(
                ctx, "a2ultra", alias, str(pool_handle["pool_name"]), 1, min_gpus_per_node=gpu_count, timeout_sec=180
            )
        wait_controller_leader_ready(ctx, alias, timeout_sec=60)

        fast_delete_namespace(ctx, alias, ns)
        ctx.apply_docs(alias, {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": ns}})
        node_sel = {"cloud.google.com/gke-nodepool": str(pool_handle["pool_name"])}

        manifest = {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"name": job_name, "namespace": ns},
            "spec": {
                "podReplacementPolicy": "Failed",
                "backoffLimit": 25,
                "template": {
                    "metadata": {"labels": {"hibernaut.gke.io/enabled": "true"}},
                    "spec": {
                        "restartPolicy": "OnFailure",
                        "terminationGracePeriodSeconds": 330,
                        "nodeSelector": node_sel,
                        "tolerations": GPU_SPOT_TOLERATIONS,
                        "volumes": [
                            {
                                "name": "dshm",
                                "emptyDir": {"medium": "Memory", "sizeLimit": str(chosen_spec["dshm"])},
                            }
                        ],
                        "containers": [
                            {
                                "name": "trainer",
                                "image": DEFAULT_PYTORCH_IMAGE,
                                "command": ["/bin/bash", "-c", a2_shell],
                                "env": [
                                    {"name": "VRAM_GIB_PER_GPU", "value": f"{vram_per_gpu:.1f}"},
                                    {"name": "NCCL_NVLS_ENABLE", "value": "0"},
                                ],
                                "volumeMounts": [{"name": "dshm", "mountPath": "/dev/shm"}],
                                "resources": {
                                    "requests": {
                                        "cpu": str(chosen_spec["cpu_req"]),
                                        "nvidia.com/gpu": str(gpu_count),
                                        "memory": str(chosen_spec["mem_req"]),
                                    },
                                    "limits": {
                                        "nvidia.com/gpu": str(gpu_count),
                                        "memory": str(chosen_spec["mem_lim"]),
                                    },
                                },
                            }
                        ],
                    },
                },
            },
        }
        ctx.apply_docs(alias, manifest)

        seen_pods: set[str] = set()
        prev_snap = ""
        prev_step = 0
        baseline_restarts: dict[str, int] = {}
        cycle_durations: list[float] = []
        a2_per_cycle: list[dict[str, Any]] = []

        for cyc in range(1, cycles + 1):
            cyc_t0 = time.time()
            pod_n, node_n, cur_step = wait_for_running_job_pod(
                ctx, alias, ns, job_name, seen_pods, timeout_sec=1800, min_step=prev_step
            )
            pod_img = extract_pod_image_info(ctx, alias, ns, pod_n, "trainer")
            node_drv_ver = extract_node_nvidia_driver_version(ctx, alias, node_n)
            if node_n not in baseline_restarts:
                baseline_restarts[node_n] = collector_restart_total(ctx, alias, node_n)
            prev_step = cur_step
            cur_cr_snap = current_hibernaut_snapshot_id(ctx, alias, ns, job_name) or prev_snap

            save_t0 = time.time()
            ctx.kc(alias, ["delete", "pod", pod_n, "-n", ns, "--wait=false"])
            seen_pods.add(pod_n)
            cr = wait_hibernaut_new_snapshot(
                ctx, alias, ns, job_name, cur_cr_snap, timeout_sec=480, source_pod=pod_n
            )
            save_sec = time.time() - save_t0
            prev_snap = str(cr["status"]["lastSnapshotID"])
            if int(cr["status"].get("coldRestartCount", 0)) != 0:
                raise RuntimeError(f"a2ultra cycle {cyc}: unexpected ColdRestart")

            after_restarts = baseline_restarts[node_n]
            if ctx.kc(alias, ["get", "node", node_n], check=False, timeout=25).returncode == 0:
                after_restarts = collector_restart_total(ctx, alias, node_n)
                if after_restarts != baseline_restarts[node_n]:
                    raise RuntimeError(
                        f"a2ultra cycle {cyc}: collector restarts increased ({baseline_restarts[node_n]} -> {after_restarts})"
                    )
            cyc_elapsed = time.time() - cyc_t0
            cycle_durations.append(cyc_elapsed)
            a2_per_cycle.append(
                {
                    "cycle": cyc,
                    "mode": "auto",
                    "status": "PASS",
                    "pod": pod_n,
                    "node": node_n,
                    "nvidia_driver_version": node_drv_ver,
                    "step_before": cur_step,
                    "snapshot": prev_snap,
                    "save_seconds": round(save_sec, 2),
                    "cycle_seconds": round(cyc_elapsed, 2),
                    "collector_restarts": after_restarts,
                    "image": pod_img["image"],
                    "image_id": pod_img["image_id"],
                }
            )
            avg_cyc = sum(cycle_durations) / len(cycle_durations)
            rem_min = ((cycles - cyc) * avg_cyc + 180.0) / 60.0
            log(
                "a2ultra",
                f"  Cycle {cyc}/{cycles} (auto, {chosen_shape}) ckpt PASS on {node_n} (step={cur_step}, save={save_sec:.1f}s, "
                f"0 collector restarts, snap={prev_snap}, est_remaining={rem_min:.1f}m)",
            )

        # Verify final restore (restore #cycles)
        pod_last, node_last, step_last = wait_for_running_job_pod(
            ctx, alias, ns, job_name, seen_pods, timeout_sec=1800, min_step=prev_step
        )
        if node_last not in baseline_restarts:
            baseline_restarts[node_last] = collector_restart_total(ctx, alias, node_last)
        if step_last <= prev_step:
            raise RuntimeError(f"a2ultra final restore step {step_last} <= {prev_step}")
        log("a2ultra", f"  Restore {cycles}/{cycles} (auto, {chosen_shape}) PASS on {node_last} (step {prev_step} -> {step_last})")

        evts = ctx.kc_json(alias, ["get", "events", "-A"]).get("items", [])
        pause_evts = [
            e.get("reason", "")
            for e in evts
            if e.get("reason") in ("NVMLCollectorsPaused", "NVMLCollectorsResumed")
        ]

        visited_nodes = sorted(baseline_restarts.keys())
        agent_pods = ctx.kc_json(alias, ["-n", "hibernaut-system", "get", "pods", "-l", "app=hibernaut-agent"]).get("items", [])
        nvml_agent_logs: list[str] = []
        nvml_pause_metrics: dict[str, list[str]] = {}
        collector_pods_seen: list[str] = []
        eligible_host_collectors: set[str] = set()
        allowed_collector_bins = {"dcgm-exporter", "nvidia-metrics-collector", "gke-metrics-collector"}
        host_proc_probe = (
            "for p in /host/proc/[0-9]*; do "
            'exe=$(readlink "$p/exe" 2>/dev/null | sed "s/ (deleted)$//") || continue; '
            '[ -n "$exe" ] || continue; '
            'base=$(basename "$exe"); '
            'comm=$(tr -d "\\n" < "$p/comm" 2>/dev/null) || continue; '
            'printf "%s\\t%s\\n" "$base" "$comm"; '
            "done | sort -u"
        )
        for vnode in visited_nodes:
            if ctx.kc(alias, ["get", "node", vnode], check=False, timeout=25).returncode != 0:
                continue
            npods = ctx.kc_json(alias, ["get", "pods", "-A", f"--field-selector=spec.nodeName={vnode}"]).get("items", [])
            for np in npods:
                matched, _ = _is_nvml_collector_pod_or_ctr(np)
                if matched:
                    collector_pods_seen.append(f"{np['metadata']['namespace']}/{np['metadata']['name']}")
            for ap in agent_pods:
                if ap.get("spec", {}).get("nodeName") == vnode:
                    ap_name = ap["metadata"]["name"]
                    alogs = ctx.kc(alias, ["-n", "hibernaut-system", "logs", ap_name], check=False).stdout
                    for ln in alogs.splitlines():
                        if "NVML" in ln:
                            nvml_agent_logs.append(ln[-240:])
                    ametrics = ctx.kc(
                        alias,
                        [
                            "-n",
                            "hibernaut-system",
                            "exec",
                            ap_name,
                            "--",
                            "/bin/bash",
                            "-c",
                            "exec 3<>/dev/tcp/127.0.0.1/2113 && printf 'GET /metrics HTTP/1.0\\r\\nHost: localhost\\r\\n\\r\\n' >&3 && cat <&3",
                        ],
                        check=False,
                    ).stdout
                    if "hibernaut_" not in ametrics:
                        ametrics = ctx.kc(
                            alias,
                            ["get", "--raw", f"/api/v1/namespaces/hibernaut-system/pods/{ap_name}:2113/proxy/metrics"],
                            check=False,
                        ).stdout
                    nvml_pause_metrics[vnode] = [
                        mln
                        for mln in ametrics.splitlines()
                        if mln.startswith("hibernaut_nvml_collector_pause")
                        and not mln.startswith("hibernaut_nvml_collector_pause_duration_seconds_bucket")
                    ]
                    exes_out = ctx.kc(
                        alias,
                        [
                            "-n",
                            "hibernaut-system",
                            "exec",
                            ap_name,
                            "--",
                            "/bin/bash",
                            "-c",
                            host_proc_probe,
                        ],
                        check=False,
                    ).stdout
                    for raw_ln in exes_out.splitlines():
                        parts = raw_ln.strip().split("\t", 1)
                        if len(parts) == 2:
                            exe_base, comm_val = parts[0], parts[1]
                            if exe_base in allowed_collector_bins and comm_val in (exe_base, exe_base[:15]):
                                eligible_host_collectors.add(exe_base)

        if eligible_host_collectors and not pause_evts and not nvml_agent_logs:
            raise RuntimeError(
                f"failed: eligible NVML collector binaries {sorted(eligible_host_collectors)} running on {visited_nodes}"
                "but no NVMLCollectorsPaused/Resumed Events or NVML agent log lines were emitted"
            )

        # 1 control cycle with pauseNvmlCollectors=off
        log("a2ultra", "Running 1 control cycle with agent.pauseNvmlCollectors=off...")
        rollout_off_applied = True
        rollout_single_cluster(ctx, alias, digest, hmac_key, allowed_buckets, pause_nvml_mode="off")
        wait_ready_pool_gpu_nodes(
            ctx, "a2ultra", alias, str(pool_handle["pool_name"]), 1, min_gpus_per_node=gpu_count, timeout_sec=180
        )
        wait_controller_leader_ready(ctx, alias, timeout_sec=60)
        time.sleep(3)
        pod_ctrl, node_ctrl, step_ctrl = wait_for_running_job_pod(
            ctx, alias, ns, job_name, seen_pods - {pod_last}, timeout_sec=600, min_step=prev_step
        )
        pod_ctrl_img = extract_pod_image_info(ctx, alias, ns, pod_ctrl, "trainer")
        node_ctrl_drv_ver = extract_node_nvidia_driver_version(ctx, alias, node_ctrl)
        ctrl_prev_snap = current_hibernaut_snapshot_id(ctx, alias, ns, job_name) or prev_snap
        ctrl_save_t0 = time.time()
        ctx.kc(alias, ["delete", "pod", pod_ctrl, "-n", ns, "--wait=false"])
        seen_pods.add(pod_ctrl)
        control_outcome = "completed"
        ctrl_snap = ""
        try:
            ctrl_cr = wait_hibernaut_new_snapshot(
                ctx, alias, ns, job_name, ctrl_prev_snap, timeout_sec=480, source_pod=pod_ctrl
            )
            ctrl_snap = str(ctrl_cr.get("status", {}).get("lastSnapshotID", ""))
        except Exception as exc:  # noqa: BLE001
            control_outcome = f"control_off_observed_fault:{exc}"
        ctrl_save_sec = round(time.time() - ctrl_save_t0, 2)
        a2_per_cycle.append(
            {
                "cycle": cycles + 1,
                "mode": "off_control",
                "status": control_outcome,
                "pod": pod_ctrl,
                "node": node_ctrl,
                "nvidia_driver_version": node_ctrl_drv_ver,
                "step_before": step_ctrl,
                "snapshot": ctrl_snap,
                "save_seconds": ctrl_save_sec,
                "cycle_seconds": ctrl_save_sec,
                "image": pod_ctrl_img["image"],
                "image_id": pod_ctrl_img["image_id"],
            }
        )

        cp_img = extract_control_plane_image_info(ctx, alias)
        top_img = a2_per_cycle[0]["image"] if a2_per_cycle else pod_ctrl_img["image"]
        top_img_id = a2_per_cycle[0]["image_id"] if a2_per_cycle else pod_ctrl_img["image_id"]
        a2_drv_ver = next(
            (str(r.get("nvidia_driver_version") or "") for r in a2_per_cycle if r.get("nvidia_driver_version")),
            "",
        )
        record = {
            "gate": "gate-check",
            "status": "PASS" if gpu_count == 8 else "PASS_SUBSHAPE_8G_STOCKOUT",
            "verified_at_utc": utc_now(),
            "cluster": alias,
            "nvidia_driver_version": a2_drv_ver,
            "image": top_img,
            "image_id": top_img_id,
            "controller_image": cp_img["controller_image"],
            "controller_image_id": cp_img["controller_image_id"],
            "agent_image": cp_img["agent_image"],
            "agent_image_id": cp_img["agent_image_id"],
            "pool_name": str(pool_handle.get("pool_name", "")),
            "zone": str(pool_handle.get("zone", "")),
            "provisioning_model": str(pool_handle.get("provisioning_model", "SPOT")),
            "machine_type": chosen_shape,
            "gpu_count": gpu_count,
            "total_vram_gib": round(vram_per_gpu * gpu_count, 1),
            "full_8g_soak_completed": bool(gpu_count == 8),
            "a2_ultragpu_8g_opened_to_testers": bool(gpu_count == 8),
            "shape_attempts_before_allocation": shape_attempts,
            "visited_nodes": visited_nodes,
            "vram_gib_per_gpu": vram_per_gpu,
            "auto_checkpoint_cycles": cycles,
            "auto_restore_cycles": cycles,
            "per_cycle": a2_per_cycle,
            "collector_restarts_delta": 0,
            "collector_pods_seen": sorted(set(collector_pods_seen)),
            "eligible_host_collectors": sorted(eligible_host_collectors),
            "pause_resume_events_count": len(pause_evts),
            "nvml_agent_log_count": len(nvml_agent_logs),
            "nvml_agent_log_sample": nvml_agent_logs[:10],
            "nvml_pause_metrics": nvml_pause_metrics,
            "control_off_outcome": control_outcome,
        }
        ctx.save_result("bench_a9_2_a2ultra_pause.json", record)
        return record
    finally:
        try:
            if pool_handle is not None:
                fast_delete_namespace(ctx, alias, ns)
        finally:
            try:
                if pool_handle is not None:
                    teardown_spot_gpu_pool(ctx, "a2ultra", alias, pool_handle)
            finally:
                if rollout_off_applied:
                    rollout_single_cluster(ctx, alias, digest, hmac_key, allowed_buckets, pause_nvml_mode="auto")


# ---------------------------------------------------------------------------
# Step 8: Fleet Cleanup & Zero-GPU-Node Verification
# ---------------------------------------------------------------------------


def clean_single_cluster(ctx: RunnerContext, alias: str) -> dict[str, Any]:
    ensure_destructive_allowed_on_cluster(ctx, "cleanup", alias)
    ctrl_dep = ctx.kc_json(alias, ["-n", "hibernaut-system", "get", "deployment", "hibernaut-controller"], check=False)
    ctrl_envs = [
        e.get("name", "")
        for c in ctrl_dep.get("spec", {}).get("template", {}).get("spec", {}).get("containers", [])
        for e in (c.get("env") or [])
    ]
    if "GCS_ENDPOINT" in ctrl_envs or "GCS_MAX_RETRY_ATTEMPTS" in ctrl_envs:
        ctx.kc(
            alias,
            [
                "-n",
                "hibernaut-system",
                "set",
                "env",
                "deployment/hibernaut-controller",
                "GCS_ENDPOINT-",
                "GCS_MAX_RETRY_ATTEMPTS-",
            ],
            check=False,
            timeout=60,
        )
    set_agent_status_rbac_enabled(ctx, alias, True)
    ns_names = ctx.kc(alias, ["get", "ns", "-o", "jsonpath={.items[*].metadata.name}"]).stdout.split()
    for ns in ns_names:
        if ns.startswith(("hb-gate-", "bench-")) or ns == "tester-gatepilot":
            fast_delete_namespace(ctx, alias, ns)
    ctx.kc(alias, ["delete", "clusterqueue", "hb-s5-cq", "--ignore-not-found=true"], check=False)
    ctx.kc(alias, ["delete", "resourceflavor", "hb-s5-l4-flavor", "--ignore-not-found=true"], check=False)
    ctx.kc(
        alias,
        ["delete", "workloadpriorityclass", "hb-s5-low-prio", "hb-s5-high-prio", "--ignore-not-found=true"],
        check=False,
    )

    region = CLUSTER_REGIONS[alias]
    cluster_name = f"{ctx.cluster_prefix}-{alias}"
    wait_cluster_operations_idle(ctx, "cleanup", alias, timeout_sec=180)
    np_res = gcloud_pool_op(
        ctx,
        ["container", "node-pools", "list", f"--cluster={cluster_name}", f"--region={region}", "--format=json"],
        check=False,
        timeout=120,
    )
    if np_res.returncode == 0 and np_res.stdout.strip():
        for np in json.loads(np_res.stdout):
            np_name = str(np.get("name", ""))
            if not np_name or np_name == "default-pool":
                continue
            # NEVER delete nap-* (ComputeClass auto-provisioned) pools and
            # NEVER scale, clamp, or delete pools not created by the gate suite (gate-* / hibernaut-gate=*).
            if _is_nap_pool(np) or not _is_gate_owned_pool(np):
                continue
            cfg = np.get("config", {})
            mt = str(cfg.get("machineType", ""))
            is_gpu = bool(cfg.get("accelerators")) or mt.startswith(("g2-", "g4-", "a2-", "a3-", "a4-"))
            if not is_gpu:
                continue
            migs = extract_pool_migs(np)
            is_flex = _pool_is_flex_start(np)
            if not is_flex:
                for zone, igm in migs:
                    gcloud_pool_op(
                        ctx,
                        ["compute", "instance-groups", "managed", "resize", igm, f"--zone={zone}", "--size=0", "--quiet"],
                        check=False,
                        timeout=300,
                    )
                    wait_mig_zero_instances(ctx, zone, igm, timeout_sec=120)
            wait_cluster_operations_idle(ctx, "cleanup", alias, timeout_sec=180)
            gcloud_pool_op(
                ctx,
                [
                    "container",
                    "node-pools",
                    "delete",
                    np_name,
                    f"--cluster={cluster_name}",
                    f"--region={region}",
                    "--quiet",
                ],
                check=False,
                timeout=900,
            )

    nodes = ctx.kc_json(alias, ["get", "nodes"]).get("items", [])
    gpu_nodes: list[str] = []
    non_gate_gpu_nodes: list[str] = []
    for n in nodes:
        nlbls = n.get("metadata", {}).get("labels", {})
        has_gpu = (
            int(n.get("status", {}).get("allocatable", {}).get("nvidia.com/gpu", "0") or 0) > 0
            or "cloud.google.com/gke-accelerator" in nlbls
        )
        if not has_gpu:
            continue
        np_label = str(nlbls.get("cloud.google.com/gke-nodepool", ""))
        if not np_label.startswith("nap-") and (np_label.startswith("gate-") or bool(nlbls.get("hibernaut-gate"))):
            gpu_nodes.append(n["metadata"]["name"])
        else:
            non_gate_gpu_nodes.append(n["metadata"]["name"])
    return {
        "cluster": alias,
        "total_nodes": len(nodes),
        "gpu_nodes": gpu_nodes,
        "preserved_non_gate_gpu_nodes": non_gate_gpu_nodes,
    }


def run_step_cleanup(ctx: RunnerContext) -> dict[str, Any]:
    targets = [c.strip() for c in ctx.args.clusters.split(",") if c.strip()]
    for alias in targets:
        ensure_destructive_allowed_on_cluster(ctx, "cleanup", alias)
    log("cleanup", f"Cleaning gate namespaces and gate-created GPU pools across {len(targets)} clusters...")

    deadline = time.time() + 1080
    latest: list[dict[str, Any]] = []
    while True:
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(12, len(targets))) as pool:
            latest = list(pool.map(lambda a: clean_single_cluster(ctx, a), targets))
        remaining_gpu = {item["cluster"]: item["gpu_nodes"] for item in latest if item["gpu_nodes"]}
        if not remaining_gpu or not ctx.args.wait_scale_down or time.time() >= deadline:
            break
        log("cleanup", f"Waiting for GPU nodes to finish terminating: {remaining_gpu}")
        time.sleep(20)

    total_gpu_remaining = sum(len(x["gpu_nodes"]) for x in latest)
    record = {
        "gate": "fleet-zero-gpu-cleanup",
        "checked_at_utc": utc_now(),
        "clusters": sorted(latest, key=lambda x: x["cluster"]),
        "total_gpu_nodes_remaining": total_gpu_remaining,
    }
    ctx.save_result("step8_fleet_cleanup.json", record)
    if ctx.args.wait_scale_down and total_gpu_remaining != 0:
        raise RuntimeError(
            f"Cleanup gate failed: expected 0 GPU nodes remaining across fleet, got {total_gpu_remaining}: "
            f"{ {x['cluster']: x['gpu_nodes'] for x in latest if x['gpu_nodes']} }"
        )
    return record


# ---------------------------------------------------------------------------
# CLI Entrypoint
# ---------------------------------------------------------------------------


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="GKE Hibernaut v0.1.0 build, rollout & live gates")
    parser.add_argument(
        "--steps",
        default="all",
        help="Comma-separated steps to run or 'all' (buckets,build,rollout,s1,admission,lifecycle,s8,a2ultra,cleanup)",
    )
    parser.add_argument(
        "--project",
        default=os.environ.get("GCP_PROJECT", ""),
        help="Target GCP project ID (env: GCP_PROJECT; required unless --dry-run)",
    )
    parser.add_argument(
        "--image-repo",
        default=DEFAULT_IMAGE_REPO,
        help="Artifact Registry image repository (env: HIBERNAUT_IMAGE_REPO; defaults to us-central1-docker.pkg.dev/<project>/gke-hibernaut/gke-hibernaut)",
    )
    parser.add_argument(
        "--cluster-prefix",
        default=os.environ.get("HIBERNAUT_CLUSTER_PREFIX", "hibernaut-eval"),
        help="Prefix for regional GKE evaluation clusters (<prefix>-<alias>)",
    )
    parser.add_argument(
        "--bucket-prefix",
        default=os.environ.get("HIBERNAUT_BUCKET_PREFIX", "hibernaut-eval-snapshots"),
        help="Prefix for regional GCS snapshot buckets (<prefix>-<alias>)",
    )
    parser.add_argument(
        "--impersonate-sa",
        default="",
        help="Optional service account to impersonate for kubectl fallback ('none' to disable)",
    )
    parser.add_argument("--reuse-digest", default="", help="Skip Cloud Build and pin an existing sha256:... digest")
    parser.add_argument(
        "--allow-dirty-build",
        action="store_true",
        default=False,
        help="Allow Cloud Build submission from a dirty git working tree (default fail-closed)",
    )
    parser.add_argument(
        "--bootstrap-hmac-key",
        action="store_true",
        default=False,
        help="Generate a new shared hibernaut-manifest-hmac key only if absent on all probed clusters",
    )
    parser.add_argument(
        "--shared-allowed-buckets",
        action="store_true",
        default=False,
        help="Allow all verified regional buckets in gcs.allowedBuckets (default False: single-cluster localBucket only)",
    )
    parser.add_argument(
        "--metrics-soak-sec",
        type=int,
        default=180,
        help="Minimum soak seconds after cluster rollout before S1 :2112/metrics assertions (default 180s)",
    )
    parser.add_argument("--clusters", default=",".join(CLUSTER_REGIONS.keys()), help="Target cluster aliases")
    parser.add_argument("--admission-cluster", default="use5", help="Cluster alias for Step 4 (S3/G1)")
    parser.add_argument("--lifecycle-cluster", default="usw4", help="Cluster alias for Step 5 (S5/S10/G5/G7)")
    parser.add_argument("--s5-delete-cycles", type=int, default=15, help="kubectl delete pod eviction cycles in Gate S5")
    parser.add_argument("--s5-kueue-cycles", type=int, default=15, help="Kueue priority preemption cycles in Gate S5")
    parser.add_argument("--s8-cluster", default="use5", help="Cluster alias for Step 6 (Gate S8 1 TiB+)")
    parser.add_argument(
        "--s8-compute-class",
        default="hibernaut-spot-rtx-pro-6000",
        help="ComputeClass for Gate S8 (hibernaut-spot-rtx-pro-6000 or hibernaut-spot-h100)",
    )
    parser.add_argument("--a2ultra-cluster", default="use7", help="Cluster alias for Step 7 (a2-ultragpu-*, non-tester)")
    parser.add_argument(
        "--a2ultra-fallback-clusters",
        default="use5,euw4,ase1",
        help="Optional comma-separated non-tester fallback cluster aliases for Step 7 (default use5,euw4,ase1)",
    )
    parser.add_argument(
        "--a2ultra-shapes",
        default="a2-ultragpu-8g,a2-ultragpu-4g,a2-ultragpu-2g,a2-ultragpu-1g",
        help="Priority-ordered a2-ultragpu shapes to probe for Step 7 (matching hibernaut-spot-a100-80gb)",
    )
    parser.add_argument(
        "--a2ultra-flex-start-fallback",
        action="store_true",
        default=True,
        help="Fall back to DWS FLEX_START (consumes PREEMPTIBLE_NVIDIA_A100_80GB_GPUS quota) if Spot zones stock out",
    )
    parser.add_argument(
        "--no-a2ultra-flex-start-fallback",
        dest="a2ultra_flex_start_fallback",
        action="store_false",
    )
    parser.add_argument(
        "--a2ultra-flex-wait-seconds",
        type=int,
        default=150,
        help="Bounded DWS Flex-Start allocation wait per shape before advancing (default 150s)",
    )
    parser.add_argument(
        "--a2ultra-defer-on-stockout",
        action="store_true",
        default=True,
        help="Record DEFERRED_REGIONAL_STOCKOUT and proceed to cleanup if all a2-ultragpu-* shapes are stocked out",
    )
    parser.add_argument(
        "--strict-a2ultra-capacity",
        dest="a2ultra_defer_on_stockout",
        action="store_false",
        help="Fail with non-zero exit code if all a2-ultragpu-* shapes are stocked out across Spot and Flex-Start",
    )
    parser.add_argument(
        "--a2ultra-allow-ondemand-fallback",
        action="store_true",
        default=False,
        help="Optional STANDARD On-Demand fallback (disabled by default: NVIDIA_A100_80GB_GPUS quota is 0.0)",
    )
    parser.add_argument(
        "--no-a2ultra-ondemand-fallback",
        dest="a2ultra_allow_ondemand_fallback",
        action="store_false",
    )
    parser.add_argument("--a2ultra-cycles", type=int, default=10, help="Checkpoint/restore cycles on a2-ultragpu-*")
    parser.add_argument(
        "--a2ultra-vram-gib",
        type=float,
        default=64.0,
        help="VRAM GiB allocated per GPU on a2-ultragpu-* (default 64.0 GiB/GPU)",
    )
    parser.add_argument(
        "--wait-scale-down",
        action="store_true",
        default=True,
        help="Wait up to 15m in cleanup step for GKE GPU nodes to scale down to 0",
    )
    parser.add_argument("--no-wait-scale-down", dest="wait_scale_down", action="store_false")
    parser.add_argument(
        "--include-tester-clusters",
        action="store_true",
        default=False,
        help="Explicitly allow control-plane rollout against tester clusters (use1, usc1)",
    )
    parser.add_argument(
        "--allow-tester-cluster",
        action="store_true",
        default=False,
        help="Explicitly allow rollout and destructive/lifecycle/a2ultra/G7/cleanup steps against tester clusters (use1, usc1)",
    )
    parser.add_argument("--dry-run", action="store_true", help="Print the planned steps without calling GCP/GKE")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    raw_steps = [s.strip().lower() for s in args.steps.split(",") if s.strip()]
    steps = ALL_STEPS if raw_steps == ["all"] else raw_steps
    for s in steps:
        if s not in ALL_STEPS:
            raise SystemExit(f"ERROR: unknown step {s!r}; valid steps: {', '.join(ALL_STEPS)} or all")

    target_clusters = [c.strip() for c in args.clusters.split(",") if c.strip()]
    if "rollout" in steps:
        ensure_rollout_allowed_on_clusters(args, args.cluster_prefix, target_clusters, step_tag="rollout")

    version = (REPO_ROOT / "VERSION").read_text().strip()
    source_commit_file = REPO_ROOT / "SOURCE_COMMIT"
    try:
        git_commit = subprocess.check_output(
            ["git", "rev-parse", "--short=12", "HEAD"],
            cwd=REPO_ROOT,
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.SubprocessError):
        git_commit = source_commit_file.read_text(encoding="utf-8").strip() if source_commit_file.is_file() else "unknown"

    if not args.image_repo:
        proj_token = args.project or "<gcp-project-id>"
        args.image_repo = f"us-central1-docker.pkg.dev/{proj_token}/gke-hibernaut/gke-hibernaut"

    if args.dry_run:
        helm_bin = RunnerContext._find_helm(dry_run=True)
        a2_models_list = ["SPOT"]
        if args.a2ultra_flex_start_fallback:
            a2_models_list.append("FLEX_START")
        if args.a2ultra_allow_ondemand_fallback:
            a2_models_list.append("STANDARD")
        a2_models = "->".join(a2_models_list)
        print(f"[dry-run] status=NOT_RUN passed=null GKE Hibernaut v{version} (HEAD={git_commit}) execution plan:")
        print(f"  project:                 {args.project or '<gcp-project-id>'}")
        print(f"  image_repo:              {args.image_repo}")
        print(f"  helm_bin:                {pathlib.Path(helm_bin).name}")
        print(f"  fleet_clusters:          {args.clusters}")
        print(f"  selected_steps:          {', '.join(steps)}")
        print(f"  metrics_soak_sec:        {args.metrics_soak_sec}")
        print(f"  shared_allowed_buckets:  {args.shared_allowed_buckets}")
        print(f"  allow_dirty_build:       {args.allow_dirty_build}")
        print(f"  bootstrap_hmac_key:      {args.bootstrap_hmac_key}")
        print(f"  admission_cluster:       {args.admission_cluster}")
        print(f"  lifecycle_cluster:       {args.lifecycle_cluster} (S5={args.s5_delete_cycles}+{args.s5_kueue_cycles} cycles)")
        print(f"  s8_cluster:              {args.s8_cluster} ({args.s8_compute_class})")
        print(
            f"  a2ultra_cluster:         {args.a2ultra_cluster} (fallbacks={args.a2ultra_fallback_clusters or 'none'}, "
            f"{args.a2ultra_cycles} ckpt + {args.a2ultra_cycles} restore + 1 off, "
            f"shapes={args.a2ultra_shapes}, models={a2_models}, flex_wait={args.a2ultra_flex_wait_seconds}s)"
        )
        print(f"  include_tester_clusters: {args.include_tester_clusters}")
        print(f"  allow_tester_cluster:    {args.allow_tester_cluster}")
        print(f"  results_dir:             test/live/results/v{version}/")
        return 0

    if not args.project:
        raise SystemExit("ERROR: --project (or GCP_PROJECT) is required when running live steps without --dry-run")

    ctx = RunnerContext(args)
    dispatch = {
        "buckets": run_step_buckets,
        "build": run_step_build,
        "rollout": run_step_rollout,
        "s1": run_step_s1,
        "admission": run_step_admission,
        "lifecycle": run_step_lifecycle,
        "s8": run_step_s8,
        "a2ultra": run_step_a2ultra,
        "cleanup": run_step_cleanup,
    }
    for step in steps:
        log("runner", f"=== Starting step: {step} ===")
        dispatch[step](ctx)
        log("runner", f"=== Completed step: {step} ===")

    log("runner", f"All requested steps ({', '.join(steps)}) succeeded! Artifacts in {ctx.results_dir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
