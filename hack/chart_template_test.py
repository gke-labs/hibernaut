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
"""Strict Helm chart value validation tests for deploy/charts/gke-hibernaut."""

from __future__ import annotations

import json
import os
import pathlib
import re
import shutil
import subprocess
import tempfile
import unittest
from unittest import mock
import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
CHART_DIR = REPO_ROOT / "deploy" / "charts" / "gke-hibernaut"
DUMMY_DIGEST = "sha256:" + ("0" * 64)


def resolve_helm() -> str:
    env_helm = os.environ.get("HELM", "").strip()
    if env_helm and os.access(env_helm, os.X_OK):
        return env_helm
    found = shutil.which("helm")
    if found:
        return found
    fallback = pathlib.Path.home() / "bin" / "helm"
    if fallback.is_file() and os.access(fallback, os.X_OK):
        return str(fallback)
    raise RuntimeError("helm binary not found in HELM, PATH, or ~/bin/helm")


HELM_BIN = resolve_helm()


def _clean_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = dict(os.environ)
    env.pop("GCP_PROJECT", None)
    if extra:
        env.update(extra)
    return env


def helm_template(*extra_args: str) -> subprocess.CompletedProcess[str]:
    cmd = [
        HELM_BIN,
        "template",
        "gke-hibernaut",
        str(CHART_DIR),
        "--namespace",
        "hibernaut-system",
        "--set",
        "image.repository=example.pkg.dev/project/repo/gke-hibernaut",
        "--set",
        f"image.digest={DUMMY_DIGEST}",
        "--set",
        "gcs.bucket=example-snapshots-bucket",
        *extra_args,
    ]
    return subprocess.run(cmd, capture_output=True, text=True, env=_clean_env(), check=False)


class HelmChartStrictValuesTest(unittest.TestCase):
    def test_valid_boolean_literals_and_strings_succeed(self) -> None:
        for flag_expr, expect_netpol in [
            ("networkPolicy.enabled=true", True),
            ("networkPolicy.enabled=false", False),
        ]:
            res = helm_template("--set", flag_expr)
            self.assertEqual(res.returncode, 0, msg=res.stderr)
            self.assertEqual("kind: NetworkPolicy" in res.stdout, expect_netpol)

        for str_val, expect_str in [("true", '"true"'), ("false", '"false"'), ("TRUE", '"true"'), ("FALSE", '"false"')]:
            res = helm_template("--set-string", f"gcs.requireSignedManifests={str_val}")
            self.assertEqual(res.returncode, 0, msg=res.stderr)
            self.assertIn(f"name: GCS_REQUIRE_SIGNED_MANIFESTS\n          value: {expect_str}", res.stdout)

    def test_non_boolean_strings_and_numbers_fail_closed(self) -> None:
        invalid_cases = [
            ("--set-string", "gcs.requireSignedManifests=yes"),
            ("--set-string", "gcs.requireSignedManifests=1"),
            ("--set", "gcs.requireSignedManifests=1"),
            ("--set-string", "networkPolicy.enabled=on"),
            ("--set-string", "networkPolicy.enabled=no"),
            ("--set-string", "rbac.podValidatingAdmissionPolicy.enabled=0"),
            ("--set", "rbac.statusValidatingAdmissionPolicy.enabled=0"),
            ("--set-string", "controller.multiKueueStockoutHold.enabled=enabled"),
            ("--set-string", "computeClasses.enabled="),
        ]
        for set_flag, expr in invalid_cases:
            with self.subTest(set_flag=set_flag, expr=expr):
                res = helm_template(set_flag, expr)
                self.assertNotEqual(
                    res.returncode,
                    0,
                    msg=f"expected helm template failure for {set_flag} {expr}, but render succeeded",
                )
                self.assertIn("chart boolean value must be true or false", res.stderr)

    def test_stockout_hold_duration_bounds_enforced(self) -> None:
        for good_dur, want_max in (("45s", "15m"), ("5m", "15m"), ("30m", "30m"), ("60m", "60m")):
            with self.subTest(good_dur=good_dur):
                ok = helm_template(
                    "--set", f"controller.multiKueueStockoutHold.holdDuration={good_dur}",
                )
                self.assertEqual(ok.returncode, 0, msg=ok.stderr)
                self.assertIn(
                    f'name: HIBERNAUT_MULTIKUEUE_STOCKOUT_MAX_HOLD_DURATION\n          value: "{want_max}"',
                    ok.stdout,
                )

        for bad_dur in ("4s", "61m", "invalid"):
            with self.subTest(bad_dur=bad_dur):
                res = helm_template("--set", f"controller.multiKueueStockoutHold.holdDuration={bad_dur}")
                self.assertNotEqual(res.returncode, 0)
                self.assertIn("controller.multiKueueStockoutHold.holdDuration", res.stderr)

        for bad_max_dur in ("4s", "61m", "invalid"):
            with self.subTest(bad_max_dur=bad_max_dur):
                bad_max = helm_template("--set", f"controller.multiKueueStockoutHold.maxHoldDuration={bad_max_dur}")
                self.assertNotEqual(bad_max.returncode, 0)
        bad_factor = helm_template("--set", "controller.multiKueueStockoutHold.backoffFactor=0.5")
        self.assertNotEqual(bad_factor.returncode, 0)

    def test_s3_provider_skips_gke_computeclasses_and_disables_gcp_wi(self) -> None:
        cmd = [
            HELM_BIN,
            "template",
            "gke-hibernaut",
            str(CHART_DIR),
            "--namespace",
            "hibernaut-system",
            "--set",
            "image.repository=example.pkg.dev/project/repo/gke-hibernaut",
            "--set",
            f"image.digest={DUMMY_DIGEST}",
            "--set",
            "storage.provider=s3",
            "--set",
            "storage.s3.bucket=test-s3-bucket",
            "--set",
            "storage.s3.endpoint=http://minio.minio.svc:9000",
            "--set",
            "storage.s3.forcePathStyle=true",
            "--set",
            "storage.s3.allowInsecureHTTP=true",
            "--set",
            "storage.s3.credentialsSecretRef.name=s3-creds",
            "--set",
            "workloadIdentity.workloadIdentityPool=ignored-proj.svc.id.goog",
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, env=_clean_env(), check=False)
        self.assertEqual(res.returncode, 0, msg=res.stderr)
        self.assertNotIn("kind: ComputeClass", res.stdout)
        self.assertNotIn("wi-ksa-token", res.stdout)
        self.assertNotIn("cloud.google.com", res.stdout.split("kind: DaemonSet")[0].split("kind: ClusterRole")[1].split("---")[0])
        self.assertIn('name: HIBERNAUT_STORAGE_PROVIDER\n          value: "s3"', res.stdout)
        self.assertIn('name: GCP_REQUIRE_WORKLOAD_IDENTITY\n          value: "false"', res.stdout)
        self.assertIn('name: ENABLE_CAPACITY_ADVISOR\n          value: "false"', res.stdout)
        self.assertIn("nvidia.com/gpu.present", res.stdout)
        self.assertIn("name: AWS_ACCESS_KEY_ID", res.stdout)
        self.assertIn("name: AWS_SECRET_ACCESS_KEY", res.stdout)

    def test_gcs_protocol_retention_and_vap_allowlist(self) -> None:
        ok = helm_template(
            "--set", "gcs.protocol=xml",
            "--set", "controller.maxFallbackSnapshots=0",
            "--set", "controller.maxSnapshotAge=4h",
        )
        self.assertEqual(ok.returncode, 0, msg=ok.stderr)
        self.assertIn('name: GCS_PROTOCOL\n          value: "xml"', ok.stdout)
        self.assertIn('name: HIBERNAUT_DEFAULT_MAX_FALLBACK_SNAPSHOTS\n          value: "0"', ok.stdout)
        self.assertGreaterEqual(
            ok.stdout.count('name: HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE\n          value: "4h"'),
            2,
            msg="expected HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE on both controller Deployment and agent DaemonSet",
        )
        for ann in (
            '"hibernaut.gke.io/max-fallback-snapshots"',
            '"hibernaut.gke.io/max-snapshot-age"',
            '"hibernaut.gke.io/replica-index"',
            '"hibernaut.gke.io/orphan-grace-period"',
        ):
            self.assertGreaterEqual(ok.stdout.count(ann), 2, msg=f"expected {ann} in both VAP allowlists")
        self.assertIn(
            'Only hibernaut-controller-sa may add, modify, or delete controller-owned hibernaut.gke.io/* annotations (except hibernaut.gke.io/trigger-preemption and hibernaut.gke.io/purge-on-delete)',
            ok.stdout,
        )

        for bad_args in (
            ("--set", "gcs.protocol=grpc"),
            ("--set", "controller.maxFallbackSnapshots=2"),
            ("--set", "controller.maxSnapshotAge=30s"),
            ("--set", "storage.provider=azure"),
        ):
            with self.subTest(bad_args=bad_args):
                bad = helm_template(*bad_args)
                self.assertNotEqual(bad.returncode, 0)

    def test_durations_accept_fractional_and_zero_go_syntax(self) -> None:
        # The controller parses these values with Go time.ParseDuration, so the chart must
        # accept the same syntax (fractional values, ns/us units) and only enforce bounds.
        for age in ("1.5h", "90m", "1h0.5m", "60000000000ns", "0m", "0s"):
            with self.subTest(age=age):
                ok = helm_template("--set-string", f"controller.maxSnapshotAge={age}")
                self.assertEqual(ok.returncode, 0, msg=ok.stderr)
                self.assertIn(f'name: HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE\n          value: "{age}"', ok.stdout)
        for bad_age in ("59.999s", "100us", "1d", "-1h"):
            with self.subTest(bad_age=bad_age):
                bad = helm_template("--set-string", f"controller.maxSnapshotAge={bad_age}")
                self.assertNotEqual(bad.returncode, 0)

        ok = helm_template(
            "--set-string", "controller.multiKueueStockoutHold.holdDuration=1.5m",
            "--set-string", "controller.multiKueueStockoutHold.maxHoldDuration=2.5m",
        )
        self.assertEqual(ok.returncode, 0, msg=ok.stderr)
        self.assertIn('name: HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_DURATION\n          value: "1.5m"', ok.stdout)
        self.assertIn('name: HIBERNAUT_MULTIKUEUE_STOCKOUT_MAX_HOLD_DURATION\n          value: "2.5m"', ok.stdout)
        for bad_hold in ("4.5s", "60.01m"):
            with self.subTest(bad_hold=bad_hold):
                bad = helm_template("--set-string", f"controller.multiKueueStockoutHold.holdDuration={bad_hold}")
                self.assertNotEqual(bad.returncode, 0)
                self.assertIn("must be between 5s and 60m", bad.stderr)

    def test_s3_allowed_buckets_and_validation_guards(self) -> None:
        # 1. S3 provider renders S3_ALLOWED_BUCKETS on both controller and agent from gcs.allowedBuckets.
        s3_cmd = [
            HELM_BIN,
            "template",
            "gke-hibernaut",
            str(CHART_DIR),
            "--namespace",
            "hibernaut-system",
            "--set",
            "image.repository=example.pkg.dev/project/repo/gke-hibernaut",
            "--set",
            f"image.digest={DUMMY_DIGEST}",
            "--set",
            "storage.provider=s3",
            "--set",
            "storage.s3.bucket=primary-s3-bkt",
            "--set",
            "storage.s3.credentialsSecretRef.name=s3-creds",
            "--set",
            "gcs.allowedBuckets={peer-s3-a,peer-s3-b}",
        ]
        s3_res = subprocess.run(s3_cmd, capture_output=True, text=True, env=_clean_env(), check=False)
        self.assertEqual(s3_res.returncode, 0, msg=s3_res.stderr)
        self.assertGreaterEqual(
            s3_res.stdout.count('name: S3_ALLOWED_BUCKETS\n          value: "peer-s3-a,peer-s3-b"'),
            2,
            msg="expected S3_ALLOWED_BUCKETS rendered on both controller Deployment and agent DaemonSet",
        )

        # 2. controller.suspendedPodRetentionSeconds fails closed on <= 0, floats, booleans, or non-integers
        # instead of Sprig `| default 86400` clobbering 0 to 86400, while accepting YAML integers >= 1e6
        # (unmarshalled as float64) and whitespace-padded digit strings without silently rendering "0".
        ok_ret = helm_template("--set", "controller.suspendedPodRetentionSeconds=3600")
        self.assertEqual(ok_ret.returncode, 0, msg=ok_ret.stderr)
        self.assertIn('name: HIBERNAUT_SUSPENDED_POD_RETENTION_SECONDS\n          value: "3600"', ok_ret.stdout)

        padded_ret = helm_template(
            "--set-string",
            "controller.suspendedPodRetentionSeconds= 3600 ",
            "--set-string",
            "controller.maxFallbackSnapshots= 1 ",
        )
        self.assertEqual(padded_ret.returncode, 0, msg=padded_ret.stderr)
        self.assertIn('name: HIBERNAUT_SUSPENDED_POD_RETENTION_SECONDS\n          value: "3600"', padded_ret.stdout)
        self.assertIn('name: HIBERNAUT_DEFAULT_MAX_FALLBACK_SNAPSHOTS\n          value: "1"', padded_ret.stdout)

        with tempfile.TemporaryDirectory() as tmpdir:
            vals_file = pathlib.Path(tmpdir) / "vals.yaml"
            vals_file.write_text("controller:\n  suspendedPodRetentionSeconds: 1209600\n", encoding="utf-8")
            large_yaml_ret = helm_template("-f", str(vals_file))
            self.assertEqual(large_yaml_ret.returncode, 0, msg=large_yaml_ret.stderr)
            self.assertIn(
                'name: HIBERNAUT_SUSPENDED_POD_RETENTION_SECONDS\n          value: "1209600"',
                large_yaml_ret.stdout,
            )

            float_vals_file = pathlib.Path(tmpdir) / "bad-float.yaml"
            float_vals_file.write_text("controller:\n  suspendedPodRetentionSeconds: 1.5\n", encoding="utf-8")
            bad_float = helm_template("-f", str(float_vals_file))
            self.assertNotEqual(bad_float.returncode, 0)
            self.assertIn("controller.suspendedPodRetentionSeconds", bad_float.stderr)

        for set_flag, bad_ret in (
            ("--set", "controller.suspendedPodRetentionSeconds=0"),
            ("--set-string", "controller.suspendedPodRetentionSeconds=0"),
            ("--set", "controller.suspendedPodRetentionSeconds=-10"),
            ("--set-string", "controller.suspendedPodRetentionSeconds=-10"),
            ("--set-string", "controller.suspendedPodRetentionSeconds=abc"),
            ("--set", "controller.suspendedPodRetentionSeconds=true"),
        ):
            with self.subTest(set_flag=set_flag, bad_ret=bad_ret):
                bad = helm_template(set_flag, bad_ret)
                self.assertNotEqual(bad.returncode, 0, msg=f"expected fail-closed for {bad_ret}")
                self.assertIn("controller.suspendedPodRetentionSeconds", bad.stderr)

        # 3. agent-daemonset.yaml directly invokes validateMaxSnapshotAge even when rendered standalone,
        # and hibernaut-agent-role grants read-only get/list on kueue.x-k8s.io workloads.
        agent_only_bad = helm_template(
            "-s",
            "templates/agent-daemonset.yaml",
            "--set",
            "controller.maxSnapshotAge=30s",
        )
        self.assertNotEqual(agent_only_bad.returncode, 0)
        self.assertIn("controller.maxSnapshotAge", agent_only_bad.stderr)

        rbac_ok = helm_template("-s", "templates/rbac.yaml")
        self.assertEqual(rbac_ok.returncode, 0, msg=rbac_ok.stderr)
        agent_cr_section = rbac_ok.stdout.split("name: hibernaut-agent-role", 1)[1].split("---", 1)[0]
        self.assertIn(
            '- apiGroups: ["kueue.x-k8s.io"]\n  resources: ["workloads"]\n  verbs: ["get", "list"]',
            agent_cr_section,
        )

    def test_ignore_files_bundle_and_set_version_guards(self) -> None:
        repo_root = CHART_DIR.parents[2]
        dockerignore = (repo_root / ".dockerignore").read_text(encoding="utf-8")
        gitignore = (repo_root / ".gitignore").read_text(encoding="utf-8")
        gcloudignore = (repo_root / ".gcloudignore").read_text(encoding="utf-8")
        bundle_sh = (repo_root / "hack" / "build-customer-bundle.sh").read_text(encoding="utf-8")
        set_version_sh = (repo_root / "hack" / "set-version.sh").read_text(encoding="utf-8")

        self.assertIn("third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/rust/target", dockerignore)
        self.assertNotIn("\nagent/cmd/cuinterpose/", "\n" + dockerignore)
        self.assertIn("my-values.yaml", dockerignore)
        self.assertIn("kubeconfig*", dockerignore)

        self.assertIn("third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/rust/target", gitignore)
        self.assertNotIn("\nagent/cmd/cuinterpose/", "\n" + gitignore)

        self.assertIn("my-values.yaml", gcloudignore)

        self.assertIn(".dockerignore", bundle_sh)
        self.assertIn(".gcloudignore", bundle_sh)
        self.assertIn("test/live/README.md", set_version_sh)
        self.assertIn("examples/s3-minio-values.yaml", set_version_sh)

        known_issues_lines = (repo_root / "docs" / "known-issues.md").read_text(encoding="utf-8").splitlines()
        baseline_lines = [ln for ln in known_issues_lines if "Tested Platform Baseline:" in ln]
        self.assertEqual(len(baseline_lines), 1)
        self.assertNotIn(":** `GKE Standard", baseline_lines[0])
        self.assertIn("`storage.provider=s3`", baseline_lines[0])

        live_readme = (repo_root / "test" / "live" / "README.md").read_text(encoding="utf-8")
        self.assertIn("python3 -B test/live/single_digest_gates_test.py", live_readme)
        self.assertNotIn("-m unittest test/live/single_digest_gates_test.py", live_readme)

        if os.environ.get("HIBERNAUT_VERIFY_SET_VERSION_SCRATCH") == "1":
            return

        # Execute hack/set-version.sh 0.9.9 against an isolated full-repo scratch copy and
        # run hack/verify-compliance.sh against it to confirm zero version-sync drift.
        with tempfile.TemporaryDirectory() as tmpdir:
            scratch = pathlib.Path(tmpdir)
            skip_dirs = {".git", "bin", "dist", ".agent-bundle", "__pycache__", ".pytest_cache", "target"}
            for dirpath, dirnames, filenames in os.walk(repo_root):
                dirnames[:] = [d for d in dirnames if d not in skip_dirs]
                rel_dir = pathlib.Path(dirpath).relative_to(repo_root)
                dst_dir = scratch / rel_dir
                dst_dir.mkdir(parents=True, exist_ok=True)
                for fn in filenames:
                    src_f = pathlib.Path(dirpath) / fn
                    if src_f.is_symlink() or src_f.is_file():
                        shutil.copy2(src_f, dst_dir / fn, follow_symlinks=False)

            orig_ver = (repo_root / "VERSION").read_text(encoding="utf-8").strip()
            roundtrip_files = (
                "README.md",
                "docs/quickstart.md",
                "docs/preemption.md",
                "docs/configuration.md",
                "docs/security-model.md",
                "docs/shared-cluster.md",
                "docs/troubleshooting-and-uninstall.md",
                "docs/multikueue.md",
                "docs/workloads.md",
                "docs/upgrading.md",
                "docs/storage.md",
                "docs/known-issues.md",
                "examples/README.md",
            )
            orig_docs = {rel: (repo_root / rel).read_text(encoding="utf-8") for rel in roundtrip_files}

            env = _clean_env({"HIBERNAUT_VERIFY_SET_VERSION_SCRATCH": "1"})
            sv = subprocess.run(
                ["bash", str(scratch / "hack" / "set-version.sh"), "0.9.9"],
                capture_output=True,
                text=True,
                env=env,
                check=False,
            )
            self.assertEqual(sv.returncode, 0, msg=sv.stderr)

            cb_txt = (scratch / "cloudbuild.yaml").read_text(encoding="utf-8")
            self.assertIn("# _VERSION=0.9.9,", cb_txt)
            self.assertIn('_VERSION: "0.9.9"', cb_txt)
            self.assertIn("for example '0.9.9'", cb_txt)

            rm_txt = (scratch / "README.md").read_text(encoding="utf-8")
            self.assertIn('Hibernaut (`v0.9.9`, `hibernaut.gke.io/v1alpha1`)', rm_txt)
            self.assertIn("## Quickstart (`v0.9.9`)", rm_txt)
            self.assertIn("git clone --branch v0.9.9 https://github.com/gke-labs/hibernaut.git", rm_txt)
            self.assertNotIn("-poc.tar.gz", rm_txt)
            self.assertIn("Canonical Semantic Version (`0.9.9`)", rm_txt)
            self.assertIn('tag: "v0.9.9"', rm_txt)
            self.assertIn('"${IMAGE_REPO}:v0.9.9"', rm_txt)
            self.assertIn("_SBOM_GCS_URI=gs://${CB_STAGE_BUCKET}/sbom/v0.9.9", rm_txt)

            qs_txt = (scratch / "docs" / "quickstart.md").read_text(encoding="utf-8")
            self.assertIn("Experimental Open-Source Project (`v0.9.9`, `v1alpha1` API)", qs_txt)
            self.assertEqual(qs_txt.count("git clone --branch v0.9.9 https://github.com/gke-labs/hibernaut.git"), 2)
            self.assertNotIn("-poc.tar.gz", qs_txt)
            self.assertIn("gke-hibernaut-v0.9.9.spdx.json", qs_txt)
            self.assertIn("gke-hibernaut-v0.9.9.cdx.json", qs_txt)
            self.assertIn('tag: "v0.9.9"', qs_txt)
            self.assertIn('"${IMAGE_REPO}:v0.9.9"', qs_txt)
            self.assertIn("_SBOM_GCS_URI=gs://${CB_STAGE_BUCKET}/sbom/v0.9.9", qs_txt)

            self.assertIn(
                "git clone --branch v0.9.9 https://github.com/gke-labs/hibernaut.git",
                (scratch / "docs/preemption.md").read_text(encoding="utf-8"),
            )
            self.assertIn(
                "# Configuration & Helm Values Reference (`v0.9.9`)",
                (scratch / "docs/configuration.md").read_text(encoding="utf-8"),
            )
            self.assertIn(
                "# Security & Data-Handling Architecture Guide (`v0.9.9`)",
                (scratch / "docs/security-model.md").read_text(encoding="utf-8"),
            )
            self.assertIn(
                'tag: "v0.9.9"',
                (scratch / "docs/shared-cluster.md").read_text(encoding="utf-8"),
            )
            self.assertIn(
                "# Troubleshooting & Clean Uninstall Guide (`v0.9.9`)",
                (scratch / "docs/troubleshooting-and-uninstall.md").read_text(encoding="utf-8"),
            )
            self.assertIn(
                "- Hibernaut v0.9.9 installed in the `hibernaut-system`",
                (scratch / "examples/README.md").read_text(encoding="utf-8"),
            )

            for pinned_rel in ("docs/configuration.md", "docs/multikueue.md", "docs/workloads.md", "docs/upgrading.md", "docs/storage.md"):
                self.assertIn(
                    "git clone --branch v0.9.9 https://github.com/gke-labs/hibernaut.git",
                    (scratch / pinned_rel).read_text(encoding="utf-8"),
                )
            up_txt = (scratch / "docs/upgrading.md").read_text(encoding="utf-8")
            self.assertIn('tag: "v0.9.9"', up_txt)
            self.assertIn("--set image.tag=v0.9.9", up_txt)
            self.assertIn('"${IMAGE_REPO}:v0.9.9"', (scratch / "docs/storage.md").read_text(encoding="utf-8"))
            self.assertIn(
                "# Support Matrix, Sizing Guide, Known Issues & FAQ (`v0.9.9`)",
                (scratch / "docs/known-issues.md").read_text(encoding="utf-8"),
            )

            s3_txt = (scratch / "examples" / "s3-minio-values.yaml").read_text(encoding="utf-8")
            self.assertIn('tag: "v0.9.9"', s3_txt)

            live_rm = (scratch / "test/live/README.md").read_text(encoding="utf-8")
            self.assertIn("`v0.9.9`)", live_rm)
            self.assertIn(":v0.9.9@sha256:<DIGEST>", live_rm)
            self.assertIn("/tmp/hibernaut-smoke-results/v0.9.9", live_rm)

            vc = subprocess.run(
                ["bash", str(scratch / "hack" / "verify-compliance.sh")],
                capture_output=True,
                text=True,
                env=env,
                check=False,
            )
            self.assertEqual(vc.returncode, 0, msg=f"verify-compliance failed after set-version 0.9.9:\n{vc.stdout}\n{vc.stderr}")

            # Full prerelease round-trip (0.9.9-rc.2 -> orig_ver) must preserve .spdx.json / .cdx.json,
            # pinned clone commands, and achieve byte-for-byte equality on all versioned docs.
            rt_env = dict(env)
            rt_env["SKIP_RENDER_MANIFESTS"] = "1"
            sv_rc = subprocess.run(
                ["bash", str(scratch / "hack" / "set-version.sh"), "0.9.9-rc.2"],
                capture_output=True,
                text=True,
                env=rt_env,
                check=False,
            )
            self.assertEqual(sv_rc.returncode, 0, msg=sv_rc.stderr)
            rm_rc = (scratch / "README.md").read_text(encoding="utf-8")
            qs_rc = (scratch / "docs" / "quickstart.md").read_text(encoding="utf-8")
            self.assertIn("git clone --branch v0.9.9-rc.2 https://github.com/gke-labs/hibernaut.git", rm_rc)
            self.assertIn("git clone --branch v0.9.9-rc.2 https://github.com/gke-labs/hibernaut.git", qs_rc)
            self.assertIn("gke-hibernaut-v0.9.9-rc.2.spdx.json", qs_rc)
            self.assertIn("gke-hibernaut-v0.9.9-rc.2.cdx.json", qs_rc)

            sv_back = subprocess.run(
                ["bash", str(scratch / "hack" / "set-version.sh"), orig_ver],
                capture_output=True,
                text=True,
                env=rt_env,
                check=False,
            )
            self.assertEqual(sv_back.returncode, 0, msg=sv_back.stderr)
            for rel, want_txt in orig_docs.items():
                self.assertEqual(
                    (scratch / rel).read_text(encoding="utf-8"),
                    want_txt,
                    msg=f"{rel} did not round-trip byte-for-byte across 0.9.9-rc.2 -> {orig_ver}",
                )

    def test_helm_sprig_default_fail_closed_and_security_docs(self) -> None:
        # 1. Explicit 0 and "" MUST fail closed instead of Sprig `| default` silently coercing to defaults.
        gcs_fail_cases = [
            ("--set", "storage.s3.forcePathStyle=0"),
            ("--set-string", "storage.s3.forcePathStyle="),
            ("--set", "storage.s3.allowInsecureHTTP=0"),
            ("--set-string", "storage.s3.allowInsecureHTTP="),
            ("--set", "controller.multiKueueStockoutHold.holdDuration=0"),
            ("--set-string", "controller.multiKueueStockoutHold.holdDuration="),
            ("--set", "controller.multiKueueStockoutHold.maxHoldDuration=0"),
            ("--set-string", "controller.multiKueueStockoutHold.maxHoldDuration="),
            ("--set", "gcs.protocol=0"),
            ("--set-string", "gcs.protocol="),
            ("--set", "storage.provider=0"),
            ("--set-string", "storage.provider="),
            ("--set", "image.allowTagOnly=0"),
            ("--set-string", "image.allowTagOnly="),
            ("--set", "agent.restoreTimeoutStrict=0"),
            ("--set-string", "agent.restoreTimeoutStrict="),
        ]
        for set_flag, expr in gcs_fail_cases:
            with self.subTest(mode="gcs", set_flag=set_flag, expr=expr):
                res = helm_template(set_flag, expr)
                self.assertNotEqual(
                    res.returncode,
                    0,
                    msg=f"expected fail-closed render error for {set_flag} {expr}, but succeeded",
                )

        # Also verify S3 mode fails closed on storage.s3.forcePathStyle and allowInsecureHTTP = 0 / "".
        s3_base = [
            HELM_BIN,
            "template",
            "gke-hibernaut",
            str(CHART_DIR),
            "--namespace",
            "hibernaut-system",
            "--set",
            "image.repository=example.pkg.dev/project/repo/gke-hibernaut",
            "--set",
            f"image.digest={DUMMY_DIGEST}",
            "--set",
            "storage.provider=s3",
            "--set",
            "storage.s3.bucket=test-s3-bucket",
            "--set",
            "storage.s3.credentialsSecretRef.name=s3-creds",
        ]
        for set_flag, expr in (
            ("--set", "storage.s3.forcePathStyle=0"),
            ("--set-string", "storage.s3.forcePathStyle="),
            ("--set", "storage.s3.allowInsecureHTTP=0"),
            ("--set-string", "storage.s3.allowInsecureHTTP="),
        ):
            with self.subTest(mode="s3", set_flag=set_flag, expr=expr):
                res = subprocess.run([*s3_base, set_flag, expr], capture_output=True, text=True, env=_clean_env(), check=False)
                self.assertNotEqual(
                    res.returncode,
                    0,
                    msg=f"expected S3 fail-closed render error for {set_flag} {expr}, but succeeded",
                )

        # Explicit null values must continue to fall back cleanly to defaults.
        null_ok = helm_template(
            "--set", "storage.s3.forcePathStyle=null",
            "--set", "storage.s3.allowInsecureHTTP=null",
            "--set", "controller.multiKueueStockoutHold.holdDuration=null",
            "--set", "controller.multiKueueStockoutHold.maxHoldDuration=null",
            "--set", "gcs.protocol=null",
            "--set", "storage.provider=null",
            "--set", "image.allowTagOnly=null",
            "--set", "agent.restoreTimeoutStrict=null",
        )
        self.assertEqual(null_ok.returncode, 0, msg=f"null defaults failed: {null_ok.stderr}")
        self.assertIn('name: GCS_PROTOCOL\n          value: "auto"', null_ok.stdout)
        self.assertIn('name: HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_DURATION\n          value: "45s"', null_ok.stdout)
        self.assertIn('name: HIBERNAUT_MULTIKUEUE_STOCKOUT_MAX_HOLD_DURATION\n          value: "15m"', null_ok.stdout)
        self.assertIn('name: HIBERNAUT_RESTORE_TIMEOUT_STRICT\n          value: "false"', null_ok.stdout)

        # 2. Verify security docs and values.yaml stay synced with hibernaut-spec-guard's 2nd CEL rule
        # and preserve the exact 119 leaf keys in values.yaml.
        repo_root = CHART_DIR.parents[2]
        sec_doc = (repo_root / "docs" / "security-model.md").read_text(encoding="utf-8")
        shared_doc = (repo_root / "docs" / "shared-cluster.md").read_text(encoding="utf-8")
        values_text = (CHART_DIR / "values.yaml").read_text(encoding="utf-8")

        for doc_name, txt in (("docs/security-model.md", sec_doc), ("docs/shared-cluster.md", shared_doc)):
            self.assertIn("kueue.x-k8s.io/*", txt, msg=f"{doc_name} missing kueue.x-k8s.io/* guard documentation")
            for ann in ("authorized-gc", "recorded-gc-snapshots", "expired-snapshot-id", "owner-uid"):
                self.assertIn(ann, txt, msg=f"{doc_name} missing controller-locked annotation {ann}")
        self.assertNotIn("live exclusively in status subresource fields", sec_doc)
        self.assertIn("controller-owned hibernaut.gke.io/* or kueue.x-k8s.io/*", values_text)

        # Count leaf keys in values.yaml (must remain exactly 119).
        leaf_count = 0
        non_empty = [
            ln for ln in values_text.splitlines()
            if ln.strip() and not ln.lstrip().startswith("#")
        ]
        for idx, ln in enumerate(non_empty):
            indent = len(ln) - len(ln.lstrip(" "))
            if ln.lstrip().startswith("- "):
                continue
            if ":" not in ln:
                continue
            after_colon = ln.split(":", 1)[1].strip()
            if after_colon and after_colon not in ("|", ">", "|-", ">-"):
                leaf_count += 1
            else:
                next_indent = -1
                if idx + 1 < len(non_empty):
                    next_indent = len(non_empty[idx + 1]) - len(non_empty[idx + 1].lstrip(" "))
                if next_indent <= indent:
                    leaf_count += 1
        self.assertEqual(leaf_count, 119, msg=f"expected 119 leaf keys in values.yaml, got {leaf_count}")

    def test_helm_max_snapshot_age_stockout_zero_and_agent_failed_ttl(self) -> None:
        # D1: validateMaxSnapshotAge fails closed on false, [], {} instead of Sprig `| default ""`
        # coercing falsy values to "", keeps null/""/0/"0"/"0s" valid, trims HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE,
        # and removes dead helper validateGCSProtocol.
        helpers_txt = (CHART_DIR / "templates" / "_helpers.tpl").read_text(encoding="utf-8")
        self.assertNotIn("validateGCSProtocol", helpers_txt)

        with tempfile.TemporaryDirectory() as tmpdir:
            for name, yaml_body in (
                ("false", "controller:\n  maxSnapshotAge: false\n"),
                ("empty-list", "controller:\n  maxSnapshotAge: []\n"),
                ("empty-map", "controller:\n  maxSnapshotAge: {}\n"),
            ):
                vf = pathlib.Path(tmpdir) / f"bad-{name}.yaml"
                vf.write_text(yaml_body, encoding="utf-8")
                res = helm_template("-f", str(vf))
                self.assertNotEqual(res.returncode, 0, msg=f"expected fail-closed for maxSnapshotAge={name}")
                # Also verify standalone agent-daemonset.yaml fails closed.
                res_agent = helm_template("-s", "templates/agent-daemonset.yaml", "-f", str(vf))
                self.assertNotEqual(res_agent.returncode, 0, msg=f"expected agent fail-closed for maxSnapshotAge={name}")

            # Valid unlimited forms: null, "", whitespace, 0, "0", "0s".
            for name, yaml_body, expect_emitted in (
                ("null", "controller:\n  maxSnapshotAge: null\n", None),
                ("empty", "controller:\n  maxSnapshotAge: \"\"\n", None),
                ("spaces", "controller:\n  maxSnapshotAge: \"   \"\n", None),
                ("int-zero", "controller:\n  maxSnapshotAge: 0\n", "0"),
                ("str-zero", "controller:\n  maxSnapshotAge: \"0\"\n", "0"),
                ("zero-sec", "controller:\n  maxSnapshotAge: \"0s\"\n", "0s"),
                ("padded-dur", "controller:\n  maxSnapshotAge: \" 4h \"\n", "4h"),
            ):
                vf = pathlib.Path(tmpdir) / f"ok-{name}.yaml"
                vf.write_text(yaml_body, encoding="utf-8")
                res = helm_template("-f", str(vf))
                self.assertEqual(res.returncode, 0, msg=f"maxSnapshotAge={name} failed: {res.stderr}")
                if expect_emitted is None:
                    self.assertNotIn("HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE", res.stdout)
                else:
                    self.assertGreaterEqual(
                        res.stdout.count(f'name: HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE\n          value: "{expect_emitted}"'),
                        2,
                        msg=f"expected trimmed HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE={expect_emitted!r} on controller & agent",
                    )

            # D2: controller.defaultCrossClusterStockoutEvictAfter=0 / false renders "0" / "false"
            # instead of Sprig `| default "10m"` silently reverting to "10m".
            zero_set = helm_template("--set", "controller.defaultCrossClusterStockoutEvictAfter=0")
            self.assertEqual(zero_set.returncode, 0, msg=zero_set.stderr)
            self.assertIn(
                'name: HIBERNAUT_DEFAULT_CROSS_CLUSTER_STOCKOUT_EVICT_AFTER\n          value: "0"',
                zero_set.stdout,
            )

            for name, yaml_body, want_val in (
                ("int-zero", "controller:\n  defaultCrossClusterStockoutEvictAfter: 0\n", "0"),
                ("bool-false", "controller:\n  defaultCrossClusterStockoutEvictAfter: false\n", "false"),
                ("padded", "controller:\n  defaultCrossClusterStockoutEvictAfter: \" 5m \"\n", "5m"),
                ("null", "controller:\n  defaultCrossClusterStockoutEvictAfter: null\n", "10m"),
                ("empty", "controller:\n  defaultCrossClusterStockoutEvictAfter: \"\"\n", "10m"),
            ):
                vf = pathlib.Path(tmpdir) / f"evict-{name}.yaml"
                vf.write_text(yaml_body, encoding="utf-8")
                res = helm_template("-f", str(vf))
                self.assertEqual(res.returncode, 0, msg=f"defaultCrossClusterStockoutEvictAfter={name} failed: {res.stderr}")
                self.assertIn(
                    f'name: HIBERNAUT_DEFAULT_CROSS_CLUSTER_STOCKOUT_EVICT_AFTER\n          value: "{want_val}"',
                    res.stdout,
                )

        # D3: HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS emitted on BOTH controller Deployment and agent DaemonSet
        # (including default 24, custom 48, and 0), and documented as (Controller & Agent) in docs/configuration.md.
        for extra_args, want_ttl in (
            ((), "24"),
            (("--set", "controller.failedSnapshotTTLHours=48"), "48"),
            (("--set", "controller.failedSnapshotTTLHours=0"), "0"),
        ):
            res = helm_template(*extra_args)
            self.assertEqual(res.returncode, 0, msg=res.stderr)
            self.assertGreaterEqual(
                res.stdout.count(f'name: HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS\n          value: "{want_ttl}"'),
                2,
                msg=f"expected HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS={want_ttl!r} on both controller and agent",
            )
            agent_only = helm_template("-s", "templates/agent-daemonset.yaml", *extra_args)
            self.assertEqual(agent_only.returncode, 0, msg=agent_only.stderr)
            self.assertIn(
                f'name: HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS\n          value: "{want_ttl}"',
                agent_only.stdout,
            )

        cfg_doc = (CHART_DIR.parents[2] / "docs" / "configuration.md").read_text(encoding="utf-8")
        self.assertIn("`HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS` (Controller & Agent)", cfg_doc)
        self.assertIn("`hibernaut.gke.io/snapshot-bucket`", cfg_doc)
        self.assertIn("to disable protection immediately", cfg_doc)

        arch_doc = (CHART_DIR.parents[2] / "docs" / "architecture.md").read_text(encoding="utf-8")
        self.assertIn("S3 / MinIO", arch_doc)
        self.assertIn("Zonal Rapid Storage XML API", arch_doc)

    def test_config_parity_and_validation_guards(self):
        # 3A: agent.minHostAvailableMiB=0 renders "0" instead of reverting to "4096".
        zero_min = helm_template("-s", "templates/agent-daemonset.yaml", "--set", "agent.minHostAvailableMiB=0")
        self.assertEqual(zero_min.returncode, 0, msg=zero_min.stderr)
        self.assertIn('name: HIBERNAUT_MIN_HOST_AVAILABLE_MIB\n          value: "0"', zero_min.stdout)

        with tempfile.TemporaryDirectory() as tmpdir:
            for name, yaml_body, want_val in (
                ("zero", "agent:\n  minHostAvailableMiB: 0\n", "0"),
                ("null", "agent:\n  minHostAvailableMiB: null\n", "4096"),
                ("empty", 'agent:\n  minHostAvailableMiB: ""\n', "4096"),
                ("custom", "agent:\n  minHostAvailableMiB: 8192\n", "8192"),
            ):
                vf = pathlib.Path(tmpdir) / f"minhost-{name}.yaml"
                vf.write_text(yaml_body, encoding="utf-8")
                res = helm_template("-s", "templates/agent-daemonset.yaml", "-f", str(vf))
                self.assertEqual(res.returncode, 0, msg=f"minHostAvailableMiB={name}: {res.stderr}")
                self.assertIn(f'name: HIBERNAUT_MIN_HOST_AVAILABLE_MIB\n          value: "{want_val}"', res.stdout)

            # 3B: controller.defaultCrossClusterStockoutEvictAfter rejects invalid values and accepts valid tokens/durations.
            for name, yaml_body in (
                ("bool-true", "controller:\n  defaultCrossClusterStockoutEvictAfter: true\n"),
                ("neg-dur", 'controller:\n  defaultCrossClusterStockoutEvictAfter: "-5m"\n'),
                ("bare-int", 'controller:\n  defaultCrossClusterStockoutEvictAfter: "10"\n'),
                ("yaml-int", "controller:\n  defaultCrossClusterStockoutEvictAfter: 10\n"),
                ("bogus", 'controller:\n  defaultCrossClusterStockoutEvictAfter: "bogus"\n'),
                ("list", "controller:\n  defaultCrossClusterStockoutEvictAfter: []\n"),
                ("map", "controller:\n  defaultCrossClusterStockoutEvictAfter: {}\n"),
                ("overflow", 'controller:\n  defaultCrossClusterStockoutEvictAfter: "3000000h"\n'),
                ("overflow-310digits", f'controller:\n  defaultCrossClusterStockoutEvictAfter: "{"9" * 310}h"\n'),
            ):
                vf = pathlib.Path(tmpdir) / f"evict-bad-{name}.yaml"
                vf.write_text(yaml_body, encoding="utf-8")
                res = helm_template("-f", str(vf))
                self.assertNotEqual(res.returncode, 0, msg=f"expected fail-closed for defaultCrossClusterStockoutEvictAfter={name}")

            for name, yaml_body, want_val in (
                ("none", 'controller:\n  defaultCrossClusterStockoutEvictAfter: "none"\n', "none"),
                ("off", 'controller:\n  defaultCrossClusterStockoutEvictAfter: "off"\n', "off"),
                ("disabled", 'controller:\n  defaultCrossClusterStockoutEvictAfter: "disabled"\n', "disabled"),
                ("zero-upper-S", 'controller:\n  defaultCrossClusterStockoutEvictAfter: "0S"\n', "0S"),
                ("zero-m", 'controller:\n  defaultCrossClusterStockoutEvictAfter: "0m"\n', "0m"),
                ("zero-h", 'controller:\n  defaultCrossClusterStockoutEvictAfter: "0h"\n', "0h"),
                ("zero-ms", 'controller:\n  defaultCrossClusterStockoutEvictAfter: "0ms"\n', "0ms"),
                ("dur-15m", 'controller:\n  defaultCrossClusterStockoutEvictAfter: "15m"\n', "15m"),
            ):
                vf = pathlib.Path(tmpdir) / f"evict-ok-{name}.yaml"
                vf.write_text(yaml_body, encoding="utf-8")
                res = helm_template("-f", str(vf))
                self.assertEqual(res.returncode, 0, msg=f"defaultCrossClusterStockoutEvictAfter={name}: {res.stderr}")
                self.assertIn(f'name: HIBERNAUT_DEFAULT_CROSS_CLUSTER_STOCKOUT_EVICT_AFTER\n          value: "{want_val}"', res.stdout)

            # 3C: controller.failedSnapshotTTLHours rejects invalid/non-finite/overflow values on BOTH controller and agent.
            for name, yaml_body in (
                ("neg-int", "controller:\n  failedSnapshotTTLHours: -1\n"),
                ("neg-float", "controller:\n  failedSnapshotTTLHours: -0.5\n"),
                ("bool-true", "controller:\n  failedSnapshotTTLHours: true\n"),
                ("bool-false", "controller:\n  failedSnapshotTTLHours: false\n"),
                ("list", "controller:\n  failedSnapshotTTLHours: []\n"),
                ("map", "controller:\n  failedSnapshotTTLHours: {}\n"),
                ("yaml-inf", "controller:\n  failedSnapshotTTLHours: .inf\n"),
                ("yaml-neginf", "controller:\n  failedSnapshotTTLHours: -.inf\n"),
                ("yaml-nan", "controller:\n  failedSnapshotTTLHours: .nan\n"),
                ("str-inf", 'controller:\n  failedSnapshotTTLHours: "+Inf"\n'),
                ("str-nan", 'controller:\n  failedSnapshotTTLHours: "NaN"\n'),
                ("overflow-sci", 'controller:\n  failedSnapshotTTLHours: "1e15"\n'),
                ("overflow-float64-sci", 'controller:\n  failedSnapshotTTLHours: "1e400"\n'),
                ("overflow-float64-frac-sci", 'controller:\n  failedSnapshotTTLHours: "0.1e400"\n'),
                ("overflow-float64-digits", f'controller:\n  failedSnapshotTTLHours: "{"9" * 310}"\n'),
                ("overflow-dur", 'controller:\n  failedSnapshotTTLHours: "3000000h"\n'),
                ("overflow-dur-310digits", f'controller:\n  failedSnapshotTTLHours: "{"9" * 310}h"\n'),
                ("bogus", 'controller:\n  failedSnapshotTTLHours: "bogus"\n'),
            ):
                vf = pathlib.Path(tmpdir) / f"ttl-bad-{name}.yaml"
                vf.write_text(yaml_body, encoding="utf-8")
                res_all = helm_template("-f", str(vf))
                self.assertNotEqual(res_all.returncode, 0, msg=f"expected fail-closed for failedSnapshotTTLHours={name}")
                res_agent = helm_template("-s", "templates/agent-daemonset.yaml", "-f", str(vf))
                self.assertNotEqual(res_agent.returncode, 0, msg=f"expected agent fail-closed for failedSnapshotTTLHours={name}")

            for name, yaml_body, want_val in (
                ("null", "controller:\n  failedSnapshotTTLHours: null\n", "24"),
                ("empty", 'controller:\n  failedSnapshotTTLHours: ""\n', "24"),
                ("zero", "controller:\n  failedSnapshotTTLHours: 0\n", "0"),
                ("half", "controller:\n  failedSnapshotTTLHours: 0.5\n", "0.5"),
                ("int-24", "controller:\n  failedSnapshotTTLHours: 24\n", "24"),
                ("int-48", "controller:\n  failedSnapshotTTLHours: 48\n", "48"),
                ("dur-0s", 'controller:\n  failedSnapshotTTLHours: "0s"\n', "0s"),
                ("dur-2h", 'controller:\n  failedSnapshotTTLHours: "2h"\n', "2h"),
            ):
                vf = pathlib.Path(tmpdir) / f"ttl-ok-{name}.yaml"
                vf.write_text(yaml_body, encoding="utf-8")
                res = helm_template("-f", str(vf))
                self.assertEqual(res.returncode, 0, msg=f"failedSnapshotTTLHours={name}: {res.stderr}")
                self.assertGreaterEqual(
                    res.stdout.count(f'name: HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS\n          value: "{want_val}"'),
                    2,
                    msg=f"expected HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS={want_val!r} on both controller and agent",
                )

            # 3C: computeClasses.forceRender=null defaults to false (skips ComputeClasses under S3).
            vf_fr = pathlib.Path(tmpdir) / "force-render-null.yaml"
            vf_fr.write_text(
                "storage:\n  provider: s3\n  s3:\n    bucket: test-s3-bkt\n    credentialsSecretRef:\n      name: s3-creds\ncomputeClasses:\n  enabled: true\n  forceRender: null\n",
                encoding="utf-8",
            )
            res_fr = helm_template("-f", str(vf_fr))
            self.assertEqual(res_fr.returncode, 0, msg=f"computeClasses.forceRender=null failed: {res_fr.stderr}")
            self.assertNotIn("kind: ComputeClass", res_fr.stdout)

            # 3C: parseDurationMs caps durations exceeding Go time.Duration max on maxSnapshotAge too.
            for ov_name, ov_val in (("3000000h", "3000000h"), ("310digits", "9" * 310 + "h")):
                vf_ov = pathlib.Path(tmpdir) / f"max-age-overflow-{ov_name}.yaml"
                vf_ov.write_text(f'controller:\n  maxSnapshotAge: "{ov_val}"\n', encoding="utf-8")
                res_ov = helm_template("-f", str(vf_ov))
                self.assertNotEqual(res_ov.returncode, 0, msg=f"expected maxSnapshotAge={ov_name} to fail closed on Go time.Duration max")

    def test_default_webhook_name_sorts_after_kueue(self) -> None:
        res = helm_template()
        self.assertEqual(res.returncode, 0, msg=f"default helm template failed: {res.stderr}")
        self.assertIn("kind: MutatingWebhookConfiguration\nmetadata:\n  name: z-hibernaut-webhook\n", res.stdout)
        self.assertIn('resourceNames: ["z-hibernaut-webhook"]', res.stdout)
        self.assertIn('name: WEBHOOK_NAME\n          value: "z-hibernaut-webhook"', res.stdout)
        self.assertGreater("z-hibernaut-webhook", "kueue-mutating-webhook-configuration")

    def test_values_schema_typo_rejection_and_compatibility(self) -> None:
        # 1. Unknown key typos must be rejected by values.schema.json (asserting only the
        # property name so assertions stay portable across Helm 3.14 and 3.21 error wording).
        typo_cases = [
            ("controler.replicas=3", "controler"),
            ("gcs.bukcet=example-snapshots-bucket", "bukcet"),
            ("nameOverrid=custom-hibernaut", "nameOverrid"),
            ("computeClasses.classOverrides.hibernaut-spot-h200.gvnc=false", "gvnc"),
            ("agent.ephemeralStaging.sizelimit=10Gi", "sizelimit"),
            ("storage.s3.credentialSecretRef.name=creds", "credentialSecretRef"),
            ("computeClasses.hibernaut-flex-start-l4.gvnic=false", "hibernaut-flex-start-l4"),
        ]
        for expr, expected_prop in typo_cases:
            with self.subTest(typo=expr):
                res = helm_template("--set", expr)
                self.assertNotEqual(
                    res.returncode,
                    0,
                    msg=f"expected values.schema.json to reject typo {expr}, but render succeeded",
                )
                self.assertIn(expected_prop, res.stderr)

        # computeClasses.zones must reject non-array scalars (toYaml expects a list).
        bad_zones = helm_template("--set", "computeClasses.zones=us-central1-a")
        self.assertNotEqual(bad_zones.returncode, 0, msg="expected computeClasses.zones scalar to fail")

        # 2. Hidden override keys, case-insensitive S3, string gcs.allowedBuckets, and all example values files succeed.
        compat_cases = [
            ("--set", "nameOverride=custom-hibernaut"),
            ("--set", "computeClasses.imageStreaming=true"),
            ("--set", "computeClasses.overrides.hibernaut-spot-h200.gvnic=false"),
            ("--set", "computeClasses.hibernaut-spot-h200.gvnic=false"),
            ("--set", "gcs.allowedBuckets=peer-a"),
            ("--set", "image.tag=20261202"),
            ("--set", "gcs.prefix=2024"),
            ("--set", "agent.ephemeralStaging.sizeLimit=1000000"),
        ]
        for args in compat_cases:
            with self.subTest(compat=args):
                ok = helm_template(*args)
                self.assertEqual(ok.returncode, 0, msg=f"compat case {args} failed: {ok.stderr}")

        s3_upper = subprocess.run(
            [
                HELM_BIN,
                "template",
                "gke-hibernaut",
                str(CHART_DIR),
                "--namespace",
                "hibernaut-system",
                "--set",
                "image.repository=example.pkg.dev/project/repo/gke-hibernaut",
                "--set",
                f"image.digest={DUMMY_DIGEST}",
                "--set",
                "storage.provider=S3",
                "--set",
                "storage.s3.endpoint=https://s3.example.com",
                "--set",
                "storage.s3.bucket=test-s3-bucket",
                "--set",
                "storage.s3.credentialsSecretRef.name=s3-creds",
            ],
            capture_output=True,
            text=True,
            env=_clean_env(),
            check=False,
        )
        self.assertEqual(s3_upper.returncode, 0, msg=f"case-insensitive storage.provider=S3 failed: {s3_upper.stderr}")
        self.assertIn('name: HIBERNAUT_STORAGE_PROVIDER\n          value: "s3"', s3_upper.stdout)

        examples_dir = REPO_ROOT / "examples"
        example_values = sorted(examples_dir.glob("*values*.yaml"))
        self.assertEqual(len(example_values), 3, msg=f"expected 3 examples/*values*.yaml files, got {example_values}")
        for vf in example_values:
            with self.subTest(example=vf.name):
                res = subprocess.run(
                    [
                        HELM_BIN,
                        "lint",
                        "--strict",
                        "-f",
                        str(vf),
                        "--set",
                        "image.repository=example.pkg.dev/project/repo/gke-hibernaut",
                        "--set",
                        f"image.digest={DUMMY_DIGEST}",
                        str(CHART_DIR),
                    ],
                    capture_output=True,
                    text=True,
                    env=_clean_env(),
                    check=False,
                )
                self.assertEqual(res.returncode, 0, msg=f"helm lint failed for {vf.name}: {res.stdout}\n{res.stderr}")

    def test_controller_rollout_strategy_and_flex_start_grace_period(self) -> None:
        # 1. Controller Deployment renders RollingUpdate maxSurge=0, maxUnavailable=1 when replicas >= 2,
        # and omits the strategy override when replicas == 1.
        for rep_args, want_strategy in (
            ((), True),
            (("--set", "controller.replicas=3"), True),
            (("--set", "controller.replicas=1"), False),
        ):
            with self.subTest(rep_args=rep_args):
                res = helm_template("-s", "templates/controller.yaml", *rep_args)
                self.assertEqual(res.returncode, 0, msg=res.stderr)
                expected_block = (
                    "  strategy:\n"
                    "    type: RollingUpdate\n"
                    "    rollingUpdate:\n"
                    "      maxSurge: 0\n"
                    "      maxUnavailable: 1\n"
                )
                if want_strategy:
                    self.assertIn(expected_block, res.stdout)
                else:
                    self.assertNotIn("strategy:", res.stdout)

        # 2. Flex-Start ComputeClasses must omit shutdownGracePeriodSeconds (GKE rejects it on non-Spot),
        # while Spot ComputeClasses preserve it. Verify both without zones and with explicit zones.
        for extra_args, expect_flex_zones in (
            (("--set", "computeClasses.flexStartClasses=true"), False),
            (
                (
                    "--set",
                    "computeClasses.flexStartClasses=true",
                    "--set",
                    "computeClasses.zones={us-central1-a,us-central1-b}",
                ),
                True,
            ),
        ):
            with self.subTest(extra_args=extra_args):
                res = helm_template("-s", "templates/computeclass.yaml", *extra_args)
                self.assertEqual(res.returncode, 0, msg=res.stderr)
                docs = [d for d in res.stdout.split("\n---\n") if "kind: ComputeClass" in d]
                spot_docs = [d for d in docs if "name: hibernaut-spot-" in d]
                flex_docs = [d for d in docs if "name: hibernaut-flex-start-" in d]
                self.assertEqual(len(spot_docs), 9, msg=f"expected 9 Spot ComputeClasses, got {len(spot_docs)}")
                self.assertEqual(len(flex_docs), 9, msg=f"expected 9 Flex-Start ComputeClasses, got {len(flex_docs)}")
                for doc in spot_docs:
                    self.assertIn("shutdownGracePeriodSeconds: 120", doc)
                    self.assertIn("shutdownGracePeriodCriticalPodsSeconds: 5", doc)
                for doc in flex_docs:
                    self.assertNotIn("shutdownGracePeriodSeconds", doc)
                    self.assertNotIn("shutdownGracePeriodCriticalPodsSeconds", doc)
                    self.assertNotIn("nodeSystemConfig:", doc)
                    if expect_flex_zones:
                        self.assertIn("priorityDefaults:", doc)
                        self.assertIn("us-central1-a", doc)
                    else:
                        self.assertNotIn("priorityDefaults:", doc)

        # 3. Mixed Spot+Flex-Start ComputeClasses (computeClasses.flexStartFallback=true) must omit
        # priorityDefaults.nodeSystemConfig, attach shutdownGracePeriodSeconds per-priority on every
        # spot: true rule, and emit zero shutdownGracePeriodSeconds on every flexStart.enabled: true rule.
        for extra_args, expect_zones in (
            (("--set", "computeClasses.flexStartFallback=true"), False),
            (
                (
                    "--set",
                    "computeClasses.flexStartFallback=true",
                    "--set",
                    "computeClasses.zones={us-central1-a,us-central1-b}",
                ),
                True,
            ),
        ):
            with self.subTest(mixed_args=extra_args):
                res = helm_template("-s", "templates/computeclass.yaml", *extra_args)
                self.assertEqual(res.returncode, 0, msg=res.stderr)
                spot_docs = [
                    d for d in res.stdout.split("\n---\n")
                    if "kind: ComputeClass" in d and "name: hibernaut-spot-" in d
                ]
                self.assertEqual(len(spot_docs), 9, msg=f"expected 9 mixed Spot ComputeClasses, got {len(spot_docs)}")
                for doc in spot_docs:
                    header, priorities_body = doc.split("\n  priorities:\n", 1)
                    self.assertNotIn("nodeSystemConfig:", header)
                    self.assertNotIn("shutdownGracePeriodSeconds", header)
                    self.assertNotIn("shutdownGracePeriodCriticalPodsSeconds", header)
                    if expect_zones:
                        self.assertIn("priorityDefaults:", header)
                        self.assertIn("us-central1-a", header)
                    else:
                        self.assertNotIn("priorityDefaults:", header)

                    priorities_section = priorities_body.split("\n  whenUnsatisfiable:", 1)[0]
                    rules = [r for r in ("\n" + priorities_section).split("\n  - machineType: ") if r.strip()]
                    spot_rules = [r for r in rules if "\n    spot: true\n" in r]
                    flex_rules = [r for r in rules if "\n    flexStart:\n      enabled: true\n" in r]
                    self.assertGreater(len(spot_rules), 0)
                    self.assertEqual(len(spot_rules), len(flex_rules))
                    self.assertEqual(len(spot_rules) + len(flex_rules), len(rules))
                    for sr in spot_rules:
                        self.assertIn("nodeSystemConfig:\n      kubeletConfig:\n        shutdownGracePeriodSeconds: 120", sr)
                        self.assertIn("shutdownGracePeriodCriticalPodsSeconds: 5", sr)
                    for fr in flex_rules:
                        self.assertNotIn("nodeSystemConfig:", fr)
                        self.assertNotIn("shutdownGracePeriodSeconds", fr)
                        self.assertNotIn("shutdownGracePeriodCriticalPodsSeconds", fr)

    def test_cpu_agent_daemonset_selector_skip_guards_podmonitoring_and_notes(self) -> None:
        def parse_docs(raw_yaml: str) -> dict[str, dict]:
            parsed: dict[str, dict] = {}
            for doc in yaml.safe_load_all(raw_yaml):
                if not isinstance(doc, dict):
                    continue
                kind = doc.get("kind", "")
                name = (doc.get("metadata") or {}).get("name", "")
                if kind and name:
                    parsed[f"{kind}/{name}"] = doc
            return parsed

        def env_map(container: dict) -> dict[str, str]:
            out: dict[str, str] = {}
            for item in container.get("env") or []:
                if isinstance(item, dict) and "name" in item and "value" in item:
                    out[item["name"]] = str(item["value"])
            return out

        # 1. Default render: DaemonSet/hibernaut-agent-cpu renders alongside hibernaut-agent
        # with disjoint selector, identical image/digest, zero NVIDIA mounts/envs, and
        # HIBERNAUT_CPU_AGENT_NODE_SELECTOR matching nodeSelector.
        default_res = helm_template("--set", "metrics.podMonitoring.enabled=true", "--set", "metrics.podMonitoring.interval=15s")
        self.assertEqual(default_res.returncode, 0, msg=default_res.stderr)
        docs = parse_docs(default_res.stdout)
        self.assertIn("DaemonSet/hibernaut-agent", docs)
        self.assertIn("DaemonSet/hibernaut-agent-cpu", docs)
        self.assertIn("Deployment/hibernaut-controller", docs)
        self.assertIn("PodMonitoring/hibernaut-controller-metrics", docs)
        self.assertIn("PodMonitoring/hibernaut-agent-metrics", docs)
        self.assertIn("PodMonitoring/hibernaut-agent-cpu-metrics", docs)

        gpu_ds = docs["DaemonSet/hibernaut-agent"]
        cpu_ds = docs["DaemonSet/hibernaut-agent-cpu"]
        ctrl_dep = docs["Deployment/hibernaut-controller"]

        self.assertEqual(cpu_ds["metadata"]["labels"]["app"], "hibernaut-agent-cpu")
        self.assertEqual(cpu_ds["spec"]["selector"]["matchLabels"], {"app": "hibernaut-agent-cpu"})
        self.assertEqual(cpu_ds["spec"]["template"]["metadata"]["labels"]["app"], "hibernaut-agent-cpu")

        cpu_pod_spec = cpu_ds["spec"]["template"]["spec"]
        gpu_pod_spec = gpu_ds["spec"]["template"]["spec"]
        self.assertEqual(cpu_pod_spec["serviceAccountName"], "hibernaut-agent-sa")
        self.assertEqual(cpu_pod_spec["priorityClassName"], "system-node-critical")
        self.assertTrue(cpu_pod_spec["hostPID"])
        self.assertTrue(cpu_pod_spec["hostNetwork"])
        self.assertEqual(cpu_pod_spec["nodeSelector"], {"hibernaut-enabled": "true"})

        # Exact 5-expression non-GPU/non-TPU amd64/linux nodeAffinity.
        terms = cpu_pod_spec["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]["nodeSelectorTerms"]
        self.assertEqual(len(terms), 1)
        exprs = {e["key"]: (e["operator"], e.get("values")) for e in terms[0]["matchExpressions"]}
        self.assertEqual(
            exprs,
            {
                "cloud.google.com/gke-accelerator": ("DoesNotExist", None),
                "nvidia.com/gpu.present": ("NotIn", ["true"]),
                "cloud.google.com/gke-tpu-accelerator": ("DoesNotExist", None),
                "kubernetes.io/arch": ("In", ["amd64"]),
                "kubernetes.io/os": ("In", ["linux"]),
            },
        )
        for tol in cpu_pod_spec.get("tolerations") or []:
            self.assertNotEqual(tol.get("key"), "nvidia.com/gpu")

        cpu_ctr = cpu_pod_spec["containers"][0]
        gpu_ctr = gpu_pod_spec["containers"][0]
        self.assertEqual(cpu_ctr["image"], gpu_ctr["image"])
        cpu_envs = env_map(cpu_ctr)
        gpu_envs = env_map(gpu_ctr)
        ctrl_envs = env_map(ctrl_dep["spec"]["template"]["spec"]["containers"][0])

        self.assertEqual(cpu_envs.get("HIBERNAUT_NODE_CLASS"), "cpu")
        self.assertNotIn("HIBERNAUT_NODE_CLASS", gpu_envs)
        self.assertEqual(json.loads(ctrl_envs["HIBERNAUT_CPU_AGENT_NODE_SELECTOR"]), {"hibernaut-enabled": "true"})
        self.assertNotIn("LD_LIBRARY_PATH", cpu_envs)
        self.assertNotIn("HIBERNAUT_PAUSE_NVML_COLLECTORS", cpu_envs)
        self.assertNotIn("HIBERNAUT_CUDA_CHECKPOINT_CONCURRENCY", cpu_envs)
        self.assertNotIn("/usr/local/nvidia", cpu_envs.get("PATH", ""))

        # Zero NVIDIA hostPath volumes or volumeMounts.
        for vm in cpu_ctr["volumeMounts"]:
            self.assertNotEqual(vm["name"], "nvidia-install-dir-host")
            self.assertNotIn("/usr/local/nvidia", vm["mountPath"])
        for vol in cpu_pod_spec["volumes"]:
            self.assertNotEqual(vol["name"], "nvidia-install-dir-host")
            if "hostPath" in vol:
                self.assertNotIn("nvidia", vol["hostPath"].get("path", ""))

        # Smaller requests than GPU agent and no limits.memory (cgroup v2 tmpfs safety).
        self.assertEqual(cpu_ctr["resources"]["requests"], {"cpu": "100m", "memory": "256Mi"})
        self.assertNotIn("limits", cpu_ctr["resources"])

        # PodMonitoring/hibernaut-agent-cpu-metrics assertions.
        cpu_pm = docs["PodMonitoring/hibernaut-agent-cpu-metrics"]
        self.assertEqual(cpu_pm["spec"]["selector"]["matchLabels"], {"app": "hibernaut-agent-cpu"})
        self.assertEqual(cpu_pm["spec"]["endpoints"], [{"port": "metrics", "interval": "15s", "path": "/metrics"}])

        # 2. Custom agent.nodeSelector AND-composes with hibernaut-enabled="true" and
        # YAML bool true from --set agent.nodeSelector.hibernaut-enabled=true works cleanly.
        for label_case, extra_args, want_sel in (
            ("custom-team", ("--set", "agent.nodeSelector.team=ml"), {"hibernaut-enabled": "true", "team": "ml"}),
            ("yaml-bool-true", ("--set", "agent.nodeSelector.hibernaut-enabled=true"), {"hibernaut-enabled": "true"}),
            (
                "yaml-bool-true-and-team",
                ("--set", "agent.nodeSelector.hibernaut-enabled=true", "--set", "agent.nodeSelector.team=ml"),
                {"hibernaut-enabled": "true", "team": "ml"},
            ),
        ):
            with self.subTest(label_case=label_case):
                res = helm_template(*extra_args)
                self.assertEqual(res.returncode, 0, msg=res.stderr)
                c_docs = parse_docs(res.stdout)
                self.assertIn("DaemonSet/hibernaut-agent-cpu", c_docs)
                self.assertEqual(c_docs["DaemonSet/hibernaut-agent-cpu"]["spec"]["template"]["spec"]["nodeSelector"], want_sel)
                c_ctrl_envs = env_map(c_docs["Deployment/hibernaut-controller"]["spec"]["template"]["spec"]["containers"][0])
                self.assertEqual(json.loads(c_ctrl_envs["HIBERNAUT_CPU_AGENT_NODE_SELECTOR"]), want_sel)

        # 3. Skip guards: gpuNodesOnly=false or hibernaut-enabled != "true" skip CPU DS,
        # omit HIBERNAUT_CPU_AGENT_NODE_SELECTOR, and omit PodMonitoring/hibernaut-agent-cpu-metrics.
        for skip_case, extra_args in (
            ("gpuNodesOnly=false", ("--set", "agent.gpuNodesOnly=false", "--set", "metrics.podMonitoring.enabled=true")),
            ("hibernaut-enabled=yes", ("--set-string", "agent.nodeSelector.hibernaut-enabled=yes", "--set", "metrics.podMonitoring.enabled=true")),
            ("hibernaut-enabled=false", ("--set", "agent.nodeSelector.hibernaut-enabled=false", "--set", "metrics.podMonitoring.enabled=true")),
        ):
            with self.subTest(skip_case=skip_case):
                res = helm_template(*extra_args)
                self.assertEqual(res.returncode, 0, msg=res.stderr)
                s_docs = parse_docs(res.stdout)
                self.assertNotIn("DaemonSet/hibernaut-agent-cpu", s_docs)
                self.assertIn("DaemonSet/hibernaut-agent", s_docs)
                self.assertNotIn("PodMonitoring/hibernaut-agent-cpu-metrics", s_docs)
                self.assertIn("PodMonitoring/hibernaut-agent-metrics", s_docs)
                s_ctrl_envs = env_map(s_docs["Deployment/hibernaut-controller"]["spec"]["template"]["spec"]["containers"][0])
                self.assertNotIn("HIBERNAUT_CPU_AGENT_NODE_SELECTOR", s_ctrl_envs)

        # 4. validateExtraEnv blocks HIBERNAUT_NODE_CLASS and HIBERNAUT_CPU_AGENT_NODE_SELECTOR.
        for bad_scope, bad_env in (
            ("agent", "HIBERNAUT_NODE_CLASS"),
            ("controller", "HIBERNAUT_CPU_AGENT_NODE_SELECTOR"),
        ):
            with self.subTest(bad_scope=bad_scope, bad_env=bad_env):
                bad = helm_template(
                    "--set", f"{bad_scope}.extraEnv[0].name={bad_env}",
                    "--set", f"{bad_scope}.extraEnv[0].value=override",
                )
                self.assertNotEqual(bad.returncode, 0)
                self.assertIn(bad_env, bad.stderr)

        # 5. NOTES.txt warnings when skipped and upgrade note when enabled.
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_chart = pathlib.Path(tmpdir) / "chart"
            shutil.copytree(CHART_DIR, tmp_chart)
            notes_raw = (tmp_chart / "templates" / "NOTES.txt").read_text(encoding="utf-8")
            (tmp_chart / "templates" / "_notes_test.tpl").write_text(
                '{{- define "notes_test" -}}\n' + notes_raw + '\n{{- end -}}\n',
                encoding="utf-8",
            )
            (tmp_chart / "templates" / "notes-render.yaml").write_text(
                'apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: notes-render\ndata:\n  notes: |\n{{ include "notes_test" . | indent 4 }}\n',
                encoding="utf-8",
            )

            def render_notes(*args: str) -> str:
                r = subprocess.run(
                    [
                        HELM_BIN,
                        "template",
                        "gke-hibernaut",
                        str(tmp_chart),
                        "--show-only",
                        "templates/notes-render.yaml",
                        "--namespace",
                        "hibernaut-system",
                        "--set",
                        "image.repository=example.pkg.dev/project/repo/gke-hibernaut",
                        "--set",
                        f"image.digest={DUMMY_DIGEST}",
                        "--set",
                        "gcs.bucket=example-snapshots-bucket",
                        *args,
                    ],
                    capture_output=True,
                    text=True,
                    env=_clean_env(),
                    check=False,
                )
                self.assertEqual(r.returncode, 0, msg=r.stderr)
                return r.stdout

            default_notes = render_notes()
            self.assertIn("CPU-ONLY UPGRADE NOTE", default_notes)
            self.assertIn("pre-existing CPU node pool", default_notes)
            self.assertIn("hibernaut-enabled=true", default_notes)
            self.assertNotIn("hibernaut-agent-cpu DaemonSet was skipped", default_notes)

            bool_notes = render_notes("--set", "agent.nodeSelector.hibernaut-enabled=true")
            self.assertIn("CPU-ONLY UPGRADE NOTE", bool_notes)
            self.assertNotIn("hibernaut-agent-cpu DaemonSet was skipped", bool_notes)

            skip_gpu_notes = render_notes("--set", "agent.gpuNodesOnly=false")
            self.assertIn("WARNING: hibernaut-agent-cpu DaemonSet was skipped because agent.gpuNodesOnly=false", skip_gpu_notes)

            skip_conflict_notes = render_notes("--set-string", "agent.nodeSelector.hibernaut-enabled=yes")
            self.assertIn("WARNING: hibernaut-agent-cpu DaemonSet was skipped because agent.nodeSelector sets", skip_conflict_notes)
            self.assertIn('hibernaut-enabled="yes"', skip_conflict_notes)

    def test_basic_install_byte_identical_and_multizone_bucket_routing_validation(self) -> None:
        # 1. Automated Helm byte-identical basic-install snapshot test:
        #    (a) Compare rendered default single-cluster GPU templates directly against frozen
        #        v0.2.0 golden renders from git commit 726d22f (normalizing Chart.Version,
        #        AppVersion, and image.tag so version bumps do not churn goldens).
        #    (b) Confirm omitted vs explicit {} / [] / null produce 100% byte-identical output
        #        with zero new GCS_BUCKETS_BY_ZONE / GCS_RETIRED_BUCKETS env vars.
        base_templates = (
            "templates/controller.yaml",
            "templates/agent-daemonset.yaml",
            "templates/agent-cpu-daemonset.yaml",
            "templates/rbac.yaml",
            "templates/computeclass.yaml",
        )
        golden_dir = REPO_ROOT / "hack" / "testdata" / "basic-install-v0.2.0"
        cur_ver = (REPO_ROOT / "VERSION").read_text(encoding="utf-8").strip()
        cur_tag = f"v{cur_ver}"

        def normalize_version(rendered: str) -> str:
            rendered = rendered.replace(
                f"helm.sh/chart: gke-hibernaut-{cur_ver.replace('+', '_')}",
                "helm.sh/chart: gke-hibernaut-__CHART_VERSION__",
            )
            rendered = rendered.replace(
                f'app.kubernetes.io/version: "{cur_tag}"',
                'app.kubernetes.io/version: "__IMAGE_TAG__"',
            )
            rendered = rendered.replace(
                f"example.pkg.dev/project/repo/gke-hibernaut:{cur_tag}@{DUMMY_DIGEST}",
                f"example.pkg.dev/project/repo/gke-hibernaut:__IMAGE_TAG__@{DUMMY_DIGEST}",
            )
            return rendered

        with tempfile.TemporaryDirectory() as tmpdir:
            explicit_empty = pathlib.Path(tmpdir) / "explicit-empty.yaml"
            explicit_empty.write_text("gcs:\n  bucketsByZone: {}\n  retiredBuckets: []\n", encoding="utf-8")
            explicit_null = pathlib.Path(tmpdir) / "explicit-null.yaml"
            explicit_null.write_text("gcs:\n  bucketsByZone: null\n  retiredBuckets: null\n", encoding="utf-8")

            for tmpl in base_templates:
                with self.subTest(byte_identical_template=tmpl):
                    r_default = helm_template("-s", tmpl)
                    r_empty = helm_template("-s", tmpl, "-f", str(explicit_empty))
                    r_null = helm_template("-s", tmpl, "-f", str(explicit_null))
                    self.assertEqual(r_default.returncode, 0, msg=r_default.stderr)
                    self.assertEqual(r_empty.returncode, 0, msg=r_empty.stderr)
                    self.assertEqual(r_null.returncode, 0, msg=r_null.stderr)
                    golden_path = golden_dir / pathlib.Path(tmpl).name
                    self.assertTrue(golden_path.is_file(), msg=f"missing frozen v0.2.0 golden snapshot {golden_path}")
                    expected_text = golden_path.read_text(encoding="utf-8")
                    if tmpl == "templates/rbac.yaml":
                        # v0.2.1 adds strictly read-only apps deployments/replicasets rules to controller and agent ClusterRoles.
                        ctrl_anchor = '- apiGroups: ["apps"]\n  resources: ["statefulsets"]\n  verbs: ["get", "list", "watch"]\n'
                        agent_anchor = '- apiGroups: ["apps"]\n  resources: ["statefulsets"]\n  verbs: ["get"]\n'
                        deploy_rule = '- apiGroups: ["apps"]\n  resources: ["deployments", "replicasets"]\n  verbs: ["get", "list", "watch"]\n'
                        self.assertEqual(expected_text.count(ctrl_anchor), 1)
                        self.assertEqual(expected_text.count(agent_anchor), 1)
                        expected_text = expected_text.replace(ctrl_anchor, ctrl_anchor + deploy_rule, 1)
                        expected_text = expected_text.replace(agent_anchor, agent_anchor + deploy_rule, 1)
                    self.assertEqual(
                        normalize_version(r_default.stdout),
                        expected_text,
                        msg=f"{tmpl} drifted from frozen v0.2.0 basic-install golden snapshot {golden_path}",
                    )
                    self.assertEqual(r_default.stdout, r_empty.stdout, msg=f"{tmpl} differed between omitted and empty values")
                    self.assertEqual(r_default.stdout, r_null.stdout, msg=f"{tmpl} differed between omitted and null values")
                    self.assertNotIn("GCS_BUCKETS_BY_ZONE", r_default.stdout)
                    self.assertNotIn("GCS_RETIRED_BUCKETS", r_default.stdout)

            # 2. Valid single-region multi-zone routing (including GCE AI zone us-central1-ai1a)
            #    + retiredBuckets renders deterministically sorted env vars on controller, GPU agent,
            #    and CPU agent DaemonSets.
            valid_multi = pathlib.Path(tmpdir) / "valid-multizone.yaml"
            valid_multi.write_text(
                "gcs:\n"
                "  bucket: primary-state-bkt\n"
                "  localBucket: local-fallback-bkt\n"
                "  allowedBuckets:\n"
                "    - peer-ro-bkt\n"
                "  bucketsByZone:\n"
                "    us-central1-b: zonal-uc1b-bkt\n"
                "    us-central1-a: zonal-uc1a-bkt\n"
                "    us-central1-ai1a: zonal-uc1ai1a-bkt\n"
                "  retiredBuckets:\n"
                "    - old-zonal-bkt\n",
                encoding="utf-8",
            )
            r_valid = helm_template("-f", str(valid_multi))
            self.assertEqual(r_valid.returncode, 0, msg=r_valid.stderr)
            want_by_zone = 'name: GCS_BUCKETS_BY_ZONE\n          value: "us-central1-a=zonal-uc1a-bkt,us-central1-ai1a=zonal-uc1ai1a-bkt,us-central1-b=zonal-uc1b-bkt"'
            want_retired = 'name: GCS_RETIRED_BUCKETS\n          value: "old-zonal-bkt"'
            self.assertEqual(r_valid.stdout.count(want_by_zone), 3, msg="expected GCS_BUCKETS_BY_ZONE on controller, GPU agent, and CPU agent")
            self.assertEqual(r_valid.stdout.count(want_retired), 3, msg="expected GCS_RETIRED_BUCKETS on controller, GPU agent, and CPU agent")

            # 3. VAP allows controller-stamped hibernaut.gke.io/upload-bucket on injected Pods only.
            vap_res = helm_template("-s", "templates/validatingadmissionpolicy.yaml")
            self.assertEqual(vap_res.returncode, 0, msg=vap_res.stderr)
            self.assertEqual(
                vap_res.stdout.count('"hibernaut.gke.io/upload-bucket"'),
                1,
                msg="hibernaut.gke.io/upload-bucket must appear ONLY in the injected Pod CREATE allowlist",
            )

            # 4. Strict negative validation cases must fail render cleanly.
            bad_cases = [
                ("invalid-zone-region-only", "gcs:\n  bucketsByZone:\n    us-central1: zonal-bkt\n"),
                ("invalid-zone-uppercase", "gcs:\n  bucketsByZone:\n    US-CENTRAL1-A: zonal-bkt\n"),
                ("invalid-zone-ai-missing-suffix", "gcs:\n  bucketsByZone:\n    us-central1-ai: zonal-bkt\n"),
                ("multi-region-byzone", "gcs:\n  bucketsByZone:\n    us-central1-a: zonal-us-bkt\n    europe-west4-b: zonal-eu-bkt\n"),
                ("invalid-bucket-uri", "gcs:\n  bucketsByZone:\n    us-central1-a: gs://zonal-bkt\n"),
                ("invalid-bucket-dots", "gcs:\n  bucketsByZone:\n    us-central1-a: bad..bucket\n"),
                ("invalid-retired-bucket", "gcs:\n  retiredBuckets:\n    - UPPER_BAD\n"),
                (
                    "byzone-overlaps-allowed",
                    "gcs:\n  allowedBuckets:\n    - shared-bkt\n  bucketsByZone:\n    us-central1-a: shared-bkt\n",
                ),
                (
                    "retired-overlaps-allowed",
                    "gcs:\n  allowedBuckets:\n    - peer-ro-bkt\n  retiredBuckets:\n    - peer-ro-bkt\n",
                ),
                (
                    "retired-overlaps-primary",
                    "gcs:\n  retiredBuckets:\n    - example-snapshots-bucket\n",
                ),
                (
                    "retired-overlaps-local",
                    "gcs:\n  localBucket: local-bkt\n  retiredBuckets:\n    - local-bkt\n",
                ),
                (
                    "retired-overlaps-byzone",
                    "gcs:\n  bucketsByZone:\n    us-central1-a: zonal-bkt\n  retiredBuckets:\n    - zonal-bkt\n",
                ),
                (
                    "s3-with-byzone",
                    "storage:\n  provider: s3\n  s3:\n    bucket: s3-bkt\n    credentialsSecretRef:\n      name: s3-creds\ngcs:\n  bucketsByZone:\n    us-central1-a: zonal-bkt\n",
                ),
                (
                    "s3-with-retired",
                    "storage:\n  provider: s3\n  s3:\n    bucket: s3-bkt\n    credentialsSecretRef:\n      name: s3-creds\ngcs:\n  retiredBuckets:\n    - old-bkt\n",
                ),
            ]
            for name, yaml_body in bad_cases:
                with self.subTest(bad_case=name):
                    vf = pathlib.Path(tmpdir) / f"bad-{name}.yaml"
                    vf.write_text(yaml_body, encoding="utf-8")
                    res = helm_template("-f", str(vf))
                    self.assertNotEqual(res.returncode, 0, msg=f"expected chart render failure for {name}")

        # 5. extraEnv rejects reserved GCS_BUCKETS_BY_ZONE and GCS_RETIRED_BUCKETS on both controller and agent.
        for scope in ("controller", "agent"):
            for env_name in ("GCS_BUCKETS_BY_ZONE", "GCS_RETIRED_BUCKETS"):
                with self.subTest(scope=scope, reserved_env=env_name):
                    bad = helm_template(
                        "--set", f"{scope}.extraEnv[0].name={env_name}",
                        "--set", f"{scope}.extraEnv[0].value=override",
                    )
                    self.assertNotEqual(bad.returncode, 0)
                    self.assertIn(env_name, bad.stderr)

    def test_flex_start_recycle_lead_seconds(self) -> None:
        # Default 3600 applies only to opt-in Flex-Start priorities, never to Spot priorities,
        # and never emits shutdownGracePeriodSeconds / nodeSystemConfig on Flex priorities.
        r_spot = helm_template("-s", "templates/computeclass.yaml")
        self.assertEqual(r_spot.returncode, 0, msg=r_spot.stderr)
        self.assertNotIn("nodeRecycling", r_spot.stdout)
        self.assertNotIn("leadTimeSeconds", r_spot.stdout)

        for flag in ("computeClasses.flexStartClasses=true", "computeClasses.flexStartFallback=true"):
            with self.subTest(mode=flag, case="default-3600"):
                r_def = helm_template("-s", "templates/computeclass.yaml", "--set", flag)
                self.assertEqual(r_def.returncode, 0, msg=r_def.stderr)
                self.assertIn("nodeRecycling:\n        leadTimeSeconds: 3600\n", r_def.stdout)
                self._assert_no_shutdown_grace_on_flex_rules(r_def.stdout)
            with self.subTest(mode=flag, case="zero-disables"):
                r_zero = helm_template(
                    "-s", "templates/computeclass.yaml",
                    "--set", flag,
                    "--set", "computeClasses.flexStartRecycleLeadSeconds=0",
                )
                self.assertEqual(r_zero.returncode, 0, msg=r_zero.stderr)
                self.assertNotIn("nodeRecycling", r_zero.stdout)
                self.assertNotIn("leadTimeSeconds", r_zero.stdout)
            with self.subTest(mode=flag, case="custom-1800"):
                r_custom = helm_template(
                    "-s", "templates/computeclass.yaml",
                    "--set", flag,
                    "--set", "computeClasses.flexStartRecycleLeadSeconds=1800",
                )
                self.assertEqual(r_custom.returncode, 0, msg=r_custom.stderr)
                self.assertIn("nodeRecycling:\n        leadTimeSeconds: 1800\n", r_custom.stdout)
                self._assert_no_shutdown_grace_on_flex_rules(r_custom.stdout)
            with self.subTest(mode=flag, case="string-normalized"):
                r_str = helm_template(
                    "-s", "templates/computeclass.yaml",
                    "--set", flag,
                    "--set-string", "computeClasses.flexStartRecycleLeadSeconds=001800",
                )
                self.assertEqual(r_str.returncode, 0, msg=r_str.stderr)
                self.assertIn("nodeRecycling:\n        leadTimeSeconds: 1800\n", r_str.stdout)
            with self.subTest(mode=flag, case="max-604800"):
                r_max = helm_template(
                    "-s", "templates/computeclass.yaml",
                    "--set", flag,
                    "--set", "computeClasses.flexStartRecycleLeadSeconds=604800",
                )
                self.assertEqual(r_max.returncode, 0, msg=r_max.stderr)
                self.assertIn("nodeRecycling:\n        leadTimeSeconds: 604800\n", r_max.stdout)

        with tempfile.TemporaryDirectory() as tmpdir:
            for name, raw_val in (
                ("negative", "-1"),
                ("above-max-int", "604801"),
                ("above-max-str", '"604801"'),
                ("above-max-padded-str", '"00604801"'),
                ("float", "12.5"),
                ("bool-true", "true"),
                ("bool-false", "false"),
                ("empty-string", '""'),
                ("alpha", '"abc"'),
                ("overflow", "99999999999999999999"),
            ):
                with self.subTest(invalid_flex_lead=name):
                    vf = pathlib.Path(tmpdir) / f"bad-flex-{name}.yaml"
                    vf.write_text(f"computeClasses:\n  flexStartRecycleLeadSeconds: {raw_val}\n", encoding="utf-8")
                    res = helm_template("-s", "templates/computeclass.yaml", "-f", str(vf))
                    self.assertNotEqual(res.returncode, 0, msg=f"expected failure for flexStartRecycleLeadSeconds={raw_val}")

    def _assert_no_shutdown_grace_on_flex_rules(self, rendered: str) -> None:
        docs = [d for d in rendered.split("\n---") if "kind: ComputeClass" in d]
        self.assertTrue(docs, "expected at least one ComputeClass doc")
        for doc in docs:
            rules = doc.split("\n  - ")
            for rule in rules[1:]:
                if "flexStart:" in rule and "enabled: true" in rule:
                    self.assertNotIn("shutdownGracePeriodSeconds", rule, msg=f"Flex-Start rule emitted shutdownGracePeriodSeconds:\n{rule}")
                    self.assertNotIn("nodeSystemConfig", rule, msg=f"Flex-Start rule emitted nodeSystemConfig:\n{rule}")


    def test_allowed_runtime_classes_and_reserved_env(self) -> None:
        with mock.patch.dict(os.environ, {"GCP_PROJECT": "example-scrubbed-project"}):
            self.assertNotIn("GCP_PROJECT", _clean_env())

        # Empty, explicit [], and null omit HIBERNAUT_ALLOWED_RUNTIME_CLASSES completely.
        with tempfile.TemporaryDirectory() as empty_dir:
            empty_vf = pathlib.Path(empty_dir) / "empty-rc.yaml"
            empty_vf.write_text("controller:\n  allowedRuntimeClasses: []\n", encoding="utf-8")
            for label, extra in (
                ("default", ()),
                ("empty-list", ("-f", str(empty_vf))),
                ("null", ("--set", "controller.allowedRuntimeClasses=null")),
            ):
                with self.subTest(empty_case=label):
                    res = helm_template(*extra)
                    self.assertEqual(res.returncode, 0, msg=res.stderr)
                    self.assertNotIn("HIBERNAUT_ALLOWED_RUNTIME_CLASSES", res.stdout)

        # Populated list renders identically into controller Deployment plus GPU and CPU agent DaemonSets.
        res = helm_template(
            "--set", "controller.allowedRuntimeClasses={custom-runc,alt-runc}",
        )
        self.assertEqual(res.returncode, 0, msg=res.stderr)
        docs = [d for d in yaml.safe_load_all(res.stdout) if isinstance(d, dict)]
        matched_workloads: list[tuple[str, str, str]] = []
        for doc in docs:
            kind = doc.get("kind")
            if kind not in ("Deployment", "DaemonSet"):
                continue
            name = doc.get("metadata", {}).get("name", "")
            containers = doc.get("spec", {}).get("template", {}).get("spec", {}).get("containers", [])
            for ctr in containers:
                for ev in ctr.get("env") or []:
                    if ev.get("name") == "HIBERNAUT_ALLOWED_RUNTIME_CLASSES":
                        matched_workloads.append((kind, name, ev.get("value")))
        self.assertEqual(len(matched_workloads), 3, msg=f"expected controller + GPU + CPU agent DaemonSets, got {matched_workloads}")
        for _, _, val in matched_workloads:
            self.assertEqual(val, "custom-runc,alt-runc")

        # S3 mode also propagates HIBERNAUT_ALLOWED_RUNTIME_CLASSES.
        s3_res = subprocess.run(
            [
                HELM_BIN,
                "template",
                "gke-hibernaut",
                str(CHART_DIR),
                "--namespace",
                "hibernaut-system",
                "--set",
                "image.repository=example.pkg.dev/project/repo/gke-hibernaut",
                "--set",
                f"image.digest={DUMMY_DIGEST}",
                "--set",
                "storage.provider=s3",
                "--set",
                "storage.s3.endpoint=https://s3.example.com",
                "--set",
                "storage.s3.bucket=test-s3-bucket",
                "--set",
                "storage.s3.credentialsSecretRef.name=s3-creds",
                "--set",
                "controller.allowedRuntimeClasses={custom-runc}",
            ],
            capture_output=True,
            text=True,
            env=_clean_env(),
            check=False,
        )
        self.assertEqual(s3_res.returncode, 0, msg=s3_res.stderr)
        self.assertEqual(s3_res.stdout.count('name: HIBERNAUT_ALLOWED_RUNTIME_CLASSES'), 3)

        # Invalid schema values fail closed.
        with tempfile.TemporaryDirectory() as tmpdir:
            for name, yaml_body in (
                ("scalar-string", "controller:\n  allowedRuntimeClasses: custom-runc\n"),
                ("empty-entry", 'controller:\n  allowedRuntimeClasses:\n    - ""\n'),
                ("uppercase", "controller:\n  allowedRuntimeClasses:\n    - CustomRunc\n"),
                ("whitespace", 'controller:\n  allowedRuntimeClasses:\n    - "bad name"\n'),
                ("leading-dash", "controller:\n  allowedRuntimeClasses:\n    - -bad\n"),
                ("comma-embedded", 'controller:\n  allowedRuntimeClasses:\n    - "a,b"\n'),
            ):
                with self.subTest(invalid_runtime_class=name):
                    vf = pathlib.Path(tmpdir) / f"bad-rc-{name}.yaml"
                    vf.write_text(yaml_body, encoding="utf-8")
                    bad = helm_template("-f", str(vf))
                    self.assertNotEqual(bad.returncode, 0, msg=f"expected failure for {name}")

        # extraEnv rejects both HIBERNAUT_ALLOWED_RUNTIME_CLASSES and HIBERNAUT_EXTRA_RUNTIME_CLASSES.
        for scope in ("controller", "agent"):
            for env_name in ("HIBERNAUT_ALLOWED_RUNTIME_CLASSES", "HIBERNAUT_EXTRA_RUNTIME_CLASSES"):
                with self.subTest(scope=scope, reserved_env=env_name):
                    bad = helm_template(
                        "--set", f"{scope}.extraEnv[0].name={env_name}",
                        "--set", f"{scope}.extraEnv[0].value=gvisor",
                    )
                    self.assertNotEqual(bad.returncode, 0)
                    self.assertIn(env_name, bad.stderr)

    def test_dotted_gcs_bucket_names_up_to_222_chars(self) -> None:
        dotted_80 = ("a" * 38) + "." + ("b" * 37) + ".com"  # 38 + 1 + 37 + 4 = 80
        self.assertEqual(len(dotted_80), 80)
        dotted_222 = ".".join(["a" * 63, "b" * 63, "c" * 63, "d" * 30])  # 63*3 + 30 + 3 = 222
        self.assertEqual(len(dotted_222), 222)
        dotted_223 = ".".join(["a" * 63, "b" * 63, "c" * 63, "d" * 31])  # 223
        self.assertEqual(len(dotted_223), 223)
        single_label_64 = "a" * 64
        dotted_label_64 = ("a" * 64) + ".example.com"

        with tempfile.TemporaryDirectory() as tmpdir:
            for name, yaml_body in (
                ("byzone-80", f"gcs:\n  bucketsByZone:\n    us-central1-a: {dotted_80}\n"),
                ("byzone-222", f"gcs:\n  bucketsByZone:\n    us-central1-a: {dotted_222}\n"),
                ("retired-222", f"gcs:\n  retiredBuckets:\n    - {dotted_222}\n"),
                ("retired-csv-222", f"gcs:\n  retiredBuckets: {dotted_222}\n"),
            ):
                with self.subTest(valid_bucket=name):
                    vf = pathlib.Path(tmpdir) / f"ok-{name}.yaml"
                    vf.write_text(yaml_body, encoding="utf-8")
                    res = helm_template("-f", str(vf))
                    self.assertEqual(res.returncode, 0, msg=f"{name}: {res.stderr}")

            for name, yaml_body in (
                ("byzone-223", f"gcs:\n  bucketsByZone:\n    us-central1-a: {dotted_223}\n"),
                ("byzone-single-64", f"gcs:\n  bucketsByZone:\n    us-central1-a: {single_label_64}\n"),
                ("byzone-label-64", f"gcs:\n  bucketsByZone:\n    us-central1-a: {dotted_label_64}\n"),
                ("retired-label-64", f"gcs:\n  retiredBuckets:\n    - {dotted_label_64}\n"),
                ("retired-223", f"gcs:\n  retiredBuckets:\n    - {dotted_223}\n"),
                ("retired-csv-label-64", f"gcs:\n  retiredBuckets: {dotted_label_64}\n"),
                ("retired-csv-223", f"gcs:\n  retiredBuckets: {dotted_223}\n"),
            ):
                with self.subTest(invalid_bucket=name):
                    vf = pathlib.Path(tmpdir) / f"bad-{name}.yaml"
                    vf.write_text(yaml_body, encoding="utf-8")
                    res = helm_template("-f", str(vf))
                    self.assertNotEqual(res.returncode, 0, msg=f"expected failure for {name}")

    def test_gcs_buckets_by_queue(self) -> None:
        dotted_222 = ".".join(["a" * 63, "b" * 63, "c" * 63, "d" * 30])
        dotted_223 = dotted_222 + "e"
        label_64 = "a" * 64
        with tempfile.TemporaryDirectory() as tmpdir:
            # Empty {} and null produce byte-identical default render with no GCS_BUCKETS_BY_QUEUE.
            r_default = helm_template()
            self.assertEqual(r_default.returncode, 0, msg=r_default.stderr)
            self.assertNotIn("GCS_BUCKETS_BY_QUEUE", r_default.stdout)
            for name, body in (
                ("empty", "gcs:\n  bucketsByQueue: {}\n"),
                ("null", "gcs:\n  bucketsByQueue: null\n"),
            ):
                vf = pathlib.Path(tmpdir) / f"{name}.yaml"
                vf.write_text(body, encoding="utf-8")
                res = helm_template("-f", str(vf))
                self.assertEqual(res.returncode, 0, msg=f"{name}: {res.stderr}")
                self.assertEqual(res.stdout, r_default.stdout, msg=f"{name} changed default render")

            # Valid ns/queue, bare queue, and 222-char dotted bucket render on controller, GPU agent, and CPU agent.
            valid = pathlib.Path(tmpdir) / "valid.yaml"
            valid.write_text(
                "gcs:\n"
                "  bucket: primary-bkt\n"
                "  allowedBuckets:\n"
                "    - peer-ro-bkt\n"
                "  bucketsByQueue:\n"
                f"    team-b/q.2: {dotted_222}\n"
                "    bare-q: queue-bare-bkt\n"
                "    team-a/train-lq: queue-a-bkt\n",
                encoding="utf-8",
            )
            r_ok = helm_template("-f", str(valid))
            self.assertEqual(r_ok.returncode, 0, msg=r_ok.stderr)
            want_env = (
                "name: GCS_BUCKETS_BY_QUEUE\n"
                f'          value: "bare-q=queue-bare-bkt,team-a/train-lq=queue-a-bkt,team-b/q.2={dotted_222}"'
            )
            self.assertEqual(r_ok.stdout.count(want_env), 3, msg="expected GCS_BUCKETS_BY_QUEUE on controller, GPU agent, and CPU agent")

            bad_cases = [
                ("bad-key-two-slashes", "gcs:\n  bucketsByQueue:\n    a/b/c: q-bkt\n"),
                ("bad-key-leading-slash", "gcs:\n  bucketsByQueue:\n    /q: q-bkt\n"),
                ("bad-key-trailing-slash", "gcs:\n  bucketsByQueue:\n    ns/: q-bkt\n"),
                ("bad-key-whitespace", "gcs:\n  bucketsByQueue:\n    'ns/bad q': q-bkt\n"),
                ("bad-key-uppercase", "gcs:\n  bucketsByQueue:\n    NS/q: q-bkt\n"),
                ("bad-key-ns-64", f"gcs:\n  bucketsByQueue:\n    {'a'*64}/q: q-bkt\n"),
                ("bad-key-dot-ns", "gcs:\n  bucketsByQueue:\n    ns.x/q: q-bkt\n"),
                ("bad-bucket-223", f"gcs:\n  bucketsByQueue:\n    q: {dotted_223}\n"),
                ("bad-bucket-label-64", f"gcs:\n  bucketsByQueue:\n    q: {label_64}\n"),
                ("bad-bucket-double-dot", "gcs:\n  bucketsByQueue:\n    q: bad..bkt\n"),
                ("overlap-allowed", "gcs:\n  allowedBuckets:\n    - shared-bkt\n  bucketsByQueue:\n    q: shared-bkt\n"),
                ("overlap-retired", "gcs:\n  retiredBuckets:\n    - old-bkt\n  bucketsByQueue:\n    q: old-bkt\n"),
                (
                    "s3-rejected",
                    "storage:\n  provider: s3\n  s3:\n    bucket: s3-bkt\n    credentialsSecretRef:\n      name: s3-creds\ngcs:\n  bucketsByQueue:\n    q: q-bkt\n",
                ),
            ]
            for name, body in bad_cases:
                with self.subTest(bad_case=name):
                    vf = pathlib.Path(tmpdir) / f"bad-{name}.yaml"
                    vf.write_text(body, encoding="utf-8")
                    res = helm_template("-f", str(vf))
                    self.assertNotEqual(res.returncode, 0, msg=f"expected failure for {name}")

        # extraEnv rejects both GCS_BUCKETS_BY_QUEUE and HIBERNAUT_GCS_BUCKETS_BY_QUEUE.
        for scope in ("controller", "agent"):
            for env_name in ("GCS_BUCKETS_BY_QUEUE", "HIBERNAUT_GCS_BUCKETS_BY_QUEUE"):
                with self.subTest(scope=scope, reserved_env=env_name):
                    bad = helm_template(
                        "--set", f"{scope}.extraEnv[0].name={env_name}",
                        "--set", f"{scope}.extraEnv[0].value=q=bkt",
                    )
                    self.assertNotEqual(bad.returncode, 0)
                    self.assertIn(env_name, bad.stderr)

    def test_multinode_vap_injected_annotation_allowlist(self) -> None:
        types_src = (REPO_ROOT / "pkg" / "gang" / "types.go").read_text(encoding="utf-8")
        admit_src = (REPO_ROOT / "cmd" / "hibernaut-controller" / "gang_admission.go").read_text(encoding="utf-8")
        expected_consts = (
            ("AnnGangID", types_src),
            ("AnnGangIndex", types_src),
            ("AnnGangSize", types_src),
            ("AnnGangVIP", types_src),
            ("AnnGangGen", types_src),
            ("AnnGangDirective", types_src),
            ("annGangOrigEnv", admit_src),
        )
        stamped_keys = []
        for const_name, src in expected_consts:
            match = re.search(rf'\b{const_name}\s*=\s*"(hibernaut\.gke\.io/[^"]+)"', src)
            self.assertIsNotNone(match, msg=f"failed to parse {const_name} from Go source")
            stamped_keys.append(match.group(1))
        expected_ray_consts = (
            ("AnnGangSlot", types_src),
            ("AnnGangGhostLimit", types_src),
            ("AnnGangRayOrig", types_src),
        )
        ray_stamped_keys = []
        for const_name, src in expected_ray_consts:
            match = re.search(rf'\b{const_name}\s*=\s*"(hibernaut\.gke\.io/[^"]+)"', src)
            self.assertIsNotNone(match, msg=f"failed to parse {const_name} from Go source")
            ray_stamped_keys.append(match.group(1))
        user_and_gate_keys = {
            "hibernaut.gke.io/gang-mode",
            "hibernaut.gke.io/gang-hold-timeout",
            "hibernaut.gke.io/gang-restore-barrier-timeout",
            "hibernaut.gke.io/gang-restore",
        }
        discovered = set(re.findall(r'"(hibernaut\.gke\.io/gang-[^"]+)"', types_src + "\n" + admit_src)) - user_and_gate_keys
        self.assertEqual(set(stamped_keys) | set(ray_stamped_keys), discovered, msg="stamped gang annotation constants drifted from test list")
        enabled = helm_template(
            "-s",
            "templates/validatingadmissionpolicy.yaml",
            "--set",
            "multiNode.enabled=true",
        )
        self.assertEqual(enabled.returncode, 0, msg=enabled.stderr)
        parts = enabled.stdout.split('"hibernaut.gke.io/orphan-grace-period"')
        self.assertGreaterEqual(len(parts), 3, msg="expected injected and non-injected CREATE allowlists")
        injected_tail = parts[1].split("]", 1)[0]
        non_injected_tail = parts[2].split("]", 1)[0]
        for key in stamped_keys:
            self.assertIn(f'"{key}"', injected_tail, msg=f"missing {key} in injected CREATE allowlist")
            self.assertNotIn(f'"{key}"', non_injected_tail, msg=f"unexpected {key} in non-injected CREATE allowlist")
        self.assertIn('"hibernaut.gke.io/gang-restore-barrier-timeout"', injected_tail)
        self.assertIn('"hibernaut.gke.io/gang-restore-barrier-timeout"', non_injected_tail)
        for key in ray_stamped_keys:
            self.assertNotIn(f'"{key}"', enabled.stdout, msg=f"unexpected Ray key {key} without multiNode.ray.enabled=true")

        ray_enabled = helm_template(
            "-s",
            "templates/validatingadmissionpolicy.yaml",
            "--set",
            "multiNode.enabled=true",
            "--set",
            "multiNode.ray.enabled=true",
        )
        self.assertEqual(ray_enabled.returncode, 0, msg=ray_enabled.stderr)
        ray_parts = ray_enabled.stdout.split('"hibernaut.gke.io/orphan-grace-period"')
        self.assertGreaterEqual(len(ray_parts), 3, msg="expected injected and non-injected CREATE allowlists with Ray enabled")
        ray_injected_tail = ray_parts[1].split("]", 1)[0]
        ray_non_injected_tail = ray_parts[2].split("]", 1)[0]
        for key in ray_stamped_keys:
            self.assertIn(f'"{key}"', ray_injected_tail, msg=f"missing Ray key {key} in injected CREATE allowlist")
            self.assertNotIn(f'"{key}"', ray_non_injected_tail, msg=f"unexpected Ray key {key} in non-injected CREATE allowlist")
        self.assertEqual(ray_enabled.stdout.count('"hibernaut.gke.io/gang-slot"'), 2, msg="expected gang-slot in injected label and annotation allowlists only")

        default_vap = helm_template("-s", "templates/validatingadmissionpolicy.yaml")
        self.assertEqual(default_vap.returncode, 0, msg=default_vap.stderr)
        for key in stamped_keys + ray_stamped_keys:
            self.assertNotIn(f'"{key}"', default_vap.stdout, msg=f"unexpected {key} in default VAP render")
        self.assertNotIn('"hibernaut.gke.io/gang-restore-barrier-timeout"', default_vap.stdout)

        default_full = helm_template()
        self.assertEqual(default_full.returncode, 0, msg=default_full.stderr)
        disabled_full = helm_template("--set", "multiNode.enabled=false")
        self.assertEqual(disabled_full.returncode, 0, msg=disabled_full.stderr)
        self.assertEqual(default_full.stdout, disabled_full.stdout, msg="multiNode.enabled=false must match default render byte-for-byte")

    def test_multinode_schema_nullable_enums_and_vip_cidr(self) -> None:
        nullable = helm_template(
            "--set",
            "multiNode.enabled=true",
            "--set",
            "multiNode.conntrackPrimer=null",
            "--set",
            "multiNode.restoreMssFix=null",
            "--set",
            "multiNode.restoreBarrierTimeout=null",
            "--set-string",
            "multiNode.vipCIDR=",
        )
        self.assertEqual(nullable.returncode, 0, msg=nullable.stderr)
        self.assertIn("HIBERNAUT_MULTI_NODE_RESTORE_BARRIER_TIMEOUT", nullable.stdout)
        self.assertIn('value: "15m"', nullable.stdout)
        for good_val in ("10s", "010s", "08m", "25m", "2h", "120m", "7200s", "000000000010s"):
            custom_barrier = helm_template(
                "--set",
                "multiNode.enabled=true",
                "--set-string",
                f"multiNode.restoreBarrierTimeout={good_val}",
            )
            self.assertEqual(custom_barrier.returncode, 0, msg=f"{good_val}: {custom_barrier.stderr}")
            self.assertIn(f'value: "{good_val}"', custom_barrier.stdout)
        for bad_val in (
            "forever",
            "0",
            "0s",
            "00s",
            "9s",
            "09s",
            "2h1s",
            "3h",
            "999h",
            "999999999h",
            "9999999999h",
            "99999999999999999999s",
        ):
            bad_barrier = helm_template(
                "--set",
                "multiNode.enabled=true",
                "--set-string",
                f"multiNode.restoreBarrierTimeout={bad_val}",
            )
            self.assertNotEqual(bad_barrier.returncode, 0, msg=f"expected failure for restoreBarrierTimeout={bad_val}")
        bad_barrier_num_zero = helm_template(
            "--set", "multiNode.enabled=true",
            "--set", "multiNode.restoreBarrierTimeout=0",
        )
        self.assertNotEqual(bad_barrier_num_zero.returncode, 0, msg="expected failure for numeric restoreBarrierTimeout=0")
        rbac_on = helm_template("-s", "templates/rbac.yaml", "--set", "multiNode.enabled=true")
        self.assertEqual(rbac_on.returncode, 0, msg=rbac_on.stderr)
        self.assertIn('resources: ["configmaps"]\n  verbs: ["list", "watch"]', rbac_on.stdout)
        rbac_off = helm_template("-s", "templates/rbac.yaml")
        self.assertEqual(rbac_off.returncode, 0, msg=rbac_off.stderr)
        self.assertNotIn('resources: ["configmaps"]\n  verbs: ["list", "watch"]', rbac_off.stdout)

        # holdPolicy renders only when multiNode.enabled=true with default values and validation.
        self.assertIn("HIBERNAUT_MULTI_NODE_HOLD_POLICY", nullable.stdout)
        m_hp = re.search(r'name: HIBERNAUT_MULTI_NODE_HOLD_POLICY\n\s+value: ("(?:[^"\\]|\\.)*")', nullable.stdout)
        self.assertIsNotNone(m_hp, msg="missing HIBERNAUT_MULTI_NODE_HOLD_POLICY value")
        hp_doc = json.loads(json.loads(m_hp.group(1)))
        self.assertEqual(
            hp_doc,
            {
                "spotGPU": {"mode": "auto", "bindTimeout": "480s", "holdTimeout": "900s", "maxHoldNodes": 8},
                "nonSpotGPU": {"mode": "auto", "bindTimeout": "480s", "holdTimeout": "900s", "maxHoldNodes": 8},
                "spotCPU": {"mode": "auto", "bindTimeout": "180s", "holdTimeout": "300s", "maxHoldNodes": 16},
                "nonSpotCPU": {"mode": "auto", "bindTimeout": "180s", "holdTimeout": "300s", "maxHoldNodes": 16},
                "idleBudgetGPUHours": 0,
            },
        )
        default_off = helm_template()
        self.assertEqual(default_off.returncode, 0, msg=default_off.stderr)
        self.assertNotIn("HIBERNAUT_MULTI_NODE_HOLD_POLICY", default_off.stdout)

        custom_hp = helm_template(
            "--set", "multiNode.enabled=true",
            "--set-string", "multiNode.holdPolicy.spotGPU.holdTimeout=120s",
            "--set", "multiNode.holdPolicy.nonSpotGPU.maxHoldNodes=0",
            "--set", "multiNode.holdPolicy.idleBudgetGPUHours=2.5",
        )
        self.assertEqual(custom_hp.returncode, 0, msg=custom_hp.stderr)
        m_chp = re.search(r'name: HIBERNAUT_MULTI_NODE_HOLD_POLICY\n\s+value: ("(?:[^"\\]|\\.)*")', custom_hp.stdout)
        self.assertIsNotNone(m_chp)
        chp_doc = json.loads(json.loads(m_chp.group(1)))
        self.assertEqual(chp_doc["spotGPU"]["holdTimeout"], "120s")
        self.assertEqual(chp_doc["spotGPU"]["bindTimeout"], "120s")
        self.assertEqual(chp_doc["nonSpotGPU"]["maxHoldNodes"], 0)
        self.assertEqual(chp_doc["spotCPU"]["mode"], "auto")
        self.assertEqual(chp_doc["idleBudgetGPUHours"], 2.5)

        spot_cpu_override = helm_template(
            "--set", "multiNode.enabled=true",
            "--set-string", "multiNode.holdPolicy.spotCPU.mode=full-gang",
        )
        self.assertEqual(spot_cpu_override.returncode, 0, msg=spot_cpu_override.stderr)
        m_sc = re.search(r'name: HIBERNAUT_MULTI_NODE_HOLD_POLICY\n\s+value: ("(?:[^"\\]|\\.)*")', spot_cpu_override.stdout)
        self.assertIsNotNone(m_sc)
        self.assertEqual(
            json.loads(json.loads(m_sc.group(1)))["spotCPU"],
            {"mode": "full-gang", "bindTimeout": "180s", "holdTimeout": "300s", "maxHoldNodes": 16},
        )

        decimal_hp = helm_template(
            "--set", "multiNode.enabled=true",
            "--set-string", "multiNode.holdPolicy.spotGPU.bindTimeout=010s",
            "--set-string", "multiNode.holdPolicy.spotGPU.holdTimeout=08m",
            "--set-string", "multiNode.holdPolicy.spotCPU.bindTimeout=08m",
            "--set-string", "multiNode.holdPolicy.spotCPU.holdTimeout=010m",
        )
        self.assertEqual(decimal_hp.returncode, 0, msg=decimal_hp.stderr)

        for bad_args in (
            ("--set-string", "multiNode.holdPolicy.spotGPU.bindTimeout=600s", "--set-string", "multiNode.holdPolicy.spotGPU.holdTimeout=300s"),
            ("--set-string", "multiNode.holdPolicy.spotGPU.bindTimeout=010m", "--set-string", "multiNode.holdPolicy.spotGPU.holdTimeout=9m"),
            ("--set-string", "multiNode.holdPolicy.spotGPU.bindTimeout=08m", "--set-string", "multiNode.holdPolicy.spotGPU.holdTimeout=7m"),
            ("--set-string", "multiNode.holdPolicy.spotGPU.holdTimeout=0"),
            ("--set", "multiNode.holdPolicy.spotGPU.holdTimeout=0"),
            ("--set-string", "multiNode.holdPolicy.spotGPU.holdTimeout=0s"),
            ("--set-string", "multiNode.holdPolicy.spotGPU.holdTimeout=00s"),
            ("--set-string", "multiNode.holdPolicy.spotGPU.holdTimeout=9999999999h"),
            ("--set-string", "multiNode.holdPolicy.spotGPU.holdTimeout=99999999999999999999s"),
            ("--set", "multiNode.holdPolicy.spotCPU.maxHoldNodes=255"),
            ("--set", "multiNode.holdPolicy.idleBudgetGPUHours=-1"),
            ("--set-string", "multiNode.holdPolicy.nonSpotCPU.mode=invalid"),
            ("--set-string", "multiNode.holdPolicy.spotGPU.holdTimeout=5s"),
        ):
            bad_res = helm_template("--set", "multiNode.enabled=true", *bad_args)
            self.assertNotEqual(bad_res.returncode, 0, msg=f"expected failure for {bad_args}")

        bad_env = helm_template(
            "--set", "controller.extraEnv[0].name=HIBERNAUT_MULTI_NODE_HOLD_POLICY",
            "--set", "controller.extraEnv[0].value={}",
        )
        self.assertNotEqual(bad_env.returncode, 0)
        for bad_cidr in ("010.0.0.0/24", "198.018.0.0/24", "198.18.00.0/24", "198.18.0.0/08"):
            bad = helm_template(
                "--set",
                "multiNode.enabled=true",
                "--set-string",
                f"multiNode.vipCIDR={bad_cidr}",
            )
            self.assertNotEqual(bad.returncode, 0, msg=f"expected leading-zero vipCIDR {bad_cidr} to be rejected")
        values_text = (CHART_DIR / "values.yaml").read_text(encoding="utf-8")
        self.assertIn("Drain or complete active multi-node workloads before disabling multiNode.enabled", values_text)


if __name__ == "__main__":
    unittest.main()
