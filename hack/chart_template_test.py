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

import os
import pathlib
import shutil
import subprocess
import tempfile
import unittest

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
    return subprocess.run(cmd, capture_output=True, text=True, check=False)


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
        res = subprocess.run(cmd, capture_output=True, text=True, check=False)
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
        s3_res = subprocess.run(s3_cmd, capture_output=True, text=True, check=False)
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

            env = dict(os.environ)
            env["HIBERNAUT_VERIFY_SET_VERSION_SCRATCH"] = "1"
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
            self.assertIn('GKE Hibernaut (`v0.9.9`, `hibernaut.gke.io/v1alpha1`)', rm_txt)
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
                res = subprocess.run([*s3_base, set_flag, expr], capture_output=True, text=True, check=False)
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
        # and preserve the exact 113 leaf keys in values.yaml.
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

        # Count leaf keys in values.yaml (must remain exactly 114).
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
        self.assertEqual(leaf_count, 114, msg=f"expected 114 leaf keys in values.yaml, got {leaf_count}")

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
                    check=False,
                )
                self.assertEqual(res.returncode, 0, msg=f"helm lint failed for {vf.name}: {res.stdout}\n{res.stderr}")


if __name__ == "__main__":
    unittest.main()
