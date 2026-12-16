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
"""Unit tests for test/live/single_digest_gates.py and test/live/drivers/."""

from __future__ import annotations

import importlib.util
import io
import json
import pathlib
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

_LIVE_DIR = pathlib.Path(__file__).resolve().parent
if str(_LIVE_DIR) not in sys.path:
    sys.path.insert(0, str(_LIVE_DIR))

import drivers.common as drivers_common  # pylint: disable=wrong-import-position
import drivers.gate1_confinement_upgrades as drivers_gate1  # pylint: disable=wrong-import-position
import drivers.gate4_csi_gcsfuse_statefulset as drivers_gate4  # pylint: disable=wrong-import-position
import drivers.gate5_datacenter_skus as drivers_gate5  # pylint: disable=wrong-import-position
import drivers.tier_a_regressions as drivers_tier_a  # pylint: disable=wrong-import-position

_MOD_PATH = _LIVE_DIR / "single_digest_gates.py"
_SPEC = importlib.util.spec_from_file_location("single_digest_gates", _MOD_PATH)
assert _SPEC and _SPEC.loader
sdg = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = sdg
_SPEC.loader.exec_module(sdg)


class SingleDigestGatesTest(unittest.TestCase):
    def test_expected_runtime_digest_lives_in_common_and_reexports_cleanly(self) -> None:
        self.assertIsInstance(drivers_common.EXPECTED_RUNTIME_DIGEST, str)
        self.assertEqual(sdg.EXPECTED_RUNTIME_DIGEST, drivers_common.EXPECTED_RUNTIME_DIGEST)
        self.assertIs(sdg.build_tripwire_job_manifest, drivers_common.build_tripwire_job_manifest)
        self.assertIs(sdg.build_cuinterpose_ab_job_manifest, drivers_common.build_cuinterpose_ab_job_manifest)
        parsed = sdg.parse_args(["--dry-run"])
        self.assertTrue(
            str(parsed.results_dir).startswith("/tmp/hibernaut-smoke-results/v"),
            f"expected /tmp smoke results_dir default, got {parsed.results_dir}",
        )

    @staticmethod
    def _synthetic_profile() -> sdg.SanitizeProfile:
        return sdg.SanitizeProfile(
            internal_project_id="acme-internal-proj",
            internal_cluster_base="acme-hibernaut",
            internal_spot_training_base="acme-spot-training",
            internal_owner_ldap="evalowner",
            internal_gke_repo="acme-internal-git",
            internal_sso_scheme="git-internal://",
            corp_email_domain="corp.example",
            legacy_codename_word="oldname",
            internal_home_prefix="opt/corp/home",
            internal_project_numbers=("987654321098",),
        )

    def test_sanitize_obj_redacts_underscore_contexts_ldaps_emails_clusters_and_codenames(self) -> None:
        prof = self._synthetic_profile()
        legacy_proj = prof.internal_project_id
        legacy_repo = "gpu-eval-repo"
        robot_domain = "container-engine-robot.iam.gserviceaccount.com"
        legacy_cluster_base = prof.internal_cluster_base
        legacy_spot_cluster = f"{prof.internal_spot_training_base}-c1"
        legacy_owner = prof.internal_owner_ldap
        corp_domain = prof.corp_email_domain
        legacy_word = prof.legacy_codename_word
        legacy_codename = "Pod " + legacy_word.capitalize()
        raw = {
            "pod_ip": "10.128.15.42",
            "filestore_ip": "172.16.4.9",
            "lan_ip": "192.168.1.25",
            "loopback": "127.0.0.1",
            "metadata_ip": "169.254.169.254",
            "robot_sa": f"123456789012@{robot_domain}",
            "compute_sa": "123456789012-compute@developer.gserviceaccount.com",
            "gpu_serial": "1320724098765",
            "spot_bucket": "example-team-spot-snapshots-usc1",
            "test_bucket": f"{legacy_cluster_base}-test-snapshots-usc1",
            "project_ref": f"us-central1-docker.pkg.dev/{legacy_proj}/{legacy_repo}/gke-hibernaut",
            "cluster": f"{legacy_cluster_base}-test-usc1",
            "kube_context": f"gke_{legacy_proj}_us-central1_{legacy_cluster_base}-test-usc1",
            "spot_training_cluster": f"ctx_{legacy_spot_cluster}_zone",
            "owner_ldap": legacy_owner,
            "tester_email": f"tester1@{corp_domain}",
            "truncated_node": f"gke-{legacy_cluster_base}-t-gate1-12345678-abcd",
            "helm_notes": f"GKE Hibernaut ({legacy_codename}) (v0.1.0) installed",
            "underscore_codename": f"pod_{legacy_word}_probe",
            "bare_codename": f"legacy-{legacy_word}-flag",
            "path": "/home/alice/work/repo/file.py",
            "note": "alpha \u2014 beta \u2013 gamma",
        }
        cleaned = sdg.sanitize_obj(raw, extra_project_numbers=("123456789012",), profile=prof)
        self.assertEqual(cleaned["pod_ip"], "<REDACTED_INTERNAL_IP>")
        self.assertEqual(cleaned["filestore_ip"], "<REDACTED_INTERNAL_IP>")
        self.assertEqual(cleaned["lan_ip"], "<REDACTED_INTERNAL_IP>")
        self.assertEqual(cleaned["loopback"], "127.0.0.1")
        self.assertEqual(cleaned["metadata_ip"], "169.254.169.254")
        self.assertEqual(
            cleaned["robot_sa"],
            f"<REDACTED_PROJECT_NUMBER>@{robot_domain}",
        )
        self.assertEqual(
            cleaned["compute_sa"],
            "<REDACTED_PROJECT_NUMBER>-compute@developer.gserviceaccount.com",
        )
        self.assertEqual(cleaned["gpu_serial"], "<REDACTED_GPU_SERIAL>")
        self.assertEqual(cleaned["spot_bucket"], "<REDACTED_SNAPSHOT_BUCKET>")
        self.assertEqual(cleaned["test_bucket"], "<REDACTED_SNAPSHOT_BUCKET>")
        self.assertEqual(
            cleaned["project_ref"],
            f"us-central1-docker.pkg.dev/<REDACTED_GCP_PROJECT>/{legacy_repo}/gke-hibernaut",
        )
        self.assertEqual(cleaned["cluster"], "hibernaut-eval-usc1")
        self.assertEqual(
            cleaned["kube_context"],
            "gke_<REDACTED_GCP_PROJECT>_us-central1_hibernaut-eval-usc1",
        )
        self.assertEqual(cleaned["spot_training_cluster"], "ctx_hibernaut-eval-cluster_zone")
        self.assertEqual(cleaned["owner_ldap"], "<REDACTED_OWNER>")
        self.assertEqual(cleaned["tester_email"], "<REDACTED_EMAIL>")
        self.assertEqual(cleaned["truncated_node"], "gke-hibernaut-eval-gate1-12345678-abcd")
        self.assertEqual(cleaned["helm_notes"], "GKE Hibernaut (v0.1.0) installed")
        self.assertEqual(cleaned["underscore_codename"], "gke-hibernaut_probe")
        self.assertEqual(cleaned["bare_codename"], "legacy-gke-hibernaut-flag")
        self.assertEqual(cleaned["path"], "<REDACTED_WORKSTATION_PATH>")
        self.assertEqual(cleaned["note"], "alpha - beta - gamma")
        self.assertEqual(sdg.validate_sanitized_json_text(json.dumps(cleaned), profile=prof), [])

    def test_validate_sanitized_json_text_rejects_unredacted_internal_identifiers(self) -> None:
        prof = self._synthetic_profile()
        legacy_proj = prof.internal_project_id
        legacy_cluster_base = prof.internal_cluster_base
        legacy_spot_cluster = f"{prof.internal_spot_training_base}-1"
        legacy_owner = prof.internal_owner_ldap
        corp_domain = prof.corp_email_domain
        legacy_word = prof.legacy_codename_word
        for bad_payload in (
            json.dumps({"project": legacy_proj}),
            json.dumps({"context": f"gke_{legacy_proj}_us-east1_{legacy_cluster_base}-test-use1"}),
            json.dumps({"cluster": f"{legacy_cluster_base}-test-usc1"}),
            json.dumps({"spot_cluster": legacy_spot_cluster}),
            json.dumps({"owner": legacy_owner}),
            json.dumps({"email": f"tester@{corp_domain}"}),
            json.dumps({"codename": f"pod_{legacy_word}"}),
            json.dumps({"bucket": f"{legacy_cluster_base}-test-snapshots-usc1"}),
        ):
            errs = sdg.validate_sanitized_json_text(bad_payload, "bad.json", profile=prof)
            self.assertTrue(errs, f"expected compliance error for {bad_payload}")

    def test_verify_results_dir_enforces_single_digest_pass_and_unexecuted_null_pass(self) -> None:
        digest_a = "sha256:" + ("a" * 64)
        digest_b = "sha256:" + ("b" * 64)
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            sdg.save_sanitized_json(
                root / "gate1.json",
                {
                    "image_digest": digest_a,
                    "all_passed": True,
                    "legs": [
                        {"leg": "B1", "executed": False, "passed": None},
                        {"leg": "B2", "executed": True, "passed": True},
                    ],
                },
            )
            sdg.save_sanitized_json(root / "summary.json", {"image_digest": digest_a, "all_passed": True})
            self.assertEqual(sdg.verify_results_dir(root, expected_digest=digest_a), [])

            sdg.save_sanitized_json(
                root / "gate1.json",
                {
                    "image_digest": digest_a,
                    "all_passed": True,
                    "legs": [{"leg": "B1", "executed": False, "passed": True}],
                },
            )
            unexec_errs = sdg.verify_results_dir(root, expected_digest=digest_a)
            self.assertTrue(any("unexecuted leg" in e for e in unexec_errs), unexec_errs)

            sdg.save_sanitized_json(root / "gate1.json", {"image_digest": digest_a, "all_passed": True})
            sdg.save_sanitized_json(root / "gate2.json", {"image_digest": digest_b, "all_passed": True})
            errs = sdg.verify_results_dir(root, expected_digest=digest_a)
            self.assertTrue(any("single-digest violation" in e for e in errs), errs)

    def test_manifest_builders_use_restart_policy_never(self) -> None:
        tripwire = sdg.build_tripwire_job_manifest("tw-1", "ns-1", "example/img:v1")
        self.assertEqual(tripwire["spec"]["template"]["spec"]["restartPolicy"], "Never")
        ab_on = sdg.build_cuinterpose_ab_job_manifest("ab-on", "ns-1", "example/img:v1", enable_hibernaut=True)
        ab_off = sdg.build_cuinterpose_ab_job_manifest("ab-off", "ns-1", "example/img:v1", enable_hibernaut=False)
        self.assertEqual(ab_on["spec"]["template"]["metadata"]["labels"].get("hibernaut.gke.io/enabled"), "true")
        self.assertNotIn("hibernaut.gke.io/enabled", ab_off["spec"]["template"]["metadata"]["labels"])

    def test_dry_run_modes_report_not_run_and_null_passed(self) -> None:
        plan_buf = io.StringIO()
        with mock.patch("sys.stdout", plan_buf):
            rc_plan = sdg.main(["--dry-run", "--gate", "all"])
        self.assertEqual(rc_plan, 0)
        plan_doc = json.loads(plan_buf.getvalue())
        self.assertEqual(plan_doc["status"], "NOT_RUN")
        self.assertIsNone(plan_doc["passed"])
        self.assertIsNone(plan_doc["all_passed"])
        self.assertEqual(sdg.validate_sanitized_json_text(plan_buf.getvalue()), [])

        drv_buf = io.StringIO()
        with mock.patch("sys.stdout", drv_buf):
            rc_drv = sdg.main(["--run", "--dry-run", "--gate", "all"])
        self.assertEqual(rc_drv, 0)
        drv_doc = json.loads(drv_buf.getvalue())
        self.assertEqual(drv_doc["mode"], "driver-dry-run")
        self.assertEqual(drv_doc["status"], "NOT_RUN")
        self.assertIsNone(drv_doc["passed"])
        self.assertIsNone(drv_doc["all_passed"])
        self.assertEqual(len(drv_doc["gates"]), 7)
        gate_keys = {g["gate"] for g in drv_doc["gates"]}
        self.assertIn("tier-a-regressions", gate_keys)
        self.assertIn("tier-b-8gpu", gate_keys)
        self.assertNotIn("rc15-tier-a", gate_keys)
        self.assertNotIn("rc15-tier-b-8gpu", gate_keys)
        for gate_rep in drv_doc["gates"]:
            self.assertEqual(gate_rep["status"], "NOT_RUN")
            self.assertIsNone(gate_rep["passed"])
            self.assertIsNone(gate_rep["all_passed"])
            for leg in gate_rep["legs"]:
                self.assertEqual(leg["status"], "NOT_RUN")
                self.assertIsNone(leg["passed"])
                self.assertFalse(leg["executed"])
        self.assertEqual(sdg.validate_sanitized_json_text(drv_buf.getvalue()), [])

    def test_live_run_fails_closed_when_requested_leg_is_skipped_or_unimplemented(self) -> None:
        digest = "sha256:" + ("c" * 64)
        with tempfile.TemporaryDirectory() as tmp:
            rc = sdg.main(
                [
                    "--run",
                    "--gate",
                    "gate1",
                    "--legs",
                    "1B",
                    "--project",
                    "example-poc-project",
                    "--image",
                    f"us-central1-docker.pkg.dev/example-poc-project/gke-hibernaut/gke-hibernaut:v0.1.0@{digest}",
                    "--results-dir",
                    tmp,
                ]
            )
            self.assertEqual(rc, 1)
            rep = json.loads((pathlib.Path(tmp) / "gate1-upgrade-confinement-distroless-kernels.json").read_text())
            self.assertFalse(rep["all_passed"])
            self.assertFalse(rep["passed"])
            self.assertIn("1B", rep["skipped_legs"])
            self.assertEqual(rep["legs"][0]["status"], "SKIPPED_UNIMPLEMENTED_IN_SMOKE_DRIVER")
            self.assertFalse(rep["legs"][0]["passed"])

    def test_wait_for_pod_running_tolerates_initial_not_found_and_sets_image_repo(self) -> None:
        digest = "sha256:" + ("d" * 64)
        with tempfile.TemporaryDirectory() as tmp:
            kdir = pathlib.Path(tmp) / "kubeconfigs"
            kdir.mkdir(parents=True, exist_ok=True)
            (kdir / "kubeconfig-usc1").write_text("apiVersion: v1\nkind: Config\n", encoding="utf-8")
            cfg = drivers_common.DriverConfig(
                project="example-poc-project",
                cluster_prefix="hibernaut-eval",
                bucket_prefix="hibernaut-eval-snapshots",
                image=f"us-central1-docker.pkg.dev/example-poc-project/gke-hibernaut/gke-hibernaut:v0.1.0@{digest}",
                bench_image="pytorch/pytorch:2.8.0-cuda12.8-cudnn9-runtime",
                results_dir=pathlib.Path(tmp),
                kubeconfig_dir=kdir,
            )
            client = drivers_common.ClusterClient(cfg, "usc1")
            helm_args = client.helm_image_set_args()
            self.assertIn("image.repository=us-central1-docker.pkg.dev/example-poc-project/gke-hibernaut/gke-hibernaut", helm_args)

            responses = [
                subprocess.CompletedProcess(["kubectl"], 1, stdout="", stderr="Error from server (NotFound)"),
                subprocess.CompletedProcess(
                    ["kubectl"],
                    0,
                    stdout=json.dumps({"metadata": {"name": "sts-0"}, "status": {"phase": "Pending"}}),
                    stderr="",
                ),
                subprocess.CompletedProcess(
                    ["kubectl"],
                    0,
                    stdout=json.dumps(
                        {"metadata": {"name": "sts-0"}, "spec": {"nodeName": "node-a"}, "status": {"phase": "Running"}}
                    ),
                    stderr="",
                ),
                subprocess.CompletedProcess(["kubectl"], 0, stdout="STS_READY boot=1234\n", stderr=""),
            ]
            with mock.patch.object(client, "run", side_effect=responses):
                pod = client.wait_for_pod_running("ns-test", "sts-0", timeout_s=5.0, interval_s=0.01, ready_log_marker="STS_READY")
            self.assertEqual(pod["spec"]["nodeName"], "node-a")

    def test_compute_class_selector_rendering_across_live_drivers(self) -> None:
        # 1. Explicit compute_class emits strictly cloud.google.com/compute-class without gke-accelerator/gke-spot.
        with mock.patch.dict("os.environ", {"HIBERNAUT_COMPUTE_CLASS": ""}, clear=False):
            tw_legacy = drivers_common.build_tripwire_job_manifest("tw", "ns", "example/img:v1")
            self.assertEqual(
                tw_legacy["spec"]["template"]["spec"]["nodeSelector"],
                {"cloud.google.com/gke-accelerator": "nvidia-l4", "cloud.google.com/gke-spot": "true"},
            )

            tw_cc = drivers_common.build_tripwire_job_manifest(
                "tw", "ns", "example/img:v1", compute_class="hibernaut-spot-l4"
            )
            self.assertEqual(
                tw_cc["spec"]["template"]["spec"]["nodeSelector"],
                {"cloud.google.com/compute-class": "hibernaut-spot-l4"},
            )

            ab_cc = drivers_common.build_cuinterpose_ab_job_manifest(
                "ab", "ns", "example/img:v1", enable_hibernaut=True, compute_class="auto"
            )
            self.assertEqual(
                ab_cc["spec"]["template"]["spec"]["nodeSelector"],
                {"cloud.google.com/compute-class": "hibernaut-spot-l4"},
            )

            t1_cc = drivers_tier_a.build_t1_sparse_shm_job_manifest(
                "t1", "ns", "example/img:v1", compute_class="hibernaut-spot-l4"
            )
            self.assertEqual(
                t1_cc["spec"]["template"]["spec"]["nodeSelector"],
                {"cloud.google.com/compute-class": "hibernaut-spot-l4"},
            )

            sts_cc = drivers_gate4.build_gate4d_statefulset_manifest(
                "sts", "ns", "example/img:v1", compute_class="hibernaut-spot-l4"
            )
            self.assertEqual(
                sts_cc["spec"]["template"]["spec"]["nodeSelector"],
                {"cloud.google.com/compute-class": "hibernaut-spot-l4"},
            )

            sku_h100 = drivers_gate5.build_single_sku_job_manifest(
                "ns",
                "example/img:v1",
                drivers_gate5.SKU_LEGS[1],
                gpu_count=1,
                compute_class="auto",
            )
            self.assertEqual(
                sku_h100["spec"]["template"]["spec"]["nodeSelector"],
                {"cloud.google.com/compute-class": "hibernaut-spot-h100"},
            )

            # 16-GPU A100 maps to hibernaut-spot-a100-mega in auto mode.
            self.assertEqual(
                drivers_common.build_gpu_spot_node_selector("nvidia-tesla-a100", compute_class="auto", gpu_count=16),
                {"cloud.google.com/compute-class": "hibernaut-spot-a100-mega"},
            )

        # 2. HIBERNAUT_COMPUTE_CLASS env var enables ComputeClass selection natively without wrappers.
        with mock.patch.dict("os.environ", {"HIBERNAUT_COMPUTE_CLASS": "auto"}, clear=False):
            cfg = drivers_common.DriverConfig(
                project="example-poc-project",
                cluster_prefix="hibernaut-eval",
                bucket_prefix="hibernaut-eval-snapshots",
                image="us-central1-docker.pkg.dev/example-poc-project/gke-hibernaut/gke-hibernaut:v0.1.5",
                bench_image="pytorch/pytorch:2.8.0-cuda12.8-cudnn9-runtime",
                results_dir=pathlib.Path("/tmp"),
            )
            self.assertEqual(cfg.resolve_compute_class("nvidia-a100-80gb", gpu_count=1), "hibernaut-spot-a100-80gb")
            self.assertEqual(
                drivers_common.build_gpu_spot_node_selector("nvidia-rtx-pro-6000", gpu_count=8),
                {"cloud.google.com/compute-class": "hibernaut-spot-rtx-pro-6000"},
            )

    def test_gate1_security_violation_matching_is_anchored_against_proxy_cmdline(self) -> None:
        # Echoed snapshot-restore-proxy cmdline containing the shell script must NEVER false-match SECURITY_VIOLATION.
        clean_with_proxy_echo = "\n".join(
            [
                '[snapshot-restore-proxy] starting pid=1 cmdline=["/bin/sh","-c","if [ -f /dev/shm/tripwire/hits.log ]; then\\n  echo \\"SECURITY_VIOLATION: $(cat /dev/shm/tripwire/hits.log)\\"\\n  exit 42\\nfi\\necho \\"TRIPWIRE_RESTORED_CLEAN ...\\""]',
                '  echo "SECURITY_VIOLATION: $(cat /dev/shm/tripwire/hits.log)"',
                "TRIPWIRE_READY boot_id=aaa sha256=111",
                "TRIPWIRE_RESTORED_CLEAN boot_id=bbb sha256=111 hits=0",
            ]
        )
        self.assertFalse(drivers_gate1.has_security_violation(clean_with_proxy_echo))
        self.assertTrue(drivers_gate1.is_tripwire_restore_clean(clean_with_proxy_echo))

        # Only echoed cmdline without a real TRIPWIRE_RESTORED_CLEAN line must NOT pass.
        proxy_echo_only = (
            '[snapshot-restore-proxy] cmdline=["/bin/sh","-c","echo TRIPWIRE_RESTORED_CLEAN"]\n'
            '  echo "TRIPWIRE_RESTORED_CLEAN boot_id=x"\n'
        )
        self.assertFalse(drivers_gate1.is_tripwire_restore_clean(proxy_echo_only))

        # Real anchored SECURITY_VIOLATION line must fail even if TRIPWIRE_RESTORED_CLEAN also appears.
        real_violation = "\n".join(
            [
                "TRIPWIRE_READY boot_id=aaa sha256=111",
                "SECURITY_VIOLATION: TRIPWIRE_EXEC bin=tar cap_eff=000001ffffffffff pid=99",
                "TRIPWIRE_RESTORED_CLEAN boot_id=bbb sha256=111 hits=0",
            ]
        )
        self.assertTrue(drivers_gate1.has_security_violation(real_violation))
        self.assertFalse(drivers_gate1.is_tripwire_restore_clean(real_violation))

    def test_sanitize_obj_fails_closed_on_dict_key_collision(self) -> None:
        prof = sdg.SanitizeProfile(
            internal_project_id="acme-internal-proj",
            internal_cluster_base="acme-hibernaut",
            internal_spot_training_base="acme-spot-training",
            internal_owner_ldap="jdoe_internal",
            internal_gke_repo="acme-internal-git",
            internal_sso_scheme="git-internal://",
            corp_email_domain="acme-corp.example",
            legacy_codename_word="oldcodename",
            internal_home_prefix="/work/users",
            internal_project_numbers=("111222333444",),
        )
        # Distinct IPs collapse to the same sanitized key.
        with self.assertRaises(ValueError) as ctx:
            sdg.sanitize_obj({"10.0.0.1": "a", "10.0.0.2": "b"}, profile=prof)
        self.assertNotIn("10.0.0.1", str(ctx.exception))
        self.assertNotIn("10.0.0.2", str(ctx.exception))

        # Nested collision via cluster prefix variants.
        with self.assertRaises(ValueError):
            sdg.sanitize_obj({"nested": {"acme-hibernaut-test-a": 1, "acme-hibernaut-a": 2}}, profile=prof)

        # JSON stringification collision (int vs str).
        with self.assertRaises(ValueError):
            sdg.sanitize_obj({1: "a", "1": "b"}, profile=prof)

        # save_sanitized_json refuses to write a partial file on collision.
        with tempfile.TemporaryDirectory() as tmpdir:
            out_path = pathlib.Path(tmpdir) / "out.json"
            with self.assertRaises(ValueError):
                sdg.save_sanitized_json(out_path, {"10.1.2.3": 1, "10.1.2.4": 2}, profile=prof)
            self.assertFalse(out_path.exists())

    def test_sanitize_and_validate_underscore_internal_identifiers(self) -> None:
        prof = sdg.SanitizeProfile(
            internal_project_id="acme-internal-proj",
            internal_cluster_base="acme-hibernaut",
            internal_spot_training_base="acme-spot-training",
            internal_owner_ldap="jdoe_internal",
            internal_gke_repo="acme-internal-git",
            internal_sso_scheme="git-internal://",
            corp_email_domain="acme-corp.example",
            legacy_codename_word="oldcodename",
            internal_home_prefix="/work/users",
            internal_project_numbers=("111222333444",),
        )
        raw_obj = {
            "standing_acme_hibernaut_clusters_count": 3,
            "cluster_underscore": "acme_hibernaut_test_usc1",
            "project_underscore": "acme_internal_proj",
            "spot_underscore": "acme_spot_training_c1",
            "repo_underscore": "acme_internal_git",
            "bucket_underscore": "acme_hibernaut_test_snapshots_eun1",
        }
        # Raw form must be rejected by validator.
        raw_errs = sdg.validate_sanitized_json_text(json.dumps(raw_obj), "raw.json", profile=prof)
        self.assertGreaterEqual(len(raw_errs), 4, msg=raw_errs)

        # Sanitized form must replace all underscore variants and pass validation.
        cleaned = sdg.sanitize_obj(raw_obj, profile=prof)
        self.assertIn("standing_hibernaut_eval_clusters_count", cleaned)
        rendered = json.dumps(cleaned)
        self.assertNotIn("acme_hibernaut", rendered)
        self.assertNotIn("acme_internal_proj", rendered)
        self.assertNotIn("acme_spot_training", rendered)
        self.assertNotIn("acme_internal_git", rendered)
        self.assertEqual(sdg.validate_sanitized_json_text(rendered, "clean.json", profile=prof), [])

    def test_underscore_configured_profile_and_alnum_suffix_and_truncated_prefix_guard(self) -> None:
        prof = sdg.SanitizeProfile(
            internal_project_id="acme_internal_proj",
            internal_team_bucket="acme-team-spot-snapshots",
            internal_cluster_base="acme_hibernaut",
            internal_spot_training_base="acme_spot_training",
            internal_gke_repo="acme-internal-git",
        )
        # Underscore-configured base matches both hyphen and underscore variants, plus alphanumeric suffix without _zone swallowing.
        sample = {
            "proj": "acme-internal-proj",
            "spot_alnum": "acme_spot_training1",
            "spot_ctx": "ctx_acme-spot-training-c1_zone",
            "cluster_hyphen": "acme-hibernaut-test-usc1",
        }
        cleaned = sdg.sanitize_obj(sample, profile=prof)
        self.assertEqual(cleaned["proj"], "<REDACTED_GCP_PROJECT>")
        self.assertEqual(cleaned["spot_alnum"], "hibernaut-eval-cluster")
        self.assertEqual(cleaned["spot_ctx"], "ctx_hibernaut-eval-cluster_zone")
        self.assertEqual(cleaned["cluster_hyphen"], "hibernaut-eval-usc1")
        self.assertEqual(sdg.validate_sanitized_json_text(json.dumps(cleaned), "clean.json", profile=prof), [])

        # Truncated >=8-char prefix at end-of-string or before quote is rejected; shorter prefix is allowed.
        for bad in (
            json.dumps({"line": 'bucket "acme-hiberna'}),
            json.dumps({"line": "acme_hiberna"}),
            json.dumps({"line": "acme-intern"}),
        ):
            errs = sdg.validate_sanitized_json_text(bad, "trunc.json", profile=prof)
            self.assertTrue(any("truncated internal identifier prefix" in e for e in errs), (bad, errs))
        self.assertEqual(sdg.validate_sanitized_json_text(json.dumps({"line": "acme-hi"}), "ok.json", profile=prof), [])

        # sanitize_and_truncate_line redacts the full line before slicing across the token boundary.
        raw_line = 'prefix "uploadBucket": "acme-hibernaut-test-snapshots-usc1"'
        cut = sdg.sanitize_and_truncate_line(raw_line, max_chars=36, profile=prof)
        self.assertEqual(len(cut), 36)
        self.assertNotIn("acme", cut)
        self.assertEqual(sdg.validate_sanitized_json_text(json.dumps({"line": cut}), "cut.json", profile=prof), [])


if __name__ == "__main__":
    unittest.main()
