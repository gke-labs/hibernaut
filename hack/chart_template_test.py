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
        ok = helm_template("--set", "controller.multiKueueStockoutHold.holdDuration=5m")
        self.assertEqual(ok.returncode, 0, msg=ok.stderr)

        for bad_dur in ("4s", "6m", "invalid"):
            with self.subTest(bad_dur=bad_dur):
                res = helm_template("--set", f"controller.multiKueueStockoutHold.holdDuration={bad_dur}")
                self.assertNotEqual(res.returncode, 0)
                self.assertIn("controller.multiKueueStockoutHold.holdDuration", res.stderr)


if __name__ == "__main__":
    unittest.main()
