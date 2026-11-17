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
"""Automated redaction unit tests for hack/collect-debug.sh (--redact-stdin)."""

from __future__ import annotations

import json
import pathlib
import subprocess
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
COLLECT_DEBUG = REPO_ROOT / "hack" / "collect-debug.sh"


def run_redact(raw_input: str) -> str:
    proc = subprocess.run(
        ["bash", str(COLLECT_DEBUG), "--redact-stdin"],
        input=raw_input,
        check=True,
        capture_output=True,
        text=True,
    )
    return proc.stdout


class CollectDebugRedactionTest(unittest.TestCase):
    def test_helm_computed_values_redacts_controller_and_agent_extra_env(self) -> None:
        sample_helm_values = """# Command: helm get values gke-hibernaut -n hibernaut-system --all
# Captured-UTC: 2026-11-15T04:00:00Z
COMPUTED VALUES:
controller:
  replicas: 2
  extraEnv:
    - name: CUSTOM_ENDPOINT_HEADER
      value: "super-secret-custom-header-value-123"
    - name: MY_WEBHOOK_SECRET
      value: "whsec_live_9876543210abcdef"
    - name: NCCL_DEBUG
      value: "INFO"
agent:
  gpuNodesOnly: true
  extraEnv:
    - name: CUSTOM_STORAGE_API_KEY
      value: "ak_live_custom_storage_secret_456"
    - name: GCS_BUCKET
      value: "eval-snapshots-bucket"
"""
        redacted = run_redact(sample_helm_values)
        self.assertNotIn("super-secret-custom-header-value-123", redacted)
        self.assertNotIn("whsec_live_9876543210abcdef", redacted)
        self.assertNotIn("ak_live_custom_storage_secret_456", redacted)
        self.assertIn("CUSTOM_ENDPOINT_HEADER", redacted)
        self.assertIn("MY_WEBHOOK_SECRET", redacted)
        self.assertIn("CUSTOM_STORAGE_API_KEY", redacted)
        self.assertIn("[REDACTED]", redacted)
        # Explicitly allowlisted diagnostic variables remain readable.
        self.assertIn("NCCL_DEBUG", redacted)
        self.assertIn("INFO", redacted)
        self.assertIn("eval-snapshots-bucket", redacted)

    def test_json_and_fallback_line_sanitizer_redact_extra_env(self) -> None:
        json_input = json.dumps(
            {
                "controller": {
                    "extraEnv": [
                        {"name": "CUSTOM_ENDPOINT_HEADER", "value": "json-secret-header-789"},
                        {"name": "HIBERNAUT_AGENT_PORT", "value": "18443"},
                    ]
                },
                "agent": {
                    "extraEnv": {
                        "UNSTRUCTURED_MAP_SECRET": "map-secret-value-321",
                        "NCCL_DEBUG": "WARN",
                    }
                },
            }
        )
        redacted_json = run_redact(json_input)
        self.assertNotIn("json-secret-header-789", redacted_json)
        self.assertNotIn("map-secret-value-321", redacted_json)
        self.assertIn("18443", redacted_json)
        self.assertIn("WARN", redacted_json)

        # Force fallback line-by-line mode via non-YAML helm status header prefix.
        fallback_input = """NAME: gke-hibernaut
STATUS: deployed
USER-SUPPLIED VALUES:
controller:
  extraEnv:
    - name: CUSTOM_ENDPOINT_HEADER
      value: fallback-secret-999
    - name: NCCL_DEBUG
      value: INFO
"""
        redacted_fallback = run_redact(fallback_input)
        self.assertNotIn("fallback-secret-999", redacted_fallback)
        self.assertIn("CUSTOM_ENDPOINT_HEADER", redacted_fallback)
        self.assertIn("[REDACTED]", redacted_fallback)
        self.assertIn("INFO", redacted_fallback)


if __name__ == "__main__":
    unittest.main()
