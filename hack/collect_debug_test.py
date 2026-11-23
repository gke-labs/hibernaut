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

import http.server
import json
import os
import pathlib
import socketserver
import subprocess
import tempfile
import threading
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

    def test_slow_dns_endpoint_port_forward_and_pure_bash_devtcp_fallback_preserve_redactions(self) -> None:
        fake_oauth_metric = "ya29" + ".a0AfH6SM_fake_oauth_leak"
        sample_metrics = (
            "# HELP hibernaut_kubelet_noncritical_grace_seconds Kubelet grace.\n"
            "hibernaut_kubelet_noncritical_grace_seconds 115\n"
            "hibernaut_kubelet_grace_insufficient 0\n"
            f'hibernaut_checkpoints_total{{result="success",token="{fake_oauth_metric}"}} 3\n'
        )

        class MetricsHandler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                body = sample_metrics.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; version=0.0.4")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, fmt: str, *args: object) -> None:
                return

        with socketserver.TCPServer(("127.0.0.1", 0), MetricsHandler) as srv:
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            try:
                with tempfile.TemporaryDirectory() as td:
                    td_path = pathlib.Path(td)
                    bin_dir = td_path / "bin"
                    out_dir = td_path / "bundle"
                    bin_dir.mkdir()

                    # Fake kubectl that fails raw proxy, simulates a 2.6s --dns-endpoint
                    # port-forward startup (> legacy 2s window, within 8s poll), and serves
                    # minimal pod/node metadata containing sensitive tokens to verify redaction.
                    fake_kubectl = bin_dir / "kubectl"
                    fake_kubectl.write_text(
                        f"""#!/usr/bin/env bash
set -euo pipefail
args="$*"
if [[ "$args" == *"get --raw"* ]]; then
  exit 1
fi
if [[ "$args" == *"port-forward"* ]]; then
  sleep 2.6
  echo "Forwarding from 127.0.0.1:{port} -> 2113"
  sleep 10
  exit 0
fi
if [[ "$args" == *"get pods -n hibernaut-system -l app=hibernaut-agent"* ]]; then
  echo "hibernaut-agent-xyz gpu-node-1"
  exit 0
fi
if [[ "$args" == *"get pods -n hibernaut-system"* ]]; then
  exit 0
fi
if [[ "$args" == *"config view"* ]]; then
  echo "tester-ns"
  exit 0
fi
if [[ "$args" == *"get pods"* && "$args" == *"custom-columns=:metadata.name"* ]]; then
  exit 0
fi
echo "Authorization: Bearer eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.c2lnbmF0dXJlMTIzNDU2Nzg5MA"
echo "x-hibernaut-prestop-token: prestop-hmac-secret-999"
echo "https://storage.googleapis.com/bkt/obj?X-Goog-Signature=deadbeefcafebabe&X-Goog-Credential=sa@proj"
""",
                        encoding="utf-8",
                    )
                    fake_kubectl.chmod(0o755)

                    env = dict(os.environ)
                    env["PATH"] = f"{bin_dir}:{env.get('PATH', '')}"
                    env["HIBERNAUT_DEBUG_FORCE_DEVTCP"] = "true"

                    subprocess.run(
                        [
                            "bash",
                            str(COLLECT_DEBUG),
                            "--namespace",
                            "tester-ns",
                            "--output",
                            str(out_dir),
                        ],
                        env=env,
                        check=True,
                        capture_output=True,
                        text=True,
                        timeout=30,
                    )

                    metrics_file = out_dir / "metrics" / "hibernaut-agent-xyz-gpu-node-1-metrics.txt"
                    self.assertTrue(metrics_file.is_file(), "agent metrics file missing")
                    metrics_txt = metrics_file.read_text(encoding="utf-8")
                    self.assertIn("hibernaut_kubelet_noncritical_grace_seconds 115", metrics_txt)
                    self.assertIn("hibernaut_checkpoints_total", metrics_txt)
                    self.assertNotIn(fake_oauth_metric, metrics_txt)
                    self.assertIn("[REDACTED]", metrics_txt)

                    grace_summary = (out_dir / "cluster" / "nodes-kubelet-grace-summary.txt").read_text(encoding="utf-8")
                    self.assertIn("gpu-node-1\tnoncritical_grace_seconds=115\tinsufficient=0", grace_summary)

                    events_txt = (out_dir / "namespace" / "events.txt").read_text(encoding="utf-8")
                    self.assertNotIn("eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9", events_txt)
                    self.assertNotIn("prestop-hmac-secret-999", events_txt)
                    self.assertNotIn("deadbeefcafebabe", events_txt)
            finally:
                srv.shutdown()

    def test_all_15_secret_redaction_patterns_preserved(self) -> None:
        fake_oauth_tok = "ya29" + ".a0AfB_byC_secret_oauth_token_04"
        raw_payload = "\n".join(
            [
                "Authorization: Bearer secret-bearer-tok-01",
                "Bearer eyJhbGciOiJIUzI1NiJ9.eyJpc3MiOiJ0ZXN0In0.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c",
                "bare_jwt=eyJhbGciOiJIUzI1NiJ9.eyJhdWQiOiJna2UifQ.c2lnbmF0dXJlX3Rva2VuXzEyMzQ1Njc4",
                f"oauth={fake_oauth_tok}",
                "url1=https://storage.googleapis.com/b/o?access_token=tok05&X-Goog-Signature=sig06&X-Goog-Credential=cred07&upload_id=up08&pageToken=pg09",
                "X-Hibernaut-Prestop-Token: prestop_secret_10",
                '{"access_token": "json_access_tok_11"}',
                "prestop-hmac-key: hmac_secret_12",
                "manifest-hmac-key: manifest_secret_13",
                "previous-manifest-hmac-key: prev_manifest_secret_14",
                "HIBERNAUT_PRESTOP_HMAC_KEY=env_hmac_secret_15",
            ]
        )
        redacted = run_redact(raw_payload)
        for leak in (
            "secret-bearer-tok-01",
            "SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c",
            "c2lnbmF0dXJlX3Rva2VuXzEyMzQ1Njc4",
            fake_oauth_tok,
            "tok05",
            "sig06",
            "cred07",
            "up08",
            "pg09",
            "prestop_secret_10",
            "json_access_tok_11",
            "hmac_secret_12",
            "manifest_secret_13",
            "prev_manifest_secret_14",
            "env_hmac_secret_15",
        ):
            self.assertNotIn(leak, redacted, f"Leaked secret pattern: {leak}")

    def test_devtcp_stalled_stream_times_out_cleanly_without_hanging(self) -> None:
        stop_ev = threading.Event()

        class StalledHandler(socketserver.BaseRequestHandler):
            def handle(self) -> None:
                stop_ev.wait(timeout=5.0)

        with socketserver.TCPServer(("127.0.0.1", 0), StalledHandler) as srv:
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            try:
                with tempfile.TemporaryDirectory() as td:
                    td_path = pathlib.Path(td)
                    bin_dir = td_path / "bin"
                    out_dir = td_path / "bundle"
                    bin_dir.mkdir()

                    fake_kubectl = bin_dir / "kubectl"
                    fake_kubectl.write_text(
                        f"""#!/usr/bin/env bash
set -euo pipefail
args="$*"
if [[ "$args" == *"get --raw"* ]]; then exit 1; fi
if [[ "$args" == *"port-forward"* ]]; then
  echo "Forwarding from 127.0.0.1:{port} -> 2113"
  sleep 5
  exit 0
fi
if [[ "$args" == *"get pods -n hibernaut-system -l app=hibernaut-agent"* ]]; then
  echo "hibernaut-agent-hung gpu-node-hung"
  exit 0
fi
if [[ "$args" == *"config view"* ]]; then echo "tester-ns"; exit 0; fi
exit 0
""",
                        encoding="utf-8",
                    )
                    fake_kubectl.chmod(0o755)

                    env = dict(os.environ)
                    env["PATH"] = f"{bin_dir}:{env.get('PATH', '')}"
                    env["HIBERNAUT_DEBUG_FORCE_DEVTCP"] = "true"
                    env["HIBERNAUT_DEBUG_PF_POLLS"] = "2"
                    env["HIBERNAUT_DEBUG_PF_SLEEP"] = "0.1"
                    env["HIBERNAUT_DEBUG_DEVTCP_READ_TIMEOUT"] = "1"

                    subprocess.run(
                        ["bash", str(COLLECT_DEBUG), "--namespace", "tester-ns", "--output", str(out_dir)],
                        env=env,
                        check=True,
                        capture_output=True,
                        text=True,
                        timeout=12,
                    )
                    metrics_file = out_dir / "metrics" / "hibernaut-agent-hung-gpu-node-hung-metrics.txt"
                    self.assertTrue(metrics_file.is_file())
                    self.assertIn("[skipped:", metrics_file.read_text(encoding="utf-8"))
            finally:
                stop_ev.set()
                srv.shutdown()


if __name__ == "__main__":
    unittest.main()
