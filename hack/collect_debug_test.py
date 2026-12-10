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
                    fake_jwt_tok = ".".join(
                        [
                            "eyJ" + "hbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9",
                            "eyJ" + "zdWIiOiIxMjM0NTY3ODkwIn0",
                            "c2lnbmF0dXJlMTIzNDU2Nzg5MA",
                        ]
                    )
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
if [[ "$args" == *"get pods -n hibernaut-system -l app in (hibernaut-agent,hibernaut-agent-cpu)"* ]]; then
  echo "hibernaut-agent-xyz gpu-node-1"
  echo "hibernaut-agent-cpu-abc cpu-node-1"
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
echo "Authorization: Bearer {fake_jwt_tok}"
echo "x-hibernaut-prestop-token: prestop-hmac-secret-999"
echo "https://storage.googleapis.com/bkt/obj?X-Goog-Signature=deadbeefcafebabe&X-Goog-Credential=sa@proj"
""",
                        encoding="utf-8",
                    )
                    fake_kubectl.chmod(0o755)
                    fake_helm = bin_dir / "helm"
                    fake_helm.write_text("#!/usr/bin/env bash\nexit 1\n", encoding="utf-8")
                    fake_helm.chmod(0o755)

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

                    cpu_metrics_file = out_dir / "metrics" / "hibernaut-agent-cpu-abc-cpu-node-1-metrics.txt"
                    self.assertTrue(cpu_metrics_file.is_file(), "cpu agent metrics file missing")
                    cpu_metrics_txt = cpu_metrics_file.read_text(encoding="utf-8")
                    self.assertIn("hibernaut_kubelet_noncritical_grace_seconds 115", cpu_metrics_txt)
                    self.assertNotIn(fake_oauth_metric, cpu_metrics_txt)

                    grace_summary = (out_dir / "cluster" / "nodes-kubelet-grace-summary.txt").read_text(encoding="utf-8")
                    self.assertIn("gpu-node-1\tnoncritical_grace_seconds=115\tinsufficient=0", grace_summary)
                    self.assertIn("cpu-node-1\tnoncritical_grace_seconds=115\tinsufficient=0", grace_summary)

                    events_txt = (out_dir / "namespace" / "events.txt").read_text(encoding="utf-8")
                    self.assertNotIn("eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9", events_txt)
                    self.assertNotIn("prestop-hmac-secret-999", events_txt)
                    self.assertNotIn("deadbeefcafebabe", events_txt)
            finally:
                srv.shutdown()

    def test_all_15_secret_redaction_patterns_preserved(self) -> None:
        fake_oauth_tok = "ya29" + ".a0AfB_byC_secret_oauth_token_04"
        fake_bearer_jwt = ".".join(
            [
                "eyJ" + "hbGciOiJIUzI1NiJ9",
                "eyJ" + "pc3MiOiJ0ZXN0In0",
                "SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c",
            ]
        )
        fake_bare_jwt = ".".join(
            [
                "eyJ" + "hbGciOiJIUzI1NiJ9",
                "eyJ" + "hdWQiOiJna2UifQ",
                "c2lnbmF0dXJlX3Rva2VuXzEyMzQ1Njc4",
            ]
        )
        raw_payload = "\n".join(
            [
                "Authorization: Bearer secret-bearer-tok-01",
                f"Bearer {fake_bearer_jwt}",
                f"bare_jwt={fake_bare_jwt}",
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
if [[ "$args" == *"get pods -n hibernaut-system -l app in (hibernaut-agent,hibernaut-agent-cpu)"* ]]; then
  echo "hibernaut-agent-hung gpu-node-hung"
  exit 0
fi
if [[ "$args" == *"config view"* ]]; then echo "tester-ns"; exit 0; fi
exit 0
""",
                        encoding="utf-8",
                    )
                    fake_kubectl.chmod(0o755)
                    fake_helm = bin_dir / "helm"
                    fake_helm.write_text("#!/usr/bin/env bash\nexit 1\n", encoding="utf-8")
                    fake_helm.chmod(0o755)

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

    def test_s3_aws_sigv4_userinfo_and_safe_env_redactions(self) -> None:
        raw_log_and_headers = "\n".join(
            [
                "Authorization: AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20261127/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=fe5f80f77d5fa3beca038a248ff027d0445342fe2855ddc963176630326f1024",
                "X-Amz-Security-Token: FwoGZXIvYXdzEBYaD_session_tok_secret_01",
                "X-Amz-Signature: sigv4_header_sig_secret_02",
                "X-Amz-Credential: AKIAHEADERCRED02/20261127/us-west-2/s3/aws4_request",
                "s3_presigned=https://s3.us-east-1.amazonaws.com/bkt/key?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAQUERYCRED%2F20261127&X-Amz-Security-Token=query_sec_tok_03&X-Amz-Signature=query_sig_04&continuation-token=cont_tok_secret_05",
                "endpoint=http://minioadmin:miniosecretpass06@minio.minio.svc:9000/hibernaut/state.json",
                "endpoint_at_in_pass=http://minioadmin:p@ssw0rdAtSecret15@minio.minio.svc:9000/hibernaut/state.json",
                '{"level":"error","Authorization":"AWS4-HMAC-SHA256 Credential=AKIALOGJSON16/20261127/us-east-1/s3/aws4_request, Signature=logjsonsig17"}',
                "<ListBucketResult><NextContinuationToken>xml_next_cont_secret_18</NextContinuationToken></ListBucketResult>",
                "AWS_ACCESS_KEY_ID=AKIAINLINEKEY07",
                'AWS_SECRET_ACCESS_KEY="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY08"',
                "AWS_SESSION_TOKEN=IQoJb3JpZ2luX2VjE_inline_sess_09",
                "continuation-token: header_cont_tok_10",
            ]
        )
        redacted_text = run_redact(raw_log_and_headers)
        for secret in (
            "AKIAIOSFODNN7EXAMPLE",
            "fe5f80f77d5fa3beca038a248ff027d0445342fe2855ddc963176630326f1024",
            "FwoGZXIvYXdzEBYaD_session_tok_secret_01",
            "sigv4_header_sig_secret_02",
            "AKIAHEADERCRED02",
            "AKIAQUERYCRED",
            "query_sec_tok_03",
            "query_sig_04",
            "cont_tok_secret_05",
            "minioadmin:miniosecretpass06",
            "miniosecretpass06",
            "ssw0rdAtSecret15",
            "AKIALOGJSON16",
            "logjsonsig17",
            "xml_next_cont_secret_18",
            "AKIAINLINEKEY07",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY08",
            "IQoJb3JpZ2luX2VjE_inline_sess_09",
            "header_cont_tok_10",
        ):
            self.assertNotIn(secret, redacted_text, f"Leaked S3/AWS secret in text mode: {secret}")

        json_payload = json.dumps(
            {
                "headers": {
                    "Authorization": "AWS4-HMAC-SHA256 Credential=AKIAJSONCRED/20261127/us-east-1/s3/aws4_request, Signature=abcdef012345",
                    "X-Amz-Security-Token": "json-amz-sec-tok-11",
                    "continuation-token": "json-cont-tok-12",
                },
                "AWS_SECRET_ACCESS_KEY": "json-aws-secret-13",
                "controller": {
                    "env": [
                        {"name": "HIBERNAUT_STORAGE_PROVIDER", "value": "s3"},
                        {"name": "S3_BUCKET", "value": "prod-s3-bkt"},
                        {"name": "S3_REGION", "value": "eu-west-1"},
                        {"name": "S3_FORCE_PATH_STYLE", "value": "true"},
                        {"name": "S3_ALLOW_INSECURE_HTTP", "value": "false"},
                        {"name": "S3_ALLOWED_BUCKETS", "value": "peer-s3-1,peer-s3-2"},
                        {"name": "GCS_PROTOCOL", "value": "auto"},
                        {"name": "HIBERNAUT_DEFAULT_MAX_FALLBACK_SNAPSHOTS", "value": "0"},
                        {"name": "HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE", "value": "4h"},
                        {"name": "HIBERNAUT_SUSPENDED_POD_RETENTION_SECONDS", "value": "86400"},
                        {"name": "AWS_SECRET_ACCESS_KEY", "value": "env-aws-secret-14"},
                    ]
                },
            }
        )
        redacted_json = run_redact(json_payload)
        for secret in ("AKIAJSONCRED", "json-amz-sec-tok-11", "json-cont-tok-12", "json-aws-secret-13", "env-aws-secret-14"):
            self.assertNotIn(secret, redacted_json, f"Leaked S3/AWS secret in JSON mode: {secret}")
        parsed_out = json.loads(redacted_json)
        env_map = {item["name"]: item["value"] for item in parsed_out["controller"]["env"]}
        self.assertEqual(
            env_map,
            {
                "HIBERNAUT_STORAGE_PROVIDER": "s3",
                "S3_BUCKET": "prod-s3-bkt",
                "S3_REGION": "eu-west-1",
                "S3_FORCE_PATH_STYLE": "true",
                "S3_ALLOW_INSECURE_HTTP": "false",
                "S3_ALLOWED_BUCKETS": "peer-s3-1,peer-s3-2",
                "GCS_PROTOCOL": "auto",
                "HIBERNAUT_DEFAULT_MAX_FALLBACK_SNAPSHOTS": "0",
                "HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE": "4h",
                "HIBERNAUT_SUSPENDED_POD_RETENTION_SECONDS": "86400",
                "AWS_SECRET_ACCESS_KEY": "[REDACTED]",
            },
        )

    def test_cpu_agent_selector_dry_run_and_node_class_env_allowlist(self) -> None:
        dry_run = subprocess.run(
            ["bash", str(COLLECT_DEBUG), "--dry-run", "--namespace", "ml-spot"],
            check=True,
            capture_output=True,
            text=True,
        )
        self.assertIn("agent_selector:      app in (hibernaut-agent,hibernaut-agent-cpu)", dry_run.stdout)
        self.assertIn("-l 'app in (hibernaut-agent,hibernaut-agent-cpu)'", dry_run.stdout)

        json_payload = json.dumps(
            {
                "spec": {
                    "containers": [
                        {
                            "name": "hibernaut-agent",
                            "env": [
                                {"name": "HIBERNAUT_NODE_CLASS", "value": "cpu"},
                                {"name": "UNLISTED_SECRET_TOKEN", "value": "secret-cpu-token-42"},
                            ],
                        }
                    ]
                }
            }
        )
        redacted_json = json.loads(run_redact(json_payload))
        env_map = {item["name"]: item["value"] for item in redacted_json["spec"]["containers"][0]["env"]}
        self.assertEqual(env_map["HIBERNAUT_NODE_CLASS"], "cpu")
        self.assertEqual(env_map["UNLISTED_SECRET_TOKEN"], "[REDACTED]")

        describe_payload = """Name: hibernaut-agent-cpu-abc
Namespace: hibernaut-system
Containers:
  hibernaut-agent:
    Environment:
      HIBERNAUT_NODE_CLASS: cpu
      UNLISTED_SECRET_TOKEN: secret-describe-token-99
"""
        redacted_describe = run_redact(describe_payload)
        self.assertIn("HIBERNAUT_NODE_CLASS: cpu", redacted_describe)
        self.assertNotIn("secret-describe-token-99", redacted_describe)
        self.assertIn("UNLISTED_SECRET_TOKEN: [REDACTED]", redacted_describe)


if __name__ == "__main__":
    unittest.main()
