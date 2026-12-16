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
"""Unit tests for test/live/sdk_compat_gate.py (no live cluster required)."""

from __future__ import annotations

import http.client
import importlib.util
import json
import pathlib
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

_LIVE_DIR = pathlib.Path(__file__).resolve().parent
if str(_LIVE_DIR) not in sys.path:
    sys.path.insert(0, str(_LIVE_DIR))

_MOD_PATH = _LIVE_DIR / "sdk_compat_gate.py"
_SPEC = importlib.util.spec_from_file_location("sdk_compat_gate", _MOD_PATH)
assert _SPEC and _SPEC.loader
scg = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = scg
_SPEC.loader.exec_module(scg)

import single_digest_gates as sdg  # pylint: disable=wrong-import-position


class SdkCompatGateTest(unittest.TestCase):
    def test_case_registry_completeness_and_syntax(self) -> None:
        self.assertEqual(
            scg.ALL_CASES,
            ("gcs", "hf_streaming", "grpc", "otel", "wandb", "token_refresh"),
        )
        for case in scg.ALL_CASES:
            self.assertIn(case, scg.CASE_DESCRIPTIONS)
            self.assertTrue(scg.CASE_DESCRIPTIONS[case].strip())
            self.assertIn(case, scg.CASE_PIP_PACKAGES)
            self.assertTrue(scg.CASE_PIP_PACKAGES[case])
            # Embedded client script must compile cleanly (catches scope errors like nonlocal at module scope).
            compile(scg._workload_script(case), f"<{case}>", "exec")  # pylint: disable=protected-access
        compile(scg._MOCK_GRPC_SERVER_SCRIPT, "<mock_grpc_server>", "exec")  # pylint: disable=protected-access
        compile(scg._MOCK_HTTP_SERVICES_SCRIPT, "<mock_http_services>", "exec")  # pylint: disable=protected-access

    def test_parse_cases_and_node_selectors(self) -> None:
        self.assertEqual(scg.parse_cases(None), list(scg.ALL_CASES))
        self.assertEqual(scg.parse_cases(["gcs,otel", "otel,grpc"]), ["gcs", "otel", "grpc"])
        self.assertEqual(scg.parse_cases(["grpc", "all"]), list(scg.ALL_CASES))
        with self.assertRaises(ValueError):
            scg.parse_cases(["gcs,nonexistent"])
        self.assertEqual(scg.parse_node_selectors(None), {"hibernaut-enabled": "true"})
        self.assertEqual(scg.parse_node_selectors(["a=1", "b=two"]), {"a": "1", "b": "two"})
        with self.assertRaises(ValueError):
            scg.parse_node_selectors(["missing-equals"])

    def test_cli_validation_and_dry_run(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = pathlib.Path(tmp) / "report.json"
            rc = scg.main(["--dry-run", "--cases", "gcs,token_refresh", "--output", str(out)])
            self.assertEqual(rc, 0)
            data = json.loads(out.read_text(encoding="utf-8"))
            self.assertEqual(data["gate"], "sdk-compat-gate")
            self.assertEqual(data["overall_status"], "NOT_RUN")
            self.assertTrue(data["dry_run"])
            self.assertEqual(data["requested_cases"], ["gcs", "token_refresh"])
            self.assertEqual(data["summary"], {"total": 2, "executed": 0, "passed": 0, "failed": 0})
            self.assertTrue(all(c["executed"] is False and c["passed"] is None for c in data["cases"]))

        # Live gcs case without --bucket fails CLI validation.
        with self.assertRaises(SystemExit):
            scg.parse_args(["--cases", "gcs"])
        # Non-strict token wait fails CLI validation.
        with self.assertRaises(SystemExit):
            scg.parse_args(["--dry-run", "--token-ttl", "60", "--token-wait", "60"])
        # Non-gcs live case does not require --bucket.
        cfg = scg.parse_args(["--cases", "grpc,otel", "--no-cleanup", "--token-ttl", "30", "--token-wait", "35"])
        self.assertEqual(cfg.cases, ["grpc", "otel"])
        self.assertFalse(cfg.cleanup)

    def test_manifests_satisfy_hibernaut_contract(self) -> None:
        mocks = scg.build_mock_service_manifests("sdk-ns", "python:3.11-slim", token_ttl_seconds=60)
        self.assertEqual(set(mocks.keys()), {"grpc", "otel", "wandb", "token_refresh"})
        for case, objs in mocks.items():
            self.assertEqual(len(objs), 2, case)
            self.assertEqual(objs[0]["kind"], "Pod")
            self.assertEqual(objs[1]["kind"], "Service")
            self.assertEqual(objs[0]["metadata"]["namespace"], "sdk-ns")
            # Mock servers must not opt into Hibernaut.
            self.assertNotIn("hibernaut.gke.io/enabled", objs[0]["metadata"]["labels"])

        job = scg.build_case_job_manifest(
            case="gcs",
            namespace="sdk-ns",
            run_id="abcd1234",
            image="python:3.11-slim",
            node_selector={"hibernaut-enabled": "true"},
            source_node="node-a",
            bucket="example-bucket",
            service_account="workload-sa",
        )
        self.assertEqual(job["spec"]["podReplacementPolicy"], "Failed")
        tmpl = job["spec"]["template"]
        self.assertEqual(tmpl["metadata"]["labels"]["hibernaut.gke.io/enabled"], "true")
        self.assertEqual(tmpl["metadata"]["annotations"]["hibernaut.gke.io/fallback-policy"], "Fail")
        self.assertEqual(tmpl["spec"]["restartPolicy"], "Never")
        self.assertEqual(tmpl["spec"]["serviceAccountName"], "workload-sa")
        self.assertEqual(tmpl["spec"]["containers"][0]["resources"]["limits"]["memory"], "2Gi")
        # Uses preferred affinity (not required) so replacement Pod can restore on node-b.
        self.assertIn("preferredDuringSchedulingIgnoredDuringExecution", tmpl["spec"]["affinity"]["nodeAffinity"])

    def test_mock_otel_collector_state(self) -> None:
        st = scg.MockOtlpCollectorState()
        st.record(b"trace-payload sdk-gate-pre-1", ("sdk-gate-pre-1", "sdk-gate-post-1"))
        self.assertFalse(st.has_markers(("sdk-gate-pre-1", "sdk-gate-post-1")))
        st.record(b"trace-payload sdk-gate-post-1", ("sdk-gate-pre-1", "sdk-gate-post-1"))
        snap = st.status(("sdk-gate-pre-1", "sdk-gate-post-1"))
        self.assertEqual(snap["request_count"], 2)
        self.assertTrue(snap["all_markers_found"])
        self.assertEqual(snap["markers_found"], ["sdk-gate-post-1", "sdk-gate-pre-1"])

    def test_mock_token_issuer_expiry_and_refresh(self) -> None:
        with self.assertRaises(ValueError):
            scg.MockTokenIssuerState(ttl_seconds=0)
        issuer = scg.MockTokenIssuerState(ttl_seconds=60)
        r1 = issuer.issue(now=1000.0)
        self.assertEqual(r1["expires_in"], 60)
        self.assertEqual(r1["token_seq"], 1)
        code, body = issuer.validate(f"Bearer {r1['access_token']}", now=1059.0)
        self.assertEqual(code, 200)
        self.assertTrue(body["ok"])
        code_exp, body_exp = issuer.validate(f"Bearer {r1['access_token']}", now=1065.0)
        self.assertEqual(code_exp, 401)
        self.assertEqual(body_exp["error"], "token_expired")
        r2 = issuer.issue(now=1065.0)
        self.assertNotEqual(r1["access_token"], r2["access_token"])
        self.assertEqual(r2["token_seq"], 2)
        code2, _ = issuer.validate(f"Bearer {r2['access_token']}", now=1070.0)
        self.assertEqual(code2, 200)
        code_bad, _ = issuer.validate("Basic abc", now=1070.0)
        self.assertEqual(code_bad, 401)

    def test_mock_wandb_server_state(self) -> None:
        st = scg.MockWandbServerState()
        svc_host = "sdk-wandb-mock.sdk-ns.svc.cluster.local:8080"
        gql = st.record_request(
            "/graphql",
            json.dumps(
                {
                    "operationName": "CreateRunFiles",
                    "query": "mutation CreateRunFiles { createRunFiles { runID files { name uploadUrl } } }",
                    "variables": {
                        "entity": "sdk-gate",
                        "project": "sdk-gate",
                        "run": "r1",
                        "files": ["wandb-summary.json", "media/a b.txt"],
                    },
                }
            ).encode("utf-8"),
            host=svc_host,
        )
        self.assertIn("viewer", gql["data"])
        crf = gql["data"]["createRunFiles"]
        self.assertEqual(crf["uploadHeaders"], [])
        self.assertEqual(len(crf["files"]), 2)
        self.assertEqual(crf["files"][0]["uploadUrl"], f"http://{svc_host}/uploads/wandb-summary.json")
        self.assertEqual(crf["files"][1]["uploadUrl"], f"http://{svc_host}/uploads/media%2Fa%20b.txt")
        self.assertNotIn("127.0.0.1", crf["files"][0]["uploadUrl"])
        edges = gql["data"]["project"]["run"]["files"]["edges"]
        self.assertEqual(edges[0]["node"]["uploadUrl"], f"http://{svc_host}/uploads/wandb-summary.json")
        self.assertEqual(gql["data"]["model"]["bucket"]["files"]["edges"][0]["node"]["name"], "wandb-summary.json")
        fs = st.record_request("/files/sdk-gate/sdk-gate/r1/file_stream", b'{"markers":["wandb-pre-1","wandb-post-1"]}')
        self.assertIn("limits", fs)
        up = st.record_request("/uploads/wandb-summary.json", b'{"loss":0.25}', method="PUT", host=svc_host)
        self.assertTrue(up["ok"])
        snap = st.status(("wandb-pre-1", "wandb-post-1"))
        self.assertEqual(snap["total_requests"], 3)
        self.assertEqual(snap["file_uploads"], 1)
        self.assertEqual(snap["upload_bytes"], len(b'{"loss":0.25}'))
        self.assertEqual(snap["uploaded_files"], [{"path": "/uploads/wandb-summary.json", "bytes": 13}])
        self.assertEqual(snap["markers_found"], ["wandb-post-1", "wandb-pre-1"])

    def test_report_schema_and_sanitization(self) -> None:
        prof = sdg.SanitizeProfile(
            internal_project_id="acme-proj",
            internal_cluster_base="acme-hibernaut",
            internal_owner_ldap="evalowner",
            corp_email_domain="corp.example",
            internal_project_numbers=("123456789012",),
        )
        raw = scg.build_report(
            context="gke_acme-proj_us-central1_acme-hibernaut-test-1",
            namespace="sdk-ns",
            cases=["gcs", "grpc"],
            results=[
                {"case": "gcs", "executed": True, "passed": True, "detail": "ok 10.1.2.3 \u2014 done"},
                {"case": "grpc", "executed": True, "passed": False, "error": "evalowner@corp.example failed"},
            ],
            dry_run=False,
            run_id="deadbeef",
        )
        self.assertEqual(raw["overall_status"], "FAIL")
        self.assertEqual(raw["summary"], {"total": 2, "executed": 2, "passed": 1, "failed": 1})
        with tempfile.TemporaryDirectory() as tmp:
            out = pathlib.Path(tmp) / "sanitized.json"
            cleaned = scg.save_sanitized_report(raw, out, profile=prof)
            text = out.read_text(encoding="utf-8")
            self.assertNotIn("acme-proj", text)
            self.assertNotIn("10.1.2.3", text)
            self.assertNotIn("\u2014", text)
            self.assertNotIn("evalowner", text)
            self.assertEqual(sdg.validate_sanitized_json_text(text, profile=prof), [])
            self.assertEqual(cleaned["overall_status"], "FAIL")

    def test_protected_namespaces_and_preexisting_psa_without_relabeling(self) -> None:
        for bad_ns in ("default", "kube-system", "kube-public", "kube-node-lease", "hibernaut-system", ""):
            with self.assertRaises(ValueError):
                scg.validate_namespace_name(bad_ns)
            with self.assertRaises(SystemExit):
                scg.parse_args(["--dry-run", "--namespace", bad_ns or "default"])

        # Pre-existing compatible namespace: must NOT apply/relabel, returns created=False.
        calls: list[list[str]] = []

        def fake_run_ok(args, stdin_text=None, check=True, timeout=None):
            calls.append(list(args))
            if args[:3] == ["get", "namespace", "shared-ns"]:
                payload = {
                    "metadata": {
                        "name": "shared-ns",
                        "labels": {
                            "pod-security.kubernetes.io/enforce": "baseline",
                            "pod-security.kubernetes.io/enforce-version": "v1.33",
                        },
                    }
                }
                return subprocess.CompletedProcess(args, 0, stdout=json.dumps(payload), stderr="")
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

        kc = scg.Kubectl("ctx")
        with mock.patch.object(kc, "run", side_effect=fake_run_ok):
            created = scg._ensure_namespace(kc, "shared-ns")  # pylint: disable=protected-access
        self.assertFalse(created)
        self.assertEqual(calls, [["get", "namespace", "shared-ns", "-o", "json"]])

        # Pre-existing incompatible PSA namespaces must fail without calling apply/label/create.
        for bad_labels in (
            {"pod-security.kubernetes.io/enforce": "restricted"},
            {"pod-security.kubernetes.io/enforce": "baseline", "pod-security.kubernetes.io/enforce-version": "v1.34"},
            {"pod-security.kubernetes.io/enforce": "baseline", "pod-security.kubernetes.io/enforce-version": "latest"},
            {"pod-security.kubernetes.io/enforce": "baseline"},
        ):
            with self.assertRaises(RuntimeError):
                scg.check_existing_namespace_psa("shared-ns", bad_labels)

        # Missing namespace -> created via `kubectl create -f -` (not apply), returns True.
        create_calls: list[list[str]] = []

        def fake_run_missing(args, stdin_text=None, check=True, timeout=None):
            create_calls.append(list(args))
            if args[:3] == ["get", "namespace", "fresh-ns"]:
                return subprocess.CompletedProcess(args, 1, stdout="", stderr='Error from server (NotFound): namespaces "fresh-ns" not found')
            return subprocess.CompletedProcess(args, 0, stdout="namespace/fresh-ns created\n", stderr="")

        with mock.patch.object(kc, "run", side_effect=fake_run_missing):
            self.assertTrue(scg._ensure_namespace(kc, "fresh-ns"))  # pylint: disable=protected-access
        self.assertEqual(create_calls[1], ["create", "-f", "-"])

    def test_run_gate_cleanup_only_deletes_created_namespace_and_writes_report_on_mock_failure(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = pathlib.Path(tmp) / "report.json"
            cfg = scg.parse_args(["--namespace", "existing-ns", "--cases", "otel", "--output", str(out)])
            recorded: list[list[str]] = []

            def fake_kubectl_run(self, args, stdin_text=None, check=True, timeout=None):
                recorded.append(list(args))
                if args[:2] == ["get", "nodes"]:
                    nodes = {
                        "items": [
                            {"metadata": {"name": "n1"}, "spec": {}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}},
                            {"metadata": {"name": "n2"}, "spec": {}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}},
                        ]
                    }
                    return subprocess.CompletedProcess(args, 0, stdout=json.dumps(nodes), stderr="")
                if args[:3] == ["get", "namespace", "existing-ns"]:
                    return subprocess.CompletedProcess(args, 0, stdout=json.dumps({"metadata": {"name": "existing-ns", "labels": {}}}), stderr="")
                return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

            with mock.patch.object(scg.Kubectl, "run", fake_kubectl_run), \
                 mock.patch.object(scg, "_wait_mock_ready", side_effect=RuntimeError("mock boom")):
                rc, report = scg.run_gate(cfg)
            self.assertEqual(rc, 1)
            self.assertEqual(report["overall_status"], "FAIL")
            self.assertIn("mock boom", report["setup_error"])
            self.assertTrue(out.is_file())
            # Must NOT delete existing-ns; must delete created mock pod/service.
            self.assertFalse(any(a[:2] == ["delete", "namespace"] for a in recorded))
            self.assertTrue(any(a[:4] == ["-n", "existing-ns", "delete", "pod"] and a[4] == "sdk-otel-collector" for a in recorded))
            self.assertTrue(any(a[:4] == ["-n", "existing-ns", "delete", "service"] and a[4] == "sdk-otel-collector" for a in recorded))

            # When run_gate creates the namespace, cleanup deletes the namespace.
            out2 = pathlib.Path(tmp) / "report2.json"
            cfg2 = scg.parse_args(["--namespace", "new-ns", "--cases", "otel", "--output", str(out2)])
            rec2: list[list[str]] = []

            def fake_kubectl_new(self, args, stdin_text=None, check=True, timeout=None):
                rec2.append(list(args))
                if args[:2] == ["get", "nodes"]:
                    nodes = {
                        "items": [
                            {"metadata": {"name": "n1"}, "spec": {}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}},
                            {"metadata": {"name": "n2"}, "spec": {}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}},
                        ]
                    }
                    return subprocess.CompletedProcess(args, 0, stdout=json.dumps(nodes), stderr="")
                if args[:3] == ["get", "namespace", "new-ns"]:
                    return subprocess.CompletedProcess(args, 1, stdout="", stderr="Error from server (NotFound)")
                return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

            with mock.patch.object(scg.Kubectl, "run", fake_kubectl_new), \
                 mock.patch.object(scg, "_wait_mock_ready", side_effect=RuntimeError("mock boom")):
                rc2, _ = scg.run_gate(cfg2)
            self.assertEqual(rc2, 1)
            self.assertTrue(any(a[:3] == ["delete", "namespace", "new-ns"] for a in rec2))

            # TimeoutExpired during cleanup must not skip remaining deletes or report writing.
            out3 = pathlib.Path(tmp) / "report3.json"
            cfg3 = scg.parse_args(["--namespace", "existing-ns", "--cases", "otel", "--output", str(out3)])
            rec3: list[list[str]] = []

            def fake_kubectl_timeout(self, args, stdin_text=None, check=True, timeout=None):
                rec3.append(list(args))
                if args[:2] == ["get", "nodes"]:
                    nodes = {
                        "items": [
                            {"metadata": {"name": "n1"}, "spec": {}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}},
                            {"metadata": {"name": "n2"}, "spec": {}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}},
                        ]
                    }
                    return subprocess.CompletedProcess(args, 0, stdout=json.dumps(nodes), stderr="")
                if args[:3] == ["get", "namespace", "existing-ns"]:
                    return subprocess.CompletedProcess(args, 0, stdout=json.dumps({"metadata": {"name": "existing-ns", "labels": {}}}), stderr="")
                if args[:4] == ["-n", "existing-ns", "delete", "service"]:
                    raise subprocess.TimeoutExpired(cmd=args, timeout=180)
                return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

            with mock.patch.object(scg.Kubectl, "run", fake_kubectl_timeout), \
                 mock.patch.object(scg, "_wait_mock_ready", side_effect=RuntimeError("mock boom")):
                rc3, report3 = scg.run_gate(cfg3)
            self.assertEqual(rc3, 1)
            self.assertEqual(report3["overall_status"], "FAIL")
            self.assertTrue(out3.is_file())
            self.assertTrue(any(a[:4] == ["-n", "existing-ns", "delete", "service"] for a in rec3))
            self.assertTrue(any(a[:4] == ["-n", "existing-ns", "delete", "pod"] for a in rec3))

    def test_kubectl_timeouts_active_pod_filter_and_cold_start_guard(self) -> None:
        kc = scg.Kubectl("ctx")
        with mock.patch.object(subprocess, "run", return_value=subprocess.CompletedProcess([], 0, "", "")) as mrun:
            kc.run(["get", "pods"])
            self.assertEqual(mrun.call_args.kwargs["timeout"], 60)
            kc.run(["delete", "job", "j1", "--wait=true"])
            self.assertEqual(mrun.call_args.kwargs["timeout"], 180)
            kc.run(["get", "pods"], timeout=15)
            self.assertEqual(mrun.call_args.kwargs["timeout"], 15)

        pods_payload = {
            "items": [
                {"metadata": {"name": "p-pre", "creationTimestamp": "2026-01-01T00:00:01Z"}, "status": {"phase": "Running"}},
                {"metadata": {"name": "p-fail", "creationTimestamp": "2026-01-01T00:00:02Z"}, "status": {"phase": "Failed"}},
                {"metadata": {"name": "p-done", "creationTimestamp": "2026-01-01T00:00:03Z"}, "status": {"phase": "Succeeded"}},
                {"metadata": {"name": "p-del", "creationTimestamp": "2026-01-01T00:00:04Z", "deletionTimestamp": "2026-01-01T00:00:05Z"}, "status": {"phase": "Running"}},
                {"metadata": {"name": "p-post", "creationTimestamp": "2026-01-01T00:00:06Z"}, "status": {"phase": "Running"}},
            ]
        }
        with mock.patch.object(kc, "get_json", return_value=pods_payload):
            got = scg._active_job_pod(kc, "ns", "j1", exclude_name="p-pre")  # pylint: disable=protected-access
            self.assertEqual(got["metadata"]["name"], "p-post")
            got_none = scg._active_job_pod(kc, "ns", "j1", exclude_name="p-post")  # pylint: disable=protected-access
            self.assertEqual(got_none["metadata"]["name"], "p-pre")

        only_terminal = {
            "items": [
                {"metadata": {"name": "p-fail", "creationTimestamp": "2026-01-01T00:00:02Z"}, "status": {"phase": "Failed"}},
            ]
        }
        with mock.patch.object(kc, "get_json", return_value=only_terminal):
            self.assertIsNone(scg._active_job_pod(kc, "ns", "j1"))  # pylint: disable=protected-access
            self.assertIsNotNone(scg._active_job_pod(kc, "ns", "j1", include_terminal=True))  # pylint: disable=protected-access

    def test_retry_exec_fetch_logs_and_cold_start_guard(self) -> None:
        kc = scg.Kubectl("ctx")
        exec_attempts = {"n": 0}

        def flaky_exec(args, stdin_text=None, check=True, timeout=None):
            exec_attempts["n"] += 1
            if exec_attempts["n"] < 2:
                raise subprocess.CalledProcessError(1, args, stderr="transient")
            return subprocess.CompletedProcess(args, 0, "", "")

        with mock.patch.object(kc, "run", side_effect=flaky_exec), mock.patch.object(scg.time, "sleep"):
            scg._retry_exec_proceed(kc, "ns", "pod-1")  # pylint: disable=protected-access
        self.assertEqual(exec_attempts["n"], 2)

        log_attempts = {"n": 0}

        def flaky_logs(args, stdin_text=None, check=True, timeout=None):
            log_attempts["n"] += 1
            if log_attempts["n"] < 2:
                return subprocess.CompletedProcess(args, 1, "", "container starting")
            return subprocess.CompletedProcess(args, 0, "POST_OK\n", "")

        with mock.patch.object(kc, "run", side_effect=flaky_logs), mock.patch.object(scg.time, "sleep"):
            self.assertEqual(scg._fetch_pod_logs(kc, "ns", "pod-1"), "POST_OK\n")  # pylint: disable=protected-access
        self.assertEqual(log_attempts["n"], 2)

        # Cold-start guard rejects replacement pod logs containing PRE_OK / READY_FOR_CAPTURE even when coldRestartCount == 0.
        with tempfile.TemporaryDirectory() as tmp:
            cfg = scg.parse_args(["--namespace", "sdk-ns", "--cases", "grpc", "--no-cleanup", "--output", f"{tmp}/r.json"])
            state = {"triggered": False}

            def fake_run(args, stdin_text=None, check=True, timeout=None):
                if "annotate" in args:
                    state["triggered"] = True
                    return subprocess.CompletedProcess(args, 0, "", "")
                if args[:4] == ["-n", "sdk-ns", "get", "pods"]:
                    items = [{"metadata": {"name": "p-pre", "creationTimestamp": "2026-01-01T00:00:01Z"}, "spec": {"nodeName": "n1"}, "status": {"phase": "Running"}}]
                    if state["triggered"]:
                        items.append({"metadata": {"name": "p-post", "creationTimestamp": "2026-01-01T00:00:02Z"}, "spec": {"nodeName": "n2"}, "status": {"phase": "Running"}})
                    return subprocess.CompletedProcess(args, 0, json.dumps({"items": items}), "")
                if args[:4] == ["-n", "sdk-ns", "get", "pod"]:
                    return subprocess.CompletedProcess(args, 0, json.dumps({"metadata": {"name": "p-post"}, "status": {"phase": "Succeeded"}}), "")
                if args[:4] == ["-n", "sdk-ns", "get", "hibernaut"]:
                    return subprocess.CompletedProcess(args, 0, json.dumps({"status": {"phase": "Resumed", "coldRestartCount": 0}}), "")
                if args[:4] == ["-n", "sdk-ns", "logs", "p-pre"]:
                    return subprocess.CompletedProcess(args, 0, "PRE_OK\nREADY_FOR_CAPTURE\n", "")
                if args[:4] == ["-n", "sdk-ns", "logs", "p-post"]:
                    return subprocess.CompletedProcess(args, 0, "PRE_OK\nREADY_FOR_CAPTURE\nPOST_OK\n", "")
                return subprocess.CompletedProcess(args, 0, "", "")

            with mock.patch.object(kc, "run", side_effect=fake_run), mock.patch.object(scg.time, "sleep"):
                res = scg._run_single_case(kc, cfg, "grpc", "abcd1234", "n1")  # pylint: disable=protected-access
            self.assertFalse(res["passed"])
            self.assertIn("Cold-start detected", res["error"])

            # Restore-proxy cmdline echo containing READY_FOR_CAPTURE / PRE_OK must NOT false-positive.
            proxy_line = (
                'time=2026-12-16T00:00:00Z level=INFO msg="Restore complete" '
                'logger=snapshot-restore-proxy pid=40 '
                'cmdline="python3 -u -c print(\\"PRE_OK\\")\\nprint(\\"READY_FOR_CAPTURE\\")\\nprint(\\"POST_OK\\")"\n'
            )

            def fake_run_with_post_logs(post_logs: str):
                def _inner(args, stdin_text=None, check=True, timeout=None):
                    if args[:4] == ["-n", "sdk-ns", "logs", "p-post"]:
                        return subprocess.CompletedProcess(args, 0, post_logs, "")
                    return fake_run(args, stdin_text=stdin_text, check=check, timeout=timeout)
                return _inner

            state["triggered"] = False
            with mock.patch.object(kc, "run", side_effect=fake_run_with_post_logs(proxy_line + "POST_OK unary=1\n")), \
                 mock.patch.object(scg.time, "sleep"):
                res_ok = scg._run_single_case(kc, cfg, "grpc", "abcd1234", "n1")  # pylint: disable=protected-access
            self.assertTrue(res_ok["passed"], res_ok)
            self.assertEqual(res_ok["detail"], "POST_OK unary=1")

            # POST_OK only inside cmdline= must NOT satisfy the post-restore marker check.
            state["triggered"] = False
            with mock.patch.object(kc, "run", side_effect=fake_run_with_post_logs(proxy_line)), \
                 mock.patch.object(scg.time, "sleep"):
                res_missing_post = scg._run_single_case(kc, cfg, "grpc", "abcd1234", "n1")  # pylint: disable=protected-access
            self.assertFalse(res_missing_post["passed"])
            self.assertIn("Post-restore check failed", res_missing_post["error"])

    def test_workload_scripts_and_mock_spot_scheduling_invariants(self) -> None:
        # M5: wandb has no synthetic requests.post and checks .wandb bytes + TimeoutExpired + rc==0.
        wb = scg._workload_script("wandb")  # pylint: disable=protected-access
        self.assertNotIn("requests.post", wb)
        self.assertIn("TimeoutExpired", wb)
        self.assertIn("sync_proc.returncode != 0", wb)
        self.assertIn("raw_wandb", wb)
        # L1: token_refresh drops creds.expired and uses issued_wall + 401.
        tr = scg._workload_script("token_refresh")  # pylint: disable=protected-access
        self.assertNotIn("creds.expired", tr)
        self.assertIn("issued_wall", tr)
        self.assertIn("elapsed_wall", tr)
        # L1: gcs cleans up in finally; L12: gcs/hf_streaming/otel track fresh_client.
        gcs = scg._workload_script("gcs")  # pylint: disable=protected-access
        self.assertIn("finally:", gcs)
        for c in ("gcs", "hf_streaming", "otel"):
            self.assertIn("fresh_client", scg._workload_script(c), c)  # pylint: disable=protected-access
        # M11: every script reads PROCEED_WAIT_SECONDS and exits non-zero when missing.
        for c in scg.ALL_CASES:
            s = scg._workload_script(c)  # pylint: disable=protected-access
            self.assertIn("PROCEED_WAIT_SECONDS", s, c)
            self.assertIn("timed out waiting", s, c)
        # M11: job manifest includes PROCEED_WAIT_SECONDS >= restore_timeout + 120.
        job = scg.build_case_job_manifest("grpc", "ns", "r1", "python:3.11-slim", {"k": "v"}, "n1", proceed_wait_seconds=600)
        envs = {e["name"]: e.get("value") for e in job["spec"]["template"]["spec"]["containers"][0]["env"]}
        self.assertEqual(envs["PROCEED_WAIT_SECONDS"], "600")
        # L1: mock pods tolerate Spot and prefer non-Spot nodes.
        mocks = scg.build_mock_service_manifests("ns", "python:3.11-slim")
        for case, (pod, _) in mocks.items():
            tols = pod["spec"].get("tolerations") or []
            self.assertTrue(any(t.get("key") == "cloud.google.com/gke-spot" for t in tols), case)
            prefs = pod["spec"]["affinity"]["nodeAffinity"]["preferredDuringSchedulingIgnoredDuringExecution"]
            self.assertTrue(
                any(
                    expr.get("key") == "cloud.google.com/gke-spot" and expr.get("operator") == "DoesNotExist"
                    for p in prefs
                    for expr in p["preference"]["matchExpressions"]
                ),
                case,
            )

    def test_embedded_mock_http_services_wandb_chunked_and_errors(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            script_path = pathlib.Path(tmp) / "mock_http.py"
            script_path.write_text(scg._MOCK_HTTP_SERVICES_SCRIPT, encoding="utf-8")  # pylint: disable=protected-access
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
                probe.bind(("127.0.0.1", 0))
                port = probe.getsockname()[1]

            proc = subprocess.Popen(
                [sys.executable, "-u", str(script_path), "wandb", str(port)],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )

            def _send_raw(raw_req: bytes) -> tuple[int, dict[str, str], bytes]:
                with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                    sock.settimeout(5)
                    sock.sendall(raw_req)
                    sock.shutdown(socket.SHUT_WR)
                    chunks: list[bytes] = []
                    while True:
                        data = sock.recv(4096)
                        if not data:
                            break
                        chunks.append(data)
                raw_resp = b"".join(chunks)
                head, _, body = raw_resp.partition(b"\r\n\r\n")
                lines = head.decode("iso-8859-1").split("\r\n")
                status = int(lines[0].split(" ", 2)[1])
                headers: dict[str, str] = {}
                for line in lines[1:]:
                    k, _, v = line.partition(":")
                    headers[k.strip().lower()] = v.strip()
                return status, headers, body

            try:
                deadline = time.monotonic() + 5.0
                ready = False
                while time.monotonic() < deadline:
                    if proc.poll() is not None:
                        out = proc.stdout.read() if proc.stdout else ""
                        self.fail(f"mock server exited early ({proc.returncode}): {out}")
                    try:
                        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
                        conn.request("GET", "/healthz")
                        resp = conn.getresponse()
                        resp.read()
                        conn.close()
                        if resp.status == 200:
                            ready = True
                            break
                    except OSError:
                        time.sleep(0.05)
                self.assertTrue(ready, "mock server did not become ready on /healthz")

                # 1. Chunked POST /graphql with custom Host (and mixed bare LF / CRLF chunk terminators).
                gql_body = json.dumps(
                    {
                        "operationName": "CreateRunFiles",
                        "variables": {"files": ["wandb-summary.json", "media/a b.txt"]},
                    }
                ).encode("utf-8")
                part1, part2 = gql_body[:19], gql_body[19:]
                post_req = (
                    b"POST /graphql HTTP/1.1\r\n"
                    b"Host: sdk-mock-test:9999\r\n"
                    b"Content-Type: application/json\r\n"
                    b"Transfer-Encoding: Chunked\r\n"
                    b"Connection: close\r\n"
                    b"\r\n"
                    + f"{len(part1):x}\n".encode("ascii")
                    + part1
                    + b"\n"
                    + f"{len(part2):x};ext=1\r\n".encode("ascii")
                    + part2
                    + b"\r\n0\r\n\r\n"
                )
                status, _, body = _send_raw(post_req)
                self.assertEqual(status, 200)
                gql_resp = json.loads(body.decode("utf-8"))
                files = gql_resp["data"]["createRunFiles"]["files"]
                self.assertEqual(files[0]["uploadUrl"], "http://sdk-mock-test:9999/uploads/wandb-summary.json")
                self.assertEqual(files[1]["uploadUrl"], "http://sdk-mock-test:9999/uploads/media%2Fa%20b.txt")

                # 2. Chunked PUT with trailer header.
                put_payload = b'{"loss": 0.125, "step": 7}'
                put_req = (
                    b"PUT /uploads/wandb-summary.json HTTP/1.1\r\n"
                    b"Host: sdk-mock-test:9999\r\n"
                    b"Transfer-Encoding: chunked\r\n"
                    b"Connection: close\r\n"
                    b"\r\n"
                    + f"{len(put_payload):x}\r\n".encode("ascii")
                    + put_payload
                    + b"\r\n0\r\nX-Checksum: deadbeef\r\n\r\n"
                )
                status, headers, body = _send_raw(put_req)
                self.assertEqual(status, 200)
                self.assertEqual(headers.get("etag"), '"mock-etag"')
                self.assertEqual(json.loads(body.decode("utf-8")), {"ok": True})

                # 3. Verify /status counters.
                status, _, body = _send_raw(
                    b"GET /status HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
                )
                self.assertEqual(status, 200)
                st = json.loads(body.decode("utf-8"))
                self.assertEqual(st["uploads"], 1)
                self.assertEqual(st["upload_bytes"], len(put_payload))

                # 4. Malformed chunk sizes (negative and non-hex) and negative Content-Length return HTTP 400.
                for bad_req in (
                    b"PUT /uploads/bad-neg HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n-5\r\nhello\r\n0\r\n\r\n",
                    b"POST /graphql HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\nzz\r\n\r\n",
                    b"POST /graphql HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: -1\r\nConnection: close\r\n\r\n",
                ):
                    status, _, _ = _send_raw(bad_req)
                    self.assertEqual(status, 400)

                status, _, body = _send_raw(
                    b"GET /status HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
                )
                self.assertEqual(status, 200)
                st_after = json.loads(body.decode("utf-8"))
                self.assertEqual(st_after["uploads"], 1)
                self.assertEqual(st_after["upload_bytes"], len(put_payload))
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
                if proc.stdout is not None:
                    proc.stdout.close()


if __name__ == "__main__":
    unittest.main()
