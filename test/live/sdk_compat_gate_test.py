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

import base64
import contextlib
import errno
import http.client
import importlib.util
import io
import json
import os
import pathlib
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock
from urllib.parse import unquote as url_unquote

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

_PLURAL_TO_KIND = {
    "pods": "pod",
    "services": "service",
    "secrets": "secret",
    "configmaps": "configmap",
    "jobs": "job",
    "hibernauts": "hibernaut",
}


class _FakeK8sCluster:
    """Thread-safe in-memory kubectl fake honoring create-only and raw UID-preconditioned DELETE."""

    def __init__(self, *, enforce_uid_precondition: bool = True) -> None:
        self.lock = threading.Lock()
        self.enforce_uid_precondition = enforce_uid_precondition
        self.seq = 0
        self.objects: dict[tuple[str, str, str], dict] = {}
        self.calls: list[tuple[list[str], str | None]] = []
        self.seen_passwords: list[str] = []
        self.bogus_delete_error: str | None = None
        self.timeout_create_kinds: set[str] = set()
        self.empty_uid_create_kinds: set[str] = set()
        self.timeout_delete_kinds: set[str] = set()
        self.fail_delete_kinds: dict[str, str] = {}
        self.on_before_delete = None
        self.on_create = None

    def put(self, kind: str, ns: str, name: str, uid: str, *, labels=None, annotations=None, owner_refs=None, status=None) -> None:
        with self.lock:
            self.objects[(kind.lower(), ns, name)] = {
                "kind": kind,
                "metadata": {
                    "name": name,
                    "namespace": ns,
                    "uid": uid,
                    "labels": dict(labels or {}),
                    "annotations": dict(annotations or {}),
                    "ownerReferences": list(owner_refs or []),
                },
                "status": dict(status or {}),
            }

    def run(self, args, stdin_text=None, check=True, timeout=None):
        with self.lock:
            self.calls.append((list(args), stdin_text))
            if args[:2] == ["get", "nodes"]:
                nodes = {
                    "items": [
                        {"metadata": {"name": "n1"}, "spec": {}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}},
                        {"metadata": {"name": "n2"}, "spec": {}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}},
                    ]
                }
                return subprocess.CompletedProcess(args, 0, stdout=json.dumps(nodes), stderr="")

            if args[:2] == ["create", "-f"]:
                obj = json.loads(stdin_text or "{}")
                kind = str(obj["kind"]).lower()
                meta = dict(obj.get("metadata") or {})
                name = str(meta["name"])
                ns = "" if kind == "namespace" else str(meta.get("namespace") or "")
                key = (kind, ns, name)
                if key in self.objects:
                    err = f'Error from server (AlreadyExists): {kind} "{name}" already exists'
                    if check:
                        raise subprocess.CalledProcessError(1, args, stderr=err)
                    return subprocess.CompletedProcess(args, 1, stdout="", stderr=err)
                if kind == "secret" and (obj.get("stringData") or {}).get("POSTGRES_PASSWORD"):
                    self.seen_passwords.append(obj["stringData"]["POSTGRES_PASSWORD"])
                self.seq += 1
                uid = f"u-{kind}-{self.seq}"
                stored = json.loads(json.dumps(obj))
                stored.setdefault("metadata", {})["uid"] = uid
                if self.on_create is not None:
                    self.on_create(kind, ns, name, stored)
                self.objects[key] = stored
                if kind in self.timeout_create_kinds:
                    self.timeout_create_kinds.discard(kind)
                    raise subprocess.TimeoutExpired(cmd=args, timeout=timeout or 60)
                if kind in self.empty_uid_create_kinds:
                    return subprocess.CompletedProcess(args, 0, stdout=json.dumps({"metadata": {"name": name}}), stderr="")
                return subprocess.CompletedProcess(args, 0, stdout=json.dumps(stored), stderr="")

            if args[:2] == ["delete", "--raw"]:
                api_path = args[2]
                parts = api_path.strip("/").split("/")
                if len(parts) == 4 and parts[:3] == ["api", "v1", "namespaces"]:
                    kind, ns, name = "namespace", "", url_unquote(parts[3])
                elif len(parts) == 6 and parts[:3] == ["api", "v1", "namespaces"]:
                    kind, ns, name = _PLURAL_TO_KIND[parts[4]], url_unquote(parts[3]), url_unquote(parts[5])
                elif len(parts) == 7 and parts[0] == "apis" and parts[3] == "namespaces":
                    kind, ns, name = _PLURAL_TO_KIND[parts[5]], url_unquote(parts[4]), url_unquote(parts[6])
                else:
                    raise AssertionError(f"unexpected raw delete path: {api_path}")
                if self.on_before_delete is not None:
                    self.on_before_delete(kind, ns, name, self.objects)
                if kind in self.timeout_delete_kinds:
                    raise subprocess.TimeoutExpired(cmd=args, timeout=timeout or 60)
                if kind in self.fail_delete_kinds:
                    return subprocess.CompletedProcess(args, 1, stdout="", stderr=self.fail_delete_kinds[kind])
                key = (kind, ns, name)
                cur = self.objects.get(key)
                if cur is None:
                    return subprocess.CompletedProcess(args, 1, stdout="", stderr=f'Error from server (NotFound): {kind} "{name}" not found')
                body = json.loads(stdin_text or "{}")
                want_uid = ((body.get("preconditions") or {}).get("uid")) or ""
                cur_uid = (cur.get("metadata") or {}).get("uid") or ""
                if self.enforce_uid_precondition and want_uid and want_uid != cur_uid:
                    if self.bogus_delete_error is not None:
                        return subprocess.CompletedProcess(args, 1, stdout="", stderr=self.bogus_delete_error)
                    return subprocess.CompletedProcess(
                        args, 1, stdout="", stderr=f"Error from server (Conflict): the UID in the precondition ({want_uid}) does not match ({cur_uid}) (409)"
                    )
                del self.objects[key]
                return subprocess.CompletedProcess(args, 0, stdout='{"status":"Success"}', stderr="")

            is_ns_get = len(args) >= 3 and args[0] == "get" and args[1] == "namespace"
            is_scoped_get = len(args) >= 5 and args[0] == "-n" and args[2] == "get"
            if is_ns_get or is_scoped_get:
                if is_ns_get:
                    kind, ns, name, rest = "namespace", "", args[2], args[3:]
                else:
                    kind, ns, name, rest = args[3].lower(), args[1], args[4], args[5:]
                cur = self.objects.get((kind, ns, name))
                if cur is None:
                    return subprocess.CompletedProcess(args, 1, stdout="", stderr=f'Error from server (NotFound): {kind} "{name}" not found')
                if len(rest) == 2 and rest[0] == "-o" and rest[1].startswith("jsonpath="):
                    meta = cur.get("metadata") or {}
                    uid = str(meta.get("uid") or "")
                    tok = str((meta.get("annotations") or {}).get(scg.OWNER_TOKEN_ANNOTATION) or "")
                    return subprocess.CompletedProcess(args, 0, stdout=f"{uid}\t{tok}", stderr="")
                return subprocess.CompletedProcess(args, 0, stdout=json.dumps(cur), stderr="")

            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")


class SdkCompatGateTest(unittest.TestCase):
    def test_case_registry_completeness_and_syntax(self) -> None:
        self.assertEqual(
            scg.ALL_CASES,
            (
                "gcs",
                "hf_streaming",
                "grpc",
                "otel",
                "wandb",
                "token_refresh",
                "bigquery",
                "postgres",
                "sqlite",
                "ipython_kernel",
            ),
        )
        self.assertRegex(scg.DEFAULT_IMAGE, r"@sha256:[0-9a-f]{64}$")
        self.assertRegex(scg.DEFAULT_POSTGRES_IMAGE, r"@sha256:[0-9a-f]{64}$")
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
            self.assertEqual(data["images"]["image"], scg.DEFAULT_IMAGE)
            self.assertTrue(data["images"]["image_pinned"])
            self.assertEqual(data["images"]["postgres_image"], scg.DEFAULT_POSTGRES_IMAGE)
            self.assertTrue(data["images"]["postgres_image_pinned"])
            self.assertTrue(all(c["executed"] is False and c["passed"] is None for c in data["cases"]))

            out_all = pathlib.Path(tmp) / "report-all.json"
            rc_all = scg.main(["--dry-run", "--output", str(out_all)])
            self.assertEqual(rc_all, 0)
            data_all = json.loads(out_all.read_text(encoding="utf-8"))
            self.assertEqual(data_all["overall_status"], "NOT_RUN")
            self.assertEqual(data_all["requested_cases"], list(scg.ALL_CASES))
            self.assertEqual(data_all["summary"], {"total": 10, "executed": 0, "passed": 0, "failed": 0})

        # Live gcs case without --bucket fails CLI validation.
        with self.assertRaises(SystemExit):
            scg.parse_args(["--cases", "gcs"])
        # Empty or unpinned --image or --postgres-image fails CLI validation by default.
        with self.assertRaises(SystemExit):
            scg.parse_args(["--dry-run", "--image", "   "])
        with self.assertRaises(SystemExit):
            scg.parse_args(["--dry-run", "--postgres-image", ""])
        with self.assertRaises(SystemExit):
            scg.parse_args(["--dry-run", "--image", "python:3.11-slim"])
        with self.assertRaises(SystemExit):
            scg.parse_args(["--dry-run", "--postgres-image", "postgres:16-alpine"])
        unpinned_cfg = scg.parse_args([
            "--dry-run",
            "--image", "python:3.11-slim",
            "--postgres-image", "postgres:16-alpine",
            "--allow-unpinned-override",
        ])
        self.assertTrue(unpinned_cfg.allow_unpinned_override)
        # Non-strict token wait fails CLI validation.
        with self.assertRaises(SystemExit):
            scg.parse_args(["--dry-run", "--token-ttl", "60", "--token-wait", "60"])
        # Non-gcs live case does not require --bucket.
        cfg = scg.parse_args([
            "--cases", "grpc,otel,bigquery,postgres,sqlite,ipython_kernel",
            "--no-cleanup",
            "--token-ttl", "30",
            "--token-wait", "35",
            "--postgres-image", "example.pkg.dev/mirror/postgres@sha256:" + "a" * 64,
        ])
        self.assertEqual(cfg.cases, ["grpc", "otel", "bigquery", "postgres", "sqlite", "ipython_kernel"])
        self.assertFalse(cfg.cleanup)
        self.assertEqual(cfg.image, scg.DEFAULT_IMAGE)
        self.assertEqual(cfg.postgres_image, "example.pkg.dev/mirror/postgres@sha256:" + "a" * 64)

    def test_manifests_satisfy_hibernaut_contract(self) -> None:
        mocks = scg.build_mock_service_manifests("sdk-ns", scg.DEFAULT_IMAGE, token_ttl_seconds=60, run_id="r42")
        self.assertEqual(set(mocks.keys()), {"grpc", "otel", "wandb", "token_refresh", "bigquery", "postgres"})
        for case, objs in mocks.items():
            if case == "postgres":
                self.assertEqual([o["kind"] for o in objs], ["Secret", "Pod", "Service"])
                pod, svc = objs[1], objs[2]
            else:
                self.assertEqual([o["kind"] for o in objs], ["Pod", "Service"], case)
                pod, svc = objs[0], objs[1]
            self.assertEqual(pod["metadata"]["namespace"], "sdk-ns")
            self.assertTrue(pod["metadata"]["name"].endswith("-r42"), case)
            self.assertEqual(svc["metadata"]["name"], pod["metadata"]["name"])
            self.assertEqual(svc["spec"]["selector"], {"app": pod["metadata"]["name"], "hibernaut-sdk-gate-run": "r42"})
            self.assertEqual(pod["spec"]["containers"][0]["securityContext"], {"allowPrivilegeEscalation": False})
            # Mock servers must not opt into Hibernaut.
            self.assertNotIn("hibernaut.gke.io/enabled", pod["metadata"]["labels"])

        pg_secret, pg_pod, pg_svc = mocks["postgres"]
        self.assertEqual(pg_secret["metadata"]["name"], "sdk-postgres-auth-r42")
        self.assertEqual(pg_secret["type"], "Opaque")
        self.assertGreaterEqual(len(pg_secret["stringData"]["POSTGRES_PASSWORD"]), 24)
        pg_ctr = pg_pod["spec"]["containers"][0]
        self.assertEqual(pg_ctr["image"], scg.DEFAULT_POSTGRES_IMAGE)
        self.assertIn("pg_isready -h 127.0.0.1 -p 5432 -U sdkgate -d sdkgate", pg_ctr["args"][0])
        self.assertIn("MOCK_POSTGRES_READY", pg_ctr["args"][0])
        pg_env = {e["name"]: e for e in pg_ctr["env"]}
        self.assertNotIn("POSTGRES_HOST_AUTH_METHOD", pg_env)
        self.assertEqual(pg_env["POSTGRES_USER"]["value"], "sdkgate")
        self.assertEqual(pg_env["POSTGRES_DB"]["value"], "sdkgate")
        self.assertEqual(
            pg_env["POSTGRES_PASSWORD"]["valueFrom"],
            {"secretKeyRef": {"name": "sdk-postgres-auth-r42", "key": "POSTGRES_PASSWORD"}},
        )
        self.assertEqual(pg_svc["spec"]["ports"], [{"name": "postgres", "port": 5432, "targetPort": 5432}])
        custom_pg = "example.pkg.dev/mirror/postgres@sha256:" + "b" * 64
        custom_mocks = scg.build_mock_service_manifests("sdk-ns", scg.DEFAULT_IMAGE, postgres_image=custom_pg)
        self.assertEqual(custom_mocks["postgres"][1]["spec"]["containers"][0]["image"], custom_pg)
        self.assertEqual(mocks["bigquery"][1]["spec"]["ports"][0]["port"], 8082)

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

    def test_owner_token_annotation_avoids_reserved_prefix(self) -> None:
        self.assertFalse(scg.OWNER_TOKEN_ANNOTATION.startswith("hibernaut.gke.io/"))
        self.assertEqual(scg.OWNER_TOKEN_ANNOTATION, "sdk-compat-gate.testing.io/owner-token")
        escaped_key = scg.OWNER_TOKEN_ANNOTATION.replace(".", r"\.")
        self.assertEqual(
            scg._OWNER_TOKEN_JSONPATH,  # pylint: disable=protected-access
            '{.metadata.uid}{"\\t"}{.metadata.annotations.' + escaped_key + "}",
        )
        mocks = scg.build_mock_service_manifests(
            "sdk-ns", scg.DEFAULT_IMAGE, run_id="r42", owner_token="tok-abc"
        )
        for case, objs in mocks.items():
            for obj in objs:
                if obj["kind"] != "Pod":
                    continue
                anns = obj["metadata"].get("annotations") or {}
                self.assertEqual(anns.get(scg.OWNER_TOKEN_ANNOTATION), "tok-abc", case)
                for key in anns:
                    self.assertFalse(key.startswith("hibernaut.gke.io/"), (case, key))
                    self.assertFalse(key.startswith("nvidia.com/snapshot-"), (case, key))
                    self.assertFalse(key.startswith("nvidia.com/restore-"), (case, key))
                    self.assertNotEqual(key, "nvidia.com/enable-cuinterpose", (case, key))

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

    def test_mock_bigquery_server_state(self) -> None:
        st = scg.MockBigQueryServerState()
        ins_path = "/bigquery/v2/projects/sdk-gate-project/datasets/sdk_gate/tables/events/insertAll?prettyPrint=false"
        pre_body = json.dumps({
            "rows": [{"insertId": "run1-pre", "json": {"run_id": "run1", "phase": "pre", "marker": "bq-pre-1", "sha256": "aaa"}}],
        }).encode("utf-8")
        code, resp = st.handle_post(ins_path, pre_body)
        self.assertEqual(code, 200)
        self.assertEqual(resp, {"kind": "bigquery#tableDataInsertAllResponse", "insertErrors": []})
        # Duplicate insertId on retry must not duplicate the stored row.
        code_dup, _ = st.handle_post(ins_path, pre_body)
        self.assertEqual(code_dup, 200)
        post_body = json.dumps({
            "rows": [{"insertId": "run1-post", "json": {"run_id": "run1", "phase": "post", "marker": "bq-post-1", "sha256": "bbb"}}],
        }).encode("utf-8")
        self.assertEqual(st.handle_post(ins_path, post_body)[0], 200)

        other_ins = "/bigquery/v2/projects/sdk-gate-project/datasets/sdk_gate/tables/other/insertAll"
        self.assertEqual(st.handle_post(other_ins, pre_body)[0], 200)

        q_path = "/bigquery/v2/projects/sdk-gate-project/queries?prettyPrint=false"
        q_code, q_resp = st.handle_post(
            q_path,
            b'{"query":"SELECT run_id, phase, marker, sha256 FROM `sdk-gate-project.sdk_gate.events`"}',
        )
        self.assertEqual(q_code, 200)
        self.assertTrue(q_resp["jobComplete"])
        self.assertNotIn("pageToken", q_resp)
        self.assertEqual(q_resp["totalRows"], "2")
        self.assertEqual(q_resp["jobReference"]["projectId"], "sdk-gate-project")
        self.assertEqual([f["name"] for f in q_resp["schema"]["fields"]], ["run_id", "phase", "marker", "sha256"])
        self.assertEqual(q_resp["rows"][0]["f"], [{"v": "run1"}, {"v": "pre"}, {"v": "bq-pre-1"}, {"v": "aaa"}])
        for bad_q in (
            b"{}",
            b'{"query":"   "}',
            b'{"query":"SELECT 1"}',
            b'{"query":"SELECT * FROM events"}',
            b'{"query":"SELECT * FROM `sdk-gate-project.sdk_gate.wrong`"}',
            b'{"query":"SELECT * FROM `sdk-gate-project.sdk_gate.other`"}',
            b'{"query":"SELECT * FROM `other-project.sdk_gate.events`"}',
            b'{"query":"SELECT 1 -- FROM `sdk-gate-project.sdk_gate.events`"}',
            b'{"query":"SELECT * /* FROM `sdk-gate-project.sdk_gate.events` */ FROM `sdk-gate-project.sdk_gate.events`"}',
            b'{"query":"SELECT * FROM `sdk-gate-project.sdk_gate.events` # trailing"}',
            b'{"query":"SELECT \'FROM `sdk-gate-project.sdk_gate.events`\' FROM `sdk-gate-project.sdk_gate.other`"}',
            b'{"query":"SELECT \'FROM sdk-gate-project.sdk_gate.events\'"}',
            b'{"query":"SELECT * FROM `sdk-gate-project.sdk_gate.events` UNION ALL SELECT * FROM `sdk-gate-project.sdk_gate.other`"}',
        ):
            self.assertEqual(st.handle_post(q_path, bad_q)[0], 400, bad_q)
        self.assertEqual(st.handle_post("/bigquery/v2/projects/sdk-gate-project/jobs", b"{}")[0], 404)
        self.assertEqual(st.handle_post(ins_path, b"{not-json")[0], 400)
        snap = st.status(("bq-pre-1", "bq-post-1"))
        self.assertEqual(snap["bq_inserts"], 4)
        self.assertEqual(snap["bq_queries"], 1)
        self.assertEqual(snap["bq_row_count"], 3)
        self.assertTrue(snap["all_markers_found"])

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

        # Missing namespace -> created via `kubectl create -f - -o json` (not apply), returns True.
        create_calls: list[list[str]] = []

        def fake_run_missing(args, stdin_text=None, check=True, timeout=None):
            create_calls.append(list(args))
            if args[:3] == ["get", "namespace", "fresh-ns"]:
                return subprocess.CompletedProcess(args, 1, stdout="", stderr='Error from server (NotFound): namespaces "fresh-ns" not found')
            return subprocess.CompletedProcess(args, 0, stdout=json.dumps({"metadata": {"name": "fresh-ns", "uid": "u-fresh"}}), stderr="")

        with mock.patch.object(kc, "run", side_effect=fake_run_missing):
            self.assertTrue(scg._ensure_namespace(kc, "fresh-ns"))  # pylint: disable=protected-access
        self.assertEqual(create_calls[1], ["create", "-f", "-", "-o", "json"])

    def test_run_gate_cleanup_only_deletes_created_namespace_and_writes_report_on_mock_failure(self) -> None:
        py_digest = "docker.io/library/python@sha256:" + "d" * 64
        pg_digest = "docker.io/library/postgres@sha256:" + "c" * 64
        with tempfile.TemporaryDirectory() as tmp:
            # Explicit existing namespace: never deleted; owned mocks deleted via raw UID-preconditioned DELETE.
            out = pathlib.Path(tmp) / "report.json"
            cfg = scg.parse_args(["--namespace", "existing-ns", "--cases", "otel", "--output", str(out)])
            self.assertTrue(cfg.namespace_explicit)
            cl1 = _FakeK8sCluster()
            cl1.put("Namespace", "", "existing-ns", "u-existing")
            with mock.patch.object(scg.Kubectl, "run", cl1.run), \
                 mock.patch.object(scg, "_wait_mock_ready", side_effect=RuntimeError("mock boom")):
                rc, report = scg.run_gate(cfg)
            self.assertEqual(rc, 1)
            self.assertEqual(report["overall_status"], "FAIL")
            self.assertIn("mock boom", report["setup_error"])
            self.assertNotIn("cleanup_errors", report)
            self.assertTrue(out.is_file())
            otel_name = f"sdk-otel-collector-{report['run_id']}"
            rec1 = [a for a, _ in cl1.calls]
            self.assertFalse(any(a[:1] == ["apply"] for a in rec1))
            # 1 startup probe ConfigMap + 2 otel mocks (Pod + Service).
            self.assertEqual(sum(1 for a in rec1 if a == ["create", "-f", "-", "-o", "json"]), 3)
            self.assertIn(("namespace", "", "existing-ns"), cl1.objects)
            self.assertNotIn(("pod", "existing-ns", otel_name), cl1.objects)
            self.assertNotIn(("service", "existing-ns", otel_name), cl1.objects)
            self.assertTrue(any(a[:3] == ["delete", "--raw", f"/api/v1/namespaces/existing-ns/pods/{otel_name}"] for a in rec1))
            self.assertTrue(any(a[:3] == ["delete", "--raw", f"/api/v1/namespaces/existing-ns/services/{otel_name}"] for a in rec1))
            self.assertFalse(any(a[:3] == ["delete", "--raw", "/api/v1/namespaces/existing-ns"] for a in rec1))

            # Explicit missing namespace is still shared and MUST NOT be deleted; only owned objects are cleaned.
            out2 = pathlib.Path(tmp) / "report2.json"
            cfg2 = scg.parse_args(["--namespace", "new-ns", "--cases", "otel", "--output", str(out2)])
            cl2 = _FakeK8sCluster()
            with mock.patch.object(scg.Kubectl, "run", cl2.run), \
                 mock.patch.object(scg, "_wait_mock_ready", side_effect=RuntimeError("mock boom")):
                rc2, report2 = scg.run_gate(cfg2)
            self.assertEqual(rc2, 1)
            self.assertIn(("namespace", "", "new-ns"), cl2.objects)
            self.assertNotIn(("pod", "new-ns", f"sdk-otel-collector-{report2['run_id']}"), cl2.objects)
            self.assertFalse(any(a[:3] == ["delete", "--raw", "/api/v1/namespaces/new-ns"] for a, _ in cl2.calls))

            # TimeoutExpired during cleanup must not skip remaining deletes or report writing.
            out3 = pathlib.Path(tmp) / "report3.json"
            cfg3 = scg.parse_args(["--namespace", "existing-ns", "--cases", "otel", "--output", str(out3)])
            cl3 = _FakeK8sCluster()
            cl3.put("Namespace", "", "existing-ns", "u-existing")
            cl3.timeout_delete_kinds.add("service")
            with contextlib.redirect_stderr(io.StringIO()), \
                 mock.patch.object(scg.Kubectl, "run", cl3.run), \
                 mock.patch.object(scg, "_wait_mock_ready", side_effect=RuntimeError("mock boom")):
                rc3, report3 = scg.run_gate(cfg3)
            self.assertEqual(rc3, 1)
            self.assertEqual(report3["overall_status"], "FAIL")
            self.assertTrue(out3.is_file())
            otel3 = f"sdk-otel-collector-{report3['run_id']}"
            self.assertIn(("service", "existing-ns", otel3), cl3.objects)
            self.assertNotIn(("pod", "existing-ns", otel3), cl3.objects)
            self.assertTrue(any("CLEANUP_TIMEOUT" in e for e in report3.get("cleanup_errors", [])))

            # AlreadyExists fails without adopting or deleting the foreign mock.
            out4 = pathlib.Path(tmp) / "report4.json"
            cfg4 = scg.parse_args(["--namespace", "existing-ns", "--cases", "otel", "--output", str(out4)])
            cl4 = _FakeK8sCluster()
            cl4.put("Namespace", "", "existing-ns", "u-existing")
            cl4.put("Pod", "existing-ns", "sdk-otel-collector-11223344", "u-foreign-pod")
            with mock.patch.object(scg.secrets, "token_hex", side_effect=["11223344", "tok" * 10]), \
                 mock.patch.object(scg.Kubectl, "run", cl4.run):
                rc4, report4 = scg.run_gate(cfg4)
            self.assertEqual(rc4, 1)
            self.assertEqual(report4["overall_status"], "FAIL")
            self.assertIn(("pod", "existing-ns", "sdk-otel-collector-11223344"), cl4.objects)
            self.assertFalse(any(
                a[:3] == ["delete", "--raw", "/api/v1/namespaces/existing-ns/pods/sdk-otel-collector-11223344"]
                for a, _ in cl4.calls
            ))

            # Passing case still fails the gate on cleanup/uncordon failure, skips UID-mismatched mock,
            # deletes owned Postgres Secret (without GET -o json), records resolved digests, and redacts raw+b64 password.
            out5 = pathlib.Path(tmp) / "report5.json"
            cfg5 = scg.parse_args(["--namespace", "existing-ns", "--cases", "postgres", "--output", str(out5)])
            cl5 = _FakeK8sCluster()
            cl5.put("Namespace", "", "existing-ns", "u-existing")

            def _on_create_pg(kind, _ns, _name, stored):
                if kind == "pod":
                    stored["status"] = {"containerStatuses": [{"name": "server", "imageID": pg_digest}]}

            cl5.on_create = _on_create_pg

            def fake_single_case(kc, run_cfg, case, run_id, source_node, created_jobs=None, cleanup_errors=None, resolved_image_ids=None, **_kw):
                pw = cl5.seen_passwords[0]
                b64_pw = base64.b64encode(pw.encode("utf-8")).decode("ascii")
                cl5.fail_delete_kinds["pod"] = f"delete failed raw={pw} b64={b64_pw}"
                # Replace service with a foreign UID before teardown.
                cl5.put("Service", run_cfg.namespace, f"sdk-postgres-srv-{run_id}", "u-foreign")
                if cleanup_errors is not None:
                    cleanup_errors.append("CLEANUP_FAILED rc=1 args=uncordon n1 err=boom")
                if resolved_image_ids is not None:
                    resolved_image_ids["image"] = py_digest
                return {
                    "case": case,
                    "executed": True,
                    "passed": True,
                    "status": "PASS",
                    "pre_image_id": py_digest,
                    "post_image_id": py_digest,
                    "image_id_mismatch": False,
                    "detail": f"POST_OK {pw} {b64_pw}",
                }

            stderr_buf = io.StringIO()
            with contextlib.redirect_stderr(stderr_buf), \
                 mock.patch.object(scg.Kubectl, "run", cl5.run), \
                 mock.patch.object(scg, "_wait_mock_ready"), \
                 mock.patch.object(scg, "_run_single_case", fake_single_case):
                rc5, report5 = scg.run_gate(cfg5)
            self.assertEqual(rc5, 1)
            self.assertEqual(report5["overall_status"], "FAIL")
            self.assertNotIn("image_digest_errors", report5)
            self.assertEqual(len(cl5.seen_passwords), 1)
            pw = cl5.seen_passwords[0]
            b64_pw = base64.b64encode(pw.encode("utf-8")).decode("ascii")
            report_text = out5.read_text(encoding="utf-8")
            stderr_text = stderr_buf.getvalue()
            for needle in (pw, b64_pw):
                self.assertNotIn(needle, report_text)
                self.assertNotIn(needle, stderr_text)
            self.assertEqual(report5["images"]["resolved_image_ids"]["postgres_image"], pg_digest)
            rid5 = report5["run_id"]
            self.assertEqual(cl5.objects[("service", "existing-ns", f"sdk-postgres-srv-{rid5}")]["metadata"]["uid"], "u-foreign")
            self.assertNotIn(("secret", "existing-ns", f"sdk-postgres-auth-{rid5}"), cl5.objects)
            self.assertFalse(any(
                a[:4] == ["-n", "existing-ns", "get", "secret"] and a[-2:] == ["-o", "json"]
                for a, _ in cl5.calls
            ))
            self.assertTrue(any("CLEANUP_SKIPPED_UID_MISMATCH" in e for e in report5["cleanup_errors"]))
            self.assertTrue(any("uncordon n1" in e for e in report5["cleanup_errors"]))
            self.assertTrue(any("delete failed" in e for e in report5["cleanup_errors"]))

    def test_namespace_isolation_uid_delete_and_startup_self_check(self) -> None:
        py_digest = "docker.io/library/python@sha256:" + "e" * 64
        with tempfile.TemporaryDirectory() as tmp:
            # 1. Concurrent omitted-namespace runs A and B use distinct private namespaces and never collide.
            shared = _FakeK8sCluster()
            enter_barrier = threading.Barrier(2)
            exit_barrier = threading.Barrier(2)
            outcomes: dict[str, tuple[int, dict]] = {}

            def _pass_case(_kc, run_cfg, case, _run_id, _src, **_kw):
                enter_barrier.wait(timeout=5)
                with shared.lock:
                    ns_names = [k[2] for k in shared.objects if k[0] == "namespace"]
                exit_barrier.wait(timeout=5)
                self.assertEqual(len(ns_names), 2)
                self.assertIn(run_cfg.namespace, ns_names)
                return {
                    "case": case, "executed": True, "passed": True, "status": "PASS",
                    "pre_image_id": py_digest, "post_image_id": py_digest, "image_id_mismatch": False,
                }

            def _worker(label: str) -> None:
                cfg = scg.parse_args(["--cases", "sqlite", "--output", f"{tmp}/{label}.json"])
                self.assertFalse(cfg.namespace_explicit)
                outcomes[label] = scg.run_gate(cfg)

            with mock.patch.object(scg.Kubectl, "run", shared.run), \
                 mock.patch.object(scg, "_run_single_case", _pass_case):
                ta = threading.Thread(target=_worker, args=("a",))
                tb = threading.Thread(target=_worker, args=("b",))
                ta.start()
                tb.start()
                ta.join(timeout=10)
                tb.join(timeout=10)
            self.assertEqual(outcomes["a"][0], 0, outcomes["a"][1])
            self.assertEqual(outcomes["b"][0], 0, outcomes["b"][1])
            ns_a = outcomes["a"][1]["namespace"]
            ns_b = outcomes["b"][1]["namespace"]
            self.assertNotEqual(ns_a, ns_b)
            self.assertEqual(ns_a, f"{scg.DEFAULT_NAMESPACE}-{outcomes['a'][1]['run_id']}")
            self.assertEqual(ns_b, f"{scg.DEFAULT_NAMESPACE}-{outcomes['b'][1]['run_id']}")
            self.assertEqual([k for k in shared.objects if k[0] == "namespace"], [])

            # 2. Omitted-namespace AlreadyExists never adopts or deletes; replaced namespace is protected.
            cl_ns = _FakeK8sCluster()
            cl_ns.put("Namespace", "", f"{scg.DEFAULT_NAMESPACE}-dead0001", "u-foreign-ns")
            cfg_ns = scg.parse_args(["--cases", "sqlite", "--output", f"{tmp}/ns-exists.json"])
            with mock.patch.object(scg.secrets, "token_hex", side_effect=["dead0001", "a" * 32]), \
                 mock.patch.object(scg.Kubectl, "run", cl_ns.run):
                rc_ex, rep_ex = scg.run_gate(cfg_ns)
            self.assertEqual(rc_ex, 1)
            self.assertIn("Refusing to adopt", rep_ex["setup_error"])
            self.assertEqual(cl_ns.objects[("namespace", "", f"{scg.DEFAULT_NAMESPACE}-dead0001")]["metadata"]["uid"], "u-foreign-ns")
            self.assertFalse(any(a[:1] == ["delete"] for a, _ in cl_ns.calls))

            cl_rep = _FakeK8sCluster()

            def _replace_ns(_kc, run_cfg, case, _run_id, _src, **_kw):
                cl_rep.put("Namespace", "", run_cfg.namespace, "u-replaced-ns")
                return {
                    "case": case, "executed": True, "passed": True, "status": "PASS",
                    "pre_image_id": py_digest, "post_image_id": py_digest,
                }

            with contextlib.redirect_stderr(io.StringIO()), \
                 mock.patch.object(scg.Kubectl, "run", cl_rep.run), \
                 mock.patch.object(scg, "_run_single_case", _replace_ns):
                rc_r, rep_r = scg.run_gate(scg.parse_args(["--cases", "sqlite", "--output", f"{tmp}/ns-rep.json"]))
            self.assertEqual(rc_r, 1)
            self.assertEqual(cl_rep.objects[("namespace", "", rep_r["namespace"])]["metadata"]["uid"], "u-replaced-ns")
            self.assertTrue(any("CLEANUP_SKIPPED_UID_MISMATCH" in e for e in rep_r["cleanup_errors"]))

            # 3. Missing-UID fail-closed (never deletes by name).
            kc = scg.Kubectl("ctx")
            with self.assertRaises(ValueError):
                kc.delete_with_uid("/api/v1/namespaces/ns/pods/p", "")
            cl_uid = _FakeK8sCluster()
            cl_uid.put("Pod", "ns", "p-no-tok", "u-1")
            cl_uid.put("Pod", "ns", "p-foreign-tok", "u-2", annotations={scg.OWNER_TOKEN_ANNOTATION: "tok-foreign"})
            cl_uid.put("Pod", "ns", "p-no-uid", "", annotations={scg.OWNER_TOKEN_ANNOTATION: "tok-1"})
            errs: list[str] = []
            with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", cl_uid.run):
                self.assertFalse(scg._delete_owned_mock(kc, "ns", "pod", "p-no-tok", "", errs, owner_token="tok-1"))  # pylint: disable=protected-access
                self.assertFalse(scg._delete_owned_mock(kc, "ns", "pod", "p-foreign-tok", "", errs, owner_token="tok-1"))  # pylint: disable=protected-access
                self.assertFalse(scg._delete_owned_mock(kc, "ns", "pod", "p-no-uid", "", errs, owner_token="tok-1"))  # pylint: disable=protected-access
                cl_uid.empty_uid_create_kinds.add("pod")
                with self.assertRaisesRegex(RuntimeError, "empty metadata.uid"):
                    kc.create_obj({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p-new", "namespace": "ns"}})
            self.assertEqual(len(errs), 3)
            self.assertIn(("pod", "ns", "p-foreign-tok"), cl_uid.objects)
            self.assertTrue(any("CLEANUP_SKIPPED_UNVERIFIED_OWNER pod/p-foreign-tok" in e for e in errs))
            self.assertFalse(any(a[:1] == ["delete"] for a, _ in cl_uid.calls))

            # 4. Replacement-after-GET returns 409 Conflict and preserves the replacement object.
            cl_race = _FakeK8sCluster()
            cl_race.put("Service", "ns", "svc-1", "u-old", annotations={scg.OWNER_TOKEN_ANNOTATION: "tok-1"})

            def _swap_before_delete(kind, ns, name, objs):
                if (kind, ns, name) == ("service", "ns", "svc-1"):
                    objs[(kind, ns, name)]["metadata"]["uid"] = "u-new"

            cl_race.on_before_delete = _swap_before_delete
            race_errs: list[str] = []
            with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", cl_race.run):
                self.assertFalse(scg._delete_owned_mock(kc, "ns", "service", "svc-1", "u-old", race_errs))  # pylint: disable=protected-access
            self.assertEqual(cl_race.objects[("service", "ns", "svc-1")]["metadata"]["uid"], "u-new")
            self.assertTrue(any("CLEANUP_SKIPPED_UID_CONFLICT" in e for e in race_errs))

            # 5. Ambiguous create timeout reconciled by owner token (matching deleted; foreign/missing token tested in #3).
            cl_to = _FakeK8sCluster()
            cl_to.put("Namespace", "", "shared-ns", "u-shared")
            cl_to.timeout_create_kinds.add("secret")
            cfg_to = scg.parse_args(["--namespace", "shared-ns", "--cases", "postgres", "--output", f"{tmp}/to.json"])
            with mock.patch.object(scg.Kubectl, "run", cl_to.run):
                rc_to, rep_to = scg.run_gate(cfg_to)
            self.assertEqual(rc_to, 1)
            self.assertNotIn("cleanup_errors", rep_to)
            self.assertNotIn(("secret", "shared-ns", f"sdk-postgres-auth-{rep_to['run_id']}"), cl_to.objects)
            self.assertFalse(any(
                a[:4] == ["-n", "shared-ns", "get", "secret"] and a[-2:] == ["-o", "json"]
                for a, _ in cl_to.calls
            ))

            # 6. Owned Hibernaut cleanup deletes only when ownerReferences matches Job UID.
            cl_hb = _FakeK8sCluster()
            cl_hb.put("Hibernaut", "ns", "j-own", "u-hb-1", owner_refs=[{"kind": "Job", "uid": "u-job-1"}])
            cl_hb.put("Hibernaut", "ns", "j-other", "u-hb-2", owner_refs=[{"kind": "Job", "uid": "u-job-other"}])
            hb_errs: list[str] = []
            with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", cl_hb.run):
                self.assertTrue(scg._delete_owned_hibernaut(kc, "ns", "j-own", "u-job-1", hb_errs))  # pylint: disable=protected-access
                self.assertFalse(scg._delete_owned_hibernaut(kc, "ns", "j-other", "u-job-1", hb_errs))  # pylint: disable=protected-access
            self.assertNotIn(("hibernaut", "ns", "j-own"), cl_hb.objects)
            self.assertIn(("hibernaut", "ns", "j-other"), cl_hb.objects)
            self.assertEqual(len(hb_errs), 1)

            # 7. Startup bogus-UID 409 self-check aborts immediately on 200 or non-409 without creating mocks or deleting ns.
            for label, enforce, err_txt in (("200", False, None), ("500", True, "Internal Server Error (500)")):
                cl_bad = _FakeK8sCluster(enforce_uid_precondition=enforce)
                cl_bad.bogus_delete_error = err_txt
                with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", cl_bad.run):
                    rc_b, rep_b = scg.run_gate(scg.parse_args(["--cases", "otel", "--output", f"{tmp}/probe-{label}.json"]))
                self.assertEqual(rc_b, 1)
                self.assertIn("Startup UID-precondition self-check failed", rep_b["setup_error"])
                self.assertIn(("namespace", "", rep_b["namespace"]), cl_bad.objects)
                self.assertFalse(any(k[0] in ("pod", "service") for k in cl_bad.objects))
                self.assertFalse(any(
                    a[:3] == ["delete", "--raw", f"/api/v1/namespaces/{rep_b['namespace']}"]
                    for a, _ in cl_bad.calls
                ))
                self.assertTrue(any("CLEANUP_SKIPPED_UNVERIFIED_DELETE" in e for e in rep_b["cleanup_errors"]))

    def test_resolved_digests_bq_idle_timeout_and_redaction(self) -> None:
        d1 = "docker.io/library/python@sha256:" + "1" * 64
        d2 = "docker.io/library/python@sha256:" + "2" * 64
        pg = "docker.io/library/postgres@sha256:" + "3" * 64

        # Retry missing imageID until a valid @sha256: digest appears.
        kc = scg.Kubectl("ctx")
        responses = [
            subprocess.CompletedProcess([], 0, json.dumps({"metadata": {"uid": "u-p1"}, "status": {"containerStatuses": [{"name": "client", "imageID": ""}]}}), ""),
            subprocess.CompletedProcess([], 0, json.dumps({"metadata": {"uid": "u-p1"}, "status": {"containerStatuses": [{"name": "client", "imageID": "python:3.11-slim"}]}}), ""),
            subprocess.CompletedProcess([], 0, json.dumps({"metadata": {"uid": "u-p1"}, "status": {"containerStatuses": [{"name": "client", "imageID": d1}]}}), ""),
        ]
        with mock.patch.object(kc, "run", side_effect=responses), mock.patch.object(scg.time, "sleep"):
            self.assertEqual(scg._resolve_pod_image_id(kc, "ns", "p1", "client", expected_uid="u-p1"), d1)  # pylint: disable=protected-access

        # Missing/invalid required digests fail non-dry-run build_report; dry_run stays NOT_RUN.
        rep_missing = scg.build_report(
            "ctx", "ns", ["postgres"],
            [{"case": "postgres", "executed": True, "passed": True, "pre_image_id": d1, "post_image_id": "python:latest"}],
            dry_run=False, run_id="r1", images={"resolved_image_ids": {}},
        )
        self.assertEqual(rep_missing["overall_status"], "FAIL")
        self.assertEqual(len(rep_missing["image_digest_errors"]), 2)

        rep_dry = scg.build_report("ctx", "ns", ["postgres"], [], dry_run=True, run_id="r1")
        self.assertEqual(rep_dry["overall_status"], "NOT_RUN")
        self.assertNotIn("image_digest_errors", rep_dry)

        # Valid digests pass; pre-vs-post and across-case drift are flagged in image_digest_diffs.
        rep_ok = scg.build_report(
            "ctx", "ns", ["postgres"],
            [{"case": "postgres", "executed": True, "passed": True, "pre_image_id": d1, "post_image_id": d1}],
            dry_run=False, run_id="r1", images={"resolved_image_ids": {"postgres_image": pg}},
        )
        self.assertEqual(rep_ok["overall_status"], "PASS")
        self.assertNotIn("image_digest_diffs", rep_ok)

        rep_drift = scg.build_report(
            "ctx", "ns", ["sqlite", "grpc"],
            [
                {"case": "sqlite", "executed": True, "passed": True, "pre_image_id": d1, "post_image_id": d2, "image_id_mismatch": True},
                {"case": "grpc", "executed": True, "passed": True, "pre_image_id": d2, "post_image_id": d2, "image_id_mismatch": False},
            ],
            dry_run=False, run_id="r1",
        )
        self.assertEqual(rep_drift["overall_status"], "PASS")
        self.assertEqual({d["scope"] for d in rep_drift["image_digest_diffs"]}, {"pre_vs_post", "across_cases"})

        # BQ idle timeout default (660s vs 540s proceed wait) and overrides.
        self.assertEqual(scg.DEFAULT_BQ_IDLE_TIMEOUT_SECONDS, 660)
        self.assertEqual(scg.compute_bq_idle_timeout_seconds(420), 660)
        self.assertEqual(scg.compute_bq_idle_timeout_seconds(60), 420)
        self.assertEqual(scg.compute_bq_idle_timeout_seconds(600), 840)
        def_mocks = scg.build_mock_service_manifests("ns", scg.DEFAULT_IMAGE, run_id="r1", owner_token="tok-abc")
        bq_env = {e["name"]: e["value"] for e in def_mocks["bigquery"][0]["spec"]["containers"][0]["env"]}
        self.assertEqual(bq_env["BQ_IDLE_TIMEOUT_SECONDS"], "660")
        self.assertEqual(def_mocks["bigquery"][0]["metadata"]["annotations"][scg.OWNER_TOKEN_ANNOTATION], "tok-abc")
        ov_mocks = scg.build_mock_service_manifests(
            "ns", scg.DEFAULT_IMAGE, run_id="r1", bq_idle_timeout_seconds=scg.compute_bq_idle_timeout_seconds(600)
        )
        ov_env = {e["name"]: e["value"] for e in ov_mocks["bigquery"][0]["spec"]["containers"][0]["env"]}
        self.assertEqual(ov_env["BQ_IDLE_TIMEOUT_SECONDS"], "840")

        # Raw and base64 secret redaction happens BEFORE truncation (no leaked prefix at boundary).
        secret = "SuperSecretPgPass_9876543210"
        b64 = base64.b64encode(secret.encode("utf-8")).decode("ascii")
        self.assertEqual(scg._redact_secret({"a": f"{secret}:{b64}"}, secret), {"a": "<REDACTED>:<REDACTED>"})  # pylint: disable=protected-access
        for needle in (secret, b64):
            padded = ("x" * 40) + needle + "tail"
            out = scg._sanitize_redacted(padded, 50, secret)  # pylint: disable=protected-access
            self.assertNotIn(needle[:8], out)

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
            img_id = "docker.io/library/python@sha256:" + "f" * 64
            cs = [{"name": "client", "imageID": img_id}]

            def fake_run(args, stdin_text=None, check=True, timeout=None):
                if args[:2] == ["create", "-f"]:
                    return subprocess.CompletedProcess(args, 0, json.dumps({"metadata": {"uid": "u-job-1"}}), "")
                if "annotate" in args:
                    state["triggered"] = True
                    return subprocess.CompletedProcess(args, 0, "", "")
                if args[:4] == ["-n", "sdk-ns", "get", "pods"]:
                    items = [{"metadata": {"name": "p-pre", "uid": "u-pre", "creationTimestamp": "2026-01-01T00:00:01Z"}, "spec": {"nodeName": "n1"}, "status": {"phase": "Running", "containerStatuses": cs}}]
                    if state["triggered"]:
                        items.append({"metadata": {"name": "p-post", "uid": "u-post", "creationTimestamp": "2026-01-01T00:00:02Z"}, "spec": {"nodeName": "n2"}, "status": {"phase": "Running", "containerStatuses": cs}})
                    return subprocess.CompletedProcess(args, 0, json.dumps({"items": items}), "")
                if args[:4] == ["-n", "sdk-ns", "get", "pod"]:
                    if args[4] == "p-pre":
                        return subprocess.CompletedProcess(args, 0, json.dumps({"metadata": {"name": "p-pre", "uid": "u-pre"}, "spec": {"nodeName": "n1"}, "status": {"phase": "Running", "containerStatuses": cs}}), "")
                    return subprocess.CompletedProcess(args, 0, json.dumps({"metadata": {"name": "p-post", "uid": "u-post"}, "spec": {"nodeName": "n2"}, "status": {"phase": "Succeeded", "containerStatuses": cs}}), "")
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

    def test_strict_server_reasons_and_negative_probe_guards(self) -> None:
        # Anchored kubectl server errors and parsed Kubernetes JSON Status succeed.
        self.assertTrue(scg._is_not_found_text('Error from server (NotFound): pods "p" not found'))  # pylint: disable=protected-access
        self.assertTrue(scg._is_not_found_text('W1227 warn\nError from server (NotFound): pods "p" not found'))  # pylint: disable=protected-access
        self.assertTrue(scg._is_not_found_text('{"kind":"Status","status":"Failure","reason":"NotFound","code":404}'))  # pylint: disable=protected-access
        self.assertTrue(scg._is_not_found_text('{"reason":"NotFound"}'))  # pylint: disable=protected-access
        self.assertTrue(scg._is_already_exists_text('Error from server (AlreadyExists): pods "p" already exists'))  # pylint: disable=protected-access
        self.assertTrue(scg._is_already_exists_text('{"kind":"Status","status":"Failure","reason":"AlreadyExists","code":409}'))  # pylint: disable=protected-access
        self.assertTrue(scg._is_conflict_text("Error from server (Conflict): uid mismatch"))  # pylint: disable=protected-access
        self.assertTrue(scg._is_conflict_text('{"kind":"Status","status":"Failure","reason":"Conflict","code":409}'))  # pylint: disable=protected-access
        self.assertTrue(scg._is_conflict_text('{"reason":"Conflict"}'))  # pylint: disable=protected-access

        # Client/config errors, wrong server reasons, conflicting lines, and prose are rejected.
        for bad_nf in (
            'Error in configuration: context "mycontext" not found',
            'error: context "mycontext" not found',
            "Error from server (Forbidden): namespace not found in policy",
            "proxy status code 404 (404)",
            ' Error from server (NotFound): indented',
            '{"kind":"Status","reason":"NotFound","code":403}',
            '{"kind":"Pod","reason":"NotFound","code":404}',
            '{"kind":"Status","status":"Success","reason":"NotFound","code":404}',
        ):
            self.assertFalse(scg._is_not_found_text(bad_nf), bad_nf)  # pylint: disable=protected-access
        for bad_ae in (
            "error: local file already exists",
            "Error from server (Forbidden): resource already exists",
            '{"kind":"Status","reason":"AlreadyExists","code":404}',
        ):
            self.assertFalse(scg._is_already_exists_text(bad_ae), bad_ae)  # pylint: disable=protected-access
        for bad_cf in (
            "Error from server (Forbidden): admission rule conflict",
            "Error from server (Forbidden): denied\nError from server (Conflict): quoted",
            "proxy error: 409 bytes transferred",
            "Internal Server Error (409)",
            " Error from server (Conflict): indented",
            '{"kind":"Status","reason":"Conflict","code":403}',
            '{"kind":"Status","reason":"Forbidden","code":409}',
            '{"kind":"Status","reason":"Conflict","code":"409"}',
        ):
            self.assertFalse(scg._is_conflict_text(bad_cf), bad_cf)  # pylint: disable=protected-access

        kc = scg.Kubectl("ctx")
        # Client "context not found" during cleanup GET is a cleanup error, not NotFound.
        for msg in (
            'Error in configuration: context "mycontext" not found',
            'error: context "mycontext" not found',
        ):
            errs: list[str] = []
            with contextlib.redirect_stderr(io.StringIO()), \
                 mock.patch.object(kc, "run", return_value=subprocess.CompletedProcess([], 1, "", msg)):
                self.assertFalse(scg._delete_owned_resource(kc, "ns", "pod", "p1", "u-1", errs))  # pylint: disable=protected-access
            self.assertEqual(len(errs), 1)
            self.assertIn("CLEANUP_FAILED", errs[0])

        # Forbidden containing "conflict" fails _verify_uid_precondition_delete without issuing real-UID delete.
        cl_forb = _FakeK8sCluster()
        cl_forb.put("Namespace", "", "shared-ns", "u-shared")
        cl_forb.bogus_delete_error = "Error from server (Forbidden): admission rule conflict"
        forb_errs: list[str] = []
        with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", cl_forb.run):
            with self.assertRaisesRegex(RuntimeError, "expected 409 Conflict"):
                scg._verify_uid_precondition_delete(kc, "shared-ns", "r1", "tok-1", forb_errs)  # pylint: disable=protected-access
        self.assertIn(("configmap", "shared-ns", "sdk-uid-probe-r1"), cl_forb.objects)
        self.assertEqual(sum(1 for a, _ in cl_forb.calls if a[:2] == ["delete", "--raw"]), 1)
        self.assertTrue(any("CLEANUP_SKIPPED_UNVERIFIED_DELETE configmap/sdk-uid-probe-r1" in e for e in forb_errs))

        # Conflict is rejected if the probe ConfigMap vanished or changed UID/token before re-probe.
        for mode in ("vanished", "uid_changed", "token_changed"):
            cl_post = _FakeK8sCluster()
            cl_post.put("Namespace", "", "shared-ns", "u-shared")
            orig_run = cl_post.run

            def _mutating_run(args, stdin_text=None, check=True, timeout=None, _m=mode, _cl=cl_post, _orig=orig_run):
                res = _orig(args, stdin_text=stdin_text, check=check, timeout=timeout)
                if args[:2] == ["delete", "--raw"] and res.returncode != 0:
                    key = ("configmap", "shared-ns", "sdk-uid-probe-r2")
                    if _m == "vanished":
                        _cl.objects.pop(key, None)
                    elif _m == "uid_changed":
                        _cl.objects[key]["metadata"]["uid"] = "u-other"
                    else:
                        _cl.objects[key]["metadata"]["annotations"][scg.OWNER_TOKEN_ANNOTATION] = "tok-other"
                return res

            post_errs: list[str] = []
            with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", side_effect=_mutating_run):
                with self.assertRaisesRegex(RuntimeError, "not preserved intact"):
                    scg._verify_uid_precondition_delete(kc, "shared-ns", "r2", "tok-2", post_errs)  # pylint: disable=protected-access
            self.assertEqual(sum(1 for a, _ in cl_post.calls if a[:2] == ["delete", "--raw"]), 1, mode)
            if mode == "vanished":
                self.assertEqual(post_errs, [])
            else:
                self.assertTrue(any("CLEANUP_SKIPPED_UNVERIFIED_DELETE configmap/sdk-uid-probe-r2" in e for e in post_errs), mode)

        # Bogus-UID TimeoutExpired in shared explicit --namespace records probe identity in cleanup_errors.
        with tempfile.TemporaryDirectory() as tmp:
            cl_to = _FakeK8sCluster()
            cl_to.put("Namespace", "", "shared-ns", "u-shared")
            cl_to.timeout_delete_kinds.add("configmap")
            cfg = scg.parse_args(["--namespace", "shared-ns", "--cases", "otel", "--output", f"{tmp}/to.json"])
            with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", cl_to.run):
                rc, rep = scg.run_gate(cfg, reconcile_delay_s=0.0)
            self.assertEqual(rc, 1)
            self.assertIn("timed out", rep["setup_error"])
            probe_name = f"sdk-uid-probe-{rep['run_id']}"
            probe_uid = cl_to.objects[("configmap", "shared-ns", probe_name)]["metadata"]["uid"]
            self.assertTrue(any(
                f"CLEANUP_SKIPPED_UNVERIFIED_DELETE configmap/{probe_name} uid={probe_uid}" in e
                for e in rep.get("cleanup_errors", [])
            ), rep)
            self.assertIn(("namespace", "", "shared-ns"), cl_to.objects)
            self.assertFalse(any(k[0] in ("pod", "service") for k in cl_to.objects))

    def test_startup_create_timeout_reconciliation_and_late_visibility(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            # 1. Startup namespace and configmap TimeoutExpired (stored) reconcile via negative check + UID cleanup.
            for kind in ("namespace", "configmap"):
                cl = _FakeK8sCluster()
                cl.timeout_create_kinds.add(kind)
                cfg = scg.parse_args(["--cases", "sqlite", "--output", f"{tmp}/to-{kind}.json"])
                with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", cl.run):
                    rc, rep = scg.run_gate(cfg, reconcile_delay_s=0.0)
                self.assertEqual(rc, 1, kind)
                self.assertIn(f"Ambiguous create failure for {kind}/", rep["setup_error"])
                self.assertNotIn("cleanup_errors", rep, rep)
                self.assertEqual(cl.objects, {}, kind)
                dels = [
                    (a[2], json.loads(body or "{}")["preconditions"]["uid"])
                    for a, body in cl.calls
                    if a[:2] == ["delete", "--raw"]
                ]
                self.assertEqual(len(dels), 3, (kind, dels))
                self.assertIn("/configmaps/", dels[0][0])
                self.assertEqual(dels[0][1], "00000000-0000-0000-0000-000000000000")
                self.assertEqual(dels[1][0], dels[0][0])
                self.assertNotEqual(dels[1][1], dels[0][1])
                self.assertEqual(dels[2][0], f"/api/v1/namespaces/{rep['namespace']}")

            # 2. Startup namespace TimeoutExpired with failed negative check NEVER raw-deletes the namespace.
            cl_unv = _FakeK8sCluster(enforce_uid_precondition=False)
            cl_unv.timeout_create_kinds.add("namespace")
            with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", cl_unv.run):
                rc_u, rep_u = scg.run_gate(
                    scg.parse_args(["--cases", "sqlite", "--output", f"{tmp}/to-ns-unv.json"]),
                    reconcile_delay_s=0.0,
                )
            self.assertEqual(rc_u, 1)
            self.assertIn(("namespace", "", rep_u["namespace"]), cl_unv.objects)
            self.assertFalse(any(
                a[:3] == ["delete", "--raw", f"/api/v1/namespaces/{rep_u['namespace']}"]
                for a, _ in cl_unv.calls
            ))
            self.assertTrue(any(
                f"CLEANUP_SKIPPED_UNVERIFIED_DELETE namespace/{rep_u['namespace']}" in e
                for e in rep_u.get("cleanup_errors", [])
            ))

            # 3. Startup namespace TimeoutExpired where object never appears -> 3 probes, no CLEANUP_SKIPPED.
            cl_nf = _FakeK8sCluster()
            orig_nf = cl_nf.run

            def _drop_ns_create(args, stdin_text=None, check=True, timeout=None):
                if args[:2] == ["create", "-f"]:
                    raise subprocess.TimeoutExpired(cmd=args, timeout=60)
                return orig_nf(args, stdin_text=stdin_text, check=check, timeout=timeout)

            with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", side_effect=_drop_ns_create):
                rc_nf, rep_nf = scg.run_gate(
                    scg.parse_args(["--cases", "sqlite", "--output", f"{tmp}/to-ns-nf.json"]),
                    reconcile_delay_s=0.0,
                )
            self.assertEqual(rc_nf, 1)
            self.assertIn("Ambiguous create failure for namespace/", rep_nf["setup_error"])
            self.assertNotIn("cleanup_errors", rep_nf)
            self.assertEqual(sum(1 for a, _ in cl_nf.calls if a[:2] == ["get", "namespace"]), 3)
            self.assertFalse(any(a[:1] == ["delete"] for a, _ in cl_nf.calls))

            # 4. Startup configmap TimeoutExpired in shared namespace when never created -> 3 probes, no CLEANUP_SKIPPED.
            cl_cm_nf = _FakeK8sCluster()
            cl_cm_nf.put("Namespace", "", "shared-ns", "u-shared")
            orig_cm_nf = cl_cm_nf.run

            def _drop_cm_create(args, stdin_text=None, check=True, timeout=None):
                if args[:2] == ["create", "-f"]:
                    raise subprocess.TimeoutExpired(cmd=args, timeout=60)
                return orig_cm_nf(args, stdin_text=stdin_text, check=check, timeout=timeout)

            with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", side_effect=_drop_cm_create):
                rc_cnf, rep_cnf = scg.run_gate(
                    scg.parse_args(["--namespace", "shared-ns", "--cases", "sqlite", "--output", f"{tmp}/to-cm-nf.json"]),
                    reconcile_delay_s=0.0,
                )
            self.assertEqual(rc_cnf, 1)
            self.assertNotIn("cleanup_errors", rep_cnf)
            self.assertEqual(sum(1 for a, _ in cl_cm_nf.calls if a[:4] == ["-n", "shared-ns", "get", "configmap"]), 3)
            self.assertFalse(any(a[:1] == ["delete"] for a, _ in cl_cm_nf.calls))

            # 5. Startup namespace/configmap reconcile mismatch or error -> CLEANUP_SKIPPED_*, no raw delete.
            for kind in ("namespace", "configmap"):
                for mode, want_tag in (("foreign", "CLEANUP_SKIPPED_UNVERIFIED_OWNER"), ("error", "CLEANUP_SKIPPED_UNVERIFIED_DELETE")):
                    cl_m = _FakeK8sCluster()
                    if kind == "configmap":
                        cl_m.put("Namespace", "", "shared-ns", "u-shared")
                    cl_m.timeout_create_kinds.add(kind)
                    if mode == "foreign":
                        cl_m.on_create = lambda _k, _ns, _n, st: st["metadata"]["annotations"].__setitem__(
                            scg.OWNER_TOKEN_ANNOTATION, "foreign-tok"
                        )
                    orig_m = cl_m.run

                    def _run_m(args, stdin_text=None, check=True, timeout=None, _k=kind, _m=mode, _orig=orig_m):
                        is_target_get = (
                            args[:2] == ["get", "namespace"]
                            if _k == "namespace"
                            else args[:4] == ["-n", "shared-ns", "get", "configmap"]
                        )
                        if _m == "error" and is_target_get:
                            return subprocess.CompletedProcess(args, 1, "", 'error: context "bad" not found')
                        return _orig(args, stdin_text=stdin_text, check=check, timeout=timeout)

                    argv = ["--cases", "sqlite", "--output", f"{tmp}/to-{kind}-{mode}.json"]
                    if kind == "configmap":
                        argv = ["--namespace", "shared-ns"] + argv
                    with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", side_effect=_run_m):
                        rc_m, rep_m = scg.run_gate(scg.parse_args(argv), reconcile_delay_s=0.0)
                    self.assertEqual(rc_m, 1, (kind, mode))
                    self.assertEqual(len(rep_m.get("cleanup_errors", [])), 1, rep_m)
                    self.assertIn(want_tag, rep_m["cleanup_errors"][0])
                    key = (
                        ("namespace", "", rep_m["namespace"])
                        if kind == "namespace"
                        else ("configmap", "shared-ns", f"sdk-uid-probe-{rep_m['run_id']}")
                    )
                    self.assertIn(key, cl_m.objects)
                    self.assertFalse(any(a[:1] == ["delete"] for a, _ in cl_m.calls))

            # 6. Startup configmap AlreadyExists hard-fails without adoption or delete.
            cl_ae = _FakeK8sCluster()
            cl_ae.put("Namespace", "", "shared-ns", "u-shared")
            cl_ae.put("ConfigMap", "shared-ns", "sdk-uid-probe-beef0001", "u-foreign-cm")
            with mock.patch.object(scg.secrets, "token_hex", side_effect=["beef0001", "b" * 32]), \
                 mock.patch.object(scg.Kubectl, "run", cl_ae.run):
                rc_ae, rep_ae = scg.run_gate(
                    scg.parse_args(["--namespace", "shared-ns", "--cases", "sqlite", "--output", f"{tmp}/cm-ae.json"]),
                    reconcile_delay_s=0.0,
                )
            self.assertEqual(rc_ae, 1)
            self.assertIn("Refusing to adopt", rep_ae["setup_error"])
            self.assertNotIn("cleanup_errors", rep_ae)
            self.assertIn(("configmap", "shared-ns", "sdk-uid-probe-beef0001"), cl_ae.objects)
            self.assertFalse(any(a[:1] == ["delete"] for a, _ in cl_ae.calls))

            # 7. Late visibility after initial GET NotFound (startup namespace and general ambiguous create).
            cl_late_ns = _FakeK8sCluster()
            cl_late_ns.timeout_create_kinds.add("namespace")
            orig_late_ns = cl_late_ns.run
            ns_gets = {"n": 0}

            def _late_ns_run(args, stdin_text=None, check=True, timeout=None):
                if args[:2] == ["get", "namespace"]:
                    ns_gets["n"] += 1
                    if ns_gets["n"] == 1:
                        return subprocess.CompletedProcess(args, 1, "", 'Error from server (NotFound): namespaces "x" not found')
                return orig_late_ns(args, stdin_text=stdin_text, check=check, timeout=timeout)

            with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", side_effect=_late_ns_run):
                rc_l, rep_l = scg.run_gate(
                    scg.parse_args(["--cases", "sqlite", "--output", f"{tmp}/late-ns.json"]),
                    reconcile_delay_s=0.0,
                )
            self.assertEqual(rc_l, 1)
            self.assertNotIn("cleanup_errors", rep_l)
            self.assertEqual(cl_late_ns.objects, {})

            cl_late_pod = _FakeK8sCluster()
            cl_late_pod.put("Pod", "ns", "p-late", "u-late", annotations={scg.OWNER_TOKEN_ANNOTATION: "tok-late"})
            orig_late_pod = cl_late_pod.run
            pod_gets = {"n": 0}

            def _late_pod_run(args, stdin_text=None, check=True, timeout=None):
                if args[:5] == ["-n", "ns", "get", "pod", "p-late"]:
                    pod_gets["n"] += 1
                    if pod_gets["n"] == 1:
                        return subprocess.CompletedProcess(args, 1, "", 'Error from server (NotFound): pods "p-late" not found')
                return orig_late_pod(args, stdin_text=stdin_text, check=check, timeout=timeout)

            late_errs: list[str] = []
            with mock.patch.object(scg.Kubectl, "run", side_effect=_late_pod_run):
                ok = scg._delete_owned_resource(  # pylint: disable=protected-access
                    scg.Kubectl("ctx"), "ns", "pod", "p-late", "", late_errs,
                    owner_token="tok-late", reconcile_delay_s=0.0,
                )
            self.assertTrue(ok)
            self.assertEqual(late_errs, [])
            self.assertNotIn(("pod", "ns", "p-late"), cl_late_pod.objects)

    def test_pod_uid_pinned_resolved_image_digests(self) -> None:
        d1 = "docker.io/library/python@sha256:" + "1" * 64
        d2 = "docker.io/library/python@sha256:" + "2" * 64
        pg_foreign = "docker.io/library/postgres@sha256:" + "9" * 64
        kc = scg.Kubectl("ctx")

        def _pod_json(name: str, uid: str, img: str, phase: str = "Running", node: str = "n1") -> dict:
            return {
                "metadata": {"name": name, "uid": uid, "creationTimestamp": "2026-01-01T00:00:01Z"},
                "spec": {"nodeName": node},
                "status": {"phase": phase, "containerStatuses": [{"name": "client", "imageID": img}]},
            }

        # Empty expected_uid fails closed without polling; mismatched initial_pod and mid-retry UID are ignored.
        with mock.patch.object(kc, "run") as mrun:
            self.assertEqual(
                scg._resolve_pod_image_id(kc, "ns", "p1", "client", initial_pod=_pod_json("p1", "u-1", d1), expected_uid=""),  # pylint: disable=protected-access
                "",
            )
            mrun.assert_not_called()

        replaced_resps = [
            subprocess.CompletedProcess([], 0, json.dumps(_pod_json("p1", "u-1", "")), ""),
            subprocess.CompletedProcess([], 0, json.dumps(_pod_json("p1", "u-2", d2)), ""),
            subprocess.CompletedProcess([], 0, json.dumps(_pod_json("p1", "u-2", d2)), ""),
        ]
        with mock.patch.object(kc, "run", side_effect=replaced_resps):
            self.assertEqual(
                scg._resolve_pod_image_id(  # pylint: disable=protected-access
                    kc, "ns", "p1", "client",
                    initial_pod=_pod_json("p1", "u-0", d1),
                    expected_uid="u-1", attempts=3, delay_s=0.0,
                ),
                "",
            )

        recovered_resps = [
            subprocess.CompletedProcess([], 0, json.dumps(_pod_json("p1", "u-2", d2)), ""),
            subprocess.CompletedProcess([], 0, json.dumps(_pod_json("p1", "u-1", d1)), ""),
        ]
        with mock.patch.object(kc, "run", side_effect=recovered_resps):
            self.assertEqual(
                scg._resolve_pod_image_id(kc, "ns", "p1", "client", expected_uid="u-1", attempts=3, delay_s=0.0),  # pylint: disable=protected-access
                d1,
            )

        with tempfile.TemporaryDirectory() as tmp:
            cfg = scg.parse_args(["--namespace", "sdk-ns", "--cases", "grpc", "--no-cleanup", "--output", f"{tmp}/r.json"])

            def _run_abc(*, b_name="p-b", b_uid="u-b", b_retry_img="", b_retry_uid="u-b",
                         c_uid="u-c", c_poll_uid="u-c", c_img=d1):
                state = {"pre_polls": 0, "triggered": False, "get_pods": []}

                def _fake(args, stdin_text=None, check=True, timeout=None):
                    if args[:2] == ["create", "-f"]:
                        return subprocess.CompletedProcess(args, 0, json.dumps({"metadata": {"uid": "u-job-1"}}), "")
                    if "annotate" in args:
                        state["triggered"] = True
                        return subprocess.CompletedProcess(args, 0, "", "")
                    if args[:4] == ["-n", "sdk-ns", "get", "pods"]:
                        if not state["triggered"]:
                            state["pre_polls"] += 1
                            if state["pre_polls"] == 1:
                                return subprocess.CompletedProcess(args, 0, json.dumps({"items": [_pod_json("p-a", "u-a", d1)]}), "")
                            return subprocess.CompletedProcess(args, 0, json.dumps({"items": [_pod_json(b_name, b_uid, "")]}), "")
                        return subprocess.CompletedProcess(args, 0, json.dumps({"items": [_pod_json("p-c", c_uid, c_img, node="n2")]}), "")
                    if args[:4] == ["-n", "sdk-ns", "get", "pod"]:
                        target = args[4]
                        state["get_pods"].append(target)
                        if target == b_name:
                            return subprocess.CompletedProcess(args, 0, json.dumps(_pod_json(b_name, b_retry_uid, b_retry_img)), "")
                        return subprocess.CompletedProcess(args, 0, json.dumps(_pod_json("p-c", c_poll_uid, c_img, phase="Succeeded", node="n2")), "")
                    if args[:4] == ["-n", "sdk-ns", "get", "hibernaut"]:
                        return subprocess.CompletedProcess(args, 0, json.dumps({"status": {"phase": "Resumed", "coldRestartCount": 0}}), "")
                    if args[:3] == ["-n", "sdk-ns", "logs"]:
                        if args[3] == "p-c":
                            return subprocess.CompletedProcess(args, 0, "POST_OK\n", "")
                        if state["pre_polls"] == 1:
                            return subprocess.CompletedProcess(args, 0, "loading\n", "")
                        return subprocess.CompletedProcess(args, 0, "PRE_OK\nREADY_FOR_CAPTURE\n", "")
                    return subprocess.CompletedProcess(args, 0, "", "")

                with mock.patch.object(kc, "run", side_effect=_fake), mock.patch.object(scg.time, "sleep"):
                    res = scg._run_single_case(kc, cfg, "grpc", "abcd1234", "n1")  # pylint: disable=protected-access
                return res, state["get_pods"]

            # Pod A valid -> Pod B READY_FOR_CAPTURE missing digest -> Pod C valid: must NOT inherit A's digest.
            res_miss, gets_miss = _run_abc(b_retry_img="")
            self.assertEqual(res_miss["pre_image_id"], "")
            self.assertIn("p-b", gets_miss)
            rep_miss = scg.build_report("ctx", "sdk-ns", ["grpc"], [res_miss], dry_run=False, run_id="r1")
            self.assertEqual(rep_miss["overall_status"], "FAIL")
            self.assertIn("image_digest_errors", rep_miss)

            # Pod A valid -> Pod B READY_FOR_CAPTURE resolves different digest d2 -> Pod C valid d1.
            res_diff, gets_diff = _run_abc(b_retry_img=d2)
            self.assertTrue(res_diff["passed"], res_diff)
            self.assertEqual(res_diff["pre_image_id"], d2)
            self.assertEqual(res_diff["post_image_id"], d1)
            self.assertTrue(res_diff["image_id_mismatch"])
            self.assertIn("p-b", gets_diff)
            rep_diff = scg.build_report("ctx", "sdk-ns", ["grpc"], [res_diff], dry_run=False, run_id="r1")
            self.assertIn("pre_vs_post", {d["scope"] for d in rep_diff["image_digest_diffs"]})

            # Pod B replaced before confirmation (different UID) and same-name empty UID fail closed with empty digest.
            res_swap, _ = _run_abc(b_retry_img=d2, b_retry_uid="u-b-replaced")
            self.assertFalse(res_swap["passed"])
            self.assertEqual(res_swap["pre_image_id"], "")
            res_empty, gets_empty = _run_abc(b_name="p-a", b_uid="", b_retry_img=d2)
            self.assertFalse(res_empty["passed"])
            self.assertEqual(res_empty["pre_image_id"], "")
            self.assertNotIn("p-a", gets_empty)

            # Same-name UID replacement, nodeName drift, or unverifiable GET during logs fails closed.
            def _run_log_race(mode: str):
                unbound = mode in ("pre_unbound_same_node", "pre_unbound_cross_node")
                state = {
                    "triggered": False,
                    "cordoned": False,
                    "cordoned_nodes": [],
                    "uncordoned_nodes": [],
                    "pre_uid": "u-a",
                    "pre_img": "" if unbound else d1,
                    "pre_phase": "Pending" if unbound else "Running",
                    "pre_node": "" if unbound else "n1",
                    "post_uid": "u-c",
                    "post_img": d1,
                    "post_node": "n1" if mode == "pre_unbound_same_node" else "n2",
                    "pre_get_fault": "",
                    "post_get_fault": "",
                }
                resolved: dict[str, str] = {}

                def _fake_race(args, stdin_text=None, check=True, timeout=None):
                    if args[:2] == ["create", "-f"]:
                        return subprocess.CompletedProcess(args, 0, json.dumps({"metadata": {"uid": "u-job-1"}}), "")
                    if args[:1] == ["cordon"]:
                        state["cordoned"] = True
                        state["cordoned_nodes"].append(args[1])
                        return subprocess.CompletedProcess(args, 0, "", "")
                    if args[:1] == ["uncordon"]:
                        state["uncordoned_nodes"].append(args[1])
                        return subprocess.CompletedProcess(args, 0, "", "")
                    if "annotate" in args:
                        state["triggered"] = True
                        return subprocess.CompletedProcess(args, 0, "", "")
                    if args[:4] == ["-n", "sdk-ns", "get", "pods"]:
                        if not state["triggered"]:
                            return subprocess.CompletedProcess(
                                args, 0, json.dumps({"items": [_pod_json(
                                    "p-pre", state["pre_uid"], state["pre_img"],
                                    phase=state["pre_phase"], node=state["pre_node"],
                                )]}), ""
                            )
                        return subprocess.CompletedProcess(
                            args, 0, json.dumps({"items": [_pod_json(
                                "p-post", state["post_uid"], state["post_img"], node=state["post_node"],
                            )]}), ""
                        )
                    if args[:4] == ["-n", "sdk-ns", "get", "pod"]:
                        if args[4] == "p-pre":
                            fault = state["pre_get_fault"]
                            if fault == "not_found":
                                return subprocess.CompletedProcess(args, 1, "", 'Error from server (NotFound): pods "p-pre" not found')
                            if fault == "oserror":
                                raise OSError(errno.EAGAIN, "resource temporarily unavailable")
                            if fault == "bad_meta":
                                return subprocess.CompletedProcess(args, 0, json.dumps({"metadata": "bad", "spec": {"nodeName": "n1"}}), "")
                            if fault == "bad_spec":
                                return subprocess.CompletedProcess(args, 0, json.dumps({"metadata": {"name": "p-pre", "uid": "u-a"}, "spec": "bad"}), "")
                            if fault == "unexpected":
                                raise RuntimeError("unexpected kubectl wrapper failure")
                            return subprocess.CompletedProcess(
                                args, 0, json.dumps(_pod_json(
                                    "p-pre", state["pre_uid"], state["pre_img"],
                                    phase=state["pre_phase"], node=state["pre_node"],
                                )), ""
                            )
                        fault = state["post_get_fault"]
                        if fault == "timeout":
                            raise subprocess.TimeoutExpired(cmd=args, timeout=60)
                        if fault == "oserror":
                            raise OSError(errno.EAGAIN, "resource temporarily unavailable")
                        if fault == "bad_meta":
                            return subprocess.CompletedProcess(args, 0, json.dumps({"metadata": "bad", "spec": {"nodeName": "n2"}}), "")
                        if fault == "unexpected":
                            raise RuntimeError("unexpected kubectl wrapper failure")
                        return subprocess.CompletedProcess(
                            args, 0, json.dumps(_pod_json(
                                "p-post", state["post_uid"], state["post_img"],
                                phase="Succeeded", node=state["post_node"],
                            )), ""
                        )
                    if args[:4] == ["-n", "sdk-ns", "get", "hibernaut"]:
                        return subprocess.CompletedProcess(args, 0, json.dumps({"status": {"phase": "Resumed", "coldRestartCount": 0}}), "")
                    if args[:4] == ["-n", "sdk-ns", "logs", "p-pre"]:
                        if mode == "pre_swap":
                            state["pre_uid"] = "u-b"
                            state["pre_img"] = ""
                        elif mode == "pre_get_err":
                            state["pre_get_fault"] = "not_found"
                        elif mode == "pre_oserror":
                            state["pre_get_fault"] = "oserror"
                        elif mode == "pre_bad_meta":
                            state["pre_get_fault"] = "bad_meta"
                        elif mode == "pre_bad_spec":
                            state["pre_get_fault"] = "bad_spec"
                        elif mode == "pre_unexpected":
                            state["pre_get_fault"] = "unexpected"
                        elif mode == "pre_missing_node":
                            state["pre_node"] = ""
                        elif mode == "pre_node_conflict":
                            state["pre_node"] = "n2"
                        elif unbound:
                            state["pre_phase"] = "Running"
                            state["pre_node"] = "n1"
                            state["pre_img"] = d1
                        return subprocess.CompletedProcess(args, 0, "PRE_OK\nREADY_FOR_CAPTURE\n", "")
                    if args[:4] == ["-n", "sdk-ns", "logs", "p-post"]:
                        if mode == "post_swap":
                            state["post_uid"] = "u-d"
                            state["post_img"] = ""
                        elif mode == "post_get_timeout":
                            state["post_get_fault"] = "timeout"
                        elif mode == "post_oserror":
                            state["post_get_fault"] = "oserror"
                        elif mode == "post_bad_meta":
                            state["post_get_fault"] = "bad_meta"
                        elif mode == "post_unexpected":
                            state["post_get_fault"] = "unexpected"
                        elif mode == "post_missing_node":
                            state["post_node"] = ""
                        elif mode == "post_node_conflict":
                            state["post_node"] = "n3"
                        return subprocess.CompletedProcess(args, 0, "POST_OK\n", "")
                    return subprocess.CompletedProcess(args, 0, "", "")

                with mock.patch.object(kc, "run", side_effect=_fake_race), mock.patch.object(scg.time, "sleep"):
                    res = scg._run_single_case(  # pylint: disable=protected-access
                        kc, cfg, "grpc", "abcd1234", "n1", resolved_image_ids=resolved
                    )
                return res, state, resolved

            for mode in (
                "pre_swap", "pre_get_err", "pre_oserror", "pre_bad_meta",
                "pre_bad_spec", "pre_unexpected", "pre_missing_node", "pre_node_conflict",
            ):
                res_pre, st_pre, resolved_pre = _run_log_race(mode)
                self.assertFalse(res_pre["passed"], (mode, res_pre))
                self.assertFalse(res_pre["cross_node"], mode)
                self.assertEqual(res_pre["pre_image_id"], "", mode)
                self.assertNotIn("image", resolved_pre, mode)
                self.assertFalse(st_pre["cordoned"], mode)
                self.assertFalse(st_pre["triggered"], mode)
                if mode != "pre_unexpected":
                    self.assertIn("READY_FOR_CAPTURE", res_pre["error"], mode)
                if mode in ("pre_missing_node", "pre_bad_spec", "pre_node_conflict"):
                    self.assertIn("spec.nodeName", res_pre["error"], mode)
                rep_pre = scg.build_report("ctx", "sdk-ns", ["grpc"], [res_pre], dry_run=False, run_id="r-pre")
                self.assertEqual(rep_pre["overall_status"], "FAIL", mode)

            for mode in (
                "post_swap", "post_get_timeout", "post_oserror", "post_bad_meta",
                "post_unexpected", "post_missing_node", "post_node_conflict",
            ):
                res_post, st_post, _ = _run_log_race(mode)
                self.assertFalse(res_post["passed"], (mode, res_post))
                self.assertFalse(res_post["cross_node"], mode)
                self.assertTrue(st_post["triggered"], mode)
                self.assertEqual(res_post["pre_image_id"], d1, mode)
                self.assertEqual(res_post["post_image_id"], "", mode)
                if mode != "post_unexpected":
                    self.assertIn("POST_OK", res_post["error"], mode)
                if mode in ("post_missing_node", "post_node_conflict"):
                    self.assertIn("spec.nodeName", res_post["error"], mode)
                rep_post = scg.build_report("ctx", "sdk-ns", ["grpc"], [res_post], dry_run=False, run_id="r-post")
                self.assertEqual(rep_post["overall_status"], "FAIL", mode)

            # Unbound Pending LIST -> READY_FOR_CAPTURE -> bound GET (n1): must cordon n1 and reject same-node restore.
            res_same, st_same, _ = _run_log_race("pre_unbound_same_node")
            self.assertFalse(res_same["passed"], res_same)
            self.assertFalse(res_same["cross_node"], res_same)
            self.assertEqual(st_same["cordoned_nodes"], ["n1"])
            self.assertEqual(st_same["uncordoned_nodes"], ["n1"])
            self.assertTrue(st_same["triggered"])
            self.assertIn("cross-node", res_same["error"])
            rep_same = scg.build_report("ctx", "sdk-ns", ["grpc"], [res_same], dry_run=False, run_id="r-same")
            self.assertEqual(rep_same["overall_status"], "FAIL")

            res_xnode, st_xnode, resolved_xnode = _run_log_race("pre_unbound_cross_node")
            self.assertTrue(res_xnode["passed"], res_xnode)
            self.assertTrue(res_xnode["cross_node"])
            self.assertEqual(st_xnode["cordoned_nodes"], ["n1"])
            self.assertEqual(st_xnode["uncordoned_nodes"], ["n1"])
            self.assertEqual(res_xnode["pre_image_id"], d1)
            self.assertEqual(res_xnode["post_image_id"], d1)
            self.assertEqual(resolved_xnode.get("image"), d1)

            for bad_pod in (None, [], "bad", {}, {"metadata": "bad"}, {"metadata": []}):
                self.assertEqual(scg._pod_uid(bad_pod), "")  # pylint: disable=protected-access

            # Post-pod rejects empty UID, unchanged UID, and UID change during completion polling (clearing digest).
            for bad_c_uid in ("", "u-b"):
                res_bad_c, _ = _run_abc(b_retry_img=d1, c_uid=bad_c_uid)
                self.assertFalse(res_bad_c["passed"])
                self.assertEqual(res_bad_c["post_image_id"], "")
                self.assertIn("metadata.uid", res_bad_c["error"])
            res_poll_swap, _ = _run_abc(b_retry_img=d1, c_uid="u-c", c_poll_uid="u-c-2")
            self.assertFalse(res_poll_swap["passed"])
            self.assertEqual(res_poll_swap["post_image_id"], "")
            self.assertIn("metadata.uid changed", res_poll_swap["error"])

            # Postgres mock pins _OwnedResource.uid and ignores a replacement Pod's digest.
            cl_pg = _FakeK8sCluster()
            cl_pg.put("Namespace", "", "shared-ns", "u-shared")

            def _swap_pg(_kc, ns, pod_name, _marker):
                cl_pg.put(
                    "Pod", ns, pod_name, "u-pg-foreign",
                    status={"containerStatuses": [{"name": "server", "imageID": pg_foreign}]},
                )

            def _pass_pg(_kc, _rcfg, case, _rid, _src, **_kw):
                return {
                    "case": case, "executed": True, "passed": True, "status": "PASS",
                    "pre_image_id": d1, "post_image_id": d1, "image_id_mismatch": False,
                }

            with contextlib.redirect_stderr(io.StringIO()), \
                 mock.patch.object(scg.Kubectl, "run", cl_pg.run), \
                 mock.patch.object(scg, "_wait_mock_ready", _swap_pg), \
                 mock.patch.object(scg, "_run_single_case", _pass_pg), \
                 mock.patch.object(scg.time, "sleep"):
                rc_pg, rep_pg = scg.run_gate(
                    scg.parse_args(["--namespace", "shared-ns", "--cases", "postgres", "--output", f"{tmp}/pg.json"]),
                    reconcile_delay_s=0.0,
                )
            self.assertEqual(rc_pg, 1)
            self.assertNotIn("postgres_image", rep_pg["images"].get("resolved_image_ids", {}))
            self.assertIn("image_digest_errors", rep_pg)

    def test_cleanup_owned_job_single_reconciliation_and_delay_threading(self) -> None:
        kc = scg.Kubectl("ctx")

        # 1. Late-visible Job + owned Hibernaut CR: both 2x NotFound (default 3 attempts)
        #    and 3x NotFound (reconcile_attempts=4) persist entry.uid and clean both with matching UID.
        for nf_count, attempts in ((2, 3), (3, 4)):
            cl = _FakeK8sCluster()
            cl.put("Job", "ns", "j-late", "job-A", annotations={scg.OWNER_TOKEN_ANNOTATION: "tok-1"})
            cl.put("Hibernaut", "ns", "j-late", "hb-1", owner_refs=[{"kind": "Job", "uid": "job-A"}])
            orig = cl.run
            job_gets = {"n": 0}

            def _late_run(args, stdin_text=None, check=True, timeout=None, _nf=nf_count, _jg=job_gets, _orig=orig):
                if args[:5] == ["-n", "ns", "get", "job", "j-late"]:
                    _jg["n"] += 1
                    if _jg["n"] <= _nf:
                        return subprocess.CompletedProcess(args, 1, "", 'Error from server (NotFound): jobs.batch "j-late" not found')
                return _orig(args, stdin_text=stdin_text, check=check, timeout=timeout)

            entry = scg._OwnedResource(kind="job", name="j-late", uid="", owner_token="tok-1")  # pylint: disable=protected-access
            errs: list[str] = []
            with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", side_effect=_late_run):
                scg._cleanup_owned_job(  # pylint: disable=protected-access
                    kc, "ns", entry, errs, reconcile_attempts=attempts, reconcile_delay_s=0.0
                )
            self.assertEqual(errs, [], (nf_count, attempts))
            self.assertEqual(entry.uid, "job-A")
            self.assertNotIn(("job", "ns", "j-late"), cl.objects)
            self.assertNotIn(("hibernaut", "ns", "j-late"), cl.objects)
            del_uids = [
                json.loads(body or "{}")["preconditions"]["uid"]
                for a, body in cl.calls
                if a[:2] == ["delete", "--raw"]
            ]
            self.assertEqual(del_uids, ["job-A", "hb-1"])

        # 2. Under default 3 attempts, 3x NotFound returns cleanly without a second reconciliation
        #    (even if job-A would appear on a 4th GET, never deleting it while leaving hb-1 behind).
        cl_nf = _FakeK8sCluster()
        cl_nf.put("Job", "ns", "j-nf", "job-A", annotations={scg.OWNER_TOKEN_ANNOTATION: "tok-1"})
        cl_nf.put("Hibernaut", "ns", "j-nf", "hb-1", owner_refs=[{"kind": "Job", "uid": "job-A"}])
        orig_nf = cl_nf.run
        nf_gets = {"n": 0}

        def _three_nf_run(args, stdin_text=None, check=True, timeout=None):
            if args[:5] == ["-n", "ns", "get", "job", "j-nf"]:
                nf_gets["n"] += 1
                if nf_gets["n"] <= 3:
                    return subprocess.CompletedProcess(args, 1, "", 'Error from server (NotFound): jobs.batch "j-nf" not found')
            return orig_nf(args, stdin_text=stdin_text, check=check, timeout=timeout)

        entry_nf = scg._OwnedResource(kind="job", name="j-nf", uid="", owner_token="tok-1")  # pylint: disable=protected-access
        errs_nf: list[str] = []
        with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", side_effect=_three_nf_run):
            scg._cleanup_owned_job(kc, "ns", entry_nf, errs_nf, reconcile_delay_s=0.0)  # pylint: disable=protected-access
        self.assertEqual(nf_gets["n"], 3)
        self.assertEqual(errs_nf, [])
        self.assertEqual(entry_nf.uid, "")
        self.assertEqual(cl_nf.calls, [])
        self.assertIn(("job", "ns", "j-nf"), cl_nf.objects)
        self.assertIn(("hibernaut", "ns", "j-nf"), cl_nf.objects)

        # 3. Same-name Job recreation preserving owner token: never substitutes or deletes job-B;
        #    checks Hibernaut strictly against the reconciled job-A UID.
        for hb_owner, want_hb_deleted in (("job-B", False), ("job-A", True)):
            cl_rec = _FakeK8sCluster()
            cl_rec.put("Job", "ns", "j-rec", "job-A", annotations={scg.OWNER_TOKEN_ANNOTATION: "tok-1"})
            cl_rec.put("Hibernaut", "ns", "j-rec", "hb-rec", owner_refs=[{"kind": "Job", "uid": hb_owner}])
            orig_rec = cl_rec.run
            rec_gets = {"n": 0}

            def _recreate_run(args, stdin_text=None, check=True, timeout=None, _cl=cl_rec, _rg=rec_gets, _orig=orig_rec):
                if args[:5] == ["-n", "ns", "get", "job", "j-rec"]:
                    _rg["n"] += 1
                    if _rg["n"] == 2:
                        _cl.put("Job", "ns", "j-rec", "job-B", annotations={scg.OWNER_TOKEN_ANNOTATION: "tok-1"})
                return _orig(args, stdin_text=stdin_text, check=check, timeout=timeout)

            entry_rec = scg._OwnedResource(kind="job", name="j-rec", uid="", owner_token="tok-1")  # pylint: disable=protected-access
            errs_rec: list[str] = []
            with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", side_effect=_recreate_run):
                scg._cleanup_owned_job(kc, "ns", entry_rec, errs_rec, reconcile_delay_s=0.0)  # pylint: disable=protected-access
            self.assertEqual(entry_rec.uid, "job-A")
            self.assertEqual(cl_rec.objects[("job", "ns", "j-rec")]["metadata"]["uid"], "job-B")
            self.assertTrue(any("CLEANUP_SKIPPED_UID_MISMATCH job/j-rec owned=job-A current=job-B" in e for e in errs_rec))
            self.assertFalse(any(
                a[:2] == ["delete", "--raw"] and "/jobs/j-rec" in a[2]
                for a, _ in cl_rec.calls
            ))
            if want_hb_deleted:
                self.assertNotIn(("hibernaut", "ns", "j-rec"), cl_rec.objects)
                self.assertEqual(len(errs_rec), 1)
            else:
                self.assertIn(("hibernaut", "ns", "j-rec"), cl_rec.objects)
                self.assertTrue(any("CLEANUP_SKIPPED_UNVERIFIED_OWNER hibernaut/j-rec uid=hb-rec job_uid=job-A" in e for e in errs_rec))

        # 4. Owner mismatch and probe error record a single error and skip delete without re-probing.
        cl_mis = _FakeK8sCluster()
        cl_mis.put("Job", "ns", "j-mis", "job-X", annotations={scg.OWNER_TOKEN_ANNOTATION: "tok-other"})
        entry_mis = scg._OwnedResource(kind="job", name="j-mis", uid="", owner_token="tok-1")  # pylint: disable=protected-access
        errs_mis: list[str] = []
        with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", cl_mis.run):
            scg._cleanup_owned_job(kc, "ns", entry_mis, errs_mis, reconcile_delay_s=0.0)  # pylint: disable=protected-access
        self.assertEqual(len(cl_mis.calls), 1)
        self.assertEqual(len(errs_mis), 1)
        self.assertIn("CLEANUP_SKIPPED_UNVERIFIED_OWNER job/j-mis uid=job-X", errs_mis[0])
        self.assertEqual(entry_mis.uid, "")

        entry_err = scg._OwnedResource(kind="job", name="j-err", uid="", owner_token="tok-1")  # pylint: disable=protected-access
        errs_err: list[str] = []
        err_resp = subprocess.CompletedProcess([], 1, "", "Error from server (InternalError): boom")
        with contextlib.redirect_stderr(io.StringIO()), mock.patch.object(scg.Kubectl, "run", return_value=err_resp) as m_err:
            scg._cleanup_owned_job(kc, "ns", entry_err, errs_err, reconcile_delay_s=0.0)  # pylint: disable=protected-access
        self.assertEqual(m_err.call_count, 1)
        self.assertEqual(len(errs_err), 1)
        self.assertIn("CLEANUP_FAILED", errs_err[0])

        # 5. run_gate threads reconcile_delay_s into _run_single_case's per-case _cleanup_owned_job.
        with tempfile.TemporaryDirectory() as tmp:
            cl_gate = _FakeK8sCluster()
            cl_gate.put("Namespace", "", "shared-ns", "u-shared")
            cl_gate.timeout_create_kinds.add("job")
            orig_gate = cl_gate.run
            gate_job_gets = {"n": 0}

            def _gate_run(args, stdin_text=None, check=True, timeout=None):
                if args[:4] == ["-n", "shared-ns", "get", "job"]:
                    gate_job_gets["n"] += 1
                    if gate_job_gets["n"] == 1:
                        return subprocess.CompletedProcess(args, 1, "", 'Error from server (NotFound): jobs.batch "x" not found')
                return orig_gate(args, stdin_text=stdin_text, check=check, timeout=timeout)

            cfg_gate = scg.parse_args(["--namespace", "shared-ns", "--cases", "sqlite", "--output", f"{tmp}/gate.json"])
            with contextlib.redirect_stderr(io.StringIO()), \
                 mock.patch.object(scg.Kubectl, "run", side_effect=_gate_run), \
                 mock.patch.object(scg.time, "sleep") as m_sleep:
                rc_g, rep_g = scg.run_gate(cfg_gate, reconcile_delay_s=0.125)
            self.assertEqual(rc_g, 1)
            self.assertNotIn("cleanup_errors", rep_g)
            self.assertFalse(any(k[0] == "job" for k in cl_gate.objects))
            self.assertEqual(m_sleep.call_args_list, [mock.call(0.125)])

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
        for c in ("gcs", "hf_streaming", "otel", "bigquery", "postgres", "sqlite", "ipython_kernel"):
            self.assertIn("fresh_client", scg._workload_script(c), c)  # pylint: disable=protected-access
        bq = scg._workload_script("bigquery")  # pylint: disable=protected-access
        for tok in ("AnonymousCredentials", "row_ids=", "api_timeout=10", "retry=None", "job_retry=None", "finally:"):
            self.assertIn(tok, bq)
        pg = scg._workload_script("postgres")  # pylint: disable=protected-access
        for tok in ("ON CONFLICT (phase) DO NOTHING", "DROP TABLE IF EXISTS", "connect_timeout=10", "autocommit=True", 'sslmode="disable"', "tcp_user_timeout=10000", "POSTGRES_PASSWORD", "password=password", "finally:"):
            self.assertIn(tok, pg)
        sq = scg._workload_script("sqlite")  # pylint: disable=protected-access
        for tok in ("sqlite:////tmp/sdk-gate-sqlite/state.db", "PRAGMA journal_mode=WAL", "PRAGMA synchronous=FULL", "PRAGMA integrity_check", "cn.close()", "eng.dispose()", "engine.dispose()", "finally:"):
            self.assertIn(tok, sq)
        ipy = scg._workload_script("ipython_kernel")  # pylint: disable=protected-access
        for tok in ('KernelManager(kernel_name="python3", ip="127.0.0.1")', "kernel_pid", "cli.stop_channels()", "shutdown_kernel(now=True)", "finally:"):
            self.assertIn(tok, ipy)
        self.assertNotIn("restart_kernel", ipy)
        self.assertEqual(ipy.count("start_kernel("), 1)
        # M11: every script reads PROCEED_WAIT_SECONDS and exits non-zero when missing.
        for c in scg.ALL_CASES:
            s = scg._workload_script(c)  # pylint: disable=protected-access
            self.assertIn("PROCEED_WAIT_SECONDS", s, c)
            self.assertIn("timed out waiting", s, c)
        # M11: job manifest includes PROCEED_WAIT_SECONDS >= restore_timeout + 120.
        job = scg.build_case_job_manifest("grpc", "ns", "r1", "python:3.11-slim", {"k": "v"}, "n1", proceed_wait_seconds=600)
        envs = {e["name"]: e.get("value") for e in job["spec"]["template"]["spec"]["containers"][0]["env"]}
        self.assertEqual(envs["PROCEED_WAIT_SECONDS"], "600")
        self.assertEqual(envs["GRPC_TARGET"], "sdk-grpc-srv-r1.ns.svc.cluster.local:50051")
        self.assertEqual(envs["BIGQUERY_ENDPOINT"], "http://sdk-bigquery-mock-r1.ns.svc.cluster.local:8082")
        self.assertEqual(envs["BIGQUERY_STATUS_URL"], "http://sdk-bigquery-mock-r1.ns.svc.cluster.local:8082/status")
        self.assertEqual(envs["POSTGRES_HOST"], "sdk-postgres-srv-r1.ns.svc.cluster.local")
        self.assertEqual(envs["POSTGRES_PORT"], "5432")
        self.assertEqual(envs["POSTGRES_DB"], "sdkgate")
        self.assertEqual(envs["POSTGRES_USER"], "sdkgate")
        self.assertNotIn("POSTGRES_PASSWORD", envs)
        pg_job = scg.build_case_job_manifest("postgres", "ns", "r1", "python:3.11-slim", {"k": "v"}, "n1")
        pg_job_envs = {e["name"]: e for e in pg_job["spec"]["template"]["spec"]["containers"][0]["env"]}
        self.assertEqual(
            pg_job_envs["POSTGRES_PASSWORD"]["valueFrom"],
            {"secretKeyRef": {"name": "sdk-postgres-auth-r1", "key": "POSTGRES_PASSWORD"}},
        )
        # L1: mock pods tolerate Spot and prefer non-Spot nodes.
        mocks = scg.build_mock_service_manifests("ns", "python:3.11-slim")
        for case, objs in mocks.items():
            pod = next(o for o in objs if o["kind"] == "Pod")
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

                # 4. Malformed chunk sizes (negative and non-hex) and negative Content-Length return HTTP 400 + Connection: close.
                for bad_req in (
                    b"GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: -1\r\n\r\n",
                    b"PUT /uploads/bad-neg HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\n-5\r\nhello\r\n0\r\n\r\n",
                    b"POST /graphql HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n\r\n",
                    b"POST /graphql HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: -1\r\n\r\n",
                ):
                    status, bad_hdrs, _ = _send_raw(bad_req)
                    self.assertEqual(status, 400)
                    self.assertEqual(bad_hdrs.get("connection", "").lower(), "close")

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

    def test_embedded_mock_http_services_bigquery_insert_dedup_and_query(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            script_path = pathlib.Path(tmp) / "mock_http.py"
            script_path.write_text(scg._MOCK_HTTP_SERVICES_SCRIPT, encoding="utf-8")  # pylint: disable=protected-access
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
                probe.bind(("127.0.0.1", 0))
                port = probe.getsockname()[1]

            proc = subprocess.Popen(
                [sys.executable, "-u", str(script_path), "bigquery", str(port)],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )

            def _req(method: str, path: str, payload: bytes | None = None) -> tuple[int, dict]:
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                try:
                    headers = {"Content-Type": "application/json"} if payload is not None else {}
                    conn.request(method, path, body=payload, headers=headers)
                    resp = conn.getresponse()
                    raw = resp.read()
                    return resp.status, json.loads(raw.decode("utf-8"))
                finally:
                    conn.close()

            try:
                deadline = time.monotonic() + 5.0
                ready = False
                while time.monotonic() < deadline:
                    if proc.poll() is not None:
                        out = proc.stdout.read() if proc.stdout else ""
                        self.fail(f"bigquery mock exited early ({proc.returncode}): {out}")
                    try:
                        code, body = _req("GET", "/healthz")
                        if code == 200 and body.get("mode") == "bigquery":
                            ready = True
                            break
                    except OSError:
                        time.sleep(0.05)
                self.assertTrue(ready, "bigquery mock did not become ready on /healthz")

                ins_path = "/bigquery/v2/projects/sdk-gate-project/datasets/sdk_gate/tables/events/insertAll?prettyPrint=false"
                pre = json.dumps({
                    "rows": [{"insertId": "r-pre", "json": {"run_id": "r", "phase": "pre", "marker": "bq-pre-r", "sha256": "111"}}],
                }).encode("utf-8")
                post = json.dumps({
                    "rows": [{"insertId": "r-post", "json": {"run_id": "r", "phase": "post", "marker": "bq-post-r", "sha256": "222"}}],
                }).encode("utf-8")
                code, ins_resp = _req("POST", ins_path, pre)
                self.assertEqual(code, 200)
                self.assertEqual(ins_resp, {"kind": "bigquery#tableDataInsertAllResponse", "insertErrors": []})
                self.assertEqual(_req("POST", ins_path, pre)[0], 200)
                self.assertEqual(_req("POST", ins_path, post)[0], 200)

                # Insert into a distinct table (same insertId) to verify per-table scoping.
                other_ins = "/bigquery/v2/projects/sdk-gate-project/datasets/sdk_gate/tables/other/insertAll"
                self.assertEqual(_req("POST", other_ins, pre)[0], 200)

                # HTTP/1.1 requests (valid + rejected populated-other/comment/literal-FROM) reuse the same socket.
                q_path = "/bigquery/v2/projects/sdk-gate-project/queries?prettyPrint=false"
                q_body = b'{"query":"SELECT run_id, phase, marker, sha256 FROM `sdk-gate-project.sdk_gate.events`"}'
                ka = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                try:
                    ka.request("POST", q_path, body=q_body, headers={"Content-Type": "application/json"})
                    sock1 = ka.sock
                    self.assertIsNotNone(sock1)
                    resp1 = ka.getresponse()
                    q_resp = json.loads(resp1.read().decode("utf-8"))
                    conn_id_1 = resp1.getheader("X-Mock-Conn-Id")
                    self.assertTrue(conn_id_1)
                    self.assertEqual(resp1.version, 11)
                    self.assertFalse(resp1.will_close)
                    self.assertEqual(resp1.status, 200)
                    self.assertIs(ka.sock, sock1)

                    for bad_q in (
                        b"{}",
                        b'{"query":""}',
                        b'{"query":"SELECT * FROM events"}',
                        b'{"query":"SELECT * FROM `sdk-gate-project.sdk_gate.wrong`"}',
                        b'{"query":"SELECT * FROM `sdk-gate-project.sdk_gate.other`"}',
                        b'{"query":"SELECT * FROM `other-project.sdk_gate.events`"}',
                        b'{"query":"SELECT 1 -- FROM `sdk-gate-project.sdk_gate.events`"}',
                        b'{"query":"SELECT * /* c */ FROM `sdk-gate-project.sdk_gate.events`"}',
                        b'{"query":"SELECT * FROM `sdk-gate-project.sdk_gate.events` # c"}',
                        b'{"query":"SELECT \'FROM `sdk-gate-project.sdk_gate.events`\'"}',
                    ):
                        ka.request("POST", q_path, body=bad_q, headers={"Content-Type": "application/json"})
                        bad_resp = ka.getresponse()
                        bad_resp.read()
                        self.assertEqual(bad_resp.status, 400, bad_q)
                        self.assertEqual(bad_resp.getheader("X-Mock-Conn-Id"), conn_id_1)
                        self.assertFalse(bad_resp.will_close)
                        self.assertIs(ka.sock, sock1)

                    ka.request("GET", "/healthz")
                    resp2 = ka.getresponse()
                    self.assertEqual(json.loads(resp2.read().decode("utf-8"))["mode"], "bigquery")
                    self.assertEqual(resp2.getheader("X-Mock-Conn-Id"), conn_id_1)
                    self.assertEqual(resp2.version, 11)
                    self.assertFalse(resp2.will_close)
                    self.assertIs(ka.sock, sock1)
                finally:
                    ka.close()

                # A separate TCP connection gets a distinct X-Mock-Conn-Id.
                ka2 = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                try:
                    ka2.request("GET", "/healthz")
                    r_new = ka2.getresponse()
                    r_new.read()
                    self.assertNotEqual(r_new.getheader("X-Mock-Conn-Id"), conn_id_1)
                finally:
                    ka2.close()

                # Malformed HTTP/1.1 requests in bigquery keep-alive mode send explicit Connection: close.
                for raw_bad in (
                    b"GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: -1\r\n\r\n",
                    b"POST /bigquery/v2/projects/sdk-gate-project/queries HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: bad\r\n\r\n",
                    b"PUT /bad HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n\r\n",
                ):
                    with socket.create_connection(("127.0.0.1", port), timeout=5) as s:
                        s.sendall(raw_bad)
                        chunks = []
                        while True:
                            data = s.recv(4096)
                            if not data:
                                break
                            chunks.append(data)
                    head = b"".join(chunks).partition(b"\r\n\r\n")[0].decode("iso-8859-1").lower()
                    self.assertIn("http/1.1 400", head)
                    self.assertIn("connection: close", head)

                self.assertEqual(q_resp["kind"], "bigquery#queryResponse")
                self.assertTrue(q_resp["jobComplete"])
                self.assertNotIn("pageToken", q_resp)
                self.assertEqual(q_resp["totalRows"], "2")
                self.assertEqual(len(q_resp["rows"]), 2)
                self.assertEqual(q_resp["rows"][1]["f"][1]["v"], "post")

                self.assertEqual(_req("POST", "/bigquery/v2/projects/sdk-gate-project/unknown", b"{}")[0], 404)
                self.assertEqual(_req("POST", ins_path, b"not-json")[0], 400)

                st_code, st = _req("GET", "/status?markers=bq-pre-r,bq-post-r")
                self.assertEqual(st_code, 200)
                self.assertEqual(st["bq_inserts"], 4)
                self.assertEqual(st["bq_queries"], 1)
                self.assertEqual(st["bq_row_count"], 3)
                self.assertEqual(st["bq_idle_timeout_seconds"], 660)
                self.assertTrue(st["all_markers_found"])
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
                if proc.stdout is not None:
                    proc.stdout.close()

            # Verify BQ_IDLE_TIMEOUT_SECONDS env override is picked up by the embedded mock.
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe2:
                probe2.bind(("127.0.0.1", 0))
                port2 = probe2.getsockname()[1]
            env2 = dict(os.environ, BQ_IDLE_TIMEOUT_SECONDS="840")
            proc2 = subprocess.Popen(
                [sys.executable, "-u", str(script_path), "bigquery", str(port2)],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                env=env2,
            )
            try:
                deadline2 = time.monotonic() + 5.0
                got_timeout = None
                while time.monotonic() < deadline2:
                    try:
                        c2 = http.client.HTTPConnection("127.0.0.1", port2, timeout=1)
                        c2.request("GET", "/status")
                        r2 = c2.getresponse()
                        got_timeout = json.loads(r2.read().decode("utf-8")).get("bq_idle_timeout_seconds")
                        c2.close()
                        break
                    except OSError:
                        time.sleep(0.05)
                self.assertEqual(got_timeout, 840)
            finally:
                proc2.terminate()
                try:
                    proc2.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc2.kill()
                    proc2.wait(timeout=5)
                if proc2.stdout is not None:
                    proc2.stdout.close()


if __name__ == "__main__":
    unittest.main()
