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
"""Real-SDK cross-node checkpoint/restore compatibility live gate for Hibernaut.

Runs up to 6 deterministic workloads (pre-restore op -> cross-node restore ->
post-restore op) against a 2-node Kubernetes pool running Hibernaut:
  1. gcs: google-cloud-storage PUT/GET + SHA-256 verification before and after restore.
  2. hf_streaming: Hugging Face datasets load_dataset(..., streaming=True) before
     and after restore, reconnecting cleanly if the prior TCP stream was reset.
  3. grpc: grpcio unary + server-streaming RPC against an in-cluster mock server.
  4. otel: OpenTelemetry OTLP/HTTP span export to an in-cluster mock collector,
     asserting distinct pre-restore and post-restore spans are received.
  5. wandb: wandb offline logging surviving cross-node restore, followed by
     sync/upload verification against an in-cluster mock WANDB_BASE_URL server.
  6. token_refresh: in-cluster mock OAuth2/STS endpoint issuing short-lived
     tokens (default expires_in=60s); verifies T1 expires during/across restore
     (>= 65s wait) and the client refreshes to a distinct T2 post-restore.

Reuses sanitization helpers from test/live/single_digest_gates.py so exported
JSON reports never retain private IPs, project IDs, cluster prefixes, or dashes.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
import pathlib
import re
import secrets
import shlex
import subprocess
import sys
import textwrap
import time
from typing import Any
from urllib.parse import quote as url_quote

_THIS_DIR = pathlib.Path(__file__).resolve().parent
if str(_THIS_DIR) not in sys.path:
    sys.path.insert(0, str(_THIS_DIR))

from single_digest_gates import (  # pylint: disable=wrong-import-position
    DEFAULT_SANITIZE_PROFILE,
    SanitizeProfile,
    VERSION_STR,
    now_iso,
    sanitize_and_truncate_line,
    sanitize_obj,
    validate_sanitized_json_text,
)

ALL_CASES: tuple[str, ...] = (
    "gcs",
    "hf_streaming",
    "grpc",
    "otel",
    "wandb",
    "token_refresh",
)

DEFAULT_IMAGE = "python:3.11-slim"
DEFAULT_MEMORY_LIMIT = "2Gi"
DEFAULT_MEMORY_REQUEST = "512Mi"
DEFAULT_CPU_REQUEST = "500m"
DEFAULT_CPU_LIMIT = "2"
DEFAULT_HF_DATASET = "stanfordnlp/sst2"
DEFAULT_HF_SPLIT = "validation"
DEFAULT_NAMESPACE = "hibernaut-sdk-compat"
PROTECTED_NAMESPACES: frozenset[str] = frozenset(
    {"default", "kube-system", "kube-public", "kube-node-lease", "hibernaut-system"}
)
DEFAULT_TOKEN_TTL_SECONDS = 60
DEFAULT_TOKEN_WAIT_SECONDS = 65
DEFAULT_PROCEED_WAIT_SECONDS = 540

CASE_DESCRIPTIONS: dict[str, str] = {
    "gcs": "google-cloud-storage PUT/GET + SHA-256 verification before and after cross-node restore",
    "hf_streaming": "Hugging Face datasets streaming=True deterministic rows before and after cross-node restore",
    "grpc": "grpcio unary and server-streaming RPC against an in-cluster mock gRPC server",
    "otel": "OpenTelemetry OTLP/HTTP pre-restore and post-restore span export to an in-cluster mock collector",
    "wandb": "wandb offline logging across cross-node restore with sync to an in-cluster mock WANDB_BASE_URL",
    "token_refresh": "Short-lived OAuth2/STS token (expires_in=60s) refresh to distinct token T2 past expiry",
}

CASE_PIP_PACKAGES: dict[str, tuple[str, ...]] = {
    "gcs": ("google-cloud-storage>=2.18.0,<4",),
    "hf_streaming": ("datasets>=3.0.0,<5",),
    "grpc": ("grpcio>=1.68.0,<2",),
    "otel": (
        "opentelemetry-api>=1.29.0,<2",
        "opentelemetry-sdk>=1.29.0,<2",
        "opentelemetry-exporter-otlp-proto-http>=1.29.0,<2",
        "requests>=2.32.0,<3",
    ),
    "wandb": ("wandb>=0.19.0,<1", "requests>=2.32.0,<3"),
    "token_refresh": ("google-auth>=2.36.0,<3", "requests>=2.32.0,<3"),
}

# ---------------------------------------------------------------------------
# Reusable in-process mock helpers (also exercised by unit tests)
# ---------------------------------------------------------------------------


class MockOtlpCollectorState:
    """Tracks raw OTLP/HTTP trace payloads and expected span markers."""

    def __init__(self) -> None:
        self.request_count = 0
        self.payload_bytes = 0
        self.markers_seen: set[str] = set()
        self.raw_bodies: list[bytes] = []

    def record(self, body: bytes, known_markers: tuple[str, ...] = ()) -> None:
        self.request_count += 1
        self.payload_bytes += len(body)
        self.raw_bodies.append(body)
        for marker in known_markers:
            if marker.encode("utf-8") in body:
                self.markers_seen.add(marker)

    def has_markers(self, markers: tuple[str, ...]) -> bool:
        return all(any(m.encode("utf-8") in b for b in self.raw_bodies) for m in markers)

    def status(self, markers: tuple[str, ...] = ()) -> dict[str, Any]:
        found = sorted(m for m in markers if any(m.encode("utf-8") in b for b in self.raw_bodies))
        return {
            "request_count": self.request_count,
            "payload_bytes": self.payload_bytes,
            "markers_found": found,
            "all_markers_found": len(found) == len(markers) and len(markers) > 0,
        }


class MockTokenIssuerState:
    """Issues monotonically numbered short-lived bearer tokens and validates expiry."""

    def __init__(self, ttl_seconds: int = DEFAULT_TOKEN_TTL_SECONDS) -> None:
        if ttl_seconds < 1:
            raise ValueError("ttl_seconds must be >= 1")
        self.ttl_seconds = ttl_seconds
        self.seq = 0
        self.tokens: dict[str, dict[str, Any]] = {}

    def issue(self, now: float | None = None) -> dict[str, Any]:
        ts = time.time() if now is None else float(now)
        self.seq += 1
        token = f"tok-{self.seq}-{secrets.token_hex(8)}"
        self.tokens[token] = {"seq": self.seq, "issued_at": ts, "expires_at": ts + self.ttl_seconds}
        return {
            "access_token": token,
            "token_type": "Bearer",
            "expires_in": self.ttl_seconds,
            "token_seq": self.seq,
        }

    def validate(self, auth_header: str, now: float | None = None) -> tuple[int, dict[str, Any]]:
        ts = time.time() if now is None else float(now)
        if not auth_header.startswith("Bearer "):
            return 401, {"error": "missing_bearer"}
        token = auth_header[len("Bearer ") :].strip()
        meta = self.tokens.get(token)
        if meta is None:
            return 401, {"error": "unknown_token"}
        if ts >= meta["expires_at"]:
            return 401, {"error": "token_expired", "token_seq": meta["seq"]}
        return 200, {"ok": True, "token_seq": meta["seq"], "remaining_s": round(meta["expires_at"] - ts, 2)}


_READY_FOR_CAPTURE_RE = re.compile(r"^READY_FOR_CAPTURE(?:\s|$)", re.MULTILINE)
_COLD_START_MARKER_RE = re.compile(r"^(?:READY_FOR_CAPTURE|PRE_OK)(?:\s|$)", re.MULTILINE)
_POST_OK_MARKER_RE = re.compile(r"^POST_OK(?:\s|$)", re.MULTILINE)


def _build_wandb_graphql_response(body: bytes, host: str) -> dict[str, Any]:
    """Builds a minimal wandb-core GraphQL response covering run setup and file upload URLs."""
    req: dict[str, Any] = {}
    if body:
        try:
            parsed = json.loads(body.decode("utf-8", errors="replace"))
            if isinstance(parsed, dict):
                req = parsed
        except ValueError:
            req = {}
    variables = req.get("variables")
    if not isinstance(variables, dict):
        variables = {}
    inp = variables.get("input") if isinstance(variables.get("input"), dict) else {}
    raw_files: list[Any] = []
    for src in (variables, inp):
        for key in ("files", "fileNames", "filenames", "names"):
            val = src.get(key)
            if isinstance(val, list) and val:
                raw_files = val
                break
        if raw_files:
            break
    file_names = [str(f) for f in raw_files if isinstance(f, str) and f]
    entity = str(inp.get("entityName") or variables.get("entity") or variables.get("entityName") or "sdk-gate")
    project = str(
        inp.get("projectName")
        or variables.get("project")
        or variables.get("projectName")
        or variables.get("modelName")
        or "sdk-gate"
    )
    run_name = str(
        inp.get("runName")
        or variables.get("run")
        or variables.get("runName")
        or variables.get("name")
        or variables.get("id")
        or "sdk-gate-run"
    )
    upload_host = (host or "").strip() or "127.0.0.1:8080"
    file_entries = [
        {
            "id": f"file-{idx}",
            "name": name,
            "uploadUrl": f"http://{upload_host}/uploads/{url_quote(name, safe='')}",
            "url": f"http://{upload_host}/uploads/{url_quote(name, safe='')}",
            "directUrl": f"http://{upload_host}/uploads/{url_quote(name, safe='')}",
            "uploadHeaders": [],
            "sizeBytes": 0,
            "md5": "",
            "mimetype": "application/octet-stream",
            "updatedAt": "2026-01-01T00:00:00Z",
        }
        for idx, name in enumerate(file_names, start=1)
    ]
    file_connection = {
        "uploadHeaders": [],
        "edges": [{"node": entry, "cursor": str(idx)} for idx, entry in enumerate(file_entries, start=1)],
        "pageInfo": {"endCursor": None, "hasNextPage": False},
    }
    entity_obj = {"id": "ent-1", "name": entity}
    return {
        "data": {
            "viewer": {
                "id": "viewer-1",
                "entity": entity,
                "username": entity,
                "email": "sdk-gate@example.invalid",
                "admin": False,
                "flags": "{}",
                "teams": {"edges": []},
            },
            "upsertBucket": {
                "bucket": {
                    "id": "bucket-1",
                    "name": run_name,
                    "displayName": run_name,
                    "description": "",
                    "notes": "",
                    "config": "{}",
                    "summaryMetrics": "{}",
                    "sweepName": None,
                    "logLineCount": 0,
                    "historyLineCount": 0,
                    "eventsLineCount": 0,
                    "project": {"id": "proj-1", "name": project, "entity": entity_obj},
                },
                "inserted": True,
            },
            "createProject": {"project": {"id": "proj-1", "name": project, "entity": entity_obj}},
            "createRunFiles": {
                "runID": "bucket-1",
                "uploadHeaders": [],
                "files": [
                    {
                        "id": entry["id"],
                        "name": entry["name"],
                        "uploadUrl": entry["uploadUrl"],
                        "uploadHeaders": [],
                    }
                    for entry in file_entries
                ],
            },
            "markRunFilesUploaded": {"ok": True},
            "project": {
                "id": "proj-1",
                "name": project,
                "entity": entity_obj,
                "run": {"id": "bucket-1", "name": run_name, "files": file_connection},
                "runQueues": [],
            },
            "model": {
                "id": "proj-1",
                "name": project,
                "bucket": {"id": "bucket-1", "name": run_name, "files": file_connection},
            },
        }
    }


class MockWandbServerState:
    """Records GraphQL/file_stream/file uploads posted by wandb sync or mock client."""

    def __init__(self) -> None:
        self.graphql_calls = 0
        self.file_stream_calls = 0
        self.file_uploads = 0
        self.uploaded_files: list[dict[str, Any]] = []
        self.raw_chunks: list[bytes] = []

    def record_request(
        self, path: str, body: bytes, method: str = "POST", host: str = "127.0.0.1:8080"
    ) -> dict[str, Any]:
        if body:
            self.raw_chunks.append(body)
        if method.upper() != "PUT" and path.startswith("/graphql"):
            self.graphql_calls += 1
            return _build_wandb_graphql_response(body, host)
        if method.upper() != "PUT" and "/file_stream" in path:
            self.file_stream_calls += 1
            return {"exitcode": None, "limits": {}}
        self.file_uploads += 1
        self.uploaded_files.append({"path": path, "bytes": len(body)})
        return {"ok": True}

    def status(self, markers: tuple[str, ...] = ()) -> dict[str, Any]:
        found = sorted(m for m in markers if any(m.encode("utf-8") in c for c in self.raw_chunks))
        return {
            "graphql_calls": self.graphql_calls,
            "file_stream_calls": self.file_stream_calls,
            "file_uploads": self.file_uploads,
            "uploaded_files": list(self.uploaded_files),
            "upload_bytes": sum(item["bytes"] for item in self.uploaded_files),
            "markers_found": found,
            "total_requests": self.graphql_calls + self.file_stream_calls + self.file_uploads,
        }


# ---------------------------------------------------------------------------
# Embedded scripts for in-cluster mock services & workload pods
# ---------------------------------------------------------------------------

_MOCK_GRPC_SERVER_SCRIPT = textwrap.dedent(
    """\
    import concurrent.futures
    import hashlib
    import time
    import grpc

    def unary_echo(request_bytes, context):
        digest = hashlib.sha256(request_bytes).hexdigest()
        return request_bytes + b"|sha256=" + digest.encode("ascii")

    def stream_echo(request_bytes, context):
        for idx in range(3):
            yield f"{idx}:".encode("ascii") + request_bytes

    handlers = {
        "Unary": grpc.unary_unary_rpc_method_handler(unary_echo),
        "Stream": grpc.unary_stream_rpc_method_handler(stream_echo),
    }
    generic = grpc.method_handlers_generic_handler("sdkgate.Echo", handlers)
    server = grpc.server(concurrent.futures.ThreadPoolExecutor(max_workers=4))
    server.add_generic_rpc_handlers((generic,))
    server.add_insecure_port("0.0.0.0:50051")
    server.start()
    print("MOCK_GRPC_READY", flush=True)
    while True:
        time.sleep(60)
    """
)

_MOCK_HTTP_SERVICES_SCRIPT = textwrap.dedent(
    """\
    import gzip
    import json
    import os
    import secrets
    import sys
    import threading
    import time
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from urllib.parse import quote as url_quote

    MODE = sys.argv[1]
    PORT = int(sys.argv[2])
    TTL = int(os.environ.get("TOKEN_TTL_SECONDS", "60"))
    LOCK = threading.Lock()
    BODIES = []
    UPLOADED_FILES = []
    COUNTS = {"requests": 0, "graphql": 0, "file_stream": 0, "uploads": 0, "upload_bytes": 0}
    TOKENS = {}
    SEQ = 0

    def _wandb_graphql_response(body, host):
        req = {}
        if body:
            try:
                parsed = json.loads(body.decode("utf-8", errors="replace"))
                if isinstance(parsed, dict):
                    req = parsed
            except Exception:
                req = {}
        variables = req.get("variables")
        if not isinstance(variables, dict):
            variables = {}
        inp = variables.get("input") if isinstance(variables.get("input"), dict) else {}
        raw_files = []
        for src in (variables, inp):
            for key in ("files", "fileNames", "filenames", "names"):
                val = src.get(key)
                if isinstance(val, list) and val:
                    raw_files = val
                    break
            if raw_files:
                break
        file_names = [str(f) for f in raw_files if isinstance(f, str) and f]
        entity = str(inp.get("entityName") or variables.get("entity") or variables.get("entityName") or "sdk-gate")
        project = str(
            inp.get("projectName")
            or variables.get("project")
            or variables.get("projectName")
            or variables.get("modelName")
            or "sdk-gate"
        )
        run_name = str(
            inp.get("runName")
            or variables.get("run")
            or variables.get("runName")
            or variables.get("name")
            or variables.get("id")
            or "sdk-gate-run"
        )
        upload_host = (host or "").strip() or f"127.0.0.1:{PORT}"
        file_entries = [
            {
                "id": f"file-{idx}",
                "name": name,
                "uploadUrl": f"http://{upload_host}/uploads/{url_quote(name, safe='')}",
                "url": f"http://{upload_host}/uploads/{url_quote(name, safe='')}",
                "directUrl": f"http://{upload_host}/uploads/{url_quote(name, safe='')}",
                "uploadHeaders": [],
                "sizeBytes": 0,
                "md5": "",
                "mimetype": "application/octet-stream",
                "updatedAt": "2026-01-01T00:00:00Z",
            }
            for idx, name in enumerate(file_names, start=1)
        ]
        file_connection = {
            "uploadHeaders": [],
            "edges": [{"node": entry, "cursor": str(idx)} for idx, entry in enumerate(file_entries, start=1)],
            "pageInfo": {"endCursor": None, "hasNextPage": False},
        }
        entity_obj = {"id": "e1", "name": entity}
        op = str(req.get("operationName") or "")
        q_snip = " ".join(str(req.get("query") or "").split())[:140]
        payload = {
            "data": {
                "viewer": {
                    "id": "v1",
                    "entity": entity,
                    "username": entity,
                    "email": "sdk-gate@example.invalid",
                    "admin": False,
                    "flags": "{}",
                    "teams": {"edges": []},
                },
                "upsertBucket": {
                    "bucket": {
                        "id": "b1",
                        "name": run_name,
                        "displayName": run_name,
                        "description": "",
                        "notes": "",
                        "config": "{}",
                        "summaryMetrics": "{}",
                        "sweepName": None,
                        "logLineCount": 0,
                        "historyLineCount": 0,
                        "eventsLineCount": 0,
                        "project": {"id": "p1", "name": project, "entity": entity_obj},
                    },
                    "inserted": True,
                },
                "createProject": {"project": {"id": "p1", "name": project, "entity": entity_obj}},
                "createRunFiles": {
                    "runID": "b1",
                    "uploadHeaders": [],
                    "files": [
                        {
                            "id": entry["id"],
                            "name": entry["name"],
                            "uploadUrl": entry["uploadUrl"],
                            "uploadHeaders": [],
                        }
                        for entry in file_entries
                    ],
                },
                "markRunFilesUploaded": {"ok": True},
                "project": {
                    "id": "p1",
                    "name": project,
                    "entity": entity_obj,
                    "run": {"id": "b1", "name": run_name, "files": file_connection},
                    "runQueues": [],
                },
                "model": {
                    "id": "p1",
                    "name": project,
                    "bucket": {"id": "b1", "name": run_name, "files": file_connection},
                },
            }
        }
        return payload, op, sorted(variables.keys()), file_names, q_snip

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def _read_body(self):
            te = self.headers.get("Transfer-Encoding", "").lower()
            if "chunked" in te:
                chunks = []
                while True:
                    line = self.rfile.readline()
                    if not line:
                        break
                    size_str = line.split(b";", 1)[0].strip()
                    if not size_str:
                        continue
                    try:
                        size = int(size_str, 16)
                    except ValueError as exc:
                        raise ValueError(f"invalid chunk size: {size_str!r}") from exc
                    if size < 0:
                        raise ValueError(f"negative chunk size: {size}")
                    if size == 0:
                        while True:
                            trailer = self.rfile.readline()
                            if not trailer or trailer in (b"\\r\\n", b"\\n"):
                                break
                        break
                    chunks.append(self.rfile.read(size))
                    self.rfile.readline()
                return b"".join(chunks)
            raw_length = self.headers.get("Content-Length", "0")
            try:
                length = int(raw_length)
            except ValueError as exc:
                raise ValueError(f"invalid content-length: {raw_length!r}") from exc
            if length < 0:
                raise ValueError(f"negative content-length: {length}")
            return self.rfile.read(length) if length > 0 else b""

        def _store_body(self, body):
            if not body:
                return
            BODIES.append(body)
            if self.headers.get("Content-Encoding", "").lower() == "gzip":
                try:
                    BODIES.append(gzip.decompress(body))
                except Exception:
                    pass

        def _send_json(self, code, payload, extra_headers=None):
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            if self.path == "/healthz":
                self._send_json(200, {"ok": True, "mode": MODE})
                return
            if MODE == "token" and self.path == "/resource":
                auth = self.headers.get("Authorization", "")
                if not auth.startswith("Bearer "):
                    self._send_json(401, {"error": "missing_bearer"})
                    return
                tok = auth[7:].strip()
                with LOCK:
                    meta = TOKENS.get(tok)
                now = time.time()
                if not meta or now >= meta["expires_at"]:
                    self._send_json(401, {"error": "expired_or_unknown"})
                    return
                self._send_json(200, {"ok": True, "token_seq": meta["seq"]})
                return
            if self.path.startswith("/status"):
                markers_param = ""
                if "markers=" in self.path:
                    markers_param = self.path.split("markers=", 1)[1].split("&", 1)[0]
                markers = [m for m in markers_param.split(",") if m]
                with LOCK:
                    found = [m for m in markers if any(m.encode("utf-8") in b for b in BODIES)]
                    resp = dict(COUNTS)
                    resp["uploaded_files"] = list(UPLOADED_FILES)
                resp["markers_found"] = sorted(found)
                resp["all_markers_found"] = bool(markers) and len(found) == len(markers)
                self._send_json(200, resp)
                return
            if MODE == "wandb":
                print(f"MOCK_WANDB GET {self.path}", flush=True)
            self._send_json(404, {"error": "not_found"})

        def do_POST(self):
            global SEQ
            try:
                body = self._read_body()
            except ValueError:
                self._send_json(400, {"error": "invalid_request_body"})
                return
            host = self.headers.get("Host", "")
            status_code = 200
            resp_payload = {"partialSuccess": {}}
            extra_headers = None
            log_line = None
            with LOCK:
                COUNTS["requests"] += 1
                self._store_body(body)
                if MODE == "token" and self.path == "/token":
                    SEQ += 1
                    tok = f"tok-{SEQ}-{secrets.token_hex(8)}"
                    TOKENS[tok] = {"seq": SEQ, "expires_at": time.time() + TTL}
                    resp_payload = {"access_token": tok, "token_type": "Bearer", "expires_in": TTL, "token_seq": SEQ}
                elif MODE == "wandb":
                    if self.path.startswith("/graphql"):
                        COUNTS["graphql"] += 1
                        payload, op, var_keys, file_names, q_snip = _wandb_graphql_response(body, host)
                        log_line = f"MOCK_WANDB POST {self.path} op={op} var_keys={var_keys} files={file_names} host={host} q={q_snip}"
                        resp_payload = payload
                    elif "/file_stream" in self.path:
                        COUNTS["file_stream"] += 1
                        log_line = f"MOCK_WANDB POST {self.path} bytes={len(body)}"
                        resp_payload = {"exitcode": None, "limits": {}}
                    else:
                        COUNTS["uploads"] += 1
                        COUNTS["upload_bytes"] += len(body)
                        UPLOADED_FILES.append({"path": self.path, "bytes": len(body)})
                        log_line = f"MOCK_WANDB POST {self.path} upload_bytes={len(body)}"
                        resp_payload = {"ok": True}
                        extra_headers = {"ETag": '"mock-etag"'}
            if log_line is not None:
                print(log_line, flush=True)
            self._send_json(status_code, resp_payload, extra_headers=extra_headers)

        def do_PUT(self):
            try:
                body = self._read_body()
            except ValueError:
                self._send_json(400, {"error": "invalid_request_body"})
                return
            with LOCK:
                COUNTS["requests"] += 1
                COUNTS["uploads"] += 1
                COUNTS["upload_bytes"] += len(body)
                UPLOADED_FILES.append({"path": self.path, "bytes": len(body)})
                self._store_body(body)
            if MODE == "wandb":
                print(f"MOCK_WANDB PUT {self.path} bytes={len(body)}", flush=True)
            self._send_json(200, {"ok": True}, extra_headers={"ETag": '"mock-etag"'})

    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print(f"MOCK_{MODE.upper()}_READY port={PORT}", flush=True)
    srv.serve_forever()
    """
)


def _workload_script(case: str) -> str:
    """Returns the Python client script for the given SDK compatibility case."""
    if case == "gcs":
        return textwrap.dedent(
            """\
            import hashlib, os, time
            from google.cloud import storage

            bucket_name = os.environ["GCS_BUCKET"]
            run_id = os.environ["RUN_ID"]
            prefix = f"hibernaut-sdk-gate/{run_id}"
            pre_data = f"pre-payload-{run_id}".encode("utf-8") * 256
            post_data = f"post-payload-{run_id}".encode("utf-8") * 256
            pre_sha = hashlib.sha256(pre_data).hexdigest()
            post_sha = hashlib.sha256(post_data).hexdigest()

            client = storage.Client()
            bucket = client.bucket(bucket_name)
            uploaded_pre = False
            uploaded_post = False
            try:
                bucket.blob(f"{prefix}/pre.bin").upload_from_string(pre_data)
                uploaded_pre = True
                got_pre = bucket.blob(f"{prefix}/pre.bin").download_as_bytes()
                assert hashlib.sha256(got_pre).hexdigest() == pre_sha, "pre SHA mismatch"
                print(f"PRE_OK sha={pre_sha}", flush=True)
                print("READY_FOR_CAPTURE", flush=True)

                start_ip = os.environ.get("POD_IP", "")
                proceed_wait = int(os.environ.get("PROCEED_WAIT_SECONDS", "540"))
                deadline = time.time() + proceed_wait
                while time.time() < deadline:
                    if os.path.exists("/tmp/sdk_gate_proceed"):
                        break
                    time.sleep(1)
                if not os.path.exists("/tmp/sdk_gate_proceed"):
                    raise SystemExit(f"timed out waiting {proceed_wait}s for /tmp/sdk_gate_proceed")

                cur_bucket = bucket
                fresh_client = False

                def with_retry(fn):
                    global cur_bucket, fresh_client
                    last = None
                    for attempt in range(1, 6):
                        try:
                            return fn(cur_bucket)
                        except Exception as exc:
                            last = exc
                            print(f"RETRY attempt={attempt} err={exc}", flush=True)
                            time.sleep(attempt)
                            cur_bucket = storage.Client().bucket(bucket_name)
                            fresh_client = True
                    raise last

                with_retry(lambda b: b.blob(f"{prefix}/post.bin").upload_from_string(post_data))
                uploaded_post = True
                got_pre2 = with_retry(lambda b: b.blob(f"{prefix}/pre.bin").download_as_bytes())
                got_post = with_retry(lambda b: b.blob(f"{prefix}/post.bin").download_as_bytes())
                assert hashlib.sha256(got_pre2).hexdigest() == pre_sha, "post-read pre SHA mismatch"
                assert hashlib.sha256(got_post).hexdigest() == post_sha, "post SHA mismatch"
                print(
                    f"POST_OK sha={post_sha} start_ip_set={bool(start_ip)} fresh_client={str(fresh_client).lower()}",
                    flush=True,
                )
            finally:
                cleanup_names = []
                if uploaded_pre:
                    cleanup_names.append("pre.bin")
                if uploaded_post:
                    cleanup_names.append("post.bin")
                for name in cleanup_names:
                    for attempt in range(1, 4):
                        try:
                            storage.Client().bucket(bucket_name).blob(f"{prefix}/{name}").delete()
                            break
                        except Exception as exc:
                            if getattr(exc, "code", None) == 404:
                                break
                            if attempt == 3:
                                print(f"CLEANUP_WARN blob={name} err={exc}", flush=True)
                            else:
                                time.sleep(attempt)
            """
        )
    if case == "hf_streaming":
        return textwrap.dedent(
            """\
            import hashlib, itertools, json, os, time
            from datasets import load_dataset

            ds_name = os.environ["HF_DATASET"]
            split = os.environ["HF_SPLIT"]

            def open_stream():
                ds = load_dataset(ds_name, split=split, streaming=True)
                return ds, iter(ds)

            pre_ds = None
            pre_iter = None
            pre_rows = None
            last_pre = None
            for attempt in range(1, 6):
                try:
                    pre_ds, pre_iter = open_stream()
                    pre_rows = list(itertools.islice(pre_iter, 5))
                    last_pre = None
                    break
                except Exception as exc:
                    last_pre = exc
                    print(f"PRE_RETRY attempt={attempt} err={exc}", flush=True)
                    time.sleep(attempt * 2)
            if last_pre is not None or pre_rows is None or pre_iter is None:
                raise last_pre if last_pre is not None else RuntimeError("failed to open hf stream")
            assert len(pre_rows) == 5, f"expected 5 pre rows, got {len(pre_rows)}"
            row0_sha = hashlib.sha256(json.dumps(pre_rows[0], sort_keys=True, default=str).encode("utf-8")).hexdigest()
            print(f"PRE_OK rows=5 row0_sha={row0_sha}", flush=True)
            print("READY_FOR_CAPTURE", flush=True)

            proceed_wait = int(os.environ.get("PROCEED_WAIT_SECONDS", "540"))
            deadline = time.time() + proceed_wait
            while time.time() < deadline:
                if os.path.exists("/tmp/sdk_gate_proceed"):
                    break
                time.sleep(1)
            if not os.path.exists("/tmp/sdk_gate_proceed"):
                raise SystemExit(f"timed out waiting {proceed_wait}s for /tmp/sdk_gate_proceed")

            fresh_client = False
            post_slice = None
            last = None
            for attempt in range(1, 6):
                try:
                    if attempt == 1:
                        cand = list(itertools.islice(pre_iter, 5))
                        assert len(cand) == 5, f"expected 5 resumed rows, got {len(cand)}"
                        assert cand[0] != pre_rows[0], "resumed iterator repeated row 0"
                        post_slice = cand
                    else:
                        fresh_client = True
                        ds2, it2 = open_stream()
                        _ = ds2
                        all_rows = list(itertools.islice(it2, 0, 10))
                        assert len(all_rows) == 10, f"expected 10 post rows, got {len(all_rows)}"
                        row0_sha2 = hashlib.sha256(
                            json.dumps(all_rows[0], sort_keys=True, default=str).encode("utf-8")
                        ).hexdigest()
                        assert row0_sha2 == row0_sha, "row0 digest changed post-restore"
                        post_slice = all_rows[5:10]
                    last = None
                    break
                except Exception as exc:
                    last = exc
                    print(f"RETRY attempt={attempt} err={exc}", flush=True)
                    time.sleep(attempt * 2)
            if last is not None or post_slice is None:
                raise last if last is not None else RuntimeError("failed to read post-restore hf rows")
            _ = pre_ds
            post_sha = hashlib.sha256(json.dumps(post_slice, sort_keys=True, default=str).encode("utf-8")).hexdigest()
            print(f"POST_OK rows={len(post_slice)} post_sha={post_sha} fresh_client={str(fresh_client).lower()}", flush=True)
            """
        )
    if case == "grpc":
        return textwrap.dedent(
            """\
            import hashlib, os, time
            import grpc

            target = os.environ["GRPC_TARGET"]
            run_id = os.environ["RUN_ID"]

            def call_pair(ch, tag):
                payload = f"{run_id}-{tag}".encode("utf-8")
                want_unary = payload + b"|sha256=" + hashlib.sha256(payload).hexdigest().encode("ascii")
                unary = ch.unary_unary("/sdkgate.Echo/Unary")
                stream = ch.unary_stream("/sdkgate.Echo/Stream")
                got_u = unary(payload, timeout=10)
                assert got_u == want_unary, f"unary mismatch: {got_u!r}"
                got_s = list(stream(payload, timeout=10))
                want_s = [f"{i}:".encode("ascii") + payload for i in range(3)]
                assert got_s == want_s, f"stream mismatch: {got_s!r}"

            ch = grpc.insecure_channel(target)
            call_pair(ch, "pre")
            print("PRE_OK unary=1 stream=3", flush=True)
            print("READY_FOR_CAPTURE", flush=True)

            proceed_wait = int(os.environ.get("PROCEED_WAIT_SECONDS", "540"))
            deadline = time.time() + proceed_wait
            while time.time() < deadline:
                if os.path.exists("/tmp/sdk_gate_proceed"):
                    break
                time.sleep(1)
            if not os.path.exists("/tmp/sdk_gate_proceed"):
                raise SystemExit(f"timed out waiting {proceed_wait}s for /tmp/sdk_gate_proceed")

            last = None
            reconnected = False
            for attempt in range(1, 6):
                try:
                    call_pair(ch, "post")
                    last = None
                    break
                except Exception as exc:
                    last = exc
                    reconnected = True
                    print(f"RETRY attempt={attempt} err={exc}", flush=True)
                    ch.close()
                    time.sleep(attempt)
                    ch = grpc.insecure_channel(target)
            if last is not None:
                raise last
            ch.close()
            print(f"POST_OK unary=1 stream=3 reconnected={reconnected}", flush=True)
            """
        )
    if case == "otel":
        return textwrap.dedent(
            """\
            import os, time
            import requests
            from opentelemetry import trace
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
            from opentelemetry.sdk.resources import Resource
            from opentelemetry.sdk.trace import TracerProvider
            from opentelemetry.sdk.trace.export import SimpleSpanProcessor

            endpoint = os.environ["OTEL_ENDPOINT"]
            status_url = os.environ["OTEL_STATUS_URL"]
            run_id = os.environ["RUN_ID"]
            pre_marker = f"sdk-gate-pre-{run_id}"
            post_marker = f"sdk-gate-post-{run_id}"

            def make_tracer():
                provider = TracerProvider(resource=Resource.create({"service.name": "hibernaut-sdk-gate"}))
                exporter = OTLPSpanExporter(endpoint=endpoint, timeout=10)
                provider.add_span_processor(SimpleSpanProcessor(exporter))
                return provider, provider.get_tracer("sdk-gate")

            provider, tracer = make_tracer()
            with tracer.start_as_current_span(pre_marker) as sp:
                sp.set_attribute("gate.marker", pre_marker)
            assert provider.force_flush(10000), "pre force_flush failed"
            print(f"PRE_OK marker={pre_marker}", flush=True)
            print("READY_FOR_CAPTURE", flush=True)

            proceed_wait = int(os.environ.get("PROCEED_WAIT_SECONDS", "540"))
            deadline = time.time() + proceed_wait
            while time.time() < deadline:
                if os.path.exists("/tmp/sdk_gate_proceed"):
                    break
                time.sleep(1)
            if not os.path.exists("/tmp/sdk_gate_proceed"):
                raise SystemExit(f"timed out waiting {proceed_wait}s for /tmp/sdk_gate_proceed")

            fresh_client = False
            for attempt in range(1, 6):
                try:
                    if attempt == 1:
                        with tracer.start_as_current_span(post_marker) as sp:
                            sp.set_attribute("gate.marker", post_marker)
                        assert provider.force_flush(10000), "reused provider force_flush failed"
                    else:
                        fresh_client = True
                        p2, t2 = make_tracer()
                        with t2.start_as_current_span(post_marker) as sp:
                            sp.set_attribute("gate.marker", post_marker)
                        p2.force_flush(10000)
                        p2.shutdown()
                    r = requests.get(f"{status_url}?markers={pre_marker},{post_marker}", timeout=10)
                    r.raise_for_status()
                    st = r.json()
                    if st.get("all_markers_found"):
                        print(
                            f"POST_OK markers={st['markers_found']} requests={st['requests']} fresh_client={str(fresh_client).lower()}",
                            flush=True,
                        )
                        break
                except Exception as exc:
                    print(f"RETRY attempt={attempt} err={exc}", flush=True)
                time.sleep(attempt)
            else:
                raise SystemExit("collector did not receive both pre and post spans")
            """
        )
    if case == "wandb":
        return textwrap.dedent(
            """\
            import json, os, pathlib, subprocess, time
            import requests
            import wandb

            run_id = os.environ["RUN_ID"]
            base_url = os.environ["WANDB_BASE_URL"]
            status_url = os.environ["WANDB_STATUS_URL"]
            pre_marker = f"wandb-pre-{run_id}"
            post_marker = f"wandb-post-{run_id}"
            work_dir = pathlib.Path("/tmp/wandb-gate")
            work_dir.mkdir(parents=True, exist_ok=True)

            os.environ["WANDB_MODE"] = "offline"
            os.environ["WANDB_SILENT"] = "true"
            os.environ["WANDB_DIR"] = str(work_dir)
            run = wandb.init(project="sdk-gate", id=f"r{run_id}", dir=str(work_dir), mode="offline")
            run_dir = pathlib.Path(run.dir).parent
            wandb.log({"step": 1, "phase": "pre", "marker": pre_marker, "loss": 0.5})
            print(f"PRE_OK marker={pre_marker} run_dir={run_dir}", flush=True)
            print("READY_FOR_CAPTURE", flush=True)

            proceed_wait = int(os.environ.get("PROCEED_WAIT_SECONDS", "540"))
            deadline = time.time() + proceed_wait
            while time.time() < deadline:
                if os.path.exists("/tmp/sdk_gate_proceed"):
                    break
                time.sleep(1)
            if not os.path.exists("/tmp/sdk_gate_proceed"):
                raise SystemExit(f"timed out waiting {proceed_wait}s for /tmp/sdk_gate_proceed")

            wandb.log({"step": 2, "phase": "post", "marker": post_marker, "loss": 0.25})
            run.finish()

            # Verify offline artifact files and both markers survived cross-node restore.
            assert run_dir.is_dir(), f"missing offline run dir {run_dir}"
            files = sorted(p.name for p in run_dir.rglob("*") if p.is_file())
            wandb_files = sorted(p for p in run_dir.rglob("*.wandb") if p.is_file())
            assert wandb_files, f"missing .wandb file in {files}"
            raw_wandb = b"".join(p.read_bytes() for p in wandb_files)
            assert pre_marker.encode("utf-8") in raw_wandb, f"missing {pre_marker} in .wandb bytes"
            assert post_marker.encode("utf-8") in raw_wandb, f"missing {post_marker} in .wandb bytes"

            # Sync offline run to in-cluster mock WANDB_BASE_URL (no synthetic POST).
            env = dict(os.environ)
            env["WANDB_MODE"] = "online"
            env["WANDB_API_KEY"] = "0" * 40
            env["WANDB_BASE_URL"] = base_url
            try:
                sync_proc = subprocess.run(
                    ["wandb", "sync", "--no-include-synced", str(run_dir)],
                    env=env, capture_output=True, text=True, timeout=60, check=False,
                )
            except subprocess.TimeoutExpired as exc:
                raw_err = exc.stderr if exc.stderr is not None else b""
                if isinstance(raw_err, (bytes, bytearray)):
                    err_text = raw_err.decode("utf-8", errors="replace")
                else:
                    err_text = str(raw_err)
                clean_err = " ".join(err_text.split())[-300:]
                raise SystemExit(f"wandb sync timed out after 60s: {clean_err}") from exc
            if sync_proc.returncode != 0:
                clean_err = " ".join((sync_proc.stderr or sync_proc.stdout or "").split())[-400:]
                raise SystemExit(f"wandb sync failed rc={sync_proc.returncode}: {clean_err}")

            last = None
            for attempt in range(1, 6):
                try:
                    resp = requests.get(f"{status_url}?markers={pre_marker},{post_marker}", timeout=10)
                    resp.raise_for_status()
                    st = resp.json()
                    if st.get("graphql", 0) >= 1 and (
                        st.get("file_stream", 0) >= 1 or st.get("uploads", 0) >= 1 or st.get("all_markers_found")
                    ):
                        print(
                            f"POST_OK sync_rc=0 graphql={st.get('graphql', 0)} "
                            f"file_stream={st.get('file_stream', 0)} uploads={st.get('uploads', 0)} "
                            f"markers={st.get('markers_found', [])} files={len(files)}",
                            flush=True,
                        )
                        last = None
                        break
                    last = RuntimeError(f"mock server did not receive expected wandb sync output: {st}")
                except Exception as exc:
                    last = exc
                print(f"RETRY attempt={attempt} err={last}", flush=True)
                time.sleep(attempt)
            if last is not None:
                raise last
            """
        )
    if case == "token_refresh":
        return textwrap.dedent(
            """\
            import datetime as dt, os, time
            import requests
            from google.auth import credentials
            from google.auth.transport import requests as auth_requests

            base_url = os.environ["TOKEN_BASE_URL"]
            wait_s = int(os.environ.get("TOKEN_WAIT_SECONDS", "65"))

            class MockSTSCredentials(credentials.Credentials):
                def refresh(self, request):
                    resp = requests.post(f"{base_url}/token", timeout=10)
                    resp.raise_for_status()
                    data = resp.json()
                    self.token = data["access_token"]
                    self.expiry = dt.datetime.utcnow() + dt.timedelta(seconds=int(data["expires_in"]))

            creds = MockSTSCredentials()
            auth_req = auth_requests.Request()
            creds.refresh(auth_req)
            t1 = creds.token
            issued_wall = time.time()
            r1 = requests.get(f"{base_url}/resource", headers={"Authorization": f"Bearer {t1}"}, timeout=10)
            assert r1.status_code == 200, f"expected 200 with T1, got {r1.status_code}"
            print(f"PRE_OK t1_seq={r1.json()['token_seq']}", flush=True)
            print("READY_FOR_CAPTURE", flush=True)

            proceed_wait = int(os.environ.get("PROCEED_WAIT_SECONDS", "540"))
            deadline = time.time() + proceed_wait
            while time.time() < deadline:
                if os.path.exists("/tmp/sdk_gate_proceed"):
                    break
                time.sleep(1)
            if not os.path.exists("/tmp/sdk_gate_proceed"):
                raise SystemExit(f"timed out waiting {proceed_wait}s for /tmp/sdk_gate_proceed")

            remaining = wait_s - max(0.0, time.time() - issued_wall)
            if remaining > 0:
                print(f"WAITING_FOR_EXPIRY remaining_s={remaining:.1f}", flush=True)
                time.sleep(remaining)

            elapsed_wall = time.time() - issued_wall
            assert elapsed_wall >= wait_s - 0.1, f"elapsed wall time {elapsed_wall:.1f}s < wait_s={wait_s}"
            last = None
            for attempt in range(1, 6):
                try:
                    r_exp = requests.get(f"{base_url}/resource", headers={"Authorization": f"Bearer {t1}"}, timeout=10)
                    assert r_exp.status_code == 401, f"expected 401 for expired T1, got {r_exp.status_code}"
                    creds.refresh(auth_req)
                    t2 = creds.token
                    assert t2 and t2 != t1, "expected distinct refreshed token T2"
                    r2 = requests.get(f"{base_url}/resource", headers={"Authorization": f"Bearer {t2}"}, timeout=10)
                    assert r2.status_code == 200, f"expected 200 with T2, got {r2.status_code}"
                    print(
                        f"POST_OK expired_status=401 elapsed_wall_s={elapsed_wall:.1f} "
                        f"t2_seq={r2.json()['token_seq']} distinct=True",
                        flush=True,
                    )
                    last = None
                    break
                except Exception as exc:
                    last = exc
                    print(f"RETRY attempt={attempt} err={exc}", flush=True)
                    time.sleep(attempt)
            if last is not None:
                raise last
            """
        )
    raise ValueError(f"Unknown case: {case!r}")


# ---------------------------------------------------------------------------
# Manifest builders & CLI parsing
# ---------------------------------------------------------------------------


def parse_cases(raw_cases: list[str] | None) -> list[str]:
    """Parses comma-separated or repeated --cases arguments into validated unique order."""
    if not raw_cases:
        return list(ALL_CASES)
    chosen: list[str] = []
    for item in raw_cases:
        for part in item.split(","):
            name = part.strip().lower()
            if not name:
                continue
            if name == "all":
                return list(ALL_CASES)
            if name not in ALL_CASES:
                raise ValueError(f"Unknown SDK case {name!r}; expected one of {', '.join(ALL_CASES)} or 'all'")
            if name not in chosen:
                chosen.append(name)
    if not chosen:
        return list(ALL_CASES)
    return chosen


def parse_node_selectors(items: list[str] | None) -> dict[str, str]:
    """Parses key=value --node-selector flags."""
    if not items:
        return {"hibernaut-enabled": "true"}
    selectors: dict[str, str] = {}
    for item in items:
        if "=" not in item:
            raise ValueError(f"Invalid --node-selector {item!r}; expected key=value")
        k, v = item.split("=", 1)
        k, v = k.strip(), v.strip()
        if not k:
            raise ValueError(f"Empty key in --node-selector {item!r}")
        selectors[k] = v
    return selectors


def build_mock_service_manifests(
    namespace: str,
    image: str,
    token_ttl_seconds: int = DEFAULT_TOKEN_TTL_SECONDS,
) -> dict[str, list[dict[str, Any]]]:
    """Builds Pod + Service manifests for the in-cluster mock backends."""
    specs = {
        "grpc": ("sdk-grpc-srv", 50051, ("grpcio>=1.68.0,<2",), _MOCK_GRPC_SERVER_SCRIPT, ()),
        "otel": ("sdk-otel-collector", 4318, (), _MOCK_HTTP_SERVICES_SCRIPT, ("otel", "4318")),
        "wandb": ("sdk-wandb-mock", 8080, (), _MOCK_HTTP_SERVICES_SCRIPT, ("wandb", "8080")),
        "token_refresh": ("sdk-token-mock", 8081, (), _MOCK_HTTP_SERVICES_SCRIPT, ("token", "8081")),
    }
    manifests: dict[str, list[dict[str, Any]]] = {}
    for case, (name, port, pkgs, script, extra_args) in specs.items():
        install_cmd = (
            f"pip install --no-cache-dir --quiet {' '.join(shlex.quote(p) for p in pkgs)} && " if pkgs else ""
        )
        arg_tail = " " + " ".join(extra_args) if extra_args else ""
        pod = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": name,
                "namespace": namespace,
                "labels": {"app": name, "hibernaut-sdk-gate-role": "mock"},
            },
            "spec": {
                "restartPolicy": "Always",
                "tolerations": [
                    {"key": "cloud.google.com/gke-spot", "operator": "Equal", "value": "true", "effect": "NoSchedule"}
                ],
                "affinity": {
                    "nodeAffinity": {
                        "preferredDuringSchedulingIgnoredDuringExecution": [
                            {
                                "weight": 100,
                                "preference": {
                                    "matchExpressions": [
                                        {"key": "cloud.google.com/gke-spot", "operator": "DoesNotExist"}
                                    ]
                                },
                            }
                        ]
                    }
                },
                "containers": [
                    {
                        "name": "server",
                        "image": image,
                        "env": [{"name": "TOKEN_TTL_SECONDS", "value": str(token_ttl_seconds)}],
                        "command": ["sh", "-eu", "-c"],
                        "args": [f"{install_cmd}python3 -u -c \"$MOCK_SCRIPT\"{arg_tail}"],
                        "ports": [{"containerPort": port}],
                        "resources": {
                            "requests": {"cpu": "100m", "memory": "256Mi"},
                            "limits": {"cpu": "1", "memory": "1Gi"},
                        },
                    }
                ],
            },
        }
        pod["spec"]["containers"][0]["env"].append({"name": "MOCK_SCRIPT", "value": script})
        svc = {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": name, "namespace": namespace, "labels": {"app": name}},
            "spec": {
                "selector": {"app": name},
                "ports": [{"name": "http" if port != 50051 else "grpc", "port": port, "targetPort": port}],
            },
        }
        manifests[case] = [pod, svc]
    return manifests


def build_case_job_manifest(
    case: str,
    namespace: str,
    run_id: str,
    image: str,
    node_selector: dict[str, str],
    source_node: str,
    bucket: str = "",
    service_account: str = "",
    memory_limit: str = DEFAULT_MEMORY_LIMIT,
    hf_dataset: str = DEFAULT_HF_DATASET,
    hf_split: str = DEFAULT_HF_SPLIT,
    token_wait_seconds: int = DEFAULT_TOKEN_WAIT_SECONDS,
    proceed_wait_seconds: int = DEFAULT_PROCEED_WAIT_SECONDS,
) -> dict[str, Any]:
    """Builds a single-node opted-in batch/v1 Job manifest for one SDK case."""
    job_name = f"sdk-{case.replace('_', '-')}-{run_id}"[:63].rstrip("-")
    pkgs = " ".join(shlex.quote(p) for p in CASE_PIP_PACKAGES[case])
    env: list[dict[str, Any]] = [
        {"name": "RUN_ID", "value": run_id},
        {"name": "GCS_BUCKET", "value": bucket},
        {"name": "HF_DATASET", "value": hf_dataset},
        {"name": "HF_SPLIT", "value": hf_split},
        {"name": "GRPC_TARGET", "value": f"sdk-grpc-srv.{namespace}.svc.cluster.local:50051"},
        {"name": "OTEL_ENDPOINT", "value": f"http://sdk-otel-collector.{namespace}.svc.cluster.local:4318/v1/traces"},
        {"name": "OTEL_STATUS_URL", "value": f"http://sdk-otel-collector.{namespace}.svc.cluster.local:4318/status"},
        {"name": "WANDB_BASE_URL", "value": f"http://sdk-wandb-mock.{namespace}.svc.cluster.local:8080"},
        {"name": "WANDB_STATUS_URL", "value": f"http://sdk-wandb-mock.{namespace}.svc.cluster.local:8080/status"},
        {"name": "TOKEN_BASE_URL", "value": f"http://sdk-token-mock.{namespace}.svc.cluster.local:8081"},
        {"name": "TOKEN_WAIT_SECONDS", "value": str(token_wait_seconds)},
        {"name": "PROCEED_WAIT_SECONDS", "value": str(proceed_wait_seconds)},
        {"name": "CLIENT_SCRIPT", "value": _workload_script(case)},
        {"name": "POD_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}},
    ]
    pod_spec: dict[str, Any] = {
        "restartPolicy": "Never",
        "terminationGracePeriodSeconds": 180,
        "nodeSelector": dict(node_selector),
        "tolerations": [
            {"key": "cloud.google.com/gke-spot", "operator": "Equal", "value": "true", "effect": "NoSchedule"}
        ],
        "containers": [
            {
                "name": "client",
                "image": image,
                "env": env,
                "command": ["sh", "-eu", "-c"],
                "args": [f"pip install --no-cache-dir --quiet {pkgs} && exec python3 -u -c \"$CLIENT_SCRIPT\""],
                "resources": {
                    "requests": {"cpu": DEFAULT_CPU_REQUEST, "memory": DEFAULT_MEMORY_REQUEST},
                    "limits": {"cpu": DEFAULT_CPU_LIMIT, "memory": memory_limit},
                },
            }
        ],
    }
    if service_account:
        pod_spec["serviceAccountName"] = service_account
    if source_node:
        pod_spec["affinity"] = {
            "nodeAffinity": {
                "preferredDuringSchedulingIgnoredDuringExecution": [
                    {
                        "weight": 100,
                        "preference": {
                            "matchExpressions": [
                                {"key": "kubernetes.io/hostname", "operator": "In", "values": [source_node]}
                            ]
                        },
                    }
                ]
            }
        }
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": job_name,
            "namespace": namespace,
            "labels": {"hibernaut.gke.io/enabled": "true", "hibernaut-sdk-gate-case": case},
        },
        "spec": {
            "backoffLimit": 4,
            "podReplacementPolicy": "Failed",
            "template": {
                "metadata": {
                    "labels": {"hibernaut.gke.io/enabled": "true", "hibernaut-sdk-gate-case": case},
                    "annotations": {"hibernaut.gke.io/fallback-policy": "Fail"},
                },
                "spec": pod_spec,
            },
        },
    }


def build_report(
    context: str,
    namespace: str,
    cases: list[str],
    results: list[dict[str, Any]],
    dry_run: bool,
    run_id: str,
    setup_error: str = "",
) -> dict[str, Any]:
    """Constructs the canonical sanitized-ready gate report."""
    executed_count = sum(1 for r in results if r.get("executed") is True)
    passed_count = sum(1 for r in results if r.get("executed") is True and r.get("passed") is True)
    failed_count = sum(1 for r in results if r.get("executed") is True and r.get("passed") is not True)
    if dry_run:
        overall = "NOT_RUN"
    elif not setup_error and executed_count == len(cases) and failed_count == 0 and len(cases) > 0:
        overall = "PASS"
    else:
        overall = "FAIL"
    report: dict[str, Any] = {
        "gate": "sdk-compat-gate",
        "version": VERSION_STR,
        "run_id": run_id,
        "generated_at": now_iso(),
        "context": context,
        "namespace": namespace,
        "dry_run": dry_run,
        "requested_cases": list(cases),
        "summary": {
            "total": len(cases),
            "executed": executed_count,
            "passed": passed_count,
            "failed": failed_count,
        },
        "overall_status": overall,
        "cases": results,
    }
    if setup_error:
        report["setup_error"] = setup_error
    return report


def save_sanitized_report(
    report: dict[str, Any],
    output_path: pathlib.Path,
    profile: SanitizeProfile | None = None,
) -> dict[str, Any]:
    """Sanitizes, validates, and atomically writes the JSON report."""
    prof = DEFAULT_SANITIZE_PROFILE if profile is None else profile
    cleaned = sanitize_obj(report, profile=prof)
    rendered = json.dumps(cleaned, indent=2, sort_keys=True) + "\n"
    errs = validate_sanitized_json_text(rendered, source_label=str(output_path), profile=prof)
    if errs:
        raise ValueError("Sanitization validation failed: " + "; ".join(errs))
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = output_path.with_suffix(output_path.suffix + ".tmp")
    tmp.write_text(rendered, encoding="utf-8")
    tmp.replace(output_path)
    return cleaned


# ---------------------------------------------------------------------------
# Live kubectl runner
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class GateConfig:
    context: str
    namespace: str
    bucket: str
    cases: list[str]
    node_selector: dict[str, str]
    image: str
    service_account: str
    memory_limit: str
    hf_dataset: str
    hf_split: str
    token_ttl_seconds: int
    token_wait_seconds: int
    capture_timeout: int
    restore_timeout: int
    output: pathlib.Path
    dry_run: bool
    cleanup: bool


class Kubectl:
    def __init__(self, context: str) -> None:
        self.context = context

    def run(
        self,
        args: list[str],
        stdin_text: str | None = None,
        check: bool = True,
        timeout: int | None = None,
    ) -> subprocess.CompletedProcess[str]:
        cmd = ["kubectl"]
        if self.context:
            cmd.extend(["--context", self.context])
        cmd.extend(args)
        if timeout is None:
            timeout = 180 if any(a in ("--wait=true", "--wait") for a in args) else 60
        return subprocess.run(cmd, input=stdin_text, text=True, capture_output=True, check=check, timeout=timeout)

    def apply_obj(self, obj: dict[str, Any]) -> None:
        self.run(["apply", "-f", "-"], stdin_text=json.dumps(obj))

    def get_json(self, args: list[str]) -> dict[str, Any]:
        res = self.run(args + ["-o", "json"])
        return json.loads(res.stdout)


def _discover_eligible_nodes(kc: Kubectl, selector: dict[str, str]) -> list[str]:
    sel = ",".join(f"{k}={v}" for k, v in sorted(selector.items()))
    data = kc.get_json(["get", "nodes", "-l", sel])
    ready: list[str] = []
    for item in data.get("items", []):
        spec = item.get("spec") or {}
        if spec.get("unschedulable"):
            continue
        conds = (item.get("status") or {}).get("conditions") or []
        if any(c.get("type") == "Ready" and c.get("status") == "True" for c in conds):
            ready.append(str(item["metadata"]["name"]))
    return sorted(ready)


def validate_namespace_name(namespace: str) -> str:
    """Rejects empty or protected system namespaces."""
    ns = namespace.strip()
    if not ns:
        raise ValueError("--namespace must not be empty")
    if ns in PROTECTED_NAMESPACES:
        raise ValueError(
            f"Refusing to use protected namespace {ns!r}; choose a dedicated test namespace "
            f"(protected: {', '.join(sorted(PROTECTED_NAMESPACES))})"
        )
    return ns


def check_existing_namespace_psa(namespace: str, labels: dict[str, Any]) -> None:
    """Verifies a pre-existing namespace is PSA-compatible without mutating its labels."""
    enforce = str(labels.get("pod-security.kubernetes.io/enforce") or "").strip()
    version = str(labels.get("pod-security.kubernetes.io/enforce-version") or "").strip()
    if enforce == "restricted":
        raise RuntimeError(
            f"Pre-existing namespace {namespace!r} enforces PSA 'restricted', which blocks Hibernaut's "
            "loopback preStop hook; pass a dedicated namespace or baseline v1.33 namespace."
        )
    if enforce == "baseline":
        m = re.fullmatch(r"v(\d+)\.(\d+)", version)
        if not m or (int(m.group(1)), int(m.group(2))) >= (1, 34):
            raise RuntimeError(
                f"Pre-existing namespace {namespace!r} enforces PSA 'baseline' with enforce-version="
                f"{version or 'unset'!r} (Hibernaut requires v1.33 on Kubernetes 1.34+); "
                "refusing to relabel an existing namespace."
            )


def _ensure_namespace(kc: Kubectl, namespace: str) -> bool:
    """Ensures namespace exists without relabeling pre-existing ones. Returns True if created."""
    validate_namespace_name(namespace)
    probe = kc.run(["get", "namespace", namespace, "-o", "json"], check=False)
    if probe.returncode == 0:
        obj = json.loads(probe.stdout)
        labels = (obj.get("metadata") or {}).get("labels") or {}
        check_existing_namespace_psa(namespace, labels)
        return False
    stderr_lower = (probe.stderr or "").lower()
    if "notfound" not in stderr_lower and "not found" not in stderr_lower:
        detail = sanitize_and_truncate_line(probe.stderr or probe.stdout, 300)
        raise RuntimeError(f"Failed to inspect namespace {namespace!r}: {detail}")
    ns_obj = {
        "apiVersion": "v1",
        "kind": "Namespace",
        "metadata": {
            "name": namespace,
            "labels": {
                "pod-security.kubernetes.io/enforce": "baseline",
                "pod-security.kubernetes.io/enforce-version": "v1.33",
            },
        },
    }
    kc.run(["create", "-f", "-"], stdin_text=json.dumps(ns_obj))
    return True


def _wait_mock_ready(kc: Kubectl, namespace: str, pod_name: str, marker: str, timeout_s: int = 240) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        logs = kc.run(["-n", namespace, "logs", pod_name], check=False).stdout
        if marker in logs:
            return
        time.sleep(3)
    raise RuntimeError(f"Mock pod {pod_name} did not emit {marker!r} within {timeout_s}s")


def _active_job_pod(
    kc: Kubectl,
    namespace: str,
    job_name: str,
    *,
    exclude_name: str = "",
    include_terminal: bool = False,
) -> dict[str, Any] | None:
    data = kc.get_json(["-n", namespace, "get", "pods", "-l", f"job-name={job_name}"])
    items = sorted(data.get("items", []), key=lambda p: p["metadata"].get("creationTimestamp", ""))
    for pod in reversed(items):
        meta = pod.get("metadata") or {}
        if meta.get("deletionTimestamp"):
            continue
        if exclude_name and meta.get("name") == exclude_name:
            continue
        phase = (pod.get("status") or {}).get("phase")
        if not include_terminal and phase in ("Failed", "Succeeded"):
            continue
        return pod
    return None


def _retry_exec_proceed(kc: Kubectl, namespace: str, pod_name: str, attempts: int = 5) -> None:
    last: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            kc.run(["-n", namespace, "exec", pod_name, "-c", "client", "--", "touch", "/tmp/sdk_gate_proceed"])
            return
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
            last = exc
            if attempt < attempts:
                time.sleep(2)
    raise RuntimeError(f"Failed to touch /tmp/sdk_gate_proceed in {pod_name} after {attempts} attempts: {last}")


def _fetch_pod_logs(kc: Kubectl, namespace: str, pod_name: str, attempts: int = 5) -> str:
    last_err = ""
    for attempt in range(1, attempts + 1):
        try:
            res = kc.run(["-n", namespace, "logs", pod_name, "-c", "client"], check=False)
            if res.returncode == 0:
                return res.stdout
            last_err = sanitize_and_truncate_line(res.stderr or res.stdout, 300)
        except subprocess.TimeoutExpired as exc:
            last_err = sanitize_and_truncate_line(str(exc), 300)
        if attempt < attempts:
            time.sleep(2)
    raise RuntimeError(f"Failed to fetch logs for {pod_name} after {attempts} attempts: {last_err}")


def _run_cleanup(kc: Kubectl, args: list[str]) -> None:
    """Runs a best-effort cleanup kubectl command without letting timeouts abort teardown."""
    try:
        kc.run(args, check=False)
    except subprocess.TimeoutExpired as exc:
        print(
            f"CLEANUP_TIMEOUT args={' '.join(args)} timeout={exc.timeout}s",
            file=sys.stderr,
        )


def _run_single_case(
    kc: Kubectl,
    cfg: GateConfig,
    case: str,
    run_id: str,
    source_node: str,
    created_jobs: list[str] | None = None,
) -> dict[str, Any]:
    started = time.monotonic()
    proceed_wait_seconds = max(cfg.restore_timeout + 120, 300)
    job = build_case_job_manifest(
        case=case,
        namespace=cfg.namespace,
        run_id=run_id,
        image=cfg.image,
        node_selector=cfg.node_selector,
        source_node=source_node,
        bucket=cfg.bucket,
        service_account=cfg.service_account,
        memory_limit=cfg.memory_limit,
        hf_dataset=cfg.hf_dataset,
        hf_split=cfg.hf_split,
        token_wait_seconds=cfg.token_wait_seconds,
        proceed_wait_seconds=proceed_wait_seconds,
    )
    job_name = job["metadata"]["name"]
    cordoned_node = ""
    pre_node = ""
    post_node = ""
    try:
        if created_jobs is not None:
            created_jobs.append(job_name)
        kc.apply_obj(job)
        # 1. Wait for READY_FOR_CAPTURE on initial pod.
        deadline = time.monotonic() + cfg.capture_timeout
        pre_pod_name = ""
        while time.monotonic() < deadline:
            pod = _active_job_pod(kc, cfg.namespace, job_name, include_terminal=True)
            if pod:
                pre_pod_name = pod["metadata"]["name"]
                pre_node = str((pod.get("spec") or {}).get("nodeName") or "")
                logs = kc.run(["-n", cfg.namespace, "logs", pre_pod_name, "-c", "client"], check=False).stdout
                if _READY_FOR_CAPTURE_RE.search(logs):
                    break
                phase = (pod.get("status") or {}).get("phase")
                if phase in ("Failed", "Succeeded"):
                    tail = sanitize_and_truncate_line(logs.splitlines()[-1] if logs.splitlines() else "", 300)
                    raise RuntimeError(f"Initial pod exited ({phase}) before READY_FOR_CAPTURE: {tail}")
            time.sleep(2)
        else:
            raise RuntimeError(f"Timed out waiting for READY_FOR_CAPTURE on {job_name}")

        # 2. Cordon source node to force deterministic cross-node restore, then trigger capture.
        if pre_node:
            kc.run(["cordon", pre_node])
            cordoned_node = pre_node
        kc.run([
            "-n", cfg.namespace, "annotate", "hibernaut", job_name,
            "hibernaut.gke.io/trigger-preemption=true", "--overwrite",
        ])

        # 3. Wait for Hibernaut Resumed phase with 0 cold restarts.
        r_deadline = time.monotonic() + cfg.restore_timeout
        cold_restarts = 0
        hb_phase = ""
        while time.monotonic() < r_deadline:
            hb = kc.run(["-n", cfg.namespace, "get", "hibernaut", job_name, "-o", "json"], check=False)
            if hb.returncode == 0:
                status = (json.loads(hb.stdout).get("status") or {})
                hb_phase = str(status.get("phase") or "")
                cold_restarts = int(status.get("coldRestartCount") or 0)
                if hb_phase == "Resumed":
                    break
                if hb_phase == "Failed":
                    msg = sanitize_and_truncate_line(str(status.get("message") or ""), 300)
                    raise RuntimeError(f"Hibernaut entered Failed phase: {msg}")
            time.sleep(2)
        else:
            raise RuntimeError(f"Timed out waiting for Resumed on {job_name} (last phase={hb_phase})")

        post_pod = None
        pod_deadline = time.monotonic() + 30
        while time.monotonic() < pod_deadline:
            post_pod = _active_job_pod(kc, cfg.namespace, job_name, exclude_name=pre_pod_name)
            if post_pod is not None:
                break
            time.sleep(2)
        if not post_pod:
            raise RuntimeError(f"No active replacement pod found for {job_name} after restore (excluding {pre_pod_name})")
        post_pod_name = post_pod["metadata"]["name"]
        post_node = str((post_pod.get("spec") or {}).get("nodeName") or "")
        if not post_node or post_node == pre_node:
            raise RuntimeError(f"Restore did not move cross-node (pre={pre_node}, post={post_node})")
        if cold_restarts != 0:
            raise RuntimeError(f"Expected coldRestartCount=0, got {cold_restarts}")

        # 4. Signal the restored process to run its post-restore check and exit 0.
        _retry_exec_proceed(kc, cfg.namespace, post_pod_name)
        done_deadline = time.monotonic() + max(180, cfg.token_wait_seconds + 120)
        final_logs = ""
        while time.monotonic() < done_deadline:
            pod_now = kc.get_json(["-n", cfg.namespace, "get", "pod", post_pod_name])
            phase = (pod_now.get("status") or {}).get("phase")
            if phase in ("Succeeded", "Failed"):
                final_logs = _fetch_pod_logs(kc, cfg.namespace, post_pod_name)
                if phase != "Succeeded" or not _POST_OK_MARKER_RE.search(final_logs):
                    tail = sanitize_and_truncate_line(
                        " | ".join(final_logs.splitlines()[-3:]), 400
                    )
                    raise RuntimeError(f"Post-restore check failed (phase={phase}): {tail}")
                break
            time.sleep(2)
        else:
            raise RuntimeError(f"Timed out waiting for post-restore completion on {post_pod_name}")

        # Cold-start guard: a warm-restored container must not re-emit PRE_OK or READY_FOR_CAPTURE.
        hb_after = kc.run(["-n", cfg.namespace, "get", "hibernaut", job_name, "-o", "json"], check=False)
        if hb_after.returncode == 0:
            cold_restarts = int((json.loads(hb_after.stdout).get("status") or {}).get("coldRestartCount") or cold_restarts)
        if cold_restarts != 0:
            raise RuntimeError(f"Expected coldRestartCount=0 after completion, got {cold_restarts}")
        if _COLD_START_MARKER_RE.search(final_logs):
            raise RuntimeError(
                f"Cold-start detected on replacement pod {post_pod_name}: logs contain PRE_OK or READY_FOR_CAPTURE"
            )

        post_line = next((ln for ln in reversed(final_logs.splitlines()) if _POST_OK_MARKER_RE.match(ln)), "")
        return {
            "case": case,
            "description": CASE_DESCRIPTIONS[case],
            "executed": True,
            "passed": True,
            "status": "PASS",
            "cross_node": True,
            "cold_restart_count": cold_restarts,
            "duration_seconds": round(time.monotonic() - started, 2),
            "detail": sanitize_and_truncate_line(post_line, 240),
        }
    except Exception as exc:  # pylint: disable=broad-exception-caught
        return {
            "case": case,
            "description": CASE_DESCRIPTIONS[case],
            "executed": True,
            "passed": False,
            "status": "FAIL",
            "cross_node": bool(pre_node and post_node and pre_node != post_node),
            "duration_seconds": round(time.monotonic() - started, 2),
            "error": sanitize_and_truncate_line(str(exc), 400),
        }
    finally:
        if cordoned_node:
            _run_cleanup(kc, ["uncordon", cordoned_node])
        if cfg.cleanup:
            _run_cleanup(kc, ["-n", cfg.namespace, "delete", "job", job_name, "--ignore-not-found", "--wait=true"])
            _run_cleanup(kc, ["-n", cfg.namespace, "delete", "hibernaut", job_name, "--ignore-not-found", "--wait=true"])


def run_gate(cfg: GateConfig) -> tuple[int, dict[str, Any]]:
    """Executes (or dry-runs) the configured SDK compatibility cases."""
    validate_namespace_name(cfg.namespace)
    run_id = secrets.token_hex(4)
    if cfg.dry_run:
        results = [
            {
                "case": case,
                "description": CASE_DESCRIPTIONS[case],
                "executed": False,
                "passed": None,
                "status": "NOT_RUN",
                "packages": list(CASE_PIP_PACKAGES[case]),
            }
            for case in cfg.cases
        ]
        report = build_report(cfg.context, cfg.namespace, cfg.cases, results, dry_run=True, run_id=run_id)
        cleaned = save_sanitized_report(report, cfg.output)
        return 0, cleaned

    kc = Kubectl(cfg.context)
    results: list[dict[str, Any]] = []
    created_namespace = False
    created_mocks: list[tuple[str, str]] = []
    created_jobs: list[str] = []
    setup_error = ""
    try:
        nodes = _discover_eligible_nodes(kc, cfg.node_selector)
        if len(nodes) < 2:
            raise RuntimeError(
                f"Need at least 2 Ready schedulable nodes matching {cfg.node_selector}; found {len(nodes)}"
            )
        source_node = nodes[0]
        created_namespace = _ensure_namespace(kc, cfg.namespace)
        mocks = build_mock_service_manifests(cfg.namespace, cfg.image, cfg.token_ttl_seconds)
        mock_markers = {
            "grpc": ("sdk-grpc-srv", "MOCK_GRPC_READY"),
            "otel": ("sdk-otel-collector", "MOCK_OTEL_READY"),
            "wandb": ("sdk-wandb-mock", "MOCK_WANDB_READY"),
            "token_refresh": ("sdk-token-mock", "MOCK_TOKEN_READY"),
        }
        for case in cfg.cases:
            if case in mocks:
                for obj in mocks[case]:
                    kc.apply_obj(obj)
                    created_mocks.append((str(obj["kind"]).lower(), str(obj["metadata"]["name"])))
        for case in cfg.cases:
            if case in mock_markers:
                pod_name, marker = mock_markers[case]
                _wait_mock_ready(kc, cfg.namespace, pod_name, marker)
        for case in cfg.cases:
            results.append(_run_single_case(kc, cfg, case, run_id, source_node, created_jobs=created_jobs))
    except Exception as exc:  # pylint: disable=broad-exception-caught
        setup_error = sanitize_and_truncate_line(str(exc), 400)
    finally:
        if cfg.cleanup:
            if created_namespace:
                _run_cleanup(kc, ["delete", "namespace", cfg.namespace, "--ignore-not-found", "--wait=true"])
            else:
                for job_name in created_jobs:
                    _run_cleanup(kc, ["-n", cfg.namespace, "delete", "job", job_name, "--ignore-not-found", "--wait=true"])
                    _run_cleanup(kc, ["-n", cfg.namespace, "delete", "hibernaut", job_name, "--ignore-not-found", "--wait=true"])
                for kind, name in reversed(created_mocks):
                    _run_cleanup(kc, ["-n", cfg.namespace, "delete", kind, name, "--ignore-not-found", "--wait=true"])

    report = build_report(
        cfg.context, cfg.namespace, cfg.cases, results, dry_run=False, run_id=run_id, setup_error=setup_error
    )
    cleaned = save_sanitized_report(report, cfg.output)
    return (0 if cleaned["overall_status"] == "PASS" else 1), cleaned


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the 6-case Real-SDK cross-node checkpoint/restore live gate for Hibernaut.",
    )
    parser.add_argument("--context", default="", help="kubectl context name targeting the 2-node cluster.")
    parser.add_argument("--namespace", default=DEFAULT_NAMESPACE, help=f"Temporary test namespace (default: {DEFAULT_NAMESPACE}).")
    parser.add_argument("--bucket", default="", help="GCS bucket used by the 'gcs' case (under hibernaut-sdk-gate/<run_id>/).")
    parser.add_argument(
        "--cases",
        action="append",
        help=f"Comma-separated or repeated subset of cases ({', '.join(ALL_CASES)}, or 'all'). Defaults to all.",
    )
    parser.add_argument(
        "--node-selector",
        action="append",
        help="Repeatable key=value node selector matching the 2-node test pool (default: hibernaut-enabled=true).",
    )
    parser.add_argument("--image", default=DEFAULT_IMAGE, help=f"Workload base image (default: {DEFAULT_IMAGE}).")
    parser.add_argument("--service-account", default="", help="Optional Kubernetes ServiceAccount for workload Pods (e.g. for GCS WIF).")
    parser.add_argument("--memory-limit", default=DEFAULT_MEMORY_LIMIT, help=f"Workload container memory limit (default: {DEFAULT_MEMORY_LIMIT}).")
    parser.add_argument("--hf-dataset", default=DEFAULT_HF_DATASET, help=f"Hugging Face dataset for hf_streaming (default: {DEFAULT_HF_DATASET}).")
    parser.add_argument("--hf-split", default=DEFAULT_HF_SPLIT, help=f"Hugging Face split for hf_streaming (default: {DEFAULT_HF_SPLIT}).")
    parser.add_argument("--token-ttl", type=int, default=DEFAULT_TOKEN_TTL_SECONDS, help=f"Mock token expires_in seconds (default: {DEFAULT_TOKEN_TTL_SECONDS}).")
    parser.add_argument("--token-wait", type=int, default=DEFAULT_TOKEN_WAIT_SECONDS, help=f"Minimum seconds waited past T1 issuance (default: {DEFAULT_TOKEN_WAIT_SECONDS}).")
    parser.add_argument("--capture-timeout", type=int, default=300, help="Seconds to wait for READY_FOR_CAPTURE (default: 300).")
    parser.add_argument("--restore-timeout", type=int, default=420, help="Seconds to wait for Hibernaut Resumed (default: 420).")
    parser.add_argument(
        "--output",
        default=f"/tmp/hibernaut-smoke-results/v{VERSION_STR}/sdk-compat-gate.json",
        help="Output path for the sanitized JSON report.",
    )
    parser.add_argument("--dry-run", action="store_true", help="Write a NOT_RUN plan report without contacting the cluster.")
    parser.add_argument(
        "--cleanup",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Delete temporary namespace and Jobs in finally (default: --cleanup).",
    )
    return parser


def parse_args(argv: list[str] | None = None) -> GateConfig:
    parser = build_parser()
    ns = parser.parse_args(argv)
    try:
        cases = parse_cases(ns.cases)
        node_selector = parse_node_selectors(ns.node_selector)
        namespace = validate_namespace_name(ns.namespace)
    except ValueError as exc:
        parser.error(str(exc))
    if ns.token_ttl < 1:
        parser.error("--token-ttl must be >= 1")
    if ns.token_wait <= ns.token_ttl:
        parser.error("--token-wait must be strictly greater than --token-ttl")
    if not ns.dry_run and "gcs" in cases and not ns.bucket.strip():
        parser.error("--bucket is required when running the 'gcs' case without --dry-run")
    return GateConfig(
        context=ns.context.strip(),
        namespace=namespace,
        bucket=ns.bucket.strip(),
        cases=cases,
        node_selector=node_selector,
        image=ns.image.strip(),
        service_account=ns.service_account.strip(),
        memory_limit=ns.memory_limit.strip(),
        hf_dataset=ns.hf_dataset.strip(),
        hf_split=ns.hf_split.strip(),
        token_ttl_seconds=ns.token_ttl,
        token_wait_seconds=ns.token_wait,
        capture_timeout=ns.capture_timeout,
        restore_timeout=ns.restore_timeout,
        output=pathlib.Path(ns.output),
        dry_run=bool(ns.dry_run),
        cleanup=bool(ns.cleanup),
    )


def main(argv: list[str] | None = None) -> int:
    cfg = parse_args(argv)
    rc, report = run_gate(cfg)
    print(json.dumps({"overall_status": report["overall_status"], "summary": report["summary"], "output": str(cfg.output)}))
    return rc


if __name__ == "__main__":
    sys.exit(main())
