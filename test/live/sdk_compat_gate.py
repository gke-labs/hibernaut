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

Runs up to 10 deterministic workloads (pre-restore op -> cross-node restore ->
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
  7. bigquery: google-cloud-bigquery insert_rows_json + query_and_wait against
     an in-cluster mock BigQuery REST v2 server with insertId deduplication.
  8. postgres: psycopg v3 connection against an in-cluster digest-pinned
     PostgreSQL 16 server, verifying pre/post rows across restore with reconnect.
  9. sqlite: SQLAlchemy + SQLite WAL-mode local database kept open across
     restore, verifying pre/post rows and PRAGMA integrity_check.
 10. ipython_kernel: jupyter-client + ipykernel over 127.0.0.1 ZeroMQ sockets,
     verifying the same kernel PID and in-memory state survive restore.

Reuses sanitization helpers from test/live/single_digest_gates.py so exported
JSON reports never retain private IPs, project IDs, cluster prefixes, or dashes.
"""

from __future__ import annotations

import argparse
import base64
from dataclasses import dataclass, replace as dataclass_replace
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
    "bigquery",
    "postgres",
    "sqlite",
    "ipython_kernel",
)

DEFAULT_IMAGE = "python:3.11-slim@sha256:0601b079dbe4641570f9a6f8094aa12f927dca72f81bf7419fb32fd40184dbcb"
DEFAULT_POSTGRES_IMAGE = "postgres:16-alpine@sha256:a21b89cba8b1d2fde2c32d6bf5b50d540ab370ac05e93dfc63ad36a8893341ae"
_IMAGE_DIGEST_RE = re.compile(r"@sha256:[0-9a-f]{64}$")
DEFAULT_MEMORY_LIMIT = "2Gi"
DEFAULT_MEMORY_REQUEST = "512Mi"
DEFAULT_CPU_REQUEST = "500m"
DEFAULT_CPU_LIMIT = "2"
DEFAULT_HF_DATASET = "stanfordnlp/sst2"
DEFAULT_HF_SPLIT = "validation"
DEFAULT_NAMESPACE = "hibernaut-sdk-compat"
OWNER_TOKEN_ANNOTATION = "sdk-compat-gate.testing.io/owner-token"
_OWNER_TOKEN_JSONPATH = (
    r'{.metadata.uid}{"\t"}{.metadata.annotations.sdk-compat-gate\.testing\.io/owner-token}'
)
_SERVER_ERROR_REASON_RE = re.compile(r"^Error from server \(([^()\r\n]+)\):", re.MULTILINE)
_AMBIGUOUS_CREATE_PROBE_ATTEMPTS = 3
_AMBIGUOUS_CREATE_PROBE_DELAY_S = 0.5
PROTECTED_NAMESPACES: frozenset[str] = frozenset(
    {"default", "kube-system", "kube-public", "kube-node-lease", "hibernaut-system"}
)
DEFAULT_TOKEN_TTL_SECONDS = 60
DEFAULT_TOKEN_WAIT_SECONDS = 65
DEFAULT_PROCEED_WAIT_SECONDS = 540
DEFAULT_BQ_IDLE_TIMEOUT_SECONDS = DEFAULT_PROCEED_WAIT_SECONDS + 120


def compute_bq_idle_timeout_seconds(restore_timeout: int) -> int:
    """Returns the BigQuery mock HTTP/1.1 idle timeout with margin past proceed_wait."""
    return max(restore_timeout + 120, 300) + 120

CASE_DESCRIPTIONS: dict[str, str] = {
    "gcs": "google-cloud-storage PUT/GET + SHA-256 verification before and after cross-node restore",
    "hf_streaming": "Hugging Face datasets streaming=True deterministic rows before and after cross-node restore",
    "grpc": "grpcio unary and server-streaming RPC against an in-cluster mock gRPC server",
    "otel": "OpenTelemetry OTLP/HTTP pre-restore and post-restore span export to an in-cluster mock collector",
    "wandb": "wandb offline logging across cross-node restore with sync to an in-cluster mock WANDB_BASE_URL",
    "token_refresh": "Short-lived OAuth2/STS token (expires_in=60s) refresh to distinct token T2 past expiry",
    "bigquery": "google-cloud-bigquery insert_rows_json and query_and_wait against an in-cluster mock REST v2 server",
    "postgres": "psycopg v3 pre/post-restore row persistence and reconnect against an in-cluster PostgreSQL 16 server",
    "sqlite": "SQLAlchemy + SQLite WAL-mode database persistence and PRAGMA integrity_check across cross-node restore",
    "ipython_kernel": "jupyter-client + ipykernel loopback ZeroMQ session preserving kernel PID and in-memory state",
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
    "bigquery": ("google-cloud-bigquery>=3.25.0,<4", "requests>=2.32.0,<3"),
    "postgres": ("psycopg[binary]>=3.2.0,<4",),
    "sqlite": ("sqlalchemy>=2.0.36,<3",),
    "ipython_kernel": ("ipykernel>=6.29.0,<8", "jupyter-client>=8.6.0,<10"),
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


_BQ_SCHEMA_FIELDS: tuple[dict[str, str], ...] = (
    {"name": "run_id", "type": "STRING", "mode": "NULLABLE"},
    {"name": "phase", "type": "STRING", "mode": "NULLABLE"},
    {"name": "marker", "type": "STRING", "mode": "NULLABLE"},
    {"name": "sha256", "type": "STRING", "mode": "NULLABLE"},
)


_BQ_EXPECTED_TABLE: tuple[str, str, str] = ("sdk-gate-project", "sdk_gate", "events")
_BQ_SELECT_TABLE_RE = re.compile(
    r"\A\s*SELECT\s+(?:\*|[A-Za-z_][A-Za-z0-9_]*(?:\s*,\s*[A-Za-z_][A-Za-z0-9_]*)*)"
    r"\s+FROM\s+(?:`([A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+){1,2})`|([A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+){1,2}))"
    r"\s*;?\s*\Z",
    re.IGNORECASE,
)


def _parse_bq_query_table(
    query: Any,
    project: str,
) -> tuple[tuple[str, str, str] | None, str]:
    """Validates a simple anchored SELECT query targeting _BQ_EXPECTED_TABLE."""
    if not isinstance(query, str) or not query.strip():
        return None, "empty_query"
    if any(tok in query for tok in ("--", "/*", "*/", "#")):
        return None, "invalid_query_table"
    match = _BQ_SELECT_TABLE_RE.match(query)
    if not match:
        return None, "invalid_query_table"
    ref = (match.group(1) or match.group(2) or "").strip()
    parts = ref.split(".")
    if len(parts) == 3 and all(parts):
        table_key = (parts[0], parts[1], parts[2])
    elif len(parts) == 2 and all(parts):
        table_key = (project, parts[0], parts[1])
    else:
        return None, "invalid_query_table"
    if table_key[0] != project:
        return None, "project_mismatch"
    if table_key != _BQ_EXPECTED_TABLE:
        return None, "unknown_table"
    return table_key, ""


class MockBigQueryServerState:
    """Minimal BigQuery REST v2 state for tabledata.insertAll and jobs.query."""

    def __init__(self) -> None:
        self.insert_calls = 0
        self.query_calls = 0
        self.rows: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        self.seen_insert_ids: set[tuple[tuple[str, str, str], str]] = set()
        self.raw_bodies: list[bytes] = []

    def handle_post(self, path: str, body: bytes) -> tuple[int, dict[str, Any]]:
        if body:
            self.raw_bodies.append(body)
        clean_path = path.split("?", 1)[0]
        parts = clean_path.strip("/").split("/")
        is_insert = (
            len(parts) == 9
            and parts[0:3] == ["bigquery", "v2", "projects"]
            and parts[4] == "datasets"
            and parts[6] == "tables"
            and parts[8] == "insertAll"
            and all(parts[i] for i in (3, 5, 7))
        )
        is_query = (
            len(parts) == 5
            and parts[0:3] == ["bigquery", "v2", "projects"]
            and parts[4] == "queries"
            and bool(parts[3])
        )
        if not is_insert and not is_query:
            return 404, {"error": "not_found"}
        try:
            req = json.loads(body.decode("utf-8")) if body else {}
        except ValueError:
            return 400, {"error": "invalid_json"}
        if not isinstance(req, dict):
            return 400, {"error": "invalid_json"}
        if is_insert:
            self.insert_calls += 1
            table_key = (parts[3], parts[5], parts[7])
            raw_rows = req.get("rows")
            if not isinstance(raw_rows, list):
                return 400, {"error": "invalid_rows"}
            bucket_rows = self.rows.setdefault(table_key, [])
            for item in raw_rows:
                if not isinstance(item, dict):
                    continue
                row_json = item.get("json")
                if not isinstance(row_json, dict):
                    continue
                insert_id = item.get("insertId")
                if isinstance(insert_id, str) and insert_id:
                    dedup_key = (table_key, insert_id)
                    if dedup_key in self.seen_insert_ids:
                        continue
                    self.seen_insert_ids.add(dedup_key)
                bucket_rows.append(dict(row_json))
            return 200, {"kind": "bigquery#tableDataInsertAllResponse", "insertErrors": []}
        project = parts[3]
        table_key, q_err = _parse_bq_query_table(req.get("query"), project)
        if q_err or table_key is None:
            return 400, {"error": q_err}
        self.query_calls += 1
        encoded_rows = [
            {"f": [{"v": None if row.get(f["name"]) is None else str(row.get(f["name"]))} for f in _BQ_SCHEMA_FIELDS]}
            for row in self.rows.get(table_key, [])
        ]
        return 200, {
            "kind": "bigquery#queryResponse",
            "jobReference": {"projectId": project, "jobId": f"sdk-bq-job-{self.query_calls}", "location": "US"},
            "queryId": f"sdk-bq-q-{self.query_calls}",
            "jobComplete": True,
            "schema": {"fields": [dict(f) for f in _BQ_SCHEMA_FIELDS]},
            "rows": encoded_rows,
            "totalRows": str(len(encoded_rows)),
            "totalBytesProcessed": "0",
            "cacheHit": False,
        }

    def status(self, markers: tuple[str, ...] = ()) -> dict[str, Any]:
        found = sorted(m for m in markers if any(m.encode("utf-8") in b for b in self.raw_bodies))
        return {
            "bq_inserts": self.insert_calls,
            "bq_queries": self.query_calls,
            "bq_row_count": sum(len(v) for v in self.rows.values()),
            "markers_found": found,
            "all_markers_found": bool(markers) and len(found) == len(markers),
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
    import re
    import secrets
    import sys
    import threading
    import time
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from urllib.parse import quote as url_quote

    MODE = sys.argv[1]
    PORT = int(sys.argv[2])
    TTL = int(os.environ.get("TOKEN_TTL_SECONDS", "60"))
    BQ_IDLE_TIMEOUT = max(1, int(os.environ.get("BQ_IDLE_TIMEOUT_SECONDS", "660")))
    LOCK = threading.Lock()
    BODIES = []
    UPLOADED_FILES = []
    COUNTS = {
        "requests": 0,
        "graphql": 0,
        "file_stream": 0,
        "uploads": 0,
        "upload_bytes": 0,
        "bq_inserts": 0,
        "bq_queries": 0,
    }
    TOKENS = {}
    BQ_ROWS = {}
    BQ_SEEN_INSERT_IDS = set()
    BQ_EXPECTED_TABLE = ("sdk-gate-project", "sdk_gate", "events")
    BQ_SELECT_TABLE_RE = re.compile(
        r"\\A\\s*SELECT\\s+(?:\\*|[A-Za-z_][A-Za-z0-9_]*(?:\\s*,\\s*[A-Za-z_][A-Za-z0-9_]*)*)"
        r"\\s+FROM\\s+(?:`([A-Za-z0-9_-]+(?:\\.[A-Za-z0-9_-]+){1,2})`|([A-Za-z0-9_-]+(?:\\.[A-Za-z0-9_-]+){1,2}))"
        r"\\s*;?\\s*\\Z",
        re.IGNORECASE,
    )
    BQ_SCHEMA_FIELDS = [
        {"name": "run_id", "type": "STRING", "mode": "NULLABLE"},
        {"name": "phase", "type": "STRING", "mode": "NULLABLE"},
        {"name": "marker", "type": "STRING", "mode": "NULLABLE"},
        {"name": "sha256", "type": "STRING", "mode": "NULLABLE"},
    ]
    SEQ = 0
    CONN_SEQ = 0

    def _parse_bq_query_table(query, project):
        if not isinstance(query, str) or not query.strip():
            return None, "empty_query"
        if any(tok in query for tok in ("--", "/*", "*/", "#")):
            return None, "invalid_query_table"
        match = BQ_SELECT_TABLE_RE.match(query)
        if not match:
            return None, "invalid_query_table"
        ref = (match.group(1) or match.group(2) or "").strip()
        parts = ref.split(".")
        if len(parts) == 3 and all(parts):
            table_key = (parts[0], parts[1], parts[2])
        elif len(parts) == 2 and all(parts):
            table_key = (project, parts[0], parts[1])
        else:
            return None, "invalid_query_table"
        if table_key[0] != project:
            return None, "project_mismatch"
        if table_key != BQ_EXPECTED_TABLE:
            return None, "unknown_table"
        return table_key, ""

    def _handle_bigquery_post(path, body):
        global SEQ
        clean_path = path.split("?", 1)[0]
        parts = clean_path.strip("/").split("/")
        is_insert = (
            len(parts) == 9
            and parts[0:3] == ["bigquery", "v2", "projects"]
            and parts[4] == "datasets"
            and parts[6] == "tables"
            and parts[8] == "insertAll"
            and all(parts[i] for i in (3, 5, 7))
        )
        is_query = (
            len(parts) == 5
            and parts[0:3] == ["bigquery", "v2", "projects"]
            and parts[4] == "queries"
            and bool(parts[3])
        )
        if not is_insert and not is_query:
            return 404, {"error": "not_found"}
        try:
            req = json.loads(body.decode("utf-8")) if body else {}
        except ValueError:
            return 400, {"error": "invalid_json"}
        if not isinstance(req, dict):
            return 400, {"error": "invalid_json"}
        if is_insert:
            COUNTS["bq_inserts"] += 1
            table_key = (parts[3], parts[5], parts[7])
            raw_rows = req.get("rows")
            if not isinstance(raw_rows, list):
                return 400, {"error": "invalid_rows"}
            bucket_rows = BQ_ROWS.setdefault(table_key, [])
            for item in raw_rows:
                if not isinstance(item, dict):
                    continue
                row_json = item.get("json")
                if not isinstance(row_json, dict):
                    continue
                insert_id = item.get("insertId")
                if isinstance(insert_id, str) and insert_id:
                    dedup_key = (table_key, insert_id)
                    if dedup_key in BQ_SEEN_INSERT_IDS:
                        continue
                    BQ_SEEN_INSERT_IDS.add(dedup_key)
                bucket_rows.append(dict(row_json))
            return 200, {"kind": "bigquery#tableDataInsertAllResponse", "insertErrors": []}
        project = parts[3]
        table_key, q_err = _parse_bq_query_table(req.get("query"), project)
        if q_err or table_key is None:
            return 400, {"error": q_err}
        COUNTS["bq_queries"] += 1
        SEQ += 1
        encoded_rows = [
            {"f": [{"v": None if row.get(f["name"]) is None else str(row.get(f["name"]))} for f in BQ_SCHEMA_FIELDS]}
            for row in BQ_ROWS.get(table_key, [])
        ]
        return 200, {
            "kind": "bigquery#queryResponse",
            "jobReference": {"projectId": project, "jobId": f"sdk-bq-job-{SEQ}", "location": "US"},
            "queryId": f"sdk-bq-q-{SEQ}",
            "jobComplete": True,
            "schema": {"fields": BQ_SCHEMA_FIELDS},
            "rows": encoded_rows,
            "totalRows": str(len(encoded_rows)),
            "totalBytesProcessed": "0",
            "cacheHit": False,
        }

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
        def setup(self):
            global CONN_SEQ
            super().setup()
            with LOCK:
                CONN_SEQ += 1
                self._conn_id = str(CONN_SEQ)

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
            self.send_header("X-Mock-Conn-Id", getattr(self, "_conn_id", "0"))
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            try:
                self._read_body()
            except ValueError:
                self.close_connection = True
                self._send_json(400, {"error": "invalid_request_body"}, extra_headers={"Connection": "close"})
                return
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
                    if MODE == "bigquery":
                        resp["bq_row_count"] = sum(len(v) for v in BQ_ROWS.values())
                        resp["bq_idle_timeout_seconds"] = BQ_IDLE_TIMEOUT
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
                self.close_connection = True
                self._send_json(400, {"error": "invalid_request_body"}, extra_headers={"Connection": "close"})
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
                elif MODE == "bigquery":
                    status_code, resp_payload = _handle_bigquery_post(self.path, body)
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
                self.close_connection = True
                self._send_json(400, {"error": "invalid_request_body"}, extra_headers={"Connection": "close"})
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

    if MODE == "bigquery":
        # Keep HTTP/1.1 connections alive past capture/restore so pooled sockets are exercised.
        Handler.protocol_version = "HTTP/1.1"
        Handler.timeout = BQ_IDLE_TIMEOUT
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    srv.daemon_threads = True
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
    if case == "bigquery":
        return textwrap.dedent(
            """\
            import hashlib, os, time
            import requests
            from google.api_core.client_options import ClientOptions
            from google.auth.credentials import AnonymousCredentials
            from google.cloud import bigquery

            endpoint = os.environ["BIGQUERY_ENDPOINT"]
            status_url = os.environ["BIGQUERY_STATUS_URL"]
            run_id = os.environ["RUN_ID"]
            project = "sdk-gate-project"
            table_id = f"{project}.sdk_gate.events"
            query_sql = f"SELECT run_id, phase, marker, sha256 FROM `{table_id}`"
            pre_marker = f"bq-pre-{run_id}"
            post_marker = f"bq-post-{run_id}"
            pre_sha = hashlib.sha256(pre_marker.encode("utf-8")).hexdigest()
            post_sha = hashlib.sha256(post_marker.encode("utf-8")).hexdigest()

            conn_ids = []

            def _record_conn_id(resp, *args, **kwargs):
                cid = resp.headers.get("X-Mock-Conn-Id")
                if cid:
                    conn_ids.append(str(cid))

            def make_client():
                cli = bigquery.Client(
                    project=project,
                    credentials=AnonymousCredentials(),
                    client_options=ClientOptions(api_endpoint=endpoint),
                )
                http_sess = getattr(cli, "_http", None)
                hooks = getattr(http_sess, "hooks", None)
                if isinstance(hooks, dict) and isinstance(hooks.get("response"), list):
                    hooks["response"].append(_record_conn_id)
                return cli

            def fetch_rows(cli):
                it = cli.query_and_wait(query_sql, api_timeout=10, retry=None, job_retry=None)
                return [
                    (row["phase"], row["marker"], row["sha256"])
                    for row in it
                    if row["run_id"] == run_id
                ]

            client = make_client()
            try:
                pre_errs = client.insert_rows_json(
                    table_id,
                    [{"run_id": run_id, "phase": "pre", "marker": pre_marker, "sha256": pre_sha}],
                    row_ids=[f"{run_id}-pre"],
                    retry=None,
                    timeout=10,
                )
                assert not pre_errs, f"pre insert_rows_json errors: {pre_errs}"
                pre_rows = fetch_rows(client)
                assert pre_rows == [("pre", pre_marker, pre_sha)], f"unexpected pre rows: {pre_rows}"
                pre_conn_id = conn_ids[-1] if conn_ids else "unknown"
                print(f"PRE_OK rows=1 sha={pre_sha} conn_id={pre_conn_id}", flush=True)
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
                last = None
                for attempt in range(1, 6):
                    try:
                        if client is None:
                            client = make_client()
                            fresh_client = True
                        post_errs = client.insert_rows_json(
                            table_id,
                            [{"run_id": run_id, "phase": "post", "marker": post_marker, "sha256": post_sha}],
                            row_ids=[f"{run_id}-post"],
                            retry=None,
                            timeout=10,
                        )
                        assert not post_errs, f"post insert_rows_json errors: {post_errs}"
                        got = sorted(fetch_rows(client))
                        want = sorted([("pre", pre_marker, pre_sha), ("post", post_marker, post_sha)])
                        assert got == want, f"unexpected post rows: {got}"
                        resp = requests.get(f"{status_url}?markers={pre_marker},{post_marker}", timeout=10)
                        resp.raise_for_status()
                        st = resp.json()
                        assert st.get("all_markers_found"), f"missing markers in status: {st}"
                        assert st.get("bq_inserts", 0) >= 2 and st.get("bq_queries", 0) >= 2, f"bad counts: {st}"
                        post_conn_id = conn_ids[-1] if conn_ids else "unknown"
                        print(
                            f"POST_OK rows={len(got)} sha={post_sha} "
                            f"inserts={st['bq_inserts']} queries={st['bq_queries']} "
                            f"fresh_client={str(fresh_client).lower()} "
                            f"pre_conn_id={pre_conn_id} post_conn_id={post_conn_id}",
                            flush=True,
                        )
                        last = None
                        break
                    except Exception as exc:
                        last = exc
                        print(f"RETRY attempt={attempt} err={exc}", flush=True)
                        if client is not None:
                            try:
                                client.close()
                            except Exception:
                                pass
                            client = None
                        time.sleep(attempt)
                if last is not None:
                    raise last
            finally:
                if client is not None:
                    try:
                        client.close()
                    except Exception:
                        pass
            """
        )
    if case == "postgres":
        return textwrap.dedent(
            """\
            import hashlib, os, time
            import psycopg
            from psycopg import sql

            host = os.environ["POSTGRES_HOST"]
            port = int(os.environ["POSTGRES_PORT"])
            dbname = os.environ["POSTGRES_DB"]
            user = os.environ["POSTGRES_USER"]
            password = os.environ["POSTGRES_PASSWORD"]
            run_id = os.environ["RUN_ID"]
            table_id = sql.Identifier(f"sdk_gate_{run_id}")
            pre_marker = f"pg-pre-{run_id}"
            post_marker = f"pg-post-{run_id}"
            pre_sha = hashlib.sha256(pre_marker.encode("utf-8")).hexdigest()
            post_sha = hashlib.sha256(post_marker.encode("utf-8")).hexdigest()

            def open_conn():
                return psycopg.connect(
                    host=host,
                    port=port,
                    dbname=dbname,
                    user=user,
                    password=password,
                    connect_timeout=10,
                    autocommit=True,
                    sslmode="disable",
                    keepalives=1,
                    keepalives_idle=5,
                    keepalives_interval=2,
                    keepalives_count=2,
                    tcp_user_timeout=10000,
                    options="-c statement_timeout=10000",
                )

            create_sql = sql.SQL(
                "CREATE TABLE IF NOT EXISTS {} ("
                "phase TEXT PRIMARY KEY, marker TEXT NOT NULL, sha256 TEXT NOT NULL)"
            ).format(table_id)
            insert_sql = sql.SQL(
                "INSERT INTO {} (phase, marker, sha256) VALUES (%s, %s, %s) ON CONFLICT (phase) DO NOTHING"
            ).format(table_id)
            select_sql = sql.SQL("SELECT phase, marker, sha256 FROM {} ORDER BY phase").format(table_id)
            drop_sql = sql.SQL("DROP TABLE IF EXISTS {}").format(table_id)

            conn = open_conn()
            table_created = False
            try:
                conn.execute(create_sql)
                table_created = True
                conn.execute(insert_sql, ("pre", pre_marker, pre_sha))
                pre_rows = conn.execute(select_sql).fetchall()
                assert pre_rows == [("pre", pre_marker, pre_sha)], f"unexpected pre rows: {pre_rows}"
                print(f"PRE_OK rows=1 sha={pre_sha}", flush=True)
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
                last = None
                for attempt in range(1, 6):
                    try:
                        if conn is None:
                            conn = open_conn()
                            fresh_client = True
                        conn.execute(insert_sql, ("post", post_marker, post_sha))
                        got = conn.execute(select_sql).fetchall()
                        want = [("post", post_marker, post_sha), ("pre", pre_marker, pre_sha)]
                        assert got == want, f"unexpected post rows: {got}"
                        print(
                            f"POST_OK rows={len(got)} sha={post_sha} fresh_client={str(fresh_client).lower()}",
                            flush=True,
                        )
                        last = None
                        break
                    except Exception as exc:
                        last = exc
                        print(f"RETRY attempt={attempt} err={exc}", flush=True)
                        if conn is not None:
                            try:
                                conn.close()
                            except Exception:
                                pass
                            conn = None
                        time.sleep(attempt)
                if last is not None:
                    raise last
            finally:
                if table_created:
                    try:
                        if conn is None or conn.closed:
                            conn = open_conn()
                        conn.execute(drop_sql)
                    except Exception as exc:
                        print(f"CLEANUP_WARN table=sdk_gate_{run_id} err={exc}", flush=True)
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass
            """
        )
    if case == "sqlite":
        return textwrap.dedent(
            """\
            import hashlib, os, pathlib, shutil, time
            from sqlalchemy import create_engine, text

            run_id = os.environ["RUN_ID"]
            db_dir = pathlib.Path("/tmp/sdk-gate-sqlite")
            db_dir.mkdir(parents=True, exist_ok=True)
            db_path = db_dir / "state.db"
            db_url = "sqlite:////tmp/sdk-gate-sqlite/state.db"
            pre_marker = f"sqlite-pre-{run_id}"
            post_marker = f"sqlite-post-{run_id}"
            pre_sha = hashlib.sha256(pre_marker.encode("utf-8")).hexdigest()
            post_sha = hashlib.sha256(post_marker.encode("utf-8")).hexdigest()

            def open_db():
                eng = create_engine(db_url, connect_args={"timeout": 10})
                cn = None
                try:
                    cn = eng.connect()
                    mode = str(cn.execute(text("PRAGMA journal_mode=WAL")).scalar_one()).lower()
                    assert mode == "wal", f"expected WAL journal_mode, got {mode!r}"
                    cn.execute(text("PRAGMA synchronous=FULL"))
                    cn.commit()
                    return eng, cn
                except BaseException:
                    if cn is not None:
                        try:
                            cn.close()
                        except Exception:
                            pass
                    try:
                        eng.dispose()
                    except Exception:
                        pass
                    raise

            engine, conn = open_db()
            try:
                conn.execute(
                    text(
                        "CREATE TABLE IF NOT EXISTS sdk_gate_events ("
                        "phase TEXT PRIMARY KEY, marker TEXT NOT NULL, sha256 TEXT NOT NULL)"
                    )
                )
                conn.execute(
                    text("INSERT OR IGNORE INTO sdk_gate_events (phase, marker, sha256) VALUES (:p, :m, :s)"),
                    {"p": "pre", "m": pre_marker, "s": pre_sha},
                )
                conn.commit()
                pre_rows = [
                    tuple(r)
                    for r in conn.execute(text("SELECT phase, marker, sha256 FROM sdk_gate_events ORDER BY phase")).all()
                ]
                assert pre_rows == [("pre", pre_marker, pre_sha)], f"unexpected pre rows: {pre_rows}"
                assert db_path.is_file(), f"missing sqlite db file {db_path}"
                print(f"PRE_OK rows=1 mode=wal sha={pre_sha}", flush=True)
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
                last = None
                for attempt in range(1, 6):
                    try:
                        if conn is None or engine is None:
                            engine, conn = open_db()
                            fresh_client = True
                        conn.execute(
                            text("INSERT OR IGNORE INTO sdk_gate_events (phase, marker, sha256) VALUES (:p, :m, :s)"),
                            {"p": "post", "m": post_marker, "s": post_sha},
                        )
                        conn.commit()
                        got = [
                            tuple(r)
                            for r in conn.execute(
                                text("SELECT phase, marker, sha256 FROM sdk_gate_events ORDER BY phase")
                            ).all()
                        ]
                        want = [("post", post_marker, post_sha), ("pre", pre_marker, pre_sha)]
                        assert got == want, f"unexpected post rows: {got}"
                        mode = str(conn.execute(text("PRAGMA journal_mode")).scalar_one()).lower()
                        assert mode == "wal", f"expected WAL mode post-restore, got {mode!r}"
                        integrity = str(conn.execute(text("PRAGMA integrity_check")).scalar_one()).lower()
                        assert integrity == "ok", f"sqlite integrity_check failed: {integrity!r}"
                        print(
                            f"POST_OK rows={len(got)} mode={mode} integrity={integrity} "
                            f"sha={post_sha} fresh_client={str(fresh_client).lower()}",
                            flush=True,
                        )
                        last = None
                        break
                    except Exception as exc:
                        last = exc
                        print(f"RETRY attempt={attempt} err={exc}", flush=True)
                        if conn is not None:
                            try:
                                conn.close()
                            except Exception:
                                pass
                            conn = None
                        if engine is not None:
                            try:
                                engine.dispose()
                            except Exception:
                                pass
                            engine = None
                        time.sleep(attempt)
                if last is not None:
                    raise last
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass
                if engine is not None:
                    try:
                        engine.dispose()
                    except Exception:
                        pass
                shutil.rmtree(db_dir, ignore_errors=True)
            """
        )
    if case == "ipython_kernel":
        return textwrap.dedent(
            """\
            import hashlib, json, os, pathlib, shutil, time
            from jupyter_client import KernelManager

            run_id = os.environ["RUN_ID"]
            work_dir = pathlib.Path("/tmp/sdk-gate-ipython") / run_id
            runtime_dir = work_dir / "runtime"
            ipython_dir = work_dir / "ipython"
            runtime_dir.mkdir(parents=True, exist_ok=True)
            ipython_dir.mkdir(parents=True, exist_ok=True)
            os.environ["JUPYTER_RUNTIME_DIR"] = str(runtime_dir)
            os.environ["IPYTHONDIR"] = str(ipython_dir)
            os.environ["JUPYTER_PLATFORM_DIRS"] = "1"

            pre_sha = hashlib.sha256(f"ipy-pre-{run_id}".encode("utf-8")).hexdigest()
            post_sha = hashlib.sha256(f"ipy-post-{run_id}".encode("utf-8")).hexdigest()

            def open_client(manager, timeout_s=30):
                cli = manager.client()
                try:
                    cli.start_channels()
                    cli.wait_for_ready(timeout=timeout_s)
                    return cli
                except BaseException:
                    try:
                        cli.stop_channels()
                    except Exception:
                        pass
                    raise

            def run_cell(cli, code, timeout_s=30):
                chunks = []
                def on_output(msg):
                    if msg.get("msg_type") == "stream" and (msg.get("content") or {}).get("name") == "stdout":
                        chunks.append(str(msg["content"].get("text", "")))
                reply = cli.execute_interactive(code, output_hook=on_output, timeout=timeout_s)
                status = (reply.get("content") or {}).get("status")
                assert status == "ok", f"kernel execution failed: {reply.get('content')}"
                lines = [ln.strip() for ln in "".join(chunks).splitlines() if ln.strip()]
                assert lines, "kernel produced no stdout"
                return json.loads(lines[-1])

            km = KernelManager(kernel_name="python3", ip="127.0.0.1")
            kc = None
            try:
                km.start_kernel()
                kc = open_client(km, timeout_s=30)
                pre_code = (
                    "import json, os\\n"
                    f"state = {{'run_id': {run_id!r}, 'counter': 1, 'pre_sha': {pre_sha!r}, 'post_done': False}}\\n"
                    "print(json.dumps({'pid': os.getpid(), 'counter': state['counter'], 'pre_sha': state['pre_sha']}))\\n"
                )
                pre_res = run_cell(kc, pre_code)
                kernel_pid = int(pre_res["pid"])
                assert kernel_pid > 0 and kernel_pid != os.getpid(), f"unexpected kernel pid: {kernel_pid}"
                assert pre_res["counter"] == 1 and pre_res["pre_sha"] == pre_sha, f"bad pre state: {pre_res}"
                print(f"PRE_OK kernel_pid={kernel_pid} sha={pre_sha}", flush=True)
                print("READY_FOR_CAPTURE", flush=True)

                proceed_wait = int(os.environ.get("PROCEED_WAIT_SECONDS", "540"))
                deadline = time.time() + proceed_wait
                while time.time() < deadline:
                    if os.path.exists("/tmp/sdk_gate_proceed"):
                        break
                    time.sleep(1)
                if not os.path.exists("/tmp/sdk_gate_proceed"):
                    raise SystemExit(f"timed out waiting {proceed_wait}s for /tmp/sdk_gate_proceed")

                post_code = (
                    "if not state.get('post_done'):\\n"
                    "    state['counter'] += 1\\n"
                    f"    state['post_sha'] = {post_sha!r}\\n"
                    "    state['post_done'] = True\\n"
                    "print(json.dumps({'pid': os.getpid(), 'run_id': state['run_id'], "
                    "'counter': state['counter'], 'pre_sha': state['pre_sha'], 'post_sha': state['post_sha']}))\\n"
                )
                fresh_client = False
                last = None
                for attempt in range(1, 6):
                    try:
                        if kc is None:
                            kc = open_client(km, timeout_s=15)
                            fresh_client = True
                        post_res = run_cell(kc, post_code, timeout_s=20)
                        assert int(post_res["pid"]) == kernel_pid, (
                            f"kernel pid changed across restore: {post_res['pid']} != {kernel_pid}"
                        )
                        assert post_res["run_id"] == run_id, f"run_id mismatch: {post_res}"
                        assert post_res["counter"] == 2, f"counter mismatch: {post_res}"
                        assert post_res["pre_sha"] == pre_sha and post_res["post_sha"] == post_sha, (
                            f"digest mismatch: {post_res}"
                        )
                        print(
                            f"POST_OK kernel_pid={kernel_pid} counter=2 sha={post_sha} "
                            f"fresh_client={str(fresh_client).lower()}",
                            flush=True,
                        )
                        last = None
                        break
                    except Exception as exc:
                        last = exc
                        print(f"RETRY attempt={attempt} err={exc}", flush=True)
                        if kc is not None:
                            try:
                                kc.stop_channels()
                            except Exception:
                                pass
                            kc = None
                        time.sleep(attempt)
                if last is not None:
                    raise last
            finally:
                if kc is not None:
                    try:
                        kc.stop_channels()
                    except Exception:
                        pass
                try:
                    km.shutdown_kernel(now=True)
                except Exception:
                    pass
                shutil.rmtree(work_dir, ignore_errors=True)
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


def _mock_resource_name(base: str, run_id: str) -> str:
    """Returns a run-scoped Kubernetes resource name (<= 63 chars) when run_id is set."""
    suffix = run_id.strip()
    if not suffix:
        return base
    return f"{base}-{suffix}"[:63].rstrip("-")


def _stamp_owner_token(obj: dict[str, Any], owner_token: str) -> None:
    if not owner_token:
        return
    meta = obj.setdefault("metadata", {})
    anns = meta.setdefault("annotations", {})
    anns[OWNER_TOKEN_ANNOTATION] = owner_token


def build_mock_service_manifests(
    namespace: str,
    image: str,
    token_ttl_seconds: int = DEFAULT_TOKEN_TTL_SECONDS,
    postgres_image: str = DEFAULT_POSTGRES_IMAGE,
    run_id: str = "",
    postgres_password: str | None = None,
    bq_idle_timeout_seconds: int = DEFAULT_BQ_IDLE_TIMEOUT_SECONDS,
    owner_token: str = "",
) -> dict[str, list[dict[str, Any]]]:
    """Builds Pod + Service (and Postgres Secret) manifests for the in-cluster mock backends."""
    specs = {
        "grpc": ("sdk-grpc-srv", 50051, ("grpcio>=1.68.0,<2",), _MOCK_GRPC_SERVER_SCRIPT, ()),
        "otel": ("sdk-otel-collector", 4318, (), _MOCK_HTTP_SERVICES_SCRIPT, ("otel", "4318")),
        "wandb": ("sdk-wandb-mock", 8080, (), _MOCK_HTTP_SERVICES_SCRIPT, ("wandb", "8080")),
        "token_refresh": ("sdk-token-mock", 8081, (), _MOCK_HTTP_SERVICES_SCRIPT, ("token", "8081")),
        "bigquery": ("sdk-bigquery-mock", 8082, (), _MOCK_HTTP_SERVICES_SCRIPT, ("bigquery", "8082")),
    }
    manifests: dict[str, list[dict[str, Any]]] = {}
    for case, (base_name, port, pkgs, script, extra_args) in specs.items():
        name = _mock_resource_name(base_name, run_id)
        selector = {"app": name}
        if run_id.strip():
            selector["hibernaut-sdk-gate-run"] = run_id.strip()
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
                "labels": {**selector, "hibernaut-sdk-gate-role": "mock"},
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
                        "securityContext": {"allowPrivilegeEscalation": False},
                        "resources": {
                            "requests": {"cpu": "100m", "memory": "256Mi"},
                            "limits": {"cpu": "1", "memory": "1Gi"},
                        },
                    }
                ],
            },
        }
        if case == "bigquery":
            pod["spec"]["containers"][0]["env"].append(
                {"name": "BQ_IDLE_TIMEOUT_SECONDS", "value": str(bq_idle_timeout_seconds)}
            )
        pod["spec"]["containers"][0]["env"].append({"name": "MOCK_SCRIPT", "value": script})
        svc = {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": name, "namespace": namespace, "labels": dict(selector)},
            "spec": {
                "selector": dict(selector),
                "ports": [{"name": "http" if port != 50051 else "grpc", "port": port, "targetPort": port}],
            },
        }
        manifests[case] = [pod, svc]

    pg_name = _mock_resource_name("sdk-postgres-srv", run_id)
    pg_secret_name = _mock_resource_name("sdk-postgres-auth", run_id)
    pg_selector = {"app": pg_name}
    if run_id.strip():
        pg_selector["hibernaut-sdk-gate-run"] = run_id.strip()
    pg_pw = postgres_password if postgres_password else secrets.token_urlsafe(24)
    pg_secret = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {
            "name": pg_secret_name,
            "namespace": namespace,
            "labels": {**pg_selector, "hibernaut-sdk-gate-role": "mock"},
        },
        "type": "Opaque",
        "stringData": {"POSTGRES_PASSWORD": pg_pw},
    }
    pg_ready_cmd = (
        "docker-entrypoint.sh postgres & pid=$!; "
        "trap 'kill -TERM \"$pid\" 2>/dev/null || true' TERM INT; "
        "until pg_isready -h 127.0.0.1 -p 5432 -U sdkgate -d sdkgate >/dev/null 2>&1; do "
        "kill -0 \"$pid\"; sleep 1; done; "
        "echo MOCK_POSTGRES_READY; wait \"$pid\""
    )
    pg_pod = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": pg_name,
            "namespace": namespace,
            "labels": {**pg_selector, "hibernaut-sdk-gate-role": "mock"},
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
                    "image": postgres_image,
                    "env": [
                        {"name": "POSTGRES_USER", "value": "sdkgate"},
                        {"name": "POSTGRES_DB", "value": "sdkgate"},
                        {
                            "name": "POSTGRES_PASSWORD",
                            "valueFrom": {"secretKeyRef": {"name": pg_secret_name, "key": "POSTGRES_PASSWORD"}},
                        },
                    ],
                    "command": ["sh", "-eu", "-c"],
                    "args": [pg_ready_cmd],
                    "ports": [{"containerPort": 5432}],
                    "securityContext": {"allowPrivilegeEscalation": False},
                    "resources": {
                        "requests": {"cpu": "100m", "memory": "256Mi"},
                        "limits": {"cpu": "1", "memory": "1Gi"},
                    },
                }
            ],
        },
    }
    pg_svc = {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {"name": pg_name, "namespace": namespace, "labels": dict(pg_selector)},
        "spec": {
            "selector": dict(pg_selector),
            "ports": [{"name": "postgres", "port": 5432, "targetPort": 5432}],
        },
    }
    manifests["postgres"] = [pg_secret, pg_pod, pg_svc]
    if owner_token:
        for objs in manifests.values():
            for obj in objs:
                _stamp_owner_token(obj, owner_token)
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
    owner_token: str = "",
) -> dict[str, Any]:
    """Builds a single-node opted-in batch/v1 Job manifest for one SDK case."""
    job_name = f"sdk-{case.replace('_', '-')}-{run_id}"[:63].rstrip("-")
    pkgs = " ".join(shlex.quote(p) for p in CASE_PIP_PACKAGES[case])
    grpc_name = _mock_resource_name("sdk-grpc-srv", run_id)
    otel_name = _mock_resource_name("sdk-otel-collector", run_id)
    wandb_name = _mock_resource_name("sdk-wandb-mock", run_id)
    token_name = _mock_resource_name("sdk-token-mock", run_id)
    bq_name = _mock_resource_name("sdk-bigquery-mock", run_id)
    pg_name = _mock_resource_name("sdk-postgres-srv", run_id)
    env: list[dict[str, Any]] = [
        {"name": "RUN_ID", "value": run_id},
        {"name": "GCS_BUCKET", "value": bucket},
        {"name": "HF_DATASET", "value": hf_dataset},
        {"name": "HF_SPLIT", "value": hf_split},
        {"name": "GRPC_TARGET", "value": f"{grpc_name}.{namespace}.svc.cluster.local:50051"},
        {"name": "OTEL_ENDPOINT", "value": f"http://{otel_name}.{namespace}.svc.cluster.local:4318/v1/traces"},
        {"name": "OTEL_STATUS_URL", "value": f"http://{otel_name}.{namespace}.svc.cluster.local:4318/status"},
        {"name": "WANDB_BASE_URL", "value": f"http://{wandb_name}.{namespace}.svc.cluster.local:8080"},
        {"name": "WANDB_STATUS_URL", "value": f"http://{wandb_name}.{namespace}.svc.cluster.local:8080/status"},
        {"name": "TOKEN_BASE_URL", "value": f"http://{token_name}.{namespace}.svc.cluster.local:8081"},
        {"name": "BIGQUERY_ENDPOINT", "value": f"http://{bq_name}.{namespace}.svc.cluster.local:8082"},
        {"name": "BIGQUERY_STATUS_URL", "value": f"http://{bq_name}.{namespace}.svc.cluster.local:8082/status"},
        {"name": "POSTGRES_HOST", "value": f"{pg_name}.{namespace}.svc.cluster.local"},
        {"name": "POSTGRES_PORT", "value": "5432"},
        {"name": "POSTGRES_DB", "value": "sdkgate"},
        {"name": "POSTGRES_USER", "value": "sdkgate"},
        {"name": "TOKEN_WAIT_SECONDS", "value": str(token_wait_seconds)},
        {"name": "PROCEED_WAIT_SECONDS", "value": str(proceed_wait_seconds)},
        {"name": "CLIENT_SCRIPT", "value": _workload_script(case)},
        {"name": "POD_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}},
    ]
    if case == "postgres":
        env.append({
            "name": "POSTGRES_PASSWORD",
            "valueFrom": {
                "secretKeyRef": {
                    "name": _mock_resource_name("sdk-postgres-auth", run_id),
                    "key": "POSTGRES_PASSWORD",
                }
            },
        })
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
    job_meta: dict[str, Any] = {
        "name": job_name,
        "namespace": namespace,
        "labels": {"hibernaut.gke.io/enabled": "true", "hibernaut-sdk-gate-case": case},
    }
    if owner_token:
        job_meta["annotations"] = {OWNER_TOKEN_ANNOTATION: owner_token}
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": job_meta,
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


def _is_valid_image_digest(image_id: Any) -> bool:
    return isinstance(image_id, str) and bool(_IMAGE_DIGEST_RE.search(image_id.strip()))


def build_report(
    context: str,
    namespace: str,
    cases: list[str],
    results: list[dict[str, Any]],
    dry_run: bool,
    run_id: str,
    setup_error: str = "",
    cleanup_errors: list[str] | None = None,
    images: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Constructs the canonical sanitized-ready gate report."""
    executed_count = sum(1 for r in results if r.get("executed") is True)
    passed_count = sum(1 for r in results if r.get("executed") is True and r.get("passed") is True)
    failed_count = sum(1 for r in results if r.get("executed") is True and r.get("passed") is not True)
    clean_errs = [str(e) for e in (cleanup_errors or []) if str(e)]
    digest_errors: list[str] = []
    digest_diffs: list[dict[str, str]] = []
    if not dry_run:
        resolved = (images or {}).get("resolved_image_ids")
        resolved_map = resolved if isinstance(resolved, dict) else {}
        by_case = {str(r.get("case") or ""): r for r in results if isinstance(r, dict)}
        seen_client_ids: dict[str, str] = {}
        for case in cases:
            rec = by_case.get(case)
            pre_id = str((rec or {}).get("pre_image_id") or "").strip()
            post_id = str((rec or {}).get("post_image_id") or "").strip()
            pre_ok = _is_valid_image_digest(pre_id)
            post_ok = _is_valid_image_digest(post_id)
            if not pre_ok:
                digest_errors.append(f"case {case}: missing or invalid pre_image_id digest")
            if not post_ok:
                digest_errors.append(f"case {case}: missing or invalid post_image_id digest")
            if pre_ok and post_ok and pre_id != post_id:
                digest_diffs.append({
                    "case": case,
                    "scope": "pre_vs_post",
                    "pre_image_id": pre_id,
                    "post_image_id": post_id,
                })
            if pre_ok:
                seen_client_ids[case] = pre_id
        if len(set(seen_client_ids.values())) > 1:
            first_case, first_id = next(iter(seen_client_ids.items()))
            for case, cid in seen_client_ids.items():
                if cid != first_id:
                    digest_diffs.append({
                        "case": case,
                        "scope": "across_cases",
                        "baseline_case": first_case,
                        "baseline_image_id": first_id,
                        "pre_image_id": cid,
                    })
        if "postgres" in cases:
            pg_id = str(resolved_map.get("postgres_image") or "").strip()
            if not _is_valid_image_digest(pg_id):
                digest_errors.append("postgres mock: missing or invalid resolved postgres_image digest")
    if dry_run:
        overall = "NOT_RUN"
    elif (
        not setup_error
        and not clean_errs
        and not digest_errors
        and executed_count == len(cases)
        and failed_count == 0
        and len(cases) > 0
    ):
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
    if images:
        report["images"] = dict(images)
    if setup_error:
        report["setup_error"] = setup_error
    if clean_errs:
        report["cleanup_errors"] = clean_errs
    if digest_errors:
        report["image_digest_errors"] = digest_errors
    if digest_diffs:
        report["image_digest_diffs"] = digest_diffs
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
    postgres_image: str = DEFAULT_POSTGRES_IMAGE
    allow_unpinned_override: bool = False
    namespace_explicit: bool = True


@dataclass
class _OwnedResource:
    kind: str
    name: str
    uid: str = ""
    owner_token: str = ""
    cleaned: bool = False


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

    def create_obj(self, obj: dict[str, Any]) -> dict[str, Any]:
        """Creates an object strictly via kubectl create and requires a non-empty metadata.uid."""
        kind = str(obj.get("kind") or "object").lower()
        name = str((obj.get("metadata") or {}).get("name") or "")
        res = self.run(["create", "-f", "-", "-o", "json"], stdin_text=json.dumps(obj))
        parsed: dict[str, Any] = {}
        if res.stdout and res.stdout.strip():
            loaded = json.loads(res.stdout)
            if isinstance(loaded, dict):
                parsed = loaded
        uid = str((parsed.get("metadata") or {}).get("uid") or "").strip()
        if not uid:
            raise RuntimeError(f"kubectl create for {kind}/{name} returned empty metadata.uid")
        return parsed

    def delete_with_uid(
        self,
        api_path: str,
        uid: str,
        *,
        propagation_policy: str | None = None,
        timeout: int | None = None,
    ) -> subprocess.CompletedProcess[str]:
        """Deletes a resource via raw DELETE with DeleteOptions.preconditions.uid."""
        clean_uid = uid.strip() if isinstance(uid, str) else ""
        if not clean_uid:
            raise ValueError(f"Refusing to delete {api_path} without a non-empty metadata.uid")
        body: dict[str, Any] = {
            "apiVersion": "v1",
            "kind": "DeleteOptions",
            "preconditions": {"uid": clean_uid},
        }
        if propagation_policy:
            body["propagationPolicy"] = propagation_policy
        return self.run(
            ["delete", "--raw", api_path, "-f", "-"],
            stdin_text=json.dumps(body),
            check=False,
            timeout=timeout,
        )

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


def _matches_k8s_server_reason(text: str, reason: str, expected_code: int) -> bool:
    """Matches an anchored kubectl server error reason or a parsed Kubernetes JSON Status."""
    raw = text or ""
    reasons = _SERVER_ERROR_REASON_RE.findall(raw)
    if reasons:
        return all(r == reason for r in reasons)
    stripped = raw.strip()
    if not stripped.startswith("{"):
        return False
    try:
        payload = json.loads(stripped)
    except ValueError:
        return False
    if not isinstance(payload, dict) or payload.get("reason") != reason:
        return False
    if payload.get("kind") is not None and payload.get("kind") != "Status":
        return False
    if payload.get("status") is not None and payload.get("status") != "Failure":
        return False
    code = payload.get("code")
    if code is not None and (type(code) is not int or code != expected_code):
        return False
    return True


def _is_not_found_text(text: str) -> bool:
    return _matches_k8s_server_reason(text, "NotFound", 404)


def _is_already_exists_text(text: str) -> bool:
    return _matches_k8s_server_reason(text, "AlreadyExists", 409)


def _is_conflict_text(text: str) -> bool:
    return _matches_k8s_server_reason(text, "Conflict", 409)


def _owned_resource_api_path(kind: str, namespace: str, name: str) -> str:
    """Builds a fixed, URL-encoded Kubernetes REST API path for an owned resource."""
    k = kind.strip().lower()
    enc_name = url_quote(name, safe="")
    if k == "namespace":
        return f"/api/v1/namespaces/{enc_name}"
    enc_ns = url_quote(namespace, safe="")
    core_plurals = {
        "pod": "pods",
        "service": "services",
        "secret": "secrets",
        "configmap": "configmaps",
    }
    if k in core_plurals:
        return f"/api/v1/namespaces/{enc_ns}/{core_plurals[k]}/{enc_name}"
    if k == "job":
        return f"/apis/batch/v1/namespaces/{enc_ns}/jobs/{enc_name}"
    if k == "hibernaut":
        return f"/apis/hibernaut.gke.io/v1alpha1/namespaces/{enc_ns}/hibernauts/{enc_name}"
    raise ValueError(f"Unsupported owned resource kind: {kind!r}")


def _namespace_manifest(namespace: str, owner_token: str = "") -> dict[str, Any]:
    ns_obj: dict[str, Any] = {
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
    _stamp_owner_token(ns_obj, owner_token)
    return ns_obj


def _ensure_namespace(kc: Kubectl, namespace: str) -> bool:
    """Ensures a shared namespace exists without relabeling pre-existing ones. Returns True if created."""
    validate_namespace_name(namespace)
    probe = kc.run(["get", "namespace", namespace, "-o", "json"], check=False)
    if probe.returncode == 0:
        obj = json.loads(probe.stdout)
        labels = (obj.get("metadata") or {}).get("labels") or {}
        check_existing_namespace_psa(namespace, labels)
        return False
    if not _is_not_found_text(probe.stderr or ""):
        detail = sanitize_and_truncate_line(probe.stderr or probe.stdout, 300)
        raise RuntimeError(f"Failed to inspect namespace {namespace!r}: {detail}")
    kc.create_obj(_namespace_manifest(namespace))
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


def _fetch_pod_logs(kc: Kubectl, namespace: str, pod_name: str, attempts: int = 5, *, secret: str = "") -> str:
    last_err = ""
    for attempt in range(1, attempts + 1):
        try:
            res = kc.run(["-n", namespace, "logs", pod_name, "-c", "client"], check=False)
            if res.returncode == 0:
                return res.stdout
            last_err = _sanitize_redacted(res.stderr or res.stdout, 300, secret)
        except subprocess.TimeoutExpired as exc:
            last_err = _sanitize_redacted(exc, 300, secret)
        if attempt < attempts:
            time.sleep(2)
    raise RuntimeError(f"Failed to fetch logs for {pod_name} after {attempts} attempts: {last_err}")


def _redact_secret(value: Any, secret: str) -> Any:
    if not secret:
        return value
    if isinstance(value, str):
        b64 = base64.b64encode(secret.encode("utf-8")).decode("ascii")
        return value.replace(b64, "<REDACTED>").replace(secret, "<REDACTED>")
    if isinstance(value, list):
        return [_redact_secret(v, secret) for v in value]
    if isinstance(value, dict):
        return {k: _redact_secret(v, secret) for k, v in value.items()}
    return value


def _sanitize_redacted(text: Any, limit: int, secret: str = "") -> str:
    """Redacts raw and base64 secret values before sanitization and truncation."""
    redacted = str(_redact_secret("" if text is None else str(text), secret))
    return sanitize_and_truncate_line(redacted, limit)


def _record_cleanup_error(msg: str, cleanup_errors: list[str] | None, secret: str = "") -> None:
    safe = str(_redact_secret(msg, secret))
    print(safe, file=sys.stderr)
    if cleanup_errors is not None:
        cleanup_errors.append(safe)


def _run_cleanup(
    kc: Kubectl,
    args: list[str],
    cleanup_errors: list[str] | None = None,
    *,
    secret: str = "",
) -> None:
    """Runs a cleanup kubectl command, recording failures without aborting remaining teardown."""
    try:
        res = kc.run(args, check=False)
    except subprocess.TimeoutExpired as exc:
        _record_cleanup_error(f"CLEANUP_TIMEOUT args={' '.join(args)} timeout={exc.timeout}s", cleanup_errors, secret)
        return
    if res.returncode != 0:
        detail = _sanitize_redacted(res.stderr or res.stdout, 200, secret)
        _record_cleanup_error(f"CLEANUP_FAILED rc={res.returncode} args={' '.join(args)} err={detail}", cleanup_errors, secret)


def _create_owned_obj(
    kc: Kubectl,
    obj: dict[str, Any],
    owner_token: str,
    tracked: list[_OwnedResource],
    *,
    secret: str = "",
) -> _OwnedResource:
    """Stamps owner_token, pre-registers before create, drops on AlreadyExists, and requires UID."""
    _stamp_owner_token(obj, owner_token)
    kind = str(obj["kind"]).lower()
    name = str(obj["metadata"]["name"])
    entry = _OwnedResource(kind=kind, name=name, uid="", owner_token=owner_token)
    tracked.append(entry)
    try:
        created = kc.create_obj(obj)
    except subprocess.CalledProcessError as exc:
        err_text = (exc.stderr or "").strip() or (exc.stdout or "").strip()
        if _is_already_exists_text(err_text):
            tracked.remove(entry)
            detail = _sanitize_redacted(exc.stderr or exc.stdout or exc, 240, secret)
            raise RuntimeError(f"Refusing to adopt pre-existing {kind}/{name}: {detail}") from exc
        detail = _sanitize_redacted(exc.stderr or exc.stdout or exc, 240, secret)
        raise RuntimeError(f"Failed to create {kind}/{name}: {detail}") from exc
    except Exception as exc:
        detail = _sanitize_redacted(exc, 240, secret)
        raise RuntimeError(f"Ambiguous create failure for {kind}/{name}: {detail}") from exc
    uid = str((created.get("metadata") or {}).get("uid") or "").strip()
    if not uid:
        raise RuntimeError(f"kubectl create for {kind}/{name} returned empty metadata.uid")
    entry.uid = uid
    return entry


def _probe_uid_and_owner_token(
    kc: Kubectl,
    namespace: str,
    kind: str,
    name: str,
    *,
    secret: str = "",
) -> tuple[str, str, str, str]:
    """Reads only metadata.uid and owner-token via jsonpath (never fetches Secret data)."""
    get_args = (["-n", namespace] if kind.lower() != "namespace" else []) + [
        "get",
        kind,
        name,
        "-o",
        f"jsonpath={_OWNER_TOKEN_JSONPATH}",
    ]
    try:
        probe = kc.run(get_args, check=False)
    except subprocess.TimeoutExpired as exc:
        return "error", "", "", f"CLEANUP_TIMEOUT args={' '.join(get_args)} timeout={exc.timeout}s"
    if probe.returncode != 0:
        raw_err = probe.stderr or probe.stdout or ""
        if _is_not_found_text(raw_err):
            return "not_found", "", "", ""
        detail = _sanitize_redacted(raw_err, 200, secret)
        return "error", "", "", f"CLEANUP_FAILED rc={probe.returncode} args={' '.join(get_args)} err={detail}"
    out = probe.stdout or ""
    if "\t" in out:
        uid_part, tok_part = out.split("\t", 1)
    else:
        uid_part, tok_part = out, ""
    return "ok", uid_part.strip(), tok_part.strip(), ""


def _probe_ambiguous_owned_resource(
    kc: Kubectl,
    namespace: str,
    kind: str,
    name: str,
    *,
    secret: str = "",
    attempts: int = _AMBIGUOUS_CREATE_PROBE_ATTEMPTS,
    delay_s: float = _AMBIGUOUS_CREATE_PROBE_DELAY_S,
) -> tuple[str, str, str, str]:
    """Re-polls metadata-only GET briefly on NotFound to catch late API visibility after an ambiguous create."""
    total = max(1, attempts)
    for attempt in range(1, total + 1):
        res = _probe_uid_and_owner_token(kc, namespace, kind, name, secret=secret)
        if res[0] != "not_found" or attempt >= total:
            return res
        if delay_s > 0:
            time.sleep(delay_s)
    return "not_found", "", "", ""


def _wait_uid_gone(
    kc: Kubectl,
    namespace: str,
    kind: str,
    name: str,
    uid: str,
    cleanup_errors: list[str] | None,
    *,
    secret: str = "",
    timeout_s: float = 180.0,
    poll_s: float = 1.0,
) -> bool:
    """Waits until the specific metadata.uid disappears (NotFound or replaced by a new UID)."""
    deadline = time.monotonic() + timeout_s
    last_err = ""
    while True:
        status, cur_uid, _, err_msg = _probe_uid_and_owner_token(kc, namespace, kind, name, secret=secret)
        if status == "not_found" or (status == "ok" and cur_uid and cur_uid != uid):
            return True
        if status == "error":
            last_err = err_msg
        if time.monotonic() >= deadline:
            suffix = f" last_err={last_err}" if last_err else ""
            _record_cleanup_error(
                f"CLEANUP_TIMEOUT waiting for {kind}/{name} uid={uid} deletion after {timeout_s}s{suffix}",
                cleanup_errors,
                secret,
            )
            return False
        time.sleep(poll_s)


def _delete_owned_resource(
    kc: Kubectl,
    namespace: str,
    kind: str,
    name: str,
    owned_uid: str,
    cleanup_errors: list[str] | None,
    *,
    owner_token: str = "",
    secret: str = "",
    wait_timeout_s: float = 180.0,
    wait_poll_s: float = 1.0,
    reconcile_attempts: int = _AMBIGUOUS_CREATE_PROBE_ATTEMPTS,
    reconcile_delay_s: float = _AMBIGUOUS_CREATE_PROBE_DELAY_S,
) -> bool:
    """Atomically deletes an owned resource with preconditions.uid; never deletes by name alone."""
    k = kind.strip().lower()
    clean_owned = (owned_uid or "").strip()
    if clean_owned:
        status, cur_uid, cur_token, err_msg = _probe_uid_and_owner_token(kc, namespace, k, name, secret=secret)
    else:
        status, cur_uid, cur_token, err_msg = _probe_ambiguous_owned_resource(
            kc,
            namespace,
            k,
            name,
            secret=secret,
            attempts=reconcile_attempts,
            delay_s=reconcile_delay_s,
        )
    if status == "not_found":
        return True
    if status == "error":
        _record_cleanup_error(err_msg, cleanup_errors, secret)
        return False

    if clean_owned:
        if cur_uid != clean_owned:
            _record_cleanup_error(
                f"CLEANUP_SKIPPED_UID_MISMATCH {k}/{name} owned={clean_owned} current={cur_uid or 'missing'}",
                cleanup_errors,
                secret,
            )
            return False
        target_uid = clean_owned
    else:
        if not owner_token or not cur_uid or cur_token != owner_token:
            _record_cleanup_error(
                f"CLEANUP_SKIPPED_UNVERIFIED_OWNER {k}/{name} uid={cur_uid or 'missing'}",
                cleanup_errors,
                secret,
            )
            return False
        target_uid = cur_uid

    try:
        api_path = _owned_resource_api_path(k, namespace, name)
        res = kc.delete_with_uid(
            api_path,
            target_uid,
            propagation_policy="Background" if k == "job" else None,
        )
    except subprocess.TimeoutExpired as exc:
        _record_cleanup_error(
            f"CLEANUP_TIMEOUT delete {k}/{name} uid={target_uid} timeout={exc.timeout}s",
            cleanup_errors,
            secret,
        )
        return False
    except ValueError as exc:
        _record_cleanup_error(f"CLEANUP_FAILED delete {k}/{name} err={_sanitize_redacted(exc, 200, secret)}", cleanup_errors, secret)
        return False

    if res.returncode != 0:
        raw_err = res.stderr or res.stdout or ""
        if _is_not_found_text(raw_err):
            return True
        detail = _sanitize_redacted(raw_err, 200, secret)
        if _is_conflict_text(raw_err):
            _record_cleanup_error(
                f"CLEANUP_SKIPPED_UID_CONFLICT {k}/{name} uid={target_uid} err={detail}",
                cleanup_errors,
                secret,
            )
            return False
        _record_cleanup_error(
            f"CLEANUP_FAILED rc={res.returncode} delete {k}/{name} uid={target_uid} err={detail}",
            cleanup_errors,
            secret,
        )
        return False

    return _wait_uid_gone(
        kc,
        namespace,
        k,
        name,
        target_uid,
        cleanup_errors,
        secret=secret,
        timeout_s=wait_timeout_s,
        poll_s=wait_poll_s,
    )


def _delete_owned_mock(
    kc: Kubectl,
    namespace: str,
    kind: str,
    name: str,
    owned_uid: str,
    cleanup_errors: list[str],
    *,
    owner_token: str = "",
    secret: str = "",
    reconcile_delay_s: float = _AMBIGUOUS_CREATE_PROBE_DELAY_S,
) -> bool:
    """Deletes a mock resource only via verified UID-preconditioned raw DELETE."""
    return _delete_owned_resource(
        kc,
        namespace,
        kind,
        name,
        owned_uid,
        cleanup_errors,
        owner_token=owner_token,
        secret=secret,
        reconcile_delay_s=reconcile_delay_s,
    )


def _delete_owned_hibernaut(
    kc: Kubectl,
    namespace: str,
    job_name: str,
    job_uid: str,
    cleanup_errors: list[str] | None,
    *,
    secret: str = "",
) -> bool:
    """Deletes the Hibernaut CR for job_name only if its ownerReferences match job_uid."""
    get_args = ["-n", namespace, "get", "hibernaut", job_name, "-o", "json"]
    try:
        probe = kc.run(get_args, check=False)
    except subprocess.TimeoutExpired as exc:
        _record_cleanup_error(f"CLEANUP_TIMEOUT args={' '.join(get_args)} timeout={exc.timeout}s", cleanup_errors, secret)
        return False
    if probe.returncode != 0:
        raw_err = probe.stderr or probe.stdout or ""
        if _is_not_found_text(raw_err):
            return True
        detail = _sanitize_redacted(raw_err, 200, secret)
        _record_cleanup_error(f"CLEANUP_FAILED rc={probe.returncode} args={' '.join(get_args)} err={detail}", cleanup_errors, secret)
        return False
    try:
        meta = (json.loads(probe.stdout or "{}").get("metadata") or {})
    except ValueError:
        meta = {}
    hb_uid = str(meta.get("uid") or "").strip()
    refs = meta.get("ownerReferences") or []
    clean_job_uid = (job_uid or "").strip()
    owned = bool(
        clean_job_uid
        and hb_uid
        and any(
            isinstance(ref, dict) and ref.get("kind") == "Job" and str(ref.get("uid") or "").strip() == clean_job_uid
            for ref in refs
        )
    )
    if not owned:
        _record_cleanup_error(
            f"CLEANUP_SKIPPED_UNVERIFIED_OWNER hibernaut/{job_name} uid={hb_uid or 'missing'} job_uid={clean_job_uid or 'missing'}",
            cleanup_errors,
            secret,
        )
        return False
    return _delete_owned_resource(kc, namespace, "hibernaut", job_name, hb_uid, cleanup_errors, secret=secret)


def _cleanup_owned_job(
    kc: Kubectl,
    namespace: str,
    entry: _OwnedResource,
    cleanup_errors: list[str] | None,
    *,
    secret: str = "",
    reconcile_attempts: int = _AMBIGUOUS_CREATE_PROBE_ATTEMPTS,
    reconcile_delay_s: float = _AMBIGUOUS_CREATE_PROBE_DELAY_S,
) -> None:
    if entry.cleaned:
        return
    entry.cleaned = True
    job_uid = (entry.uid or "").strip()
    if not job_uid:
        status, cur_uid, cur_tok, err_msg = _probe_ambiguous_owned_resource(
            kc,
            namespace,
            "job",
            entry.name,
            secret=secret,
            attempts=reconcile_attempts,
            delay_s=reconcile_delay_s,
        )
        if status == "not_found":
            return
        if status == "error":
            _record_cleanup_error(err_msg, cleanup_errors, secret)
            return
        if not entry.owner_token or not cur_uid or cur_tok != entry.owner_token:
            _record_cleanup_error(
                f"CLEANUP_SKIPPED_UNVERIFIED_OWNER job/{entry.name} uid={cur_uid or 'missing'}",
                cleanup_errors,
                secret,
            )
            return
        entry.uid = cur_uid
        job_uid = cur_uid
    _delete_owned_resource(
        kc,
        namespace,
        "job",
        entry.name,
        job_uid,
        cleanup_errors,
        owner_token=entry.owner_token,
        secret=secret,
        reconcile_attempts=reconcile_attempts,
        reconcile_delay_s=reconcile_delay_s,
    )
    _delete_owned_hibernaut(kc, namespace, entry.name, job_uid, cleanup_errors, secret=secret)


class _StartupProbeCreateError(RuntimeError):
    """Raised when startup probe creation failed, carrying whether UID-delete was still proven."""

    def __init__(self, message: str, *, uid_delete_verified: bool) -> None:
        super().__init__(message)
        self.uid_delete_verified = uid_delete_verified


def _verify_uid_precondition_delete(
    kc: Kubectl,
    namespace: str,
    run_id: str,
    owner_token: str,
    cleanup_errors: list[str],
    *,
    secret: str = "",
    reconcile_attempts: int = _AMBIGUOUS_CREATE_PROBE_ATTEMPTS,
    reconcile_delay_s: float = _AMBIGUOUS_CREATE_PROBE_DELAY_S,
) -> bool:
    """Verifies kubectl delete --raw enforces DeleteOptions.preconditions.uid (requires 409 on bogus UID)."""
    probe_name = _mock_resource_name("sdk-uid-probe", run_id)
    cm_obj: dict[str, Any] = {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {
            "name": probe_name,
            "namespace": namespace,
            "labels": {"hibernaut-sdk-gate-role": "uid-probe", "hibernaut-sdk-gate-run": run_id},
        },
        "data": {"probe": "1"},
    }
    tracked: list[_OwnedResource] = []
    create_exc: Exception | None = None
    try:
        entry = _create_owned_obj(kc, cm_obj, owner_token, tracked, secret=secret)
    except Exception as exc:
        if not tracked:
            # AlreadyExists popped the entry; hard-fail without adoption or reconciliation.
            raise
        create_exc = exc
        status, cur_uid, cur_token, err_msg = _probe_ambiguous_owned_resource(
            kc,
            namespace,
            "configmap",
            probe_name,
            secret=secret,
            attempts=reconcile_attempts,
            delay_s=reconcile_delay_s,
        )
        if status == "not_found":
            raise
        if status == "error":
            _record_cleanup_error(
                f"CLEANUP_SKIPPED_UNVERIFIED_DELETE configmap/{probe_name} uid=missing "
                f"(startup probe create failed and reconcile errored: {err_msg})",
                cleanup_errors,
                secret,
            )
            raise
        if not owner_token or not cur_uid or cur_token != owner_token:
            _record_cleanup_error(
                f"CLEANUP_SKIPPED_UNVERIFIED_OWNER configmap/{probe_name} uid={cur_uid or 'missing'}",
                cleanup_errors,
                secret,
            )
            raise
        entry = tracked[0]
        entry.uid = cur_uid

    bogus_uid = (
        "ffffffff-ffff-ffff-ffff-ffffffffffff"
        if entry.uid == "00000000-0000-0000-0000-000000000000"
        else "00000000-0000-0000-0000-000000000000"
    )
    api_path = _owned_resource_api_path("configmap", namespace, probe_name)
    try:
        res = kc.delete_with_uid(api_path, bogus_uid)
    except subprocess.TimeoutExpired as exc:
        _record_cleanup_error(
            f"CLEANUP_SKIPPED_UNVERIFIED_DELETE configmap/{probe_name} uid={entry.uid} "
            f"(bogus-UID check timed out after {exc.timeout}s)",
            cleanup_errors,
            secret,
        )
        raise RuntimeError(
            f"Startup UID-precondition self-check failed: bogus-UID delete for configmap/{probe_name} "
            f"timed out after {exc.timeout}s"
        ) from exc
    if res.returncode == 0:
        raise RuntimeError(
            "Startup UID-precondition self-check failed: kubectl delete --raw returned 200 for a bogus UID; "
            "aborting because DeleteOptions.preconditions.uid was not enforced"
        )
    raw_err = res.stderr or res.stdout or ""
    if not _is_conflict_text(raw_err):
        _record_cleanup_error(
            f"CLEANUP_SKIPPED_UNVERIFIED_DELETE configmap/{probe_name} uid={entry.uid} (bogus-UID check did not return 409)",
            cleanup_errors,
            secret,
        )
        detail = _sanitize_redacted(raw_err, 200, secret)
        raise RuntimeError(
            f"Startup UID-precondition self-check failed: expected 409 Conflict for bogus UID, got rc={res.returncode}: {detail}"
        )
    post_status, post_uid, post_token, post_err = _probe_uid_and_owner_token(
        kc, namespace, "configmap", probe_name, secret=secret
    )
    if post_status != "ok" or post_uid != entry.uid or post_token != owner_token:
        if post_status != "not_found":
            reason = (
                f"post-conflict probe failed: {post_err}"
                if post_status == "error"
                else f"post-conflict probe mismatch current={post_uid or 'missing'}"
            )
            _record_cleanup_error(
                f"CLEANUP_SKIPPED_UNVERIFIED_DELETE configmap/{probe_name} uid={entry.uid} ({reason})",
                cleanup_errors,
                secret,
            )
        raise RuntimeError(
            f"Startup UID-precondition self-check failed: probe configmap/{probe_name} uid={entry.uid} "
            f"was not preserved intact after bogus-UID Conflict (status={post_status}, current={post_uid or 'missing'})"
        )
    deleted = _delete_owned_resource(
        kc,
        namespace,
        "configmap",
        probe_name,
        entry.uid,
        cleanup_errors,
        owner_token=owner_token,
        secret=secret,
        reconcile_delay_s=reconcile_delay_s,
    )
    if create_exc is not None:
        msg = str(create_exc)
        if not deleted:
            msg = f"{msg}; failed to delete reconciled probe configmap/{probe_name}"
        raise _StartupProbeCreateError(msg, uid_delete_verified=True) from create_exc
    if not deleted:
        raise RuntimeError(f"Startup UID-precondition self-check failed to delete probe configmap/{probe_name}")
    return True


def _pod_uid(pod: dict[str, Any] | None) -> str:
    if not isinstance(pod, dict):
        return ""
    meta = pod.get("metadata")
    if not isinstance(meta, dict):
        return ""
    return str(meta.get("uid") or "").strip()


def _pod_node_name(pod: dict[str, Any] | None) -> str:
    if not isinstance(pod, dict):
        return ""
    spec = pod.get("spec")
    if not isinstance(spec, dict):
        return ""
    return str(spec.get("nodeName") or "").strip()


def _extract_container_image_id(pod: dict[str, Any] | None, container_name: str) -> str:
    if not pod:
        return ""
    for cs in (pod.get("status") or {}).get("containerStatuses") or []:
        if cs.get("name") == container_name and cs.get("imageID"):
            return str(cs["imageID"]).strip()
    return ""


def _resolve_pod_image_id(
    kc: Kubectl,
    namespace: str,
    pod_name: str,
    container_name: str,
    *,
    initial_pod: dict[str, Any] | None = None,
    expected_uid: str = "",
    attempts: int = 5,
    delay_s: float = 1.0,
) -> str:
    """Retries briefly until the exact expected_uid Pod reports a valid @sha256: imageID."""
    want_uid = (expected_uid or "").strip()
    if not want_uid:
        return ""
    last = _extract_container_image_id(initial_pod, container_name) if _pod_uid(initial_pod) == want_uid else ""
    if _is_valid_image_digest(last):
        return last
    for attempt in range(1, max(1, attempts) + 1):
        try:
            probe = kc.run(["-n", namespace, "get", "pod", pod_name, "-o", "json"], check=False)
        except subprocess.TimeoutExpired:
            probe = None
        if probe is not None and probe.returncode == 0 and (probe.stdout or "").strip():
            try:
                pod_obj = json.loads(probe.stdout)
            except ValueError:
                pod_obj = None
            if _pod_uid(pod_obj) == want_uid:
                cand = _extract_container_image_id(pod_obj, container_name)
                if _is_valid_image_digest(cand):
                    return cand
                if cand:
                    last = cand
        if attempt < attempts and delay_s > 0:
            time.sleep(delay_s)
    return last


def _confirm_pod_uid(
    kc: Kubectl,
    namespace: str,
    pod_name: str,
    expected_uid: str,
    *,
    secret: str = "",
) -> tuple[dict[str, Any] | None, str]:
    """Re-reads a named Pod and requires its metadata.uid to match non-empty expected_uid."""
    want_uid = (expected_uid or "").strip()
    if not want_uid:
        return None, "missing expected metadata.uid"
    try:
        probe = kc.run(["-n", namespace, "get", "pod", pod_name, "-o", "json"], check=False)
    except subprocess.TimeoutExpired as exc:
        return None, f"GET timed out after {exc.timeout}s"
    except OSError as exc:
        return None, f"GET failed: {_sanitize_redacted(exc, 200, secret)}"
    if probe.returncode != 0:
        detail = _sanitize_redacted(probe.stderr or probe.stdout or "", 200, secret)
        return None, f"GET failed (rc={probe.returncode}): {detail}"
    try:
        pod_obj = json.loads(probe.stdout or "")
    except ValueError as exc:
        return None, f"invalid JSON from GET: {_sanitize_redacted(exc, 120, secret)}"
    got_uid = _pod_uid(pod_obj)
    if not got_uid or got_uid != want_uid:
        return None, f"metadata.uid mismatch (expected={want_uid}, got={got_uid or 'missing'})"
    return pod_obj, ""


def _run_single_case(
    kc: Kubectl,
    cfg: GateConfig,
    case: str,
    run_id: str,
    source_node: str,
    created_jobs: list[_OwnedResource] | None = None,
    cleanup_errors: list[str] | None = None,
    resolved_image_ids: dict[str, str] | None = None,
    *,
    owner_token: str = "",
    secret: str = "",
    reconcile_delay_s: float = _AMBIGUOUS_CREATE_PROBE_DELAY_S,
) -> dict[str, Any]:
    started = time.monotonic()
    proceed_wait_seconds = max(cfg.restore_timeout + 120, 300)
    token = owner_token or secrets.token_hex(16)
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
        owner_token=token,
    )
    job_name = job["metadata"]["name"]
    tracked_jobs = created_jobs if created_jobs is not None else []
    cordoned_node = ""
    pre_node = ""
    post_node = ""
    pre_image_id = ""
    post_image_id = ""
    try:
        _create_owned_obj(kc, job, token, tracked_jobs, secret=secret)
        # 1. Wait for READY_FOR_CAPTURE on initial pod.
        deadline = time.monotonic() + cfg.capture_timeout
        pre_pod_name = ""
        pre_pod_uid = ""
        pre_pod: dict[str, Any] | None = None
        while time.monotonic() < deadline:
            pod = _active_job_pod(kc, cfg.namespace, job_name, include_terminal=True)
            if pod:
                cur_name = str((pod.get("metadata") or {}).get("name") or "")
                cur_uid = _pod_uid(pod)
                if cur_name != pre_pod_name or cur_uid != pre_pod_uid or not cur_uid:
                    pre_image_id = ""
                pre_pod = pod
                pre_pod_name = cur_name
                pre_pod_uid = cur_uid
                pre_node = _pod_node_name(pod)
                if pre_pod_uid:
                    cand_id = _extract_container_image_id(pod, "client")
                    if _is_valid_image_digest(cand_id):
                        pre_image_id = cand_id
                logs = kc.run(["-n", cfg.namespace, "logs", pre_pod_name, "-c", "client"], check=False).stdout
                if _READY_FOR_CAPTURE_RE.search(logs):
                    observed_pre_node = pre_node
                    cand_pre_id = pre_image_id
                    pre_node = ""
                    pre_image_id = ""
                    pre_pod = None
                    confirmed_pre, confirm_err = _confirm_pod_uid(
                        kc, cfg.namespace, pre_pod_name, pre_pod_uid, secret=secret
                    )
                    if confirmed_pre is None:
                        raise RuntimeError(
                            f"Initial pod {pre_pod_name} could not be verified after READY_FOR_CAPTURE: {confirm_err}"
                        )
                    confirmed_pre_node = _pod_node_name(confirmed_pre)
                    if not confirmed_pre_node:
                        raise RuntimeError(
                            f"Initial pod {pre_pod_name} is missing spec.nodeName after READY_FOR_CAPTURE"
                        )
                    if observed_pre_node and observed_pre_node != confirmed_pre_node:
                        raise RuntimeError(
                            f"Initial pod {pre_pod_name} spec.nodeName changed after READY_FOR_CAPTURE "
                            f"(observed={observed_pre_node}, confirmed={confirmed_pre_node})"
                        )
                    cand_id = _extract_container_image_id(confirmed_pre, "client")
                    pre_pod = confirmed_pre
                    pre_node = confirmed_pre_node
                    pre_image_id = cand_id if _is_valid_image_digest(cand_id) else cand_pre_id
                    break
                phase = (pod.get("status") or {}).get("phase")
                if phase in ("Failed", "Succeeded"):
                    tail = _sanitize_redacted(logs.splitlines()[-1] if logs.splitlines() else "", 300, secret)
                    raise RuntimeError(f"Initial pod exited ({phase}) before READY_FOR_CAPTURE: {tail}")
            time.sleep(2)
        else:
            raise RuntimeError(f"Timed out waiting for READY_FOR_CAPTURE on {job_name}")

        if not pre_pod_uid:
            pre_image_id = ""
        elif not _is_valid_image_digest(pre_image_id):
            pre_image_id = _resolve_pod_image_id(
                kc, cfg.namespace, pre_pod_name, "client", initial_pod=pre_pod, expected_uid=pre_pod_uid
            )
        if resolved_image_ids is not None and _is_valid_image_digest(pre_image_id) and "image" not in resolved_image_ids:
            resolved_image_ids["image"] = pre_image_id

        # 2. Cordon source node to force deterministic cross-node restore, then trigger capture.
        if not pre_node:
            raise RuntimeError(f"Initial pod {pre_pod_name} has empty spec.nodeName; refusing to skip cordon")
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
                    msg = _sanitize_redacted(str(status.get("message") or ""), 300, secret)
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
        post_pod_uid = _pod_uid(post_pod)
        if not post_pod_uid or post_pod_uid == pre_pod_uid:
            raise RuntimeError(
                f"Replacement pod {post_pod_name} has invalid or unchanged metadata.uid "
                f"(pre_uid={pre_pod_uid or 'missing'}, post_uid={post_pod_uid or 'missing'})"
            )
        post_node = _pod_node_name(post_pod)
        if not pre_node or not post_node or post_node == pre_node:
            raise RuntimeError(f"Restore did not move cross-node (pre={pre_node}, post={post_node})")
        if cold_restarts != 0:
            raise RuntimeError(f"Expected coldRestartCount=0, got {cold_restarts}")
        post_image_id = _extract_container_image_id(post_pod, "client")

        # 4. Signal the restored process to run its post-restore check and exit 0.
        _retry_exec_proceed(kc, cfg.namespace, post_pod_name)
        done_deadline = time.monotonic() + max(180, cfg.token_wait_seconds + 120)
        final_logs = ""
        post_pod_latest: dict[str, Any] | None = post_pod
        while time.monotonic() < done_deadline:
            pod_now = kc.get_json(["-n", cfg.namespace, "get", "pod", post_pod_name])
            now_uid = _pod_uid(pod_now)
            if not now_uid or now_uid != post_pod_uid:
                post_image_id = ""
                post_pod_latest = None
                raise RuntimeError(
                    f"Replacement pod {post_pod_name} metadata.uid changed during post-restore poll "
                    f"(expected={post_pod_uid}, got={now_uid or 'missing'})"
                )
            post_pod_latest = pod_now
            cand_post = _extract_container_image_id(pod_now, "client")
            if _is_valid_image_digest(cand_post):
                post_image_id = cand_post
            phase = (pod_now.get("status") or {}).get("phase")
            if phase in ("Succeeded", "Failed"):
                final_logs = _fetch_pod_logs(kc, cfg.namespace, post_pod_name, secret=secret)
                if phase != "Succeeded" or not _POST_OK_MARKER_RE.search(final_logs):
                    tail = _sanitize_redacted(
                        " | ".join(final_logs.splitlines()[-3:]), 400, secret
                    )
                    raise RuntimeError(f"Post-restore check failed (phase={phase}): {tail}")
                observed_post_node = post_node
                cand_post_id = post_image_id
                post_node = ""
                post_image_id = ""
                post_pod_latest = None
                confirmed_post, confirm_err = _confirm_pod_uid(
                    kc, cfg.namespace, post_pod_name, post_pod_uid, secret=secret
                )
                if confirmed_post is None:
                    raise RuntimeError(
                        f"Replacement pod {post_pod_name} could not be verified after POST_OK: {confirm_err}"
                    )
                confirmed_post_node = _pod_node_name(confirmed_post)
                if not confirmed_post_node:
                    raise RuntimeError(
                        f"Replacement pod {post_pod_name} is missing spec.nodeName after POST_OK"
                    )
                if confirmed_post_node != observed_post_node:
                    raise RuntimeError(
                        f"Replacement pod {post_pod_name} spec.nodeName changed after POST_OK "
                        f"(observed={observed_post_node}, confirmed={confirmed_post_node})"
                    )
                if not pre_node or confirmed_post_node == pre_node:
                    raise RuntimeError(
                        f"Restore did not move cross-node (pre={pre_node}, post={confirmed_post_node})"
                    )
                cand_post = _extract_container_image_id(confirmed_post, "client")
                post_pod_latest = confirmed_post
                post_node = confirmed_post_node
                post_image_id = cand_post if _is_valid_image_digest(cand_post) else cand_post_id
                break
            time.sleep(2)
        else:
            raise RuntimeError(f"Timed out waiting for post-restore completion on {post_pod_name}")

        if not _is_valid_image_digest(post_image_id):
            post_image_id = _resolve_pod_image_id(
                kc,
                cfg.namespace,
                post_pod_name,
                "client",
                initial_pod=post_pod_latest,
                expected_uid=post_pod_uid,
            )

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
            "pre_image_id": pre_image_id,
            "post_image_id": post_image_id,
            "image_id_mismatch": bool(pre_image_id and post_image_id and pre_image_id != post_image_id),
            "duration_seconds": round(time.monotonic() - started, 2),
            "detail": _sanitize_redacted(post_line, 240, secret),
        }
    except Exception as exc:  # pylint: disable=broad-exception-caught
        return {
            "case": case,
            "description": CASE_DESCRIPTIONS[case],
            "executed": True,
            "passed": False,
            "status": "FAIL",
            "cross_node": bool(pre_node and post_node and pre_node != post_node),
            "pre_image_id": pre_image_id,
            "post_image_id": post_image_id,
            "image_id_mismatch": bool(pre_image_id and post_image_id and pre_image_id != post_image_id),
            "duration_seconds": round(time.monotonic() - started, 2),
            "error": _sanitize_redacted(exc, 400, secret),
        }
    finally:
        if cordoned_node:
            _run_cleanup(kc, ["uncordon", cordoned_node], cleanup_errors, secret=secret)
        if cfg.cleanup:
            job_entry = next((e for e in reversed(tracked_jobs) if e.name == job_name), None)
            if job_entry is not None:
                _cleanup_owned_job(
                    kc,
                    cfg.namespace,
                    job_entry,
                    cleanup_errors,
                    secret=secret,
                    reconcile_delay_s=reconcile_delay_s,
                )


def run_gate(
    cfg: GateConfig,
    *,
    reconcile_delay_s: float = _AMBIGUOUS_CREATE_PROBE_DELAY_S,
) -> tuple[int, dict[str, Any]]:
    """Executes (or dry-runs) the configured SDK compatibility cases."""
    run_id = secrets.token_hex(4)
    owner_token = secrets.token_hex(16)
    if cfg.namespace_explicit:
        namespace = validate_namespace_name(cfg.namespace)
        run_cfg = cfg if cfg.namespace == namespace else dataclass_replace(cfg, namespace=namespace)
    else:
        namespace = validate_namespace_name(f"{DEFAULT_NAMESPACE}-{run_id}")
        run_cfg = dataclass_replace(cfg, namespace=namespace)
    images_meta: dict[str, Any] = {
        "image": run_cfg.image,
        "image_pinned": bool(_IMAGE_DIGEST_RE.search(run_cfg.image)),
        "postgres_image": run_cfg.postgres_image,
        "postgres_image_pinned": bool(_IMAGE_DIGEST_RE.search(run_cfg.postgres_image)),
    }
    if run_cfg.dry_run:
        results = [
            {
                "case": case,
                "description": CASE_DESCRIPTIONS[case],
                "executed": False,
                "passed": None,
                "status": "NOT_RUN",
                "packages": list(CASE_PIP_PACKAGES[case]),
            }
            for case in run_cfg.cases
        ]
        report = build_report(
            run_cfg.context, namespace, run_cfg.cases, results, dry_run=True, run_id=run_id, images=images_meta
        )
        cleaned = save_sanitized_report(report, run_cfg.output)
        return 0, cleaned

    kc = Kubectl(run_cfg.context)
    results: list[dict[str, Any]] = []
    tracked_ns: list[_OwnedResource] = []
    created_mocks: list[_OwnedResource] = []
    created_jobs: list[_OwnedResource] = []
    cleanup_errors: list[str] = []
    resolved_image_ids: dict[str, str] = {}
    pg_password = secrets.token_urlsafe(24) if "postgres" in run_cfg.cases else ""
    uid_delete_verified = False
    setup_error = ""
    try:
        nodes = _discover_eligible_nodes(kc, run_cfg.node_selector)
        if len(nodes) < 2:
            raise RuntimeError(
                f"Need at least 2 Ready schedulable nodes matching {run_cfg.node_selector}; found {len(nodes)}"
            )
        source_node = nodes[0]
        if run_cfg.namespace_explicit:
            # Explicit namespaces are treated as shared: preserve PSA and never delete.
            _ensure_namespace(kc, namespace)
        else:
            # Omitted --namespace creates a private namespace; never adopt on AlreadyExists.
            try:
                _create_owned_obj(kc, _namespace_manifest(namespace, owner_token), owner_token, tracked_ns, secret=pg_password)
            except Exception as ns_exc:
                if tracked_ns and run_cfg.cleanup:
                    ns_status, ns_uid, ns_tok, ns_err = _probe_ambiguous_owned_resource(
                        kc, "", "namespace", namespace, secret=pg_password, delay_s=reconcile_delay_s
                    )
                    if ns_status == "not_found":
                        tracked_ns.clear()
                    elif ns_status == "error":
                        _record_cleanup_error(
                            f"CLEANUP_SKIPPED_UNVERIFIED_DELETE namespace/{namespace} uid=missing "
                            f"(startup namespace create failed and reconcile errored: {ns_err})",
                            cleanup_errors,
                            pg_password,
                        )
                        tracked_ns.clear()
                    elif not owner_token or not ns_uid or ns_tok != owner_token:
                        _record_cleanup_error(
                            f"CLEANUP_SKIPPED_UNVERIFIED_OWNER namespace/{namespace} uid={ns_uid or 'missing'}",
                            cleanup_errors,
                            pg_password,
                        )
                        tracked_ns.clear()
                    else:
                        tracked_ns[0].uid = ns_uid
                        try:
                            uid_delete_verified = _verify_uid_precondition_delete(
                                kc,
                                namespace,
                                run_id,
                                owner_token,
                                cleanup_errors,
                                secret=pg_password,
                                reconcile_delay_s=reconcile_delay_s,
                            )
                        except _StartupProbeCreateError as probe_exc:
                            uid_delete_verified = probe_exc.uid_delete_verified
                        except Exception:  # pylint: disable=broad-exception-caught
                            uid_delete_verified = False
                raise ns_exc
        if run_cfg.cleanup:
            try:
                uid_delete_verified = _verify_uid_precondition_delete(
                    kc,
                    namespace,
                    run_id,
                    owner_token,
                    cleanup_errors,
                    secret=pg_password,
                    reconcile_delay_s=reconcile_delay_s,
                )
            except _StartupProbeCreateError as probe_exc:
                uid_delete_verified = probe_exc.uid_delete_verified
                raise
        bq_idle_timeout = compute_bq_idle_timeout_seconds(run_cfg.restore_timeout)
        mocks = build_mock_service_manifests(
            namespace,
            run_cfg.image,
            run_cfg.token_ttl_seconds,
            postgres_image=run_cfg.postgres_image,
            run_id=run_id,
            postgres_password=pg_password or None,
            bq_idle_timeout_seconds=bq_idle_timeout,
            owner_token=owner_token,
        )
        mock_markers = {
            "grpc": (_mock_resource_name("sdk-grpc-srv", run_id), "MOCK_GRPC_READY"),
            "otel": (_mock_resource_name("sdk-otel-collector", run_id), "MOCK_OTEL_READY"),
            "wandb": (_mock_resource_name("sdk-wandb-mock", run_id), "MOCK_WANDB_READY"),
            "token_refresh": (_mock_resource_name("sdk-token-mock", run_id), "MOCK_TOKEN_READY"),
            "bigquery": (_mock_resource_name("sdk-bigquery-mock", run_id), "MOCK_BIGQUERY_READY"),
            "postgres": (_mock_resource_name("sdk-postgres-srv", run_id), "MOCK_POSTGRES_READY"),
        }
        for case in run_cfg.cases:
            if case in mocks:
                for obj in mocks[case]:
                    _create_owned_obj(kc, obj, owner_token, created_mocks, secret=pg_password)
        for case in run_cfg.cases:
            if case in mock_markers:
                pod_name, marker = mock_markers[case]
                _wait_mock_ready(kc, namespace, pod_name, marker)
                if case == "postgres":
                    pg_entry = next(
                        (e for e in reversed(created_mocks) if e.kind == "pod" and e.name == pod_name),
                        None,
                    )
                    pg_uid = pg_entry.uid if pg_entry is not None else ""
                    pg_img_id = _resolve_pod_image_id(kc, namespace, pod_name, "server", expected_uid=pg_uid)
                    if pg_img_id:
                        resolved_image_ids["postgres_image"] = pg_img_id
        for case in run_cfg.cases:
            results.append(
                _run_single_case(
                    kc,
                    run_cfg,
                    case,
                    run_id,
                    source_node,
                    created_jobs=created_jobs,
                    cleanup_errors=cleanup_errors,
                    resolved_image_ids=resolved_image_ids,
                    owner_token=owner_token,
                    secret=pg_password,
                    reconcile_delay_s=reconcile_delay_s,
                )
            )
    except Exception as exc:  # pylint: disable=broad-exception-caught
        setup_error = _sanitize_redacted(exc, 400, pg_password)
    finally:
        if run_cfg.cleanup:
            if not uid_delete_verified:
                for entry in tracked_ns + created_jobs + created_mocks:
                    _record_cleanup_error(
                        f"CLEANUP_SKIPPED_UNVERIFIED_DELETE {entry.kind}/{entry.name} uid={entry.uid or 'missing'}",
                        cleanup_errors,
                        pg_password,
                    )
            elif tracked_ns:
                for ns_entry in tracked_ns:
                    _delete_owned_resource(
                        kc,
                        "",
                        "namespace",
                        ns_entry.name,
                        ns_entry.uid,
                        cleanup_errors,
                        owner_token=ns_entry.owner_token,
                        secret=pg_password,
                        reconcile_delay_s=reconcile_delay_s,
                    )
            else:
                for job_entry in created_jobs:
                    _cleanup_owned_job(
                        kc,
                        namespace,
                        job_entry,
                        cleanup_errors,
                        secret=pg_password,
                        reconcile_delay_s=reconcile_delay_s,
                    )
                for mock_entry in reversed(created_mocks):
                    _delete_owned_mock(
                        kc,
                        namespace,
                        mock_entry.kind,
                        mock_entry.name,
                        mock_entry.uid,
                        cleanup_errors,
                        owner_token=mock_entry.owner_token,
                        secret=pg_password,
                        reconcile_delay_s=reconcile_delay_s,
                    )

    if resolved_image_ids:
        images_meta["resolved_image_ids"] = resolved_image_ids
    report = build_report(
        run_cfg.context,
        namespace,
        run_cfg.cases,
        results,
        dry_run=False,
        run_id=run_id,
        setup_error=setup_error,
        cleanup_errors=cleanup_errors,
        images=images_meta,
    )
    report = _redact_secret(report, pg_password)
    cleaned = save_sanitized_report(report, run_cfg.output)
    return (0 if cleaned["overall_status"] == "PASS" else 1), cleaned


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the 10-case Real-SDK cross-node checkpoint/restore live gate for Hibernaut.",
    )
    parser.add_argument("--context", default="", help="kubectl context name targeting the 2-node cluster.")
    parser.add_argument(
        "--namespace",
        default=None,
        help=f"Shared test namespace (never deleted; default: create private {DEFAULT_NAMESPACE}-<run_id>).",
    )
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
    parser.add_argument(
        "--postgres-image",
        default=DEFAULT_POSTGRES_IMAGE,
        help=f"PostgreSQL server image for the 'postgres' case (default: {DEFAULT_POSTGRES_IMAGE}).",
    )
    parser.add_argument(
        "--allow-unpinned-override",
        action="store_true",
        help="Allow --image or --postgres-image overrides without an @sha256: digest (emits a warning).",
    )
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
        namespace_explicit = ns.namespace is not None
        namespace = validate_namespace_name(ns.namespace) if namespace_explicit else ""
    except ValueError as exc:
        parser.error(str(exc))
    if ns.token_ttl < 1:
        parser.error("--token-ttl must be >= 1")
    if ns.token_wait <= ns.token_ttl:
        parser.error("--token-wait must be strictly greater than --token-ttl")
    if not ns.image.strip():
        parser.error("--image must not be empty")
    if not ns.postgres_image.strip():
        parser.error("--postgres-image must not be empty")
    for flag_name, img_val in (("--image", ns.image.strip()), ("--postgres-image", ns.postgres_image.strip())):
        if not _IMAGE_DIGEST_RE.search(img_val):
            if not ns.allow_unpinned_override:
                parser.error(
                    f"{flag_name} must be pinned with an @sha256:<64-hex> digest "
                    "(pass --allow-unpinned-override for non-release testing)"
                )
            print(f"WARNING: {flag_name} is not pinned to an @sha256: digest: {img_val}", file=sys.stderr)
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
        postgres_image=ns.postgres_image.strip(),
        allow_unpinned_override=bool(ns.allow_unpinned_override),
        namespace_explicit=namespace_explicit,
    )


def main(argv: list[str] | None = None) -> int:
    cfg = parse_args(argv)
    rc, report = run_gate(cfg)
    print(json.dumps({"overall_status": report["overall_status"], "summary": report["summary"], "output": str(cfg.output)}))
    return rc


if __name__ == "__main__":
    sys.exit(main())
