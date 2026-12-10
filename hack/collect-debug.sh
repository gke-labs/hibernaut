#!/usr/bin/env bash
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

set -euo pipefail
umask 077

usage() {
  cat <<'EOF'
Usage:
  hack/collect-debug.sh [options]

Collects a sanitized GKE Hibernaut diagnostic bundle (Helm release status/values,
Hibernaut CRs, Pod specs/descriptions, workload controllers, Events, GPU node
conditions/allocatable capacity, controller/agent/init logs, and Prometheus
metrics) with sensitive tokens redacted before writing to disk.

Options:
  -n, --namespace <ns>          Target workload namespace (default: current kubectl namespace or "default")
  -w, --workload <name>         Optional workload / Job / Hibernaut name prefix filter
      --system-namespace <ns>   Hibernaut control-plane namespace (default: "hibernaut-system")
  -o, --output <path>           Output .tar.gz archive or directory path
                                (default: ./hibernaut-debug-<UTC-timestamp>.tar.gz)
      --tail <lines>            Max log lines per container (default: 2000)
      --redact-stdin            Read raw text/YAML/JSON from stdin, emit redacted output, and exit
      --dry-run                 Print the collection and redaction plan without contacting a cluster
  -h, --help                    Show this help message and exit

Examples:
  hack/collect-debug.sh --namespace tester-alice --workload spot-pytorch-fsdp-2gpu
  hack/collect-debug.sh --namespace tester-alice --output /tmp/hb-debug.tar.gz
  hack/collect-debug.sh --dry-run --namespace tester-alice --workload demo
EOF
}

NAMESPACE=""
WORKLOAD=""
SYSTEM_NS="hibernaut-system"
OUTPUT=""
TAIL_LINES="2000"
REDACT_STDIN="false"
DRY_RUN="false"

while [[ $# -gt 0 ]]; do
  case "$1" in
    -n|--namespace)
      [[ $# -ge 2 ]] || { echo "Error: $1 requires an argument" >&2; exit 1; }
      NAMESPACE="$2"
      shift 2
      ;;
    -w|--workload)
      [[ $# -ge 2 ]] || { echo "Error: $1 requires an argument" >&2; exit 1; }
      WORKLOAD="$2"
      shift 2
      ;;
    --system-namespace)
      [[ $# -ge 2 ]] || { echo "Error: $1 requires an argument" >&2; exit 1; }
      SYSTEM_NS="$2"
      shift 2
      ;;
    -o|--output)
      [[ $# -ge 2 ]] || { echo "Error: $1 requires an argument" >&2; exit 1; }
      OUTPUT="$2"
      shift 2
      ;;
    --tail)
      [[ $# -ge 2 ]] || { echo "Error: $1 requires an argument" >&2; exit 1; }
      TAIL_LINES="$2"
      shift 2
      ;;
    --redact-stdin)
      REDACT_STDIN="true"
      shift
      ;;
    --dry-run)
      DRY_RUN="true"
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Error: unknown argument: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if [[ ! "${TAIL_LINES}" =~ ^[0-9]+$ ]]; then
  echo "Error: --tail must be a non-negative integer (got '${TAIL_LINES}')" >&2
  exit 1
fi

TIMESTAMP="$(date -u +%Y%m%dT%H%M%SZ)"
if [[ -z "${OUTPUT}" ]]; then
  OUTPUT="./hibernaut-debug-${TIMESTAMP}.tar.gz"
fi

if [[ "${DRY_RUN}" == "true" ]]; then
  EFFECTIVE_NS="${NAMESPACE:-default}"
  OUTPUT_MODE="directory"
  if [[ "${OUTPUT}" == *.tar.gz || "${OUTPUT}" == *.tgz ]]; then
    OUTPUT_MODE="archive (.tar.gz)"
  fi
  cat <<EOF
[dry-run] GKE Hibernaut diagnostic collection plan (no files or directories created)
  timestamp_utc:     ${TIMESTAMP}
  workload_ns:       ${EFFECTIVE_NS}
  workload_filter:   ${WORKLOAD:-<all>}
  system_ns:         ${SYSTEM_NS}
  controller_selector: app=hibernaut-controller
  agent_selector:      app in (hibernaut-agent,hibernaut-agent-cpu)
  log_tail_lines:    ${TAIL_LINES}
  output_target:     ${OUTPUT} (${OUTPUT_MODE})

[dry-run] Artifacts to collect (best-effort; RBAC-denied cluster resources recorded without aborting):
  1. helm/status.txt, helm/values.yaml             <- helm status & helm get values <auto-detected-release|gke-hibernaut> -n ${SYSTEM_NS} --all
  2. namespace/hibernauts{-wide.txt,.yaml,-describe.txt} <- kubectl get/describe hibernauts -n ${EFFECTIVE_NS} (filtered by '${WORKLOAD:-*}')
  3. namespace/pods{-wide.txt,.yaml,-describe.txt} <- kubectl get/describe pods -n ${EFFECTIVE_NS} (filtered by '${WORKLOAD:-*}')
  4. namespace/{jobs.batch,statefulsets.apps,jobsets.jobset.x-k8s.io,pytorchjobs.kubeflow.org,workloads.kueue.x-k8s.io}.yaml
  5. namespace/events.txt, system/events.txt       <- kubectl get events --sort-by=.lastTimestamp
  6. cluster/nodes-wide.txt, nodes-gpu-summary.txt <- kubectl get nodes, computeclasses, mutatingwebhookconfigurations, VAPs
  7. logs/pod-*-hibernaut-*.log                    <- hibernaut-{cuinterpose,control,restore}-init logs in ${EFFECTIVE_NS}
  8. logs/<ctrl>.log, metrics/<ctrl>-metrics.txt   <- pods -n ${SYSTEM_NS} -l app=hibernaut-controller (--tail=${TAIL_LINES}) & :2112/metrics
  9. logs/<agent>.log, metrics/<agent>-metrics.txt <- pods -n ${SYSTEM_NS} -l 'app in (hibernaut-agent,hibernaut-agent-cpu)' (--tail=${TAIL_LINES}) & :2113/metrics (proxy/port-forward/exec loopback fallback)

[dry-run] Mandatory redaction filters & owner-only file permissions (umask 077) applied before archiving:
  - Authorization: Bearer / AWS4-HMAC-SHA256           -> Authorization: <scheme> [REDACTED]
  - Bearer JWT / OAuth2 (eyJ*, ya29.*) & bare ya29.*   -> [REDACTED]
  - URL userinfo & GCS/S3 signed-URL/pagination params -> [REDACTED]
  - AWS_* static keys & X-Amz-{Security-Token,Signature,Credential} -> [REDACTED]
  - All httpHeaders[].value entries (incl. prestop)    -> [REDACTED]
  - {prestop,manifest}-hmac-key (incl. previous-*)     -> [REDACTED]
  - kubectl.kubernetes.io/last-applied-configuration   -> [REDACTED_LAST_APPLIED_CONFIGURATION]
  - Secret data/stringData, container env[].value & Helm extraEnv -> [REDACTED] (outside explicit diagnostic name allowlist)
EOF
  exit 0
fi

if ! command -v python3 >/dev/null 2>&1; then
  echo "Error: python3 is required in PATH for diagnostic bundle redaction" >&2
  exit 1
fi

# Redact sensitive bearer tokens, prestop HMAC tokens, secret keys,
# last-applied-configuration annotations, Helm extraEnv lists, and non-allowlisted
# user container env values from stdin using structural JSON/YAML parsing plus a
# hardened line-by-line fallback.
sanitize_stream() {
  python3 -c '
import json
import re
import sys

try:
    import yaml
    HAS_YAML = True
except Exception:
    HAS_YAML = False

EXACT_SAFE_ENV_NAMES = {
    "HIBERNAUT_AGENT_PORT",
    "HIBERNAUT_AGENT_NAME",
    "HIBERNAUT_NODE_NAME",
    "HIBERNAUT_NODE_CLASS",
    "HIBERNAUT_POD_NAMESPACE",
    "HIBERNAUT_DEFER_SOURCE_KILL",
    "HIBERNAUT_PAUSE_NVML_COLLECTORS",
    "HIBERNAUT_RESTORE_INTERRUPTION_BACKOFF_FLOOR",
    "HIBERNAUT_STORAGE_PROVIDER",
    "HIBERNAUT_DEFAULT_MAX_FALLBACK_SNAPSHOTS",
    "HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE",
    "HIBERNAUT_SUSPENDED_POD_RETENTION_SECONDS",
    "GCS_PROTOCOL",
    "GCS_BUCKET",
    "GCS_LOCAL_BUCKET",
    "GCS_ALLOWED_BUCKETS",
    "GCS_PREFIX",
    "S3_BUCKET",
    "S3_REGION",
    "S3_FORCE_PATH_STYLE",
    "S3_ALLOW_INSECURE_HTTP",
    "S3_ALLOWED_BUCKETS",
    "NVIDIA_VISIBLE_DEVICES",
    "NVIDIA_DRIVER_CAPABILITIES",
    "CUDA_VISIBLE_DEVICES",
    "NCCL_DEBUG",
    "NCCL_SOCKET_IFNAME",
    "NCCL_IB_DISABLE",
    "OMP_NUM_THREADS",
    "PYTHONUNBUFFERED",
    "PATH",
    "LD_LIBRARY_PATH",
    "POD_NAME",
    "POD_NAMESPACE",
    "POD_UID",
    "NODE_NAME",
    "RUNTIME_ENDPOINT",
    "METRICS_ADDR",
    "CONTROLLER_ADDR",
    "TMPFS_DIR",
}

LAST_APPLIED_KEY = "kubectl.kubernetes.io/last-applied-configuration"
SENSITIVE_KEY_RE = re.compile(
    r"(?i)^((?:previous-)?(?:prestop|manifest)-hmac-key|hibernaut_(?:previous_)?(?:prestop|manifest)_hmac_key|access_token|x-hibernaut-prestop-token|authorization|x-goog-signature|x-goog-credential|x-amz-security-token|x-amz-signature|x-amz-credential|continuation-token|aws_access_key_id|aws_secret_access_key|aws_session_token|accesskeyid|secretaccesskey|sessiontoken)$"
)

INLINE_SUBS = [
    (re.compile(r"([Aa]uthorization:\s*[Bb]earer\s+)[^\"'\''\s,}]+"), r"\1[REDACTED]"),
    (re.compile(r"(?i)(authorization[\"'\'']?\s*[:=]\s*[\"'\'']?aws4-hmac-sha256\s+)[^\"'\''\r\n\]}]+"), r"\1[REDACTED]"),
    (re.compile(r"(?i)(\baws4-hmac-sha256\s+credential=)[^\"'\''\r\n\]}]+"), r"\1[REDACTED]"),
    (re.compile(r"([Bb]earer\s+)(?:eyJ|ya29\.)[A-Za-z0-9._-]+"), r"\1[REDACTED]"),
    (re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b"), "[REDACTED]"),
    (re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://)([^/?#\s\"'\'',;<>()\[\]{}]+)@"), r"\1[REDACTED]@"),
    (re.compile(r"(?i)([?&](?:access_token|x-goog-signature|x-goog-credential|x-amz-security-token|x-amz-signature|x-amz-credential|awsaccesskeyid|continuation-token|sig|signature|upload_id|pagetoken)=)[^&\"'\''\s,}]+"), r"\1[REDACTED]"),
    (re.compile(r"(?i)(<(?:Next)?ContinuationToken>)[^<]+(</(?:Next)?ContinuationToken>)"), r"\1[REDACTED]\2"),
    (re.compile(r"\bya29\.[A-Za-z0-9._-]+"), "[REDACTED]"),
    (re.compile(r"(?i)(x-hibernaut-prestop-token[\"'\'']?\s*[:=]\s*[\"'\'']?)[^\"'\''\s,&}]+"), r"\1[REDACTED]"),
    (re.compile(r"(?i)\b((?:x-amz-security-token|x-amz-signature|x-amz-credential|continuation-token|aws_access_key_id|aws_secret_access_key|aws_session_token)[\"'\'']?\s*[:=]\s*[\"'\'']?)[^\"'\''\s,&}]+"), r"\1[REDACTED]"),
    (re.compile(r"(\"access_token\"\s*:\s*\")[^\"]+"), r"\1[REDACTED]"),
    (re.compile(r"(?i)((?:(?:previous-)?(?:prestop|manifest)-hmac-key|hibernaut_(?:previous_)?(?:prestop|manifest)_hmac_key)[\"'\'']?\s*[:=]\s*[\"'\'']?)[^\"'\''\s,&}]+"), r"\1[REDACTED]"),
]

VALID_YAML_TOP_KEY_RE = re.compile(
    r"^(?:[A-Za-z_][A-Za-z0-9_./-]*|USER-SUPPLIED VALUES|COMPUTED VALUES)$"
)

YAML_ENV_BLOCK_RE = re.compile(r"^(\s*(?:-\s+)?)(env|extraEnv|httpHeaders):\s*$")
YAML_LAST_APPLIED_RE = re.compile(
    r"^(\s*(?:Annotations:\s+)?)(\"?kubectl\.kubernetes\.io/last-applied-configuration\"?\s*:)(.*)$"
)
YAML_KIND_SECRET_RE = re.compile(r"^(\s*(?:-\s+)?)kind:\s*[\"'\'']?Secret[\"'\'']?\s*$")
YAML_SECRET_MAP_RE = re.compile(r"^(\s*)(data|stringData):\s*$")
YAML_SECRET_ENTRY_RE = re.compile(r"^(\s+[A-Za-z0-9_./-]+:\s*)(.+)$")
DESC_ENV_BLOCK_RE = re.compile(r"^(\s*)Environment:\s*$")
DESC_ENV_ENTRY_RE = re.compile(r"^(\s+)([A-Za-z_][A-Za-z0-9_.-]*):(\s*)(.*)$")

def apply_inline_subs(text: str) -> str:
    out_lines = []
    for raw_line in text.splitlines(keepends=True):
        has_nl = raw_line.endswith("\n")
        line = raw_line[:-1] if has_nl else raw_line
        for pat, repl in INLINE_SUBS:
            line = pat.sub(repl, line)
        out_lines.append(line + ("\n" if has_nl else ""))
    return "".join(out_lines)

def unquote_yaml_scalar(raw: str) -> str:
    s = raw.strip()
    if len(s) >= 2 and ((s[0] == "\"" and s[-1] == "\"") or (s[0] == "'\''" and s[-1] == "'\''")):
        return s[1:-1]
    return s

def redact_env_list(env_list) -> None:
    if not isinstance(env_list, list):
        return
    for item in env_list:
        if isinstance(item, dict) and "value" in item:
            if item.get("name") not in EXACT_SAFE_ENV_NAMES:
                item["value"] = "[REDACTED]"

def redact_http_headers_list(hdr_list) -> None:
    if not isinstance(hdr_list, list):
        return
    for item in hdr_list:
        if isinstance(item, dict) and "value" in item:
            item["value"] = "[REDACTED]"

def redact_secret_dict(obj: dict) -> None:
    for sec_field in ("data", "stringData"):
        sec_map = obj.get(sec_field)
        if isinstance(sec_map, dict):
            for sk in list(sec_map.keys()):
                sec_map[sk] = "[REDACTED]"

def redact_obj(obj) -> None:
    if isinstance(obj, list):
        for idx, elem in enumerate(obj):
            if isinstance(elem, str):
                obj[idx] = apply_inline_subs(elem)
            else:
                redact_obj(elem)
        return
    if not isinstance(obj, dict):
        return

    meta = obj.get("metadata")
    if isinstance(meta, dict):
        anns = meta.get("annotations")
        if isinstance(anns, dict) and LAST_APPLIED_KEY in anns:
            anns[LAST_APPLIED_KEY] = "[REDACTED_LAST_APPLIED_CONFIGURATION]"
    if LAST_APPLIED_KEY in obj:
        obj[LAST_APPLIED_KEY] = "[REDACTED_LAST_APPLIED_CONFIGURATION]"

    kind = obj.get("kind")
    if kind == "Secret":
        redact_secret_dict(obj)
    elif kind == "SecretList" and isinstance(obj.get("items"), list):
        for sec_item in obj["items"]:
            if isinstance(sec_item, dict):
                redact_secret_dict(sec_item)

    for ctr_field in ("containers", "initContainers", "ephemeralContainers"):
        ctrs = obj.get(ctr_field)
        if isinstance(ctrs, list):
            for ctr in ctrs:
                if isinstance(ctr, dict) and "env" in ctr:
                    redact_env_list(ctr.get("env"))

    for env_key in ("env", "extraEnv"):
        env_val = obj.get(env_key)
        if isinstance(env_val, list):
            redact_env_list(env_val)
        elif isinstance(env_val, dict):
            for ek in list(env_val.keys()):
                if ek not in EXACT_SAFE_ENV_NAMES:
                    env_val[ek] = "[REDACTED]"

    if isinstance(obj.get("httpHeaders"), list):
        redact_http_headers_list(obj.get("httpHeaders"))

    if "value" in obj and isinstance(obj.get("name"), str) and SENSITIVE_KEY_RE.match(obj["name"]):
        obj["value"] = "[REDACTED]"

    for k in list(obj.keys()):
        if isinstance(k, str) and SENSITIVE_KEY_RE.match(k):
            obj[k] = "[REDACTED]"
        elif isinstance(obj[k], str):
            obj[k] = apply_inline_subs(obj[k])
        else:
            redact_obj(obj[k])

def looks_like_non_yaml_text(body: str) -> bool:
    has_apiversion = bool(re.search(r"(?m)^apiVersion:\s*\S", body))
    if not has_apiversion:
        if re.search(r"(?m)^\s*Environment:\s*$", body):
            return True
        if re.match(r"\AName:\s+", body) and re.search(r"(?m)^(?:Namespace|Labels|Events|Containers):", body):
            return True
        if re.match(r"\ANAME:\s+", body) and re.search(r"(?m)^STATUS:\s+", body):
            return True
    return False

def try_structural_redact(body: str):
    stripped = body.strip()
    if not stripped:
        return None
    trailing_nl = "\n" if body.endswith("\n") else ""

    if stripped[0] in ("{", "["):
        try:
            parsed_json = json.loads(stripped)
            if isinstance(parsed_json, (dict, list)):
                redact_obj(parsed_json)
                dumped = json.dumps(parsed_json, indent=2) + trailing_nl
                return apply_inline_subs(dumped)
        except Exception:
            pass

    if HAS_YAML and not looks_like_non_yaml_text(body):
        helm_hdr_m = re.match(r"\A((?:USER-SUPPLIED VALUES|COMPUTED VALUES):\s*\n)", body)
        yaml_prefix = helm_hdr_m.group(1) if helm_hdr_m else ""
        yaml_body = body[len(yaml_prefix):] if yaml_prefix else body
        try:
            docs = [d for d in yaml.safe_load_all(yaml_body) if d is not None]
            if docs and all(isinstance(d, (dict, list)) for d in docs):
                valid_shape = True
                for d in docs:
                    if isinstance(d, dict):
                        if not d:
                            continue
                        if not all(isinstance(k, str) and VALID_YAML_TOP_KEY_RE.match(k) for k in d.keys()):
                            valid_shape = False
                            break
                    elif isinstance(d, list):
                        if not d or not all(isinstance(x, (dict, list)) for x in d):
                            valid_shape = False
                            break
                if valid_shape:
                    for d in docs:
                        redact_obj(d)
                    dumped = yaml_prefix + yaml.safe_dump_all(docs, sort_keys=False)
                    if not trailing_nl and dumped.endswith("\n"):
                        dumped = dumped[:-1]
                    return apply_inline_subs(dumped)
        except Exception:
            pass

    return None

def flush_env_item(item_lines, block_kind: str, out_chunks: list) -> None:
    if not item_lines:
        return
    item_key_col = None
    m_first = re.match(r"^(\s*-\s+)([A-Za-z_][A-Za-z0-9_.-]*):", item_lines[0][0])
    if m_first:
        item_key_col = len(m_first.group(1))
    else:
        for ln, _ in item_lines[1:]:
            st = ln.lstrip(" ")
            if st and not st.startswith("#"):
                item_key_col = len(ln) - len(st)
                break

    if item_key_col is None:
        for ln, nl in item_lines:
            out_chunks.append(ln + nl)
        return

    env_name = None
    for idx, (ln, _) in enumerate(item_lines):
        if idx == 0:
            m_n = re.match(r"^(\s*-\s+)name:\s*(.+?)\s*$", ln)
        else:
            m_n = re.match(r"^(\s+)name:\s*(.+?)\s*$", ln)
        if m_n and len(m_n.group(1)) == item_key_col:
            env_name = unquote_yaml_scalar(m_n.group(2))
            break

    allowed = (block_kind in ("env", "extraEnv")) and (env_name in EXACT_SAFE_ENV_NAMES)
    if allowed:
        for ln, nl in item_lines:
            out_chunks.append(ln + nl)
        return

    skip_multiline_val = False
    for idx, (ln, nl) in enumerate(item_lines):
        st = ln.lstrip(" ")
        ind = len(ln) - len(st)
        if skip_multiline_val:
            if st == "" or ind > item_key_col:
                continue
            skip_multiline_val = False

        if idx == 0:
            m_v = re.match(r"^(\s*-\s+)(value:\s*)(.*)$", ln)
        else:
            m_v = re.match(r"^(\s+)(value:\s*)(.*)$", ln)
        if m_v and len(m_v.group(1)) == item_key_col:
            out_chunks.append(f"{m_v.group(1)}{m_v.group(2)}\"[REDACTED]\"{nl}")
            skip_multiline_val = True
            continue

        out_chunks.append(ln + nl)

def sanitize_lines_fallback(body: str) -> str:
    out_chunks = []
    env_key_col = None
    env_block_kind = None
    item_dash_col = None
    current_item_lines = []

    skip_last_applied_indent = None
    desc_env_indent = None
    skip_desc_cont_indent = None
    secret_obj_indent = None
    secret_map_indent = None
    skip_secret_val_indent = None

    for raw_line in body.splitlines(keepends=True):
        has_nl = raw_line.endswith("\n")
        nl = "\n" if has_nl else ""
        line = raw_line[:-1] if has_nl else raw_line
        for pat, repl in INLINE_SUBS:
            line = pat.sub(repl, line)

        stripped = line.lstrip(" ")
        indent = len(line) - len(stripped)

        if skip_last_applied_indent is not None:
            if stripped == "" or indent > skip_last_applied_indent:
                continue
            skip_last_applied_indent = None

        if env_key_col is not None:
            if stripped == "" or stripped.startswith("#"):
                if current_item_lines:
                    current_item_lines.append((line, nl))
                else:
                    out_chunks.append(line + nl)
                continue
            exits_env = (
                indent < env_key_col
                or (indent == env_key_col and not (stripped == "-" or stripped.startswith("- ")))
                or (item_dash_col is not None and indent < item_dash_col)
            )
            if exits_env:
                flush_env_item(current_item_lines, env_block_kind, out_chunks)
                current_item_lines = []
                env_key_col = None
                env_block_kind = None
                item_dash_col = None
            else:
                if stripped == "-" or stripped.startswith("- "):
                    if item_dash_col is None:
                        item_dash_col = indent
                    if indent == item_dash_col:
                        flush_env_item(current_item_lines, env_block_kind, out_chunks)
                        current_item_lines = [(line, nl)]
                        continue
                current_item_lines.append((line, nl))
                continue

        if stripped == "---":
            secret_obj_indent = None
            secret_map_indent = None
            skip_secret_val_indent = None
        elif secret_obj_indent is not None and stripped != "" and not stripped.startswith("#"):
            if indent < secret_obj_indent or (
                indent < secret_obj_indent and stripped.startswith("-")
            ) or (secret_obj_indent >= 2 and indent == secret_obj_indent - 2 and stripped.startswith("- ")):
                secret_obj_indent = None
                secret_map_indent = None
                skip_secret_val_indent = None

        m_ksec = YAML_KIND_SECRET_RE.match(line)
        if m_ksec:
            secret_obj_indent = len(m_ksec.group(1))
            secret_map_indent = None
            skip_secret_val_indent = None
        elif secret_obj_indent is not None:
            if skip_secret_val_indent is not None:
                if stripped == "" or indent > skip_secret_val_indent:
                    continue
                skip_secret_val_indent = None
            if indent == secret_obj_indent and stripped != "" and not stripped.startswith("#"):
                m_smap = YAML_SECRET_MAP_RE.match(line)
                secret_map_indent = len(m_smap.group(1)) if m_smap else None
            elif secret_map_indent is not None and indent > secret_map_indent and not stripped.startswith("#"):
                m_sec = YAML_SECRET_ENTRY_RE.match(line)
                if m_sec:
                    out_chunks.append(f"{m_sec.group(1)}\"[REDACTED]\"{nl}")
                    skip_secret_val_indent = indent
                    continue

        m_la = YAML_LAST_APPLIED_RE.match(line)
        if m_la:
            la_indent, la_key, _ = m_la.groups()
            if la_key.startswith("\""):
                out_chunks.append(f"{la_indent}{la_key} \"[REDACTED_LAST_APPLIED_CONFIGURATION]\"{nl}")
            else:
                out_chunks.append(f"{la_indent}{la_key} [REDACTED_LAST_APPLIED_CONFIGURATION]{nl}")
            skip_last_applied_indent = len(la_indent)
            continue

        if desc_env_indent is not None and stripped != "":
            if indent <= desc_env_indent:
                desc_env_indent = None
                skip_desc_cont_indent = None

        m_yblock = YAML_ENV_BLOCK_RE.match(line)
        if m_yblock:
            env_key_col = len(m_yblock.group(1))
            env_block_kind = m_yblock.group(2)
            item_dash_col = None
            current_item_lines = []
            out_chunks.append(line + nl)
            continue

        m_dblock = DESC_ENV_BLOCK_RE.match(line)
        if m_dblock:
            desc_env_indent = len(m_dblock.group(1))
            skip_desc_cont_indent = None
            out_chunks.append(line + nl)
            continue

        if desc_env_indent is not None and stripped != "":
            if skip_desc_cont_indent is not None and indent > skip_desc_cont_indent:
                continue
            skip_desc_cont_indent = None
            m_dentry = DESC_ENV_ENTRY_RE.match(line)
            if m_dentry:
                d_indent, var_name, sep, val = m_dentry.groups()
                val_stripped = val.strip()
                is_ref = (
                    val_stripped == ""
                    or val_stripped == "<none>"
                    or val_stripped.startswith("<set to ")
                    or bool(re.search(r"\(v1:[A-Za-z0-9_.-]+\)\s*$", val_stripped))
                )
                if var_name not in EXACT_SAFE_ENV_NAMES and not is_ref:
                    pad = sep if sep else " "
                    line = f"{d_indent}{var_name}:{pad}[REDACTED]"
                    skip_desc_cont_indent = len(d_indent)
            out_chunks.append(line + nl)
            continue

        out_chunks.append(line + nl)

    if env_key_col is not None and current_item_lines:
        flush_env_item(current_item_lines, env_block_kind, out_chunks)

    return "".join(out_chunks)

raw_input = sys.stdin.read()
if raw_input:
    all_lines = raw_input.splitlines(keepends=True)
    hdr_idx = 0
    while hdr_idx < len(all_lines) and all_lines[hdr_idx].startswith(("# Command: ", "# Captured-UTC: ")):
        hdr_idx += 1
    ftr_idx = len(all_lines)
    if ftr_idx > hdr_idx and all_lines[ftr_idx - 1].startswith("# [non-zero exit or RBAC forbidden for:"):
        ftr_idx -= 1

    header = apply_inline_subs("".join(all_lines[:hdr_idx]))
    body = "".join(all_lines[hdr_idx:ftr_idx])
    footer = apply_inline_subs("".join(all_lines[ftr_idx:]))

    redacted_body = try_structural_redact(body)
    if redacted_body is None:
        redacted_body = sanitize_lines_fallback(body)

    sys.stdout.write(header + redacted_body + footer)
'
}

if [[ "${REDACT_STDIN}" == "true" ]]; then
  sanitize_stream
  exit 0
fi

if ! command -v kubectl >/dev/null 2>&1; then
  echo "Error: kubectl is required in PATH" >&2
  exit 1
fi

if [[ -z "${NAMESPACE}" ]]; then
  NAMESPACE="$(kubectl config view --minify --output 'jsonpath={..namespace}' 2>/dev/null || true)"
  NAMESPACE="${NAMESPACE:-default}"
fi

run_capture() {
  local outfile="$1"
  shift
  mkdir -p "$(dirname "${outfile}")"
  {
    echo "# Command: $*"
    echo "# Captured-UTC: $(date -u +%FT%TZ)"
    "$@" 2>&1 || echo "# [non-zero exit or RBAC forbidden for: $*]"
  } | sanitize_stream > "${outfile}"
}

STAGE_ROOT="$(mktemp -d)"
chmod 700 "${STAGE_ROOT}"
cleanup() {
  rm -rf "${STAGE_ROOT}"
}
trap cleanup EXIT

# Scrape http://127.0.0.1:<port>/metrics using pure bash /dev/tcp (zero curl/wget dependency).
scrape_loopback_http_metrics_devtcp() {
  local port="$1"
  local read_timeout="${HIBERNAUT_DEBUG_DEVTCP_READ_TIMEOUT:-4}"
  bash -c '
    port="$1"
    read_timeout="$2"
    exec 3<>"/dev/tcp/127.0.0.1/${port}" || exit 1
    printf "GET /metrics HTTP/1.0\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n" >&3 || exit 1
    in_body=0
    while IFS= read -t "${read_timeout}" -r line <&3 || [[ -n "${line}" ]]; do
      line="${line%$'\''\r'\''}"
      if [[ "${in_body}" -eq 1 ]]; then
        printf "%s\n" "${line}"
      elif [[ -z "${line}" ]]; then
        in_body=1
      fi
    done
    exec 3<&- 3>&-
  ' _ "${port}" "${read_timeout}" 2>/dev/null
}

# Collect hibernaut-agent Prometheus metrics cleanly even when :2113 is bound
# strictly to host loopback (127.0.0.1:2113): try apiserver pod/node proxy first,
# then short-lived kubectl port-forward with an 8s (16 x 0.5s) readiness poll +
# curl / pure-bash /dev/tcp/127.0.0.1:<port> fallback, then kubectl exec via
# wget / curl / pure-bash /dev/tcp/127.0.0.1/2113, skipping cleanly if RBAC forbids access.
capture_agent_metrics() {
  local apod="$1"
  local anode="$2"
  local outfile="$3"
  local raw_tmp="${STAGE_ROOT}/raw-agent-metrics-${apod}.txt"
  local pf_log="${STAGE_ROOT}/pf-agent-metrics-${apod}.log"
  local pf_pid=""
  local pf_port=""
  local pf_polls="${HIBERNAUT_DEBUG_PF_POLLS:-16}"
  local pf_sleep="${HIBERNAUT_DEBUG_PF_SLEEP:-0.5}"
  local poll_idx=0
  local captured_via=""

  mkdir -p "$(dirname "${outfile}")"
  : > "${raw_tmp}"

  if kubectl get --raw "/api/v1/namespaces/${SYSTEM_NS}/pods/${apod}:2113/proxy/metrics" > "${raw_tmp}" 2>/dev/null \
    && grep -q '^hibernaut_' "${raw_tmp}" 2>/dev/null; then
    captured_via="kubectl get --raw /api/v1/namespaces/${SYSTEM_NS}/pods/${apod}:2113/proxy/metrics"
  fi

  if [[ -z "${captured_via}" && -n "${anode}" ]]; then
    : > "${raw_tmp}"
    if kubectl get --raw "/api/v1/nodes/${anode}:2113/proxy/metrics" > "${raw_tmp}" 2>/dev/null \
      && grep -q '^hibernaut_' "${raw_tmp}" 2>/dev/null; then
      captured_via="kubectl get --raw /api/v1/nodes/${anode}:2113/proxy/metrics"
    fi
  fi

  if [[ -z "${captured_via}" ]]; then
    : > "${raw_tmp}"
    : > "${pf_log}"
    kubectl port-forward -n "${SYSTEM_NS}" "pod/${apod}" ":2113" > "${pf_log}" 2>&1 &
    pf_pid="$!"
    poll_idx=0
    while [[ "${poll_idx}" -lt "${pf_polls}" ]]; do
      poll_idx=$((poll_idx + 1))
      if [[ -z "${pf_port}" ]]; then
        pf_port="$(sed -n 's/.*127\.0\.0\.1:\([0-9][0-9]*\)[[:space:]]*->.*/\1/p' "${pf_log}" 2>/dev/null | head -n 1)"
      fi
      if [[ -n "${pf_port}" ]]; then
        : > "${raw_tmp}"
        if [[ "${HIBERNAUT_DEBUG_FORCE_DEVTCP:-false}" != "true" ]] && command -v curl >/dev/null 2>&1; then
          curl -sf --max-time 4 "http://127.0.0.1:${pf_port}/metrics" > "${raw_tmp}" 2>/dev/null || true
        fi
        if ! grep -q '^hibernaut_' "${raw_tmp}" 2>/dev/null; then
          scrape_loopback_http_metrics_devtcp "${pf_port}" > "${raw_tmp}" || true
        fi
        if ! grep -q '^hibernaut_' "${raw_tmp}" 2>/dev/null && [[ "${HIBERNAUT_DEBUG_FORCE_DEVTCP:-false}" != "true" ]]; then
          python3 - "${pf_port}" > "${raw_tmp}" 2>/dev/null <<'PY' || true
import sys, urllib.request
port = sys.argv[1]
with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=4) as resp:
    sys.stdout.write(resp.read().decode("utf-8", errors="replace"))
PY
        fi
        if grep -q '^hibernaut_' "${raw_tmp}" 2>/dev/null; then
          captured_via="kubectl port-forward -n ${SYSTEM_NS} pod/${apod} :2113 -> http://127.0.0.1:2113/metrics"
          break
        fi
      fi
      if ! kill -0 "${pf_pid}" 2>/dev/null; then
        break
      fi
      sleep "${pf_sleep}"
    done
    if [[ -n "${pf_pid}" ]]; then
      kill "${pf_pid}" 2>/dev/null || true
      wait "${pf_pid}" 2>/dev/null || true
    fi
  fi

  if [[ -z "${captured_via}" ]]; then
    : > "${raw_tmp}"
    if kubectl exec -n "${SYSTEM_NS}" "${apod}" -- /bin/sh -c '
      if command -v wget >/dev/null 2>&1; then
        wget -qO- http://127.0.0.1:2113/metrics
      elif command -v curl >/dev/null 2>&1; then
        curl -sf http://127.0.0.1:2113/metrics
      elif command -v bash >/dev/null 2>&1; then
        bash -c '\''
          exec 3<>/dev/tcp/127.0.0.1/2113 || exit 1
          printf "GET /metrics HTTP/1.0\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n" >&3 || exit 1
          in_body=0
          while IFS= read -t 4 -r line <&3 || [ -n "$line" ]; do
            cr=$(printf "\r")
            line="${line%$cr}"
            if [ "$in_body" -eq 1 ]; then
              printf "%s\n" "$line"
            elif [ -z "$line" ]; then
              in_body=1
            fi
          done
          exec 3<&- 3>&-
        '\''
      else
        exit 1
      fi
    ' > "${raw_tmp}" 2>/dev/null && grep -q '^hibernaut_' "${raw_tmp}" 2>/dev/null; then
      captured_via="kubectl exec -n ${SYSTEM_NS} ${apod} -- http://127.0.0.1:2113/metrics"
    fi
  fi

  {
    if [[ -n "${captured_via}" ]]; then
      echo "# Command: ${captured_via}"
      echo "# Captured-UTC: $(date -u +%FT%TZ)"
      cat "${raw_tmp}"
    else
      echo "# Command: agent loopback metrics (:2113/metrics) for ${apod} (${anode})"
      echo "# Captured-UTC: $(date -u +%FT%TZ)"
      echo "# [skipped: hibernaut-agent binds 127.0.0.1:2113 on loopback and pods/proxy, pods/portforward, and pods/exec were unavailable or RBAC-forbidden]"
    fi
  } | sanitize_stream > "${outfile}"

  rm -f "${raw_tmp}" "${pf_log}"
}

BUNDLE_NAME="hibernaut-debug-${TIMESTAMP}"
BUNDLE_DIR="${STAGE_ROOT}/${BUNDLE_NAME}"
mkdir -p "${BUNDLE_DIR}"/{meta,helm,namespace,system,cluster,logs,metrics}

cat <<EOF > "${BUNDLE_DIR}/meta/collection-info.txt"
captured_utc: ${TIMESTAMP}
namespace: ${NAMESPACE}
workload_filter: ${WORKLOAD:-<none>}
system_namespace: ${SYSTEM_NS}
tail_lines: ${TAIL_LINES}
EOF

# 1. Helm release status and values (best-effort if helm is installed and user has access)
if command -v helm >/dev/null 2>&1; then
  HELM_RELEASE="$(helm list -n "${SYSTEM_NS}" -q 2>/dev/null | head -n 1 || true)"
  HELM_NS="${SYSTEM_NS}"
  if [[ -z "${HELM_RELEASE}" && "${NAMESPACE}" != "${SYSTEM_NS}" ]]; then
    HELM_RELEASE="$(helm list -n "${NAMESPACE}" -q 2>/dev/null | head -n 1 || true)"
    if [[ -n "${HELM_RELEASE}" ]]; then
      HELM_NS="${NAMESPACE}"
    fi
  fi
  HELM_RELEASE="${HELM_RELEASE:-gke-hibernaut}"
  run_capture "${BUNDLE_DIR}/helm/status.txt" helm status "${HELM_RELEASE}" -n "${HELM_NS}"
  run_capture "${BUNDLE_DIR}/helm/values.yaml" helm get values "${HELM_RELEASE}" -n "${HELM_NS}" --all
else
  echo "# helm CLI not found in PATH" > "${BUNDLE_DIR}/helm/status.txt"
fi

# 2. Hibernaut CRs, Pods, Workloads, and Events in target namespace
if [[ -n "${WORKLOAD}" ]]; then
  kubectl get hibernauts -n "${NAMESPACE}" --no-headers -o custom-columns=":metadata.name" 2>/dev/null \
    | grep -F -- "${WORKLOAD}" > "${BUNDLE_DIR}/namespace/matched-hibernauts.txt" || true
  kubectl get pods -n "${NAMESPACE}" --no-headers -o custom-columns=":metadata.name" 2>/dev/null \
    | grep -F -- "${WORKLOAD}" > "${BUNDLE_DIR}/namespace/matched-pods.txt" || true
else
  kubectl get hibernauts -n "${NAMESPACE}" --no-headers -o custom-columns=":metadata.name" 2>/dev/null \
    > "${BUNDLE_DIR}/namespace/matched-hibernauts.txt" || true
  kubectl get pods -n "${NAMESPACE}" --no-headers -o custom-columns=":metadata.name" 2>/dev/null \
    > "${BUNDLE_DIR}/namespace/matched-pods.txt" || true
fi

MATCHED_HIBERNAUTS=()
while IFS= read -r hb_name || [[ -n "${hb_name}" ]]; do
  if [[ ! "${hb_name}" =~ ^[[:space:]]*$ ]]; then
    MATCHED_HIBERNAUTS+=("${hb_name}")
  fi
done < "${BUNDLE_DIR}/namespace/matched-hibernauts.txt"

MATCHED_PODS=()
while IFS= read -r pod_name || [[ -n "${pod_name}" ]]; do
  if [[ ! "${pod_name}" =~ ^[[:space:]]*$ ]]; then
    MATCHED_PODS+=("${pod_name}")
  fi
done < "${BUNDLE_DIR}/namespace/matched-pods.txt"

if [[ -n "${WORKLOAD}" ]]; then
  if [[ ${#MATCHED_HIBERNAUTS[@]} -gt 0 ]]; then
    run_capture "${BUNDLE_DIR}/namespace/hibernauts-wide.txt" kubectl get hibernauts ${MATCHED_HIBERNAUTS[@]+"${MATCHED_HIBERNAUTS[@]}"} -n "${NAMESPACE}" -o wide
    run_capture "${BUNDLE_DIR}/namespace/hibernauts.yaml" kubectl get hibernauts ${MATCHED_HIBERNAUTS[@]+"${MATCHED_HIBERNAUTS[@]}"} -n "${NAMESPACE}" -o yaml
    run_capture "${BUNDLE_DIR}/namespace/hibernauts-describe.txt" kubectl describe hibernauts ${MATCHED_HIBERNAUTS[@]+"${MATCHED_HIBERNAUTS[@]}"} -n "${NAMESPACE}"
  else
    for hb_out in hibernauts-wide.txt hibernauts.yaml hibernauts-describe.txt; do
      echo "# No Hibernaut resources matched workload filter '${WORKLOAD}' in namespace '${NAMESPACE}'" > "${BUNDLE_DIR}/namespace/${hb_out}"
    done
  fi
  if [[ ${#MATCHED_PODS[@]} -gt 0 ]]; then
    run_capture "${BUNDLE_DIR}/namespace/pods-wide.txt" kubectl get pods ${MATCHED_PODS[@]+"${MATCHED_PODS[@]}"} -n "${NAMESPACE}" -o wide
    run_capture "${BUNDLE_DIR}/namespace/pods.yaml" kubectl get pods ${MATCHED_PODS[@]+"${MATCHED_PODS[@]}"} -n "${NAMESPACE}" -o yaml
    run_capture "${BUNDLE_DIR}/namespace/pods-describe.txt" kubectl describe pods ${MATCHED_PODS[@]+"${MATCHED_PODS[@]}"} -n "${NAMESPACE}"
  else
    for pod_out in pods-wide.txt pods.yaml pods-describe.txt; do
      echo "# No Pods matched workload filter '${WORKLOAD}' in namespace '${NAMESPACE}'" > "${BUNDLE_DIR}/namespace/${pod_out}"
    done
  fi
else
  run_capture "${BUNDLE_DIR}/namespace/hibernauts-wide.txt" kubectl get hibernauts -n "${NAMESPACE}" -o wide
  run_capture "${BUNDLE_DIR}/namespace/hibernauts.yaml" kubectl get hibernauts -n "${NAMESPACE}" -o yaml
  run_capture "${BUNDLE_DIR}/namespace/hibernauts-describe.txt" kubectl describe hibernauts -n "${NAMESPACE}"
  run_capture "${BUNDLE_DIR}/namespace/pods-wide.txt" kubectl get pods -n "${NAMESPACE}" -o wide
  run_capture "${BUNDLE_DIR}/namespace/pods.yaml" kubectl get pods -n "${NAMESPACE}" -o yaml
  run_capture "${BUNDLE_DIR}/namespace/pods-describe.txt" kubectl describe pods -n "${NAMESPACE}"
fi
run_capture "${BUNDLE_DIR}/namespace/events.txt" kubectl get events -n "${NAMESPACE}" --sort-by=.lastTimestamp
run_capture "${BUNDLE_DIR}/namespace/resourcequotas.yaml" kubectl get resourcequotas -n "${NAMESPACE}" -o yaml

for kind in jobs.batch statefulsets.apps jobsets.jobset.x-k8s.io pytorchjobs.kubeflow.org workloads.kueue.x-k8s.io; do
  if [[ -n "${WORKLOAD}" ]]; then
    matched_objs_file="${STAGE_ROOT}/matched-${kind}.txt"
    kubectl get "${kind}" -n "${NAMESPACE}" --no-headers -o custom-columns=":metadata.name" 2>/dev/null \
      | grep -F -- "${WORKLOAD}" > "${matched_objs_file}" || true
    matched_objs=()
    while IFS= read -r obj_name || [[ -n "${obj_name}" ]]; do
      if [[ ! "${obj_name}" =~ ^[[:space:]]*$ ]]; then
        matched_objs+=("${obj_name}")
      fi
    done < "${matched_objs_file}"
    rm -f "${matched_objs_file}"
    if [[ ${#matched_objs[@]} -gt 0 ]]; then
      run_capture "${BUNDLE_DIR}/namespace/${kind}.yaml" kubectl get "${kind}" ${matched_objs[@]+"${matched_objs[@]}"} -n "${NAMESPACE}" -o yaml
    else
      echo "# No ${kind} resources matched workload filter '${WORKLOAD}' in namespace '${NAMESPACE}'" > "${BUNDLE_DIR}/namespace/${kind}.yaml"
    fi
  else
    run_capture "${BUNDLE_DIR}/namespace/${kind}.yaml" kubectl get "${kind}" -n "${NAMESPACE}" -o yaml
  fi
done

# 3. Workload Pod initContainer logs & node discovery
TARGET_NODES=""
while IFS= read -r pod || [[ -n "${pod}" ]]; do
  if [[ "${pod}" =~ ^[[:space:]]*$ ]]; then
    continue
  fi
  node_name="$(kubectl get pod "${pod}" -n "${NAMESPACE}" -o jsonpath='{.spec.nodeName}' 2>/dev/null || true)"
  if [[ -n "${node_name}" ]]; then
    case "${TARGET_NODES}" in
      *" ${node_name} "*) ;;
      *) TARGET_NODES="${TARGET_NODES} ${node_name} " ;;
    esac
  fi
  init_ctrs="$(kubectl get pod "${pod}" -n "${NAMESPACE}" -o jsonpath='{.spec.initContainers[*].name}' 2>/dev/null || true)"
  for ic in ${init_ctrs}; do
    if [[ "${ic}" == hibernaut-* ]]; then
      run_capture "${BUNDLE_DIR}/logs/pod-${pod}-${ic}.log" \
        kubectl logs "${pod}" -n "${NAMESPACE}" -c "${ic}" --tail="${TAIL_LINES}"
    fi
  done
done < "${BUNDLE_DIR}/namespace/matched-pods.txt"

# 4. Cluster GPU node summary & webhook / VAP metadata (best-effort)
run_capture "${BUNDLE_DIR}/cluster/nodes-wide.txt" kubectl get nodes -o wide
run_capture "${BUNDLE_DIR}/cluster/nodes-gpu-summary.txt" \
  kubectl get nodes -o custom-columns="NAME:.metadata.name,ZONE:.metadata.labels.topology\.kubernetes\.io/zone,COMPUTE_CLASS:.metadata.labels.cloud\.google\.com/compute-class,HB_ENABLED:.metadata.labels.hibernaut-enabled,GPUS:.status.allocatable.nvidia\.com/gpu,UNSCHEDULABLE:.spec.unschedulable"
run_capture "${BUNDLE_DIR}/cluster/computeclasses.yaml" kubectl get computeclasses -o yaml
run_capture "${BUNDLE_DIR}/cluster/webhooks-and-vap.yaml" \
  kubectl get mutatingwebhookconfigurations,validatingadmissionpolicies,validatingadmissionpolicybindings -o yaml

# 5. Control-plane namespace status, Events, controller logs/metrics, and agent logs/metrics (best-effort)
run_capture "${BUNDLE_DIR}/system/pods-wide.txt" kubectl get pods -n "${SYSTEM_NS}" -o wide
run_capture "${BUNDLE_DIR}/system/events.txt" kubectl get events -n "${SYSTEM_NS}" --sort-by=.lastTimestamp

CTRL_PODS="$(kubectl get pods -n "${SYSTEM_NS}" -l app=hibernaut-controller --no-headers -o custom-columns=':metadata.name' 2>/dev/null || true)"
if [[ -z "${CTRL_PODS}" ]]; then
  CTRL_PODS="$(kubectl get pods -n "${SYSTEM_NS}" --no-headers -o custom-columns=':metadata.name' 2>/dev/null | grep '^hibernaut-controller' || true)"
fi
for cpod in ${CTRL_PODS}; do
  run_capture "${BUNDLE_DIR}/logs/${cpod}.log" \
    kubectl logs "${cpod}" -n "${SYSTEM_NS}" --tail="${TAIL_LINES}"
  run_capture "${BUNDLE_DIR}/metrics/${cpod}-metrics.txt" \
    kubectl get --raw "/api/v1/namespaces/${SYSTEM_NS}/pods/${cpod}:2112/proxy/metrics"
done

AGENT_PODS_INFO="$(kubectl get pods -n "${SYSTEM_NS}" -l 'app in (hibernaut-agent,hibernaut-agent-cpu)' --no-headers -o custom-columns=':metadata.name,:spec.nodeName' 2>/dev/null || true)"
if [[ -z "${AGENT_PODS_INFO}" ]]; then
  AGENT_PODS_INFO="$(kubectl get pods -n "${SYSTEM_NS}" --no-headers -o custom-columns=':metadata.name,:spec.nodeName' 2>/dev/null | grep '^hibernaut-agent' || true)"
fi
while IFS= read -r line; do
  [[ -n "${line}" ]] || continue
  apod="$(awk '{print $1}' <<< "${line}")"
  anode="$(awk '{print $2}' <<< "${line}")"
  if [[ -n "${TARGET_NODES}" ]]; then
    case "${TARGET_NODES}" in
      *" ${anode} "*) ;;
      *) continue ;;
    esac
  fi
  run_capture "${BUNDLE_DIR}/logs/${apod}-${anode}.log" \
    kubectl logs "${apod}" -n "${SYSTEM_NS}" --tail="${TAIL_LINES}"
  capture_agent_metrics "${apod}" "${anode}" "${BUNDLE_DIR}/metrics/${apod}-${anode}-metrics.txt"
  grace_sec="$(awk '/^hibernaut_kubelet_noncritical_grace_seconds / {print $2; exit}' "${BUNDLE_DIR}/metrics/${apod}-${anode}-metrics.txt" 2>/dev/null || true)"
  grace_insuff="$(awk '/^hibernaut_kubelet_grace_insufficient / {print $2; exit}' "${BUNDLE_DIR}/metrics/${apod}-${anode}-metrics.txt" 2>/dev/null || true)"
  printf '%s\tnoncritical_grace_seconds=%s\tinsufficient=%s\n' "${anode}" "${grace_sec:-unknown}" "${grace_insuff:-unknown}" >> "${BUNDLE_DIR}/cluster/nodes-kubelet-grace-summary.txt"
done <<< "${AGENT_PODS_INFO}"

# 6. Write output archive or directory (owner-only 0600/0700 under umask 077)
if [[ "${OUTPUT}" == *.tar.gz || "${OUTPUT}" == *.tgz ]]; then
  mkdir -p "$(dirname "${OUTPUT}")"
  tar -C "${STAGE_ROOT}" -czf "${OUTPUT}" "${BUNDLE_NAME}"
  chmod 600 "${OUTPUT}"
  echo "Collected sanitized Hibernaut debug bundle: ${OUTPUT}"
else
  mkdir -p "${OUTPUT}"
  chmod 700 "${OUTPUT}"
  cp -R "${BUNDLE_DIR}/." "${OUTPUT}/"
  echo "Collected sanitized Hibernaut debug directory: ${OUTPUT}"
fi
