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
#
# Pins or clears image.digest in deploy/charts/gke-hibernaut/values.yaml and
# re-renders static manifests without touching Go source files, preserving
# clean Go binary provenance (_GIT_COMMIT == Commit A, gitDirty == "").

set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  hack/pin-image-digest.sh <sha256:64-lowercase-hex | --clear>

Examples:
  hack/pin-image-digest.sh sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
  hack/pin-image-digest.sh --clear
EOF
}

if [[ $# -ne 1 ]]; then
  usage >&2
  exit 1
fi

case "$1" in
  -h|--help)
    usage
    exit 0
    ;;
  --clear)
    DIGEST=""
    ;;
  *)
    if [[ ! "$1" =~ ^sha256:[0-9a-f]{64}$ ]]; then
      echo "ERROR: '$1' is not a valid sha256 image digest (expected sha256:<64 lowercase hex chars> or --clear)" >&2
      exit 1
    fi
    DIGEST="$1"
    ;;
esac

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VALUES_FILE="${REPO_ROOT}/deploy/charts/gke-hibernaut/values.yaml"

python3 - "${VALUES_FILE}" "${DIGEST}" <<'PY'
import pathlib, re, sys

values_path = pathlib.Path(sys.argv[1])
digest = sys.argv[2]

text = values_path.read_text(encoding="utf-8")
new_text, count = re.subn(
    r'^(\s*digest:\s+).*$',
    rf'\g<1>"{digest}"',
    text,
    count=1,
    flags=re.MULTILINE,
)
if count == 0:
    raise SystemExit(f"ERROR: image.digest field not found in {values_path}")
values_path.write_text(new_text, encoding="utf-8")
PY

if [[ "${SKIP_RENDER_MANIFESTS:-0}" != "1" ]]; then
  bash "${REPO_ROOT}/hack/render-manifests.sh"
fi

if [[ -n "${DIGEST}" ]]; then
  echo "Pinned Helm chart image.digest to ${DIGEST}."
else
  echo "Cleared Helm chart image.digest."
fi
