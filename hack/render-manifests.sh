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
# Deterministically renders standalone Kubernetes manifests under deploy/manifests/
# directly from deploy/charts/gke-hibernaut so Helm and kubectl apply installations
# never drift. Pass --check to assert that committed manifests are up to date.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CHART_DIR="${REPO_ROOT}/deploy/charts/gke-hibernaut"
OUT_DIR="${REPO_ROOT}/deploy/manifests"
HELM_BIN="${HELM:-$(command -v helm 2>/dev/null || echo "${HOME}/bin/helm")}"

if [[ ! -x "${HELM_BIN}" ]]; then
  echo "ERROR: helm binary not found at ${HELM_BIN}" >&2
  exit 1
fi

CHECK_ONLY=false
if [[ "${1:-}" == "--check" ]]; then
  CHECK_ONLY=true
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

cat > "${TMP_DIR}/install.yaml" <<'EOF'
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
# Generated from deploy/charts/gke-hibernaut via `make render-manifests`. Do not edit by hand.
# Standalone `kubectl apply` installation steps (or prefer installing with Helm below):
#   1. Replace <YOUR_ARTIFACT_REGISTRY_REPO>, <YOUR_IMAGE_SHA256_DIGEST>, and
#      <YOUR_GCS_SNAPSHOT_BUCKET> in this file before applying:
#        kubectl apply -f deploy/manifests/install.yaml
#   2. Apply turnkey Spot GPU ComputeClasses (hibernaut-spot-* with 120s/5s GracefulNodeShutdown):
#        kubectl apply -f deploy/manifests/computeclasses.yaml
# Recommended Helm installation (renders both control-plane resources and turnkey ComputeClasses):
#   kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
#   helm upgrade --install gke-hibernaut ./deploy/charts/gke-hibernaut \
#     --namespace hibernaut-system --create-namespace \
#     --set image.repository=<YOUR_ARTIFACT_REGISTRY_REPO>/gke-hibernaut \
#     --set image.digest=sha256:<64-CHAR-LOWERCASE-HEX-DIGEST> \
#     --set gcs.bucket=<YOUR_GCS_SNAPSHOT_BUCKET>
apiVersion: v1
kind: Namespace
metadata:
  name: hibernaut-system
  labels:
    app.kubernetes.io/part-of: gke-hibernaut
---
EOF

cat "${CHART_DIR}/crds/hibernauts.yaml" >> "${TMP_DIR}/install.yaml"
echo "---" >> "${TMP_DIR}/install.yaml"

DUMMY_RENDER_DIGEST="sha256:0000000000000000000000000000000000000000000000000000000000000000"
DIGEST_SET_ARGS=()
REPLACE_DUMMY_DIGEST=false
if grep -Eq '^\s*digest:\s*""\s*$' "${CHART_DIR}/values.yaml"; then
  DIGEST_SET_ARGS=(--set image.digest="${DUMMY_RENDER_DIGEST}")
  REPLACE_DUMMY_DIGEST=true
fi

if [[ "${REPLACE_DUMMY_DIGEST}" == "true" ]]; then
  "${HELM_BIN}" template gke-hibernaut "${CHART_DIR}" \
    --namespace hibernaut-system \
    --set image.repository="<YOUR_ARTIFACT_REGISTRY_REPO>/gke-hibernaut" \
    "${DIGEST_SET_ARGS[@]}" \
    --set gcs.bucket="<YOUR_GCS_SNAPSHOT_BUCKET>" \
    --set computeClasses.enabled=false \
    | grep -v '^# Source: ' \
    | sed "s/${DUMMY_RENDER_DIGEST}/sha256:<YOUR_IMAGE_SHA256_DIGEST>/g" >> "${TMP_DIR}/install.yaml"
else
  "${HELM_BIN}" template gke-hibernaut "${CHART_DIR}" \
    --namespace hibernaut-system \
    --set image.repository="<YOUR_ARTIFACT_REGISTRY_REPO>/gke-hibernaut" \
    "${DIGEST_SET_ARGS[@]}" \
    --set gcs.bucket="<YOUR_GCS_SNAPSHOT_BUCKET>" \
    --set computeClasses.enabled=false \
    | grep -v '^# Source: ' >> "${TMP_DIR}/install.yaml"
fi

cat > "${TMP_DIR}/computeclasses.yaml" <<'EOF'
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
# Generated from deploy/charts/gke-hibernaut via `make render-manifests`. Do not edit by hand.
# Turnkey GKE ComputeClass (cloud.google.com/v1) definitions for Spot GPU workloads
# with native GracefulNodeShutdown (120s total, 5s critical = 115s non-critical).
EOF

"${HELM_BIN}" template gke-hibernaut "${CHART_DIR}" \
  --namespace hibernaut-system \
  --set image.repository="<YOUR_ARTIFACT_REGISTRY_REPO>/gke-hibernaut" \
  "${DIGEST_SET_ARGS[@]}" \
  --set gcs.bucket="<YOUR_GCS_SNAPSHOT_BUCKET>" \
  --show-only templates/computeclass.yaml \
  | grep -v '^# Source: ' >> "${TMP_DIR}/computeclasses.yaml"

if [[ "${CHECK_ONLY}" == "true" ]]; then
  for f in install.yaml computeclasses.yaml; do
    if ! diff -u "${OUT_DIR}/${f}" "${TMP_DIR}/${f}"; then
      echo "ERROR: deploy/manifests/${f} is out of date. Run 'make render-manifests'." >&2
      exit 1
    fi
  done
  echo "OK: deploy/manifests/ matches deploy/charts/gke-hibernaut."
else
  mkdir -p "${OUT_DIR}"
  cp "${TMP_DIR}/install.yaml" "${OUT_DIR}/install.yaml"
  cp "${TMP_DIR}/computeclasses.yaml" "${OUT_DIR}/computeclasses.yaml"
  echo "Rendered deploy/manifests/install.yaml and deploy/manifests/computeclasses.yaml."
fi
