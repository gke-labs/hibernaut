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
# Builds and verifies a deterministic, .git-free Customer PoC source & Helm
# archive at dist/gke-hibernaut-v<VERSION>-poc.tar.gz:
#   1. Resolves the 12-character source commit SHA (matching Commit A runtime
#      provenance) and stamps SOURCE_COMMIT at the bundle root so both
#      `gcloud builds submit --config=cloudbuild.yaml` and `make docker-build`
#      succeed cleanly without a .git directory.
#   2. Copies only customer-facing code, Helm chart, manifests, examples, legal
#      notices, curated external docs, and customer-safe helper scripts
#      (excluding .git, docs/internal, test/live/results, bin, dist).
#   3. Extracts the generated .tar.gz into a clean isolated /tmp directory and
#      verifies `bash hack/verify-compliance.sh --customer-bundle`,
#      `helm lint --strict`, and `bash hack/render-manifests.sh --check`.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${REPO_ROOT}"

HELM_BIN="${HELM:-$(command -v helm 2>/dev/null || echo "${HOME}/bin/helm")}"
if [[ ! -x "${HELM_BIN}" ]]; then
  echo "ERROR: helm binary not found at ${HELM_BIN}" >&2
  exit 1
fi

VER="$(tr -d '[:space:]' < "${REPO_ROOT}/VERSION")"
TAG="v${VER#v}"

REPO_ROOT_REAL="$(cd "${REPO_ROOT}" && pwd -P)"
GIT_TOP_MATCH=0
if command -v git >/dev/null 2>&1; then
  GIT_TOP_RAW="$(git -C "${REPO_ROOT}" rev-parse --show-toplevel 2>/dev/null || true)"
  if [[ -n "${GIT_TOP_RAW}" ]]; then
    GIT_TOP_REAL="$(cd "${GIT_TOP_RAW}" 2>/dev/null && pwd -P || true)"
    if [[ "${GIT_TOP_REAL}" == "${REPO_ROOT_REAL}" ]]; then
      GIT_TOP_MATCH=1
    fi
  fi
fi

SOURCE_SHA="${SOURCE_COMMIT_OVERRIDE:-}"
if [[ -z "${SOURCE_SHA}" && "${GIT_TOP_MATCH}" == "1" ]]; then
  if [[ -z "$(git -C "${REPO_ROOT}" status --porcelain -- cmd pkg third_party Dockerfile go.mod go.sum ':(exclude)third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/rust/gpu-tests' ':(exclude)*_test.go')" ]]; then
    SOURCE_SHA="$(git -C "${REPO_ROOT}" log -n 1 --format=%h --abbrev=12 -- cmd pkg third_party Dockerfile go.mod go.sum ':(exclude)third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/rust/gpu-tests' ':(exclude)*_test.go')"
  fi
  if [[ -z "${SOURCE_SHA}" ]]; then
    SOURCE_SHA="$(git -C "${REPO_ROOT}" rev-parse --short=12 HEAD)"
  fi
fi
if [[ -z "${SOURCE_SHA}" && -f "${REPO_ROOT}/SOURCE_COMMIT" ]]; then
  SOURCE_SHA="$(tr -d '[:space:]' < "${REPO_ROOT}/SOURCE_COMMIT")"
fi
if [[ -z "${SOURCE_SHA}" ]]; then
  SOURCE_SHA="unknown"
fi
if [[ "${GIT_TOP_MATCH}" == "1" ]]; then
  if [[ ! "${SOURCE_SHA}" =~ ^[0-9a-f]{12}$ ]]; then
    echo "ERROR: could not resolve 12-char hex SOURCE_COMMIT from git repository (got '${SOURCE_SHA}')" >&2
    exit 1
  fi
elif [[ ! "${SOURCE_SHA}" =~ ^([0-9a-f]{12}|unknown)$ ]]; then
  echo "ERROR: invalid SOURCE_COMMIT '${SOURCE_SHA}' (expected 12-char lowercase hex SHA or 'unknown')" >&2
  exit 1
fi

WORK_TMP="$(mktemp -d)"
VERIFY_TMP="$(mktemp -d)"
trap 'rm -rf "${WORK_TMP}" "${VERIFY_TMP}"' EXIT

BUNDLE_NAME="gke-hibernaut-${TAG}"
STAGE_DIR="${WORK_TMP}/${BUNDLE_NAME}"
mkdir -p "${STAGE_DIR}"

# Copy customer-facing top-level files
for top_file in \
  .gitignore \
  .dockerignore \
  .gcloudignore \
  VERSION \
  LICENSE \
  NOTICE \
  THIRD_PARTY_NOTICES.md \
  CONTRIBUTING.md \
  CODE_OF_CONDUCT.md \
  MAINTAINERS.md \
  SECURITY.md \
  README.md \
  CHANGELOG.md \
  Dockerfile \
  Makefile \
  cloudbuild.yaml \
  go.mod \
  go.sum \
  go.work \
  go.work.sum; do
  if [[ -f "${REPO_ROOT}/${top_file}" ]]; then
    cp -p "${REPO_ROOT}/${top_file}" "${STAGE_DIR}/${top_file}"
  fi
done

if [[ -d "${REPO_ROOT}/.github" ]]; then
  cp -a "${REPO_ROOT}/.github" "${STAGE_DIR}/.github"
fi

printf '%s\n' "${SOURCE_SHA}" > "${STAGE_DIR}/SOURCE_COMMIT"

# Copy source, deploy, examples, curated external docs, and reference smoke tests
for dir_rel in cmd pkg third_party deploy examples; do
  cp -a "${REPO_ROOT}/${dir_rel}" "${STAGE_DIR}/${dir_rel}"
done
rm -rf "${STAGE_DIR}/third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/rust/target" \
       "${STAGE_DIR}/third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/build"

mkdir -p "${STAGE_DIR}/docs"
for doc_file in "${REPO_ROOT}/docs"/*.md; do
  [[ -f "${doc_file}" ]] || continue
  cp -p "${doc_file}" "${STAGE_DIR}/docs/$(basename "${doc_file}")"
done

mkdir -p "${STAGE_DIR}/hack"
for hack_file in \
  boilerplate.apache.txt \
  check-go-test-skips.py \
  collect-debug.sh \
  collect_debug_test.py \
  chart_template_test.py \
  pin-image-digest.sh \
  render-manifests.sh \
  set-version.sh \
  setup-tester-namespace.sh \
  test-criu-confinement.sh \
  upstream-ai-dynamo-manifest.json \
  verify-compliance.sh \
  verify-criu-sysctls.py \
  build-customer-bundle.sh; do
  if [[ -f "${REPO_ROOT}/hack/${hack_file}" ]]; then
    cp -p "${REPO_ROOT}/hack/${hack_file}" "${STAGE_DIR}/hack/${hack_file}"
  fi
done
if [[ -d "${REPO_ROOT}/hack/testdata" ]]; then
  cp -a "${REPO_ROOT}/hack/testdata" "${STAGE_DIR}/hack/testdata"
fi
if [[ -d "${REPO_ROOT}/hack/release" ]]; then
  cp -a "${REPO_ROOT}/hack/release" "${STAGE_DIR}/hack/release"
fi

if [[ -d "${REPO_ROOT}/test" ]]; then
  mkdir -p "${STAGE_DIR}/test/live"
  if [[ -f "${REPO_ROOT}/test/collect_debug_test.py" ]]; then
    cp -p "${REPO_ROOT}/test/collect_debug_test.py" "${STAGE_DIR}/test/collect_debug_test.py"
  fi
  if [[ -d "${REPO_ROOT}/test/gang" ]]; then
    cp -a "${REPO_ROOT}/test/gang" "${STAGE_DIR}/test/gang"
  fi
  for live_item in README.md single_digest_gates.py single_digest_gates_test.py sdk_compat_gate.py sdk_compat_gate_test.py drivers; do
    if [[ -e "${REPO_ROOT}/test/live/${live_item}" ]]; then
      cp -a "${REPO_ROOT}/test/live/${live_item}" "${STAGE_DIR}/test/live/${live_item}"
    fi
  done
  find "${STAGE_DIR}/test" -name '__pycache__' -type d -prune -exec rm -rf {} +
fi

# Clear any internal Commit B image digest on the staged customer tree so
# values.yaml defaults digest: "" and install.yaml uses <YOUR_IMAGE_SHA256_DIGEST>.
HELM="${HELM_BIN}" bash "${STAGE_DIR}/hack/pin-image-digest.sh" --clear >/dev/null

mkdir -p "${REPO_ROOT}/dist"
OUT_TAR="${REPO_ROOT}/dist/${BUNDLE_NAME}-poc.tar.gz"
OUT_SHA="${OUT_TAR}.sha256"

tar --sort=name \
  --mtime="@1761350400" \
  --owner=0 --group=0 --numeric-owner \
  -C "${WORK_TMP}" \
  -czf "${OUT_TAR}" \
  "${BUNDLE_NAME}"

(cd "${REPO_ROOT}/dist" && sha256sum "$(basename "${OUT_TAR}")" > "$(basename "${OUT_SHA}")")

# Extract into isolated .git-free /tmp directory and run strict customer compliance + Helm checks
tar -xzf "${OUT_TAR}" -C "${VERIFY_TMP}"
EXTRACTED_DIR="${VERIFY_TMP}/${BUNDLE_NAME}"

(
  cd "${EXTRACTED_DIR}"
  test ! -e .git
  test ! -e docs/internal
  test ! -e test/live/results
  test -f .dockerignore
  test -f .gcloudignore
  test -f .github/workflows/ci.yml
  test -f hack/check-go-test-skips.py
  test -f test/gang/run_nccl_gate_test.sh
  test -f test/gang/nccl_gate_test.c
  test -f test/gang/nccl_gate_dlsym_test.c
  if [[ -f "${REPO_ROOT}/docs/internal/internal-compliance-patterns.json" ]]; then
    INTERNAL_COMPLIANCE_PATTERNS="${REPO_ROOT}/docs/internal/internal-compliance-patterns.json" \
      bash hack/verify-compliance.sh --customer-bundle
  else
    bash hack/verify-compliance.sh --customer-bundle
  fi
  "${HELM_BIN}" lint --strict \
    --set image.repository=example.pkg.dev/customer-project/gke-hibernaut/gke-hibernaut \
    --set image.digest=sha256:0000000000000000000000000000000000000000000000000000000000000000 \
    --set gcs.bucket=customer-poc-checkpoints \
    deploy/charts/gke-hibernaut
  HELM="${HELM_BIN}" bash hack/render-manifests.sh --check
)

echo "Built and verified .git-free Customer PoC bundle:"
echo "  Archive:       ${OUT_TAR}"
echo "  SOURCE_COMMIT: ${SOURCE_SHA}"
echo "  SHA-256:       $(cat "${OUT_SHA}")"
