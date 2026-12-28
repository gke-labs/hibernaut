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
# Builds the linux/amd64 runtime stage via raw docker buildx (docker-container
# driver), pushes strictly by digest (no tags) to the configured private staging
# repository, verifies binary version stamps and /legal/CRIU/ source integrity,
# and generates SPDX + CycloneDX SBOMs using a SHA-256-pinned syft binary.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
STAGING_IMAGE="${STAGING_IMAGE:-ghcr.io/gke-labs/hibernaut-staging}"
BUILDER_NAME="${BUILDX_BUILDER_NAME:-hibernaut-staging-builder}"
OUT_DIR="${STAGING_ARTIFACT_DIR:-${RUNNER_TEMP:-/tmp}/hibernaut-staging-artifacts}"

SYFT_VERSION="v1.57.2"
SYFT_SHA256="ad92bd3ec1b94a3df01d4d0aec199afa9c42b72e86da436ff5f837914d32706b"

VER="$(tr -d '[:space:]' < "${REPO_ROOT}/VERSION")"
if [[ ! "${VER}" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "ERROR: invalid VERSION '${VER}'" >&2
  exit 1
fi

if [[ -f "${REPO_ROOT}/SOURCE_COMMIT" ]]; then
  GIT_COMMIT="$(tr -d '[:space:]' < "${REPO_ROOT}/SOURCE_COMMIT")"
elif top="$(git -C "${REPO_ROOT}" rev-parse --show-toplevel 2>/dev/null)" && \
     [[ -n "${top}" ]] && \
     [[ "$(cd "${top}" 2>/dev/null && pwd -P)" = "$(cd "${REPO_ROOT}" && pwd -P)" ]]; then
  GIT_COMMIT="$(git -C "${REPO_ROOT}" log -n 1 --format=%h --abbrev=12 -- \
    cmd pkg third_party Dockerfile go.mod go.sum \
    ':(exclude)third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/rust/gpu-tests' \
    ':(exclude)*_test.go' 2>/dev/null || \
    git -C "${REPO_ROOT}" rev-parse --short=12 HEAD 2>/dev/null || \
    echo unknown)"
else
  GIT_COMMIT="unknown"
fi

if [[ ! "${GIT_COMMIT}" =~ ^[0-9a-f]{12}$ ]]; then
  echo "ERROR: expected 12-hex GIT_COMMIT, got '${GIT_COMMIT}'" >&2
  exit 1
fi

rm -rf "${OUT_DIR}"
mkdir -p "${OUT_DIR}"

WORK_TMP="$(mktemp -d)"
CREATED_BUILDER=0
EXTRACT_CID=""
cleanup() {
  if [[ -n "${EXTRACT_CID}" ]]; then
    docker rm -f "${EXTRACT_CID}" >/dev/null 2>&1 || true
  fi
  if [[ "${CREATED_BUILDER}" -eq 1 ]]; then
    docker buildx rm "${BUILDER_NAME}" >/dev/null 2>&1 || true
  fi
  chmod -R u+rwX "${WORK_TMP}" 2>/dev/null || true
  rm -rf "${WORK_TMP}"
}
trap cleanup EXIT

if ! docker buildx inspect "${BUILDER_NAME}" >/dev/null 2>&1; then
  docker buildx create --name "${BUILDER_NAME}" --driver docker-container --use --bootstrap
  CREATED_BUILDER=1
else
  docker buildx use "${BUILDER_NAME}"
fi

METADATA_PATH="${OUT_DIR}/build-metadata.json"
echo "Building ${STAGING_IMAGE} runtime stage (VERSION=${VER}, GIT_COMMIT=${GIT_COMMIT})"
# Override org.opencontainers.image.ref.name so the image does not inherit
# "ubuntu" from the base image; use the release tag v${VER} because this image
# is pushed to staging by digest only and promoted unchanged by digest.
# org.opencontainers.image.revision intentionally records SOURCE_COMMIT (the
# 12-hex runtime source provenance SHA, or the runtime-pathspec git log fallback
# above when SOURCE_COMMIT is absent), matching binary --version and digests.txt
# rather than the GitHub repository commit SHA (GITHUB_SHA).
docker buildx build \
  --builder "${BUILDER_NAME}" \
  --platform linux/amd64 \
  --target runtime \
  --provenance=false \
  --sbom=false \
  --label "org.opencontainers.image.source=https://github.com/gke-labs/hibernaut" \
  --label "org.opencontainers.image.title=hibernaut" \
  --label "org.opencontainers.image.ref.name=v${VER}" \
  --label "org.opencontainers.image.version=v${VER}" \
  --label "org.opencontainers.image.revision=${GIT_COMMIT}" \
  --build-arg "VERSION=${VER}" \
  --build-arg "GIT_COMMIT=${GIT_COMMIT}" \
  --metadata-file "${METADATA_PATH}" \
  --output "type=image,name=${STAGING_IMAGE},push=true,push-by-digest=true" \
  "${REPO_ROOT}"

IMAGE_DIGEST="$(python3 -B - "${METADATA_PATH}" <<'PY'
import json
import sys

with open(sys.argv[1], "r", encoding="utf-8") as fh:
    meta = json.load(fh)
digest = meta.get("containerimage.digest", "")
if not isinstance(digest, str) or not digest.startswith("sha256:"):
    raise SystemExit(f"ERROR: missing containerimage.digest in {sys.argv[1]}")
print(digest.strip())
PY
)"
if [[ ! "${IMAGE_DIGEST}" =~ ^sha256:[0-9a-f]{64}$ ]]; then
  echo "ERROR: unexpected image digest '${IMAGE_DIGEST}'" >&2
  exit 1
fi

IMAGE_REF="${STAGING_IMAGE}@${IMAGE_DIGEST}"
echo "Pushed staging image by digest: ${IMAGE_REF}"
{
  printf '# Built by staging workflow (pushed by digest only; no tag pushed)\n'
  printf '# version=v%s git_commit=%s\n' "${VER}" "${GIT_COMMIT}"
  printf '%s  %s\n' "${IMAGE_DIGEST}" "${IMAGE_REF}"
} > "${OUT_DIR}/digests.txt"

docker pull --platform linux/amd64 "${IMAGE_REF}"

CTRL_VER="$(docker run --rm --entrypoint /usr/local/bin/hibernaut-controller "${IMAGE_REF}" --version)"
AGENT_VER="$(docker run --rm --entrypoint /usr/local/bin/hibernaut-agent "${IMAGE_REF}" --version)"
echo "Controller: ${CTRL_VER}"
echo "Agent: ${AGENT_VER}"
if [[ "${CTRL_VER}" != "hibernaut-controller ${VER} (commit=${GIT_COMMIT})" ]]; then
  echo "ERROR: controller version mismatch: got '${CTRL_VER}'" >&2
  exit 1
fi
if [[ "${AGENT_VER}" != "hibernaut-agent ${VER} (commit=${GIT_COMMIT})" ]]; then
  echo "ERROR: agent version mismatch: got '${AGENT_VER}'" >&2
  exit 1
fi

DPKG_PATH="${OUT_DIR}/dpkg-manifest.txt"
{
  printf '# binary_package\tversion\tarchitecture\tstatus\tsection\tsource_package\tsource_version\n'
  docker run --rm --entrypoint dpkg-query "${IMAGE_REF}" \
    -W -f='${binary:Package}\t${Version}\t${Architecture}\t${Status}\t${Section}\t${source:Package}\t${source:Version}\n'
} > "${DPKG_PATH}"
if [[ ! -s "${DPKG_PATH}" ]]; then
  echo "ERROR: extracted dpkg-manifest.txt is empty" >&2
  exit 1
fi

LEGAL_TMP="${WORK_TMP}/legal-stage"
mkdir -p "${LEGAL_TMP}"
EXTRACT_CID="$(docker create --platform linux/amd64 "${IMAGE_REF}")"
docker cp "${EXTRACT_CID}:/legal" "${LEGAL_TMP}/legal"
docker rm -f "${EXTRACT_CID}" >/dev/null
EXTRACT_CID=""

if [[ ! -s "${LEGAL_TMP}/legal/snapshot-binaries-dpkg-manifest.txt" ]]; then
  echo "ERROR: missing /legal/snapshot-binaries-dpkg-manifest.txt in runtime image" >&2
  exit 1
fi
cp -f "${LEGAL_TMP}/legal/snapshot-binaries-dpkg-manifest.txt" "${OUT_DIR}/snapshot-binaries-dpkg-manifest.txt"
{
  printf '\n# --- /snapshot-binaries/{libc,lib} file-to-source-package mapping ---\n'
  cat "${LEGAL_TMP}/legal/snapshot-binaries-dpkg-manifest.txt"
} >> "${DPKG_PATH}"

LEGAL_TAR="${OUT_DIR}/hibernaut-v${VER}-legal-and-gpl-source.tar.gz"
bash "${REPO_ROOT}/hack/release/package-legal-and-gpl-source.sh" \
  "${LEGAL_TMP}/legal" \
  "${DPKG_PATH}" \
  "${LEGAL_TAR}" \
  "${VER}" \
  "${IMAGE_DIGEST}"

SYFT_VER_NO_V="${SYFT_VERSION#v}"
SYFT_URL="https://github.com/anchore/syft/releases/download/${SYFT_VERSION}/syft_${SYFT_VER_NO_V}_linux_amd64.tar.gz"
SYFT_TAR="${WORK_TMP}/syft.tar.gz"
SYFT_DIR="${WORK_TMP}/syft"
mkdir -p "${SYFT_DIR}"
curl -fsSL "${SYFT_URL}" -o "${SYFT_TAR}"
printf '%s  %s\n' "${SYFT_SHA256}" "${SYFT_TAR}" | sha256sum -c -
tar -xzf "${SYFT_TAR}" -C "${SYFT_DIR}" syft
SYFT_BIN="${SYFT_DIR}/syft"
chmod 0755 "${SYFT_BIN}"

SPDX_PATH="${OUT_DIR}/gke-hibernaut-v${VER}.spdx.json"
CDX_PATH="${OUT_DIR}/gke-hibernaut-v${VER}.cdx.json"
"${SYFT_BIN}" scan "docker:${IMAGE_REF}" \
  -o "spdx-json=${SPDX_PATH}" \
  -o "cyclonedx-json=${CDX_PATH}"

if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
  {
    printf 'version=%s\n' "${VER}"
    printf 'git_commit=%s\n' "${GIT_COMMIT}"
    printf 'image_digest=%s\n' "${IMAGE_DIGEST}"
    printf 'image_ref=%s\n' "${IMAGE_REF}"
    printf 'spdx_path=%s\n' "${SPDX_PATH}"
    printf 'cdx_path=%s\n' "${CDX_PATH}"
    printf 'artifact_dir=%s\n' "${OUT_DIR}"
  } >> "${GITHUB_OUTPUT}"
fi

ls -lh "${OUT_DIR}"
