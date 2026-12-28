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
# Promotes a soaked staging image digest from ghcr.io/gke-labs/hibernaut-staging
# to ghcr.io/gke-labs/hibernaut:v<VERSION> without overwriting existing tags.
# Renders install-ghcr.yaml from the exact checked-out release tag, requires the
# target GitHub Release to be published (unless ALLOW_DRAFT_RELEASE=1 is set
# strictly for a private-fork dry run), uploads and digest-verifies
# hibernaut-v<VERSION>-legal-and-gpl-source.tar.gz strictly before crane copy,
# then copies the image, signs it with keyless cosign (v3.1.6), verifies both the
# registry signature referrer and the standalone .sigstore.json bundle, and
# uploads the remaining image release assets.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${REPO_ROOT}"

VERSION="${INPUT_VERSION:-}"
STAGING_DIGEST="${INPUT_STAGING_DIGEST:-}"
STAGING_RUN_ID="${INPUT_STAGING_RUN_ID:-}"
REPO="${GITHUB_REPO:-gke-labs/hibernaut}"
STAGING_IMAGE="${STAGING_IMAGE:-ghcr.io/gke-labs/hibernaut-staging}"
PUBLIC_IMAGE="${PUBLIC_IMAGE:-ghcr.io/gke-labs/hibernaut}"

CRANE_VERSION="v0.22.1"
CRANE_TAR_SHA256="0ab7a1d6932a213aed964ce97666c3077fe691c8606413674a8b3e0b9ec4cda0"
COSIGN_VERSION="v3.1.6"
COSIGN_BIN_SHA256="318a99ade4156a0c4113aa983b46c0a0830fa7896a096c63121ee47b610a94c6"
CERT_OIDC_ISSUER="https://token.actions.githubusercontent.com"
COSIGN_SIGN_PREDICATE_TYPE="https://sigstore.dev/cosign/sign/v1"

if [[ ! "${VERSION}" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "ERROR: invalid version '${VERSION}' (expected X.Y.Z without leading 'v')" >&2
  exit 1
fi
if [[ ! "${STAGING_DIGEST}" =~ ^sha256:[0-9a-f]{64}$ ]]; then
  echo "ERROR: invalid staging_digest '${STAGING_DIGEST}' (expected sha256:<64 lowercase hex>)" >&2
  exit 1
fi
if [[ ! "${STAGING_RUN_ID}" =~ ^[0-9]+$ ]]; then
  echo "ERROR: invalid staging_run_id '${STAGING_RUN_ID}' (expected numeric workflow run ID)" >&2
  exit 1
fi
if [[ "${REPO}" != "gke-labs/hibernaut" ]]; then
  echo "ERROR: promote workflow must run against gke-labs/hibernaut (got '${REPO}')" >&2
  exit 1
fi
VER_ESCAPED="${VERSION//./\\.}"
WANT_WF_REF_RE="^gke-labs/hibernaut/\\.github/workflows/promote\\.yaml@(refs/heads/main|refs/tags/v${VER_ESCAPED})$"
if [[ ! "${GITHUB_WORKFLOW_REF:-}" =~ ${WANT_WF_REF_RE} ]]; then
  echo "ERROR: GITHUB_WORKFLOW_REF '${GITHUB_WORKFLOW_REF:-unset}' must match ${WANT_WF_REF_RE}" >&2
  exit 1
fi
if [[ -z "${GH_TOKEN:-}" || -z "${GHCR_TOKEN:-}" || -z "${GHCR_USER:-}" ]]; then
  echo "ERROR: GH_TOKEN, GHCR_USER, and GHCR_TOKEN must be set" >&2
  exit 1
fi

TAG="v${VERSION}"
FILE_VER="$(tr -d '[:space:]' < "${REPO_ROOT}/VERSION")"
if [[ "${FILE_VER}" != "${VERSION}" ]]; then
  echo "ERROR: checked-out VERSION ('${FILE_VER}') does not match requested version '${VERSION}'" >&2
  exit 1
fi

TAG_COMMIT="$(git rev-parse --verify --quiet "refs/tags/${TAG}^{commit}" || true)"
HEAD_COMMIT="$(git rev-parse --verify HEAD)"
if [[ -z "${TAG_COMMIT}" || "${TAG_COMMIT}" != "${HEAD_COMMIT}" ]]; then
  echo "ERROR: checked-out HEAD (${HEAD_COMMIT}) does not match refs/tags/${TAG} (${TAG_COMMIT:-missing})" >&2
  exit 1
fi

if [[ ! -f "${REPO_ROOT}/SOURCE_COMMIT" ]]; then
  echo "ERROR: missing required SOURCE_COMMIT file at checked-out tag ${TAG}" >&2
  exit 1
fi
EXPECTED_SOURCE_COMMIT="$(tr -d '[:space:]' < "${REPO_ROOT}/SOURCE_COMMIT")"
if [[ ! "${EXPECTED_SOURCE_COMMIT}" =~ ^[0-9a-f]{12}$ ]]; then
  echo "ERROR: SOURCE_COMMIT ('${EXPECTED_SOURCE_COMMIT}') must be a 12-character lowercase hex SHA (not empty or 'unknown')" >&2
  exit 1
fi

ls_rc=0
git ls-remote --exit-code --tags origin "refs/tags/build/${TAG}" >/dev/null 2>&1 || ls_rc=$?
if [[ "${ls_rc}" -eq 0 ]]; then
  git fetch --depth=1 --no-tags origin "refs/tags/build/${TAG}:refs/tags/build/${TAG}"
  EXPECTED_HEAD_SHA="$(git rev-parse --verify "refs/tags/build/${TAG}^{commit}")"
  echo "Found companion tag build/${TAG}; binding staging run head_sha to ${EXPECTED_HEAD_SHA}"
elif [[ "${ls_rc}" -eq 2 ]]; then
  EXPECTED_HEAD_SHA="${HEAD_COMMIT}"
  echo "No companion tag build/${TAG}; binding staging run head_sha to HEAD (${EXPECTED_HEAD_SHA})"
else
  echo "ERROR: git ls-remote failed probing refs/tags/build/${TAG} (exit ${ls_rc})" >&2
  exit 1
fi

WORK_TMP="$(mktemp -d)"
BIN_DIR="${WORK_TMP}/bin"
ART_DIR="${WORK_TMP}/artifacts"
mkdir -p "${BIN_DIR}" "${ART_DIR}"
CRANE_LOGGED_IN=0

cleanup() {
  if [[ "${CRANE_LOGGED_IN}" -eq 1 && -x "${BIN_DIR}/crane" ]]; then
    "${BIN_DIR}/crane" auth logout ghcr.io >/dev/null 2>&1 || true
  fi
  rm -rf "${WORK_TMP}"
}
trap cleanup EXIT

echo "Verifying staging workflow run ${STAGING_RUN_ID} in ${REPO}..."
RUN_JSON="${WORK_TMP}/run.json"
gh api "repos/${REPO}/actions/runs/${STAGING_RUN_ID}" > "${RUN_JSON}"
python3 -B - "${RUN_JSON}" "${REPO}" "${STAGING_RUN_ID}" "${EXPECTED_HEAD_SHA}" <<'PY'
import json
import sys

run = json.load(open(sys.argv[1], encoding="utf-8"))
expected_repo = sys.argv[2]
run_id = sys.argv[3]
expected_head_sha = sys.argv[4]

if run.get("path") != ".github/workflows/build-staging.yaml":
    raise SystemExit(
        f"ERROR: run {run_id} belongs to '{run.get('path')}', expected '.github/workflows/build-staging.yaml'"
    )
if run.get("status") != "completed":
    raise SystemExit(f"ERROR: run {run_id} status is '{run.get('status')}', expected 'completed'")
if run.get("conclusion") != "success":
    raise SystemExit(f"ERROR: run {run_id} conclusion is '{run.get('conclusion')}', expected 'success'")
head_repo = (run.get("head_repository") or {}).get("full_name", "")
if head_repo != expected_repo:
    raise SystemExit(f"ERROR: run {run_id} head_repository is '{head_repo}', expected '{expected_repo}'")
head_sha = str(run.get("head_sha") or "")
if head_sha != expected_head_sha:
    raise SystemExit(
        f"ERROR: run {run_id} head_sha is '{head_sha}', expected '{expected_head_sha}'"
    )
print(
    f"OK: run {run_id} verified (workflow={run['path']}, head_sha={head_sha}, "
    f"head_branch={run.get('head_branch')}, created_at={run.get('created_at')})"
)
PY

ARTS_JSON="${WORK_TMP}/artifacts.json"
gh api "repos/${REPO}/actions/runs/${STAGING_RUN_ID}/artifacts?per_page=100" > "${ARTS_JSON}"
ARTIFACT_NAME="$(python3 -B - "${ARTS_JSON}" "${VERSION}" "${STAGING_RUN_ID}" <<'PY'
import json
import sys

data = json.load(open(sys.argv[1], encoding="utf-8"))
version = sys.argv[2]
run_id = sys.argv[3]
prefix = f"hibernaut-staging-{version}-"
matches = [
    a["name"]
    for a in data.get("artifacts", [])
    if isinstance(a, dict) and str(a.get("name", "")).startswith(prefix) and not a.get("expired", False)
]
if len(matches) != 1:
    raise SystemExit(
        f"ERROR: expected exactly 1 non-expired artifact matching '{prefix}*' in run {run_id}, found {matches}"
    )
print(matches[0])
PY
)"

echo "Downloading artifact '${ARTIFACT_NAME}' from run ${STAGING_RUN_ID}..."
gh run download "${STAGING_RUN_ID}" --repo "${REPO}" --name "${ARTIFACT_NAME}" --dir "${ART_DIR}"

SPDX_PATH="${ART_DIR}/gke-hibernaut-${TAG}.spdx.json"
CDX_PATH="${ART_DIR}/gke-hibernaut-${TAG}.cdx.json"
DPKG_PATH="${ART_DIR}/dpkg-manifest.txt"
LEGAL_TAR="${ART_DIR}/hibernaut-${TAG}-legal-and-gpl-source.tar.gz"
STAGING_DIGESTS="${ART_DIR}/digests.txt"

for req in "${STAGING_DIGESTS}" "${SPDX_PATH}" "${CDX_PATH}" "${DPKG_PATH}" "${LEGAL_TAR}"; do
  if [[ ! -s "${req}" ]]; then
    echo "ERROR: required staging artifact missing or empty: ${req}" >&2
    exit 1
  fi
done

python3 -B - "${STAGING_DIGESTS}" "${TAG}" "${STAGING_IMAGE}" "${STAGING_DIGEST}" "${EXPECTED_SOURCE_COMMIT}" <<'PY'
import pathlib
import re
import sys

lines = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8").splitlines()
tag = sys.argv[2]
staging_image = sys.argv[3]
digest = sys.argv[4]
expected_source_commit = sys.argv[5]

has_version = any(re.match(rf"^#\s*version={re.escape(tag)}(?:\s|$)", ln) for ln in lines)
has_digest = f"{digest}  {staging_image}@{digest}" in lines
git_commits = []
for ln in lines:
    if not ln.startswith("#"):
        continue
    for m in re.finditer(r"(?:^|\s)git_commit=([^\s]+)", ln):
        git_commits.append(m.group(1))
if not has_version or not has_digest:
    raise SystemExit(
        f"ERROR: staging digests.txt does not confirm {digest} for {tag} "
        f"(has_version={has_version}, has_digest={has_digest})"
    )
if len(git_commits) != 1 or not re.fullmatch(r"[0-9a-f]{12}", git_commits[0]):
    raise SystemExit(
        f"ERROR: staging digests.txt must contain exactly one 12-hex git_commit (found {git_commits!r})"
    )
if git_commits[0] != expected_source_commit:
    raise SystemExit(
        f"ERROR: staging digests.txt git_commit '{git_commits[0]}' != SOURCE_COMMIT '{expected_source_commit}'"
    )
print(f"OK: staging digests.txt confirms {digest} for {tag} (git_commit={git_commits[0]})")
PY

echo "Checking target GitHub Release '${TAG}', publication state, and immutability..."
RELEASES_LIST_JSON="${WORK_TMP}/releases-list.json"
RELEASES_ERR="${WORK_TMP}/releases-list.err"
if ! gh api --paginate "repos/${REPO}/releases?per_page=100" > "${RELEASES_LIST_JSON}" 2> "${RELEASES_ERR}"; then
  echo "ERROR: failed to query GitHub Releases for ${REPO} via gh api:" >&2
  cat "${RELEASES_ERR}" >&2
  exit 1
fi
REL_ID="$(python3 -B - "${RELEASES_LIST_JSON}" "${TAG}" "${REPO}" <<'PY'
import json
import pathlib
import sys

raw = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8")
tag = sys.argv[2]
repo = sys.argv[3]

decoder = json.JSONDecoder()
idx = 0
n = len(raw)
releases = []
while idx < n:
    while idx < n and raw[idx].isspace():
        idx += 1
    if idx >= n:
        break
    chunk, idx = decoder.raw_decode(raw, idx)
    if isinstance(chunk, list):
        for item in chunk:
            if isinstance(item, list):
                releases.extend(item)
            elif isinstance(item, dict):
                releases.append(item)
    elif isinstance(chunk, dict):
        releases.append(chunk)
    else:
        raise SystemExit(f"ERROR: unexpected JSON payload type from gh api releases list: {type(chunk).__name__}")

matches = [r for r in releases if isinstance(r, dict) and r.get("tag_name") == tag]
if not matches:
    raise SystemExit(
        f"ERROR: GitHub Release '{tag}' does not exist in {repo} "
        f"(checked {len(releases)} release(s) including drafts); create and publish the source release first."
    )
if len(matches) > 1:
    ids = [r.get("id") for r in matches]
    raise SystemExit(
        f"ERROR: found {len(matches)} GitHub Releases with tag '{tag}' in {repo} (ids={ids}); resolve duplicates first."
    )
rel_id = matches[0].get("id")
if not isinstance(rel_id, int) or isinstance(rel_id, bool):
    raise SystemExit(f"ERROR: GitHub Release '{tag}' missing numeric id: {rel_id!r}")
print(rel_id)
PY
)"
if [[ ! "${REL_ID}" =~ ^[0-9]+$ ]]; then
  echo "ERROR: could not determine numeric id for GitHub Release '${TAG}'" >&2
  exit 1
fi
verify_release_identity() {
  python3 -B - "$1" "$2" "$3" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as fh:
    rel = json.load(fh)
tag = sys.argv[2]
expected_id = sys.argv[3]
if not isinstance(rel, dict):
    print(f"ERROR: GitHub Release '{tag}' (id={expected_id}) returned non-object JSON payload.", file=sys.stderr)
    sys.exit(2)
rel_id = rel.get("id")
if not isinstance(rel_id, int) or isinstance(rel_id, bool) or str(rel_id) != expected_id:
    print(
        f"ERROR: GitHub Release metadata id mismatch for '{tag}': got {rel_id!r}, expected {expected_id}.",
        file=sys.stderr,
    )
    sys.exit(2)
rel_tag = rel.get("tag_name")
if rel_tag != tag:
    print(
        f"ERROR: GitHub Release metadata tag_name mismatch for id={expected_id}: got {rel_tag!r}, expected {tag!r}.",
        file=sys.stderr,
    )
    sys.exit(2)
PY
}

RELEASE_JSON="${WORK_TMP}/release.json"
RELEASE_ERR="${WORK_TMP}/release.err"
if ! gh api "repos/${REPO}/releases/${REL_ID}" > "${RELEASE_JSON}" 2> "${RELEASE_ERR}"; then
  echo "ERROR: failed to fetch GitHub Release '${TAG}' (id=${REL_ID}) via gh api:" >&2
  cat "${RELEASE_ERR}" >&2
  exit 1
fi
if ! verify_release_identity "${RELEASE_JSON}" "${TAG}" "${REL_ID}"; then
  exit 1
fi
IS_IMMUTABLE="$(python3 -B -c 'import json,sys; v=json.load(open(sys.argv[1],encoding="utf-8")).get("immutable", False); print("true" if v is True else ("false" if v is False or v is None else str(v)))' "${RELEASE_JSON}")"
if [[ "${IS_IMMUTABLE}" != "false" ]]; then
  echo "ERROR: GitHub Release '${TAG}' (id=${REL_ID}) reports immutable='${IS_IMMUTABLE}'; refusing to promote." >&2
  exit 1
fi
IS_DRAFT="$(python3 -B -c 'import json,sys; v=json.load(open(sys.argv[1],encoding="utf-8")).get("draft"); print("true" if v is True else ("false" if v is False else ("missing" if v is None else f"invalid:{v!r}")))' "${RELEASE_JSON}")"
if [[ "${IS_DRAFT}" == "true" ]]; then
  if [[ "${ALLOW_DRAFT_RELEASE:-}" != "1" ]]; then
    echo "ERROR: GitHub Release '${TAG}' (id=${REL_ID}) is still a draft; refusing to upload or promote because assets on a draft release are not publicly downloadable and hibernaut-${TAG}-legal-and-gpl-source.tar.gz must be publicly downloadable on a published GitHub Release before promoting a public GHCR image. Publish the source-only GitHub Release first (ALLOW_DRAFT_RELEASE=1 is strictly for private-fork dry runs and must never be set in .github/workflows/promote.yaml)." >&2
    exit 1
  fi
  echo "WARNING: GitHub Release '${TAG}' (id=${REL_ID}) is a draft; proceeding only because ALLOW_DRAFT_RELEASE=1 is set (strictly for private-fork dry runs)." >&2
elif [[ "${IS_DRAFT}" != "false" ]]; then
  echo "ERROR: GitHub Release '${TAG}' (id=${REL_ID}) reports unexpected draft='${IS_DRAFT}' (expected boolean false); refusing to promote." >&2
  exit 1
fi
echo "Verified GitHub Release '${TAG}' (id=${REL_ID}) is mutable (immutable=false, draft=${IS_DRAFT})."

echo "Installing SHA-256-verified crane ${CRANE_VERSION} and cosign ${COSIGN_VERSION}..."
CRANE_TAR="${WORK_TMP}/crane.tar.gz"
curl -fsSL "https://github.com/google/go-containerregistry/releases/download/${CRANE_VERSION}/go-containerregistry_Linux_x86_64.tar.gz" -o "${CRANE_TAR}"
printf '%s  %s\n' "${CRANE_TAR_SHA256}" "${CRANE_TAR}" | sha256sum -c -
tar -xzf "${CRANE_TAR}" -C "${BIN_DIR}" crane
chmod 0755 "${BIN_DIR}/crane"

COSIGN_BIN="${BIN_DIR}/cosign"
curl -fsSL "https://github.com/sigstore/cosign/releases/download/${COSIGN_VERSION}/cosign-linux-amd64" -o "${COSIGN_BIN}"
printf '%s  %s\n' "${COSIGN_BIN_SHA256}" "${COSIGN_BIN}" | sha256sum -c -
chmod 0755 "${COSIGN_BIN}"

export PATH="${BIN_DIR}:${PATH}"
crane version
cosign version

# Render install-ghcr.yaml and verify idempotent deterministic asset state before pushing.
INSTALL_GHCR="${WORK_TMP}/install-ghcr.yaml"
IMAGE_REPO="${PUBLIC_IMAGE}" bash "${REPO_ROOT}/hack/release/render-install-ghcr.sh" \
  "${REPO_ROOT}/deploy/manifests/install.yaml" \
  "${VERSION}" \
  "${STAGING_DIGEST}" \
  "${INSTALL_GHCR}"

BUNDLE_NAME="hibernaut-${TAG}.sigstore.json"
BUNDLE_PATH="${WORK_TMP}/${BUNDLE_NAME}"
PUBLIC_DIGESTS="${WORK_TMP}/digests.txt"
printf '%s  %s:%s\n' "${STAGING_DIGEST}" "${PUBLIC_IMAGE}" "${TAG}" > "${PUBLIC_DIGESTS}"

DET_UPLOAD_LIST="${WORK_TMP}/det-upload.txt"
LEGAL_NEEDS_UPLOAD_FILE="${WORK_TMP}/legal-needs-upload.txt"
BUNDLE_EXISTS_FILE="${WORK_TMP}/bundle-exists.txt"
python3 -B - "${RELEASE_JSON}" "${TAG}" "${BUNDLE_NAME}" "${DET_UPLOAD_LIST}" \
  "${LEGAL_NEEDS_UPLOAD_FILE}" "${BUNDLE_EXISTS_FILE}" "${LEGAL_TAR}" \
  "${PUBLIC_DIGESTS}" \
  "${SPDX_PATH}" \
  "${CDX_PATH}" \
  "${DPKG_PATH}" \
  "${INSTALL_GHCR}" <<'PY'
import hashlib
import json
import pathlib
import re
import sys

rel = json.load(open(sys.argv[1], encoding="utf-8"))
tag = sys.argv[2]
bundle_name = sys.argv[3]
det_upload_out = pathlib.Path(sys.argv[4])
legal_needs_upload_out = pathlib.Path(sys.argv[5])
bundle_exists_out = pathlib.Path(sys.argv[6])
legal_path = pathlib.Path(sys.argv[7])
other_paths = [pathlib.Path(p) for p in sys.argv[8:]]

existing_by_name = {
    a["name"]: a
    for a in (rel.get("assets") or [])
    if isinstance(a, dict) and a.get("name")
}
state = "draft" if rel.get("draft") else "published"
print(f"Target GitHub Release '{tag}' found (state={state}, existing_assets={len(existing_by_name)}).")

def sha256_file(path: pathlib.Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return "sha256:" + h.hexdigest()

def needs_upload(lpath: pathlib.Path) -> bool:
    name = lpath.name
    if name not in existing_by_name:
        return True
    asset = existing_by_name[name]
    remote_state = asset.get("state")
    if remote_state is not None and remote_state != "uploaded":
        raise SystemExit(
            f"ERROR: existing release asset '{name}' is in state {remote_state!r} (expected 'uploaded'); "
            "refusing to skip or overwrite. If an earlier upload was interrupted (for example state 'starter'), "
            "delete the incomplete GitHub Release asset and rerun promote.yaml."
        )
    remote_digest = asset.get("digest")
    if not isinstance(remote_digest, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", remote_digest):
        raise SystemExit(
            f"ERROR: existing release asset '{name}' has missing or invalid digest ({remote_digest!r}); "
            "refusing to skip or overwrite."
        )
    local_digest = sha256_file(lpath)
    if remote_digest != local_digest:
        raise SystemExit(
            f"ERROR: existing release asset '{name}' digest mismatch: remote={remote_digest}, local={local_digest}; "
            "refusing to overwrite."
        )
    remote_size = asset.get("size")
    local_size = lpath.stat().st_size
    if remote_size is not None and (
        not isinstance(remote_size, int) or isinstance(remote_size, bool) or remote_size != local_size
    ):
        raise SystemExit(
            f"ERROR: existing release asset '{name}' size mismatch: remote={remote_size!r}, local={local_size}; "
            "refusing to overwrite."
        )
    print(f"Skipping already-uploaded identical deterministic asset: {name} ({local_digest})")
    return False

legal_needs_upload = needs_upload(legal_path)
to_upload = [str(lpath) for lpath in other_paths if needs_upload(lpath)]

det_upload_out.write_text("".join(p + "\n" for p in to_upload), encoding="utf-8")
legal_needs_upload_out.write_text("1\n" if legal_needs_upload else "0\n", encoding="utf-8")
bundle_exists_out.write_text("1\n" if bundle_name in existing_by_name else "0\n", encoding="utf-8")
PY

LEGAL_NEEDS_UPLOAD="$(tr -d '[:space:]' < "${LEGAL_NEEDS_UPLOAD_FILE}")"
BUNDLE_EXISTS="$(tr -d '[:space:]' < "${BUNDLE_EXISTS_FILE}")"
mapfile -t UPLOAD_ASSETS < "${DET_UPLOAD_LIST}"

LEGAL_VERIFY_ATTEMPTS="${PROMOTE_LEGAL_VERIFY_ATTEMPTS:-6}"
LEGAL_VERIFY_DELAY_S="${PROMOTE_LEGAL_VERIFY_DELAY_S:-2}"
if [[ ! "${LEGAL_VERIFY_ATTEMPTS}" =~ ^[1-9][0-9]*$ ]]; then
  echo "ERROR: PROMOTE_LEGAL_VERIFY_ATTEMPTS must be a positive integer (got '${LEGAL_VERIFY_ATTEMPTS}')" >&2
  exit 1
fi
if [[ ! "${LEGAL_VERIFY_DELAY_S}" =~ ^[0-9]+$ ]]; then
  echo "ERROR: PROMOTE_LEGAL_VERIFY_DELAY_S must be a non-negative integer (got '${LEGAL_VERIFY_DELAY_S}')" >&2
  exit 1
fi

echo "Authenticating crane to ghcr.io..."
printf '%s' "${GHCR_TOKEN}" | crane auth login ghcr.io -u "${GHCR_USER}" --password-stdin
CRANE_LOGGED_IN=1

STAGING_REF="${STAGING_IMAGE}@${STAGING_DIGEST}"
PUBLIC_TAG_REF="${PUBLIC_IMAGE}:${TAG}"
PUBLIC_DIGEST_REF="${PUBLIC_IMAGE}@${STAGING_DIGEST}"

RESOLVED_STAGING="$(crane digest "${STAGING_REF}")"
if [[ "${RESOLVED_STAGING}" != "${STAGING_DIGEST}" ]]; then
  echo "ERROR: resolved staging digest '${RESOLVED_STAGING}' != expected '${STAGING_DIGEST}'" >&2
  exit 1
fi
echo "Verified staging image exists: ${STAGING_REF}"

PUBLIC_ALREADY_MATCHES=0
if EXISTING_PUBLIC="$(crane digest "${PUBLIC_TAG_REF}" 2>/dev/null)"; then
  if [[ "${EXISTING_PUBLIC}" == "${STAGING_DIGEST}" ]]; then
    PUBLIC_ALREADY_MATCHES=1
  else
    echo "ERROR: ${PUBLIC_TAG_REF} already exists with different digest (${EXISTING_PUBLIC} != ${STAGING_DIGEST}); refusing to overwrite." >&2
    exit 1
  fi
fi

# Durably attach and digest-verify the matching legal/GPL source archive on the
# published GitHub Release (or draft only with ALLOW_DRAFT_RELEASE=1) strictly
# BEFORE crane copy so no public image is ever promoted ahead of its
# corresponding publicly downloadable source archive.
LEGAL_TAR_NAME="$(basename "${LEGAL_TAR}")"
LEGAL_LOCAL_DIGEST="sha256:$(sha256sum "${LEGAL_TAR}" | awk '{print $1}')"
LEGAL_LOCAL_SIZE="$(stat -c '%s' "${LEGAL_TAR}")"
if [[ "${LEGAL_NEEDS_UPLOAD}" == "1" ]]; then
  echo "Uploading legal/GPL source archive '${LEGAL_TAR_NAME}' to GitHub Release '${TAG}' before crane copy..."
  if ! gh release upload "${TAG}" --repo "${REPO}" "${LEGAL_TAR}"; then
    echo "ERROR: gh release upload failed for '${LEGAL_TAR_NAME}' on '${TAG}' before crane copy; aborting promotion. Check whether an asset collided or whether Immutable Releases is enabled on ${REPO}." >&2
    exit 1
  fi
fi

LEGAL_VERIFY_JSON="${WORK_TMP}/release-legal-verify.json"
LEGAL_VERIFY_ERR="${WORK_TMP}/release-legal-verify.err"
LEGAL_VERIFIED=0
for ((attempt = 1; attempt <= LEGAL_VERIFY_ATTEMPTS; attempt++)); do
  if ! gh api "repos/${REPO}/releases/${REL_ID}" > "${LEGAL_VERIFY_JSON}" 2> "${LEGAL_VERIFY_ERR}"; then
    echo "WARNING: attempt ${attempt}/${LEGAL_VERIFY_ATTEMPTS} failed to fetch GitHub Release '${TAG}' (id=${REL_ID}) for '${LEGAL_TAR_NAME}' digest verification:" >&2
    cat "${LEGAL_VERIFY_ERR}" >&2
    verify_rc=3
  else
    verify_rc=0
    verify_release_identity "${LEGAL_VERIFY_JSON}" "${TAG}" "${REL_ID}" || verify_rc=$?
    if [[ "${verify_rc}" -eq 0 ]]; then
      python3 -B - "${LEGAL_VERIFY_JSON}" "${TAG}" "${LEGAL_TAR_NAME}" "${LEGAL_LOCAL_DIGEST}" "${LEGAL_LOCAL_SIZE}" "${ALLOW_DRAFT_RELEASE:-}" <<'PY' || verify_rc=$?
import json
import re
import sys

rel = json.load(open(sys.argv[1], encoding="utf-8"))
tag = sys.argv[2]
asset_name = sys.argv[3]
expected_digest = sys.argv[4]
expected_size = int(sys.argv[5])
allow_draft = sys.argv[6] == "1"

is_draft = rel.get("draft")
if not isinstance(is_draft, bool):
    print(f"ERROR: GitHub Release '{tag}' reports unexpected draft={is_draft!r} (expected boolean).", file=sys.stderr)
    sys.exit(2)
if is_draft and not allow_draft:
    print(
        f"ERROR: GitHub Release '{tag}' is a draft; refusing to promote before '{asset_name}' is publicly downloadable.",
        file=sys.stderr,
    )
    sys.exit(2)

matches = [
    a
    for a in (rel.get("assets") or [])
    if isinstance(a, dict) and a.get("name") == asset_name
]
if len(matches) > 1:
    print(f"ERROR: found {len(matches)} release assets named '{asset_name}' on '{tag}'.", file=sys.stderr)
    sys.exit(2)
if not matches:
    print(f"Waiting for uploaded release asset '{asset_name}' to appear on '{tag}'...", file=sys.stderr)
    sys.exit(3)

asset = matches[0]
asset_state = asset.get("state")
if asset_state == "starter":
    print(f"Waiting for release asset '{asset_name}' on '{tag}' to finish uploading (state=starter)...", file=sys.stderr)
    sys.exit(3)
if asset_state != "uploaded":
    print(
        f"ERROR: release asset '{asset_name}' on '{tag}' has unexpected state {asset_state!r} (expected 'uploaded').",
        file=sys.stderr,
    )
    sys.exit(2)

remote_digest = asset.get("digest")
if remote_digest is None or remote_digest == "":
    print(f"Waiting for release asset '{asset_name}' digest to populate on '{tag}'...", file=sys.stderr)
    sys.exit(3)
if not isinstance(remote_digest, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", remote_digest):
    print(f"ERROR: release asset '{asset_name}' on '{tag}' has invalid digest {remote_digest!r}.", file=sys.stderr)
    sys.exit(2)
if remote_digest != expected_digest:
    print(
        f"ERROR: uploaded release asset '{asset_name}' digest mismatch on '{tag}': "
        f"remote={remote_digest}, local={expected_digest}.",
        file=sys.stderr,
    )
    sys.exit(2)

remote_size = asset.get("size")
if not isinstance(remote_size, int) or isinstance(remote_size, bool) or remote_size != expected_size:
    print(
        f"ERROR: uploaded release asset '{asset_name}' size mismatch on '{tag}': "
        f"remote={remote_size!r}, local={expected_size}.",
        file=sys.stderr,
    )
    sys.exit(2)

print(
    f"OK: verified release asset '{asset_name}' on '{tag}' before crane copy "
    f"(state=uploaded, size={remote_size}, digest={remote_digest})."
)
PY
    fi
  fi
  if [[ "${verify_rc}" -eq 0 ]]; then
    LEGAL_VERIFIED=1
    break
  fi
  if [[ "${verify_rc}" -ne 3 ]]; then
    echo "ERROR: aborting promotion before crane copy because '${LEGAL_TAR_NAME}' failed verification on '${TAG}'." >&2
    exit 1
  fi
  if [[ "${attempt}" -lt "${LEGAL_VERIFY_ATTEMPTS}" && "${LEGAL_VERIFY_DELAY_S}" -gt 0 ]]; then
    sleep "${LEGAL_VERIFY_DELAY_S}"
  fi
done
if [[ "${LEGAL_VERIFIED}" -ne 1 ]]; then
  echo "ERROR: could not verify uploaded '${LEGAL_TAR_NAME}' digest on '${TAG}' after ${LEGAL_VERIFY_ATTEMPTS} attempt(s); aborting before crane copy." >&2
  exit 1
fi

if [[ "${PUBLIC_ALREADY_MATCHES}" == "1" ]]; then
  echo "Public tag ${PUBLIC_TAG_REF} already points to ${STAGING_DIGEST}; skipping crane copy."
else
  echo "Copying ${STAGING_REF} -> ${PUBLIC_TAG_REF}..."
  crane copy --no-clobber "${STAGING_REF}" "${PUBLIC_TAG_REF}"
fi

PROMOTED_DIGEST="$(crane digest "${PUBLIC_TAG_REF}")"
if [[ "${PROMOTED_DIGEST}" != "${STAGING_DIGEST}" ]]; then
  echo "ERROR: promoted digest '${PROMOTED_DIGEST}' != expected '${STAGING_DIGEST}'" >&2
  exit 1
fi
echo "Verified promoted image digest: ${PUBLIC_TAG_REF} -> ${PROMOTED_DIGEST}"

CERT_ID_RE="^https://github\\.com/gke-labs/hibernaut/\\.github/workflows/promote\\.yaml@(refs/heads/main|refs/tags/v${VER_ESCAPED})$"

if [[ "${BUNDLE_EXISTS}" == "1" ]]; then
  EXISTING_BUNDLE="${WORK_TMP}/existing-${BUNDLE_NAME}"
  echo "Existing release asset '${BUNDLE_NAME}' found; downloading and verifying..."
  gh release download "${TAG}" --repo "${REPO}" --pattern "${BUNDLE_NAME}" --output "${EXISTING_BUNDLE}"
  if ! cosign verify-blob-attestation \
    --bundle "${EXISTING_BUNDLE}" \
    --type "${COSIGN_SIGN_PREDICATE_TYPE}" \
    --digest "${STAGING_DIGEST#sha256:}" \
    --digestAlg sha256 \
    --certificate-oidc-issuer "${CERT_OIDC_ISSUER}" \
    --certificate-identity-regexp "${CERT_ID_RE}" >/dev/null; then
    echo "ERROR: existing release asset '${BUNDLE_NAME}' failed cosign verification; refusing to overwrite." >&2
    exit 1
  fi
  if ! cosign verify \
    --certificate-oidc-issuer "${CERT_OIDC_ISSUER}" \
    --certificate-identity-regexp "${CERT_ID_RE}" \
    "${PUBLIC_DIGEST_REF}" >/dev/null; then
    echo "ERROR: existing '${BUNDLE_NAME}' verified, but registry signature on ${PUBLIC_DIGEST_REF} failed verification; refusing to overwrite existing bundle." >&2
    exit 1
  fi
  echo "OK: existing standalone bundle and registry signature verified; skipping re-sign and bundle upload."
else
  echo "Signing ${PUBLIC_DIGEST_REF} with keyless cosign..."
  cosign sign --yes --bundle "${BUNDLE_PATH}" "${PUBLIC_DIGEST_REF}"
  chmod 0644 "${BUNDLE_PATH}"
  test -s "${BUNDLE_PATH}"

  echo "Verifying registry signature on ${PUBLIC_DIGEST_REF}..."
  cosign verify \
    --certificate-oidc-issuer "${CERT_OIDC_ISSUER}" \
    --certificate-identity-regexp "${CERT_ID_RE}" \
    "${PUBLIC_DIGEST_REF}" >/dev/null

  echo "Verifying standalone Sigstore bundle ${BUNDLE_NAME}..."
  cosign verify-blob-attestation \
    --bundle "${BUNDLE_PATH}" \
    --type "${COSIGN_SIGN_PREDICATE_TYPE}" \
    --digest "${STAGING_DIGEST#sha256:}" \
    --digestAlg sha256 \
    --certificate-oidc-issuer "${CERT_OIDC_ISSUER}" \
    --certificate-identity-regexp "${CERT_ID_RE}" >/dev/null
  echo "OK: cosign registry signature and standalone bundle verified."
  UPLOAD_ASSETS+=("${BUNDLE_PATH}")
fi

if [[ "${#UPLOAD_ASSETS[@]}" -eq 0 ]]; then
  if [[ "${LEGAL_NEEDS_UPLOAD}" == "1" ]]; then
    echo "All 6 remaining release assets are already present and verified on '${TAG}' (${LEGAL_TAR_NAME} uploaded and verified above)."
  else
    echo "All 7 release assets are already present and verified on '${TAG}'; nothing to upload."
  fi
else
  echo "Uploading ${#UPLOAD_ASSETS[@]} remaining release asset(s) to GitHub Release '${TAG}'..."
  if ! gh release upload "${TAG}" --repo "${REPO}" "${UPLOAD_ASSETS[@]}"; then
    echo "ERROR: gh release upload failed for '${TAG}'. Check whether an asset collided or whether Immutable Releases is enabled on ${REPO}." >&2
    exit 1
  fi
fi

echo "Promotion complete: ${PUBLIC_TAG_REF}@${STAGING_DIGEST}"
