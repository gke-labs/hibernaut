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
# Packages hibernaut-v<VERSION>-legal-and-gpl-source.tar.gz containing:
#   1. Extracted /legal/ from the runtime image (CRIU source archive with
#      verified SHA-256, patch, snapshot_inet_remap.c, BUILD_INSTRUCTIONS.txt,
#      COPYING, LICENSE, NOTICE, THIRD_PARTY_NOTICES.md, Dockerfile,
#      snapshot-binaries-dpkg-manifest.txt, and THIRD_PARTY_NOTICES/).
#   2. Matching Ubuntu 24.04 source packages (.dsc plus all referenced tarballs,
#      verified against .dsc SHA-256 checksums) for all 12 required GPL/LGPL
#      source packages backing /snapshot-binaries/{libc,lib}, plus any
#      additional GPL/LGPL-licensed package detected dynamically in
#      /legal/snapshot-binaries-dpkg-manifest.txt.
#   3. Full verbatim github.com/cyphar/filepath-securejoin (MPL-2.0) module
#      source matching the exact version pinned in go.mod / go.sum.
#   4. Top-level THIRD_PARTY_NOTICES.md, dpkg-manifest.txt, MANIFEST.txt, and
#      MANIFEST.sha256 listing every bundled file and its SHA-256.

set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  hack/release/package-legal-and-gpl-source.sh <legal-dir> <dpkg-manifest> <output-tar-gz> <version> [image-digest]
EOF
}

if [[ $# -lt 4 || $# -gt 5 ]]; then
  usage >&2
  exit 1
fi

LEGAL_DIR="$1"
DPKG_MANIFEST="$2"
OUTPUT_TAR="$3"
VERSION="$4"
IMAGE_DIGEST="${5:-unknown}"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
EXPECTED_CRIU_SRC_SHA256="81e3dcdd31ec20c4c6d7a29cfd6ff04ba050163be3aea38e67b82bb31d0aa461"
MAX_TARBALL_BYTES=1900000000

if [[ ! "${VERSION}" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "ERROR: invalid VERSION '${VERSION}'" >&2
  exit 1
fi
if [[ ! -d "${LEGAL_DIR}" ]]; then
  echo "ERROR: legal directory not found: ${LEGAL_DIR}" >&2
  exit 1
fi
if [[ ! -s "${DPKG_MANIFEST}" ]]; then
  echo "ERROR: dpkg-manifest.txt missing or empty: ${DPKG_MANIFEST}" >&2
  exit 1
fi

for req_file in \
  CRIU/COPYING \
  CRIU/criu-src.tar.gz \
  CRIU/criu-gke-hibernaut.patch \
  CRIU/BUILD_INSTRUCTIONS.txt \
  CRIU/snapshot_inet_remap.c \
  hibernaut/LICENSE \
  hibernaut/NOTICE \
  hibernaut/THIRD_PARTY_NOTICES.md \
  hibernaut/Dockerfile \
  THIRD_PARTY_NOTICES.md \
  snapshot-binaries-dpkg-manifest.txt \
  THIRD_PARTY_NOTICES/go-stdlib/LICENSE \
  THIRD_PARTY_NOTICES/rust-stdlib/COPYRIGHT \
  THIRD_PARTY_NOTICES/rust-stdlib/LICENSE-APACHE \
  THIRD_PARTY_NOTICES/rust-stdlib/LICENSE-MIT \
  THIRD_PARTY_NOTICES/musl-rust-self-contained/COPYRIGHT \
  THIRD_PARTY_NOTICES/musl-ubuntu/ubuntu-musl-dpkg.txt \
  THIRD_PARTY_NOTICES/musl-ubuntu/musl-dev.copyright; do
  if [[ ! -f "${LEGAL_DIR}/${req_file}" ]]; then
    echo "ERROR: missing required extracted legal file: ${LEGAL_DIR}/${req_file}" >&2
    exit 1
  fi
done

printf '%s  %s\n' "${EXPECTED_CRIU_SRC_SHA256}" "${LEGAL_DIR}/CRIU/criu-src.tar.gz" | sha256sum -c -
if ! cmp -s "${LEGAL_DIR}/CRIU/criu-gke-hibernaut.patch" "${REPO_ROOT}/third_party/criu/criu-gke-hibernaut.patch"; then
  echo "ERROR: image /legal/CRIU/criu-gke-hibernaut.patch differs from repository patch" >&2
  exit 1
fi
if ! cmp -s "${LEGAL_DIR}/CRIU/snapshot_inet_remap.c" "${REPO_ROOT}/third_party/ai-dynamo-snapshot/agent/plugins/inet-remap/snapshot_inet_remap.c"; then
  echo "ERROR: image /legal/CRIU/snapshot_inet_remap.c differs from repository source" >&2
  exit 1
fi

RUST_CRATE_DIR_COUNT="$(find "${LEGAL_DIR}/THIRD_PARTY_NOTICES/rust-crates" -mindepth 1 -maxdepth 1 -type d | wc -l | tr -d '[:space:]')"
if [[ "${RUST_CRATE_DIR_COUNT}" -lt 1 ]]; then
  echo "ERROR: no Rust runtime crate notice directories found under THIRD_PARTY_NOTICES/rust-crates" >&2
  exit 1
fi

UBUNTU_DIGEST="$(sed -n 's/^ARG UBUNTU_DIGEST=//p' "${REPO_ROOT}/Dockerfile" | head -n 1 | tr -d '[:space:]')"
GO_VERSION="$(sed -n 's/^ARG GO_VERSION=//p' "${REPO_ROOT}/Dockerfile" | head -n 1 | tr -d '[:space:]')"
GO_IMAGE_DIGEST="$(sed -n 's/^ARG GO_IMAGE_DIGEST=//p' "${REPO_ROOT}/Dockerfile" | head -n 1 | tr -d '[:space:]')"

if [[ ! "${UBUNTU_DIGEST}" =~ ^sha256:[0-9a-f]{64}$ ]]; then
  echo "ERROR: failed to parse UBUNTU_DIGEST from Dockerfile (got '${UBUNTU_DIGEST}')" >&2
  exit 1
fi
if [[ -z "${GO_VERSION}" || ! "${GO_IMAGE_DIGEST}" =~ ^sha256:[0-9a-f]{64}$ ]]; then
  echo "ERROR: failed to parse GO_VERSION / GO_IMAGE_DIGEST from Dockerfile" >&2
  exit 1
fi

SECUREJOIN_VER="$(python3 -B - "${REPO_ROOT}" <<'PY'
import pathlib
import re
import sys

root = pathlib.Path(sys.argv[1])
versions = {}
for rel in ("go.mod", "third_party/ai-dynamo-snapshot/agent/go.mod"):
    txt = (root / rel).read_text(encoding="utf-8")
    m = re.search(r"^\s*github\.com/cyphar/filepath-securejoin\s+(v[^\s]+)", txt, flags=re.MULTILINE)
    if not m:
        raise SystemExit(f"ERROR: github.com/cyphar/filepath-securejoin not found in {rel}")
    versions[rel] = m.group(1)
vals = set(versions.values())
if len(vals) != 1:
    raise SystemExit(f"ERROR: mismatched filepath-securejoin versions: {versions}")
print(next(iter(vals)))
PY
)"

WORK_TMP="$(mktemp -d)"
cleanup() {
  chmod -R u+rwX "${WORK_TMP}" 2>/dev/null || true
  rm -rf "${WORK_TMP}"
}
trap cleanup EXIT

REQ_TSV="${WORK_TMP}/required-ubuntu-sources.tsv"
python3 -B "${REPO_ROOT}/hack/release/legal_source_resolver.py" \
  "${LEGAL_DIR}/snapshot-binaries-dpkg-manifest.txt" \
  "${LEGAL_DIR}/THIRD_PARTY_NOTICES/ubuntu-snapshot-binaries" \
  "${REQ_TSV}"

UBUNTU_SRC_DIR="${WORK_TMP}/ubuntu-source-packages"
GO_SRC_DIR="${WORK_TMP}/go-source/filepath-securejoin"
mkdir -p "${UBUNTU_SRC_DIR}" "${GO_SRC_DIR}"

HOST_UID="$(id -u)"
HOST_GID="$(id -g)"

echo "Downloading matching Ubuntu 24.04 source packages using ubuntu:24.04@${UBUNTU_DIGEST}"
docker run --rm \
  --platform linux/amd64 \
  -e DEBIAN_FRONTEND=noninteractive \
  -e "HOST_UID=${HOST_UID}" \
  -e "HOST_GID=${HOST_GID}" \
  -v "${UBUNTU_SRC_DIR}:/out" \
  -v "${REQ_TSV}:/tmp/req.tsv:ro" \
  "ubuntu:24.04@${UBUNTU_DIGEST}" \
  bash -euo pipefail -c '
    sed -i "s/^Types: deb$/Types: deb deb-src/" /etc/apt/sources.list.d/ubuntu.sources
    grep -q "^Types: deb deb-src$" /etc/apt/sources.list.d/ubuntu.sources
    apt-get update
    while IFS=$'\''\t'\'' read -r srcpkg srcver; do
      [[ -n "${srcpkg}" ]] || continue
      mkdir -p "/out/${srcpkg}"
      (
        cd "/out/${srcpkg}"
        echo "Fetching ${srcpkg}=${srcver}"
        apt-get source --download-only --only-source "${srcpkg}=${srcver}"
      )
    done < /tmp/req.tsv
    chown -R "${HOST_UID}:${HOST_GID}" /out
  '

python3 -B - "${REQ_TSV}" "${UBUNTU_SRC_DIR}" <<'PY'
import hashlib
import pathlib
import sys

req_path = pathlib.Path(sys.argv[1])
src_root = pathlib.Path(sys.argv[2])

def sha256_file(path: pathlib.Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()

for raw in req_path.read_text(encoding="utf-8").splitlines():
    if not raw.strip():
        continue
    srcpkg, srcver = raw.split("\t", 1)
    ver_no_epoch = srcver.split(":", 1)[1] if ":" in srcver else srcver
    pkg_dir = src_root / srcpkg
    dsc_path = pkg_dir / f"{srcpkg}_{ver_no_epoch}.dsc"
    if not dsc_path.is_file():
        found = sorted(p.name for p in pkg_dir.iterdir()) if pkg_dir.is_dir() else []
        raise SystemExit(
            f"ERROR: expected {dsc_path.name} for {srcpkg}={srcver}, found {found}"
        )
    in_sha256 = False
    referenced = []
    for line in dsc_path.read_text(encoding="utf-8", errors="replace").splitlines():
        if line == "Checksums-Sha256:":
            in_sha256 = True
            continue
        if in_sha256:
            if not line.startswith(" "):
                in_sha256 = False
                continue
            parts = line.strip().split()
            if len(parts) != 3:
                raise SystemExit(f"ERROR: malformed Checksums-Sha256 line in {dsc_path}: {line!r}")
            referenced.append((parts[0], int(parts[1]), parts[2]))
    if not referenced:
        raise SystemExit(f"ERROR: {dsc_path} contained no Checksums-Sha256 entries")
    for expected_sha, expected_size, fname in referenced:
        if "/" in fname or fname in {".", ".."}:
            raise SystemExit(f"ERROR: unsafe filename {fname!r} in {dsc_path}")
        fpath = pkg_dir / fname
        if not fpath.is_file():
            raise SystemExit(f"ERROR: missing source file {fpath} referenced by {dsc_path.name}")
        actual_size = fpath.stat().st_size
        if actual_size != expected_size:
            raise SystemExit(
                f"ERROR: size mismatch for {fpath}: expected {expected_size}, got {actual_size}"
            )
        actual_sha = sha256_file(fpath)
        if actual_sha != expected_sha:
            raise SystemExit(
                f"ERROR: SHA-256 mismatch for {fpath}: expected {expected_sha}, got {actual_sha}"
            )
    print(f"Verified {dsc_path.name} ({len(referenced)} referenced files)")
PY

echo "Downloading verbatim github.com/cyphar/filepath-securejoin@${SECUREJOIN_VER} source"
docker run --rm \
  --platform linux/amd64 \
  -e GOTOOLCHAIN=local \
  -e GOWORK=off \
  -e "SECUREJOIN_VER=${SECUREJOIN_VER}" \
  -e "HOST_UID=${HOST_UID}" \
  -e "HOST_GID=${HOST_GID}" \
  -v "${REPO_ROOT}:/src:ro" \
  -v "${GO_SRC_DIR}:/out" \
  -w /src \
  "golang:${GO_VERSION}@${GO_IMAGE_DIGEST}" \
  sh -eu -c '
    go mod download github.com/cyphar/filepath-securejoin
    mod_ver="$(go list -m -f "{{.Version}}" github.com/cyphar/filepath-securejoin)"
    test "${mod_ver}" = "${SECUREJOIN_VER}"
    mod_dir="$(go list -m -f "{{.Dir}}" github.com/cyphar/filepath-securejoin)"
    test -n "${mod_dir}"
    test -d "${mod_dir}"
    dest="/out/filepath-securejoin-${SECUREJOIN_VER}"
    mkdir -p "${dest}"
    cp -a "${mod_dir}/." "${dest}/"
    chmod -R u+rwX,go+rX,go-w "${dest}"
    chown -R "${HOST_UID}:${HOST_GID}" /out
  '

SJ_ROOT="${GO_SRC_DIR}/filepath-securejoin-${SECUREJOIN_VER}"
for req_sj in go.mod COPYING.md LICENSE.MPL-2.0; do
  if [[ ! -f "${SJ_ROOT}/${req_sj}" ]]; then
    echo "ERROR: extracted filepath-securejoin missing ${req_sj}" >&2
    exit 1
  fi
done

STAGE_DIR="${WORK_TMP}/stage"
mkdir -p "${STAGE_DIR}"
cp -a "${LEGAL_DIR}" "${STAGE_DIR}/legal"
cp -f "${LEGAL_DIR}/hibernaut/THIRD_PARTY_NOTICES.md" "${STAGE_DIR}/THIRD_PARTY_NOTICES.md"
cp -f "${DPKG_MANIFEST}" "${STAGE_DIR}/dpkg-manifest.txt"
cp -a "${UBUNTU_SRC_DIR}" "${STAGE_DIR}/ubuntu-source-packages"
mkdir -p "${STAGE_DIR}/go-source"
cp -a "${GO_SRC_DIR}" "${STAGE_DIR}/go-source/filepath-securejoin"

(
  cd "${STAGE_DIR}"
  LC_ALL=C find . -type f ! -name 'MANIFEST.sha256' ! -name 'MANIFEST.txt' -print \
    | sed 's|^\./||' \
    | LC_ALL=C sort \
    | xargs -d '\n' sha256sum > MANIFEST.sha256
)

FILE_COUNT="$(wc -l < "${STAGE_DIR}/MANIFEST.sha256" | tr -d '[:space:]')"
UBUNTU_PKG_COUNT="$(wc -l < "${REQ_TSV}" | tr -d '[:space:]')"
{
  printf 'Hibernaut v%s Legal and Corresponding Source Archive\n' "${VERSION}"
  printf 'Image digest: %s\n' "${IMAGE_DIGEST}"
  printf 'CRIU upstream source SHA-256: %s\n' "${EXPECTED_CRIU_SRC_SHA256}"
  printf 'Ubuntu 24.04 base digest: %s\n' "${UBUNTU_DIGEST}"
  printf 'Ubuntu 24.04 GPL/LGPL source packages bundled: %s\n' "${UBUNTU_PKG_COUNT}"
  while IFS=$'\t' read -r srcpkg srcver; do
    printf '  - %s=%s\n' "${srcpkg}" "${srcver}"
  done < "${REQ_TSV}"
  printf 'Go MPL-2.0 module bundled: github.com/cyphar/filepath-securejoin@%s\n' "${SECUREJOIN_VER}"
  printf 'Rust runtime crate notice directories: %s\n' "${RUST_CRATE_DIR_COUNT}"
  printf 'Total hashed files (see MANIFEST.sha256): %s\n' "${FILE_COUNT}"
} > "${STAGE_DIR}/MANIFEST.txt"

mkdir -p "$(dirname "${OUTPUT_TAR}")"
tar --sort=name \
  --mtime="@1761350400" \
  --owner=0 --group=0 --numeric-owner \
  -C "${STAGE_DIR}" \
  -czf "${OUTPUT_TAR}" \
  .

TAR_BYTES="$(stat -c '%s' "${OUTPUT_TAR}")"
echo "Built ${OUTPUT_TAR} (${TAR_BYTES} bytes, ${FILE_COUNT} files)"
if [[ "${TAR_BYTES}" -ge "${MAX_TARBALL_BYTES}" ]]; then
  echo "ERROR: ${OUTPUT_TAR} is ${TAR_BYTES} bytes, exceeding ${MAX_TARBALL_BYTES}-byte limit (< 2 GB GitHub Release asset cap)" >&2
  exit 1
fi
