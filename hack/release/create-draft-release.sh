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
# Creates a draft source-only GitHub Release for a semantic version tag
# (vX.Y.Z). Verifies VERSION matches the tag, checks 0-byte runtime-pathspec
# diff against build/<TAG> when that tag exists, extracts the matching
# CHANGELOG.md section, and rewrites relative ./docs/ links in the generated
# release notes to tag-pinned GitHub blob URLs (keeping CHANGELOG.md intact).

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${REPO_ROOT}"

TAG="${TAG:-${GITHUB_REF_NAME:-}}"
REF_TYPE="${REF_TYPE:-${GITHUB_REF_TYPE:-}}"

if [[ "${REF_TYPE}" != "tag" ]]; then
  echo "ERROR: release workflow must run on a tag ref (got GITHUB_REF_TYPE='${REF_TYPE}')" >&2
  exit 1
fi
if [[ ! "${TAG}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "ERROR: invalid release tag '${TAG}' (expected vX.Y.Z)" >&2
  exit 1
fi

EXPECTED_VER="${TAG#v}"
FILE_VER="$(tr -d '[:space:]' < "${REPO_ROOT}/VERSION")"
if [[ "${FILE_VER}" != "${EXPECTED_VER}" ]]; then
  echo "ERROR: VERSION file ('${FILE_VER}') does not match tag '${TAG}' (expected '${EXPECTED_VER}')" >&2
  exit 1
fi

TAG_COMMIT="$(git rev-parse --verify --quiet "refs/tags/${TAG}^{commit}" || true)"
HEAD_COMMIT="$(git rev-parse --verify HEAD)"
if [[ -z "${TAG_COMMIT}" || "${TAG_COMMIT}" != "${HEAD_COMMIT}" ]]; then
  echo "ERROR: checked-out HEAD (${HEAD_COMMIT}) does not match refs/tags/${TAG} (${TAG_COMMIT:-missing})" >&2
  exit 1
fi

# Probe and fetch companion non-v build/<TAG> tag if it exists on origin.
ls_rc=0
git ls-remote --exit-code --tags origin "refs/tags/build/${TAG}" >/dev/null 2>&1 || ls_rc=$?
if [[ "${ls_rc}" -eq 0 ]]; then
  git fetch --no-tags origin "refs/tags/build/${TAG}:refs/tags/build/${TAG}"
elif [[ "${ls_rc}" -ne 2 ]]; then
  echo "ERROR: git ls-remote failed probing refs/tags/build/${TAG} (exit ${ls_rc})" >&2
  exit 1
fi

RUNTIME_PATHSPEC=(
  cmd/
  pkg/
  third_party/
  Dockerfile
  go.mod
  go.sum
  go.work
  go.work.sum
  cloudbuild.yaml
  LICENSE
  NOTICE
  THIRD_PARTY_NOTICES.md
  VERSION
  hack/verify-criu-sysctls.py
  hack/test-criu-confinement.sh
  deploy/charts/gke-hibernaut/templates/
  deploy/charts/gke-hibernaut/crds/
  deploy/charts/gke-hibernaut/Chart.yaml
  deploy/charts/gke-hibernaut/values.yaml
  deploy/charts/gke-hibernaut/values.schema.json
  deploy/manifests/install.yaml
)

if git rev-parse --verify --quiet "refs/tags/build/${TAG}^{commit}" >/dev/null; then
  echo "Found companion tag build/${TAG}; verifying 0-byte diff on image/render pathspec..."
  if ! git diff --quiet "refs/tags/build/${TAG}" "refs/tags/${TAG}" -- "${RUNTIME_PATHSPEC[@]}"; then
    echo "ERROR: non-empty diff between build/${TAG} and refs/tags/${TAG} on image/render pathspec:" >&2
    git diff --stat "refs/tags/build/${TAG}" "refs/tags/${TAG}" -- "${RUNTIME_PATHSPEC[@]}" >&2
    exit 1
  fi
  echo "OK: 0-byte diff between build/${TAG} and refs/tags/${TAG} on image/render pathspec."
  if ! git diff --quiet "refs/tags/build/${TAG}" "refs/tags/${TAG}" -- .github/ hack/release/; then
    echo "WARNING: non-empty diff between build/${TAG} and refs/tags/${TAG} on .github/ or hack/release/ (non-fatal):" >&2
    git diff --stat "refs/tags/build/${TAG}" "refs/tags/${TAG}" -- .github/ hack/release/ >&2
  fi
else
  echo "No companion tag build/${TAG} present; skipping image/render pathspec diff check."
fi

if gh release view "${TAG}" >/dev/null 2>&1; then
  echo "ERROR: GitHub Release '${TAG}' already exists; refusing to recreate or overwrite." >&2
  exit 1
fi

SOURCE_COMMIT="unknown"
if [[ -f "${REPO_ROOT}/SOURCE_COMMIT" ]]; then
  SOURCE_COMMIT="$(tr -d '[:space:]' < "${REPO_ROOT}/SOURCE_COMMIT")"
fi

WORK_TMP="$(mktemp -d)"
trap 'rm -rf "${WORK_TMP}"' EXIT
NOTES_FILE="${WORK_TMP}/release-notes.md"

REPO="${GITHUB_REPOSITORY:-gke-labs/hibernaut}"
python3 -B - "${REPO_ROOT}/CHANGELOG.md" "${EXPECTED_VER}" "${TAG}" "${SOURCE_COMMIT}" "${NOTES_FILE}" "${REPO}" <<'PY'
import pathlib
import re
import sys

changelog_path = pathlib.Path(sys.argv[1])
version = sys.argv[2]
tag = sys.argv[3]
source_commit = sys.argv[4]
notes_path = pathlib.Path(sys.argv[5])
repo = sys.argv[6]

fence_open_re = re.compile(r"^\s*(`{3,}|~{3,})(.*)$")
list_item_re = re.compile(r"^\s*(?:[-*+]|\d+[.)])\s+")
inline_code_re = re.compile(r"(?<!`)(`+)(?!`).*?(?<!`)\1(?!`)", flags=re.DOTALL)
rel_docs_link_re = re.compile(
    r"\]\(\./docs/((?:\([^()\s]*\)|[^()\s])+)(?=\)|\s+[\"'])"
)

def rewrite_relative_docs_links(markdown: str, docs_base: str) -> str:
    """Rewrites relative ](./docs/...) links outside code blocks and inline code."""
    def replace_link(match: re.Match[str]) -> str:
        target = match.group(1)
        path_part = target.split("#", 1)[0].split("?", 1)[0]
        if any(seg == ".." for seg in path_part.split("/")):
            return match.group(0)
        return f"]({docs_base}{target}"

    def rewrite_prose_block(block_lines: list[str]) -> list[str]:
        text = "\n".join(block_lines)
        out: list[str] = []
        pos = 0
        for cm in inline_code_re.finditer(text):
            out.append(rel_docs_link_re.sub(replace_link, text[pos:cm.start()]))
            out.append(cm.group(0))
            pos = cm.end()
        out.append(rel_docs_link_re.sub(replace_link, text[pos:]))
        return "".join(out).split("\n")

    result: list[str] = []
    prose_buf: list[str] = []
    fence_char = ""
    fence_len = 0
    in_list = False
    in_indented_code = False
    prev_blank = True

    def flush_prose() -> None:
        if prose_buf:
            result.extend(rewrite_prose_block(prose_buf))
            prose_buf.clear()

    for line in markdown.split("\n"):
        if fence_char:
            result.append(line)
            if re.match(rf"^\s*{re.escape(fence_char)}{{{fence_len},}}\s*$", line):
                fence_char = ""
                fence_len = 0
                prev_blank = False
            continue

        if not line.strip():
            flush_prose()
            result.append(line)
            prev_blank = True
            continue

        is_indented = line.startswith("    ") or line.startswith("\t")
        if not in_list and (prev_blank or in_indented_code) and is_indented:
            flush_prose()
            result.append(line)
            in_indented_code = True
            prev_blank = False
            continue
        in_indented_code = False

        fm = fence_open_re.match(line)
        if fm and not (fm.group(1)[0] == "`" and "`" in fm.group(2)):
            flush_prose()
            fence_char = fm.group(1)[0]
            fence_len = len(fm.group(1))
            result.append(line)
            prev_blank = False
            continue

        if list_item_re.match(line):
            in_list = True
        elif not line.startswith((" ", "\t")) and (prev_blank or line.startswith("#")):
            in_list = False

        prose_buf.append(line)
        prev_blank = False

    flush_prose()
    return "\n".join(result)

section = ""
if changelog_path.is_file():
    lines = changelog_path.read_text(encoding="utf-8").splitlines()
    start_re = re.compile(rf"^##\s+\[?v?{re.escape(version)}\]?(?:\s|$)")
    start_idx = None
    scan_fence_char = ""
    scan_fence_len = 0
    for idx, line in enumerate(lines):
        if scan_fence_char:
            if re.match(rf"^\s*{re.escape(scan_fence_char)}{{{scan_fence_len},}}\s*$", line):
                scan_fence_char = ""
                scan_fence_len = 0
            continue
        fm = fence_open_re.match(line)
        if fm and not (fm.group(1)[0] == "`" and "`" in fm.group(2)):
            scan_fence_char = fm.group(1)[0]
            scan_fence_len = len(fm.group(1))
            continue
        if start_re.match(line):
            start_idx = idx + 1
            break
    if start_idx is not None:
        end_idx = len(lines)
        for idx in range(start_idx, len(lines)):
            line = lines[idx]
            if scan_fence_char:
                if re.match(rf"^\s*{re.escape(scan_fence_char)}{{{scan_fence_len},}}\s*$", line):
                    scan_fence_char = ""
                    scan_fence_len = 0
                continue
            fm = fence_open_re.match(line)
            if fm and not (fm.group(1)[0] == "`" and "`" in fm.group(2)):
                scan_fence_char = fm.group(1)[0]
                scan_fence_len = len(fm.group(1))
                continue
            if line.startswith("## "):
                end_idx = idx
                break
        section = "\n".join(lines[start_idx:end_idx]).strip()

docs_base = f"https://github.com/{repo}/blob/{tag}/docs/"
quickstart_url = f"{docs_base}quickstart.md"
changelog_url = f"https://github.com/{repo}/blob/{tag}/CHANGELOG.md"
experimental_notice = (
    "> Hibernaut is experimental open-source software and is not an officially supported Google product."
)

if section:
    section = rewrite_relative_docs_links(section, docs_base)

parts = [
    f"## Hibernaut {tag}",
    "",
    f"Provenance: `SOURCE_COMMIT={source_commit}`",
    "",
    f"This is the source release of Hibernaut `{tag}`. To build and install the "
    f"container image from source, follow [`docs/quickstart.md`]({quickstart_url}).",
    "",
]
if "experimental open-source software" not in section.lower():
    parts.extend([experimental_notice, ""])
if section:
    parts.extend([section, ""])
else:
    parts.extend([
        f"See [`CHANGELOG.md`]({changelog_url}) and the full commit history for `{tag}`.",
        "",
    ])

notes_path.write_text("\n".join(parts), encoding="utf-8")
PY

gh release create "${TAG}" \
  --draft \
  --verify-tag \
  --title "Hibernaut ${TAG}" \
  --notes-file "${NOTES_FILE}"
echo "Created draft source release: Hibernaut ${TAG}"
