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
# Synchronizes the canonical release version across VERSION, Helm Chart.yaml/values.yaml,
# Dockerfile default ARG, hibernaut-controller fallback image tag, and rendered manifests.

set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "Usage: $0 <semver-without-leading-v> [sha256:...]" >&2
  echo "Example: $0 0.1.0-alpha.10" >&2
  echo "Example: $0 0.1.0-alpha.10 sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" >&2
  exit 1
fi

RAW_VER="${1#v}"
if [[ ! "${RAW_VER}" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "ERROR: '${RAW_VER}' is not a valid SemVer 2.0.0 version (expected e.g. 0.1.0 or 0.1.0-alpha.1)" >&2
  exit 1
fi

DIGEST="${2:-}"
if [[ -n "${DIGEST}" && ! "${DIGEST}" =~ ^sha256:[0-9a-f]{64}$ ]]; then
  echo "ERROR: '${DIGEST}' is not a valid sha256 image digest (expected sha256:<64 lowercase hex chars>)" >&2
  exit 1
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TAG="v${RAW_VER}"

printf '%s\n' "${RAW_VER}" > "${REPO_ROOT}/VERSION"

python3 - "${REPO_ROOT}" "${RAW_VER}" "${TAG}" "${DIGEST}" <<'PY'
import pathlib, re, sys

root = pathlib.Path(sys.argv[1])
ver = sys.argv[2]
tag = sys.argv[3]
digest = sys.argv[4]
init_ref = f"{tag}@{digest}" if digest else tag

def replace_checked(path: pathlib.Path, pattern: str, repl: str) -> None:
    text = path.read_text()
    new_text, count = re.subn(pattern, repl, text, flags=re.MULTILINE)
    if count == 0:
        raise SystemExit(f"ERROR: pattern {pattern!r} not found in {path}")
    path.write_text(new_text)

replace_checked(root / "deploy/charts/gke-hibernaut/Chart.yaml", r"^version:\s+.*$", f"version: {ver}")
replace_checked(root / "deploy/charts/gke-hibernaut/Chart.yaml", r"^appVersion:\s+.*$", f'appVersion: "{tag}"')
replace_checked(root / "deploy/charts/gke-hibernaut/values.yaml", r"^(\s*tag:\s+).*$", rf"\g<1>{tag}")
replace_checked(root / "deploy/charts/gke-hibernaut/values.yaml", r'^(\s*digest:\s+).*$', rf'\g<1>"{digest}"')
replace_checked(root / "Dockerfile", r"^(ARG VERSION=).*$", rf"\g<1>{ver}")
replace_checked(
    root / "cmd/hibernaut-controller/security_ha.go",
    r'(defaultHibernautInitImage\s*=\s*"[^:"]+?:)[^"]+(")',
    rf"\g<1>{init_ref}\g<2>",
)
tp_notices = root / "THIRD_PARTY_NOTICES.md"
replace_checked(
    tp_notices,
    r"^(#\s*Third-Party Notices\s*\(`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\))",
    rf"\g<1>{tag}\g<2>",
)
replace_checked(
    tp_notices,
    r"^(GKE Hibernaut[^\n`]*\(`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\))",
    rf"\g<1>{tag}\g<2>",
)
cloudbuild = root / "cloudbuild.yaml"
if cloudbuild.is_file():
    replace_checked(
        cloudbuild,
        r"^(\s*#\s*_VERSION=)[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?",
        rf"\g<1>{ver}",
    )
    replace_checked(cloudbuild, r'^(\s*_VERSION:\s+).*$', rf'\g<1>"{ver}"')
    replace_checked(
        cloudbuild,
        r"(must omit a leading 'v' \(for example ')[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?('\))",
        rf"\g<1>{ver}\g<2>",
    )
readme = root / "README.md"
if readme.is_file():
    replace_checked(
        readme,
        r"(GKE Hibernaut\s*\(`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`,\s*`hibernaut\.gke\.io/v1alpha1`\))",
        rf"\g<1>{tag}\g<2>",
    )
    replace_checked(
        readme,
        r"^(##\s*Quickstart\s*\(`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\))",
        rf"\g<1>{tag}\g<2>",
    )
    replace_checked(readme, r"(gke-hibernaut:)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?", rf"\g<1>{tag}")
    replace_checked(
        readme,
        r"(_SBOM_GCS_URI=gs://\$\{CB_STAGE_BUCKET\}/sbom/)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?",
        rf"\g<1>{tag}",
    )
    replace_checked(readme, r"(\$\{IMAGE_REPO\}:)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?", rf"\g<1>{tag}")
    replace_checked(readme, r'^(\s*tag:\s+")v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(")', rf"\g<1>{tag}\g<2>")
    replace_checked(
        readme,
        r"(git clone --branch\s+)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(\s+https://github\.com/gke-labs/hibernaut\.git)",
        rf"\g<1>{tag}\g<2>",
    )
    replace_checked(
        readme,
        r"(Canonical Semantic Version\s*\(`)[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\))",
        rf"\g<1>{ver}\g<2>",
    )
quickstart = root / "docs/quickstart.md"
if quickstart.is_file():
    replace_checked(
        quickstart,
        r"(git clone --branch\s+)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(\s+https://github\.com/gke-labs/hibernaut\.git)",
        rf"\g<1>{tag}\g<2>",
    )
    replace_checked(
        quickstart,
        r"^(#\s*Quickstart Guide\s*\(`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\))",
        rf"\g<1>{tag}\g<2>",
    )
    replace_checked(
        quickstart,
        r"(Experimental Open-Source Project\s*\(`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`,\s*`v1alpha1`\s*API\))",
        rf"\g<1>{tag}\g<2>",
    )
    replace_checked(quickstart, r"(gke-hibernaut:)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?", rf"\g<1>{tag}")
    replace_checked(
        quickstart,
        r"(gke-hibernaut-)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+?)??(\.(?:spdx|cdx)\.json)",
        rf"\g<1>{tag}\g<2>",
    )
    replace_checked(
        quickstart,
        r"(`VERSION`\s*\(`)[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\))",
        rf"\g<1>{ver}\g<2>",
    )
    replace_checked(
        quickstart,
        r"(_SBOM_GCS_URI=gs://\$\{CB_STAGE_BUCKET\}/sbom/)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?",
        rf"\g<1>{tag}",
    )
    replace_checked(quickstart, r"(\$\{IMAGE_REPO\}:)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?", rf"\g<1>{tag}")
    replace_checked(quickstart, r'^(\s*tag:\s+")v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(")', rf"\g<1>{tag}\g<2>")
    replace_checked(
        quickstart,
        r"(`image\.tag`\s*\(`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\))",
        rf"\g<1>{tag}\g<2>",
    )
    replace_checked(
        quickstart,
        r'(--set\s+image\.tag=")v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(")',
        rf"\g<1>{tag}\g<2>",
    )
preemption = root / "docs/preemption.md"
if preemption.is_file():
    replace_checked(
        preemption,
        r"(git clone --branch\s+)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(\s+https://github\.com/gke-labs/hibernaut\.git)",
        rf"\g<1>{tag}\g<2>",
    )
configuration = root / "docs/configuration.md"
if configuration.is_file():
    replace_checked(
        configuration,
        r"^(#\s*Configuration & Helm Values Reference\s*\(`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\))",
        rf"\g<1>{tag}\g<2>",
    )
    replace_checked(
        configuration,
        r"^(\|\s*`image\.tag`\s*\|\s*`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\s*\|\s*`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\s*\|\s*`--set image\.tag=)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`)",
        rf"\g<1>{tag}\g<2>{tag}\g<3>{tag}\g<4>",
    )
    replace_checked(
        configuration,
        r'^(\s*tag:\s+")v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(")',
        rf"\g<1>{tag}\g<2>",
    )
    replace_checked(
        configuration,
        r'^(\|\s*`image\.tag`\s*\|\s*`string`\s*\|\s*`")v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?("`)',
        rf"\g<1>{tag}\g<2>",
    )
    replace_checked(
        configuration,
        r"(git clone --branch\s+)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(\s+https://github\.com/gke-labs/hibernaut\.git)",
        rf"\g<1>{tag}\g<2>",
    )
security_model = root / "docs/security-model.md"
if security_model.is_file():
    replace_checked(
        security_model,
        r"^(#\s*Security & Data-Handling Architecture Guide\s*\(`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\))",
        rf"\g<1>{tag}\g<2>",
    )
    replace_checked(
        security_model,
        r"(Mode\s*\(`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\))",
        rf"\g<1>{tag}\g<2>",
    )
    replace_checked(
        security_model,
        r"^(##\s*3\.\s*`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\s*Capture & Restore Confinement Architecture)",
        rf"\g<1>{tag}\g<2>",
    )
shared_cluster = root / "docs/shared-cluster.md"
if shared_cluster.is_file():
    replace_checked(
        shared_cluster,
        r'^(\s*tag:\s+")v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(")',
        rf"\g<1>{tag}\g<2>",
    )
troubleshooting = root / "docs/troubleshooting-and-uninstall.md"
if troubleshooting.is_file():
    replace_checked(
        troubleshooting,
        r"^(#\s*Troubleshooting & Clean Uninstall Guide\s*\(`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\))",
        rf"\g<1>{tag}\g<2>",
    )
    replace_checked(
        troubleshooting,
        r"^(###\s*2\.1\s*Safe Helm Upgrade Recipe\s*\(Upgrading to\s*`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\))",
        rf"\g<1>{tag}\g<2>",
    )
clone_pattern = r"(git clone --branch\s+)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(\s+https://github\.com/gke-labs/hibernaut\.git)"
for pinned_rel in ("docs/multikueue.md", "docs/workloads.md", "docs/upgrading.md", "docs/storage.md"):
    pinned_doc = root / pinned_rel
    if pinned_doc.is_file():
        replace_checked(pinned_doc, clone_pattern, rf"\g<1>{tag}\g<2>")
upgrading = root / "docs/upgrading.md"
if upgrading.is_file():
    replace_checked(upgrading, r'^(\s*tag:\s+")v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(")', rf"\g<1>{tag}\g<2>")
    replace_checked(upgrading, r"(--set\s+image\.tag=)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?", rf"\g<1>{tag}")
storage_doc = root / "docs/storage.md"
if storage_doc.is_file():
    replace_checked(storage_doc, r"(\$\{IMAGE_REPO\}:)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?", rf"\g<1>{tag}")
known_issues = root / "docs/known-issues.md"
if known_issues.is_file():
    replace_checked(
        known_issues,
        r"^(#\s*Support Matrix, Sizing Guide, Known Issues & FAQ\s*\(`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\))",
        rf"\g<1>{tag}\g<2>",
    )
examples_readme = root / "examples/README.md"
if examples_readme.is_file():
    replace_checked(
        examples_readme,
        r"^(-\s*Hibernaut\s+)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(\s+installed in the\s+`hibernaut-system`)",
        rf"\g<1>{tag}\g<2>",
    )
s3_example = root / "examples/s3-minio-values.yaml"
if s3_example.is_file():
    replace_checked(s3_example, r'^(\s*tag:\s+")v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(")', rf"\g<1>{tag}\g<2>")
live_readme = root / "test/live/README.md"
if live_readme.is_file():
    replace_checked(
        live_readme,
        r"^(#\s*Live Cluster Smoke Tests\s*\(`test/live/`,\s*`)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(`\))",
        rf"\g<1>{tag}\g<2>",
    )
    replace_checked(
        live_readme,
        r"(:v)[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(@sha256:<DIGEST>)",
        rf":v{ver}\g<2>",
    )
    replace_checked(
        live_readme,
        r"(/tmp/hibernaut-smoke-results/)v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?",
        rf"\g<1>{tag}",
    )
makefile = root / "Makefile"
if makefile.is_file():
    replace_checked(makefile, r'^(VERSION\s*\?=\s*\$\(shell tr -d .*?\|\|\s*echo\s+).*(\))$', rf'\g<1>{ver}\g<2>')
PY

if [[ "${SKIP_RENDER_MANIFESTS:-0}" != "1" ]]; then
  bash "${REPO_ROOT}/hack/render-manifests.sh"
fi
if [[ -n "${DIGEST}" ]]; then
  echo "Updated repository version to ${RAW_VER} (${TAG}@${DIGEST})."
else
  echo "Updated repository version to ${RAW_VER} (${TAG}, digest cleared)."
fi
