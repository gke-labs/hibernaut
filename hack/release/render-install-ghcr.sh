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
# Renders promote-time install-ghcr.yaml from deploy/manifests/install.yaml at a
# release tag by pinning the repository to ghcr.io/gke-labs/hibernaut (or
# IMAGE_REPO) and substituting the immutable sha256 image digest placeholder.

set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  hack/release/render-install-ghcr.sh <input-install-yaml> <version> <sha256-digest> <output-install-ghcr-yaml>

Environment:
  IMAGE_REPO  Target container image repository (default: ghcr.io/gke-labs/hibernaut)

Example:
  hack/release/render-install-ghcr.sh deploy/manifests/install.yaml 1.2.3 sha256:<64-hex> install-ghcr.yaml
EOF
}

if [[ $# -ne 4 ]]; then
  usage >&2
  exit 1
fi

INPUT_YAML="$1"
VERSION="$2"
DIGEST="$3"
OUTPUT_YAML="$4"
IMAGE_REPO="${IMAGE_REPO:-ghcr.io/gke-labs/hibernaut}"

if [[ ! -f "${INPUT_YAML}" ]]; then
  echo "ERROR: input manifest not found: ${INPUT_YAML}" >&2
  exit 1
fi
if [[ ! "${VERSION}" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "ERROR: invalid version '${VERSION}' (expected X.Y.Z without leading 'v')" >&2
  exit 1
fi
if [[ ! "${DIGEST}" =~ ^sha256:[0-9a-f]{64}$ ]]; then
  echo "ERROR: invalid digest '${DIGEST}' (expected sha256:<64 lowercase hex>)" >&2
  exit 1
fi
if [[ ! "${IMAGE_REPO}" =~ ^[a-z0-9][a-z0-9._/-]*[a-z0-9]$ ]]; then
  echo "ERROR: invalid IMAGE_REPO '${IMAGE_REPO}'" >&2
  exit 1
fi

mkdir -p "$(dirname "${OUTPUT_YAML}")"

python3 -B - "${INPUT_YAML}" "${VERSION}" "${DIGEST}" "${IMAGE_REPO}" "${OUTPUT_YAML}" <<'PY'
import pathlib
import sys

try:
    import yaml
except ModuleNotFoundError:
    yaml = None

input_path = pathlib.Path(sys.argv[1])
version = sys.argv[2]
digest = sys.argv[3]
image_repo = sys.argv[4]
output_path = pathlib.Path(sys.argv[5])

tag = f"v{version}"
target_ref = f"{image_repo}:{tag}@{digest}"
placeholder_ref = f"<YOUR_ARTIFACT_REGISTRY_REPO>/gke-hibernaut:{tag}@sha256:<YOUR_IMAGE_SHA256_DIGEST>"

text = input_path.read_text(encoding="utf-8")

# Replace the 4 exact manifest image references (GPU agent, CPU agent,
# controller image, and controller HIBERNAUT_INIT_IMAGE env var).
ref_count = text.count(placeholder_ref)
if ref_count != 4:
    raise SystemExit(
        f"ERROR: expected exactly 4 occurrences of '{placeholder_ref}' in {input_path}, found {ref_count}"
    )
rendered = text.replace(placeholder_ref, target_ref)

# Update leading comment block so no stale image/digest placeholders remain.
comment_replacements = [
    (
        "# Generated from deploy/charts/gke-hibernaut via `make render-manifests`. Do not edit by hand.",
        f"# Rendered from deploy/manifests/install.yaml for {target_ref}. Do not edit by hand.",
    ),
    (
        "#   1. Replace <YOUR_ARTIFACT_REGISTRY_REPO>, <YOUR_IMAGE_SHA256_DIGEST>, and\n"
        "#      <YOUR_GCS_SNAPSHOT_BUCKET> in this file before applying:\n"
        "#        kubectl apply -f deploy/manifests/install.yaml",
        "#   1. Replace <YOUR_GCS_SNAPSHOT_BUCKET> in this file before applying\n"
        f"#      (the container image is already pinned to {target_ref}):\n"
        "#        kubectl apply -f install-ghcr.yaml",
    ),
    (
        "#     --set image.repository=<YOUR_ARTIFACT_REGISTRY_REPO>/gke-hibernaut \\\n"
        "#     --set image.digest=sha256:<64-CHAR-LOWERCASE-HEX-DIGEST> \\",
        f"#     --set image.repository={image_repo} \\\n"
        f"#     --set image.digest={digest} \\",
    ),
]
for old, new in comment_replacements:
    if old in rendered:
        rendered = rendered.replace(old, new, 1)

forbidden_tokens = (
    "<YOUR_IMAGE_SHA256_DIGEST>",
    "<YOUR_ARTIFACT_REGISTRY_REPO>",
    "<64-CHAR-LOWERCASE-HEX-DIGEST>",
    "REGION-docker.pkg.dev",
    "YOUR_PROJECT",
)
for tok in forbidden_tokens:
    if tok in rendered:
        raise SystemExit(f"ERROR: rendered {output_path} still contains forbidden placeholder '{tok}'")

if "<YOUR_GCS_SNAPSHOT_BUCKET>" not in rendered:
    raise SystemExit(f"ERROR: rendered {output_path} unexpectedly lost <YOUR_GCS_SNAPSHOT_BUCKET> placeholder")

if yaml is not None:
    docs = [d for d in yaml.safe_load_all(rendered) if d is not None]
    found_images = []
    found_init_envs = []
    for doc in docs:
        if not isinstance(doc, dict):
            raise SystemExit(f"ERROR: unexpected non-mapping YAML document in {output_path}")
        if not doc.get("apiVersion") or not doc.get("kind"):
            raise SystemExit(f"ERROR: YAML document missing apiVersion/kind in {output_path}")
        spec = doc.get("spec") if isinstance(doc.get("spec"), dict) else {}
        tmpl = spec.get("template") if isinstance(spec.get("template"), dict) else {}
        pspec = tmpl.get("spec") if isinstance(tmpl.get("spec"), dict) else {}
        for c in pspec.get("containers") or []:
            if isinstance(c, dict):
                img = c.get("image")
                if img:
                    found_images.append(img)
                for ev in c.get("env") or []:
                    if isinstance(ev, dict) and ev.get("name") == "HIBERNAUT_INIT_IMAGE":
                        found_init_envs.append(ev.get("value"))
    if found_images != [target_ref, target_ref, target_ref]:
        raise SystemExit(f"ERROR: unexpected container images in {output_path}: {found_images!r}")
    if found_init_envs != [target_ref]:
        raise SystemExit(f"ERROR: unexpected HIBERNAUT_INIT_IMAGE values in {output_path}: {found_init_envs!r}")
    print(f"OK: rendered {output_path} ({len(docs)} YAML docs, 4/4 image refs pinned to {target_ref})")
else:
    print(f"OK: rendered {output_path} (4/4 image refs pinned to {target_ref}; PyYAML unavailable, skipped AST check)")

output_path.write_text(rendered, encoding="utf-8")
PY
