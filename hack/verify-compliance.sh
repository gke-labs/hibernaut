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
# Verifies open-source, Customer PoC bundle, and repository hygiene for GKE Hibernaut:
#   1. Canonical SemVer synchronization across VERSION, Helm chart, Dockerfile, cloudbuild.yaml, Makefile, Go defaults, and Quickstart copy-paste commands
#   2. Apache-2.0 / SPDX license headers on source, build, chart, .toml, and example files (verified against hack/upstream-ai-dynamo-manifest.json)
#   3. Zero em dashes (U+2014) or en dashes (U+2013) across repository text files
#   4. Zero personal workstation paths, agent conversation URIs, draft-reasoning comments, or internal audit tracking IDs across shipped files
#   5. Optional internal pattern enforcement when docs/internal/internal-compliance-patterns.json is present
#   6. One-way third_party/ dependency boundary (no gke-hibernaut imports inside third_party/)
#   7. Structural multi-document YAML validation on deploy/manifests/*.yaml (non-empty apiVersion and kind)
#   8. Live gate artifact sanitization on test/live/results/**/*.json and test/live/**/*.py (when present)
#   9. Optional --customer-bundle mode verifying a .git-free Customer PoC archive has SOURCE_COMMIT,
#      CONTRIBUTING.md, CODE_OF_CONDUCT.md, digest-cleared values.yaml, excludes internal directories,
#      and contains zero internal tracking IDs across all shipped files.

set -euo pipefail

CUSTOMER_BUNDLE_MODE=0
for arg in "$@"; do
  case "${arg}" in
    --customer-bundle)
      CUSTOMER_BUNDLE_MODE=1
      ;;
    -h|--help)
      echo "Usage: $0 [--customer-bundle]"
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument '${arg}' (expected --customer-bundle)" >&2
      exit 1
      ;;
  esac
done

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${REPO_ROOT}"

CUSTOMER_BUNDLE_MODE="${CUSTOMER_BUNDLE_MODE}" python3 -B - <<'PY'
import hashlib, json, os, pathlib, re, subprocess, sys

try:
    import yaml
except ModuleNotFoundError:
    raise SystemExit(
        "ERROR: PyYAML ('yaml') is required for hack/verify-compliance.sh (install python3-yaml or pip install pyyaml)"
    )

root = pathlib.Path(".").resolve()
customer_bundle_mode = os.environ.get("CUSTOMER_BUNDLE_MODE") == "1"
errors = []

# 1. Verify canonical VERSION sync
ver = (root / "VERSION").read_text(encoding="utf-8").strip()
tag = f"v{ver}"
if not re.match(r"^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$", ver):
    errors.append(f"VERSION '{ver}' is not valid SemVer 2.0.0")

chart_yaml = (root / "deploy/charts/gke-hibernaut/Chart.yaml").read_text(encoding="utf-8")
if f"version: {ver}" not in chart_yaml or f'appVersion: "{tag}"' not in chart_yaml:
    errors.append(f"deploy/charts/gke-hibernaut/Chart.yaml out of sync with VERSION ({ver})")

values_yaml = (root / "deploy/charts/gke-hibernaut/values.yaml").read_text(encoding="utf-8")
if f"tag: {tag}" not in values_yaml:
    errors.append(f"deploy/charts/gke-hibernaut/values.yaml tag out of sync with VERSION ({tag})")

sec_ha = (root / "cmd/hibernaut-controller/security_ha.go").read_text(encoding="utf-8")
if not re.search(rf":{re.escape(tag)}(?:@sha256:[0-9a-f]{{64}})?\"", sec_ha):
    errors.append(f"security_ha.go defaultHibernautInitImage out of sync with VERSION ({tag})")

dockerfile = (root / "Dockerfile").read_text(encoding="utf-8")
if f"ARG VERSION={ver}" not in dockerfile:
    errors.append(f"Dockerfile ARG VERSION out of sync with VERSION ({ver})")

cloudbuild_path = root / "cloudbuild.yaml"
if cloudbuild_path.is_file():
    cb_text = cloudbuild_path.read_text(encoding="utf-8")
    if f'_VERSION: "{ver}"' not in cb_text:
        errors.append(f"cloudbuild.yaml _VERSION out of sync with VERSION ({ver})")

makefile_path = root / "Makefile"
if makefile_path.is_file():
    mk_text = makefile_path.read_text(encoding="utf-8")
    if f"echo {ver})" not in mk_text:
        errors.append(f"Makefile VERSION fallback out of sync with VERSION ({ver})")

tp_notices = (root / "THIRD_PARTY_NOTICES.md").read_text(encoding="utf-8")
if (
    f"# Third-Party Notices (`{tag}`)" not in tp_notices
    or not re.search(rf"^Hibernaut[^\n]*\(`{re.escape(tag)}`\)", tp_notices, flags=re.MULTILINE)
):
    errors.append(f"THIRD_PARTY_NOTICES.md out of sync with VERSION ({tag})")

for quickstart_doc in ("README.md", "docs/quickstart.md"):
    qd_path = root / quickstart_doc
    if qd_path.is_file():
        qd_text = qd_path.read_text(encoding="utf-8")
        if f'tag: "{tag}"' not in qd_text:
            errors.append(f"{quickstart_doc} my-values.yaml image.tag example out of sync with VERSION ({tag})")
        if f'"${{IMAGE_REPO}}:{tag}"' not in qd_text:
            errors.append(f"{quickstart_doc} IMAGE_REPO tag example out of sync with VERSION ({tag})")
        want_clone = f"git clone --branch {tag} https://github.com/gke-labs/hibernaut.git"
        min_clones = 2 if quickstart_doc == "docs/quickstart.md" else 1
        if qd_text.count(want_clone) < min_clones:
            errors.append(f"{quickstart_doc} pinned git clone --branch command out of sync with VERSION ({tag})")

preemption_path = root / "docs/preemption.md"
if preemption_path.is_file():
    if f"git clone --branch {tag} https://github.com/gke-labs/hibernaut.git" not in preemption_path.read_text(encoding="utf-8"):
        errors.append(f"docs/preemption.md pinned git clone --branch command out of sync with VERSION ({tag})")

cfg_doc_path = root / "docs/configuration.md"
if cfg_doc_path.is_file():
    cfg_doc_text = cfg_doc_path.read_text(encoding="utf-8")
    if (
        f"# Configuration & Helm Values Reference (`{tag}`)" not in cfg_doc_text
        or f"| `image.tag` | `{tag}` | `{tag}` | `--set image.tag={tag}` |" not in cfg_doc_text
        or f'tag: "{tag}"' not in cfg_doc_text
        or f'| `image.tag` | `string` | `"{tag}"` |' not in cfg_doc_text
    ):
        errors.append(f"docs/configuration.md heading or image.tag examples out of sync with VERSION ({tag})")

sec_doc_path = root / "docs/security-model.md"
if sec_doc_path.is_file():
    sec_doc_text = sec_doc_path.read_text(encoding="utf-8")
    if (
        f"# Security & Data-Handling Architecture Guide (`{tag}`)" not in sec_doc_text
        or f"Mode (`{tag}`)" not in sec_doc_text
        or f"## 3. `{tag}` Capture & Restore Confinement Architecture" not in sec_doc_text
    ):
        errors.append(f"docs/security-model.md versioned headings out of sync with VERSION ({tag})")

shared_doc_path = root / "docs/shared-cluster.md"
if shared_doc_path.is_file():
    if f'tag: "{tag}"' not in shared_doc_path.read_text(encoding="utf-8"):
        errors.append(f"docs/shared-cluster.md image.tag example out of sync with VERSION ({tag})")

troubleshoot_path = root / "docs/troubleshooting-and-uninstall.md"
if troubleshoot_path.is_file():
    ts_text = troubleshoot_path.read_text(encoding="utf-8")
    if (
        f"# Troubleshooting & Clean Uninstall Guide (`{tag}`)" not in ts_text
        or f"### 2.1 Safe Helm Upgrade Recipe (Upgrading to `{tag}`)" not in ts_text
    ):
        errors.append(f"docs/troubleshooting-and-uninstall.md versioned headings out of sync with VERSION ({tag})")

pinned_clone = f"git clone --branch {tag} https://github.com/gke-labs/hibernaut.git"
for pinned_rel in ("docs/configuration.md", "docs/multikueue.md", "docs/workloads.md", "docs/upgrading.md", "docs/storage.md"):
    pinned_path = root / pinned_rel
    if pinned_path.is_file() and pinned_clone not in pinned_path.read_text(encoding="utf-8"):
        errors.append(f"{pinned_rel} pinned git clone --branch command out of sync with VERSION ({tag})")

upgrading_path = root / "docs/upgrading.md"
if upgrading_path.is_file():
    up_text = upgrading_path.read_text(encoding="utf-8")
    if f'tag: "{tag}"' not in up_text or f"--set image.tag={tag}" not in up_text:
        errors.append(f"docs/upgrading.md image.tag examples out of sync with VERSION ({tag})")

storage_doc_path = root / "docs/storage.md"
if storage_doc_path.is_file() and f'"${{IMAGE_REPO}}:{tag}"' not in storage_doc_path.read_text(encoding="utf-8"):
    errors.append(f"docs/storage.md IMAGE_REPO tag example out of sync with VERSION ({tag})")

known_issues_path = root / "docs/known-issues.md"
if known_issues_path.is_file() and f"# Support Matrix, Sizing Guide, Known Issues & FAQ (`{tag}`)" not in known_issues_path.read_text(encoding="utf-8"):
    errors.append(f"docs/known-issues.md versioned heading out of sync with VERSION ({tag})")

for leftover_rel in ("README.md", "docs/quickstart.md"):
    leftover_path = root / leftover_rel
    if leftover_path.is_file() and "-poc.tar.gz" in leftover_path.read_text(encoding="utf-8"):
        errors.append(f"{leftover_rel} must not reference -poc.tar.gz source archives")

examples_readme_path = root / "examples/README.md"
if examples_readme_path.is_file():
    if f"- Hibernaut {tag} installed in the `hibernaut-system`" not in examples_readme_path.read_text(encoding="utf-8"):
        errors.append(f"examples/README.md prerequisite version out of sync with VERSION ({tag})")

if customer_bundle_mode:
    for forbidden_dir in (".git", "docs/internal", "test/live/results"):
        if (root / forbidden_dir).exists():
            errors.append(f"Customer bundle must not contain '{forbidden_dir}'")
    for req_top in (
        "CONTRIBUTING.md",
        "CODE_OF_CONDUCT.md",
        "MAINTAINERS.md",
        ".github/CODEOWNERS",
        ".github/workflows/ci.yml",
        ".github/workflows/build-staging.yaml",
        ".github/workflows/release.yaml",
        ".github/workflows/promote.yaml",
        ".github/ISSUE_TEMPLATE/config.yml",
        ".github/PULL_REQUEST_TEMPLATE.md",
        "hack/check-go-test-skips.py",
    ):
        if not (root / req_top).is_file():
            errors.append(f"Customer bundle missing required file '{req_top}' at archive root")
    if not re.search(r'^\s*digest:\s*""\s*$', values_yaml, flags=re.MULTILINE):
        errors.append("Customer bundle deploy/charts/gke-hibernaut/values.yaml must clear image.digest to \"\"")
    install_yaml_path = root / "deploy/manifests/install.yaml"
    if install_yaml_path.is_file() and "<YOUR_IMAGE_SHA256_DIGEST>" not in install_yaml_path.read_text(encoding="utf-8"):
        errors.append("Customer bundle deploy/manifests/install.yaml must use <YOUR_IMAGE_SHA256_DIGEST> placeholder")
    src_commit_path = root / "SOURCE_COMMIT"
    if not src_commit_path.is_file():
        errors.append("Customer bundle missing required SOURCE_COMMIT file at archive root")
    else:
        sc = src_commit_path.read_text(encoding="utf-8").strip()
        if not re.match(r"^([0-9a-f]{12}|unknown)$", sc):
            errors.append(f"SOURCE_COMMIT '{sc}' must be a 12-character lowercase hex commit SHA or 'unknown'")

skip_walk_dirs = {".git", "bin", "dist", ".agent-bundle", "__pycache__", ".pytest_cache", "target"}
if (root / ".git").exists():
    out = subprocess.check_output(["git", "ls-files", "--cached", "--others", "--exclude-standard"], text=True)
    files = [pathlib.Path(p) for p in out.splitlines() if p and pathlib.Path(p).is_file()]
else:
    walked = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if d not in skip_walk_dirs)
        rel_dir = pathlib.Path(dirpath).relative_to(root)
        for fn in sorted(filenames):
            rel_p = fn if str(rel_dir) == "." else str(rel_dir / fn)
            p_obj = pathlib.Path(rel_p)
            if p_obj.is_file():
                walked.append(p_obj)
    files = walked

spdx_exts = {".go", ".c", ".h", ".rs", ".sh", ".py", ".yaml", ".yml", ".proto", ".tpl", ".ldscript", ".toml"}
spdx_names = {"Makefile", "Dockerfile"}
spdx_skip_prefixes = (
    "third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/rust/Cargo.lock",
    # Verbatim rendered v0.2.0 Helm golden snapshots (controller.yaml and rbac.yaml carry the
    # Apache 2.0 header starting on line 25, immediately after their leading Service/ResourceQuota doc).
    "hack/testdata/basic-install-v0.2.0/",
)

manifest_path = root / "hack/upstream-ai-dynamo-manifest.json"
if not manifest_path.is_file():
    errors.append("hack/upstream-ai-dynamo-manifest.json is missing (required for git-independent third_party attribution verification)")
    upstream_manifest_files = {}
else:
    manifest_doc = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest_doc.get("upstream_commit") != "e611b6a33542c6f1eac8ccc1e448756d1d9d4873":
        errors.append(
            f"hack/upstream-ai-dynamo-manifest.json upstream_commit mismatch: {manifest_doc.get('upstream_commit')!r}"
        )
    upstream_manifest_files = manifest_doc.get("files") if isinstance(manifest_doc.get("files"), dict) else {}
    if not upstream_manifest_files:
        errors.append("hack/upstream-ai-dynamo-manifest.json contains empty 'files' mapping")

em_dash = "\u2014"
en_dash = "\u2013"
draft_comment_re = re.compile(
    r"(?://|#)\s*(?:Wait:|Let's\s+check\b|Let's\s+verify\b|TODO\(agent\))",
    flags=re.IGNORECASE,
)
audit_id_re = re.compile(
    r"(?<![A-Za-z0-9])(?:"
    r"RC[0-9]{1,2}[-_][A-Za-z0-9_-]+"
    r"|RC(?:2|3|9|1[0-7])(?![A-Za-z0-9.])"
    r"|R1[0-9]-[0-9]{1,2}[a-z]?"
    r"|R-(?:0[1-9]|[1-9][0-9]?)[a-z]?(?![A-Za-z0-9.])"
    r"|IND-(?:RC[0-9]+|SEC|CTL|RT)-[0-9A-Za-z_-]+"
    r"|BUG-RC[0-9A-Za-z_-]+"
    r"|NEW-BUG-[0-9A-Za-z._-]+"
    r"|NEW-[0-9]+(?:[a-z])?(?![A-Za-z0-9])"
    r"|REL[-_]?[0-9]+[a-zA-Z]?"
    r"|rel0[0-9][a-zA-Z]?"
    r"|rel1[0-9][a-zA-Z]?"
    r"|rel[6-9][a-zA-Z]?"
    r"|S-(?:0[1-9]|[1-9][0-9]?)(?![A-Za-z0-9])"
    r"|CKPT-[0-9]+"
    r"|UX-[0-9]+"
    r"|CTL-[0-9]+"
    r"|DP-[0-9]+"
    r"|POC-[0-9]+"
    r"|EXT-P[0-9]-[0-9A-Za-z_-]+"
    r"|SEC-[0-9]{1,2}[ab]?"
    r"|X8-[A-Z0-9_-]+"
    r"|X-(?:AGENT|CTRL|GCS|CPU-AMX|ctrl|agent)-[0-9A-Za-z_-]+"
    r"|M-(?:0[1-9]|1[0-9])(?![A-Za-z0-9])"
    r"|BENCH-A9-[0-9A-Za-z_-]+"
    r"|A(?:7|9|10)-[A-Z0-9_-]+"
    r"|D-(?:0[1-9]|[1-9][0-9]?)(?![A-Za-z0-9.])"
    r"|D[12][0-9](?![A-Za-z0-9.])"
    r"|N8-[0-9A-Za-z_-]+"
    r"|R2-NEW-[0-9A-Za-z_-]+"
    r"|PERF-[0-9A-Za-z_-]+"
    r"|CODE-[0-9]+[a-z]?"
    r"|JB-P0[A-Za-z0-9_-]*"
    r"|SELF-P1-[A-Z0-9_-]+"
    r"|P[0-3]-[0-9]+(?![A-Za-z0-9.])"
    r"|B-0[1-9](?![A-Za-z0-9])"
    r"|B3-[1-3](?![A-Za-z0-9])"
    r"|RA[1-3](?![A-Za-z0-9])"
    r"|H-[1-3](?![A-Za-z0-9.])"
    r"|C-7(?![A-Za-z0-9])"
    r"|ISS-[0-9]+"
    r"|I14"
    r"|O-L9"
    r"|U-[0-9]{2}"
    r"|F-T3E(?:-[A-Z0-9_-]+)?"
    r"|F-W3(?:-[A-Z0-9_-]+)?"
    r"|A5-L7"
    r"|A5-L4"
    r"|B3-U4"
    r"|E6-g"
    r"|G-a2u"
    r"|Q_F[1-4]"
    r"|OPUS-[A-Za-z0-9_-]+"
    r"|NEON-[A-Za-z0-9_-]+"
    r"|soak-v[0-9]+"
    r")(?![A-Za-z0-9])"
    r"|(?i:rel05b|rel13c|rc14_10|rc11_rt|rc7-rt)"
)

universal_forbidden = [
    (re.compile(r"conversation://"), "agent conversation URI (conversation://)"),
    (re.compile(r"docs\.google\.com/document/"), "internal Google Docs URL"),
    (re.compile(re.escape("/".join(["", "usr", "local", "google", "home", ""]))), "personal workstation home path"),
    (re.compile(re.escape("/".join(["", "google", "src", ""]))), "internal source workspace path"),
    (re.compile(r"\b[a-z0-9.-]+\.(?:corp\.google\.com|googlers\.com)\b", flags=re.IGNORECASE), "internal corporate hostname"),
]

# Load optional internal repository patterns when present (excluded from customer bundle).
internal_cfg_env = os.environ.get("INTERNAL_COMPLIANCE_PATTERNS", "").strip()
internal_cfg_path = pathlib.Path(internal_cfg_env) if internal_cfg_env else (root / "docs/internal/internal-compliance-patterns.json")
internal_global_patterns = []
internal_customer_patterns = []
internal_shipped_only_patterns = []
internal_project_numbers = set()
allowed_prototype_contact = ""
allowed_prototype_contact_files = {"SECURITY.md", "README.md", "CONTRIBUTING.md"}
allowed_maintainer_handles = []
allowed_maintainer_files = {"MAINTAINERS.md", ".github/CODEOWNERS"}

def sep_variant_pat(value: str) -> str:
    return r"[-_]".join(re.escape(part) for part in re.split(r"[-_]", str(value)))


def build_truncated_prefix_re(values, min_len: int = 8):
    prefixes = set()
    for raw in values:
        val = str(raw or "").strip()
        for n in range(min_len, len(val)):
            prefixes.add(val[:n])
    if not prefixes:
        return None
    alts = "|".join(sep_variant_pat(p) for p in sorted(prefixes, key=len, reverse=True))
    return re.compile(rf"(?<![A-Za-z0-9_-])(?:{alts})(?=$|[\"'\\]|\\[nr])", flags=re.IGNORECASE)


internal_truncated_prefix_re = None


if internal_cfg_path.is_file():
    icfg = json.loads(internal_cfg_path.read_text(encoding="utf-8"))
    if icfg.get("internal_home_prefix"):
        hp = "/" + icfg["internal_home_prefix"].strip("/") + "/"
        internal_global_patterns.append((re.compile(re.escape(hp)), f"personal workstation path ({hp})"))
    if icfg.get("internal_src_prefix"):
        sp = icfg["internal_src_prefix"]
        internal_global_patterns.append((re.compile(re.escape(sp)), f"internal source workspace path ({sp})"))
    if icfg.get("internal_monorepo_token"):
        mt = icfg["internal_monorepo_token"]
        internal_global_patterns.append((re.compile(rf"\b{re.escape(mt)}\b"), "internal monorepo reference"))
    if icfg.get("corp_host_regex"):
        internal_global_patterns.append((re.compile(icfg["corp_host_regex"]), "internal corporate hostname"))
    if icfg.get("internal_team_bucket"):
        internal_global_patterns.append((re.compile(sep_variant_pat(icfg["internal_team_bucket"])), "hardcoded team snapshot bucket name"))
    if icfg.get("legacy_codename_word"):
        lw = re.escape(icfg["legacy_codename_word"])
        internal_global_patterns.append((re.compile(rf"(?i)\b(?:pod[-_ ]?)?{lw}\b"), "legacy internal codename"))
    if icfg.get("internal_shortlink_regex"):
        internal_global_patterns.append((re.compile(icfg["internal_shortlink_regex"]), "internal shortlink"))

    if icfg.get("internal_sso_scheme"):
        internal_customer_patterns.append((re.compile(re.escape(icfg["internal_sso_scheme"])), "internal SSO repository URL"))
    if icfg.get("internal_gob_remote_regex"):
        internal_customer_patterns.append((re.compile(icfg["internal_gob_remote_regex"]), "internal remote branch reference"))
    if icfg.get("internal_gke_repo"):
        gr = sep_variant_pat(icfg["internal_gke_repo"])
        internal_customer_patterns.append((re.compile(rf"(?<![A-Za-z0-9-]){gr}(?![A-Za-z0-9-])"), "internal repository host/org reference"))
    if icfg.get("internal_project_id"):
        pid = sep_variant_pat(icfg["internal_project_id"])
        internal_customer_patterns.append((re.compile(rf"(?<![A-Za-z0-9-]){pid}(?![A-Za-z0-9-])"), "internal GCP project ID"))
    if icfg.get("internal_ar_repo"):
        arr = sep_variant_pat(icfg["internal_ar_repo"])
        internal_customer_patterns.append((re.compile(rf"(?<![A-Za-z0-9_-]){arr}(?![A-Za-z0-9_-])"), "internal Artifact Registry repository name"))
    if icfg.get("internal_cluster_base"):
        cb = sep_variant_pat(icfg["internal_cluster_base"])
        internal_customer_patterns.append((re.compile(rf"(?<![A-Za-z0-9-]){cb}[a-z0-9_-]*"), "internal test cluster or bucket name"))
    if icfg.get("internal_spot_training_base"):
        stb = sep_variant_pat(icfg["internal_spot_training_base"])
        internal_customer_patterns.append((re.compile(rf"(?<![A-Za-z0-9-]){stb}[a-z0-9_-]*"), "internal snapshot bucket name"))
    if icfg.get("internal_owner_ldap"):
        own = re.escape(icfg["internal_owner_ldap"])
        internal_customer_patterns.append((re.compile(rf"(?i){own}"), "personal developer username"))
    if icfg.get("corp_email_domain"):
        ced = re.escape(icfg["corp_email_domain"])
        internal_customer_patterns.append((re.compile(rf"[A-Za-z0-9._%+-]+@{ced}\b", flags=re.IGNORECASE), "internal corporate email address"))

    for ext_name in icfg.get("forbidden_external_names", []):
        if ext_name:
            en = re.escape(str(ext_name))
            internal_shipped_only_patterns.append(
                (re.compile(rf"(?i)(?<![A-Za-z0-9]){en}(?![A-Za-z0-9])"), "external customer/partner name")
            )
    for team_ldap in icfg.get("internal_team_ldaps", []):
        if team_ldap:
            tl = re.escape(str(team_ldap))
            internal_shipped_only_patterns.append(
                (re.compile(rf"(?i)(?<![A-Za-z0-9]){tl}(?![A-Za-z0-9])"), "internal team username")
            )

    internal_project_numbers = {str(x) for x in icfg.get("internal_project_numbers", []) if x}
    internal_truncated_prefix_re = build_truncated_prefix_re(
        (
            icfg.get("internal_cluster_base", ""),
            icfg.get("internal_spot_training_base", ""),
            icfg.get("internal_project_id", ""),
            icfg.get("internal_team_bucket", ""),
            icfg.get("internal_gke_repo", ""),
        )
    )
    allowed_prototype_contact = str(icfg.get("allowed_prototype_contact", ""))
    if isinstance(icfg.get("allowed_prototype_contact_files"), list):
        allowed_prototype_contact_files = set(icfg["allowed_prototype_contact_files"])
    if isinstance(icfg.get("allowed_maintainer_handles"), list):
        allowed_maintainer_handles = [str(h).strip() for h in icfg["allowed_maintainer_handles"] if str(h).strip()]
    if isinstance(icfg.get("allowed_maintainer_files"), list):
        allowed_maintainer_files = set(icfg["allowed_maintainer_files"])

def has_forbidden_project_number(s: str) -> bool:
    for pnum in internal_project_numbers:
        if re.search(rf"(?<![0-9]){re.escape(pnum)}(?![0-9])", s):
            return True
    return False

def is_shipped_bundle_file(rel_str: str) -> bool:
    if rel_str.startswith(("docs/internal/", "test/live/results/")):
        return False
    return True

source_comment_exts = {".go", ".c", ".h", ".rs", ".py", ".sh"}

for rel in files:
    rel_str = rel.as_posix()
    if rel.suffix in {".png", ".ico", ".gz", ".so"}:
        continue
    try:
        text = rel.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        continue

    if (rel.suffix in spdx_exts or rel.name in spdx_names) and not rel_str.startswith(spdx_skip_prefixes):
        head = "\n".join(text.splitlines()[:20])
        if rel_str.startswith("third_party/"):
            if "SPDX-License-Identifier:" not in head and "Licensed under the Apache License, Version 2.0" not in head:
                errors.append(f"{rel_str}: third_party file missing SPDX or Apache-2.0 header in top 20 lines")
            if upstream_manifest_files and rel_str.startswith("third_party/ai-dynamo-snapshot/"):
                tp_rel = rel_str[len("third_party/ai-dynamo-snapshot/"):]
                cand_rels = [tp_rel]
                if tp_rel.startswith("agent/pkg/"):
                    cand_rels.append("agent/internal/" + tp_rel[len("agent/pkg/"):])
                matched_up = next((c for c in cand_rels if c in upstream_manifest_files), None)
                if matched_up is None:
                    if "Copyright 2026 Google LLC" not in head or "NVIDIA" in head:
                        errors.append(f"{rel_str}: Google-added file in third_party must carry Google LLC copyright (not NVIDIA)")
                else:
                    up_entry = upstream_manifest_files[matched_up]
                    cur_sha = hashlib.sha256(rel.read_bytes()).hexdigest()
                    if not up_entry.get("has_nvidia_copyright", False):
                        if "Copyright 2026 Google LLC" not in head or "NVIDIA" in head:
                            errors.append(f"{rel_str}: Google-authored file in third_party must carry Google LLC copyright (not NVIDIA)")
                    elif cur_sha != up_entry.get("sha256"):
                        if "NVIDIA" not in head or (
                            "Modifications Copyright 2026 Google LLC" not in head
                            and "SPDX-FileCopyrightText: Copyright 2026 Google LLC" not in head
                        ):
                            errors.append(f"{rel_str}: modified upstream file missing Google LLC attribution alongside NVIDIA header")
        else:
            if "Licensed under the Apache License, Version 2.0" not in head:
                errors.append(f"{rel_str}: first-party file missing full Apache 2.0 license header")

    is_self_script = rel_str == "hack/verify-compliance.sh"
    is_internal_cfg = rel_str == "docs/internal/internal-compliance-patterns.json"

    if not is_self_script:
        if em_dash in text:
            for lineno, line in enumerate(text.splitlines(), 1):
                if em_dash in line:
                    errors.append(f"{rel_str}:{lineno}: contains forbidden em dash (U+2014)")
                    break
        if en_dash in text:
            for lineno, line in enumerate(text.splitlines(), 1):
                if en_dash in line:
                    errors.append(f"{rel_str}:{lineno}: contains forbidden en dash (U+2013)")
                    break

        if rel.suffix in source_comment_exts:
            dm = draft_comment_re.search(text)
            if dm:
                errors.append(f"{rel_str}: contains draft-reasoning comment marker: '{dm.group(0)}'")

        if not is_internal_cfg:
            for pat, desc in universal_forbidden:
                m = pat.search(text)
                if m:
                    errors.append(f"{rel_str}: contains {desc}: '{m.group(0)}'")

        if is_shipped_bundle_file(rel_str) or customer_bundle_mode:
            am = audit_id_re.search(text)
            if am:
                errors.append(f"{rel_str}: shipped file contains internal review/audit tracking ID: '{am.group(0)}'")

    if not is_internal_cfg:
        for pat, desc in internal_global_patterns:
            m = pat.search(text)
            if m:
                errors.append(f"{rel_str}: contains {desc}: '{m.group(0)}'")

        if has_forbidden_project_number(text) and not rel_str.startswith("docs/internal/"):
            errors.append(f"{rel_str}: contains unredacted internal GCP project number")

        check_text = text
        if allowed_prototype_contact and rel_str in allowed_prototype_contact_files:
            check_text = re.sub(re.escape(allowed_prototype_contact), "<PROTOTYPE_CONTACT>", check_text, flags=re.IGNORECASE)
        if allowed_maintainer_handles and rel_str in allowed_maintainer_files:
            for handle in allowed_maintainer_handles:
                check_text = re.sub(
                    rf"(?<![A-Za-z0-9_./:+%-])(?:@|https://github\.com/){re.escape(handle)}(?![A-Za-z0-9_./@-])",
                    "<MAINTAINER_HANDLE>",
                    check_text,
                    flags=re.IGNORECASE,
                )

        if is_shipped_bundle_file(rel_str) or customer_bundle_mode:
            for pat, desc in internal_customer_patterns:
                m = pat.search(check_text)
                if m:
                    errors.append(f"{rel_str}: shipped file contains {desc}: '{m.group(0)}'")
            for pat, desc in internal_shipped_only_patterns:
                m = pat.search(check_text)
                if m:
                    errors.append(f"{rel_str}: shipped file contains {desc}: '{m.group(0)}'")

    if rel_str.startswith("third_party/") and (
        "github.com/gke-labs/hibernaut" in text
        or "github.com/GoogleCloudPlatform/gke-hibernaut" in text
    ):
        errors.append(
            f"{rel_str}: violates one-way third_party/ boundary (references first-party Hibernaut module path)"
        )

    if (
        not is_self_script
        and rel_str not in {"go.sum", "go.work.sum"}
        and "github.com/GoogleCloudPlatform/gke-hibernaut" in text
    ):
        errors.append(
            f"{rel_str}: contains deprecated Go module path github.com/GoogleCloudPlatform/gke-hibernaut (use github.com/gke-labs/hibernaut)"
        )

# 6b. Verify every -X <module>/pkg/buildinfo.* ldflags target in Dockerfile and Makefile matches go.mod
go_mod_path = root / "go.mod"
if go_mod_path.is_file():
    mod_m = re.search(r"^module\s+(\S+)\s*$", go_mod_path.read_text(encoding="utf-8"), flags=re.MULTILINE)
    if not mod_m:
        errors.append("go.mod: missing module directive")
    else:
        expected_mod = mod_m.group(1)
        for ld_rel in ("Dockerfile", "Makefile"):
            ld_path = root / ld_rel
            if not ld_path.is_file():
                continue
            ld_text = ld_path.read_text(encoding="utf-8")
            ld_matches = re.findall(r"-X\s+([^\s\"']+)/pkg/buildinfo\.[A-Za-z0-9_]+", ld_text)
            if not ld_matches:
                errors.append(f"{ld_rel}: missing -X <module>/pkg/buildinfo.* ldflags")
            for mod_prefix in ld_matches:
                if mod_prefix != expected_mod:
                    errors.append(
                        f"{ld_rel}: -X {mod_prefix}/pkg/buildinfo.* does not match go.mod module {expected_mod}"
                    )

# 6c. GitHub Actions workflow security checks (.github/workflows/*.yml / *.yaml)
wf_dir = root / ".github/workflows"
if wf_dir.is_dir():
    wf_files = sorted(list(wf_dir.glob("*.yml")) + list(wf_dir.glob("*.yaml")))
    sha_pin_re = re.compile(r"^[A-Za-z0-9._-]+/[A-Za-z0-9._/-]+@[0-9a-f]{40}$")
    allowed_write_jobs = {
        (".github/workflows/build-staging.yaml", "build-staging"): {
            "environment": "staging",
            "allowed_triggers": {"push", "workflow_dispatch"},
            "allowed_push_branches": ["release-ci-staging"],
            "permissions": {
                "contents": "read",
                "packages": "write",
                "id-token": "write",
                "attestations": "write",
            },
        },
        (".github/workflows/release.yaml", "release"): {
            "environment": "release",
            "allowed_triggers": {"push"},
            "allowed_push_tags": ["v[0-9]+.[0-9]+.[0-9]+"],
            "permissions": {
                "contents": "write",
            },
        },
        (".github/workflows/promote.yaml", "promote"): {
            "environment": "promote",
            "allowed_triggers": {"workflow_dispatch"},
            "permissions": {
                "contents": "write",
                "packages": "write",
                "id-token": "write",
                "actions": "read",
            },
        },
    }

    def is_read_only_permissions(perms_obj) -> bool:
        if isinstance(perms_obj, str):
            return perms_obj == "read-all"
        if isinstance(perms_obj, dict):
            return all(isinstance(v, str) and v in {"none", "read"} for v in perms_obj.values())
        return False

    for wfp in wf_files:
        rel_wf = wfp.relative_to(root).as_posix()
        wf_text = wfp.read_text(encoding="utf-8")
        if "pull_request_target" in wf_text:
            errors.append(f"{rel_wf}: forbidden trigger pull_request_target")
        try:
            wf_doc = yaml.safe_load(wf_text)
        except Exception as exc:
            errors.append(f"{rel_wf}: YAML parse failed: {exc}")
            continue
        if not isinstance(wf_doc, dict):
            errors.append(f"{rel_wf}: expected top-level YAML mapping")
            continue
        top_perms = wf_doc.get("permissions")
        if "permissions" not in wf_doc:
            errors.append(f"{rel_wf}: missing top-level 'permissions' block")
        elif not is_read_only_permissions(top_perms):
            errors.append(f"{rel_wf}: top-level permissions must be read-only (values in none/read, or read-all) or empty")
        triggers = wf_doc.get("on") if "on" in wf_doc else wf_doc.get(True)
        trigger_names: set[str] = set()
        if isinstance(triggers, dict):
            trigger_names = {str(k) for k in triggers.keys()}
            if "pull_request_target" in triggers:
                errors.append(f"{rel_wf}: forbidden pull_request_target trigger")
        elif isinstance(triggers, list):
            trigger_names = {str(k) for k in triggers}
            if "pull_request_target" in triggers:
                errors.append(f"{rel_wf}: forbidden pull_request_target trigger")
        elif isinstance(triggers, str):
            trigger_names = {triggers}
            if triggers == "pull_request_target":
                errors.append(f"{rel_wf}: forbidden pull_request_target trigger")
        jobs = wf_doc.get("jobs")
        if isinstance(jobs, dict):
            for job_name, job_cfg in jobs.items():
                if not isinstance(job_cfg, dict):
                    continue
                jperms = job_cfg.get("permissions")
                write_spec = allowed_write_jobs.get((rel_wf, job_name))
                is_ro = (jperms is None) or is_read_only_permissions(jperms)
                if not is_ro:
                    if write_spec is None:
                        errors.append(f"{rel_wf}: job '{job_name}' permissions must be read-only (values in none/read, or read-all)")
                    else:
                        if not isinstance(top_perms, dict) or top_perms != {}:
                            errors.append(f"{rel_wf}: job '{job_name}' requires empty top-level 'permissions: {{}}'")
                        job_env = job_cfg.get("environment")
                        env_name = job_env.get("name") if isinstance(job_env, dict) else job_env
                        if env_name != write_spec["environment"]:
                            errors.append(
                                f"{rel_wf}: job '{job_name}' must target environment '{write_spec['environment']}'"
                            )
                        if not isinstance(triggers, dict) or not trigger_names or not trigger_names.issubset(write_spec["allowed_triggers"]):
                            errors.append(
                                f"{rel_wf}: job '{job_name}' allows only workflow triggers {sorted(write_spec['allowed_triggers'])}, got {sorted(trigger_names)}"
                            )
                        elif "push" in triggers:
                            push_cfg = triggers.get("push")
                            want_branches = write_spec.get("allowed_push_branches")
                            want_tags = write_spec.get("allowed_push_tags")
                            if want_branches is not None:
                                if (
                                    not isinstance(push_cfg, dict)
                                    or "tags" in push_cfg
                                    or "tags-ignore" in push_cfg
                                    or "branches-ignore" in push_cfg
                                    or push_cfg.get("branches") != want_branches
                                ):
                                    errors.append(
                                        f"{rel_wf}: job '{job_name}' push trigger must restrict branches strictly to {want_branches} without tags or branches-ignore"
                                    )
                            elif want_tags is not None:
                                if (
                                    not isinstance(push_cfg, dict)
                                    or "branches" in push_cfg
                                    or "branches-ignore" in push_cfg
                                    or "tags-ignore" in push_cfg
                                    or push_cfg.get("tags") != want_tags
                                ):
                                    errors.append(
                                        f"{rel_wf}: job '{job_name}' push trigger must restrict tags strictly to {want_tags} without branches or tags-ignore"
                                    )
                            else:
                                errors.append(f"{rel_wf}: job '{job_name}' does not allow a push trigger")
                        if not isinstance(jperms, dict):
                            errors.append(f"{rel_wf}: job '{job_name}' permissions must be an explicit mapping")
                        else:
                            allowed_map = write_spec["permissions"]
                            for pk, pv in jperms.items():
                                max_level = allowed_map.get(pk)
                                ok_levels = {"none", "read", "write"} if max_level == "write" else ({"none", "read"} if max_level == "read" else set())
                                if not isinstance(pv, str) or pv not in ok_levels:
                                    errors.append(
                                        f"{rel_wf}: job '{job_name}' permission '{pk}: {pv}' exceeds allowlist"
                                    )
                if isinstance(job_cfg.get("uses"), str):
                    if not sha_pin_re.match(job_cfg["uses"]):
                        errors.append(f"{rel_wf}: job '{job_name}' uses '{job_cfg['uses']}' is not pinned to a 40-hex commit SHA")
                    if write_spec is not None and not job_cfg["uses"].startswith("actions/"):
                        errors.append(f"{rel_wf}: job '{job_name}' may only use first-party actions/* ('{job_cfg['uses']}')")
                for step in job_cfg.get("steps") or []:
                    if not isinstance(step, dict):
                        continue
                    uses_val = step.get("uses")
                    if isinstance(uses_val, str):
                        if not sha_pin_re.match(uses_val):
                            errors.append(f"{rel_wf}: job '{job_name}' uses '{uses_val}' is not pinned to a 40-hex commit SHA")
                        if write_spec is not None and not uses_val.startswith("actions/"):
                            errors.append(f"{rel_wf}: job '{job_name}' may only use first-party actions/* ('{uses_val}')")
                        if write_spec is not None and uses_val.startswith("actions/checkout@"):
                            step_with = step.get("with")
                            if not isinstance(step_with, dict) or step_with.get("persist-credentials") is not False:
                                errors.append(
                                    f"{rel_wf}: job '{job_name}' checkout step must set 'with.persist-credentials: false'"
                                )
                    run_val = step.get("run")
                    if isinstance(run_val, str) and re.search(r"\$\{\{(?:(?!\}\}).)*\b(?:github\.(?:event|head_ref)|inputs)\b", run_val, flags=re.DOTALL):
                        errors.append(
                            f"{rel_wf}: job '{job_name}' run block references untrusted github.event/head_ref/inputs expression"
                        )

# 6d. Self-re-exec -test.run= integrity check across all *_test.go files
test_files_by_dir: dict[pathlib.Path, list[pathlib.Path]] = {}
for rel in files:
    if rel.name.endswith("_test.go"):
        test_files_by_dir.setdefault(rel.parent, []).append(rel)

func_test_re = re.compile(r"^func\s+(Test[A-Za-z0-9_]+)\s*\(", flags=re.MULTILINE)
test_run_re = re.compile(r"-test\.run=\^([A-Za-z0-9_]+)(?:\$|/)")
for pkg_dir, pkg_test_files in sorted(test_files_by_dir.items()):
    defined_tests: set[str] = set()
    file_texts: dict[pathlib.Path, str] = {}
    for tf in pkg_test_files:
        t_txt = tf.read_text(encoding="utf-8")
        file_texts[tf] = t_txt
        for m in func_test_re.finditer(t_txt):
            defined_tests.add(m.group(1))
    for tf, t_txt in sorted(file_texts.items()):
        for lineno, line in enumerate(t_txt.splitlines(), 1):
            for m in test_run_re.finditer(line):
                target_test = m.group(1)
                if target_test not in defined_tests:
                    errors.append(
                        f"{tf.as_posix()}:{lineno}: -test.run=^{target_test} does not match any func {target_test}( in {pkg_dir.as_posix()}"
                    )

# 6e. Naming hygiene rules: ban round-coded filenames, Go Test* names (CRC32C-safe), Python test_ names,
# and public references to excluded test/live/results/ in shipped live drivers.
round_coded_filename_re = re.compile(r"(?:^|/)(?:alpha|rc|v0?1|wave|m)\d+_|_rc\d+_", flags=re.IGNORECASE)
round_coded_go_test_re = re.compile(
    r"(?:(?<![A-Z])(?:Alpha|RC|Wave|Round|Milestone|Batch|Gate)\d+"
    r"|(?<![A-Z])V0?0?1\d+"
    r"|(?<![A-Z])(?:SEC|REL|PERF|IND|CTL|RT|CKPT|JBP|Workgroup)\d+"
    r"|(?<![A-Z])Track[ABC0-9](?=[A-Z]|$)"
    r"|(?<![A-Z])(?:X8|N8|M\d{2}|P[0-2][0-9])(?=[A-Z]|$)"
    r"|(?<![A-Z])R1[0-9](?=[A-Z]|$)"
    r"|(?<![A-Z])NewBug\d+|(?<![A-Z])Bug\d+)"
)
round_coded_py_test_re = re.compile(
    r"^\s*def\s+(test_(?:round|v012|rc\d|alpha|wave)[A-Za-z0-9_]*)\s*\(",
    flags=re.MULTILINE | re.IGNORECASE,
)
for rel in files:
    rel_str = rel.as_posix()
    if not is_shipped_bundle_file(rel_str):
        continue
    if round_coded_filename_re.search(rel_str):
        errors.append(f"{rel_str}: shipped filename contains round-coded prefix/token")
    if rel.name.endswith("_test.go"):
        t_txt = rel.read_text(encoding="utf-8")
        for m in func_test_re.finditer(t_txt):
            tname = m.group(1)
            tok_m = round_coded_go_test_re.search(tname)
            if tok_m:
                errors.append(f"{rel_str}: Go test '{tname}' contains round-coded token '{tok_m.group(0)}'")
    if rel.suffix == ".py":
        p_txt = rel.read_text(encoding="utf-8")
        for m in round_coded_py_test_re.finditer(p_txt):
            errors.append(f"{rel_str}: Python test '{m.group(1)}' contains round-coded prefix")
        if (
            rel_str == "test/live/single_digest_gates.py"
            or rel_str.startswith("test/live/drivers/")
        ) and "test/live/results/" in p_txt:
            errors.append(f"{rel_str}: shipped live driver references excluded test/live/results/ directory")

# 7. Structural multi-document YAML check on deploy/manifests/*.yaml
manifest_paths = sorted((root / "deploy/manifests").glob("*.yaml"))
if not manifest_paths:
    errors.append("deploy/manifests/*.yaml matched zero manifest files")
for mp in manifest_paths:
    rel_mp = mp.relative_to(root)
    try:
        raw_docs = list(yaml.safe_load_all(mp.read_text(encoding="utf-8")))
    except Exception as exc:
        errors.append(f"{rel_mp}: YAML parse failed: {exc}")
        continue
    non_empty_docs = [d for d in raw_docs if d is not None]
    if not non_empty_docs:
        errors.append(f"{rel_mp}: contains zero non-empty YAML documents")
        continue
    found_agent_ds = False
    found_cpu_agent_ds = False
    for idx, doc in enumerate(non_empty_docs):
        if not isinstance(doc, dict):
            errors.append(f"{rel_mp} (doc #{idx + 1}): expected YAML mapping, got {type(doc).__name__}")
            continue
        api_ver = doc.get("apiVersion")
        kind = doc.get("kind")
        meta = doc.get("metadata") if isinstance(doc.get("metadata"), dict) else {}
        name = meta.get("name", "<unnamed>")
        if not isinstance(api_ver, str) or not api_ver.strip():
            errors.append(
                f"{rel_mp} (doc #{idx + 1}, kind={kind!r}, name={name!r}): missing or empty top-level apiVersion"
            )
        if not isinstance(kind, str) or not kind.strip():
            errors.append(
                f"{rel_mp} (doc #{idx + 1}, apiVersion={api_ver!r}, name={name!r}): missing or empty top-level kind"
            )
        if api_ver == "apps/v1" and kind == "DaemonSet" and name == "hibernaut-agent":
            found_agent_ds = True
        if api_ver == "apps/v1" and kind == "DaemonSet" and name == "hibernaut-agent-cpu":
            found_cpu_agent_ds = True
    if mp.name == "install.yaml":
        if len(non_empty_docs) != 25:
            errors.append(f"{rel_mp}: expected 25 non-empty Kubernetes YAML documents, got {len(non_empty_docs)}")
        if not found_agent_ds:
            errors.append(f"{rel_mp}: missing apps/v1 DaemonSet hibernaut-agent")
        if not found_cpu_agent_ds:
            errors.append(f"{rel_mp}: missing apps/v1 DaemonSet hibernaut-agent-cpu")

# 8. Sanitization checks on test/live/results/**/*.json and test/live/**/*.py
live_artifact_patterns = [
    (
        re.compile(r"[0-9]+@container-engine-robot\.iam\.gserviceaccount\.com"),
        "unredacted GKE robot service account project number",
    ),
    (
        re.compile(r"(?<![0-9])13207\d{8}(?![0-9])"),
        "unredacted 13-digit NVIDIA GPU hardware serial number",
    ),
    (
        re.compile(r"(?<![A-Za-z0-9-])[a-z0-9-]+-(?:spot|test)-snapshots(?:-[a-z0-9-]+)?(?![A-Za-z0-9-])"),
        "unredacted snapshot bucket identifier",
    ),
    *[
        (pat, desc)
        for pat, desc in internal_customer_patterns
        if desc != "internal Artifact Registry repository name"
    ],
]
rfc1918_ip_re = re.compile(
    r"(?<![0-9.])(?:10\.(?:25[0-5]|2[0-4]\d|1?\d?\d)|172\.(?:1[6-9]|2\d|3[01])|192\.168)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)(?![0-9.])"
)
allowed_ips = {"127.0.0.1", "169.254.169.254"}

results_dir = root / "test/live/results"
if results_dir.is_dir():
    for jf in sorted(results_dir.rglob("*.json")):
        rel_jf = jf.relative_to(root)
        try:
            jf_text = jf.read_text(encoding="utf-8")
            json.loads(jf_text)
        except Exception as exc:
            errors.append(f"{rel_jf}: invalid JSON: {exc}")
            continue
        if has_forbidden_project_number(jf_text):
            errors.append(f"{rel_jf}: contains unredacted internal GCP project number")
        for pat, desc in live_artifact_patterns:
            m = pat.search(jf_text)
            if m:
                errors.append(f"{rel_jf}: contains {desc}")
        if internal_truncated_prefix_re is not None and internal_truncated_prefix_re.search(jf_text):
            errors.append(f"{rel_jf}: contains truncated internal identifier prefix")
        for m in rfc1918_ip_re.finditer(jf_text):
            ip_lit = m.group(0)
            if ip_lit not in allowed_ips:
                errors.append(f"{rel_jf}: contains unredacted RFC1918 internal IPv4 literal: '{ip_lit}'")
                break

live_py_dir = root / "test/live"
if live_py_dir.is_dir():
    for pyf in sorted(live_py_dir.rglob("*.py")):
        rel_pyf = pyf.relative_to(root).as_posix()
        py_text = pyf.read_text(encoding="utf-8")
        if has_forbidden_project_number(py_text):
            errors.append(f"{rel_pyf}: contains unredacted internal GCP project number")
        for pat, desc in internal_customer_patterns:
            if pat.search(py_text):
                errors.append(f"{rel_pyf}: contains {desc}")
        if internal_truncated_prefix_re is not None and internal_truncated_prefix_re.search(py_text):
            errors.append(f"{rel_pyf}: contains truncated internal identifier prefix")

nccl_gate_src = root / "third_party/ai-dynamo-snapshot/agent/cmd/nccl-gate/libhibernaut_nccl_gate.c"
if nccl_gate_src.is_file():
    allowed_nccl_gate_headers = {
        "dlfcn.h", "errno.h", "fcntl.h", "link.h", "linux/futex.h",
        "pthread.h", "sched.h", "stdatomic.h", "stdbool.h", "stddef.h",
        "stdint.h", "stdlib.h", "string.h", "sys/mman.h", "sys/stat.h",
        "sys/syscall.h", "time.h", "unistd.h",
    }
    rel_gate = nccl_gate_src.relative_to(root).as_posix()
    for lineno, line in enumerate(nccl_gate_src.read_text(encoding="utf-8").splitlines(), 1):
        m = re.match(r"^\s*#\s*include(?:_next)?\s*(.+?)\s*$", line)
        if not m:
            continue
        inc_target = m.group(1)
        if not (inc_target.startswith("<") and inc_target.endswith(">")):
            errors.append(f"{rel_gate}:{lineno}: disallowed non-system include {inc_target}")
            continue
        hdr = inc_target[1:-1]
        if hdr not in allowed_nccl_gate_headers:
            errors.append(f"{rel_gate}:{lineno}: include <{hdr}> is outside the standard POSIX/Linux header allowlist")

if errors:
    print("Compliance check FAILED:", file=sys.stderr)
    for e in errors:
        print(f"  - {e}", file=sys.stderr)
    sys.exit(1)

mode_suffix = " (customer-bundle strict mode)" if customer_bundle_mode else ""
print(f"OK: {len(files)} files passed version, license header, formatting, and hygiene checks{mode_suffix}.")
PY

python3 -B "${REPO_ROOT}/hack/verify-criu-sysctls.py" --check-go \
  "${REPO_ROOT}/third_party/ai-dynamo-snapshot/agent/pkg/runtime/mounts.go"
python3 -B "${REPO_ROOT}/hack/collect_debug_test.py"
python3 -B "${REPO_ROOT}/hack/chart_template_test.py"
if [[ -f "${REPO_ROOT}/test/live/single_digest_gates_test.py" ]]; then
  python3 -B "${REPO_ROOT}/test/live/single_digest_gates_test.py"
fi
if [[ -f "${REPO_ROOT}/test/live/sdk_compat_gate_test.py" ]]; then
  python3 -B "${REPO_ROOT}/test/live/sdk_compat_gate_test.py"
fi
if [[ -f "${REPO_ROOT}/hack/release/legal_source_resolver_test.py" ]]; then
  python3 -B "${REPO_ROOT}/hack/release/legal_source_resolver_test.py"
fi
if [[ -f "${REPO_ROOT}/hack/release/release_scripts_test.py" ]]; then
  python3 -B "${REPO_ROOT}/hack/release/release_scripts_test.py"
fi
