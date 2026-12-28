#!/usr/bin/env python3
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
"""Unit tests for create-draft-release.sh and promote-release.sh."""

from __future__ import annotations

import hashlib
import json
import os
import pathlib
import shutil
import subprocess
import tarfile
import tempfile
import unittest

_RELEASE_DIR = pathlib.Path(__file__).resolve().parent
_REPO_ROOT = _RELEASE_DIR.parent.parent
_UNSET = object()
_OMIT = object()


def _git(cwd: pathlib.Path, *args: str) -> str:
    proc = subprocess.run(
        [
            "git",
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "tag.gpgsign=false",
            *args,
        ],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def _init_tagged_repo(
    root: pathlib.Path,
    *,
    version: str,
    source_commit: str,
    files: dict[str, str],
    scripts: tuple[str, ...],
) -> tuple[pathlib.Path, str]:
    origin = root / "origin.git"
    origin.mkdir()
    _git(origin, "init", "--bare", "-q")

    repo = root / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    _git(repo, "remote", "add", "origin", str(origin))

    (repo / "VERSION").write_text(f"{version}\n", encoding="utf-8")
    (repo / "SOURCE_COMMIT").write_text(f"{source_commit}\n", encoding="utf-8")
    for rel, content in files.items():
        dest = repo / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(content, encoding="utf-8")

    rel_dir = repo / "hack/release"
    rel_dir.mkdir(parents=True, exist_ok=True)
    for name in scripts:
        dst = rel_dir / name
        shutil.copyfile(_RELEASE_DIR / name, dst)
        dst.chmod(0o755)

    _git(repo, "add", ".")
    _git(repo, "commit", "-q", "-m", "fixture")
    _git(repo, "tag", f"v{version}")
    head_sha = _git(repo, "rev-parse", "HEAD")
    return repo, head_sha


class CreateDraftReleaseTest(unittest.TestCase):
    def _run_create_draft(
        self,
        changelog: str,
        *,
        version: str = "0.3.0",
        github_repo: str | None = None,
    ) -> tuple[str, str]:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            repo, _ = _init_tagged_repo(
                root,
                version=version,
                source_commit="abcdef012345",
                files={"CHANGELOG.md": changelog},
                scripts=("create-draft-release.sh",),
            )
            fake_bin = root / "bin"
            fake_bin.mkdir()
            captured = root / "captured-notes.md"
            fake_gh = fake_bin / "gh"
            fake_gh.write_text(
                "#!/usr/bin/env python3\n"
                "import pathlib, shutil, sys\n"
                "args = sys.argv[1:]\n"
                "if args[:2] == ['release', 'view']:\n"
                "    sys.exit(1)\n"
                "if args[:2] == ['release', 'create']:\n"
                "    assert '--draft' in args and '--verify-tag' in args\n"
                "    nf = args[args.index('--notes-file') + 1]\n"
                f"    shutil.copyfile(nf, {str(captured)!r})\n"
                "    sys.exit(0)\n"
                "sys.exit(f'unexpected gh call: {args}')\n",
                encoding="utf-8",
            )
            fake_gh.chmod(0o755)

            env = dict(os.environ, PATH=f"{fake_bin}:{os.environ['PATH']}", TAG=f"v{version}", REF_TYPE="tag")
            if github_repo is None:
                env.pop("GITHUB_REPOSITORY", None)
            else:
                env["GITHUB_REPOSITORY"] = github_repo

            proc = subprocess.run(
                ["bash", str(repo / "hack/release/create-draft-release.sh")],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stdout + "\n" + proc.stderr)
            after_changelog = (repo / "CHANGELOG.md").read_text(encoding="utf-8")
            return captured.read_text(encoding="utf-8"), after_changelog

    def test_rewrites_relative_docs_links_preserving_anchors_and_code(self) -> None:
        changelog = "\n".join([
            "# Changelog",
            "",
            "## [0.3.0] - 2026-12-27",
            "",
            "> Hibernaut is experimental open-source software and is not an officially supported Google product.",
            "",
            "See [`docs/upgrading.md`](./docs/upgrading.md#from-v022-to-v030) and [quickstart](./docs/quickstart.md).",
            'Nested path [guide](./docs/sub/guide.md#fn(x)) and titled [cfg](./docs/configuration.md#keys "Config").',
            "External [ext](https://example.com/./docs/keep.md#a), [pinned](https://github.com/gke-labs/hibernaut/blob/v0.2.2/docs/old.md),",
            "local [sec](#local), example [ex](./examples/demo.yaml), traversal [bad](./docs/../README.md), and unclosed [u](./docs/open.md.",
            "Inline code `[keep](./docs/inline.md#x)` and `` `nested` [keep2](./docs/inline2.md) `` stay raw.",
            "",
            "- Top bullet with [a](./docs/a.md)",
            "    - Nested bullet with [`docs/b.md`](./docs/b.md#b1)",
            "",
            "Paragraph before indented code block:",
            "",
            "    [indented](./docs/indented.md#stay)",
            "",
            "```markdown",
            "## [0.2.9] - fake heading inside fence",
            "[fenced](./docs/fenced.md#stay)",
            "```",
            "",
            "~~~~text",
            "~~~",
            "[tilde](./docs/tilde.md#stay)",
            "~~~~",
            "",
            "After fences: [benchmarks](./docs/benchmarks.md#results).",
            "",
            "## [0.2.2] - 2026-12-23",
            "",
            "Older [old](./docs/should-not-appear.md).",
            "",
        ])
        notes, after_changelog = self._run_create_draft(changelog)
        self.assertEqual(after_changelog, changelog)

        base = "https://github.com/gke-labs/hibernaut/blob/v0.3.0/docs/"
        self.assertIn(f"[`docs/upgrading.md`]({base}upgrading.md#from-v022-to-v030)", notes)
        self.assertIn(f"[quickstart]({base}quickstart.md)", notes)
        self.assertIn(f"[guide]({base}sub/guide.md#fn(x))", notes)
        self.assertIn(f'[cfg]({base}configuration.md#keys "Config")', notes)
        self.assertIn(f"[a]({base}a.md)", notes)
        self.assertIn(f"[`docs/b.md`]({base}b.md#b1)", notes)
        self.assertIn(f"[benchmarks]({base}benchmarks.md#results)", notes)

        # Untouched external, local, non-docs, traversal, unclosed, and code links.
        for untouched in (
            "[ext](https://example.com/./docs/keep.md#a)",
            "[pinned](https://github.com/gke-labs/hibernaut/blob/v0.2.2/docs/old.md)",
            "[sec](#local)",
            "[ex](./examples/demo.yaml)",
            "[bad](./docs/../README.md)",
            "[u](./docs/open.md.",
            "`[keep](./docs/inline.md#x)`",
            "`` `nested` [keep2](./docs/inline2.md) ``",
            "    [indented](./docs/indented.md#stay)",
            "[fenced](./docs/fenced.md#stay)",
            "[tilde](./docs/tilde.md#stay)",
        ):
            self.assertIn(untouched, notes)

        self.assertNotIn("should-not-appear.md", notes)
        self.assertEqual(notes.lower().count("experimental open-source software"), 1)
        for forbidden in ("prebuilt", "image review", "release promotion workflow", "ghcr.io", "install-ghcr.yaml"):
            self.assertNotIn(forbidden, notes.lower())

    def test_adds_experimental_notice_when_changelog_section_missing(self) -> None:
        notes, _ = self._run_create_draft("# Changelog\n\n## [0.2.2]\n\nOld.\n")
        self.assertEqual(notes.lower().count("experimental open-source software"), 1)
        self.assertIn("https://github.com/gke-labs/hibernaut/blob/v0.3.0/CHANGELOG.md", notes)
        self.assertNotIn("image review", notes.lower())

    def test_real_changelog_v022_rewrites_all_five_docs_links(self) -> None:
        real_cl = (_REPO_ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
        notes, after = self._run_create_draft(real_cl, version="0.2.2")
        self.assertEqual(after, real_cl)
        self.assertNotIn("](./docs/", notes)
        base = "https://github.com/gke-labs/hibernaut/blob/v0.2.2/docs/"
        self.assertEqual(notes.count(f"]({base}upgrading.md#from-v021-to-v022)"), 2)
        self.assertIn(f"]({base}benchmarks.md#v022-verification-results)", notes)
        self.assertIn(f"]({base}security-model.md)", notes)
        self.assertEqual(notes.lower().count("experimental open-source software"), 1)


class PromoteReleaseOrderingTest(unittest.TestCase):
    def _run_promote(
        self,
        *,
        preexisting_legal: bool = False,
        preexisting_legal_state: str = "uploaded",
        fail_legal_upload: bool = False,
        corrupt_remote_legal_digest: bool = False,
        pending_digest_polls: int = 0,
        existing_public_digest: str = "",
        verify_attempts: int = 3,
        draft: object = False,
        precopy_draft: object = _UNSET,
        allow_draft_release: str | None = None,
        initial_tag_name: object = _UNSET,
        initial_id: object = _UNSET,
        precopy_tag_name: object = _UNSET,
        precopy_id: object = _UNSET,
    ) -> tuple[subprocess.CompletedProcess[str], list[str]]:
        real_sha256sum = shutil.which("sha256sum")
        self.assertIsNotNone(real_sha256sum)
        version = "0.3.0"
        tag = f"v{version}"
        digest = "sha256:" + "b" * 64
        source_commit = "0123456789ab"
        legal_name = f"hibernaut-{tag}-legal-and-gpl-source.tar.gz"
        legal_bytes = b"legal-archive-payload-v030\n"
        legal_digest = "sha256:" + hashlib.sha256(legal_bytes).hexdigest()

        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            repo, head_sha = _init_tagged_repo(
                root,
                version=version,
                source_commit=source_commit,
                files={"deploy/manifests/install.yaml": "apiVersion: v1\nkind: Namespace\n"},
                scripts=("promote-release.sh",),
            )
            # Stub render-install-ghcr.sh in the isolated temp repo.
            stub_render = repo / "hack/release/render-install-ghcr.sh"
            stub_render.write_text("#!/usr/bin/env bash\nprintf 'rendered\\n' > \"$4\"\n", encoding="utf-8")
            stub_render.chmod(0o755)

            events_log = root / "events.log"
            state_path = root / "state.json"
            initial_assets = []
            if preexisting_legal:
                initial_assets.append({
                    "name": legal_name,
                    "state": preexisting_legal_state,
                    "size": len(legal_bytes),
                    "digest": legal_digest,
                })
            state_path.write_text(
                json.dumps({
                    "assets": initial_assets,
                    "public_digest": existing_public_digest,
                    "pending_polls": pending_digest_polls,
                    "legal_uploaded": False,
                    "release_fetches": 0,
                }),
                encoding="utf-8",
            )
            def _encode_override(val: object) -> tuple[str, object]:
                if val is _UNSET:
                    return ("same", None)
                if val is _OMIT:
                    return ("omit", None)
                return ("set", val)

            precopy_mode, precopy_value = _encode_override(precopy_draft)
            initial_tag_override = _encode_override(initial_tag_name)
            initial_id_override = _encode_override(initial_id)
            precopy_tag_override = _encode_override(precopy_tag_name)
            precopy_id_override = _encode_override(precopy_id)

            # Build fake crane tarball and fake cosign binary served by fake curl.
            fake_crane_src = root / "crane"
            fake_crane_src.write_text(
                "#!/usr/bin/env python3\n"
                "import json, pathlib, sys\n"
                f"STATE = pathlib.Path({str(state_path)!r})\n"
                f"LOG = pathlib.Path({str(events_log)!r})\n"
                f"DIGEST = {digest!r}\n"
                "def log(msg):\n"
                "    with LOG.open('a') as fh: fh.write(msg + '\\n')\n"
                "args = sys.argv[1:]\n"
                "if args == ['version']: print('v0.22.1'); sys.exit(0)\n"
                "if args[:1] == ['auth']: sys.exit(0)\n"
                "if args[:1] == ['digest']:\n"
                "    ref = args[1]\n"
                "    if ref.endswith('@' + DIGEST): print(DIGEST); sys.exit(0)\n"
                "    st = json.loads(STATE.read_text())\n"
                "    if st['public_digest']: print(st['public_digest']); sys.exit(0)\n"
                "    sys.exit(1)\n"
                "if args[:1] == ['copy']:\n"
                "    log('crane_copy:' + args[-1])\n"
                "    st = json.loads(STATE.read_text())\n"
                "    st['public_digest'] = DIGEST\n"
                "    STATE.write_text(json.dumps(st))\n"
                "    sys.exit(0)\n"
                "sys.exit(f'unexpected crane args: {args}')\n",
                encoding="utf-8",
            )
            fake_crane_src.chmod(0o755)
            fake_crane_tar = root / "fake-crane.tar.gz"
            with tarfile.open(fake_crane_tar, "w:gz") as tf:
                tf.add(fake_crane_src, arcname="crane")

            fake_cosign_src = root / "cosign"
            fake_cosign_src.write_text(
                "#!/usr/bin/env python3\n"
                "import pathlib, sys\n"
                "args = sys.argv[1:]\n"
                "if args == ['version']: print('v3.1.6'); sys.exit(0)\n"
                "if args[:1] == ['sign']:\n"
                "    pathlib.Path(args[args.index('--bundle') + 1]).write_text('{}\\n')\n"
                "    sys.exit(0)\n"
                "if args[:1] in (['verify'], ['verify-blob-attestation']): sys.exit(0)\n"
                "sys.exit(f'unexpected cosign args: {args}')\n",
                encoding="utf-8",
            )
            fake_cosign_src.chmod(0o755)

            fake_bin = root / "bin"
            fake_bin.mkdir()
            (fake_bin / "curl").write_text(
                "#!/usr/bin/env python3\n"
                "import shutil, sys\n"
                "out = sys.argv[sys.argv.index('-o') + 1]\n"
                f"src = {str(fake_crane_tar)!r} if out.endswith('crane.tar.gz') else {str(fake_cosign_src)!r}\n"
                "shutil.copyfile(src, out)\n",
                encoding="utf-8",
            )
            (fake_bin / "curl").chmod(0o755)

            (fake_bin / "sha256sum").write_text(
                "#!/usr/bin/env python3\n"
                "import os, subprocess, sys\n"
                f"REAL = {real_sha256sum!r}\n"
                "if sys.argv[1:] == ['-c', '-']:\n"
                "    data = sys.stdin.read()\n"
                "    if data.strip().endswith(('/crane.tar.gz', '/bin/cosign')):\n"
                "        print('OK'); sys.exit(0)\n"
                "    sys.exit(subprocess.run([REAL, '-c', '-'], input=data, text=True).returncode)\n"
                "os.execv(REAL, [REAL, *sys.argv[1:]])\n",
                encoding="utf-8",
            )
            (fake_bin / "sha256sum").chmod(0o755)

            (fake_bin / "gh").write_text(
                "#!/usr/bin/env python3\n"
                "import hashlib, json, pathlib, sys\n"
                f"STATE = pathlib.Path({str(state_path)!r})\n"
                f"LOG = pathlib.Path({str(events_log)!r})\n"
                f"HEAD = {head_sha!r}\n"
                f"TAG = {tag!r}\n"
                f"VER = {version!r}\n"
                f"DIGEST = {digest!r}\n"
                f"SRC_COMMIT = {source_commit!r}\n"
                f"LEGAL_NAME = {legal_name!r}\n"
                f"LEGAL_BYTES = {legal_bytes!r}\n"
                f"FAIL_LEGAL = {fail_legal_upload!r}\n"
                f"CORRUPT_LEGAL = {corrupt_remote_legal_digest!r}\n"
                f"DRAFT = {draft!r}\n"
                f"PRECOPY_MODE = {precopy_mode!r}\n"
                f"PRECOPY_VALUE = {precopy_value!r}\n"
                f"INITIAL_TAG_OVERRIDE = {initial_tag_override!r}\n"
                f"INITIAL_ID_OVERRIDE = {initial_id_override!r}\n"
                f"PRECOPY_TAG_OVERRIDE = {precopy_tag_override!r}\n"
                f"PRECOPY_ID_OVERRIDE = {precopy_id_override!r}\n"
                "def apply_override(payload, key, spec):\n"
                "    mode, val = spec\n"
                "    if mode == 'omit': payload.pop(key, None)\n"
                "    elif mode == 'set': payload[key] = val\n"
                "def log(msg):\n"
                "    with LOG.open('a') as fh: fh.write(msg + '\\n')\n"
                "args = sys.argv[1:]\n"
                "if args[:1] == ['api']:\n"
                "    ep = args[-1]\n"
                "    if ep.endswith('/actions/runs/42'):\n"
                "        print(json.dumps({'path': '.github/workflows/build-staging.yaml', 'status': 'completed',\n"
                "            'conclusion': 'success', 'head_repository': {'full_name': 'gke-labs/hibernaut'},\n"
                "            'head_sha': HEAD, 'head_branch': 'release-ci-staging', 'created_at': '2026-12-27T00:00:00Z'}))\n"
                "    elif ep.endswith('/actions/runs/42/artifacts?per_page=100'):\n"
                "        print(json.dumps({'artifacts': [{'name': f'hibernaut-staging-{VER}-{SRC_COMMIT}', 'expired': False}]}))\n"
                "    elif ep.endswith('/releases?per_page=100'):\n"
                "        print(json.dumps([{'id': 99, 'tag_name': TAG}]))\n"
                "    elif ep.endswith('/releases/99'):\n"
                "        st = json.loads(STATE.read_text())\n"
                "        st['release_fetches'] += 1\n"
                "        fetch_num = st['release_fetches']\n"
                "        assets = [dict(a) for a in st['assets']]\n"
                "        if st['legal_uploaded'] and st['pending_polls'] > 0:\n"
                "            st['pending_polls'] -= 1\n"
                "            for a in assets:\n"
                "                if a['name'] == LEGAL_NAME: a['digest'] = None\n"
                "        STATE.write_text(json.dumps(st))\n"
                "        log('gh_api_release_99')\n"
                "        payload = {'id': 99, 'tag_name': TAG, 'immutable': False, 'assets': assets}\n"
                "        if fetch_num == 1:\n"
                "            apply_override(payload, 'tag_name', INITIAL_TAG_OVERRIDE)\n"
                "            apply_override(payload, 'id', INITIAL_ID_OVERRIDE)\n"
                "        else:\n"
                "            apply_override(payload, 'tag_name', PRECOPY_TAG_OVERRIDE)\n"
                "            apply_override(payload, 'id', PRECOPY_ID_OVERRIDE)\n"
                "        if fetch_num >= 2 and PRECOPY_MODE == 'omit':\n"
                "            pass\n"
                "        elif fetch_num >= 2 and PRECOPY_MODE == 'set':\n"
                "            payload['draft'] = PRECOPY_VALUE\n"
                "        else:\n"
                "            payload['draft'] = DRAFT\n"
                "        print(json.dumps(payload))\n"
                "    else:\n"
                "        sys.exit(f'unexpected gh api: {ep}')\n"
                "    sys.exit(0)\n"
                "if args[:2] == ['run', 'download']:\n"
                "    d = pathlib.Path(args[args.index('--dir') + 1])\n"
                "    (d / 'digests.txt').write_text(\n"
                "        f'# version={TAG} git_commit={SRC_COMMIT}\\n{DIGEST}  ghcr.io/gke-labs/hibernaut-staging@{DIGEST}\\n')\n"
                "    (d / f'gke-hibernaut-{TAG}.spdx.json').write_text('{}\\n')\n"
                "    (d / f'gke-hibernaut-{TAG}.cdx.json').write_text('{}\\n')\n"
                "    (d / 'dpkg-manifest.txt').write_text('pkg\\n')\n"
                "    (d / LEGAL_NAME).write_bytes(LEGAL_BYTES)\n"
                "    sys.exit(0)\n"
                "if args[:2] == ['release', 'upload']:\n"
                "    files = [pathlib.Path(p) for p in args[5:]]\n"
                "    names = [p.name for p in files]\n"
                "    log('gh_upload:' + ','.join(names))\n"
                "    if FAIL_LEGAL and LEGAL_NAME in names:\n"
                "        sys.exit(1)\n"
                "    st = json.loads(STATE.read_text())\n"
                "    existing = {a['name'] for a in st['assets']}\n"
                "    for p in files:\n"
                "        if p.name in existing: sys.exit(f'duplicate upload: {p.name}')\n"
                "        data = p.read_bytes()\n"
                "        dig = 'sha256:' + hashlib.sha256(data).hexdigest()\n"
                "        if p.name == LEGAL_NAME:\n"
                "            st['legal_uploaded'] = True\n"
                "            if CORRUPT_LEGAL: dig = 'sha256:' + 'f' * 64\n"
                "        st['assets'].append({'name': p.name, 'state': 'uploaded', 'size': len(data), 'digest': dig})\n"
                "    STATE.write_text(json.dumps(st))\n"
                "    sys.exit(0)\n"
                "sys.exit(f'unexpected gh args: {args}')\n",
                encoding="utf-8",
            )
            (fake_bin / "gh").chmod(0o755)

            env = dict(
                os.environ,
                PATH=f"{fake_bin}:{os.environ['PATH']}",
                INPUT_VERSION=version,
                INPUT_STAGING_DIGEST=digest,
                INPUT_STAGING_RUN_ID="42",
                GITHUB_REPO="gke-labs/hibernaut",
                GITHUB_WORKFLOW_REF="gke-labs/hibernaut/.github/workflows/promote.yaml@refs/heads/main",
                GH_TOKEN="tok",
                GHCR_USER="actor",
                GHCR_TOKEN="tok",
                PROMOTE_LEGAL_VERIFY_ATTEMPTS=str(verify_attempts),
                PROMOTE_LEGAL_VERIFY_DELAY_S="0",
            )
            env.pop("ALLOW_DRAFT_RELEASE", None)
            if allow_draft_release is not None:
                env["ALLOW_DRAFT_RELEASE"] = allow_draft_release
            proc = subprocess.run(
                ["bash", str(repo / "hack/release/promote-release.sh")],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            events = events_log.read_text(encoding="utf-8").splitlines() if events_log.is_file() else []
            return proc, events

    def test_legal_archive_uploaded_and_verified_strictly_before_crane_copy(self) -> None:
        proc, events = self._run_promote(pending_digest_polls=1)
        self.assertEqual(proc.returncode, 0, msg=proc.stdout + "\n" + proc.stderr)
        legal_ev = "gh_upload:hibernaut-v0.3.0-legal-and-gpl-source.tar.gz"
        copy_ev = "crane_copy:ghcr.io/gke-labs/hibernaut:v0.3.0"
        self.assertIn(legal_ev, events)
        self.assertIn(copy_ev, events)
        legal_idx = events.index(legal_ev)
        copy_idx = events.index(copy_ev)
        self.assertLess(legal_idx, copy_idx)
        # 1 pending poll + 1 verified poll strictly between legal upload and crane copy.
        self.assertEqual(events[legal_idx + 1 : copy_idx], ["gh_api_release_99", "gh_api_release_99"])
        post_uploads = [e for e in events[copy_idx + 1 :] if e.startswith("gh_upload:")]
        self.assertEqual(len(post_uploads), 1)
        uploaded_after = post_uploads[0].split(":", 1)[1].split(",")
        self.assertEqual(len(uploaded_after), 6)
        self.assertNotIn("hibernaut-v0.3.0-legal-and-gpl-source.tar.gz", uploaded_after)

    def test_legal_upload_failure_or_digest_mismatch_aborts_before_crane_copy(self) -> None:
        for label, kwargs in (
            ("upload_fail", {"fail_legal_upload": True}),
            ("digest_mismatch", {"corrupt_remote_legal_digest": True}),
            ("digest_never_populates", {"pending_digest_polls": 5, "verify_attempts": 2}),
        ):
            with self.subTest(case=label):
                proc, events = self._run_promote(**kwargs)
                self.assertNotEqual(proc.returncode, 0)
                self.assertFalse(any(e.startswith("crane_copy:") for e in events), events)

    def test_preexisting_identical_legal_archive_verified_without_reupload(self) -> None:
        proc, events = self._run_promote(preexisting_legal=True)
        self.assertEqual(proc.returncode, 0, msg=proc.stdout + "\n" + proc.stderr)
        copy_idx = events.index("crane_copy:ghcr.io/gke-labs/hibernaut:v0.3.0")
        self.assertFalse(any(e.startswith("gh_upload:") for e in events[:copy_idx]))
        # Preflight fetch + fresh pre-copy verification fetch.
        self.assertEqual(events[:copy_idx].count("gh_api_release_99"), 2)

    def test_conflicting_public_tag_aborts_before_legal_upload_and_copy(self) -> None:
        proc, events = self._run_promote(existing_public_digest="sha256:" + "c" * 64)
        self.assertNotEqual(proc.returncode, 0)
        self.assertFalse(any(e.startswith("gh_upload:") for e in events), events)
        self.assertFalse(any(e.startswith("crane_copy:") for e in events), events)

    def test_draft_release_rejected_before_upload_and_copy(self) -> None:
        for label, draft, override in (
            ("draft_unset", True, None),
            ("draft_zero", True, "0"),
            ("draft_non_one", True, "true"),
            ("draft_missing", None, None),
            ("draft_str_false", "false", None),
            ("draft_str_true_override", "true", "1"),
        ):
            with self.subTest(case=label):
                proc, events = self._run_promote(draft=draft, allow_draft_release=override)
                self.assertNotEqual(proc.returncode, 0)
                self.assertFalse(any(e.startswith("gh_upload:") for e in events), events)
                self.assertFalse(any(e.startswith("crane_copy:") for e in events), events)
                if draft is True:
                    self.assertIn("still a draft", proc.stderr)
                    self.assertIn("hibernaut-v0.3.0-legal-and-gpl-source.tar.gz", proc.stderr)
                    self.assertIn("ALLOW_DRAFT_RELEASE=1", proc.stderr)
                elif draft is None:
                    self.assertIn("unexpected draft='missing'", proc.stderr)
                else:
                    self.assertIn(f"unexpected draft='invalid:{draft!r}'", proc.stderr)

        promote_wf = (_REPO_ROOT / ".github/workflows/promote.yaml").read_text(encoding="utf-8")
        self.assertNotIn("ALLOW_DRAFT_RELEASE", promote_wf)

    def test_precopy_draft_flip_aborts_before_crane_copy(self) -> None:
        for label, precopy_draft, expected_err in (
            ("flip_to_true", True, "is a draft; refusing to promote before"),
            ("flip_to_missing", _OMIT, "unexpected draft=None (expected boolean)"),
            ("flip_to_null", None, "unexpected draft=None (expected boolean)"),
            ("flip_to_str_false", "false", "unexpected draft='false' (expected boolean)"),
        ):
            with self.subTest(case=label):
                proc, events = self._run_promote(draft=False, precopy_draft=precopy_draft)
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn("gh_upload:hibernaut-v0.3.0-legal-and-gpl-source.tar.gz", events)
                self.assertEqual(events.count("gh_api_release_99"), 2, events)
                self.assertFalse(any(e.startswith("crane_copy:") for e in events), events)
                self.assertIn(expected_err, proc.stderr)
                self.assertIn("aborting promotion before crane copy", proc.stderr)

    def test_draft_release_allowed_with_explicit_override(self) -> None:
        proc, events = self._run_promote(draft=True, allow_draft_release="1")
        self.assertEqual(proc.returncode, 0, msg=proc.stdout + "\n" + proc.stderr)
        self.assertIn("WARNING:", proc.stderr)
        self.assertIn("ALLOW_DRAFT_RELEASE=1", proc.stderr)
        legal_idx = events.index("gh_upload:hibernaut-v0.3.0-legal-and-gpl-source.tar.gz")
        copy_idx = events.index("crane_copy:ghcr.io/gke-labs/hibernaut:v0.3.0")
        self.assertLess(legal_idx, copy_idx)
        self.assertEqual(events[legal_idx + 1 : copy_idx], ["gh_api_release_99"])

    def test_release_identity_mismatch_aborts_before_upload_and_copy(self) -> None:
        for label, kwargs, expected_err in (
            ("wrong_tag", {"initial_tag_name": "v0.2.9"}, "tag_name mismatch for id=99: got 'v0.2.9', expected 'v0.3.0'"),
            ("missing_tag", {"initial_tag_name": _OMIT}, "tag_name mismatch for id=99: got None, expected 'v0.3.0'"),
            ("null_tag", {"initial_tag_name": None}, "tag_name mismatch for id=99: got None, expected 'v0.3.0'"),
            ("wrong_id", {"initial_id": 100}, "id mismatch for 'v0.3.0': got 100, expected 99"),
            ("missing_id", {"initial_id": _OMIT}, "id mismatch for 'v0.3.0': got None, expected 99"),
            ("str_id", {"initial_id": "99"}, "id mismatch for 'v0.3.0': got '99', expected 99"),
            ("bool_id", {"initial_id": True}, "id mismatch for 'v0.3.0': got True, expected 99"),
        ):
            with self.subTest(case=label):
                proc, events = self._run_promote(**kwargs)
                self.assertNotEqual(proc.returncode, 0)
                self.assertEqual(events, ["gh_api_release_99"])
                self.assertFalse(any(e.startswith("gh_upload:") for e in events), events)
                self.assertFalse(any(e.startswith("crane_copy:") for e in events), events)
                self.assertIn(expected_err, proc.stderr)

    def test_precopy_release_identity_mismatch_aborts_before_crane_copy(self) -> None:
        for label, kwargs, expected_err in (
            ("retagged", {"precopy_tag_name": "v0.3.0-moved"}, "tag_name mismatch for id=99: got 'v0.3.0-moved', expected 'v0.3.0'"),
            ("missing_tag", {"precopy_tag_name": _OMIT}, "tag_name mismatch for id=99: got None, expected 'v0.3.0'"),
            ("null_tag", {"precopy_tag_name": None}, "tag_name mismatch for id=99: got None, expected 'v0.3.0'"),
            ("wrong_id", {"precopy_id": 100}, "id mismatch for 'v0.3.0': got 100, expected 99"),
            ("missing_id", {"precopy_id": _OMIT}, "id mismatch for 'v0.3.0': got None, expected 99"),
            ("str_id", {"precopy_id": "99"}, "id mismatch for 'v0.3.0': got '99', expected 99"),
            ("bool_id", {"precopy_id": True}, "id mismatch for 'v0.3.0': got True, expected 99"),
        ):
            with self.subTest(case=label):
                proc, events = self._run_promote(verify_attempts=3, **kwargs)
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn("gh_upload:hibernaut-v0.3.0-legal-and-gpl-source.tar.gz", events)
                self.assertEqual(events.count("gh_api_release_99"), 2, events)
                self.assertFalse(any(e.startswith("crane_copy:") for e in events), events)
                self.assertIn(expected_err, proc.stderr)
                self.assertIn("aborting promotion before crane copy", proc.stderr)

    def test_preexisting_starter_asset_aborts_with_recovery_hint(self) -> None:
        proc, events = self._run_promote(preexisting_legal=True, preexisting_legal_state="starter")
        self.assertNotEqual(proc.returncode, 0)
        self.assertFalse(any(e.startswith("gh_upload:") for e in events), events)
        self.assertFalse(any(e.startswith("crane_copy:") for e in events), events)
        self.assertIn("state 'starter'", proc.stderr)
        self.assertIn("delete the incomplete GitHub Release asset and rerun promote.yaml", proc.stderr)


if __name__ == "__main__":
    unittest.main()
