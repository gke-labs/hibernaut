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
"""Unit tests for hack/release/legal_source_resolver.py and source packaging."""

from __future__ import annotations

import contextlib
import hashlib
import io
import os
import pathlib
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest

_RELEASE_DIR = pathlib.Path(__file__).resolve().parent
_REPO_ROOT = _RELEASE_DIR.parent.parent
if str(_RELEASE_DIR) not in sys.path:
    sys.path.insert(0, str(_RELEASE_DIR))

import legal_source_resolver as lsr  # pylint: disable=wrong-import-position

_RUNTIME_ENTRIES: tuple[tuple[str, str, str, str, str], ...] = (
    # (bin_pkg, src_pkg, version, arch, section)
    ("libc6", "glibc", "2.39-0ubuntu8.14", "amd64", "libs"),
    ("libc-bin", "glibc", "2.39-0ubuntu8.14", "amd64", "libs"),
    ("ca-certificates", "ca-certificates", "20261130ubuntu0.24.04.1", "all", "misc"),
    ("libacl1", "acl", "2.3.2-1build1.1", "amd64", "libs"),
    ("libbsd0", "libbsd", "0.12.1-1build1.1", "amd64", "libs"),
    ("libcap2", "libcap2", "1:2.66-5ubuntu2.4", "amd64", "libs"),
    ("libgnutls30t64", "gnutls28", "3.8.3-1.1ubuntu3.6", "amd64", "libs"),
    ("libnet1", "libnet", "1.1.6+dfsg-3.2build1", "amd64", "libs"),
    ("libnftables1", "nftables", "1.0.9-1ubuntu0.2", "amd64", "libs"),
    ("libnl-3-200", "libnl3", "3.7.0-0.3build1.1", "amd64", "libs"),
    ("libnl-route-3-200", "libnl3", "3.7.0-0.3build1.1", "amd64", "libs"),
    ("libprotobuf32t64", "protobuf", "3.21.12-8.2ubuntu0.4", "amd64", "libs"),
    ("libprotobuf-c1", "protobuf-c", "1.4.1-1ubuntu4", "amd64", "libs"),
    ("libselinux1", "libselinux", "3.5-2ubuntu2.1", "amd64", "libs"),
    ("libuuid1", "util-linux", "2.39.3-9ubuntu6.7", "amd64", "libs"),
    ("tar", "tar", "1.35+dfsg-3ubuntu0.5", "amd64", "utils"),
    ("util-linux", "util-linux", "2.39.3-9ubuntu6.7", "amd64", "utils"),
)

_EXPECTED_RUNTIME_VERSIONS: dict[str, str] = {
    "acl": "2.3.2-1build1.1",
    "ca-certificates": "20261130ubuntu0.24.04.1",
    "libcap2": "1:2.66-5ubuntu2.4",
    "tar": "1.35+dfsg-3ubuntu0.5",
    "util-linux": "2.39.3-9ubuntu6.7",
}


def _base_manifest_rows(arch_suffix: str = ":amd64") -> list[str]:
    rows = [
        "# path\tbinary_package\tsource_package\tsource_version\tbinary_version\tsection",
        "# /snapshot-binaries/criu is built from patched upstream CRIU source",
    ]
    required_pairs = [
        ("libc/ld-linux-x86-64.so.2", "libc6", "glibc", "2.39-0ubuntu8.14"),
        ("libc/libc.so.6", "libc6", "glibc", "2.39-0ubuntu8.14"),
        ("lib/libgnutls.so.30", "libgnutls30t64", "gnutls28", "3.8.3-1.1ubuntu3.6"),
        ("lib/libgmp.so.10", "libgmp10", "gmp", "2:6.3.0+dfsg-2ubuntu6.1"),
        ("lib/libnettle.so.8", "libnettle8t64", "nettle", "3.9.1-2.2build1.1"),
        ("lib/libidn2.so.0", "libidn2-0", "libidn2", "2.3.7-2build1.1"),
        ("lib/libunistring.so.5", "libunistring5", "libunistring", "1.1-2build1.1"),
        ("lib/libtasn1.so.6", "libtasn1-6", "libtasn1-6", "4.19.0-3ubuntu0.24.04.2"),
        ("lib/libnftables.so.1", "libnftables1", "nftables", "1.0.9-1ubuntu0.2"),
        ("lib/libnftnl.so.11", "libnftnl11", "libnftnl", "1.2.6-2build1"),
        ("lib/libxtables.so.12", "libxtables12", "iptables", "1.8.10-3ubuntu2"),
        ("lib/libmnl.so.0", "libmnl0", "libmnl", "1.0.5-2build1"),
        ("lib/libnl-3.so.200", "libnl-3-200", "libnl3", "3.7.0-0.3build1.1"),
    ]
    permissive_pairs = [
        ("lib/libbsd.so.0", "libbsd0", "libbsd", "0.12.1-1build1.1"),
        ("lib/libffi.so.8", "libffi8", "libffi", "3.4.6-1build1"),
        ("lib/libjansson.so.4", "libjansson4", "jansson", "2.14-2build2"),
        ("lib/libmd.so.0", "libmd0", "libmd", "1.1.0-2build1.1"),
        ("lib/libnet.so.1", "libnet1", "libnet", "1.1.6+dfsg-3.2build1"),
        ("lib/libp11-kit.so.0", "libp11-kit0", "p11-kit", "0.25.3-4ubuntu2.2"),
        ("lib/libprotobuf-c.so.1", "libprotobuf-c1", "protobuf-c", "1.4.1-1ubuntu4"),
        ("lib/libuuid.so.1", "libuuid1", "util-linux", "2.39.3-9ubuntu6.7"),
    ]
    for path, bin_pkg, src_pkg, ver in required_pairs + permissive_pairs:
        rows.append(f"/snapshot-binaries/{path}\t{bin_pkg}{arch_suffix}\t{src_pkg}\t{ver}\t{ver}\tlibs")
    return rows


def _runtime_manifest_rows(arch_suffix: str = "") -> list[str]:
    rows = ["# path\tbinary_package\tsource_package\tsource_version\tbinary_version\tsection"]
    for bin_pkg, src_pkg, ver, arch, section in _RUNTIME_ENTRIES:
        qual = f"{bin_pkg}{arch_suffix}" if arch_suffix and arch != "all" else bin_pkg
        rows.append(f"runtime\t{qual}\t{src_pkg}\t{ver}\t{ver}\t{section}")
    return rows


def _dpkg_manifest_rows(*, include_appended_snapshot: bool = True) -> list[str]:
    rows = ["# binary_package\tversion\tarchitecture\tstatus\tsection\tsource_package\tsource_version"]
    for bin_pkg, src_pkg, ver, arch, section in _RUNTIME_ENTRIES:
        qual = f"{bin_pkg}:amd64" if bin_pkg.startswith("lib") and bin_pkg != "libc-bin" else bin_pkg
        rows.append(f"{qual}\t{ver}\t{arch}\tinstall ok installed\t{section}\t{src_pkg}\t{ver}")
    # Include a matching sibling binary from util-linux and a non-installed row.
    rows.append(
        "libmount1t64:amd64\t2.39.3-9ubuntu6.7\tamd64\tinstall ok installed\tlibs\tutil-linux\t2.39.3-9ubuntu6.7"
    )
    rows.append(
        "old-removed\t1.0-1\tamd64\tdeinstall ok config-files\tutils\tutil-linux\t2.39.3-9ubuntu6.1"
    )
    if include_appended_snapshot:
        rows.append("")
        rows.append("# --- /snapshot-binaries/{libc,lib} file-to-source-package mapping ---")
        rows.extend(_base_manifest_rows(""))
    return rows


def _populate_runtime_notices(rt_notices: pathlib.Path) -> None:
    rt_notices.mkdir(parents=True, exist_ok=True)
    for bin_pkg, _src_pkg, _ver, _arch, _section in _RUNTIME_ENTRIES:
        pdir = rt_notices / bin_pkg
        pdir.mkdir(parents=True, exist_ok=True)
        if bin_pkg in {"libprotobuf32t64", "libselinux1"}:
            # Mirror Debian copyright files mentioning GPL in debian/* packaging.
            text = "Files: *\nLicense: BSD-3-Clause\nFiles: debian/*\nLicense: GPL-2\n"
        else:
            text = f"Placeholder copyright notice for {bin_pkg}\n"
        (pdir / "copyright").write_text(text, encoding="utf-8")


def _write_fake_dsc_pkg(
    src_root: pathlib.Path,
    srcpkg: str,
    srcver: str,
    *,
    native: bool = False,
    header_source: str | None = None,
    header_version: str | None = None,
    include_asc: bool = False,
) -> pathlib.Path:
    ver_no_epoch = srcver.split(":", 1)[1] if ":" in srcver else srcver
    pkg_dir = src_root / srcpkg
    pkg_dir.mkdir(parents=True, exist_ok=True)
    payloads: list[tuple[str, bytes]] = []
    if native:
        payloads.append((f"{srcpkg}_{ver_no_epoch}.tar.xz", f"native:{srcpkg}:{srcver}\n".encode()))
    else:
        upstream = ver_no_epoch.rsplit("-", 1)[0]
        payloads.append((f"{srcpkg}_{upstream}.orig.tar.xz", f"orig:{srcpkg}:{srcver}\n".encode()))
        if include_asc:
            payloads.append((f"{srcpkg}_{upstream}.orig.tar.xz.asc", b"sig\n"))
        payloads.append((f"{srcpkg}_{ver_no_epoch}.debian.tar.xz", f"deb:{srcpkg}:{srcver}\n".encode()))

    sha_lines = []
    for fname, data in payloads:
        (pkg_dir / fname).write_bytes(data)
        sha_lines.append(f" {hashlib.sha256(data).hexdigest()} {len(data)} {fname}")

    fmt = "3.0 (native)" if native else "3.0 (quilt)"
    dsc_lines = [
        "-----BEGIN PGP SIGNED MESSAGE-----",
        "Hash: SHA512",
        "",
        f"Format: {fmt}",
        f"Source: {header_source if header_source is not None else srcpkg}",
        f"Version: {header_version if header_version is not None else srcver}",
        "Checksums-Sha256:",
        *sha_lines,
        "Files:",
        " 00000000000000000000000000000000 1 ignored",
        "",
        "-----BEGIN PGP SIGNATURE-----",
        "Version: GnuPG-ignored-inside-signature",
        "-----END PGP SIGNATURE-----",
    ]
    dsc_path = pkg_dir / f"{srcpkg}_{ver_no_epoch}.dsc"
    dsc_path.write_text("\n".join(dsc_lines) + "\n", encoding="utf-8")
    return dsc_path


class LegalSourceResolverTest(unittest.TestCase):
    def test_normalize_binary_package(self) -> None:
        self.assertEqual(lsr.normalize_binary_package("libuuid1:amd64"), "libuuid1")
        self.assertEqual(lsr.normalize_binary_package("libc6:i386"), "libc6")
        self.assertEqual(lsr.normalize_binary_package("libmnl0"), "libmnl0")

    def test_arch_qualified_names_resolve_12_and_skip_util_linux_for_libuuid1_only(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            manifest = root / "manifest.txt"
            notices = root / "notices"
            notices.mkdir()
            manifest.write_text("\n".join(_base_manifest_rows(":amd64")) + "\n", encoding="utf-8")
            resolved, total, extras = lsr.resolve_required_sources(manifest, notices)
            pkgs = [pkg for pkg, _ in resolved]
            self.assertEqual(len(pkgs), 12)
            self.assertEqual(set(pkgs), set(lsr.REQUIRED_COPYLEFT))
            self.assertNotIn("util-linux", pkgs)
            self.assertEqual(total, 20)
            self.assertEqual(extras, [])

            # CLI must reject omitting --runtime-manifest / --runtime-notices.
            out_tsv = root / "req.tsv"
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(lsr.main([str(manifest), str(notices), str(out_tsv)]), 2)
            self.assertFalse(out_tsv.exists())

    def test_resolves_17_with_all_5_runtime_apt_sources_and_cli_tsv(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            snap = root / "snapshot-binaries-dpkg-manifest.txt"
            snap_notices = root / "ubuntu-snapshot-binaries"
            snap_notices.mkdir()
            rt = root / "runtime-dpkg-manifest.txt"
            rt_notices = root / "ubuntu-runtime"
            dpkg = root / "dpkg-manifest.txt"

            snap.write_text("\n".join(_base_manifest_rows(":amd64")) + "\n", encoding="utf-8")
            rt.write_text("\n".join(_runtime_manifest_rows(":amd64")) + "\n", encoding="utf-8")
            dpkg.write_text("\n".join(_dpkg_manifest_rows()) + "\n", encoding="utf-8")
            _populate_runtime_notices(rt_notices)

            resolved, total, extras = lsr.resolve_required_sources(
                snap,
                snap_notices,
                runtime_manifest_path=rt,
                runtime_notices_root=rt_notices,
                dpkg_manifest_path=dpkg,
            )
            pkg_map = dict(resolved)
            self.assertEqual(len(resolved), 17)
            self.assertEqual(
                set(pkg_map),
                set(lsr.REQUIRED_COPYLEFT | lsr.REQUIRED_RUNTIME_SOURCES),
            )
            for src_pkg, want_ver in _EXPECTED_RUNTIME_VERSIONS.items():
                self.assertEqual(pkg_map[src_pkg], want_ver)
            self.assertNotIn("protobuf", pkg_map)
            self.assertNotIn("libselinux", pkg_map)
            self.assertNotIn("musl", pkg_map)
            self.assertEqual(total, 26)
            self.assertEqual(extras, [])

            out_tsv = root / "req.tsv"
            stdout_buf = io.StringIO()
            with contextlib.redirect_stdout(stdout_buf):
                rc = lsr.main([
                    str(snap),
                    str(snap_notices),
                    str(out_tsv),
                    "--runtime-manifest",
                    str(rt),
                    "--runtime-notices",
                    str(rt_notices),
                    "--dpkg-manifest",
                    str(dpkg),
                ])
            self.assertEqual(rc, 0)
            self.assertIn("Resolved 17 Ubuntu 24.04 source packages", stdout_buf.getvalue())
            tsv_lines = out_tsv.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(tsv_lines), 17)
            self.assertEqual(tsv_lines, sorted(tsv_lines))
            self.assertIn("gmp\t2:6.3.0+dfsg-2ubuntu6.1", tsv_lines)
            for src_pkg, want_ver in _EXPECTED_RUNTIME_VERSIONS.items():
                self.assertIn(f"{src_pkg}\t{want_ver}", tsv_lines)

    def test_runtime_missing_each_required_package_and_binary_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            snap = root / "snap.txt"
            snap_notices = root / "snap-notices"
            snap_notices.mkdir()
            rt = root / "rt.txt"
            rt_notices = root / "rt-notices"
            snap.write_text("\n".join(_base_manifest_rows("")) + "\n", encoding="utf-8")
            _populate_runtime_notices(rt_notices)

            for missing_src in sorted(lsr.REQUIRED_RUNTIME_SOURCES):
                with self.subTest(missing_src=missing_src):
                    rows = [r for r in _runtime_manifest_rows() if f"\t{missing_src}\t" not in r]
                    rt.write_text("\n".join(rows) + "\n", encoding="utf-8")
                    with self.assertRaisesRegex(
                        ValueError,
                        rf"missing required Ubuntu noble/main runtime source packages: \['{missing_src}'\]",
                    ):
                        lsr.resolve_required_sources(
                            snap, snap_notices, runtime_manifest_path=rt, runtime_notices_root=rt_notices
                        )

            # util-linux present only via libuuid1 (missing util-linux binary) must fail.
            rows_no_ul_bin = [r for r in _runtime_manifest_rows() if not r.startswith("runtime\tutil-linux\t")]
            rt.write_text("\n".join(rows_no_ul_bin) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "missing expected binary package.*util-linux"):
                lsr.resolve_required_sources(
                    snap, snap_notices, runtime_manifest_path=rt, runtime_notices_root=rt_notices
                )

            # util-linux present only via util-linux (missing libuuid1 binary) must fail.
            rows_no_uuid_bin = [r for r in _runtime_manifest_rows() if not r.startswith("runtime\tlibuuid1\t")]
            rt.write_text("\n".join(rows_no_uuid_bin) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "missing expected binary package.*libuuid1"):
                lsr.resolve_required_sources(
                    snap, snap_notices, runtime_manifest_path=rt, runtime_notices_root=rt_notices
                )

            # Missing copyright file for a required runtime package must fail.
            rt.write_text("\n".join(_runtime_manifest_rows()) + "\n", encoding="utf-8")
            (rt_notices / "libacl1" / "copyright").unlink()
            with self.assertRaisesRegex(ValueError, "missing copyright file for runtime binary package libacl1"):
                lsr.resolve_required_sources(
                    snap, snap_notices, runtime_manifest_path=rt, runtime_notices_root=rt_notices
                )

    def test_runtime_version_mismatch_and_non_main_section_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            snap = root / "snap.txt"
            snap_notices = root / "snap-notices"
            snap_notices.mkdir()
            rt = root / "rt.txt"
            rt_notices = root / "rt-notices"
            dpkg = root / "dpkg.txt"
            _populate_runtime_notices(rt_notices)

            # 1. Cross-manifest mismatch: bundle libuuid1 6.6 vs runtime util-linux 6.7.
            snap_skew = [
                r.replace("2.39.3-9ubuntu6.7", "2.39.3-9ubuntu6.6") for r in _base_manifest_rows("")
            ]
            snap.write_text("\n".join(snap_skew) + "\n", encoding="utf-8")
            rt.write_text("\n".join(_runtime_manifest_rows()) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(
                ValueError,
                r"conflicting source versions for util-linux between snapshot-binaries-dpkg-manifest\.txt "
                r"\(2\.39\.3-9ubuntu6\.6\) and runtime-dpkg-manifest\.txt \(2\.39\.3-9ubuntu6\.7\)",
            ):
                lsr.resolve_required_sources(
                    snap, snap_notices, runtime_manifest_path=rt, runtime_notices_root=rt_notices
                )

            # 2. Internal runtime-dpkg-manifest mismatch (libuuid1 vs util-linux).
            snap.write_text("\n".join(_base_manifest_rows("")) + "\n", encoding="utf-8")
            rt_skew = [
                r.replace("2.39.3-9ubuntu6.7", "2.39.3-9ubuntu6.8") if r.startswith("runtime\tutil-linux\t") else r
                for r in _runtime_manifest_rows()
            ]
            rt.write_text("\n".join(rt_skew) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "conflicting source versions for util-linux"):
                lsr.resolve_required_sources(
                    snap, snap_notices, runtime_manifest_path=rt, runtime_notices_root=rt_notices
                )

            # 3. dpkg-manifest.txt version mismatch for each of the 5 runtime packages.
            rt.write_text("\n".join(_runtime_manifest_rows()) + "\n", encoding="utf-8")
            for src_pkg, old_ver in _EXPECTED_RUNTIME_VERSIONS.items():
                with self.subTest(dpkg_mismatch=src_pkg):
                    bad_rows = [
                        r.replace(old_ver, old_ver + ".99") if f"\t{src_pkg}\t" in r else r
                        for r in _dpkg_manifest_rows(include_appended_snapshot=False)
                    ]
                    dpkg.write_text("\n".join(bad_rows) + "\n", encoding="utf-8")
                    with self.assertRaisesRegex(ValueError, "runtime dpkg version mismatch"):
                        lsr.resolve_required_sources(
                            snap,
                            snap_notices,
                            runtime_manifest_path=rt,
                            runtime_notices_root=rt_notices,
                            dpkg_manifest_path=dpkg,
                        )

            # 4. Sibling installed binary (libmount1t64) source-version drift.
            sib_rows = [
                r.replace("2.39.3-9ubuntu6.7", "2.39.3-9ubuntu6.6") if r.startswith("libmount1t64:") else r
                for r in _dpkg_manifest_rows()
            ]
            dpkg.write_text("\n".join(sib_rows) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(
                ValueError, r"runtime dpkg source version mismatch for util-linux \(via installed libmount1t64\)"
            ):
                lsr.resolve_required_sources(
                    snap,
                    snap_notices,
                    runtime_manifest_path=rt,
                    runtime_notices_root=rt_notices,
                    dpkg_manifest_path=dpkg,
                )

            # 5. Missing package in dpkg-manifest.txt.
            miss_rows = [r for r in _dpkg_manifest_rows() if not r.startswith("tar\t")]
            dpkg.write_text("\n".join(miss_rows) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "runtime package tar .* missing or not installed"):
                lsr.resolve_required_sources(
                    snap,
                    snap_notices,
                    runtime_manifest_path=rt,
                    runtime_notices_root=rt_notices,
                    dpkg_manifest_path=dpkg,
                )

            # 6. Non-main section rejected in runtime-dpkg-manifest.txt and dpkg-manifest.txt.
            rt_univ = [
                r.replace("\tmisc", "\tuniverse/misc") if r.startswith("runtime\tca-certificates\t") else r
                for r in _runtime_manifest_rows()
            ]
            rt.write_text("\n".join(rt_univ) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "non-main section 'universe/misc'"):
                lsr.resolve_required_sources(
                    snap, snap_notices, runtime_manifest_path=rt, runtime_notices_root=rt_notices
                )

            rt.write_text("\n".join(_runtime_manifest_rows()) + "\n", encoding="utf-8")
            dpkg_univ = [
                r.replace("\tutils\t", "\tuniverse/utils\t") if r.startswith("tar\t") else r
                for r in _dpkg_manifest_rows()
            ]
            dpkg.write_text("\n".join(dpkg_univ) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "non-main section 'universe/utils'"):
                lsr.resolve_required_sources(
                    snap,
                    snap_notices,
                    runtime_manifest_path=rt,
                    runtime_notices_root=rt_notices,
                    dpkg_manifest_path=dpkg,
                )

            # 7. Partial runtime args and malformed 4-column runtime manifest rejected.
            with self.assertRaisesRegex(ValueError, "must be provided together"):
                lsr.resolve_required_sources(snap, snap_notices, runtime_manifest_path=rt)
            with self.assertRaisesRegex(ValueError, "dpkg_manifest_path requires"):
                lsr.resolve_required_sources(snap, snap_notices, dpkg_manifest_path=dpkg)
            rt.write_text("runtime\ttar\ttar\t1.35+dfsg-3ubuntu0.5\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "malformed manifest line in runtime-dpkg-manifest.txt"):
                lsr.resolve_required_sources(
                    snap, snap_notices, runtime_manifest_path=rt, runtime_notices_root=rt_notices
                )

    def test_required_copyleft_transitive_dpkg_manifest_crosscheck(self) -> None:
        copyleft_rows = (
            ("locales", "glibc", "2.39-0ubuntu8.14"),
            ("libgnutls-dane0t64", "gnutls28", "3.8.3-1.1ubuntu3.6"),
            ("libgmp10", "gmp", "2:6.3.0+dfsg-2ubuntu6.1"),
            ("libnettle8t64", "nettle", "3.9.1-2.2build1.1"),
            ("libidn2-0", "libidn2", "2.3.7-2build1.1"),
            ("libunistring5", "libunistring", "1.1-2build1.1"),
            ("libtasn1-6", "libtasn1-6", "4.19.0-3ubuntu0.24.04.2"),
            ("nftables", "nftables", "1.0.9-1ubuntu0.2"),
            ("libnftnl11", "libnftnl", "1.2.6-2build1"),
            ("libxtables12", "iptables", "1.8.10-3ubuntu2"),
            ("libmnl0", "libmnl", "1.0.5-2build1"),
            ("libnl-genl-3-200", "libnl3", "3.7.0-0.3build1.1"),
        )
        self.assertEqual({src for _, src, _ in copyleft_rows}, set(lsr.REQUIRED_COPYLEFT))
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            snap = root / "snap.txt"
            snap_notices = root / "snap-notices"
            snap_notices.mkdir()
            rt = root / "rt.txt"
            rt_notices = root / "rt-notices"
            dpkg = root / "dpkg.txt"
            snap.write_text("\n".join(_base_manifest_rows("")) + "\n", encoding="utf-8")
            rt.write_text("\n".join(_runtime_manifest_rows()) + "\n", encoding="utf-8")
            _populate_runtime_notices(rt_notices)

            base_dpkg = _dpkg_manifest_rows(include_appended_snapshot=False)
            matching = list(base_dpkg) + [
                f"{b}:amd64\t{v}\tamd64\tinstall ok installed\tlibs\t{s}\t{v}"
                for b, s, v in copyleft_rows
            ]
            dpkg.write_text("\n".join(matching) + "\n", encoding="utf-8")
            resolved, _, _ = lsr.resolve_required_sources(
                snap,
                snap_notices,
                runtime_manifest_path=rt,
                runtime_notices_root=rt_notices,
                dpkg_manifest_path=dpkg,
            )
            self.assertEqual(len(resolved), 17)

            for bin_pkg, src_pkg, ver in copyleft_rows:
                with self.subTest(drifted_src=src_pkg):
                    bad_ver = ver + ".99"
                    drifted = list(base_dpkg) + [
                        f"{bin_pkg}:amd64\t{bad_ver}\tamd64\tinstall ok installed\tlibs\t{src_pkg}\t{bad_ver}"
                    ]
                    dpkg.write_text("\n".join(drifted) + "\n", encoding="utf-8")
                    with self.assertRaisesRegex(
                        ValueError,
                        rf"runtime dpkg source version mismatch for {src_pkg} \(via installed {bin_pkg}\)",
                    ):
                        lsr.resolve_required_sources(
                            snap,
                            snap_notices,
                            runtime_manifest_path=rt,
                            runtime_notices_root=rt_notices,
                            dpkg_manifest_path=dpkg,
                        )

    def test_extra_runtime_mpl_and_non_exempt_libselinux_binary_detected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            snap = root / "snap.txt"
            snap_notices = root / "snap-notices"
            snap_notices.mkdir()
            rt = root / "rt.txt"
            rt_notices = root / "rt-notices"
            snap.write_text("\n".join(_base_manifest_rows("")) + "\n", encoding="utf-8")
            _populate_runtime_notices(rt_notices)

            (rt_notices / "libmpl1").mkdir()
            (rt_notices / "libmpl1" / "copyright").write_text("License: MPL-2.0\n", encoding="utf-8")
            (rt_notices / "selinux-utils").mkdir()
            (rt_notices / "selinux-utils" / "copyright").write_text("License: GPL-2\n", encoding="utf-8")
            rows = _runtime_manifest_rows()
            rows.append("runtime\tlibmpl1\tmpl-src\t1.2-1\t1.2-1\tlibs")
            rows.append("runtime\tselinux-utils\tlibselinux\t3.5-2ubuntu2.1\t3.5-2ubuntu2.1\tadmin")
            rt.write_text("\n".join(rows) + "\n", encoding="utf-8")

            resolved, total, extras = lsr.resolve_required_sources(
                snap, snap_notices, runtime_manifest_path=rt, runtime_notices_root=rt_notices
            )
            pkg_map = dict(resolved)
            self.assertEqual(len(resolved), 19)
            self.assertEqual(pkg_map["mpl-src"], "1.2-1")
            self.assertEqual(pkg_map["libselinux"], "3.5-2ubuntu2.1")
            self.assertEqual(total, 27)
            self.assertEqual({p for p, _ in extras}, {"mpl-src", "libselinux"})

    def test_extra_util_linux_binary_with_lgpl_is_detected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            manifest = root / "manifest.txt"
            notices = root / "notices"
            (notices / "libuuid1").mkdir(parents=True)
            (notices / "libuuid1" / "copyright").write_text("License: BSD-3-Clause\n", encoding="utf-8")
            (notices / "libblkid1").mkdir(parents=True)
            (notices / "libblkid1" / "copyright").write_text("License: LGPL-2.1-or-later\n", encoding="utf-8")
            rows = _base_manifest_rows(":amd64")
            rows.append(
                "/snapshot-binaries/lib/libblkid.so.1\tlibblkid1:amd64\tutil-linux\t"
                "2.39.3-9ubuntu6.7\t2.39.3-9ubuntu6.7\tlibs"
            )
            manifest.write_text("\n".join(rows) + "\n", encoding="utf-8")
            resolved, _, extras = lsr.resolve_required_sources(manifest, notices)
            pkgs = [pkg for pkg, _ in resolved]
            self.assertEqual(len(pkgs), 13)
            self.assertIn("util-linux", pkgs)
            self.assertEqual(extras, [("util-linux", "libblkid1")])

    def test_extra_unknown_copyleft_and_permissive_packages(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            manifest = root / "manifest.txt"
            notices = root / "notices"
            (notices / "libperm1").mkdir(parents=True)
            (notices / "libperm1" / "copyright").write_text("License: MIT\n", encoding="utf-8")
            (notices / "libextra1").mkdir(parents=True)
            (notices / "libextra1" / "copyright").write_text(
                " ".join(["Licensed", "under", "the", "GNU", "General", "Public", "License", "v2."]) + "\n",
                encoding="utf-8",
            )
            rows = _base_manifest_rows("")
            rows.append("/snapshot-binaries/lib/libperm.so.1\tlibperm1:amd64\tperm-src\t1.0-1\t1.0-1\tlibs")
            rows.append("/snapshot-binaries/lib/libextra.so.1\tlibextra1:amd64\textra-src\t2.0-1\t2.0-1\tlibs")
            manifest.write_text("\n".join(rows) + "\n", encoding="utf-8")
            resolved, _, extras = lsr.resolve_required_sources(manifest, notices)
            pkgs = dict(resolved)
            self.assertEqual(len(pkgs), 13)
            self.assertNotIn("perm-src", pkgs)
            self.assertEqual(pkgs["extra-src"], "2.0-1")
            self.assertEqual(extras, [("extra-src", "libextra1")])

    def test_missing_copyright_file_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            manifest = root / "manifest.txt"
            notices = root / "notices"
            notices.mkdir()
            rows = _base_manifest_rows("")
            rows.append("/snapshot-binaries/lib/libmystery.so.1\tlibmystery1:amd64\tmystery\t1.0-1\t1.0-1\tlibs")
            manifest.write_text("\n".join(rows) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "missing copyright file for snapshot binary package libmystery1"):
                lsr.resolve_required_sources(manifest, notices)

    def test_missing_required_and_conflicting_version_and_malformed_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            notices = root / "notices"
            notices.mkdir()
            rt = root / "rt.txt"
            rt_notices = root / "rt-notices"
            rt.write_text("\n".join(_runtime_manifest_rows()) + "\n", encoding="utf-8")
            _populate_runtime_notices(rt_notices)

            m_missing = root / "missing.txt"
            rows = [r for r in _base_manifest_rows("") if "\tglibc\t" not in r]
            m_missing.write_text("\n".join(rows) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "missing required GPL/LGPL source packages"):
                lsr.resolve_required_sources(m_missing, notices)

            m_conflict = root / "conflict.txt"
            rows_c = _base_manifest_rows("")
            rows_c.append("/snapshot-binaries/libc/libm.so.6\tlibc6\tglibc\t2.39-0ubuntu8.15\t2.39-0ubuntu8.15\tlibs")
            m_conflict.write_text("\n".join(rows_c) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "conflicting source versions for glibc"):
                lsr.resolve_required_sources(m_conflict, notices)

            m_bad = root / "bad.txt"
            m_bad.write_text("/only/two\tcols\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "malformed manifest line"):
                lsr.resolve_required_sources(m_bad, notices)
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(
                    lsr.main([
                        str(m_bad),
                        str(notices),
                        str(root / "out.tsv"),
                        "--runtime-manifest",
                        str(rt),
                        "--runtime-notices",
                        str(rt_notices),
                    ]),
                    1,
                )

    def test_verify_downloaded_sources_native_epoch_and_mismatch_rejection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            src_root = root / "src"
            req_tsv = root / "req.tsv"
            req_tsv.write_text(
                "".join(f"{k}\t{v}\n" for k, v in sorted(_EXPECTED_RUNTIME_VERSIONS.items())),
                encoding="utf-8",
            )
            for pkg, ver in _EXPECTED_RUNTIME_VERSIONS.items():
                _write_fake_dsc_pkg(
                    src_root,
                    pkg,
                    ver,
                    native=(pkg == "ca-certificates"),
                    include_asc=(pkg == "acl"),
                )

            verified = dict(lsr.verify_downloaded_sources(req_tsv, src_root))
            self.assertEqual(
                verified,
                {
                    "acl_2.3.2-1build1.1.dsc": 3,
                    "ca-certificates_20261130ubuntu0.24.04.1.dsc": 1,
                    "libcap2_2.66-5ubuntu2.4.dsc": 2,
                    "tar_1.35+dfsg-3ubuntu0.5.dsc": 2,
                    "util-linux_2.39.3-9ubuntu6.7.dsc": 2,
                },
            )
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(lsr.main(["--verify-downloads", str(req_tsv), str(src_root)]), 0)

            # Epoch mismatch in libcap2 .dsc Version header is rejected.
            _write_fake_dsc_pkg(src_root, "libcap2", "1:2.66-5ubuntu2.4", header_version="2.66-5ubuntu2.4")
            with self.assertRaisesRegex(ValueError, "Version header mismatch"):
                lsr.verify_downloaded_sources(req_tsv, src_root)
            _write_fake_dsc_pkg(src_root, "libcap2", "1:2.66-5ubuntu2.4")

            # Source header mismatch is rejected.
            _write_fake_dsc_pkg(src_root, "tar", "1.35+dfsg-3ubuntu0.5", header_source="other-tar")
            with self.assertRaisesRegex(ValueError, "Source header mismatch"):
                lsr.verify_downloaded_sources(req_tsv, src_root)
            _write_fake_dsc_pkg(src_root, "tar", "1.35+dfsg-3ubuntu0.5")

            # Same-length SHA-256 corruption is rejected.
            ca_tar = src_root / "ca-certificates" / "ca-certificates_20261130ubuntu0.24.04.1.tar.xz"
            orig = ca_tar.read_bytes()
            ca_tar.write_bytes(b"X" * len(orig))
            with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                lsr.verify_downloaded_sources(req_tsv, src_root)

            # Size mismatch is rejected.
            ca_tar.write_bytes(orig + b"!")
            with self.assertRaisesRegex(ValueError, "size mismatch"):
                lsr.verify_downloaded_sources(req_tsv, src_root)

            # Symlinked payload is rejected.
            ca_tar.unlink()
            outside = root / "outside.tar.xz"
            outside.write_bytes(orig)
            ca_tar.symlink_to(outside)
            with self.assertRaisesRegex(ValueError, "missing source file"):
                lsr.verify_downloaded_sources(req_tsv, src_root)
            ca_tar.unlink()
            ca_tar.write_bytes(orig)

            # Trailing whitespace on Checksums-Sha256: header is tolerated.
            ca_dsc = src_root / "ca-certificates" / "ca-certificates_20261130ubuntu0.24.04.1.dsc"
            ca_dsc_orig = ca_dsc.read_text(encoding="utf-8")
            ca_dsc.write_text(
                ca_dsc_orig.replace("Checksums-Sha256:\n", "Checksums-Sha256:  \t\n", 1),
                encoding="utf-8",
            )
            self.assertEqual(len(lsr.verify_downloaded_sources(req_tsv, src_root)), 5)
            ca_dsc.write_text(ca_dsc_orig, encoding="utf-8")

            # Unexpected unreferenced extra file and subdirectory in pkg_dir are rejected.
            extra_file = src_root / "acl" / "stray.tar.xz"
            extra_file.write_bytes(b"stray\n")
            with self.assertRaisesRegex(ValueError, r"unexpected unreferenced file\(s\).*stray\.tar\.xz"):
                lsr.verify_downloaded_sources(req_tsv, src_root)
            extra_file.unlink()

            extra_dir = src_root / "acl" / "unpacked"
            extra_dir.mkdir()
            with self.assertRaisesRegex(ValueError, r"unexpected unreferenced file\(s\).*unpacked"):
                lsr.verify_downloaded_sources(req_tsv, src_root)
            extra_dir.rmdir()

            # Symlinked source package directory is rejected.
            real_acl = root / "real-acl"
            (src_root / "acl").rename(real_acl)
            (src_root / "acl").symlink_to(real_acl)
            with self.assertRaisesRegex(ValueError, "source package directory must not be a symlink"):
                lsr.verify_downloaded_sources(req_tsv, src_root)

    def test_package_script_bundles_all_17_sources_and_writes_manifest(self) -> None:
        real_sha256sum = shutil.which("sha256sum")
        self.assertIsNotNone(real_sha256sum)
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            legal = root / "legal"
            for rel_dir in (
                "CRIU",
                "hibernaut",
                "THIRD_PARTY_NOTICES/go-stdlib",
                "THIRD_PARTY_NOTICES/rust-stdlib",
                "THIRD_PARTY_NOTICES/rust-crates/libc-0.2.0",
                "THIRD_PARTY_NOTICES/musl-rust-self-contained",
                "THIRD_PARTY_NOTICES/musl-ubuntu",
                "THIRD_PARTY_NOTICES/ubuntu-snapshot-binaries",
            ):
                (legal / rel_dir).mkdir(parents=True, exist_ok=True)
            _populate_runtime_notices(legal / "THIRD_PARTY_NOTICES/ubuntu-runtime")

            patch_src = _REPO_ROOT / "third_party/criu/criu-gke-hibernaut.patch"
            patch_sha = hashlib.sha256(patch_src.read_bytes()).hexdigest()
            shutil.copyfile(patch_src, legal / "CRIU/criu-gke-hibernaut.patch")
            shutil.copyfile(
                _REPO_ROOT / "third_party/ai-dynamo-snapshot/agent/plugins/inet-remap/snapshot_inet_remap.c",
                legal / "CRIU/snapshot_inet_remap.c",
            )
            (legal / "CRIU/COPYING").write_text("copying\n", encoding="utf-8")
            (legal / "CRIU/criu-src.tar.gz").write_bytes(b"fake-criu-src\n")
            (legal / "CRIU/BUILD_INSTRUCTIONS.txt").write_text(
                f"Patch: sha256={patch_sha}\nBoundary: criu swrk over Unix socketpair\n",
                encoding="utf-8",
            )
            for rel in (
                "hibernaut/LICENSE",
                "hibernaut/NOTICE",
                "hibernaut/THIRD_PARTY_NOTICES.md",
                "hibernaut/Dockerfile",
                "THIRD_PARTY_NOTICES.md",
                "THIRD_PARTY_NOTICES/go-stdlib/LICENSE",
                "THIRD_PARTY_NOTICES/rust-stdlib/COPYRIGHT",
                "THIRD_PARTY_NOTICES/rust-stdlib/LICENSE-APACHE",
                "THIRD_PARTY_NOTICES/rust-stdlib/LICENSE-MIT",
                "THIRD_PARTY_NOTICES/rust-crates/libc-0.2.0/LICENSE-MIT",
                "THIRD_PARTY_NOTICES/musl-rust-self-contained/COPYRIGHT",
                "THIRD_PARTY_NOTICES/musl-ubuntu/ubuntu-musl-dpkg.txt",
                "THIRD_PARTY_NOTICES/musl-ubuntu/musl-dev.copyright",
            ):
                (legal / rel).write_text(f"fixture:{rel}\n", encoding="utf-8")
            (legal / "snapshot-binaries-dpkg-manifest.txt").write_text(
                "\n".join(_base_manifest_rows("")) + "\n", encoding="utf-8"
            )
            (legal / "runtime-dpkg-manifest.txt").write_text(
                "\n".join(_runtime_manifest_rows("")) + "\n", encoding="utf-8"
            )
            # Mirror exact 0444 files / 0755 dirs produced by the Dockerfile runtime stage.
            for p in legal.rglob("*"):
                p.chmod(0o755 if p.is_dir() else 0o444)

            dpkg = root / "dpkg-manifest.txt"
            dpkg.write_text("\n".join(_dpkg_manifest_rows()) + "\n", encoding="utf-8")

            fake_bin = root / "bin"
            fake_bin.mkdir()
            fake_docker = fake_bin / "docker"
            fake_docker.write_text(
                "#!/usr/bin/env python3\n"
                "import hashlib, pathlib, sys\n"
                "args = sys.argv[1:]\n"
                "mounts, envs = {}, {}\n"
                "for i, a in enumerate(args):\n"
                "    if a == '-v':\n"
                "        parts = args[i + 1].split(':')\n"
                "        mounts[parts[1]] = pathlib.Path(parts[0])\n"
                "    elif a == '-e' and '=' in args[i + 1]:\n"
                "        k, v = args[i + 1].split('=', 1)\n"
                "        envs[k] = v\n"
                "out = mounts['/out']\n"
                "if '/tmp/req.tsv' in mounts:\n"
                "    for ln in mounts['/tmp/req.tsv'].read_text().splitlines():\n"
                "        if not ln.strip(): continue\n"
                "        pkg, ver = ln.split('\\t', 1)\n"
                "        vne = ver.split(':', 1)[1] if ':' in ver else ver\n"
                "        pdir = out / pkg; pdir.mkdir(parents=True, exist_ok=True)\n"
                "        if pkg == 'ca-certificates':\n"
                "            files = [(f'{pkg}_{vne}.tar.xz', f'native:{pkg}:{ver}'.encode())]\n"
                "        else:\n"
                "            up = vne.rsplit('-', 1)[0]\n"
                "            files = [(f'{pkg}_{up}.orig.tar.xz', f'orig:{pkg}'.encode()),\n"
                "                     (f'{pkg}_{vne}.debian.tar.xz', f'deb:{ver}'.encode())]\n"
                "        rows = []\n"
                "        for fn, data in files:\n"
                "            (pdir / fn).write_bytes(data)\n"
                "            rows.append(f' {hashlib.sha256(data).hexdigest()} {len(data)} {fn}')\n"
                "        dsc = '\\n'.join([f'Source: {pkg}', f'Version: {ver}', 'Checksums-Sha256:', *rows]) + '\\n'\n"
                "        (pdir / f'{pkg}_{vne}.dsc').write_text(dsc)\n"
                "elif 'SECUREJOIN_VER' in envs:\n"
                "    dest = out / f\"filepath-securejoin-{envs['SECUREJOIN_VER']}\"\n"
                "    dest.mkdir(parents=True, exist_ok=True)\n"
                "    for fn in ('go.mod', 'COPYING.md', 'LICENSE.MPL-2.0'):\n"
                "        (dest / fn).write_text(fn + '\\n')\n"
                "else:\n"
                "    sys.exit(f'unexpected fake docker args: {args}')\n",
                encoding="utf-8",
            )
            fake_docker.chmod(0o755)

            # Bypass only the pinned upstream criu-src.tar.gz checksum check;
            # delegate all other sha256sum calls (including MANIFEST.sha256) to real sha256sum.
            fake_sha = fake_bin / "sha256sum"
            fake_sha.write_text(
                "#!/usr/bin/env python3\n"
                "import os, subprocess, sys\n"
                f"REAL = {real_sha256sum!r}\n"
                "if sys.argv[1:] == ['-c', '-']:\n"
                "    data = sys.stdin.read()\n"
                "    if data.strip().endswith('/CRIU/criu-src.tar.gz'):\n"
                "        print('criu-src.tar.gz: OK'); sys.exit(0)\n"
                "    sys.exit(subprocess.run([REAL, '-c', '-'], input=data, text=True).returncode)\n"
                "os.execv(REAL, [REAL, *sys.argv[1:]])\n",
                encoding="utf-8",
            )
            fake_sha.chmod(0o755)

            out_tar = root / "hibernaut-v0.3.0-legal-and-gpl-source.tar.gz"
            img_digest = "sha256:" + "a" * 64
            env = dict(os.environ, PATH=f"{fake_bin}:{os.environ['PATH']}")
            proc = subprocess.run(
                [
                    "bash",
                    str(_RELEASE_DIR / "package-legal-and-gpl-source.sh"),
                    str(legal),
                    str(dpkg),
                    str(out_tar),
                    "0.3.0",
                    img_digest,
                ],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stdout + "\n" + proc.stderr)
            self.assertTrue(out_tar.is_file())
            self.assertLess(out_tar.stat().st_size, 1_900_000_000)

            with tarfile.open(out_tar, "r:gz") as tf:
                names = set(tf.getnames())
                manifest_f = tf.extractfile("./MANIFEST.txt")
                sha_f = tf.extractfile("./MANIFEST.sha256")
                assert manifest_f is not None and sha_f is not None
                manifest_txt = manifest_f.read().decode("utf-8")
                manifest_sha = sha_f.read().decode("utf-8")

            self.assertIn("./legal/runtime-dpkg-manifest.txt", names)
            self.assertIn(
                "./ubuntu-source-packages/ca-certificates/ca-certificates_20261130ubuntu0.24.04.1.tar.xz",
                names,
            )
            self.assertIn("./ubuntu-source-packages/acl/acl_2.3.2-1build1.1.dsc", names)
            self.assertIn("./ubuntu-source-packages/libcap2/libcap2_2.66-5ubuntu2.4.dsc", names)
            self.assertIn("./ubuntu-source-packages/tar/tar_1.35+dfsg-3ubuntu0.5.dsc", names)
            self.assertIn("./ubuntu-source-packages/util-linux/util-linux_2.39.3-9ubuntu6.7.dsc", names)
            self.assertIn(f"CRIU patch SHA-256: {patch_sha}", manifest_txt)
            self.assertIn(
                "Ubuntu 24.04 source packages bundled: 17 "
                "(12 /snapshot-binaries GPL/LGPL + 5 noble/main runtime apt + 0 extra)",
                manifest_txt,
            )
            self.assertIn("distinct from Rust self-contained musl 1.2.5", manifest_txt)
            for pkg, ver in _EXPECTED_RUNTIME_VERSIONS.items():
                self.assertIn(f"  - {pkg}={ver}\n", manifest_txt)
                vne = ver.split(":", 1)[1] if ":" in ver else ver
                self.assertIn(f"  ubuntu-source-packages/{pkg}/{pkg}_{vne}.dsc\n", manifest_sha)


if __name__ == "__main__":
    unittest.main()
