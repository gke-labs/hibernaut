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
"""Unit tests for hack/release/legal_source_resolver.py."""

from __future__ import annotations

import pathlib
import sys
import tempfile
import unittest

_RELEASE_DIR = pathlib.Path(__file__).resolve().parent
if str(_RELEASE_DIR) not in sys.path:
    sys.path.insert(0, str(_RELEASE_DIR))

import legal_source_resolver as lsr  # pylint: disable=wrong-import-position


def _base_manifest_rows(arch_suffix: str = ":amd64") -> list[str]:
    rows = [
        "# path\tbinary_package\tsource_package\tsource_version\tbinary_version\tsection",
        "# /snapshot-binaries/criu is built from patched upstream CRIU source",
    ]
    required_pairs = [
        ("libc/ld-linux-x86-64.so.2", "libc6", "glibc", "2.39-0ubuntu8.13"),
        ("libc/libc.so.6", "libc6", "glibc", "2.39-0ubuntu8.13"),
        ("lib/libgnutls.so.30", "libgnutls30t64", "gnutls28", "3.8.3-1.1ubuntu3.3"),
        ("lib/libgmp.so.10", "libgmp10", "gmp", "2:6.3.0+dfsg-2ubuntu6.1"),
        ("lib/libnettle.so.8", "libnettle8t64", "nettle", "3.9.1-2.2build1.1"),
        ("lib/libidn2.so.0", "libidn2-0", "libidn2", "2.3.7-2build1.1"),
        ("lib/libunistring.so.5", "libunistring5", "libunistring", "1.1-2build1.1"),
        ("lib/libtasn1.so.6", "libtasn1-6", "libtasn1-6", "4.19.0-3build1"),
        ("lib/libnftables.so.1", "libnftables1", "nftables", "1.0.9-1build1"),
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
        ("lib/libp11-kit.so.0", "libp11-kit0", "p11-kit", "0.25.3-4ubuntu2"),
        ("lib/libprotobuf-c.so.1", "libprotobuf-c1", "protobuf-c", "1.4.1-1ubuntu4"),
        ("lib/libuuid.so.1", "libuuid1", "util-linux", "2.39.3-9ubuntu6.2"),
    ]
    for path, bin_pkg, src_pkg, ver in required_pairs + permissive_pairs:
        rows.append(f"/snapshot-binaries/{path}\t{bin_pkg}{arch_suffix}\t{src_pkg}\t{ver}\t{ver}\tlibs")
    return rows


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

            # Also verify CLI output TSV.
            out_tsv = root / "req.tsv"
            self.assertEqual(lsr.main([str(manifest), str(notices), str(out_tsv)]), 0)
            tsv_lines = out_tsv.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(tsv_lines), 12)
            self.assertIn("gmp\t2:6.3.0+dfsg-2ubuntu6.1", tsv_lines)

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
            rows.append("/snapshot-binaries/lib/libblkid.so.1\tlibblkid1:amd64\tutil-linux\t2.39.3-9ubuntu6.2\t2.39.3-9ubuntu6.2\tlibs")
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

            m_missing = root / "missing.txt"
            rows = [r for r in _base_manifest_rows("") if "\tglibc\t" not in r]
            m_missing.write_text("\n".join(rows) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "missing required GPL/LGPL source packages"):
                lsr.resolve_required_sources(m_missing, notices)

            m_conflict = root / "conflict.txt"
            rows_c = _base_manifest_rows("")
            rows_c.append("/snapshot-binaries/libc/libm.so.6\tlibc6\tglibc\t2.39-0ubuntu8.14\t2.39-0ubuntu8.14\tlibs")
            m_conflict.write_text("\n".join(rows_c) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "conflicting source versions for glibc"):
                lsr.resolve_required_sources(m_conflict, notices)

            m_bad = root / "bad.txt"
            m_bad.write_text("/only/two\tcols\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "malformed manifest line"):
                lsr.resolve_required_sources(m_bad, notices)
            self.assertEqual(lsr.main([str(m_bad), str(notices), str(root / "out.tsv")]), 1)


if __name__ == "__main__":
    unittest.main()
