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
"""Resolves required Ubuntu 24.04 GPL/LGPL source packages for /snapshot-binaries.

Reads /legal/snapshot-binaries-dpkg-manifest.txt, normalizes multi-arch
qualified binary package names (such as libuuid1:amd64 -> libuuid1), verifies
the 12 required copyleft source packages are present, and inspects copyright
files for any additional non-allowlisted packages to detect extra copyleft
references dynamically.
"""

from __future__ import annotations

import pathlib
import re
import sys

REQUIRED_COPYLEFT: frozenset[str] = frozenset(
    {
        "glibc",
        "gnutls28",
        "gmp",
        "nettle",
        "libidn2",
        "libunistring",
        "libtasn1-6",
        "nftables",
        "libnftnl",
        "iptables",
        "libmnl",
        "libnl3",
    }
)

# Source packages whose copied binaries under /snapshot-binaries/{libc,lib} are
# verified permissive-only. A set restricts the exemption strictly to those
# normalized binary package names; None exempts all binaries from that source.
VERIFIED_PERMISSIVE_ONLY: dict[str, frozenset[str] | None] = {
    "libbsd": None,
    "libffi": None,
    "jansson": None,
    "libmd": None,
    "libnet": None,
    "p11-kit": None,
    "protobuf-c": None,
    "util-linux": frozenset({"libuuid1"}),
}

COPYLEFT_RE = re.compile(
    r"\b(?:L?A?GPL|GNU\s+(?:General|Lesser|Affero)\s+Public\s+License)\b",
    flags=re.IGNORECASE,
)


def normalize_binary_package(raw_name: str) -> str:
    """Strips an optional Debian multi-arch suffix (for example :amd64)."""
    return raw_name.strip().split(":", 1)[0].strip()


def resolve_required_sources(
    manifest_path: pathlib.Path,
    notices_root: pathlib.Path,
) -> tuple[list[tuple[str, str]], int, list[tuple[str, str]]]:
    """Returns (sorted (src_pkg, src_ver) list, total_src_count, extras_detected)."""
    src_versions: dict[str, str] = {}
    src_bins: dict[str, set[str]] = {}
    for raw_line in manifest_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split("\t")
        if len(parts) < 4:
            raise ValueError(f"ERROR: malformed manifest line: {raw_line!r}")
        bin_pkg = normalize_binary_package(parts[1])
        src_pkg = parts[2].strip()
        src_ver = parts[3].strip()
        if not bin_pkg or not src_pkg or not src_ver:
            raise ValueError(f"ERROR: incomplete manifest line: {raw_line!r}")
        if src_pkg in src_versions and src_versions[src_pkg] != src_ver:
            raise ValueError(
                f"ERROR: conflicting source versions for {src_pkg}: {src_versions[src_pkg]} vs {src_ver}"
            )
        src_versions[src_pkg] = src_ver
        src_bins.setdefault(src_pkg, set()).add(bin_pkg)

    missing_required = sorted(REQUIRED_COPYLEFT - set(src_versions))
    if missing_required:
        raise ValueError(
            "ERROR: snapshot-binaries-dpkg-manifest.txt is missing required "
            f"GPL/LGPL source packages: {missing_required}"
        )

    to_download: set[str] = set(REQUIRED_COPYLEFT)
    extras_detected: list[tuple[str, str]] = []
    for src_pkg, bins in sorted(src_bins.items()):
        if src_pkg in REQUIRED_COPYLEFT:
            continue
        if src_pkg in VERIFIED_PERMISSIVE_ONLY:
            allowed_bins = VERIFIED_PERMISSIVE_ONLY[src_pkg]
            if allowed_bins is None:
                continue
            if bins.issubset(allowed_bins):
                continue
        for bin_pkg in sorted(bins):
            cfile = notices_root / bin_pkg / "copyright"
            if not cfile.is_file():
                raise ValueError(
                    f"ERROR: missing copyright file for snapshot binary package {bin_pkg}: {cfile}"
                )
            ctext = cfile.read_text(encoding="utf-8", errors="replace")
            if COPYLEFT_RE.search(ctext):
                extras_detected.append((src_pkg, bin_pkg))
                to_download.add(src_pkg)
                break

    resolved = [(pkg, src_versions[pkg]) for pkg in sorted(to_download)]
    return resolved, len(src_versions), extras_detected


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 3:
        print(
            "Usage: legal_source_resolver.py <manifest-txt> <notices-root> <output-tsv>",
            file=sys.stderr,
        )
        return 2
    manifest_path = pathlib.Path(args[0])
    notices_root = pathlib.Path(args[1])
    out_path = pathlib.Path(args[2])
    try:
        resolved, total_src, extras = resolve_required_sources(manifest_path, notices_root)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    for src_pkg, bin_pkg in extras:
        print(
            f"Detected additional copyleft-referenced source package in /snapshot-binaries: {src_pkg} (via {bin_pkg})",
            file=sys.stderr,
        )
    lines = [f"{pkg}\t{ver}\n" for pkg, ver in resolved]
    out_path.write_text("".join(lines), encoding="utf-8")
    print(
        f"Resolved {len(lines)} Ubuntu 24.04 GPL/LGPL source packages to bundle "
        f"(from {total_src} total source packages)."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
