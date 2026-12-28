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
"""Resolves and verifies required Ubuntu 24.04 source packages for bundling.

Reads /legal/snapshot-binaries-dpkg-manifest.txt and
/legal/runtime-dpkg-manifest.txt, normalizes multi-arch qualified binary
package names (such as libuuid1:amd64 -> libuuid1), verifies the 12 required
GPL/LGPL source packages backing /snapshot-binaries/{libc,lib} plus the 5
required unmodified Ubuntu noble/main runtime apt source packages
(ca-certificates, acl, libcap2, tar, util-linux), checks exact version
consistency across manifests (and optionally against the runtime image's
dpkg-manifest.txt), and inspects copyright files for any additional
non-allowlisted packages to detect extra copyleft/MPL references dynamically.

Also verifies downloaded Ubuntu source package directories (.dsc Source/Version
headers including epochs, plus every Checksums-Sha256 file size and digest).
"""

from __future__ import annotations

import argparse
import hashlib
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

# Unmodified Ubuntu 24.04 noble/main runtime apt source packages bundled
# alongside the 12 /snapshot-binaries GPL/LGPL source packages (17 total).
REQUIRED_RUNTIME_SOURCES: frozenset[str] = frozenset(
    {
        "acl",
        "ca-certificates",
        "libcap2",
        "tar",
        "util-linux",
    }
)

# Expected runtime binary package(s) that must be present in
# /legal/runtime-dpkg-manifest.txt for each required runtime source package.
REQUIRED_RUNTIME_BINARIES: dict[str, frozenset[str]] = {
    "acl": frozenset({"libacl1"}),
    "ca-certificates": frozenset({"ca-certificates"}),
    "libcap2": frozenset({"libcap2"}),
    "tar": frozenset({"tar"}),
    "util-linux": frozenset({"libuuid1", "util-linux"}),
}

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

# Explicitly installed runtime apt source packages verified permissive-only.
# libprotobuf32t64 (BSD-3-Clause) and libselinux1 (Public Domain) are pinned to
# their library binary names because their Debian copyright files also mention
# GPL stanzas for debian/* packaging, m4/ax_pthread.m4, or utils/avcstat.c.
VERIFIED_RUNTIME_PERMISSIVE_ONLY: dict[str, frozenset[str] | None] = {
    "libbsd": None,
    "libnet": None,
    "libselinux": frozenset({"libselinux1"}),
    "protobuf": frozenset({"libprotobuf32t64"}),
    "protobuf-c": None,
}

COPYLEFT_RE = re.compile(
    r"\b(?:L?A?GPL|GNU\s+(?:General|Lesser|Affero)\s+Public\s+License"
    r"|MPL|Mozilla\s+Public\s+License)\b",
    flags=re.IGNORECASE,
)
_DEB_PKG_RE = re.compile(r"^[a-z0-9][a-z0-9+.-]+$")
_DEB_VER_RE = re.compile(r"^(?:[0-9]+:)?[0-9A-Za-z.+:~-]+$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")

# (source_package, source_version, binary_version, section)
BinRecord = tuple[str, str, str, str]


def normalize_binary_package(raw_name: str) -> str:
    """Strips an optional Debian multi-arch suffix (for example :amd64)."""
    return raw_name.strip().split(":", 1)[0].strip()


def _validate_pkg_and_ver(src_pkg: str, src_ver: str, *, context: str) -> None:
    if not _DEB_PKG_RE.fullmatch(src_pkg):
        raise ValueError(f"ERROR: invalid Debian source package name {src_pkg!r} in {context}")
    if not _DEB_VER_RE.fullmatch(src_ver):
        raise ValueError(f"ERROR: invalid Debian source version {src_ver!r} for {src_pkg} in {context}")


def _require_main_section(section: str, *, src_pkg: str, bin_pkg: str, context: str) -> None:
    if not section:
        raise ValueError(
            f"ERROR: missing dpkg section for runtime package {bin_pkg} (source {src_pkg}) in {context}"
        )
    if "/" in section:
        component, sub = section.split("/", 1)
        if component != "main" or not sub:
            raise ValueError(
                f"ERROR: runtime package {bin_pkg} (source {src_pkg}) in {context} "
                f"has non-main section {section!r} (expected Ubuntu noble/main)"
            )


def _parse_manifest(
    manifest_path: pathlib.Path,
    *,
    label: str,
    require_full_columns: bool = False,
) -> tuple[dict[str, str], dict[str, set[str]], dict[str, BinRecord]]:
    """Parses a 6-column legal dpkg manifest (or >=4 columns for snapshot manifests)."""
    src_versions: dict[str, str] = {}
    src_bins: dict[str, set[str]] = {}
    bin_records: dict[str, BinRecord] = {}
    for raw_line in manifest_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split("\t")
        if require_full_columns:
            if len(parts) != 6:
                raise ValueError(f"ERROR: malformed manifest line in {label}: {raw_line!r}")
        elif len(parts) < 4:
            raise ValueError(f"ERROR: malformed manifest line: {raw_line!r}")
        entry_path = parts[0].strip()
        bin_pkg = normalize_binary_package(parts[1])
        src_pkg = parts[2].strip()
        src_ver = parts[3].strip()
        bin_ver = parts[4].strip() if len(parts) >= 5 else ""
        section = parts[5].strip() if len(parts) >= 6 else ""
        if not entry_path or not bin_pkg or not src_pkg or not src_ver:
            raise ValueError(f"ERROR: incomplete manifest line: {raw_line!r}")
        if require_full_columns and (not bin_ver or not section):
            raise ValueError(f"ERROR: incomplete manifest line in {label}: {raw_line!r}")
        _validate_pkg_and_ver(src_pkg, src_ver, context=label)
        if src_pkg in src_versions and src_versions[src_pkg] != src_ver:
            raise ValueError(
                f"ERROR: conflicting source versions for {src_pkg}: {src_versions[src_pkg]} vs {src_ver}"
            )
        rec: BinRecord = (src_pkg, src_ver, bin_ver, section)
        prev_rec = bin_records.get(bin_pkg)
        if prev_rec is not None and prev_rec[:3] != rec[:3]:
            raise ValueError(
                f"ERROR: conflicting records for binary package {bin_pkg} in {label}: "
                f"{prev_rec[:3]} vs {rec[:3]}"
            )
        src_versions[src_pkg] = src_ver
        src_bins.setdefault(src_pkg, set()).add(bin_pkg)
        bin_records[bin_pkg] = rec
    return src_versions, src_bins, bin_records


def _scan_extra_copyleft(
    src_bins: dict[str, set[str]],
    notices_root: pathlib.Path,
    *,
    already_required: set[str],
    permissive_only: dict[str, frozenset[str] | None],
    pkg_kind: str,
) -> list[tuple[str, str]]:
    extras: list[tuple[str, str]] = []
    for src_pkg, bins in sorted(src_bins.items()):
        if src_pkg in already_required:
            continue
        if src_pkg in permissive_only:
            allowed_bins = permissive_only[src_pkg]
            if allowed_bins is None or bins.issubset(allowed_bins):
                continue
        for bin_pkg in sorted(bins):
            cfile = notices_root / bin_pkg / "copyright"
            if not cfile.is_file():
                raise ValueError(
                    f"ERROR: missing copyright file for {pkg_kind} package {bin_pkg}: {cfile}"
                )
            ctext = cfile.read_text(encoding="utf-8", errors="replace")
            if COPYLEFT_RE.search(ctext):
                extras.append((src_pkg, bin_pkg))
                break
    return extras


def verify_runtime_against_dpkg_manifest(
    runtime_bin_records: dict[str, BinRecord],
    runtime_src_versions: dict[str, str],
    dpkg_manifest_path: pathlib.Path,
) -> None:
    """Cross-checks runtime-dpkg-manifest.txt against the 7-column dpkg-manifest.txt."""
    installed_bins: dict[str, BinRecord] = {}
    for raw_line in dpkg_manifest_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("# --- ") or line.startswith("# path\t"):
            # Stop before the appended 6-column /snapshot-binaries mapping.
            break
        if line.startswith("#"):
            continue
        parts = line.split("\t")
        if len(parts) != 7:
            raise ValueError(f"ERROR: malformed dpkg-manifest.txt line: {raw_line!r}")
        bin_pkg = normalize_binary_package(parts[0])
        bin_ver = parts[1].strip()
        arch = parts[2].strip()
        status = parts[3].strip()
        section = parts[4].strip()
        src_pkg = parts[5].strip()
        src_ver = parts[6].strip()
        if not all((bin_pkg, bin_ver, arch, status, section, src_pkg, src_ver)):
            raise ValueError(f"ERROR: incomplete dpkg-manifest.txt line: {raw_line!r}")
        if status != "install ok installed":
            continue
        _validate_pkg_and_ver(src_pkg, src_ver, context="dpkg-manifest.txt")
        rec: BinRecord = (src_pkg, src_ver, bin_ver, section)
        prev = installed_bins.get(bin_pkg)
        if prev is not None and prev[:3] != rec[:3]:
            raise ValueError(
                f"ERROR: conflicting installed dpkg-manifest.txt entries for {bin_pkg}: "
                f"{prev[:3]} vs {rec[:3]}"
            )
        installed_bins[bin_pkg] = rec

    if not installed_bins:
        raise ValueError("ERROR: dpkg-manifest.txt contains no installed package rows")

    for bin_pkg, (rt_src, rt_src_ver, rt_bin_ver, _rt_sec) in sorted(runtime_bin_records.items()):
        dpkg_rec = installed_bins.get(bin_pkg)
        if dpkg_rec is None:
            raise ValueError(
                f"ERROR: runtime package {bin_pkg} (source {rt_src}={rt_src_ver}) "
                "is missing or not installed in dpkg-manifest.txt"
            )
        dpkg_src, dpkg_src_ver, dpkg_bin_ver, dpkg_sec = dpkg_rec
        if dpkg_src != rt_src or dpkg_src_ver != rt_src_ver or dpkg_bin_ver != rt_bin_ver:
            raise ValueError(
                f"ERROR: runtime dpkg version mismatch for {bin_pkg}: "
                f"runtime-dpkg-manifest.txt has {rt_bin_ver} (source {rt_src}={rt_src_ver}), "
                f"dpkg-manifest.txt has {dpkg_bin_ver} (source {dpkg_src}={dpkg_src_ver})"
            )
        if rt_src in REQUIRED_RUNTIME_SOURCES:
            _require_main_section(
                dpkg_sec, src_pkg=rt_src, bin_pkg=bin_pkg, context="dpkg-manifest.txt"
            )

    # Also reject any sibling installed binary (for example libmount1t64 from
    # util-linux) or installed REQUIRED_COPYLEFT transitive source whose source
    # version drifts from the expected bundled source version.
    for bin_pkg, (dpkg_src, dpkg_src_ver, _dpkg_bin_ver, _dpkg_sec) in sorted(installed_bins.items()):
        expected_src_ver = runtime_src_versions.get(dpkg_src)
        if expected_src_ver is not None and dpkg_src_ver != expected_src_ver:
            raise ValueError(
                f"ERROR: runtime dpkg source version mismatch for {dpkg_src} "
                f"(via installed {bin_pkg}): expected {expected_src_ver}, got {dpkg_src_ver}"
            )


def resolve_required_sources(
    manifest_path: pathlib.Path,
    notices_root: pathlib.Path,
    *,
    runtime_manifest_path: pathlib.Path | None = None,
    runtime_notices_root: pathlib.Path | None = None,
    dpkg_manifest_path: pathlib.Path | None = None,
) -> tuple[list[tuple[str, str]], int, list[tuple[str, str]]]:
    """Returns (sorted (src_pkg, src_ver) list, total_src_count, extras_detected).

    When runtime_manifest_path and runtime_notices_root are provided (always
    required by the CLI), also requires the 5 Ubuntu noble/main runtime apt
    source packages in REQUIRED_RUNTIME_SOURCES, verifies exact source-version
    alignment against snapshot-binaries-dpkg-manifest.txt (and dpkg-manifest.txt
    when given), and dynamically scans non-allowlisted runtime packages.
    """
    if (runtime_manifest_path is None) != (runtime_notices_root is None):
        raise ValueError(
            "ERROR: runtime_manifest_path and runtime_notices_root must be provided together"
        )
    if dpkg_manifest_path is not None and runtime_manifest_path is None:
        raise ValueError(
            "ERROR: dpkg_manifest_path requires runtime_manifest_path and runtime_notices_root"
        )

    snap_versions, snap_bins, _ = _parse_manifest(
        manifest_path, label="snapshot-binaries-dpkg-manifest.txt"
    )
    missing_required = sorted(REQUIRED_COPYLEFT - set(snap_versions))
    if missing_required:
        raise ValueError(
            "ERROR: snapshot-binaries-dpkg-manifest.txt is missing required "
            f"GPL/LGPL source packages: {missing_required}"
        )

    all_versions = dict(snap_versions)
    to_download: set[str] = set(REQUIRED_COPYLEFT)
    extras_detected = _scan_extra_copyleft(
        snap_bins,
        notices_root,
        already_required=to_download,
        permissive_only=VERIFIED_PERMISSIVE_ONLY,
        pkg_kind="snapshot binary",
    )
    for src_pkg, _ in extras_detected:
        to_download.add(src_pkg)

    if runtime_manifest_path is not None and runtime_notices_root is not None:
        rt_versions, rt_bins, rt_records = _parse_manifest(
            runtime_manifest_path,
            label="runtime-dpkg-manifest.txt",
            require_full_columns=True,
        )
        missing_runtime = sorted(REQUIRED_RUNTIME_SOURCES - set(rt_versions))
        if missing_runtime:
            raise ValueError(
                "ERROR: runtime-dpkg-manifest.txt is missing required "
                f"Ubuntu noble/main runtime source packages: {missing_runtime}"
            )
        for src_pkg in sorted(REQUIRED_RUNTIME_SOURCES):
            missing_bins = sorted(REQUIRED_RUNTIME_BINARIES[src_pkg] - rt_bins[src_pkg])
            if missing_bins:
                raise ValueError(
                    f"ERROR: runtime-dpkg-manifest.txt is missing expected binary package(s) "
                    f"{missing_bins} for runtime source package {src_pkg}"
                )
            for bin_pkg in sorted(rt_bins[src_pkg]):
                _require_main_section(
                    rt_records[bin_pkg][3],
                    src_pkg=src_pkg,
                    bin_pkg=bin_pkg,
                    context="runtime-dpkg-manifest.txt",
                )
                cfile = runtime_notices_root / bin_pkg / "copyright"
                if not cfile.is_file():
                    raise ValueError(
                        f"ERROR: missing copyright file for runtime binary package {bin_pkg}: {cfile}"
                    )

        for src_pkg in sorted(set(snap_versions) & set(rt_versions)):
            if snap_versions[src_pkg] != rt_versions[src_pkg]:
                raise ValueError(
                    f"ERROR: conflicting source versions for {src_pkg} between "
                    f"snapshot-binaries-dpkg-manifest.txt ({snap_versions[src_pkg]}) "
                    f"and runtime-dpkg-manifest.txt ({rt_versions[src_pkg]})"
                )

        if dpkg_manifest_path is not None:
            expected_src_versions = {
                src_pkg: snap_versions[src_pkg] for src_pkg in REQUIRED_COPYLEFT
            }
            expected_src_versions.update(rt_versions)
            verify_runtime_against_dpkg_manifest(
                rt_records, expected_src_versions, dpkg_manifest_path
            )

        all_versions.update(rt_versions)
        to_download.update(REQUIRED_RUNTIME_SOURCES)
        rt_extras = _scan_extra_copyleft(
            rt_bins,
            runtime_notices_root,
            already_required=to_download,
            permissive_only=VERIFIED_RUNTIME_PERMISSIVE_ONLY,
            pkg_kind="runtime binary",
        )
        for src_pkg, bin_pkg in rt_extras:
            extras_detected.append((src_pkg, bin_pkg))
            to_download.add(src_pkg)

    resolved = [(pkg, all_versions[pkg]) for pkg in sorted(to_download)]
    return resolved, len(all_versions), extras_detected


def _sha256_file(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_downloaded_sources(
    req_tsv_path: pathlib.Path,
    src_root: pathlib.Path,
) -> list[tuple[str, int]]:
    """Verifies downloaded .dsc headers and Checksums-Sha256 payloads for req_tsv_path."""
    seen: set[str] = set()
    verified: list[tuple[str, int]] = []
    for raw in req_tsv_path.read_text(encoding="utf-8").splitlines():
        if not raw.strip():
            continue
        parts = raw.split("\t")
        if len(parts) != 2:
            raise ValueError(f"ERROR: malformed required-sources TSV line: {raw!r}")
        srcpkg, srcver = parts[0].strip(), parts[1].strip()
        _validate_pkg_and_ver(srcpkg, srcver, context=str(req_tsv_path))
        if srcpkg in seen:
            raise ValueError(f"ERROR: duplicate source package {srcpkg!r} in {req_tsv_path}")
        seen.add(srcpkg)

        ver_no_epoch = srcver.split(":", 1)[1] if ":" in srcver else srcver
        pkg_dir = src_root / srcpkg
        if pkg_dir.is_symlink():
            raise ValueError(f"ERROR: source package directory must not be a symlink: {pkg_dir}")
        dsc_path = pkg_dir / f"{srcpkg}_{ver_no_epoch}.dsc"
        if not dsc_path.is_file() or dsc_path.is_symlink():
            found = sorted(p.name for p in pkg_dir.iterdir()) if pkg_dir.is_dir() else []
            raise ValueError(
                f"ERROR: expected {dsc_path.name} for {srcpkg}={srcver}, found {found}"
            )

        dsc_source: str | None = None
        dsc_version: str | None = None
        in_sha256 = False
        saw_sha256 = False
        referenced: list[tuple[str, int, str]] = []
        for line in dsc_path.read_text(encoding="utf-8", errors="replace").splitlines():
            if line == "-----BEGIN PGP SIGNATURE-----":
                break
            if in_sha256:
                if line.startswith(" "):
                    cparts = line.strip().split()
                    if len(cparts) != 3:
                        raise ValueError(
                            f"ERROR: malformed Checksums-Sha256 line in {dsc_path}: {line!r}"
                        )
                    sha_hex, size_str, fname = cparts
                    if not _SHA256_RE.fullmatch(sha_hex):
                        raise ValueError(
                            f"ERROR: invalid SHA-256 digest {sha_hex!r} in {dsc_path}"
                        )
                    if not (size_str.isascii() and size_str.isdigit()):
                        raise ValueError(
                            f"ERROR: invalid file size {size_str!r} in {dsc_path}"
                        )
                    referenced.append((sha_hex, int(size_str), fname))
                    continue
                in_sha256 = False
            if line.rstrip() == "Checksums-Sha256:":
                if saw_sha256:
                    raise ValueError(f"ERROR: duplicate Checksums-Sha256 block in {dsc_path}")
                saw_sha256 = True
                in_sha256 = True
            elif line.startswith("Source:"):
                if dsc_source is not None:
                    raise ValueError(f"ERROR: duplicate Source header in {dsc_path}")
                dsc_source = line.split(":", 1)[1].strip()
            elif line.startswith("Version:"):
                if dsc_version is not None:
                    raise ValueError(f"ERROR: duplicate Version header in {dsc_path}")
                dsc_version = line.split(":", 1)[1].strip()

        if dsc_source != srcpkg:
            raise ValueError(
                f"ERROR: {dsc_path.name} Source header mismatch: expected {srcpkg!r}, got {dsc_source!r}"
            )
        if dsc_version != srcver:
            raise ValueError(
                f"ERROR: {dsc_path.name} Version header mismatch: expected {srcver!r}, got {dsc_version!r}"
            )
        if not referenced:
            raise ValueError(f"ERROR: {dsc_path} contained no Checksums-Sha256 entries")

        for expected_sha, expected_size, fname in referenced:
            if "/" in fname or "\\" in fname or fname in {".", ".."}:
                raise ValueError(f"ERROR: unsafe filename {fname!r} in {dsc_path}")
            fpath = pkg_dir / fname
            if not fpath.is_file() or fpath.is_symlink():
                raise ValueError(
                    f"ERROR: missing source file {fpath} referenced by {dsc_path.name}"
                )
            actual_size = fpath.stat().st_size
            if actual_size != expected_size:
                raise ValueError(
                    f"ERROR: size mismatch for {fpath}: expected {expected_size}, got {actual_size}"
                )
            actual_sha = _sha256_file(fpath)
            if actual_sha != expected_sha:
                raise ValueError(
                    f"ERROR: SHA-256 mismatch for {fpath}: expected {expected_sha}, got {actual_sha}"
                )
        expected_names = {dsc_path.name, *(fname for _, _, fname in referenced)}
        extra_entries = sorted(p.name for p in pkg_dir.iterdir() if p.name not in expected_names)
        if extra_entries:
            raise ValueError(
                f"ERROR: unexpected unreferenced file(s) in {pkg_dir}: {extra_entries}"
            )
        verified.append((dsc_path.name, len(referenced)))

    if not verified:
        raise ValueError(f"ERROR: required-sources TSV is empty: {req_tsv_path}")
    return verified


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if args and args[0] == "--verify-downloads":
        if len(args) != 3:
            print(
                "Usage: legal_source_resolver.py --verify-downloads <required-tsv> <source-root>",
                file=sys.stderr,
            )
            return 2
        try:
            verified = verify_downloaded_sources(pathlib.Path(args[1]), pathlib.Path(args[2]))
        except (OSError, ValueError) as exc:
            print(str(exc), file=sys.stderr)
            return 1
        for dsc_name, count in verified:
            print(f"Verified {dsc_name} ({count} referenced files)")
        return 0

    parser = argparse.ArgumentParser(
        prog="legal_source_resolver.py",
        description="Resolve required Ubuntu 24.04 source packages to bundle.",
    )
    parser.add_argument("manifest_txt", type=pathlib.Path)
    parser.add_argument("notices_root", type=pathlib.Path)
    parser.add_argument("output_tsv", type=pathlib.Path)
    parser.add_argument("--runtime-manifest", type=pathlib.Path, required=True)
    parser.add_argument("--runtime-notices", type=pathlib.Path, required=True)
    parser.add_argument("--dpkg-manifest", type=pathlib.Path, default=None)
    try:
        parsed = parser.parse_args(args)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    try:
        resolved, total_src, extras = resolve_required_sources(
            parsed.manifest_txt,
            parsed.notices_root,
            runtime_manifest_path=parsed.runtime_manifest,
            runtime_notices_root=parsed.runtime_notices,
            dpkg_manifest_path=parsed.dpkg_manifest,
        )
    except (OSError, ValueError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    for src_pkg, bin_pkg in extras:
        print(
            f"Detected additional copyleft/MPL-referenced source package: {src_pkg} (via {bin_pkg})",
            file=sys.stderr,
        )
    lines = [f"{pkg}\t{ver}\n" for pkg, ver in resolved]
    parsed.output_tsv.write_text("".join(lines), encoding="utf-8")
    extra_count = len(lines) - len(REQUIRED_COPYLEFT | REQUIRED_RUNTIME_SOURCES)
    print(
        f"Resolved {len(lines)} Ubuntu 24.04 source packages to bundle "
        f"({len(REQUIRED_COPYLEFT)} /snapshot-binaries GPL/LGPL + "
        f"{len(REQUIRED_RUNTIME_SOURCES)} noble/main runtime apt + "
        f"{extra_count} extra, from {total_src} total source packages)."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
