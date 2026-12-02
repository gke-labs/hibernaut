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
"""Enforces a strict skip budget on `go test -json` event streams.

Allows only documented environment-gated skips (privileged Linux namespaces,
root capabilities, unprivileged user/mount/PID namespace restrictions, external
SNAP16 fixture, character device creation permissions, insufficient local/tmpfs
disk space, or GCC 15+ musttail host compiler requirements on runners without
GCC 15) and fails hard on any test failure, missing Helm binary skip, or
unknown skip.
"""

from __future__ import annotations

import json
import pathlib
import re
import sys

FORBIDDEN_SKIP_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"helm binary not found", re.IGNORECASE), "helm binary missing (must be installed in CI/test env)"),
]

ALLOWED_SKIP_PATTERNS: list[re.Pattern[str]] = [
    re.compile(r"SNAPSHOT_PRIVILEGED_TESTS", re.IGNORECASE),
    re.compile(r"privileged Linux environment", re.IGNORECASE),
    re.compile(r"requires root", re.IGNORECASE),
    re.compile(
        r"unprivileged (?:userns|namespaces|user\+mount ns)|CLONE_NEWUSER"
        r"|user(?:/PID)? namespace|mount namespace setup unsupported"
        r"|PID namespace unavailable|operation not permitted",
        re.IGNORECASE,
    ),
    re.compile(r"SNAP16_FIXTURE_DIR", re.IGNORECASE),
    re.compile(r"create a test character device|character device", re.IGNORECASE),
    re.compile(
        r"insufficient .*disk space|no space left on device|disk space"
        r"|due to (?:tmpfs )?space constraint|MiB free in temp dir",
        re.IGNORECASE,
    ),
    re.compile(r"GCC 15\+ with musttail support is required", re.IGNORECASE),
]


def check_streams(paths: list[str]) -> int:
    if not paths:
        print("Usage: check-go-test-skips.py <go-test-json-file> [...]", file=sys.stderr)
        return 2

    total_top_pass = 0
    total_sub_pass = 0
    total_skips = 0
    errors: list[str] = []
    allowed_skips: list[str] = []

    for raw_path in paths:
        p = pathlib.Path(raw_path)
        if not p.is_file():
            errors.append(f"{raw_path}: file not found")
            continue

        outputs: dict[tuple[str, str], list[str]] = {}
        pkg_outputs: dict[str, list[str]] = {}

        for lineno, line in enumerate(p.read_text(encoding="utf-8").splitlines(), 1):
            stripped = line.strip()
            if not stripped:
                continue
            try:
                ev = json.loads(stripped)
            except json.JSONDecodeError as exc:
                errors.append(f"{raw_path}:{lineno}: invalid JSON line: {exc}")
                continue

            pkg = str(ev.get("Package", ""))
            test = ev.get("Test")
            action = ev.get("Action")

            if test:
                key = (pkg, str(test))
                if action == "output":
                    outputs.setdefault(key, []).append(str(ev.get("Output", "")))
                elif action == "pass":
                    if "/" in str(test):
                        total_sub_pass += 1
                    else:
                        total_top_pass += 1
                elif action == "fail":
                    detail = "".join(outputs.get(key, [])[-15:]).strip()
                    if detail:
                        errors.append(f"FAIL {pkg} :: {test}\n{detail}")
                    else:
                        errors.append(f"FAIL {pkg} :: {test}")
                elif action == "skip":
                    total_skips += 1
                    combined = "".join(outputs.get(key, []))
                    forbidden_hit = None
                    for pat, reason in FORBIDDEN_SKIP_PATTERNS:
                        if pat.search(combined):
                            forbidden_hit = reason
                            break
                    if forbidden_hit is not None:
                        errors.append(f"FORBIDDEN SKIP {pkg} :: {test} ({forbidden_hit})")
                    elif any(pat.search(combined) for pat in ALLOWED_SKIP_PATTERNS):
                        summary_line = next(
                            (
                                ln.strip()
                                for ln in combined.splitlines()
                                if ln.strip()
                                and not ln.strip().startswith(("=== RUN", "--- SKIP", "=== PAUSE", "=== CONT"))
                            ),
                            combined.strip(),
                        )
                        allowed_skips.append(f"{pkg} :: {test} ({summary_line})")
                    else:
                        errors.append(
                            f"UNKNOWN SKIP {pkg} :: {test}: {combined.strip() or '<no output>'}"
                        )
            else:
                if action == "output":
                    pkg_outputs.setdefault(pkg, []).append(str(ev.get("Output", "")))
                elif action == "fail":
                    tail = "".join(pkg_outputs.get(pkg, [])[-5:]).strip()
                    errors.append(f"PACKAGE FAIL {pkg}: {tail}")

    if total_top_pass == 0:
        errors.append("no top-level Go tests passed across input JSON streams")

    if errors:
        print("Go test skip-budget gate FAILED:", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(
        f"OK: Go test skip-budget gate passed "
        f"(top_pass={total_top_pass}, sub_pass={total_sub_pass}, allowed_skips={total_skips})."
    )
    for item in allowed_skips:
        print(f"  [allowed-skip] {item}")
    return 0


if __name__ == "__main__":
    sys.exit(check_streams(sys.argv[1:]))
