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

"""Verifies upstream CRIU snapshot f3c21d70 (post-v4.2.1) container-namespaced /proc/sys restore paths against nsrestore's allowlist."""

import pathlib
import re
import sys

ALLOWED_CRIU_PROC_SYS_REL_PATHS = frozenset({
    "kernel/ns_last_pid",
    "kernel/shmmax",
    "kernel/shmall",
    "kernel/shmmni",
    "kernel/shm_rmid_forced",
    "kernel/shm_next_id",
    "kernel/msgmax",
    "kernel/msgmni",
    "kernel/msgmnb",
    "kernel/auto_msgmni",
    "kernel/msg_next_id",
    "kernel/sem",
    "kernel/sem_next_id",
    "kernel/hostname",
    "kernel/domainname",
    "fs/mqueue/queues_max",
    "fs/mqueue/msg_max",
    "fs/mqueue/msgsize_max",
    "fs/mqueue/msg_default",
    "fs/mqueue/msgsize_default",
})

ALLOWED_CRIU_DIRS = frozenset({
    "fs/mqueue",
})


def check_go_mounts_file(go_path: pathlib.Path) -> None:
    text = go_path.read_text(encoding="utf-8")
    match = re.search(
        r"var\s+AllowedCRIUProcSysRelPaths\s*=\s*\[\]string\{([^}]*)\}",
        text,
        re.DOTALL,
    )
    if not match:
        sys.exit(f"ERROR: AllowedCRIUProcSysRelPaths not found in {go_path}")
    go_entries = frozenset(re.findall(r'"([^"]+)"', match.group(1)))
    if go_entries != ALLOWED_CRIU_PROC_SYS_REL_PATHS:
        missing = sorted(ALLOWED_CRIU_PROC_SYS_REL_PATHS - go_entries)
        extra = sorted(go_entries - ALLOWED_CRIU_PROC_SYS_REL_PATHS)
        sys.exit(
            f"ERROR: AllowedCRIUProcSysRelPaths drift in {go_path}: "
            f"missing={missing} extra={extra}"
        )


def check_criu_source_tree(criu_root: pathlib.Path) -> None:
    comment_re = re.compile(r"/\*.*?\*/|//[^\n]*", re.DOTALL)
    str_re = re.compile(r'"((?:/proc/sys/|sys/)?(?:kernel|fs/mqueue)(?:/[^"]*)?)"')
    target_files = ("criu/ipc_ns.c", "criu/uts_ns.c", "criu/include/pid.h")
    missing = [rel for rel in target_files if not (criu_root / rel).is_file()]
    if missing:
        sys.exit(f"ERROR: missing expected CRIU source files under {criu_root}: {missing}")

    seen = set()
    for rel in target_files:
        raw_text = (criu_root / rel).read_text(encoding="utf-8", errors="replace")
        code = comment_re.sub("", raw_text)
        for literal in str_re.findall(code):
            if "%" in literal:
                continue
            norm = literal.removeprefix("/proc/sys/").removeprefix("sys/").rstrip("/")
            if norm in ALLOWED_CRIU_DIRS:
                continue
            if norm not in ALLOWED_CRIU_PROC_SYS_REL_PATHS:
                sys.exit(f"ERROR: unallowlisted CRIU /proc/sys path {literal!r} in {rel}")
            seen.add(norm)

    for required in ("kernel/shmmax", "kernel/hostname"):
        if required not in seen:
            sys.exit(
                f"ERROR: CRIU sysctl audit matched unexpectedly few entries "
                f"(missing {required!r}): {sorted(seen)}"
            )
    print(f"OK: verified {len(seen)} CRIU container-namespaced /proc/sys entries.")


def main(argv: list[str]) -> int:
    if len(argv) == 3 and argv[1] == "--check-go":
        check_go_mounts_file(pathlib.Path(argv[2]))
        return 0
    if len(argv) == 2:
        check_criu_source_tree(pathlib.Path(argv[1]))
        return 0
    sys.exit(f"Usage: {argv[0]} <criu-src-dir> | --check-go <mounts.go>")


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
