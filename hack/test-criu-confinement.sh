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
# Hermetic Docker build-stage behavioral confinement test for compiled patched
# upstream CRIU development snapshot f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b
# (post-v4.2.1, v4.2.1-dev; /snapshot-binaries/criu) and static nsrestore
# (/snapshot-binaries/nsrestore).
#
# Scope note:
#   Because unprivileged `docker build` RUN containers lack CAP_SYS_ADMIN and
#   CAP_CHECKPOINT_RESTORE, this build-stage script verifies ELF PT_INTERP /
#   DT_RUNPATH loader confinement, HIBERNAUT_TMPFS_HELPER_FD numeric and
#   regular-file FD validation, LD_PRELOAD plugin ordering, NETWORK_LOCK_SKIP
#   enforcement on HIBERNAUT_RESTORE_MNTNS_FD, and static nsrestore
#   --extract-criu-tmpfs-fd tar/gzip extraction. Post-setns mount-root
#   confinement inside a real container StagingMntNS and kernel exec CapEff
#   tripwire checks require CAP_SYS_ADMIN and are verified on live GKE nodes.
#
# Modes:
#   1. --prepare <criu-src-dir> <out-dir>
#      Invoked in the criu-builder stage after compiling CRIU (with gcc and
#      python3-protobuf available). Generates:
#        - libcriu_test_build_shim.so (test-only LD_PRELOAD shim so check_caps()
#          and kerndat ptrace probes succeed inside unprivileged docker build RUN
#          containers that lack CAP_SYS_ADMIN / CAP_CHECKPOINT_RESTORE)
#        - criu.kdat (matching SOURCE_DATE_EPOCH KDAT_MAGIC_2)
#        - minimal CRIU v1.1 image fixtures (imgs-netlock-skip/ and imgs-netlock-iptables/)
#   2. --run <criu-bin> <nsrestore-bin> <artifacts-dir>
#      Invoked in the bundle stage against the final patchelf-confined
#      /snapshot-binaries/criu and static /snapshot-binaries/nsrestore:
#        - Case 1: HIBERNAUT_TMPFS_HELPER_FD=notanumber fails closed with
#          "Invalid HIBERNAUT_TMPFS_HELPER_FD=notanumber"
#        - Case 2: directory and pipe FDs fail closed with
#          "HIBERNAUT_TMPFS_HELPER_FD <fd> is not a regular file"
#        - Case 3: HIBERNAUT_RESTORE_MNTNS_FD without NETWORK_LOCK_SKIP in
#          inventory.img fails closed with
#          "HIBERNAUT_RESTORE_MNTNS_FD requires network_lock_method == SKIP"
#        - Case 4: executable PATH tripwire (/tmp/tripwire-bin/tar and gzip)
#          never fires when HIBERNAUT_TMPFS_HELPER_FD + HIBERNAUT_RESTORE_MNTNS_FD
#          are passed (and runs real unshare -m mountns switch when privileged)
#        - Case 5: static nsrestore --extract-criu-tmpfs-fd extracts gzip tmpfs
#          stream cleanly with PATH tripwire active and strips setuid/setgid bits

set -euo pipefail

MODE="${1:-}"
SOURCE_DATE_EPOCH="${SOURCE_DATE_EPOCH:-1761350400}"

if [[ "${MODE}" == "--prepare" ]]; then
  if [[ $# -ne 3 ]]; then
    echo "Usage: $0 --prepare <criu-src-dir> <out-dir>" >&2
    exit 2
  fi
  CRIU_SRC="$2"
  OUT_DIR="$3"
  mkdir -p "${OUT_DIR}"

  ARCH="$(uname -m)"
  case "${ARCH}" in
    x86_64) CRIU_ARCH="x86" ;;
    aarch64) CRIU_ARCH="aarch64" ;;
    *)
      echo "ERROR: unsupported architecture for CRIU test fixture: ${ARCH}" >&2
      exit 1
      ;;
  esac

  cat <<'EOF' > "${OUT_DIR}/shim.c"
#define _GNU_SOURCE
#include <errno.h>
#include <linux/capability.h>
#include <signal.h>
#include <stdarg.h>
#include <stdlib.h>
#include <sys/ptrace.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#ifndef CAP_CHECKPOINT_RESTORE
#define CAP_CHECKPOINT_RESTORE 40
#endif

static volatile pid_t g_faked_ptrace_pid = -1;

int capget(cap_user_header_t hdrp, cap_user_data_t datap) {
    long rc = syscall(SYS_capget, hdrp, datap);
    if (rc == 0 && datap != NULL && getenv("HIBERNAUT_CRIU_BUILD_TEST") != NULL) {
        if (hdrp != NULL && hdrp->version == _LINUX_CAPABILITY_VERSION_3) {
            datap[1].effective |= (1U << (CAP_CHECKPOINT_RESTORE - 32));
            datap[1].permitted |= (1U << (CAP_CHECKPOINT_RESTORE - 32));
        } else {
            datap[0].effective |= (1U << CAP_SYS_ADMIN);
            datap[0].permitted |= (1U << CAP_SYS_ADMIN);
        }
    }
    return (int)rc;
}

long ptrace(enum __ptrace_request request, ...) {
    va_list ap;
    pid_t pid;
    void *addr;
    void *data;
    long rc;

    va_start(ap, request);
    pid = va_arg(ap, pid_t);
    addr = va_arg(ap, void *);
    data = va_arg(ap, void *);
    va_end(ap);

    rc = syscall(SYS_ptrace, request, pid, addr, data);
    if (rc == -1 && (errno == EPERM || errno == ENOSYS) && getenv("HIBERNAUT_CRIU_BUILD_TEST") != NULL) {
        if (request == PTRACE_ATTACH && pid > 0) {
            g_faked_ptrace_pid = pid;
            kill(pid, SIGSTOP);
            errno = 0;
            return 0;
        }
        errno = EINVAL;
        return -1;
    }
    return rc;
}

pid_t waitpid(pid_t pid, int *status, int options) {
    if (pid > 0 && pid == g_faked_ptrace_pid && getenv("HIBERNAUT_CRIU_BUILD_TEST") != NULL) {
        pid_t rc = (pid_t)syscall(SYS_wait4, pid, status, options | WUNTRACED, NULL);
        if (rc == pid && status != NULL && (WIFEXITED(*status) || WIFSIGNALED(*status))) {
            g_faked_ptrace_pid = -1;
        } else if (rc == pid && status == NULL && kill(pid, 0) != 0) {
            g_faked_ptrace_pid = -1;
        }
        return rc;
    }
    return (pid_t)syscall(SYS_wait4, pid, status, options, NULL);
}
EOF

  gcc -O2 -Wall -Wextra -Werror -fPIC -shared \
    -o "${OUT_DIR}/libcriu_test_build_shim.so" "${OUT_DIR}/shim.c"
  rm -f "${OUT_DIR}/shim.c"

  cat <<'EOF' > "${OUT_DIR}/gen_kdat.c"
#define _GNU_SOURCE
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include "kerndat.h"
#include "magic.h"

int main(int argc, char **argv) {
    struct kerndat_s kdat;
    struct vdso_symtable sym = VDSO_SYMTABLE_INIT;
    int fd;

    if (argc != 2) {
        return 2;
    }
    memset(&kdat, 0, sizeof(kdat));
    kdat.magic1 = KDAT_MAGIC;
    kdat.magic2 = KDAT_MAGIC_2;
    kdat.vdso_sym = sym;
    kdat.task_size = (1UL << 47) - 4096UL;
    kdat.last_cap = 40;
    kdat.pmap = PM_FULL;
    kdat.has_memfd = true;
    kdat.has_clone3_set_tid = true;
    kdat.has_pidfd_open = true;
    kdat.has_close_range = true;

    fd = open(argv[1], O_CREAT | O_TRUNC | O_WRONLY, 0600);
    if (fd < 0) {
        perror("open");
        return 1;
    }
    if (write(fd, &kdat, sizeof(kdat)) != (ssize_t)sizeof(kdat)) {
        perror("write");
        close(fd);
        return 1;
    }
    close(fd);
    return 0;
}
EOF

  gcc -O2 -Wall -Wextra -Werror \
    "-DKDAT_MAGIC_2=${SOURCE_DATE_EPOCH}" \
    -idirafter "${CRIU_SRC}" \
    -idirafter "${CRIU_SRC}/include" \
    -idirafter "${CRIU_SRC}/criu/include" \
    -idirafter "${CRIU_SRC}/criu/arch/${CRIU_ARCH}/include" \
    -idirafter "${CRIU_SRC}/compel/include/uapi" \
    -idirafter "${CRIU_SRC}/compel/arch/${CRIU_ARCH}/plugins/std/include" \
    -o "${OUT_DIR}/gen_kdat" "${OUT_DIR}/gen_kdat.c"
  "${OUT_DIR}/gen_kdat" "${OUT_DIR}/criu.kdat"
  rm -f "${OUT_DIR}/gen_kdat" "${OUT_DIR}/gen_kdat.c"

  PYTHONPATH="${CRIU_SRC}/lib" python3 - "${OUT_DIR}" <<'PY'
import pathlib, sys
from pycriu import images

out_dir = pathlib.Path(sys.argv[1])

root_ids = {
    "vm_id": 1,
    "files_id": 1,
    "fs_id": 1,
    "sighand_id": 1,
    "pid_ns_id": 1,
    "net_ns_id": 1,
    "ipc_ns_id": 1,
    "uts_ns_id": 1,
    "mnt_ns_id": 1,
}
task_ids = {
    "vm_id": 2,
    "files_id": 2,
    "fs_id": 2,
    "sighand_id": 2,
    "pid_ns_id": 1,
    "net_ns_id": 1,
    "ipc_ns_id": 1,
    "uts_ns_id": 1,
    "mnt_ns_id": 1,
}

# CRIU enum NETWORK_LOCK_METHOD in cr_options.h: IPTABLES=0, NFTABLES=1, SKIP=2.
for sub, net_lock_method in (("imgs-netlock-skip", 2), ("imgs-netlock-iptables", 0)):
    d = out_dir / sub
    d.mkdir(parents=True, exist_ok=True)
    with (d / "inventory.img").open("wb") as fh:
        images.dump(
            {
                "magic": "INVENTORY",
                "entries": [
                    {
                        "img_version": 2,
                        "fdinfo_per_id": True,
                        "ns_per_id": True,
                        "network_lock_method": net_lock_method,
                        "root_ids": root_ids,
                    }
                ],
            },
            fh,
        )
    with (d / "pstree.img").open("wb") as fh:
        images.dump(
            {
                "magic": "PSTREE",
                "entries": [{"pid": 10, "ppid": 0, "pgid": 10, "sid": 10, "threads": [10]}],
            },
            fh,
        )
    with (d / "ids-10.img").open("wb") as fh:
        images.dump({"magic": "IDS", "entries": [task_ids]}, fh)
PY

  echo "Prepared CRIU confinement test artifacts in ${OUT_DIR}"
  exit 0
fi

if [[ "${MODE}" != "--run" || $# -ne 4 ]]; then
  echo "Usage: $0 --prepare <criu-src-dir> <out-dir> | --run <criu-bin> <nsrestore-bin> <artifacts-dir>" >&2
  exit 2
fi

CRIU_BIN="$2"
NSRESTORE_BIN="$3"
ARTIFACTS_DIR="$4"

[[ -x "${CRIU_BIN}" ]] || { echo "ERROR: CRIU binary not executable: ${CRIU_BIN}" >&2; exit 1; }
[[ -x "${NSRESTORE_BIN}" ]] || { echo "ERROR: nsrestore binary not executable: ${NSRESTORE_BIN}" >&2; exit 1; }
[[ -d "${ARTIFACTS_DIR}" ]] || { echo "ERROR: artifacts dir missing: ${ARTIFACTS_DIR}" >&2; exit 1; }

WORK_DIR="$(mktemp -d /tmp/hibernaut-criu-confinement.XXXXXX)"
CREATED_RUN_KDAT="false"
cleanup() {
  if [[ "${CREATED_RUN_KDAT}" == "true" ]]; then
    rm -f /run/criu.kdat
  fi
  rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

mkdir -p "${WORK_DIR}/xdg" "${WORK_DIR}/tripwire-bin"
chmod 700 "${WORK_DIR}/xdg"
cp -f "${ARTIFACTS_DIR}/criu.kdat" "${WORK_DIR}/xdg/criu.kdat"
if [[ ! -e /run/criu.kdat ]] && mkdir -p /run 2>/dev/null; then
  cp -f "${ARTIFACTS_DIR}/criu.kdat" /run/criu.kdat || true
  CREATED_RUN_KDAT="true"
fi

TRIPWIRE_MARKER="${WORK_DIR}/tripwire-fired"
cat <<EOF > "${WORK_DIR}/tripwire-bin/tar"
#!/bin/sh
echo "TRIPWIRE_FIRED args=\$*" >> "${TRIPWIRE_MARKER}"
exit 99
EOF
cp "${WORK_DIR}/tripwire-bin/tar" "${WORK_DIR}/tripwire-bin/gzip"
chmod 0755 "${WORK_DIR}/tripwire-bin/tar" "${WORK_DIR}/tripwire-bin/gzip"

# Determine whether current container already holds CAP_SYS_ADMIN (bit 21) or CAP_CHECKPOINT_RESTORE (bit 40).
USE_BUILD_SHIM="true"
CAP_HEX="$(awk '/^CapEff:/{print $2}' /proc/self/status 2>/dev/null || echo 0)"
if python3 -c "cap = int('${CAP_HEX}', 16); raise SystemExit(0 if (cap & ((1 << 21) | (1 << 40))) else 1)" 2>/dev/null; then
  USE_BUILD_SHIM="false"
fi

run_criu_case() {
  local work_sub="$1"
  shift
  mkdir -p "${work_sub}"
  if [[ "${USE_BUILD_SHIM}" == "true" ]]; then
    XDG_RUNTIME_DIR="${WORK_DIR}/xdg" \
    HIBERNAUT_CRIU_BUILD_TEST=1 \
    LD_PRELOAD="${ARTIFACTS_DIR}/libcriu_test_build_shim.so" \
      "$@"
  else
    XDG_RUNTIME_DIR="${WORK_DIR}/xdg" \
      "$@"
  fi
}

assert_log_contains() {
  local logfile="$1"
  local needle="$2"
  local label="$3"
  if ! grep -Fq -- "${needle}" "${logfile}"; then
    echo "FAIL [${label}]: expected '${needle}' in ${logfile}; got:" >&2
    cat "${logfile}" >&2 || true
    exit 1
  fi
}

assert_tripwire_clean() {
  local label="$1"
  if [[ -e "${TRIPWIRE_MARKER}" ]]; then
    echo "FAIL [${label}]: PATH tripwire fired unexpectedly: $(cat "${TRIPWIRE_MARKER}")" >&2
    exit 1
  fi
}

# Case 1: Non-numeric HIBERNAUT_TMPFS_HELPER_FD must fail closed in CRIU C.
if HIBERNAUT_TMPFS_HELPER_FD=notanumber run_criu_case "${WORK_DIR}/work-1" \
  "${CRIU_BIN}" restore --unprivileged -D "${ARTIFACTS_DIR}/imgs-netlock-skip" -W "${WORK_DIR}/work-1" -o restore.log -v4 >/dev/null 2>&1; then
  echo "FAIL [case-1]: expected non-zero exit for HIBERNAUT_TMPFS_HELPER_FD=notanumber" >&2
  exit 1
fi
assert_log_contains "${WORK_DIR}/work-1/restore.log" "Invalid HIBERNAUT_TMPFS_HELPER_FD=notanumber" "case-1-invalid-fd"

# Case 2a: Directory FD on HIBERNAUT_TMPFS_HELPER_FD must fail closed with "is not a regular file".
if HIBERNAUT_TMPFS_HELPER_FD=7 run_criu_case "${WORK_DIR}/work-2a" \
  "${CRIU_BIN}" restore --unprivileged -D "${ARTIFACTS_DIR}/imgs-netlock-skip" -W "${WORK_DIR}/work-2a" -o restore.log -v4 \
  7<"${WORK_DIR}" >/dev/null 2>&1; then
  echo "FAIL [case-2a]: expected non-zero exit for directory HIBERNAUT_TMPFS_HELPER_FD" >&2
  exit 1
fi
assert_log_contains "${WORK_DIR}/work-2a/restore.log" "HIBERNAUT_TMPFS_HELPER_FD 7 is not a regular file" "case-2a-dir-fd"

# Case 2b: Pipe FD on HIBERNAUT_TMPFS_HELPER_FD must fail closed with "is not a regular file".
if echo "pipe-input" | HIBERNAUT_TMPFS_HELPER_FD=7 run_criu_case "${WORK_DIR}/work-2b" \
  "${CRIU_BIN}" restore --unprivileged -D "${ARTIFACTS_DIR}/imgs-netlock-skip" -W "${WORK_DIR}/work-2b" -o restore.log -v4 \
  7<&0 >/dev/null 2>&1; then
  echo "FAIL [case-2b]: expected non-zero exit for pipe HIBERNAUT_TMPFS_HELPER_FD" >&2
  exit 1
fi
assert_log_contains "${WORK_DIR}/work-2b/restore.log" "HIBERNAUT_TMPFS_HELPER_FD 7 is not a regular file" "case-2b-pipe-fd"

# Case 3: HIBERNAUT_RESTORE_MNTNS_FD without NETWORK_LOCK_SKIP in inventory.img must fail closed.
if HIBERNAUT_RESTORE_MNTNS_FD=7 run_criu_case "${WORK_DIR}/work-3" \
  "${CRIU_BIN}" restore --unprivileged -D "${ARTIFACTS_DIR}/imgs-netlock-iptables" -W "${WORK_DIR}/work-3" -o restore.log -v4 \
  7</proc/self/ns/mnt >/dev/null 2>&1; then
  echo "FAIL [case-3]: expected non-zero exit when network_lock_method != SKIP" >&2
  exit 1
fi
assert_log_contains "${WORK_DIR}/work-3/restore.log" "HIBERNAUT_RESTORE_MNTNS_FD requires network_lock_method == SKIP" "case-3-netlock-required"

# Case 4: Valid regular-file HIBERNAUT_TMPFS_HELPER_FD + HIBERNAUT_RESTORE_MNTNS_FD with PATH tripwire.
mkdir -p "${WORK_DIR}/work-4"
if unshare -m true >/dev/null 2>&1; then
  PATH="${WORK_DIR}/tripwire-bin:/usr/bin:/bin" \
  HIBERNAUT_TMPFS_HELPER_FD=7 \
  HIBERNAUT_RESTORE_MNTNS_FD=8 \
  XDG_RUNTIME_DIR="${WORK_DIR}/xdg" \
  unshare -m sh -c '
    "$1" restore --unprivileged -D "$2" -W "$3" -o restore.log -v4 \
      7<"$4" 8</proc/self/ns/mnt >/dev/null 2>&1 || true
  ' _ "${CRIU_BIN}" "${ARTIFACTS_DIR}/imgs-netlock-skip" "${WORK_DIR}/work-4" "${NSRESTORE_BIN}"
else
  PATH="${WORK_DIR}/tripwire-bin:/usr/bin:/bin" \
  HIBERNAUT_TMPFS_HELPER_FD=7 \
  HIBERNAUT_RESTORE_MNTNS_FD=8 \
  run_criu_case "${WORK_DIR}/work-4" \
    "${CRIU_BIN}" restore --unprivileged -D "${ARTIFACTS_DIR}/imgs-netlock-skip" -W "${WORK_DIR}/work-4" -o restore.log -v4 \
    7<"${NSRESTORE_BIN}" 8</proc/self/ns/mnt >/dev/null 2>&1 || true
fi
assert_tripwire_clean "case-4-criu-path-tripwire"
for bad_msg in \
  "Invalid HIBERNAUT_TMPFS_HELPER_FD" \
  "is not a regular file" \
  "requires network_lock_method == SKIP" \
  "Invalid HIBERNAUT_RESTORE_MNTNS_FD" \
  "Failed to scrub PATH"; do
  if grep -Fq -- "${bad_msg}" "${WORK_DIR}/work-4/restore.log" 2>/dev/null; then
    echo "FAIL [case-4]: unexpected validation failure '${bad_msg}' in restore.log:" >&2
    cat "${WORK_DIR}/work-4/restore.log" >&2
    exit 1
  fi
done
if [[ "${USE_BUILD_SHIM}" == "true" ]]; then
  assert_log_contains "${WORK_DIR}/work-4/restore.log" "Can't switch into staging restore mountns fd" "case-4-reached-setns"
fi

# Case 5: Static nsrestore --extract-criu-tmpfs-fd extracts gzip archive without touching PATH tar/gzip and strips setuid/setgid.
mkdir -p "${WORK_DIR}/shm-src/sub" "${WORK_DIR}/shm-out"
printf 'hibernaut-shm-confinement-ok\n' > "${WORK_DIR}/shm-src/sub/payload.txt"
chmod 06755 "${WORK_DIR}/shm-src/sub/payload.txt"
tar -C "${WORK_DIR}/shm-src" -czf "${WORK_DIR}/shm.tar.gz" .
PATH="${WORK_DIR}/tripwire-bin" \
  "${NSRESTORE_BIN}" --extract-criu-tmpfs-fd=7 \
  7<"${WORK_DIR}/shm-out" < "${WORK_DIR}/shm.tar.gz"
assert_tripwire_clean "case-5-nsrestore-tmpfs-extract"
[[ "$(cat "${WORK_DIR}/shm-out/sub/payload.txt")" == "hibernaut-shm-confinement-ok" ]] || {
  echo "FAIL [case-5]: extracted payload mismatch" >&2
  exit 1
}
MODE_OCT="$(stat -c '%a' "${WORK_DIR}/shm-out/sub/payload.txt")"
if [[ "${MODE_OCT}" != "755" ]]; then
  echo "FAIL [case-5]: expected setuid/setgid bits stripped to 755, got ${MODE_OCT}" >&2
  exit 1
fi

echo "OK: compiled CRIU and nsrestore passed all 5 build-stage behavioral confinement checks."
