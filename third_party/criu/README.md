# CRIU Patches for Hibernaut

This directory contains source patches applied directly to upstream [CRIU](https://github.com/checkpoint-restore/criu) development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b` (post-`v4.2.1`, `v4.2.1-dev`; source archive `https://github.com/checkpoint-restore/criu/archive/f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b.tar.gz`, `sha256:81e3dcdd31ec20c4c6d7a29cfd6ff04ba050163be3aea38e67b82bb31d0aa461`, bundled into `/legal/CRIU/criu-src.tar.gz`) when building the self-contained Hibernaut runtime image ([`Dockerfile`](../../Dockerfile)).

In accordance with CRIU's `GPL-2.0` license, CRIU is executed strictly as a separate subprocess over a Unix socketpair in RPC mode (`criu swrk`, with zero GPL linkage), all modifications to CRIU source files are published here in unified diff format (`patch -p1 --fuzz=0 < third_party/criu/criu-gke-hibernaut.patch`), and [`hack/test-criu-confinement.sh`](../../hack/test-criu-confinement.sh) behaviorally verifies the compiled patched `criu` and static `nsrestore` confinement guards during `docker build`.

## Summary of `criu-gke-hibernaut.patch`

1. **Direct `process_vm_readv` Page-Server Metadata Mode (`PE_DIRECT_PROC_VM`)**
   - **Files**: `criu/include/page-xfer.h`, `criu/mem.c`, `criu/page-xfer.c`
   - **Purpose**: Eliminates single-socket parasite pipe serialization during host RAM dumps. When `--page-server` is active without pre-dump or CRIU-side compression, CRIU scans the target's pagemap and sends compact `(vaddr, nr_pages, flags | PE_DIRECT_PROC_VM, real_pid)` descriptors to `hibernaut-agent`, which reads memory ranges concurrently across 48 worker goroutines via `process_vm_readv` (with `/proc/<pid>/mem` fallback) directly into `zstd` encoders.

2. **Readable `O_RDONLY` Descriptor Enforcement for `PR_SET_MM_MAP` (`open_reg_by_id_flags`)**
   - **Files**: `criu/cr-restore.c`, `criu/file-ids.c`, `criu/files-reg.c`, `criu/include/files-reg.h`
   - **Purpose**: Prevents `O_PATH` file descriptors (such as those opened by long-running daemons or supervisor processes to their own binaries) from polluting `fd_id_cache` or causing `prctl(PR_SET_MM_MAP)` to fail with `EBADF` during restore. Also silences benign `EBADF` build-ID `mmap` warnings on `O_PATH` descriptors.

3. **In-Place Replaced Regular File Tolerance**
   - **Files**: `criu/files-reg.c`
   - **Purpose**: When a regular file under one of 5 allowlisted read-only runtime prefixes (`/tmp/snapshot-cuda/`, `/tmp/snapshot-binaries/`, `/usr/local/cuda`, `/usr/lib/x86_64-linux-gnu/libcuda`, or `/usr/lib/x86_64-linux-gnu/libnvidia`) is replaced across nodes or images, tolerates the replacement path and device/inode difference when file size and permission bits (`st_mode & 0777`) match instead of failing or generating unnecessary ghost remaps.

4. **Multi-Hop Nested PID Namespace Parasite `/proc` and Cgroup Fallbacks**
   - **Files**: `criu/pie/parasite.c`
   - **Purpose**: After a container restores under `snapshot-restore-proxy` (PID 1), the workload runs in a nested child PID namespace while `/proc` is bind-mounted from the outer container PID namespace (`--ext-mount-map /proc:/proc`). On subsequent checkpoints (`N >= 2`), `get_proc_fd()` falls back to `sys_open("/proc", O_RDONLY, 0)` when container AppArmor blocks temporary `proc` mounts (`-EACCES` / `-EPERM`), and `parasite_dump_cgroup()` falls back to `"self/cgroup"` when thread TIDs in the outer `/proc` differ from inner PID namespace TIDs.

5. **Confined Staging Mount Namespace Handoff & Pinned Tmpfs Helper (`HIBERNAUT_RESTORE_MNTNS_FD`, `HIBERNAUT_TMPFS_HELPER_FD`)**
   - **Files**: `criu/cr-restore.c`, `criu/filesystems.c`, `criu/include/util.h`, `criu/mount.c`, `criu/util.c`
   - **Purpose**: Keeps `criu` (`swrk`) inside `hibernaut-agent`'s read-only rootfs, private mount namespace, and private working directory throughout ELF dynamic linking, plugin `dlopen` (`/snapshot-binaries/criu-plugins/snapshot_inet_remap.so`), `inherit_fd_move_to_fdstore()`, `crtools_prepare_shared()`, `prepare_cgroup()` (`cgyard`), `criu_signals_setup()`, and `prepare_lazy_pages_socket()`. Before entering the container's staging mount namespace right before `restore_root_task()`, CRIU validates and moves `HIBERNAUT_TMPFS_HELPER_FD` (pinned static `nsrestore`) and `HIBERNAUT_RESTORE_MNTNS_FD` into `fdstore`, scrubs `PATH=/nonexistent` and `LD_LIBRARY_PATH`, pins the agent mount namespace and work `cwd` FDs in `fdstore`, switches into `StagingMntNS` with `chdir("/")`, fails closed on any unconfined `cr_system()` call inside `StagingMntNS`, restores `/dev/shm` `tmpfs` archives via `execveat`/`fexecve` on the pinned static `nsrestore --extract-criu-tmpfs-fd=3` descriptor (eliminating container-side `tar`/`gzip` execution and supporting distroless/scratch/Alpine images), creates `mnt_roots` with mode `0700` after `O_NOFOLLOW` `/tmp` validation (falling back to `/.criu.mntns.XXXXXX` when `/tmp` is absent), and switches back to the agent mount namespace and working directory immediately before `fini_cgroup()`.
