# Third-Party Notices (`v0.3.0`)

Hibernaut (`v0.3.0`) incorporates or interoperates with the following open-source and third-party components:

---

## Table of Contents

1. [NVIDIA Dynamo Snapshot (`Apache-2.0`)](#1-nvidia-dynamo-snapshot-apache-20)
2. [CRIU - Checkpoint/Restore In Userspace (Upstream Snapshot `f3c21d70`, Post-`v4.2.1`, `GPL-2.0-only`) & `snapshot_inet_remap.so` Plugin](#2-criu---checkpointrestore-in-userspace-upstream-snapshot-f3c21d70-post-v421-gpl-20-only--snapshot_inet_remapso-plugin)
3. [NVIDIA CUDA Toolkit Headers/Stubs EULA Pass-Through & Non-Redistributable `cuinterpose-gpu-runner` Stage](#3-nvidia-cuda-toolkit-headersstubs-eula-pass-through--non-redistributable-cuinterpose-gpu-runner-stage)
4. [Ubuntu `24.04` Runtime Shared Libraries, OS Utilities & Ephemeral Build-Stage Tooling](#4-ubuntu-2404-runtime-shared-libraries-os-utilities--ephemeral-build-stage-tooling)
5. [External Go Module Dependencies (`108` Unique Modules Across 3 `go.mod` Files)](#5-external-go-module-dependencies-108-unique-modules-across-3-gomod-files)
   - [5.1 `github.com/cyphar/filepath-securejoin` (`v0.7.0`, `BSD-3-Clause AND MPL-2.0`) Source Pointer & Full `MPL-2.0` License Text](#51-githubcomcypharfilepath-securejoin-v070-bsd-3-clause-and-mpl-20-source-pointer--full-mpl-20-license-text)
   - [5.2 Permissive Go Module License Notices (`Apache-2.0`, `BSD-3-Clause`, `BSD-2-Clause`, `MIT`, `ISC`)](#52-permissive-go-module-license-notices-apache-20-bsd-3-clause-bsd-2-clause-mit-isc)
6. [External Rust Crate Dependencies (`70` Packages in `Cargo.lock`)](#6-external-rust-crate-dependencies-70-packages-in-cargolock)

---

## 1. NVIDIA Dynamo Snapshot (`Apache-2.0`)

- **Upstream Repository**: https://github.com/ai-dynamo/snapshot (upstream commit `e611b6a33542c6f1eac8ccc1e448756d1d9d4873`, `2026-10-25`, post-`v0.2.1`; verified file-by-file against [`hack/upstream-ai-dynamo-manifest.json`](./hack/upstream-ai-dynamo-manifest.json))
- **Copyright**: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved. Modifications Copyright 2026 Google LLC.
- **License**: Apache License, Version 2.0 ([`third_party/ai-dynamo-snapshot/LICENSE`](./third_party/ai-dynamo-snapshot/LICENSE))
- **Scope in Repository**: Located under [`third_party/ai-dynamo-snapshot/`](./third_party/ai-dynamo-snapshot), covering container runtime inspection (`agent/pkg/runtime`), CRIU invocation wrappers (`agent/pkg/criu`), CUDA checkpoint and `CuInterpose` shims (`agent/cmd/cuda-checkpoint-helper`, `agent/cmd/cuinterpose`, `agent/pkg/cuda`), mount and agent-rooted namespace helpers (`agent/cmd/ns-bind-mount`, `agent/cmd/criu-agent-nsenter`, `agent/cmd/criu-pinned-exec`, `agent/pkg/nsmount`), the Google-authored `libhibernaut_nccl_gate.so` preload library (`agent/cmd/nccl-gate/libhibernaut_nccl_gate.c`, `Apache-2.0`, `Copyright 2026 Google LLC`, compiled strictly against standard C, POSIX, and Linux UAPI headers with zero NVIDIA, CUDA, or NCCL headers), `nsrestore` (including `nsrestore --extract-criu-tmpfs-fd`), `snapshot-restore-proxy`, and `snapshot_inet_remap.c`. Original NVIDIA SPDX copyright headers are preserved in all upstream-originated files, with Google LLC attribution verified automatically via `hack/verify-compliance.sh` against [`hack/upstream-ai-dynamo-manifest.json`](./hack/upstream-ai-dynamo-manifest.json).

---

## 2. CRIU - Checkpoint/Restore In Userspace (Upstream Snapshot `f3c21d70`, Post-`v4.2.1`, `GPL-2.0-only`) & `snapshot_inet_remap.so` Plugin

- **Upstream Repository**: https://github.com/checkpoint-restore/criu (upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, post-`v4.2.1`, `v4.2.1-dev`; source archive `https://github.com/checkpoint-restore/criu/archive/f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b.tar.gz`, `sha256:81e3dcdd31ec20c4c6d7a29cfd6ff04ba050163be3aea38e67b82bb31d0aa461`)
- **License**: GNU General Public License, Version 2.0 only (`GPL-2.0-only`, [`third_party/criu/LICENSE`](./third_party/criu/LICENSE))
- **Separate-Process Execution Boundary & Plugin Disclosure**:
  - **Separate Subprocess Only**: No CRIU source code or header is statically or dynamically linked into any Go (`hibernaut-controller`, `hibernaut-agent`, `hibernaut-gzip`, `nsrestore`, `snapshot-restore-proxy`) or Rust (`CuInterpose`) binary in this repository. `hibernaut-agent` and `nsrestore` invoke `criu` strictly at arm's length as a separate executable process (`criu swrk` RPC mode via `exec.Command` and static `musl`-linked `criu-pinned-exec`) over command-line flags, sealed `memfd` configuration files, pipes, and Unix/loopback sockets.
  - **Pure-Go CRIU `tmpfs` Restore Stream Extraction**: During warm restore of `tmpfs` segments (such as `/dev/shm`), patched CRIU (upstream development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, post-`v4.2.1`) invokes static `CGO_ENABLED=0` `nsrestore --extract-criu-tmpfs-fd` via `fexecve` over an inherited read-only file descriptor from `hibernaut-agent`'s rootfs (with fail-closed `cr_system` confinement inside `StagingMntNS`, agent-side `cgyard`, and `0700` `O_NOFOLLOW` `mnt_roots`), eliminating `/snapshot-binaries/tar` from the runtime bundle.
  - **`snapshot_inet_remap.so` CRIU Plugin Disclosure**: For established loopback and intra-pod TCP socket IP remapping during restore, the small C shared object `/snapshot-binaries/criu-plugins/snapshot_inet_remap.so` (also at `/usr/local/lib/snapshot/criu-plugins/snapshot_inet_remap.so`) is compiled from `Apache-2.0` source [`third_party/ai-dynamo-snapshot/agent/plugins/inet-remap/snapshot_inet_remap.c`](./third_party/ai-dynamo-snapshot/agent/plugins/inet-remap/snapshot_inet_remap.c) against CRIU's `GPL-2.0-or-later` `criu/include/criu-plugin.h` plugin interface header (`Copyright (C) 2013-2014 Parallels, Inc`; CRIU's `LGPL-2.1` license applies only to `lib/`, not `criu/include/criu-plugin.h`) and loaded via `dlopen` exclusively into the `criu` subprocess at runtime (`cr_plugin_init(CR_PLUGIN_STAGE__RESTORE)` inside `hibernaut-agent`'s read-only `/` prior to `HIBERNAUT_RESTORE_MNTNS_FD` mount-namespace handoff). It is never linked into any Go or Rust binary.
  - **Complete Corresponding Source & Notices in Repository & Container Image**: All modifications applied to upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b` (post-`v4.2.1`) are published in unified diff form at [`third_party/criu/criu-gke-hibernaut.patch`](./third_party/criu/criu-gke-hibernaut.patch) (documented in [`third_party/criu/README.md`](./third_party/criu/README.md)). Every built runtime container image bundles the exact upstream CRIU source archive (`/legal/CRIU/criu-src.tar.gz`, `sha256:81e3dcdd31ec20c4c6d7a29cfd6ff04ba050163be3aea38e67b82bb31d0aa461`), `GPL-2.0` license text (`/legal/CRIU/COPYING`), unified patch (`/legal/CRIU/criu-gke-hibernaut.patch`), complete build, private glibc staging, and `patchelf` instructions including the `criu swrk` socketpair boundary note and build-time-verified patch SHA-256 (`/legal/CRIU/BUILD_INSTRUCTIONS.txt`), multi-stage Dockerfile (`/legal/hibernaut/Dockerfile`), plugin source (`/legal/CRIU/snapshot_inet_remap.c`), the `/snapshot-binaries/{libc,lib}` file-to-source-package manifest (`/legal/snapshot-binaries-dpkg-manifest.txt`), the explicit runtime `apt` package manifest (`/legal/runtime-dpkg-manifest.txt`), and full third-party license and copyright texts under `/legal/THIRD_PARTY_NOTICES/` alongside `/legal/THIRD_PARTY_NOTICES.md`.

---

## 3. NVIDIA CUDA Toolkit Headers/Stubs EULA Pass-Through & Non-Redistributable `cuinterpose-gpu-runner` Stage

- **Compile-Time CUDA Headers & Driver Stub Library (`EULA Pass-Through Notice`)**:
  - During the multi-stage [`Dockerfile`](./Dockerfile) build, ephemeral build stages `c-helper-builder` and `cuinterpose-builder` copy only the NVIDIA CUDA Driver API header (`/usr/local/cuda/include/cuda.h`), and `c-helper-builder` additionally copies only the link-time stub library (`/usr/local/cuda/lib64/stubs/libcuda.so`), extracted from `nvcr.io/nvidia/cuda-dl-base:26.08-cuda13.4-devel-ubuntu24.04`. Only `cuda-checkpoint-helper` links dynamically (`DT_NEEDED: libcuda.so.1`) against `libcuda.so`; `libcuinterpose.so` uses `cuda.h` via generated `core_abi.h` and loads CUDA symbols dynamically via `dlsym` (no `DT_NEEDED: libcuda.so.1`). `libhibernaut_nccl_gate.so` (also built in `c-helper-builder` and staged at `/snapshot-binaries/snapshot-cuda/libhibernaut_nccl_gate.so`) does not include `cuda.h` or any NVIDIA, CUDA, or NCCL headers (pure standard C, POSIX, and Linux UAPI headers only, enforced by `hack/verify-compliance.sh`), carries zero NVIDIA/CUDA/NCCL `DT_NEEDED` entries (only `libc.so.6` and `ld-linux-x86-64.so.2`, `<= GLIBC_2.34`), and resolves collective and stream symbols lazily via `dlsym`.
  - These NVIDIA CUDA Toolkit header definitions and stub interfaces are governed by the **NVIDIA CUDA Toolkit End User License Agreement (EULA)** (https://docs.nvidia.com/cuda/eula/index.html) and the **NVIDIA Deep Learning Container License**. Zero proprietary NVIDIA driver binaries, CUDA runtime `.so` libraries, or `cuda-dl-base` filesystem layers are copied into the production `runtime` container image stage.
- **Runtime Host GPU Driver Boundary**:
  - At runtime on GKE GPU nodes, the GKE-managed host NVIDIA driver installation (providing `libcuda.so.1`) is mounted read-only (`mountPropagation: HostToContainer`, `readOnly: true`) from `/home/kubernetes/bin/nvidia` to `/usr/local/nvidia`. Hibernaut's `cuda-checkpoint-helper` calls `cuCheckpointProcess*` in the host `libcuda.so.1` directly via `DT_NEEDED: libcuda.so.1`; it does not invoke the standalone `cuda-checkpoint` CLI binary.
- **IMPORTANT - Local Test-Only / Non-Redistributable `cuinterpose-gpu-runner` Build Stage**:
  - The optional Docker build target **`cuinterpose-gpu-runner`** (`FROM ${CUDA_HEADERS_IMAGE} AS cuinterpose-gpu-runner` in [`Dockerfile`](./Dockerfile)) inherits directly from `nvcr.io/nvidia/cuda-dl-base:26.08-cuda13.4-devel-ubuntu24.04` (`-devel` image variant), which contains NVIDIA CUDA development tools and headers that are **not** all listed as redistributable components under the NVIDIA CUDA EULA Attachment A.
  - **`cuinterpose-gpu-runner` (and `cuinterpose-gpu-tests`) is strictly for local multi-GPU hardware regression testing (`make gpu-tests`) and MUST NOT be distributed, shared, or pushed to shared or external container registries.** Only the `runtime` image stage (built `FROM ubuntu:24.04`) is eligible for cluster deployment or distribution.

---

## 4. Ubuntu `24.04` Runtime Shared Libraries, OS Utilities & Ephemeral Build-Stage Tooling

### 4.1 Runtime Container Stage (`ubuntu:24.04`) Shared Libraries & OS Utilities

The `runtime` container image stage starts from official Canonical `ubuntu:24.04` (`noble`) and installs the following shared libraries (with `criu` and `cuda-checkpoint-helper` runtime dependencies copied into `/snapshot-binaries/{libc,lib}` and mapped file-by-file in `/legal/snapshot-binaries-dpkg-manifest.txt`, and explicitly installed `runtime` packages recorded in `/legal/runtime-dpkg-manifest.txt`; all 5 Go binaries are compiled statically with `CGO_ENABLED=0`, `criu-pinned-exec` and `criu-agent-nsenter` are compiled statically against Ubuntu `24.04` `musl`, and `/snapshot-binaries/` is never mounted into workload containers) and standard OS utilities. Full Debian/Ubuntu copyright files for every package backing `/snapshot-binaries/{libc,lib}` and every explicitly installed `runtime` package are copied into `/legal/THIRD_PARTY_NOTICES/`.

| Ubuntu `24.04` Package | Installed Files / Shared Objects | Upstream License (`SPDX`) | Runtime Usage & Linkage Scope |
| :--- | :--- | :--- | :--- |
| **`libc6`** (`glibc 2.39`, source `glibc`) | `/snapshot-binaries/libc/` contains only `ld-linux-x86-64.so.2`, `libc.so.6`, `libm.so.6` | `LGPL-2.1-or-later` | Dynamic C library for `criu`, `cuda-checkpoint-helper`, `ns-bind-mount`, `libcuinterpose.so`, `libcuinterpose_core.so`, `libhibernaut_nccl_gate.so`, and OS utilities (dynamic linking permitted under `LGPL-2.1+`). `criu-pinned-exec` and `criu-agent-nsenter` link statically against `musl`, not `glibc`. |
| **`libgnutls30t64`** (source `gnutls28`; transitive `libp11-kit0`, `libidn2-0`, `libunistring5`, `libtasn1-6`, `libffi8`) | `libgnutls.so.30` (plus `libp11-kit.so.0`, `libidn2.so.0`, `libunistring.so.5`, `libtasn1.so.6`, `libffi.so.8`) | `LGPL-2.1-or-later` (`libp11-kit0`: `BSD-3-Clause`; `libidn2-0` / `libunistring5`: `LGPL-3.0-or-later OR GPL-2.0-or-later`; `libffi8`: `MIT`) | Dynamically linked solely by the `GPL-2.0-only` `criu` subprocess and copied into `/snapshot-binaries/lib/`. |
| **`libffi8`** (source `libffi`) | `libffi.so.8` | `MIT` | Transitive dependency of `libp11-kit0` / `libgnutls30t64`, copied into `/snapshot-binaries/lib/` for the `criu` subprocess. |
| **`libgmp10`** (source `gmp`) | `libgmp.so.10` | `LGPL-3.0-or-later OR GPL-2.0-or-later` | Transitive dependency of `libgnutls30t64` / `libhogweed6t64`, copied into `/snapshot-binaries/lib/` and dynamically linked solely into the `criu` subprocess. |
| **`libnettle8t64`** & **`libhogweed6t64`** (source `nettle`) | `libnettle.so.8`, `libhogweed.so.6` | `LGPL-3.0-or-later OR GPL-2.0-or-later` | Cryptographic primitives for `libgnutls30t64`, copied into `/snapshot-binaries/lib/` and dynamically linked solely into the `criu` subprocess. |
| **`libnftables1`** (source `nftables`) | `libnftables.so.1` | `GPL-2.0-only` | Dynamically linked solely by the `GPL-2.0-only` `criu` subprocess and copied into `/snapshot-binaries/lib/` (network lock subsystem; Hibernaut enforces `NETWORK_LOCK_SKIP` during restore). |
| **`libnftnl11`** (source `libnftnl`) | `libnftnl.so.11` | `GPL-2.0-or-later` | Transitive netlink dependency of `libnftables1`, copied into `/snapshot-binaries/lib/` for the `criu` subprocess. |
| **`libxtables12`** (source `iptables`) | `libxtables.so.12` | `GPL-2.0-only` (copyright file also includes `GPL-2.0-or-later`, `Artistic`, and custom stanzas) | Transitive dependency of `libnftables1`, copied into `/snapshot-binaries/lib/` for the `criu` subprocess. |
| **`libmnl0`** (source `libmnl`) | `libmnl.so.0` | `LGPL-2.1-or-later` (`debian/*`: `GPL-2.0-or-later`) | Transitive netlink dependency of `libnftables1` / `libnftnl11`, copied into `/snapshot-binaries/lib/` for the `criu` subprocess. |
| **`libjansson4`** (source `jansson`) | `libjansson.so.4` | `MIT` | Transitive JSON dependency of `libnftables1`, copied into `/snapshot-binaries/lib/` for the `criu` subprocess. |
| **`libnl-3-200`** (source `libnl3`) | `libnl-3.so.200` | `LGPL-2.1-only` | Netlink socket library dynamically linked solely by the `criu` subprocess and copied into `/snapshot-binaries/lib/`. |
| **`libnl-route-3-200`** (source `libnl3`) | `libnl-route-3.so.200` | `LGPL-2.1-only` | Installed via `apt` in the `runtime` stage; not linked by `criu` and absent from `/snapshot-binaries/lib/`. |
| **`libacl1`** (source `acl`) | `libacl.so.1` | `LGPL-2.1-or-later` | POSIX ACL shared library dynamically linked by `tar` (not linked by `criu` and absent from `/snapshot-binaries/lib/`). |
| **`libcap2`** (source `libcap2`) | `libcap.so.2` | `BSD-3-Clause OR GPL-2.0-only` | Linux capabilities shared library installed via `apt` in the `runtime` stage (not linked by `criu` and absent from `/snapshot-binaries/lib/`). |
| **`libbsd0`** (and transitive `libmd0`) | `libbsd.so.0`, `libmd.so.0` | `BSD-3-Clause AND ISC AND MIT` (`libmd0`: `BSD-2-Clause / BSD-3-Clause / ISC / Beerware / Public Domain`) | Utility functions from BSD systems dynamically linked by `criu` and copied into `/snapshot-binaries/lib/`. |
| **`libprotobuf-c1`** | `libprotobuf-c.so.1` | `BSD-2-Clause` | Protocol Buffers C runtime library dynamically linked by `criu` and copied into `/snapshot-binaries/lib/`. |
| **`libprotobuf32t64`** | `libprotobuf.so.32` | `BSD-3-Clause` | Protocol Buffers C++ runtime library installed via `apt` in the `runtime` stage (not linked by `criu` and absent from `/snapshot-binaries/lib/`). |
| **`libnet1`** | `libnet.so.1` | `BSD-2-Clause` (also contains `BSD-3-Clause` and `BSD-4-Clause` stanzas in `/usr/share/doc/libnet1/copyright`) | Packet construction library dynamically linked by `criu` and copied into `/snapshot-binaries/lib/`. |
| **`libselinux1`** (and transitive `libpcre2-8-0`) | `libselinux.so.1`, `libpcre2-8.so.0` | `Public Domain` (`libpcre2-8-0`: `BSD-3-Clause`) | SELinux label inspection library dynamically linked by `tar` (not linked by `criu`; neither `libselinux.so.1` nor `libpcre2-8.so.0` is copied into `/snapshot-binaries/lib/`). |
| **`ca-certificates`** (source `ca-certificates`) | `/etc/ssl/certs/ca-certificates.crt` | `MPL-2.0 AND GPL-2.0-or-later` | Standard root CA bundle for HTTPS connections to Google Cloud Storage, STS, and `kube-apiserver`. |
| **`tar`** (GNU `tar`, source `tar`) | `/bin/tar` | `GPL-3.0-or-later` | Invoked strictly at arm's length as a separate CLI subprocess (`exec.Command`) in `hibernaut-agent` during **capture** for writable container OverlayFS `upperdir` / Pod-local `emptyDir` diff archiving (`rootfs-diff.tar`) and `/dev/shm` `tmpfs` archiving. Bulk RAM (`pages-*.img`) and GPU VRAM (`carriers/*.bin`) stream directly with zero `tar` involvement; `/snapshot-binaries/tar` is omitted from the runtime bundle, and all restore-path tar streams (`rootfs-diff.tar` and CRIU `tmpfs` images via `nsrestore --extract-criu-tmpfs-fd`) extract in pure Go via `archive/tar` + `os.OpenRoot`. |
| **`gzip`** (GNU `gzip`) | `/usr/bin/gzip` | `GPL-3.0-or-later` | Pre-installed standard Ubuntu `24.04` OS utility kept as a fallback for `/dev/shm` `tmpfs` archiving (`tmpfs-*.tar.gz`) during **capture**. By default, `hibernaut-agent` prepends `/usr/local/libexec/hibernaut-criu-bin` to the `criu swrk` dump `PATH` so `/bin/tar --gzip` invokes Hibernaut's static `CGO_ENABLED=0` Go binary `hibernaut-gzip` (`Apache-2.0`, installed at `/usr/local/libexec/hibernaut-criu-bin/gzip`, using `github.com/klauspost/compress/gzip`; `/snapshot-binaries/gzip` is omitted from the runtime bundle). GNU `gzip` is invoked strictly at arm's length as a separate CLI process only when `HIBERNAUT_FAST_TMPFS_GZIP` is disabled (`false`, `0`, `off`, or `no`) or when `hibernaut-gzip` delegates unsupported flags, `-df`, or positional file arguments to `/usr/bin/gzip` (or `/bin/gzip`) via `exec`. Never linked into any Go or Rust binary, and never invoked during warm restore (`nsrestore --extract-criu-tmpfs-fd` decompresses `gzip` streams in pure Go via `compress/gzip`). |
| **`util-linux`** (and `libuuid1`, source `util-linux`) | `/usr/bin/nsenter`, `/usr/bin/mount`, `/usr/bin/umount`, `/usr/bin/mountpoint`, `libuuid.so.1` | `GPL-2.0-or-later AND LGPL-2.1-or-later AND BSD-3-Clause` (`libuuid1`: `BSD-3-Clause`) | Separate OS CLI utilities used by `hibernaut-agent-entrypoint.sh` and `hibernaut-agent` host mount setup (CLI binaries are not copied into `/snapshot-binaries/`). `libuuid1` (`libuuid.so.1`, `BSD-3-Clause`, source package `util-linux`) is explicitly installed, version-aligned between the `bundle` and `runtime` stages, and copied into `/snapshot-binaries/lib/` for the `criu` subprocess. |

For image releases, `hibernaut-v<VERSION>-legal-and-gpl-source.tar.gz` bundles matching Ubuntu `24.04` source packages (`.dsc` plus all referenced source tarballs, such as `.orig.tar.*`, `.debian.tar.*`, native `.tar.xz`, and any `.asc` signatures, verified against `.dsc` `Source`/`Version` headers and SHA-256 checksums) for 17 required source packages: all 12 GPL/LGPL source packages backing `/snapshot-binaries/{libc,lib}` (`glibc`, `gnutls28`, `gmp`, `nettle`, `libidn2`, `libunistring`, `libtasn1-6`, `nftables`, `libnftnl`, `iptables`, `libmnl`, and `libnl3`), checked against `/legal/snapshot-binaries-dpkg-manifest.txt`, plus the 5 unmodified Ubuntu `24.04` `noble/main` runtime `apt` source packages (`ca-certificates`, `acl` for `libacl1`, `libcap2`, `tar`, and `util-linux`), cross-checked against `/legal/runtime-dpkg-manifest.txt` and `dpkg-manifest.txt`, along with any additional copyleft/MPL-referenced source package detected dynamically in either manifest.

### 4.2 Ephemeral Build-Stage Tooling & Statically Linked Runtime Standard Libraries

- **`patchelf` and `binutils` (`readelf`, `objdump`, `ld`, `as`, `strings` - `GPL-3.0-or-later`)**: Used strictly inside ephemeral Docker build stages (`c-helper-builder`, `criu-builder`, `cuinterpose-builder`, and `bundle`) to compile artifacts, verify `libhibernaut_nccl_gate.so` `dlsym` tail-call and `DT_NEEDED` invariants, verify absence of `glibc` markers on static `musl` helpers, and rewrite/verify ELF `PT_INTERP` and `DT_RUNPATH` headers under `/snapshot-binaries/`. Excluded from the final `runtime` image.
- **GNU Compiler Collection (`GPL-3.0-or-later WITH GCC-exception-3.1`)**: `gcc:15.2.0` (`gcc:15.2.0-bookworm`) is copied only into `cuinterpose-builder` (for `musttail` support in `frontend.c`); `c-helper-builder` and `criu-builder` use Ubuntu `24.04` `build-essential` (`GCC 13.3.0`). Eligible target libraries link under the GCC Runtime Library Exception. Compiler toolchains are excluded from the final `runtime` image.
- **Go Toolchain & Standard Library (`1.27.5` - `BSD-3-Clause`)**: The Go compiler toolchain stays in the ephemeral `go-builder` stage and is excluded from the final `runtime` image. The Go standard library is statically linked into all 5 shipped Go binaries: `hibernaut-controller`, `hibernaut-agent`, `hibernaut-gzip` (installed at `/usr/local/libexec/hibernaut-criu-bin/gzip`), `nsrestore`, and `snapshot-restore-proxy` (`CGO_ENABLED=0`); the full Go `LICENSE` (and `PATENTS`, when present) is bundled at `/legal/THIRD_PARTY_NOTICES/go-stdlib/`.
- **Rust Toolchain & Standard Library (`rust:1.100.0-slim-bookworm` - `Apache-2.0 OR MIT`)**: The Rust `1.100.0` compiler toolchain (`rustc 1.100.0`, `cargo`, `rustfmt`, `clippy`) stays in the ephemeral `cuinterpose-builder` stage and is excluded from the final `runtime` image. The **Rust `1.100.0` standard library is statically linked** into `libcuinterpose_core.so`, `cuinterpose-coordinator`, and `cuinterpose-launch`; its full `COPYRIGHT`, `LICENSE-APACHE`, `LICENSE-MIT`, and (when present) toolchain `COPYRIGHT-library.html` / `licenses/` are bundled at `/legal/THIRD_PARTY_NOTICES/rust-stdlib/`.
- **`musl libc` (`MIT`) - Rust Self-Contained Target**: Rust `1.100.0`'s bundled self-contained `x86_64-unknown-linux-musl` target (`musl 1.2.5`) is statically linked into `cuinterpose-coordinator` and `cuinterpose-launch` so both binaries contain zero `PT_INTERP` dynamic loader dependency (Debian `bookworm` `musl-tools` inside `cuinterpose-builder` stays build-stage only). Its full `COPYRIGHT` notice is vendored at `third_party/musl/COPYRIGHT` and bundled at `/legal/THIRD_PARTY_NOTICES/musl-rust-self-contained/COPYRIGHT`.
- **`musl libc` (`MIT`) - Ubuntu `24.04` `musl-tools` / `musl-dev`**: Ubuntu `24.04` `musl` / `musl-dev` / `musl-tools` (`1.2.4-2`, `musl-gcc -static`) in `c-helper-builder` statically links `criu-pinned-exec` and `criu-agent-nsenter` with zero `glibc` dependency (verified at build time via `readelf` and `strings`). The exact `dpkg-query` package versions and copyright files are bundled at `/legal/THIRD_PARTY_NOTICES/musl-ubuntu/`.

### 4.3 Ubuntu `24.04` (`noble`, `sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09`) Base Image System Packages Statement

In addition to the packages explicitly installed by [`Dockerfile`](./Dockerfile) and listed in Section 4.1 above, the `runtime` container image inherits the standard, unmodified Canonical Ubuntu `24.04` LTS (`noble`, pinned to `ubuntu:24.04@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09`) minimal base OS userland (such as `bash`, `coreutils`, `dash`, `findutils`, `grep`, `gzip`, `sed`, `libgcc-s1`, `libstdc++6`, `libsystemd0`, `libudev1`, `libzstd1`, `zlib1g`, and related base system packages). None of these Canonical Ubuntu base image packages are modified by Google or linked into first-party Go or Rust binaries, and each package remains governed by its respective upstream open-source license and copyright file bundled inside the container image at `/usr/share/doc/<package>/copyright` (with corresponding source packages available from standard Canonical Ubuntu `24.04` `noble` archives).

---

## 5. External Go Module Dependencies (`108` Unique Modules Across 3 `go.mod` Files)

All 5 shipped Go binaries (`hibernaut-controller`, `hibernaut-agent`, `hibernaut-gzip`, `nsrestore`, `snapshot-restore-proxy`) are compiled from the three Go modules in this workspace ([`go.mod`](./go.mod), [`third_party/ai-dynamo-snapshot/api/go.mod`](./third_party/ai-dynamo-snapshot/api/go.mod), and [`third_party/ai-dynamo-snapshot/agent/go.mod`](./third_party/ai-dynamo-snapshot/agent/go.mod)). Across all three `go.mod` files, there are **`108` unique external Go modules declared** (**`101` linked** into the 5 shipped Linux binaries; **`7` not linked** into shipped binaries, flagged below: `go-winio`, `hcsshim`, `containerd/cgroups/v3`, `google/go-cmp`, `pkg/errors`, `stretchr/testify`, and `go.opentelemetry.io/otel/sdk`). Of the `108` declared modules, `107` are under permissive `Apache-2.0` / `BSD-3-Clause` / `BSD-2-Clause` / `MIT` / `ISC` licenses, and `1` (`github.com/cyphar/filepath-securejoin` `v0.7.0`) is under `BSD-3-Clause AND MPL-2.0` (source pointer and full `MPL-2.0` text in Section 5.1 below). Full license and notice files for all Go modules are bundled inside the runtime image under `/legal/THIRD_PARTY_NOTICES/go-modules/`.

| # | Go Module | Version | License (`SPDX`) | Copyright / Attribution | `go.mod` Scope | Upstream Source |
| :---: | :--- | :--- | :--- | :--- | :---: | :--- |
| 1 | `github.com/Microsoft/go-winio` | `v0.6.3-0.20251027160822-ad3df93bed29` | `MIT` | Copyright (c) 2015 Microsoft | `root, agent` (not linked in shipped binaries) | https://github.com/Microsoft/go-winio |
| 2 | `github.com/Microsoft/hcsshim` | `v0.15.0-rc.4` | `MIT` | Copyright (c) 2015 Microsoft | `root, agent` (not linked in shipped binaries) | https://github.com/Microsoft/hcsshim |
| 3 | `github.com/aperturerobotics/protobuf-go-lite` | `v0.19.0` | `BSD-3-Clause` | Copyright (c) 2024-2025 Aperture Robotics, LLC. All rights reserved. | `root, agent` | https://github.com/aperturerobotics/protobuf-go-lite |
| 4 | `github.com/cespare/xxhash/v2` | `v2.3.0` | `MIT` | Copyright (c) 2016 Caleb Spare | `root, agent` | https://github.com/cespare/xxhash |
| 5 | `github.com/checkpoint-restore/go-criu/v8` | `v8.5.0` | `Apache-2.0` | Copyright checkpoint-restore Contributors | `root, agent` | https://github.com/checkpoint-restore/go-criu |
| 6 | `github.com/containerd/cgroups/v3` | `v3.1.3` | `Apache-2.0` | Copyright The containerd Authors | `root, agent` (not linked in shipped binaries) | https://github.com/containerd/cgroups |
| 7 | `github.com/containerd/containerd/api` | `v1.12.0` | `Apache-2.0` | Copyright The containerd Authors | `root, agent` | https://github.com/containerd/containerd |
| 8 | `github.com/containerd/containerd/v2` | `v2.4.2` | `Apache-2.0` | Copyright 2012-2015 Docker, Inc. | `root, agent` | https://github.com/containerd/containerd |
| 9 | `github.com/containerd/continuity` | `v0.5.0` | `Apache-2.0` | Copyright The containerd Authors | `root, agent` | https://github.com/containerd/continuity |
| 10 | `github.com/containerd/errdefs` | `v1.0.0` | `Apache-2.0` | Copyright The containerd Authors | `root, agent` | https://github.com/containerd/errdefs |
| 11 | `github.com/containerd/errdefs/pkg` | `v0.3.0` | `Apache-2.0` | Copyright The containerd Authors | `root, agent` | https://github.com/containerd/errdefs |
| 12 | `github.com/containerd/fifo` | `v1.1.0` | `Apache-2.0` | Copyright The containerd Authors | `root, agent` | https://github.com/containerd/fifo |
| 13 | `github.com/containerd/log` | `v0.2.0` | `Apache-2.0` | Copyright The containerd Authors | `root, agent` | https://github.com/containerd/log |
| 14 | `github.com/containerd/log/otel` | `v0.1.0` | `Apache-2.0` | Copyright The containerd Authors | `root, agent` | https://github.com/containerd/log |
| 15 | `github.com/containerd/platforms` | `v1.0.0-rc.5` | `Apache-2.0` | Copyright The containerd Authors | `root, agent` | https://github.com/containerd/platforms |
| 16 | `github.com/containerd/plugin` | `v1.1.0` | `Apache-2.0` | Copyright The containerd Authors | `root, agent` | https://github.com/containerd/plugin |
| 17 | `github.com/containerd/ttrpc` | `v1.2.9` | `Apache-2.0` | Copyright The containerd Authors | `root, agent` | https://github.com/containerd/ttrpc |
| 18 | `github.com/containerd/typeurl/v2` | `v2.3.0` | `Apache-2.0` | Copyright The containerd Authors | `root, agent` | https://github.com/containerd/typeurl |
| 19 | `github.com/cyphar/filepath-securejoin` | `v0.7.0` | `BSD-3-Clause AND MPL-2.0` | Copyright (C) 2014-2015 Docker Inc & Go Authors. All rights reserved. | `root, agent` | https://github.com/cyphar/filepath-securejoin |
| 20 | `github.com/davecgh/go-spew` | `v1.1.2-0.20180830191138-d8f796af33cc` | `ISC` | Copyright (c) 2012-2016 Dave Collins <dave@davec.name> | `root, agent` | https://github.com/davecgh/go-spew |
| 21 | `github.com/distribution/reference` | `v0.6.0` | `Apache-2.0` | Copyright distribution Contributors | `root, agent` | https://github.com/distribution/reference |
| 22 | `github.com/emicklei/go-restful/v3` | `v3.13.0` | `MIT` | Copyright (c) 2012,2013 Ernest Micklei | `root, agent` | https://github.com/emicklei/go-restful |
| 23 | `github.com/felixge/httpsnoop` | `v1.1.0` | `MIT` | Copyright (c) 2016 Felix Geisendörfer (felix@debuggable.com) | `root, agent` | https://github.com/felixge/httpsnoop |
| 24 | `github.com/fxamacker/cbor/v2` | `v2.9.4` | `MIT` | Copyright (c) 2019-present Faye Amacker | `root, api, agent` | https://github.com/fxamacker/cbor |
| 25 | `github.com/go-logr/logr` | `v1.4.4` | `Apache-2.0` | Copyright go-logr Contributors | `root, api, agent` | https://github.com/go-logr/logr |
| 26 | `github.com/go-logr/stdr` | `v1.2.2` | `Apache-2.0` | Copyright go-logr Contributors | `root, agent` | https://github.com/go-logr/stdr |
| 27 | `github.com/go-logr/zapr` | `v1.3.0` | `Apache-2.0` | Copyright go-logr Contributors | `root, agent` | https://github.com/go-logr/zapr |
| 28 | `github.com/go-openapi/jsonpointer` | `v1.0.0` | `Apache-2.0` | Copyright 2015-2025 go-swagger maintainers | `root, agent` | https://github.com/go-openapi/jsonpointer |
| 29 | `github.com/go-openapi/jsonreference` | `v1.0.0` | `Apache-2.0` | Copyright 2015-2025 go-swagger maintainers | `root, agent` | https://github.com/go-openapi/jsonreference |
| 30 | `github.com/go-openapi/swag` | `v0.27.1` | `Apache-2.0` | Copyright go-openapi Contributors | `root, agent` | https://github.com/go-openapi/swag |
| 31 | `github.com/go-openapi/swag/cmdutils` | `v0.27.1` | `Apache-2.0` | Copyright go-openapi Contributors | `root, agent` | https://github.com/go-openapi/swag |
| 32 | `github.com/go-openapi/swag/conv` | `v0.27.1` | `Apache-2.0` | Copyright go-openapi Contributors | `root, agent` | https://github.com/go-openapi/swag |
| 33 | `github.com/go-openapi/swag/fileutils` | `v0.27.1` | `Apache-2.0` | Copyright go-openapi Contributors | `root, agent` | https://github.com/go-openapi/swag |
| 34 | `github.com/go-openapi/swag/jsonutils` | `v0.27.1` | `Apache-2.0` | Copyright go-openapi Contributors | `root, agent` | https://github.com/go-openapi/swag |
| 35 | `github.com/go-openapi/swag/loading` | `v0.27.1` | `Apache-2.0` | Copyright go-openapi Contributors | `root, agent` | https://github.com/go-openapi/swag |
| 36 | `github.com/go-openapi/swag/mangling` | `v0.27.1` | `Apache-2.0` | Copyright go-openapi Contributors | `root, agent` | https://github.com/go-openapi/swag |
| 37 | `github.com/go-openapi/swag/netutils` | `v0.27.1` | `Apache-2.0` | Copyright go-openapi Contributors | `root, agent` | https://github.com/go-openapi/swag |
| 38 | `github.com/go-openapi/swag/pools` | `v0.27.1` | `Apache-2.0` | Copyright go-openapi Contributors | `root, agent` | https://github.com/go-openapi/swag |
| 39 | `github.com/go-openapi/swag/stringutils` | `v0.27.1` | `Apache-2.0` | Copyright go-openapi Contributors | `root, agent` | https://github.com/go-openapi/swag |
| 40 | `github.com/go-openapi/swag/typeutils` | `v0.27.1` | `Apache-2.0` | Copyright go-openapi Contributors | `root, agent` | https://github.com/go-openapi/swag |
| 41 | `github.com/go-openapi/swag/yamlutils` | `v0.27.1` | `Apache-2.0` | Copyright go-openapi Contributors | `root, agent` | https://github.com/go-openapi/swag |
| 42 | `github.com/google/gnostic-models` | `v0.7.0` | `Apache-2.0` | Copyright google Contributors | `root, agent` | https://github.com/google/gnostic-models |
| 43 | `github.com/google/go-cmp` | `v0.7.0` | `BSD-3-Clause` | Copyright (c) 2017 The Go Authors. All rights reserved. | `root` (not linked in shipped binaries) | https://github.com/google/go-cmp |
| 44 | `github.com/google/nftables` | `v0.3.0` | `Apache-2.0` | Copyright 2018 Google LLC | `root` | https://github.com/google/nftables |
| 45 | `github.com/google/uuid` | `v1.6.0` | `BSD-3-Clause` | Copyright (c) 2009,2014 Google Inc. All rights reserved. | `root, agent` | https://github.com/google/uuid |
| 46 | `github.com/json-iterator/go` | `v1.1.12` | `MIT` | Copyright (c) 2016 json-iterator | `root, api, agent` | https://github.com/json-iterator/go |
| 47 | `github.com/klauspost/compress` | `v1.20.2` | `Apache-2.0 / BSD-3-Clause / MIT` | Copyright (c) 2012 The Go Authors. All rights reserved. | `root, agent` | https://github.com/klauspost/compress |
| 48 | `github.com/mdlayher/netlink` | `v1.7.3-0.20250113171957-fbb4dce95f42` | `MIT` | Copyright (C) 2016-2022 Matt Layher | `root` | https://github.com/mdlayher/netlink |
| 49 | `github.com/mdlayher/socket` | `v0.6.0` | `MIT` | Copyright (c) 2021 Matt Layher | `root` | https://github.com/mdlayher/socket |
| 50 | `github.com/moby/locker` | `v1.0.1` | `Apache-2.0` | Copyright 2013-2018 Docker, Inc. | `root, agent` | https://github.com/moby/locker |
| 51 | `github.com/moby/sys/mountinfo` | `v0.7.3` | `Apache-2.0` | Copyright The Moby Authors | `root, agent` | https://github.com/moby/sys |
| 52 | `github.com/moby/sys/signal` | `v0.7.1` | `Apache-2.0` | Copyright The Moby Authors | `root, agent` | https://github.com/moby/sys |
| 53 | `github.com/moby/sys/user` | `v0.4.1` | `Apache-2.0` | Copyright The Moby Authors | `root, agent` | https://github.com/moby/sys |
| 54 | `github.com/moby/sys/userns` | `v0.2.1` | `Apache-2.0` | Copyright The Moby Authors | `root, agent` | https://github.com/moby/sys |
| 55 | `github.com/modern-go/concurrent` | `v0.0.0-20180306012644-bacd9c7ef1dd` | `Apache-2.0` | Copyright modern-go Contributors | `root, api, agent` | https://github.com/modern-go/concurrent |
| 56 | `github.com/modern-go/reflect2` | `v1.0.3-0.20250322232337-35a7c28c31ee` | `Apache-2.0` | Copyright modern-go Contributors | `root, api, agent` | https://github.com/modern-go/reflect2 |
| 57 | `github.com/munnerz/goautoneg` | `v0.0.0-20191010083416-a7dc8b61c822` | `BSD-3-Clause` | Copyright (c) 2011, Open Knowledge Foundation Ltd. | `root, agent` | https://github.com/munnerz/goautoneg |
| 58 | `github.com/opencontainers/go-digest` | `v1.0.0` | `Apache-2.0` | Copyright 2019, 2020 OCI Contributors | `root, api, agent` | https://github.com/opencontainers/go-digest |
| 59 | `github.com/opencontainers/image-spec` | `v1.1.1` | `Apache-2.0` | Copyright 2016 The Linux Foundation. | `root, agent` | https://github.com/opencontainers/image-spec |
| 60 | `github.com/opencontainers/runtime-spec` | `v1.3.0` | `Apache-2.0` | Copyright 2015 The Linux Foundation. | `root, agent` | https://github.com/opencontainers/runtime-spec |
| 61 | `github.com/pierrec/lz4/v4` | `v4.1.33` | `BSD-3-Clause` | Copyright (c) 2015, Pierre Curto | `root, agent` | https://github.com/pierrec/lz4 |
| 62 | `github.com/pkg/errors` | `v0.9.1` | `BSD-2-Clause` | Copyright (c) 2015, Dave Cheney <dave@cheney.net> | `root, agent` (not linked in shipped binaries) | https://github.com/pkg/errors |
| 63 | `github.com/pmezard/go-difflib` | `v1.0.1-0.20181226105442-5d4384ee4fb2` | `BSD-3-Clause` | Copyright (c) 2013, Patrick Mezard | `root` | https://github.com/pmezard/go-difflib |
| 64 | `github.com/prometheus/procfs` | `v0.23.0` | `Apache-2.0` | Copyright 2014-2015 The Prometheus Authors | `root, agent` | https://github.com/prometheus/procfs |
| 65 | `github.com/sirupsen/logrus` | `v1.10.2` | `MIT` | Copyright (c) 2014 Simon Eskildsen | `root, agent` | https://github.com/sirupsen/logrus |
| 66 | `github.com/stretchr/testify` | `v1.12.1` | `MIT` | Copyright (c) 2012-2020 Mat Ryer, Tyler Bunnell and contributors. | `root, api, agent` (not linked in shipped binaries) | https://github.com/stretchr/testify |
| 67 | `github.com/vishvananda/netlink` | `v1.3.1` | `Apache-2.0` | Copyright 2014 Vishvananda Ishaya | `root` | https://github.com/vishvananda/netlink |
| 68 | `github.com/vishvananda/netns` | `v0.0.5` | `Apache-2.0` | Copyright 2014 Vishvananda Ishaya | `root` | https://github.com/vishvananda/netns |
| 69 | `github.com/x448/float16` | `v0.8.4` | `MIT` | Copyright (c) 2019 Montgomery Edwards⁴⁴⁸ and Faye Amacker | `root, api, agent` | https://github.com/x448/float16 |
| 70 | `go.opentelemetry.io/auto/sdk` | `v1.2.1` | `Apache-2.0` | Copyright The OpenTelemetry Authors | `root, agent` | https://go.opentelemetry.io/auto/sdk |
| 71 | `go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc` | `v0.71.0` | `Apache-2.0 / BSD-3-Clause` | Copyright 2009 The Go Authors. | `root, agent` | https://go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc |
| 72 | `go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp` | `v0.71.0` | `Apache-2.0 / BSD-3-Clause` | Copyright 2009 The Go Authors. | `root, agent` | https://go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp |
| 73 | `go.opentelemetry.io/otel` | `v1.47.0` | `Apache-2.0 / BSD-3-Clause` | Copyright 2009 The Go Authors. | `root, agent` | https://go.opentelemetry.io/otel |
| 74 | `go.opentelemetry.io/otel/log` | `v1.47.0` | `Apache-2.0 / BSD-3-Clause` | Copyright 2009 The Go Authors. | `root, agent` | https://go.opentelemetry.io/otel/log |
| 75 | `go.opentelemetry.io/otel/metric` | `v1.47.0` | `Apache-2.0 / BSD-3-Clause` | Copyright 2009 The Go Authors. | `root, agent` | https://go.opentelemetry.io/otel/metric |
| 76 | `go.opentelemetry.io/otel/sdk` | `v1.47.0` | `Apache-2.0 / BSD-3-Clause` | Copyright 2009 The Go Authors. | `root, agent` (not linked in shipped binaries) | https://go.opentelemetry.io/otel/sdk |
| 77 | `go.opentelemetry.io/otel/trace` | `v1.47.0` | `Apache-2.0 / BSD-3-Clause` | Copyright 2009 The Go Authors. | `root, agent` | https://go.opentelemetry.io/otel/trace |
| 78 | `go.uber.org/multierr` | `v1.11.0` | `MIT` | Copyright (c) 2017-2021 Uber Technologies, Inc. | `root, agent` | https://github.com/uber-go/multierr |
| 79 | `go.uber.org/zap` | `v1.28.0` | `MIT` | Copyright (c) 2016-2024 Uber Technologies, Inc. | `root, agent` | https://github.com/uber-go/zap |
| 80 | `go.yaml.in/yaml/v2` | `v2.4.4` | `Apache-2.0 / MIT` | Copyright (c) 2006 Kirill Simonov | `root, api, agent` | https://github.com/yaml/go-yaml |
| 81 | `go.yaml.in/yaml/v3` | `v3.0.5` | `Apache-2.0 / MIT` | Copyright (c) 2006-2010 Kirill Simonov | `root, agent` | https://github.com/yaml/go-yaml |
| 82 | `golang.org/x/net` | `v0.64.0` | `BSD-3-Clause` | Copyright 2009 The Go Authors. | `root, api, agent` | https://cs.opensource.google/go/x/net |
| 83 | `golang.org/x/oauth2` | `v0.36.0` | `BSD-3-Clause` | Copyright 2009 The Go Authors. | `root, agent` | https://cs.opensource.google/go/x/oauth2 |
| 84 | `golang.org/x/sync` | `v0.25.0` | `BSD-3-Clause` | Copyright 2009 The Go Authors. | `root, agent` | https://cs.opensource.google/go/x/sync |
| 85 | `golang.org/x/sys` | `v0.50.0` | `BSD-3-Clause` | Copyright 2009 The Go Authors. | `root, agent` | https://cs.opensource.google/go/x/sys |
| 86 | `golang.org/x/term` | `v0.48.0` | `BSD-3-Clause` | Copyright 2009 The Go Authors. | `root, agent` | https://cs.opensource.google/go/x/term |
| 87 | `golang.org/x/text` | `v0.44.0` | `BSD-3-Clause` | Copyright 2009 The Go Authors. | `root, api, agent` | https://cs.opensource.google/go/x/text |
| 88 | `golang.org/x/time` | `v0.16.0` | `BSD-3-Clause` | Copyright 2009 The Go Authors. | `root, agent` | https://cs.opensource.google/go/x/time |
| 89 | `google.golang.org/genproto/googleapis/rpc` | `v0.0.0-20260825221802-da73d73af1c5` | `Apache-2.0` | Copyright Google LLC / The Go Authors | `root, agent` | https://github.com/googleapis/go-genproto |
| 90 | `google.golang.org/grpc` | `v1.85.0` | `Apache-2.0` | Copyright 2014 gRPC authors. | `root, agent` | https://github.com/grpc/grpc-go |
| 91 | `google.golang.org/protobuf` | `v1.36.12` | `BSD-3-Clause` | Copyright (c) 2018 The Go Authors. All rights reserved. | `root, agent` | https://github.com/protocolbuffers/protobuf-go |
| 92 | `gopkg.in/evanphx/json-patch.v4` | `v4.13.0` | `BSD-3-Clause` | Copyright (c) 2014, Evan Phoenix | `root, agent` | https://github.com/evanphx/json-patch |
| 93 | `gopkg.in/inf.v0` | `v0.9.1` | `BSD-3-Clause` | Copyright (c) 2012 Péter Surányi. Portions Copyright (c) 2009 The Go | `root, api, agent` | https://github.com/go-inf/inf |
| 94 | `gopkg.in/yaml.v3` | `v3.0.1` | `Apache-2.0 / MIT` | Copyright (c) 2006-2010 Kirill Simonov | `root, agent` | https://github.com/go-yaml/yaml |
| 95 | `k8s.io/api` | `v0.37.3` | `Apache-2.0` | Copyright The Kubernetes Authors | `root, api, agent` | https://github.com/kubernetes/api |
| 96 | `k8s.io/apimachinery` | `v0.37.3` | `Apache-2.0` | Copyright The Kubernetes Authors | `root, api, agent` | https://github.com/kubernetes/apimachinery |
| 97 | `k8s.io/client-go` | `v0.37.3` | `Apache-2.0` | Copyright The Kubernetes Authors | `root, agent` | https://github.com/kubernetes/client-go |
| 98 | `k8s.io/component-base` | `v0.37.3` | `Apache-2.0` | Copyright The Kubernetes Authors | `root, agent` | https://github.com/kubernetes/component-base |
| 99 | `k8s.io/cri-api` | `v0.37.3` | `Apache-2.0` | Copyright The Kubernetes Authors | `root, agent` | https://github.com/kubernetes/cri-api |
| 100 | `k8s.io/cri-client` | `v0.37.3` | `Apache-2.0` | Copyright The Kubernetes Authors | `root, agent` | https://github.com/kubernetes/cri-client |
| 101 | `k8s.io/klog/v2` | `v2.140.0` | `Apache-2.0` | Copyright The Kubernetes Authors | `root, api, agent` | https://github.com/kubernetes/klog |
| 102 | `k8s.io/kube-openapi` | `v0.0.0-20260721132016-d427ff9ee9ad` | `Apache-2.0` | Copyright The Kubernetes Authors | `root, api, agent` | https://github.com/kubernetes/kube-openapi |
| 103 | `k8s.io/kubelet` | `v0.37.3` | `Apache-2.0` | Copyright The Kubernetes Authors | `root, agent` | https://github.com/kubernetes/kubelet |
| 104 | `k8s.io/utils` | `v0.0.0-20260626114624-be93311217bd` | `Apache-2.0` | Copyright The Kubernetes Authors | `root, api, agent` | https://github.com/kubernetes/utils |
| 105 | `sigs.k8s.io/json` | `v0.0.0-20250730193827-2d320260d730` | `Apache-2.0 / BSD-3-Clause` | Copyright (c) 2009 The Go Authors. All rights reserved. | `root, api, agent` | https://github.com/kubernetes-sigs/json |
| 106 | `sigs.k8s.io/randfill` | `v1.0.0` | `Apache-2.0` | Copyright 2014 The gofuzz Authors | `root, api, agent` | https://github.com/kubernetes-sigs/randfill |
| 107 | `sigs.k8s.io/structured-merge-diff/v6` | `v6.4.2` | `Apache-2.0` | Copyright The Kubernetes Authors | `root, api, agent` | https://github.com/kubernetes-sigs/structured-merge-diff |
| 108 | `sigs.k8s.io/yaml` | `v1.6.0` | `Apache-2.0 / BSD-3-Clause / MIT` | Copyright (c) 2014 Sam Ghods | `root, agent` | https://github.com/kubernetes-sigs/yaml |

### 5.1 `github.com/cyphar/filepath-securejoin` (`v0.7.0`, `BSD-3-Clause AND MPL-2.0`) Source Pointer & Full `MPL-2.0` License Text

- **Module & Version**: `github.com/cyphar/filepath-securejoin` `v0.7.0` (direct dependency in `third_party/ai-dynamo-snapshot/agent/go.mod` and indirect in root `go.mod`)
- **Upstream Source Code Repository (MPL-2.0 Section 3.2(b) Notice)**: https://github.com/cyphar/filepath-securejoin (exact `v0.7.0` source tree: https://github.com/cyphar/filepath-securejoin/tree/v0.7.0). No modifications are made to `filepath-securejoin` by Google. For image releases, the verbatim `v0.7.0` module source is also bundled in `hibernaut-v<VERSION>-legal-and-gpl-source.tar.gz`.
- **Copyright**:
  - `BSD-3-Clause` files (root package: `doc.go`, `join.go`, `vfs.go`; plus `internal/consts/*.go`, `pathrs-lite/internal/gocompat/*.go`, `pathrs-lite/internal/kernelversion/*.go`): Copyright (C) 2014-2015 Docker Inc & Go Authors. All rights reserved. Copyright (C) 2017-2025 SUSE LLC. All rights reserved.
  - `MPL-2.0` files (`pathrs-lite/**`): Copyright (C) 2024-2025 Aleksa Sarai / SUSE LLC.

#### `filepath-securejoin` `BSD-3-Clause` License Text (`LICENSE.BSD`)

```text
Copyright (C) 2014-2015 Docker Inc & Go Authors. All rights reserved.
Copyright (C) 2017-2024 SUSE LLC. All rights reserved.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are
met:

   * Redistributions of source code must retain the above copyright
notice, this list of conditions and the following disclaimer.
   * Redistributions in binary form must reproduce the above
copyright notice, this list of conditions and the following disclaimer
in the documentation and/or other materials provided with the
distribution.
   * Neither the name of Google Inc. nor the names of its
contributors may be used to endorse or promote products derived from
this software without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
"AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
(INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
```

#### `filepath-securejoin` Full `Mozilla Public License Version 2.0` Text (`LICENSE.MPL-2.0`)

```text
Mozilla Public License Version 2.0
==================================

1. Definitions
--------------

1.1. "Contributor"
    means each individual or legal entity that creates, contributes to
    the creation of, or owns Covered Software.

1.2. "Contributor Version"
    means the combination of the Contributions of others (if any) used
    by a Contributor and that particular Contributor's Contribution.

1.3. "Contribution"
    means Covered Software of a particular Contributor.

1.4. "Covered Software"
    means Source Code Form to which the initial Contributor has attached
    the notice in Exhibit A, the Executable Form of such Source Code
    Form, and Modifications of such Source Code Form, in each case
    including portions thereof.

1.5. "Incompatible With Secondary Licenses"
    means

    (a) that the initial Contributor has attached the notice described
        in Exhibit B to the Covered Software; or

    (b) that the Covered Software was made available under the terms of
        version 1.1 or earlier of the License, but not also under the
        terms of a Secondary License.

1.6. "Executable Form"
    means any form of the work other than Source Code Form.

1.7. "Larger Work"
    means a work that combines Covered Software with other material, in
    a separate file or files, that is not Covered Software.

1.8. "License"
    means this document.

1.9. "Licensable"
    means having the right to grant, to the maximum extent possible,
    whether at the time of the initial grant or subsequently, any and
    all of the rights conveyed by this License.

1.10. "Modifications"
    means any of the following:

    (a) any file in Source Code Form that results from an addition to,
        deletion from, or modification of the contents of Covered
        Software; or

    (b) any new file in Source Code Form that contains any Covered
        Software.

1.11. "Patent Claims" of a Contributor
    means any patent claim(s), including without limitation, method,
    process, and apparatus claims, in any patent Licensable by such
    Contributor that would be infringed, but for the grant of the
    License, by the making, using, selling, offering for sale, having
    made, import, or transfer of either its Contributions or its
    Contributor Version.

1.12. "Secondary License"
    means either the GNU General Public License, Version 2.0, the GNU
    Lesser General Public License, Version 2.1, the GNU Affero General
    Public License, Version 3.0, or any later versions of those
    licenses.

1.13. "Source Code Form"
    means the form of the work preferred for making modifications.

1.14. "You" (or "Your")
    means an individual or a legal entity exercising rights under this
    License. For legal entities, "You" includes any entity that
    controls, is controlled by, or is under common control with You. For
    purposes of this definition, "control" means (a) the power, direct
    or indirect, to cause the direction or management of such entity,
    whether by contract or otherwise, or (b) ownership of more than
    fifty percent (50%) of the outstanding shares or beneficial
    ownership of such entity.

2. License Grants and Conditions
--------------------------------

2.1. Grants

Each Contributor hereby grants You a world-wide, royalty-free,
non-exclusive license:

(a) under intellectual property rights (other than patent or trademark)
    Licensable by such Contributor to use, reproduce, make available,
    modify, display, perform, distribute, and otherwise exploit its
    Contributions, either on an unmodified basis, with Modifications, or
    as part of a Larger Work; and

(b) under Patent Claims of such Contributor to make, use, sell, offer
    for sale, have made, import, and otherwise transfer either its
    Contributions or its Contributor Version.

2.2. Effective Date

The licenses granted in Section 2.1 with respect to any Contribution
become effective for each Contribution on the date the Contributor first
distributes such Contribution.

2.3. Limitations on Grant Scope

The licenses granted in this Section 2 are the only rights granted under
this License. No additional rights or licenses will be implied from the
distribution or licensing of Covered Software under this License.
Notwithstanding Section 2.1(b) above, no patent license is granted by a
Contributor:

(a) for any code that a Contributor has removed from Covered Software;
    or

(b) for infringements caused by: (i) Your and any other third party's
    modifications of Covered Software, or (ii) the combination of its
    Contributions with other software (except as part of its Contributor
    Version); or

(c) under Patent Claims infringed by Covered Software in the absence of
    its Contributions.

This License does not grant any rights in the trademarks, service marks,
or logos of any Contributor (except as may be necessary to comply with
the notice requirements in Section 3.4).

2.4. Subsequent Licenses

No Contributor makes additional grants as a result of Your choice to
distribute the Covered Software under a subsequent version of this
License (see Section 10.2) or under the terms of a Secondary License (if
permitted under the terms of Section 3.3).

2.5. Representation

Each Contributor represents that the Contributor believes its
Contributions are its original creation(s) or it has sufficient rights
to grant the rights to its Contributions conveyed by this License.

2.6. Fair Use

This License is not intended to limit any rights You have under
applicable copyright doctrines of fair use, fair dealing, or other
equivalents.

2.7. Conditions

Sections 3.1, 3.2, 3.3, and 3.4 are conditions of the licenses granted
in Section 2.1.

3. Responsibilities
-------------------

3.1. Distribution of Source Form

All distribution of Covered Software in Source Code Form, including any
Modifications that You create or to which You contribute, must be under
the terms of this License. You must inform recipients that the Source
Code Form of the Covered Software is governed by the terms of this
License, and how they can obtain a copy of this License. You may not
attempt to alter or restrict the recipients' rights in the Source Code
Form.

3.2. Distribution of Executable Form

If You distribute Covered Software in Executable Form then:

(a) such Covered Software must also be made available in Source Code
    Form, as described in Section 3.1, and You must inform recipients of
    the Executable Form how they can obtain a copy of such Source Code
    Form by reasonable means in a timely manner, at a charge no more
    than the cost of distribution to the recipient; and

(b) You may distribute such Executable Form under the terms of this
    License, or sublicense it under different terms, provided that the
    license for the Executable Form does not attempt to limit or alter
    the recipients' rights in the Source Code Form under this License.

3.3. Distribution of a Larger Work

You may create and distribute a Larger Work under terms of Your choice,
provided that You also comply with the requirements of this License for
the Covered Software. If the Larger Work is a combination of Covered
Software with a work governed by one or more Secondary Licenses, and the
Covered Software is not Incompatible With Secondary Licenses, this
License permits You to additionally distribute such Covered Software
under the terms of such Secondary License(s), so that the recipient of
the Larger Work may, at their option, further distribute the Covered
Software under the terms of either this License or such Secondary
License(s).

3.4. Notices

You may not remove or alter the substance of any license notices
(including copyright notices, patent notices, disclaimers of warranty,
or limitations of liability) contained within the Source Code Form of
the Covered Software, except that You may alter any license notices to
the extent required to remedy known factual inaccuracies.

3.5. Application of Additional Terms

You may choose to offer, and to charge a fee for, warranty, support,
indemnity or liability obligations to one or more recipients of Covered
Software. However, You may do so only on Your own behalf, and not on
behalf of any Contributor. You must make it absolutely clear that any
such warranty, support, indemnity, or liability obligation is offered by
You alone, and You hereby agree to indemnify every Contributor for any
liability incurred by such Contributor as a result of warranty, support,
indemnity or liability terms You offer. You may include additional
disclaimers of warranty and limitations of liability specific to any
jurisdiction.

4. Inability to Comply Due to Statute or Regulation
---------------------------------------------------

If it is impossible for You to comply with any of the terms of this
License with respect to some or all of the Covered Software due to
statute, judicial order, or regulation then You must: (a) comply with
the terms of this License to the maximum extent possible; and (b)
describe the limitations and the code they affect. Such description must
be placed in a text file included with all distributions of the Covered
Software under this License. Except to the extent prohibited by statute
or regulation, such description must be sufficiently detailed for a
recipient of ordinary skill to be able to understand it.

5. Termination
--------------

5.1. The rights granted under this License will terminate automatically
if You fail to comply with any of its terms. However, if You become
compliant, then the rights granted under this License from a particular
Contributor are reinstated (a) provisionally, unless and until such
Contributor explicitly and finally terminates Your grants, and (b) on an
ongoing basis, if such Contributor fails to notify You of the
non-compliance by some reasonable means prior to 60 days after You have
come back into compliance. Moreover, Your grants from a particular
Contributor are reinstated on an ongoing basis if such Contributor
notifies You of the non-compliance by some reasonable means, this is the
first time You have received notice of non-compliance with this License
from such Contributor, and You become compliant prior to 30 days after
Your receipt of the notice.

5.2. If You initiate litigation against any entity by asserting a patent
infringement claim (excluding declaratory judgment actions,
counter-claims, and cross-claims) alleging that a Contributor Version
directly or indirectly infringes any patent, then the rights granted to
You by any and all Contributors for the Covered Software under Section
2.1 of this License shall terminate.

5.3. In the event of termination under Sections 5.1 or 5.2 above, all
end user license agreements (excluding distributors and resellers) which
have been validly granted by You or Your distributors under this License
prior to termination shall survive termination.

************************************************************************
*                                                                      *
*  6. Disclaimer of Warranty                                           *
*  -------------------------                                           *
*                                                                      *
*  Covered Software is provided under this License on an "as is"       *
*  basis, without warranty of any kind, either expressed, implied, or  *
*  statutory, including, without limitation, warranties that the       *
*  Covered Software is free of defects, merchantable, fit for a        *
*  particular purpose or non-infringing. The entire risk as to the     *
*  quality and performance of the Covered Software is with You.        *
*  Should any Covered Software prove defective in any respect, You     *
*  (not any Contributor) assume the cost of any necessary servicing,   *
*  repair, or correction. This disclaimer of warranty constitutes an   *
*  essential part of this License. No use of any Covered Software is   *
*  authorized under this License except under this disclaimer.         *
*                                                                      *
************************************************************************

************************************************************************
*                                                                      *
*  7. Limitation of Liability                                          *
*  --------------------------                                          *
*                                                                      *
*  Under no circumstances and under no legal theory, whether tort      *
*  (including negligence), contract, or otherwise, shall any           *
*  Contributor, or anyone who distributes Covered Software as          *
*  permitted above, be liable to You for any direct, indirect,         *
*  special, incidental, or consequential damages of any character      *
*  including, without limitation, damages for lost profits, loss of    *
*  goodwill, work stoppage, computer failure or malfunction, or any    *
*  and all other commercial damages or losses, even if such party      *
*  shall have been informed of the possibility of such damages. This   *
*  limitation of liability shall not apply to liability for death or   *
*  personal injury resulting from such party's negligence to the       *
*  extent applicable law prohibits such limitation. Some               *
*  jurisdictions do not allow the exclusion or limitation of           *
*  incidental or consequential damages, so this exclusion and          *
*  limitation may not apply to You.                                    *
*                                                                      *
************************************************************************

8. Litigation
-------------

Any litigation relating to this License may be brought only in the
courts of a jurisdiction where the defendant maintains its principal
place of business and such litigation shall be governed by laws of that
jurisdiction, without reference to its conflict-of-law provisions.
Nothing in this Section shall prevent a party's ability to bring
cross-claims or counter-claims.

9. Miscellaneous
----------------

This License represents the complete agreement concerning the subject
matter hereof. If any provision of this License is held to be
unenforceable, such provision shall be reformed only to the extent
necessary to make it enforceable. Any law or regulation which provides
that the language of a contract shall be construed against the drafter
shall not be used to construe this License against a Contributor.

10. Versions of the License
---------------------------

10.1. New Versions

Mozilla Foundation is the license steward. Except as provided in Section
10.3, no one other than the license steward has the right to modify or
publish new versions of this License. Each version will be given a
distinguishing version number.

10.2. Effect of New Versions

You may distribute the Covered Software under the terms of the version
of the License under which You originally received the Covered Software,
or under the terms of any subsequent version published by the license
steward.

10.3. Modified Versions

If you create software not governed by this License, and you want to
create a new license for such software, you may create and use a
modified version of this License if you rename the license and remove
any references to the name of the license steward (except to note that
such modified license differs from this License).

10.4. Distributing Source Code Form that is Incompatible With Secondary
Licenses

If You choose to distribute Source Code Form that is Incompatible With
Secondary Licenses under the terms of this version of the License, the
notice described in Exhibit B of this License must be attached.

Exhibit A - Source Code Form License Notice
-------------------------------------------

  This Source Code Form is subject to the terms of the Mozilla Public
  License, v. 2.0. If a copy of the MPL was not distributed with this
  file, You can obtain one at https://mozilla.org/MPL/2.0/.

If it is not possible or desirable to put the notice in a particular
file, then You may include the notice in a location (such as a LICENSE
file in a relevant directory) where a recipient would be likely to look
for such a notice.

You may add additional accurate notices of copyright ownership.

Exhibit B - "Incompatible With Secondary Licenses" Notice
---------------------------------------------------------

  This Source Code Form is "Incompatible With Secondary Licenses", as
  defined by the Mozilla Public License, v. 2.0.
```

### 5.2 Permissive Go Module License Notices (`Apache-2.0`, `BSD-3-Clause`, `BSD-2-Clause`, `MIT`, `ISC`)

- **`Apache-2.0` Go Modules**: Licensed under the Apache License, Version 2.0 (see [`LICENSE`](./LICENSE) in the repository root for the full Apache License 2.0 text).
- **`BSD-3-Clause` / `BSD-2-Clause` Go Modules** (including `golang.org/x/*`, `google.golang.org/protobuf`, `github.com/klauspost/compress`, `github.com/pierrec/lz4/v4`, `github.com/aperturerobotics/protobuf-go-lite`, `github.com/google/uuid`, `gopkg.in/inf.v0`, `gopkg.in/evanphx/json-patch.v4`, `sigs.k8s.io/json`, `github.com/munnerz/goautoneg`, `github.com/pkg/errors`, `github.com/pmezard/go-difflib`): Redistribution and use in source and binary forms, with or without modification, are permitted provided that the copyright notice, list of conditions, and disclaimer of `THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES ... ARE DISCLAIMED` are retained (see `LICENSE.BSD` above for the canonical BSD 3-Clause terms).
- **`MIT` Go Modules** (including `github.com/Microsoft/go-winio`, `github.com/Microsoft/hcsshim`, `github.com/cespare/xxhash/v2`, `github.com/emicklei/go-restful/v3`, `github.com/felixge/httpsnoop`, `github.com/fxamacker/cbor/v2`, `github.com/json-iterator/go`, `github.com/sirupsen/logrus`, `github.com/stretchr/testify`, `github.com/x448/float16`, `go.uber.org/multierr`, `go.uber.org/zap`, `go.yaml.in/yaml/v2`, `go.yaml.in/yaml/v3`, `gopkg.in/yaml.v3`): Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, subject to inclusion of the above copyright notice and permission notice and the standard `"AS IS"` warranty disclaimer.
- **`ISC` Go Modules** (`github.com/davecgh/go-spew` `v1.1.2-0.20180830191138-d8f796af33cc`, Copyright (c) 2012-2016 Dave Collins): Permission to use, copy, modify, and/or distribute this software for any purpose with or without fee is hereby granted, provided that the above copyright notice and this permission notice appear in all copies, with the standard `"AS IS"` disclaimer of all warranties.

---

## 6. External Rust Crate Dependencies (`70` Packages in `Cargo.lock`)

The `CuInterpose` workspace ([`third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/rust/Cargo.lock`](./third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/rust/Cargo.lock)) resolves **`70` external crate packages** (`68` unique crate names; `syn` and `winnow` appear at two semver versions in the lockfile): **`37` runtime** packages compiled into the shipped Linux `CuInterpose` artifacts (`libcuinterpose_core.so`, `cuinterpose-coordinator`, `cuinterpose-launch`) and **`33` non-runtime** packages (proc-macro, build-script, `cbindgen`/dev-only, feature-gated, or non-Linux target-conditional). Full license and notice files for all `37` runtime crates are bundled inside the runtime image under `/legal/THIRD_PARTY_NOTICES/rust-crates/`:

- **Build-Time Only `MPL-2.0` Tooling (`cbindgen 0.29.4`)**: `cbindgen` (`v0.29.4`, `MPL-2.0`, https://github.com/mozilla/cbindgen/tree/v0.29.4) is declared solely under `[dev-dependencies]` of `cuinterpose-abi` and invoked as a build-time CLI tool during `make frontend` (`cuinterpose-builder` stage) to emit the private C header `core_abi.h`. **Zero `cbindgen` code is compiled or linked into `libcuinterpose.so`, `libcuinterpose_core.so`, `cuinterpose-coordinator`, or `cuinterpose-launch`** (the full `MPL-2.0` license text is included in Section 5.1 above).
- **Non-Linux Target-Conditional & Feature-Gated Lockfile Entries**: Crates conditioned on Windows or UEFI targets (`anstyle-wincon`, `once_cell_polyfill`, `r-efi`, `windows-link`, `windows-sys`) and feature-gated non-`linux_raw` entries (`errno`) appear in `Cargo.lock` solely for Cargo `--locked` graph resolution and are never compiled or linked on Linux (`x86_64-unknown-linux-gnu` / `x86_64-unknown-linux-musl`).

| # | Rust Crate | Version | License (`SPDX`) | Build / Runtime Scope | Upstream Repository |
| :---: | :--- | :--- | :--- | :--- | :--- |
| 1 | `anstream` | `1.0.0` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/rust-cli/anstyle.git |
| 2 | `anstyle` | `1.0.14` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/rust-cli/anstyle.git |
| 3 | `anstyle-parse` | `1.0.0` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/rust-cli/anstyle.git |
| 4 | `anstyle-query` | `1.1.5` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/rust-cli/anstyle.git |
| 5 | `anstyle-wincon` | `3.0.11` | `MIT OR Apache-2.0` | Non-Linux target-conditional in `Cargo.lock` (not compiled on Linux) | https://github.com/rust-cli/anstyle |
| 6 | `anyhow` | `1.0.104` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/dtolnay/anyhow |
| 7 | `autocfg` | `1.5.1` | `Apache-2.0 OR MIT` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/cuviper/autocfg |
| 8 | `bitflags` | `2.13.2` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/bitflags/bitflags |
| 9 | `block-buffer` | `0.10.4` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/RustCrypto/utils |
| 10 | `cbindgen` | `0.29.4` | `MPL-2.0` | Build-time / dev-only (`make frontend` C header generator; not linked into binaries) | https://github.com/mozilla/cbindgen |
| 11 | `cfg-if` | `1.0.4` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/rust-lang/cfg-if |
| 12 | `clap` | `4.6.7` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/clap-rs/clap |
| 13 | `clap_builder` | `4.6.7` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/clap-rs/clap |
| 14 | `clap_derive` | `4.6.7` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/clap-rs/clap |
| 15 | `clap_lex` | `1.1.1` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/clap-rs/clap |
| 16 | `colorchoice` | `1.0.5` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/rust-cli/anstyle.git |
| 17 | `cpufeatures` | `0.2.17` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/RustCrypto/utils |
| 18 | `crypto-common` | `0.1.7` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/RustCrypto/traits |
| 19 | `cudarc` | `0.19.9` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/chelsea0x3b/cudarc |
| 20 | `digest` | `0.10.7` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/RustCrypto/traits |
| 21 | `equivalent` | `1.0.2` | `Apache-2.0 OR MIT` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/indexmap-rs/equivalent |
| 22 | `errno` | `0.3.14` | `MIT OR Apache-2.0` | Feature-gated / non-`linux_raw` dependency in `Cargo.lock` (not compiled on Linux) | https://github.com/lambda-fairy/rust-errno |
| 23 | `fastrand` | `2.5.0` | `Apache-2.0 OR MIT` | Linux `CuInterpose` runtime dependency | https://github.com/smol-rs/fastrand |
| 24 | `generic-array` | `0.14.7` | `MIT` | Linux `CuInterpose` runtime dependency (via `sha2` -> `digest`) | https://github.com/fizyk20/generic-array |
| 25 | `getrandom` | `0.4.3` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/rust-random/getrandom |
| 26 | `hashbrown` | `0.17.1` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/rust-lang/hashbrown |
| 27 | `heck` | `0.5.0` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/withoutboats/heck |
| 28 | `indexmap` | `2.14.2` | `Apache-2.0 OR MIT` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/indexmap-rs/indexmap |
| 29 | `is_terminal_polyfill` | `1.70.2` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/polyfill-rs/is_terminal_polyfill |
| 30 | `itoa` | `1.0.18` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/dtolnay/itoa |
| 31 | `libc` | `0.2.189` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/rust-lang/libc |
| 32 | `libloading` | `0.9.0` | `ISC` | Linux `CuInterpose` runtime dependency | https://github.com/nagisa/rust_libloading/ |
| 33 | `linux-raw-sys` | `0.12.1` | `Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT` | Linux `CuInterpose` runtime dependency | https://github.com/sunfishcode/linux-raw-sys |
| 34 | `log` | `0.4.34` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/rust-lang/log |
| 35 | `memchr` | `2.8.3` | `Unlicense OR MIT` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/BurntSushi/memchr |
| 36 | `num-traits` | `0.2.19` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/rust-num/num-traits |
| 37 | `once_cell` | `1.21.4` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/matklad/once_cell |
| 38 | `once_cell_polyfill` | `1.70.2` | `MIT OR Apache-2.0` | Non-Linux target-conditional in `Cargo.lock` (not compiled on Linux) | https://github.com/polyfill-rs/once_cell_polyfill |
| 39 | `proc-macro2` | `1.0.107` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/dtolnay/proc-macro2 |
| 40 | `quote` | `1.0.47` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/dtolnay/quote |
| 41 | `r-efi` | `6.0.0` | `MIT OR Apache-2.0 OR LGPL-2.1-or-later` | Non-Linux target-conditional in `Cargo.lock` (not compiled on Linux) | https://github.com/r-efi/r-efi |
| 42 | `rmp` | `0.8.15` | `MIT` | Linux `CuInterpose` runtime dependency | https://github.com/3Hren/msgpack-rust |
| 43 | `rmp-serde` | `1.3.1` | `MIT` | Linux `CuInterpose` runtime dependency | https://github.com/3Hren/msgpack-rust |
| 44 | `rustix` | `1.1.4` | `Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT` | Linux `CuInterpose` runtime dependency | https://github.com/bytecodealliance/rustix |
| 45 | `serde` | `1.0.229` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/serde-rs/serde |
| 46 | `serde_bytes` | `0.11.19` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/serde-rs/bytes |
| 47 | `serde_core` | `1.0.229` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/serde-rs/serde |
| 48 | `serde_derive` | `1.0.229` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/serde-rs/serde |
| 49 | `serde_json` | `1.0.151` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/serde-rs/json |
| 50 | `serde_spanned` | `1.1.1` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/toml-rs/toml |
| 51 | `sha2` | `0.10.9` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/RustCrypto/hashes |
| 52 | `strsim` | `0.11.1` | `MIT` | Linux `CuInterpose` runtime dependency | https://github.com/rapidfuzz/strsim-rs |
| 53 | `syn` | `2.0.119` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/dtolnay/syn |
| 54 | `syn` | `3.0.5` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/dtolnay/syn |
| 55 | `tempfile` | `3.27.0` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/Stebalien/tempfile |
| 56 | `thiserror` | `2.0.20` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency | https://github.com/dtolnay/thiserror |
| 57 | `thiserror-impl` | `2.0.20` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/dtolnay/thiserror |
| 58 | `toml` | `0.9.12+spec-1.1.0` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/toml-rs/toml |
| 59 | `toml_datetime` | `0.7.5+spec-1.1.0` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/toml-rs/toml |
| 60 | `toml_parser` | `1.1.3+spec-1.1.0` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/toml-rs/toml |
| 61 | `toml_writer` | `1.1.2+spec-1.1.0` | `MIT OR Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/toml-rs/toml |
| 62 | `typenum` | `1.20.1` | `MIT OR Apache-2.0` | Linux `CuInterpose` runtime dependency (via `sha2` -> `digest` -> `generic-array`) | https://github.com/paholg/typenum |
| 63 | `unicode-ident` | `1.0.24` | `(MIT OR Apache-2.0) AND Unicode-3.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/dtolnay/unicode-ident |
| 64 | `utf8parse` | `0.2.2` | `Apache-2.0 OR MIT` | Linux `CuInterpose` runtime dependency | https://github.com/alacritty/vte |
| 65 | `version_check` | `0.9.5` | `MIT/Apache-2.0` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/SergioBenitez/version_check |
| 66 | `windows-link` | `0.2.1` | `MIT OR Apache-2.0` | Non-Linux target-conditional in `Cargo.lock` (not compiled on Linux) | https://github.com/microsoft/windows-rs |
| 67 | `windows-sys` | `0.61.2` | `MIT OR Apache-2.0` | Non-Linux target-conditional in `Cargo.lock` (not compiled on Linux) | https://github.com/microsoft/windows-rs |
| 68 | `winnow` | `0.7.15` | `MIT` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/winnow-rs/winnow |
| 69 | `winnow` | `1.0.4` | `MIT` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/winnow-rs/winnow |
| 70 | `zmij` | `1.0.23` | `MIT` | Proc-macro / build-script / `cbindgen` transitive dependency | https://github.com/dtolnay/zmij |
