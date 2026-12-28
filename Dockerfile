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
# Multi-stage source-build Dockerfile for GKE Hibernaut.
# Compiles all Go binaries (hibernaut-controller, hibernaut-agent, hibernaut-gzip,
# nsrestore, snapshot-restore-proxy), patched upstream CRIU development snapshot
# f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b (post-v4.2.1, v4.2.1-dev),
# cuda-checkpoint-helper, ns-bind-mount, snapshot_inet_remap.so, and CuInterpose
# from source onto a slim Ubuntu 24.04 runtime (~117 MB compressed / ~359 MB
# uncompressed, 116.88 MB / 358.74 MB; re-measured each release) with
# zero host binary dependencies and zero GPLv3 build tools (patchelf / binutils)
# in the final runtime stage.

ARG GO_VERSION=1.27.5
ARG GO_IMAGE_DIGEST=sha256:69a66737734b5ce5a8fd0d5f4a6f2cfa052d4c5771d9617947b0603680551deb
ARG UBUNTU_DIGEST=sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09
ARG CUDA_HEADERS_IMAGE=nvcr.io/nvidia/cuda-dl-base:26.08-cuda13.4-devel-ubuntu24.04@sha256:843a5e81ed49ad2a2787aa10e48e926dc1f9440522a122ec2a637c27039fc77d

FROM ${CUDA_HEADERS_IMAGE} AS cuda-headers
FROM gcc:15.2.0-bookworm@sha256:9ca91b05c7b07d2979f16413e8b2cd6ec8a7c80ffca4121ccab0aeba33f90460 AS gcc-15

# =============================================================================
# Stage: Go Builder - Compile static Hibernaut binaries from source
# =============================================================================
FROM golang:${GO_VERSION}@${GO_IMAGE_DIGEST} AS go-builder

ARG TARGETOS=linux
ARG TARGETARCH=amd64
ARG VERSION=0.3.0
ARG GIT_COMMIT=unknown

WORKDIR /workspace
COPY go.mod go.sum ./
COPY third_party/ai-dynamo-snapshot/api/go.mod third_party/ai-dynamo-snapshot/api/go.sum ./third_party/ai-dynamo-snapshot/api/
COPY third_party/ai-dynamo-snapshot/agent/go.mod third_party/ai-dynamo-snapshot/agent/go.sum ./third_party/ai-dynamo-snapshot/agent/
RUN GOWORK=off go mod download \
    && (cd third_party/ai-dynamo-snapshot/api && GOWORK=off go mod download) \
    && (cd third_party/ai-dynamo-snapshot/agent && GOWORK=off go mod download)

COPY cmd/ ./cmd/
COPY pkg/ ./pkg/
COPY third_party/ai-dynamo-snapshot/api/ ./third_party/ai-dynamo-snapshot/api/
COPY third_party/ai-dynamo-snapshot/agent/ ./third_party/ai-dynamo-snapshot/agent/

RUN set -eu; \
    LDFLAGS="-w -s -X github.com/gke-labs/hibernaut/pkg/buildinfo.Version=${VERSION} -X github.com/gke-labs/hibernaut/pkg/buildinfo.GitCommit=${GIT_COMMIT}"; \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -ldflags="${LDFLAGS}" -o /out/hibernaut-controller ./cmd/hibernaut-controller; \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -ldflags="${LDFLAGS}" -o /out/hibernaut-agent ./cmd/hibernaut-agent; \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -ldflags="${LDFLAGS}" -o /out/hibernaut-gzip ./cmd/hibernaut-gzip; \
    cd /workspace/third_party/ai-dynamo-snapshot/agent; \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -ldflags="-w -s" -o /out/nsrestore ./cmd/nsrestore; \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -ldflags="-w -s" -o /out/snapshot-restore-proxy ./cmd/snapshot-restore-proxy

RUN set -eu; \
    mkdir -p /go-notices/go-stdlib /go-notices/go-modules; \
    GOROOT_DIR="$(go env GOROOT)"; \
    test -f "${GOROOT_DIR}/LICENSE"; \
    cp -f "${GOROOT_DIR}/LICENSE" /go-notices/go-stdlib/LICENSE; \
    if [ -f "${GOROOT_DIR}/PATENTS" ]; then \
      cp -f "${GOROOT_DIR}/PATENTS" /go-notices/go-stdlib/PATENTS; \
    fi; \
    go version > /go-notices/go-stdlib/VERSION.txt; \
    : > /tmp/go-mods-raw.txt; \
    for moddir in /workspace /workspace/third_party/ai-dynamo-snapshot/api /workspace/third_party/ai-dynamo-snapshot/agent; do \
      (cd "${moddir}" && GOWORK=off go list -m -f '{{if and (not .Main) (not .Replace) .Dir}}{{.Path}}	{{.Version}}	{{.Dir}}{{end}}' all) >> /tmp/go-mods-raw.txt; \
    done; \
    sort -u /tmp/go-mods-raw.txt > /tmp/go-mods.txt; \
    mod_count=0; \
    TAB="$(printf '\t')"; \
    while IFS="${TAB}" read -r mpath mver mdir; do \
      [ -n "${mpath}" ] || continue; \
      dest="/go-notices/go-modules/${mpath}@${mver}"; \
      mkdir -p "${dest}"; \
      copied=0; \
      for cand in "${mdir}"/*; do \
        [ -f "${cand}" ] || continue; \
        base="$(basename "${cand}")"; \
        case "$(printf '%s' "${base}" | tr '[:upper:]' '[:lower:]')" in \
          license|license.*|licence|licence.*|copying|copying.*|notice|notice.*|patents|patents.*|copyright|copyright.*) \
            cp -f "${cand}" "${dest}/${base}"; \
            copied=$((copied + 1)); \
            ;; \
        esac; \
      done; \
      if [ "${copied}" -eq 0 ]; then \
        echo "ERROR: Go module ${mpath}@${mver} (${mdir}) has no root license/notice file" >&2; \
        exit 1; \
      fi; \
      mod_count=$((mod_count + 1)); \
    done < /tmp/go-mods.txt; \
    test "${mod_count}" -ge 50; \
    ls /go-notices/go-modules/github.com/cyphar/filepath-securejoin@*/LICENSE.MPL-2.0 >/dev/null; \
    echo "Collected license/notice texts for ${mod_count} Go modules"; \
    rm -f /tmp/go-mods-raw.txt /tmp/go-mods.txt

# =============================================================================
# Stage: C Helper Builder - Compile cuda-checkpoint-helper, ns-bind-mount,
# libhibernaut_nccl_gate.so (POSIX/Linux headers only, glibc <= 2.34),
# and static musl criu-pinned-exec / criu-agent-nsenter helpers
# =============================================================================
FROM ubuntu:24.04@${UBUNTU_DIGEST} AS c-helper-builder

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    linux-libc-dev \
    musl-dev \
    musl-tools \
    && rm -rf /var/lib/apt/lists/*

COPY --from=cuda-headers /usr/local/cuda/include/cuda.h /opt/cuda/include/cuda.h
COPY --from=cuda-headers /usr/local/cuda/lib64/stubs/libcuda.so /opt/cuda/lib64/stubs/libcuda.so

WORKDIR /workspace
COPY third_party/ai-dynamo-snapshot/agent/cmd/cuda-checkpoint-helper/ ./cmd/cuda-checkpoint-helper/
COPY third_party/ai-dynamo-snapshot/agent/cmd/ns-bind-mount/main.c ./cmd/ns-bind-mount/main.c
COPY third_party/ai-dynamo-snapshot/agent/cmd/criu-pinned-exec/main.c ./cmd/criu-pinned-exec/main.c
COPY third_party/ai-dynamo-snapshot/agent/cmd/criu-agent-nsenter/main.c ./cmd/criu-agent-nsenter/main.c
COPY third_party/ai-dynamo-snapshot/agent/cmd/nccl-gate/libhibernaut_nccl_gate.c ./cmd/nccl-gate/libhibernaut_nccl_gate.c
COPY third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/check-glibc.sh ./cmd/cuinterpose/check-glibc.sh
COPY third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/check-local-binding.sh ./cmd/cuinterpose/check-local-binding.sh

RUN set -eu; \
    make -C cmd/cuda-checkpoint-helper helper CUDA_ROOT=/opt/cuda; \
    cp cmd/cuda-checkpoint-helper/bin/cuda-checkpoint-helper /cuda-checkpoint-helper; \
    gcc -O2 -D_FORTIFY_SOURCE=3 -Wall -Wextra -Werror -o /ns-bind-mount cmd/ns-bind-mount/main.c; \
    gcc -std=gnu11 -O2 -D_FORTIFY_SOURCE=3 -Wall -Wextra -Werror -fPIC -fvisibility=hidden -shared -Wl,-Bsymbolic-functions -o /libhibernaut_nccl_gate.so cmd/nccl-gate/libhibernaut_nccl_gate.c -ldl -lpthread; \
    sh ./cmd/cuinterpose/check-glibc.sh /libhibernaut_nccl_gate.so; \
    sh ./cmd/cuinterpose/check-local-binding.sh /libhibernaut_nccl_gate.so; \
    dlsym_dis="$(objdump -d --disassemble=dlsym /libhibernaut_nccl_gate.so)"; \
    case "$(uname -m)" in \
      x86_64) \
        if printf '%s\n' "${dlsym_dis}" | grep -qE '[[:space:]]callq?[[:space:]]+\*' || \
           ! printf '%s\n' "${dlsym_dis}" | grep -qE '[[:space:]]jmpq?[[:space:]]+\*'; then \
          echo "ERROR: libhibernaut_nccl_gate.so dlsym did not tail-call glibc dlsym:" >&2; \
          printf '%s\n' "${dlsym_dis}" >&2; \
          exit 1; \
        fi ;; \
      aarch64) \
        if printf '%s\n' "${dlsym_dis}" | grep -qE '[[:space:]]blr[[:space:]]' || \
           ! printf '%s\n' "${dlsym_dis}" | grep -qE '[[:space:]]br[[:space:]]'; then \
          echo "ERROR: libhibernaut_nccl_gate.so dlsym did not tail-call glibc dlsym:" >&2; \
          printf '%s\n' "${dlsym_dis}" >&2; \
          exit 1; \
        fi ;; \
      *) \
        echo "unsupported arch: $(uname -m)" >&2; \
        exit 1 ;; \
    esac; \
    gate_needed="$(readelf -d /libhibernaut_nccl_gate.so | grep '(NEEDED)' || true)"; \
    if printf '%s\n' "${gate_needed}" | grep -qiE 'cuda|nccl|nvidia|nvml'; then \
      echo "ERROR: libhibernaut_nccl_gate.so has forbidden DT_NEEDED entry:" >&2; \
      printf '%s\n' "${gate_needed}" >&2; \
      exit 1; \
    fi; \
    mkdir -p /tmp/musl-uapi-include /musl-notices; \
    ln -sfn /usr/include/linux /tmp/musl-uapi-include/linux; \
    ln -sfn /usr/include/asm-generic /tmp/musl-uapi-include/asm-generic; \
    ln -sfn "/usr/include/$(dpkg-architecture -qDEB_HOST_MULTIARCH)/asm" /tmp/musl-uapi-include/asm; \
    test -f /tmp/musl-uapi-include/linux/capability.h; \
    test -d /tmp/musl-uapi-include/asm; \
    musl-gcc -static -O2 -Wall -Wextra -Werror -o /criu-pinned-exec cmd/criu-pinned-exec/main.c; \
    musl-gcc -static -O2 -Wall -Wextra -Werror -idirafter /tmp/musl-uapi-include -o /criu-agent-nsenter cmd/criu-agent-nsenter/main.c; \
    rm -rf /tmp/musl-uapi-include; \
    check_static_musl() { \
      b="$1"; \
      test -x "$b" || return 1; \
      out="$(readelf -l "$b")" || return 1; \
      if printf '%s\n' "$out" | grep -qE 'INTERP|Program interpreter'; then \
        echo "ERROR: ${b} must be static (found PT_INTERP)" >&2; \
        return 1; \
      fi; \
      out="$(readelf -V "$b")" || return 1; \
      if printf '%s\n' "$out" | grep -q 'GLIBC'; then \
        echo "ERROR: ${b} references GLIBC symbol versions" >&2; \
        return 1; \
      fi; \
      out="$(strings "$b")" || return 1; \
      if printf '%s\n' "$out" | grep -qE 'GLIBC_|GNU C Library'; then \
        echo "ERROR: ${b} contains GLIBC markers" >&2; \
        return 1; \
      fi; \
    }; \
    for bin in /criu-pinned-exec /criu-agent-nsenter; do \
      check_static_musl "${bin}"; \
    done; \
    dyn_probe="$(command -v true 2>/dev/null || true)"; \
    case "${dyn_probe}" in /*) ;; *) dyn_probe=/bin/true ;; esac; \
    test -x "${dyn_probe}"; \
    dyn_probe_out="$(readelf -l "${dyn_probe}")"; \
    printf '%s\n' "${dyn_probe_out}" | grep -qE 'INTERP|Program interpreter'; \
    if check_static_musl "${dyn_probe}" >/dev/null 2>&1; then \
      echo "ERROR: check_static_musl negative self-test failed to flag ${dyn_probe}" >&2; \
      exit 1; \
    fi; \
    : > /musl-notices/ubuntu-musl-dpkg.txt; \
    for pkg in musl musl-dev musl-tools; do \
      if dpkg-query -W "${pkg}" >/dev/null 2>&1; then \
        dpkg-query -W -f='${binary:Package}\t${source:Package}\t${source:Version}\t${Version}\n' "${pkg}" >> /musl-notices/ubuntu-musl-dpkg.txt; \
        if [ -f "/usr/share/doc/${pkg}/copyright" ]; then \
          cp -f "/usr/share/doc/${pkg}/copyright" "/musl-notices/${pkg}.copyright"; \
        fi; \
      fi; \
    done; \
    test -s /musl-notices/ubuntu-musl-dpkg.txt; \
    test -f /musl-notices/musl-dev.copyright

# =============================================================================
# Stage: CRIU Builder - Patch upstream CRIU snapshot f3c21d70 (post-v4.2.1) & build plugins
# =============================================================================
FROM ubuntu:24.04@${UBUNTU_DIGEST} AS criu-builder

ARG BUILD_JOBS=8
ARG CRIU_UPSTREAM_COMMIT=f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b
ARG CRIU_SRC_SHA256=81e3dcdd31ec20c4c6d7a29cfd6ff04ba050163be3aea38e67b82bb31d0aa461
ARG SOURCE_DATE_EPOCH=1761350400
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    curl \
    libbsd-dev \
    libcap-dev \
    libgnutls28-dev \
    libnet1-dev \
    libnftables-dev \
    libnl-3-dev \
    libnl-route-3-dev \
    libprotobuf-c-dev \
    libprotobuf-dev \
    patch \
    pkg-config \
    protobuf-c-compiler \
    protobuf-compiler \
    python3 \
    python3-protobuf \
    tar \
    uuid-dev \
    && rm -rf /var/lib/apt/lists/*

COPY third_party/criu/criu-gke-hibernaut.patch /tmp/criu-gke-hibernaut.patch
COPY third_party/ai-dynamo-snapshot/agent/plugins/inet-remap/snapshot_inet_remap.c /tmp/snapshot_inet_remap.c
COPY hack/verify-criu-sysctls.py /tmp/verify-criu-sysctls.py
COPY hack/test-criu-confinement.sh /tmp/test-criu-confinement.sh

RUN set -eu; \
    curl -fsSL --retry 4 --retry-delay 2 \
      "https://github.com/checkpoint-restore/criu/archive/${CRIU_UPSTREAM_COMMIT}.tar.gz" \
      -o /tmp/criu-src.tar.gz; \
    echo "${CRIU_SRC_SHA256}  /tmp/criu-src.tar.gz" | sha256sum -c -; \
    tar -xzf /tmp/criu-src.tar.gz -C /tmp; \
    mv "/tmp/criu-${CRIU_UPSTREAM_COMMIT}" /tmp/criu; \
    cd /tmp/criu; \
    patch -p1 --fuzz=0 < /tmp/criu-gke-hibernaut.patch; \
    python3 /tmp/verify-criu-sysctls.py /tmp/criu; \
    SOURCE_DATE_EPOCH="${SOURCE_DATE_EPOCH}" make -j"${BUILD_JOBS}"; \
    make DESTDIR=/criu-install install-criu install-lib; \
    mkdir -p /criu-install/usr/local/lib/snapshot/criu-plugins; \
    gcc -O2 -Wall -Wextra -fPIC -shared \
      -idirafter /tmp/criu/criu/include \
      -o /criu-install/usr/local/lib/snapshot/criu-plugins/snapshot_inet_remap.so \
      /tmp/snapshot_inet_remap.c; \
    SOURCE_DATE_EPOCH="${SOURCE_DATE_EPOCH}" bash /tmp/test-criu-confinement.sh --prepare /tmp/criu /tmp/criu-test-artifacts; \
    CRIU_PATCH_SHA256="$(sha256sum /tmp/criu-gke-hibernaut.patch | awk '{print $1}')"; \
    test -n "${CRIU_PATCH_SHA256}"; \
    printf '%s\n' \
      "GKE Hibernaut Patched CRIU Build Instructions (Upstream Snapshot f3c21d70, post-v4.2.1)" \
      "=======================================================================================" \
      "" \
      "Upstream repo:  https://github.com/checkpoint-restore/criu" \
      "Upstream ref:   upstream CRIU development snapshot ${CRIU_UPSTREAM_COMMIT} (post-v4.2.1, v4.2.1-dev)" \
      "Upstream URL:   https://github.com/checkpoint-restore/criu/archive/${CRIU_UPSTREAM_COMMIT}.tar.gz" \
      "Source archive: /legal/CRIU/criu-src.tar.gz (sha256=${CRIU_SRC_SHA256})" \
      "Patch file:     /legal/CRIU/criu-gke-hibernaut.patch (sha256=${CRIU_PATCH_SHA256})" \
      "Plugin source:  /legal/CRIU/snapshot_inet_remap.c" \
      "Dockerfile:     /legal/hibernaut/Dockerfile" \
      "License:        /legal/CRIU/COPYING (GPL-2.0-only)" \
      "" \
      "Execution boundary (GPL-2.0-only):" \
      "  CRIU is executed strictly as a separate subprocess over a Unix socketpair in" \
      "  RPC mode (criu swrk, invoked at arm's length via exec and static musl-linked" \
      "  criu-pinned-exec), with zero CRIU source, header, or GPL static/dynamic" \
      "  linkage into any Hibernaut Go or Rust binary." \
      "" \
      "1. Install build dependencies (Ubuntu 24.04):" \
      "  apt-get update && apt-get install -y --no-install-recommends \\" \
      "    binutils build-essential ca-certificates curl libbsd-dev libcap-dev \\" \
      "    libgnutls28-dev libnet1-dev libnftables-dev libnl-3-dev \\" \
      "    libnl-route-3-dev libprotobuf-c-dev libprotobuf-dev patch patchelf \\" \
      "    pkg-config protobuf-c-compiler protobuf-compiler python3 \\" \
      "    python3-protobuf tar uuid-dev" \
      "" \
      "2. Verify checksums, extract, patch, and compile CRIU + plugin:" \
      "  echo '${CRIU_SRC_SHA256}  criu-src.tar.gz' | sha256sum -c -" \
      "  echo '${CRIU_PATCH_SHA256}  criu-gke-hibernaut.patch' | sha256sum -c -" \
      "  tar -xzf criu-src.tar.gz" \
      "  mv criu-${CRIU_UPSTREAM_COMMIT} criu" \
      "  cd criu" \
      "  patch -p1 --fuzz=0 < ../criu-gke-hibernaut.patch" \
      "  SOURCE_DATE_EPOCH=${SOURCE_DATE_EPOCH} make -j\$(nproc)" \
      "  make DESTDIR=/criu-install install-criu install-lib" \
      "  gcc -O2 -Wall -Wextra -fPIC -shared -idirafter criu/include \\" \
      "    -o snapshot_inet_remap.so ../snapshot_inet_remap.c" \
      "" \
      "3. Stage private glibc/shared-library bundle and confine dynamic loader (DT_RUNPATH):" \
      "  mkdir -p /snapshot-binaries/libc /snapshot-binaries/lib" \
      "  cp -Lf /lib64/ld-linux-x86-64.so.2 /snapshot-binaries/libc/ld-linux-x86-64.so.2" \
      "  # Copy Ubuntu 24.04 glibc (libc.so.6, libm.so.6) into /snapshot-binaries/libc/ and" \
      "  # CRIU runtime shared libraries into /snapshot-binaries/lib/ (see" \
      "  # /legal/hibernaut/Dockerfile bundle stage and /legal/snapshot-binaries-dpkg-manifest.txt" \
      "  # for the exact ldd and dpkg-query list)." \
      "  patchelf --set-interpreter /tmp/snapshot-binaries/libc/ld-linux-x86-64.so.2 \\" \
      "    --set-rpath /tmp/snapshot-binaries/libc:/tmp/snapshot-binaries/lib \\" \
      "    /snapshot-binaries/criu" \
      "  patchelf --set-rpath /tmp/snapshot-binaries/libc:/tmp/snapshot-binaries/lib \\" \
      "    /snapshot-binaries/criu-plugins/snapshot_inet_remap.so" \
      > /tmp/BUILD_INSTRUCTIONS.txt

# =============================================================================
# Stage: CuInterpose Builder & Optional Test/Export Targets
# =============================================================================
FROM rust:1.100.0-slim-bookworm@sha256:bb875b0f8ce726053e259034848c471840e96bfe591fd52556178ae9a05e6126 AS cuinterpose-builder

COPY --from=cuda-headers /usr/local/cuda/include/cuda.h /opt/cuda/include/cuda.h
COPY --from=gcc-15 /usr/local/bin/ /opt/gcc-15/bin/
COPY --from=gcc-15 /usr/local/lib/gcc/ /opt/gcc-15/lib/gcc/
COPY --from=gcc-15 /usr/local/libexec/gcc/ /opt/gcc-15/libexec/gcc/
COPY --from=gcc-15 /usr/local/lib64/ /opt/gcc-15/lib64/

RUN arch="$(uname -m)" \
    && test "$(rustc --version | cut -d' ' -f2)" = 1.100.0 \
    && apt-get update && apt-get install -y --no-install-recommends \
       musl-tools make gcc binutils ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && cargo install cbindgen --version 0.29.4 --locked \
    && rustup target add "${arch}-unknown-linux-musl" \
    && rustup component add rust-src rustfmt clippy

WORKDIR /cuinterpose
COPY third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/ ./
RUN make test-native

ARG RUST_VERSION_TAG=1.100.0
ARG RUST_COPYRIGHT_SHA256=172020dbfd5b53a226dfde77616190a48dcff519b0bc0e6deb91a8450782c4af
ARG RUST_LICENSE_APACHE_SHA256=62c7a1e35f56406896d7aa7ca52d0cc0d272ac022b5d2796e7d6905db8a3636a
ARG RUST_LICENSE_MIT_SHA256=b71bd43a069ca0641a9ecfe585ca7b3c53b5cc1608f8b68321168698e28b5ea1
ARG RUST_MUSL_COPYRIGHT_SHA256=f9bc4423732350eb0b3f7ed7e91d530298476f8fec0c6c427a1c04ade22655af
COPY --chmod=0644 third_party/musl/COPYRIGHT /tmp/musl-1.2.5-COPYRIGHT

RUN set -eu; \
    arch="$(uname -m)"; \
    sysroot="$(rustc --print sysroot)"; \
    mkdir -p /rust-notices/rust-stdlib /rust-notices/musl-rust-self-contained /rust-notices/rust-crates; \
    if [ -f "${sysroot}/share/doc/rust/COPYRIGHT-library.html" ]; then \
      cp -f "${sysroot}/share/doc/rust/COPYRIGHT-library.html" /rust-notices/rust-stdlib/; \
    fi; \
    if [ -f "${sysroot}/share/doc/rust/COPYRIGHT.html" ]; then \
      cp -f "${sysroot}/share/doc/rust/COPYRIGHT.html" /rust-notices/rust-stdlib/; \
    fi; \
    if [ -d "${sysroot}/share/doc/rust/licenses" ]; then \
      cp -a "${sysroot}/share/doc/rust/licenses" /rust-notices/rust-stdlib/licenses; \
      find /rust-notices/rust-stdlib/licenses -type f -perm /022 -exec chmod go-w {} +; \
    fi; \
    curl -fsSL --retry 4 --retry-delay 2 "https://raw.githubusercontent.com/rust-lang/rust/${RUST_VERSION_TAG}/COPYRIGHT" -o /rust-notices/rust-stdlib/COPYRIGHT; \
    curl -fsSL --retry 4 --retry-delay 2 "https://raw.githubusercontent.com/rust-lang/rust/${RUST_VERSION_TAG}/LICENSE-APACHE" -o /rust-notices/rust-stdlib/LICENSE-APACHE; \
    curl -fsSL --retry 4 --retry-delay 2 "https://raw.githubusercontent.com/rust-lang/rust/${RUST_VERSION_TAG}/LICENSE-MIT" -o /rust-notices/rust-stdlib/LICENSE-MIT; \
    printf '%s  /rust-notices/rust-stdlib/COPYRIGHT\n%s  /rust-notices/rust-stdlib/LICENSE-APACHE\n%s  /rust-notices/rust-stdlib/LICENSE-MIT\n' \
      "${RUST_COPYRIGHT_SHA256}" "${RUST_LICENSE_APACHE_SHA256}" "${RUST_LICENSE_MIT_SHA256}" | sha256sum -c -; \
    rustc --version > /rust-notices/rust-stdlib/VERSION.txt; \
    cp -f /tmp/musl-1.2.5-COPYRIGHT /rust-notices/musl-rust-self-contained/COPYRIGHT; \
    rm -f /tmp/musl-1.2.5-COPYRIGHT; \
    printf '%s  /rust-notices/musl-rust-self-contained/COPYRIGHT\n' "${RUST_MUSL_COPYRIGHT_SHA256}" | sha256sum -c -; \
    printf 'musl 1.2.5 (bundled by the pinned Rust %s self-contained %s-unknown-linux-musl target)\n' "${RUST_VERSION_TAG}" "${arch}" > /rust-notices/musl-rust-self-contained/VERSION.txt; \
    cd /cuinterpose/rust; \
    { \
      cargo tree --locked --no-dedupe --edges normal,no-proc-macro --target "${arch}-unknown-linux-gnu" -p cuinterpose-core --prefix none --format '{p}'; \
      cargo tree --locked --no-dedupe --edges normal,no-proc-macro --target "${arch}-unknown-linux-musl" -p cuinterpose-coordinator --prefix none --format '{p}'; \
      cargo tree --locked --no-dedupe --edges normal,no-proc-macro --target "${arch}-unknown-linux-musl" -p cuinterpose-launch --prefix none --format '{p}'; \
    } | awk 'NF >= 2 && $3 !~ /^\(/ { sub(/^v/, "", $2); print $1 "-" $2 }' | sort -u > /tmp/rust-runtime-crates.txt; \
    crate_count=0; \
    cargo_home="${CARGO_HOME:-/usr/local/cargo}"; \
    while IFS= read -r crate_dir_name; do \
      [ -n "${crate_dir_name}" ] || continue; \
      src_dir="$(find "${cargo_home}/registry/src" -mindepth 2 -maxdepth 2 -type d -name "${crate_dir_name}" | head -n 1)"; \
      if [ -z "${src_dir}" ] || [ ! -d "${src_dir}" ]; then \
        echo "ERROR: runtime Rust crate source dir not found for ${crate_dir_name}" >&2; \
        exit 1; \
      fi; \
      dest="/rust-notices/rust-crates/${crate_dir_name}"; \
      mkdir -p "${dest}"; \
      copied=0; \
      for cand in "${src_dir}"/*; do \
        [ -f "${cand}" ] || continue; \
        base="$(basename "${cand}")"; \
        case "$(printf '%s' "${base}" | tr '[:upper:]' '[:lower:]')" in \
          license|license.*|license-*|license_*|licence|licence.*|copying|copying.*|notice|notice.*|copyright|copyright.*|unlicense|unlicense.*|patents|patents.*) \
            cp -f "${cand}" "${dest}/${base}"; \
            copied=$((copied + 1)); \
            ;; \
        esac; \
      done; \
      if [ "${copied}" -eq 0 ]; then \
        echo "ERROR: runtime Rust crate ${crate_dir_name} has no root license/notice file" >&2; \
        exit 1; \
      fi; \
      crate_count=$((crate_count + 1)); \
    done < /tmp/rust-runtime-crates.txt; \
    test "${crate_count}" -ge 1; \
    find /rust-notices -type d ! -perm 0755 -exec chmod 00755 {} +; \
    find /rust-notices -type f -perm /022 -exec chmod go-w {} +; \
    echo "Collected license/notice texts for ${crate_count} Rust runtime crates"; \
    rm -f /tmp/rust-runtime-crates.txt

FROM scratch AS cuinterpose-export
COPY --from=cuinterpose-builder /cuinterpose/build/ /

FROM cuinterpose-builder AS cuinterpose-gpu-tests-builder
RUN set -eu; \
    arch="$(uname -m)"; \
    cd /cuinterpose/rust; \
    cargo test --no-run --locked -p cuinterpose-gpu-tests --test gpu --target "${arch}-unknown-linux-gnu"; \
    test_bin="$(find "target/${arch}-unknown-linux-gnu/debug" \
      \( -path "*/debug/deps/gpu-*" -o -path "*/debug/build/*/out/gpu-*" \) \
      -type f -executable -name 'gpu-*' ! -name '*.d' ! -name '*.rmeta' ! -name '*.rlib' ! -name '*.so' ! -name '*.o' \
      | sort)"; \
    test -n "${test_bin}"; \
    test "$(printf '%s\n' "${test_bin}" | wc -l | tr -d '[:space:]')" -eq 1; \
    test -x "${test_bin}"; \
    install -m 0755 "${test_bin}" /cuinterpose/build/cuinterpose-gpu-tests

FROM scratch AS cuinterpose-gpu-tests
COPY --from=cuinterpose-gpu-tests-builder /cuinterpose/build/ /

FROM ${CUDA_HEADERS_IMAGE} AS cuinterpose-gpu-runner
WORKDIR /cuinterpose
COPY --from=cuinterpose-gpu-tests-builder /cuinterpose/build/ /cuinterpose/build/
ENV CUINTERPOSE_BUILD_DIR=/cuinterpose/build
ENTRYPOINT ["/cuinterpose/build/cuinterpose-gpu-tests", "--test-threads=1"]

# =============================================================================
# Stage: Bundle - Assemble self-contained /snapshot-binaries injection bundle
# =============================================================================
FROM ubuntu:24.04@${UBUNTU_DIGEST} AS bundle

ENV DEBIAN_FRONTEND=noninteractive

# Upgrade all installed Ubuntu 24.04 (noble-20261214) packages from noble-security
# and noble-updates (including glibc, shadow >= 1:4.13+dfsg1-4ubuntu3.4 for
# CVE-2026-150246, perl, gcc-14, dpkg, libzstd, and util-linux/libuuid1) and
# install libuuid1 explicitly so /snapshot-binaries/lib/libuuid.so.1 stays
# aligned with the runtime stage.
RUN apt-get update && apt-get upgrade -y --no-install-recommends \
    && apt-get install -y --no-install-recommends \
    binutils \
    libacl1 \
    libbsd0 \
    libcap2 \
    libgnutls30t64 \
    libnet1 \
    libnftables1 \
    libnl-3-200 \
    libnl-route-3-200 \
    libprotobuf32t64 \
    libprotobuf-c1 \
    libselinux1 \
    libuuid1 \
    patchelf \
    tar \
    && rm -rf /var/lib/apt/lists/*

COPY --from=c-helper-builder /cuda-checkpoint-helper /usr/local/bin/cuda-checkpoint-helper
COPY --from=c-helper-builder /criu-pinned-exec /snapshot-binaries/criu-pinned-exec
COPY --from=criu-builder /criu-install/usr/local/sbin/criu /snapshot-binaries/criu
COPY --from=criu-builder /criu-install/usr/local/lib/snapshot/criu-plugins/snapshot_inet_remap.so /snapshot-binaries/criu-plugins/snapshot_inet_remap.so
COPY --from=cuinterpose-builder /cuinterpose/build/cuinterpose-coordinator /usr/local/bin/cuinterpose-coordinator
COPY --from=cuinterpose-builder /cuinterpose/build/cuinterpose-launch /usr/local/bin/cuinterpose-launch
COPY --from=cuinterpose-builder /cuinterpose/build/libcuinterpose.so /snapshot-binaries/snapshot-cuda/libcuinterpose.so
COPY --from=cuinterpose-builder /cuinterpose/build/libcuinterpose_core.so /snapshot-binaries/snapshot-cuda/libcuinterpose_core.so
COPY --from=c-helper-builder /libhibernaut_nccl_gate.so /snapshot-binaries/snapshot-cuda/libhibernaut_nccl_gate.so
COPY --from=go-builder /out/nsrestore /snapshot-binaries/nsrestore
COPY --from=go-builder /out/snapshot-restore-proxy /snapshot-binaries/snapshot-restore-proxy
COPY --from=criu-builder /tmp/criu-test-artifacts /tmp/criu-test-artifacts
COPY hack/test-criu-confinement.sh /tmp/test-criu-confinement.sh

RUN set -eu; \
    mkdir -p /snapshot-binaries/libc /snapshot-binaries/lib; \
    ln -sfn /snapshot-binaries /tmp/snapshot-binaries; \
    cp -Lf /usr/local/bin/cuda-checkpoint-helper /snapshot-binaries/cuda-checkpoint-helper; \
    cp -Lf /usr/local/bin/cuinterpose-coordinator /snapshot-binaries/cuinterpose-coordinator; \
    cp -Lf /usr/local/bin/cuinterpose-launch /snapshot-binaries/snapshot-cuda/cuinterpose-launch; \
    : > /tmp/copied-libs.txt; \
    ld_path="$(ldd /bin/tar | awk '/ld-linux/ && !/=>/ {print $1}')"; \
    cp -Lf "${ld_path}" /snapshot-binaries/libc/ld-linux-x86-64.so.2; \
    printf 'libc/ld-linux-x86-64.so.2\t%s\n' "${ld_path}" >> /tmp/copied-libs.txt; \
    for f in /snapshot-binaries/criu /usr/local/bin/cuda-checkpoint-helper /usr/local/bin/cuinterpose-coordinator /usr/lib/x86_64-linux-gnu/libprotobuf.so* /usr/lib/x86_64-linux-gnu/libgnutls.so*; do \
      [ -e "$f" ] || continue; \
      ldd "$f" 2>/dev/null | awk '/=> \//{print $3}'; \
    done | sort -u \
    | grep -Ev '^/(tmp/)?snapshot-binaries/' \
    | grep -E '/(libc|libm|libmvec|libdl|libpthread|librt|libresolv|libutil|libanl|libnsl)[.-]' \
    > /tmp/libc-srcs.txt || true; \
    while IFS= read -r src; do \
      [ -n "$src" ] || continue; \
      cp -Lf "$src" /snapshot-binaries/libc/; \
      printf 'libc/%s\t%s\n' "$(basename "$src")" "$src" >> /tmp/copied-libs.txt; \
    done < /tmp/libc-srcs.txt; \
    for f in /snapshot-binaries/* /snapshot-binaries/criu-plugins/*.so; do \
      [ -f "$f" ] || continue; \
      ldd "$f" 2>/dev/null | awk '/=> \//{print $3}'; \
    done | sort -u \
    | grep -Ev '^/(tmp/)?snapshot-binaries/|/(ld-linux|libc|libm|libmvec|libdl|libpthread|librt|libresolv|libutil|libanl|libnsl|libthread_db|libcuda|libnvidia)[.-]' \
    > /tmp/lib-srcs.txt || true; \
    while IFS= read -r src; do \
      [ -n "$src" ] || continue; \
      cp -Lf "$src" /snapshot-binaries/lib/; \
      printf 'lib/%s\t%s\n' "$(basename "$src")" "$src" >> /tmp/copied-libs.txt; \
    done < /tmp/lib-srcs.txt; \
    mkdir -p /bundle-legal/ubuntu-snapshot-binaries; \
    printf '# path\tbinary_package\tsource_package\tsource_version\tbinary_version\tsection\n' > /bundle-legal/snapshot-binaries-dpkg-manifest.txt; \
    printf '# /snapshot-binaries/criu is built from patched upstream CRIU source (see /legal/CRIU/)\n' >> /bundle-legal/snapshot-binaries-dpkg-manifest.txt; \
    sort -u /tmp/copied-libs.txt > /tmp/copied-libs-sorted.txt; \
    TAB="$(printf '\t')"; \
    : > /tmp/copied-libs-dedup.txt; \
    while IFS="${TAB}" read -r dest_rel src; do \
      [ -n "$dest_rel" ] || continue; \
      real_src="$(readlink -f "$src" 2>/dev/null || echo "$src")"; \
      prev="$(K="$dest_rel" awk -F '\t' '$1 == ENVIRON["K"] { print $2; exit }' /tmp/copied-libs-dedup.txt)"; \
      if [ -n "$prev" ]; then \
        if [ "$prev" != "$real_src" ]; then \
          echo "ERROR: duplicate /snapshot-binaries/${dest_rel} maps to distinct real paths: ${prev} vs ${real_src}" >&2; \
          exit 1; \
        fi; \
        continue; \
      fi; \
      printf '%s\t%s\t%s\n' "$dest_rel" "$real_src" "$src" >> /tmp/copied-libs-dedup.txt; \
    done < /tmp/copied-libs-sorted.txt; \
    while IFS="${TAB}" read -r dest_rel real_src src; do \
      [ -n "$dest_rel" ] || continue; \
      pkg=""; \
      for cand in "$src" "$real_src"; do \
        for probe in "$cand" "${cand#/usr}" "/usr${cand}"; do \
          hit="$(dpkg-query -S "$probe" 2>/dev/null | grep -v '^diversion ' | head -n 1 || true)"; \
          if [ -n "$hit" ]; then \
            pkg="${hit%%: *}"; \
            pkg="${pkg%%,*}"; \
            break 2; \
          fi; \
        done; \
      done; \
      if [ -z "$pkg" ]; then \
        echo "ERROR: could not map /snapshot-binaries/${dest_rel} (from ${src}, real ${real_src}) to a dpkg package" >&2; \
        exit 1; \
      fi; \
      meta="$(dpkg-query -W -f='${Package}\t${source:Package}\t${source:Version}\t${Version}\t${Section}' "$pkg")"; \
      bin_pkg="$(printf '%s' "$meta" | cut -f1)"; \
      test -n "$bin_pkg"; \
      printf '/snapshot-binaries/%s\t%s\n' "$dest_rel" "$meta" >> /bundle-legal/snapshot-binaries-dpkg-manifest.txt; \
      cfile="/usr/share/doc/${bin_pkg}/copyright"; \
      test -f "$cfile"; \
      mkdir -p "/bundle-legal/ubuntu-snapshot-binaries/${bin_pkg}"; \
      cp -f "$cfile" "/bundle-legal/ubuntu-snapshot-binaries/${bin_pkg}/copyright"; \
    done < /tmp/copied-libs-dedup.txt; \
    expected_lib_count="$(find /snapshot-binaries/libc /snapshot-binaries/lib -type f | wc -l | tr -d '[:space:]')"; \
    mapped_lib_count="$(grep -cv '^#' /bundle-legal/snapshot-binaries-dpkg-manifest.txt | tr -d '[:space:]')"; \
    test "${expected_lib_count}" -eq "${mapped_lib_count}"; \
    rm -f /tmp/copied-libs.txt /tmp/copied-libs-sorted.txt /tmp/copied-libs-dedup.txt /tmp/libc-srcs.txt /tmp/lib-srcs.txt; \
    for f in /snapshot-binaries/criu /snapshot-binaries/cuda-checkpoint-helper /snapshot-binaries/cuinterpose-coordinator; do \
      [ -f "$f" ] || continue; \
      if readelf -l "$f" 2>/dev/null | grep -q 'ld-linux'; then \
        patchelf \
          --set-interpreter /tmp/snapshot-binaries/libc/ld-linux-x86-64.so.2 \
          --set-rpath /tmp/snapshot-binaries/libc:/tmp/snapshot-binaries/lib \
          "$f"; \
        dyn_out="$(readelf -d "$f")"; \
        if printf '%s\n' "$dyn_out" | grep -q '(RPATH)'; then \
          echo "ERROR: $f must not contain DT_RPATH" >&2; \
          exit 1; \
        fi; \
        printf '%s\n' "$dyn_out" | grep -q '(RUNPATH)'; \
      fi; \
    done; \
    for so in /snapshot-binaries/criu-plugins/*.so; do \
      [ -f "$so" ] || continue; \
      patchelf --set-rpath /tmp/snapshot-binaries/libc:/tmp/snapshot-binaries/lib "$so"; \
      dyn_out="$(readelf -d "$so")"; \
      if printf '%s\n' "$dyn_out" | grep -q '(RPATH)'; then \
        echo "ERROR: $so must not contain DT_RPATH" >&2; \
        exit 1; \
      fi; \
      printf '%s\n' "$dyn_out" | grep -q '(RUNPATH)'; \
    done; \
    : > /snapshot-binaries/empty-preload; \
    chown 0:0 /snapshot-binaries/empty-preload; \
    chmod 0444 /snapshot-binaries/empty-preload; \
    chmod 0644 \
      /snapshot-binaries/snapshot-cuda/libcuinterpose.so \
      /snapshot-binaries/snapshot-cuda/libcuinterpose_core.so \
      /snapshot-binaries/snapshot-cuda/libhibernaut_nccl_gate.so; \
    chmod 0755 \
      /snapshot-binaries/criu \
      /snapshot-binaries/criu-pinned-exec \
      /snapshot-binaries/nsrestore \
      /snapshot-binaries/snapshot-restore-proxy \
      /snapshot-binaries/cuda-checkpoint-helper \
      /snapshot-binaries/cuinterpose-coordinator \
      /snapshot-binaries/snapshot-cuda/cuinterpose-launch; \
    [ ! -e /snapshot-binaries/tar ]; \
    [ ! -e /snapshot-binaries/gzip ]; \
    [ -f /snapshot-binaries/empty-preload ] && [ ! -L /snapshot-binaries/empty-preload ] && [ ! -s /snapshot-binaries/empty-preload ]; \
    test "$(stat -c '%a:%u:%g' /snapshot-binaries/empty-preload)" = "444:0:0"; \
    for sbin in /snapshot-binaries/nsrestore /snapshot-binaries/cuinterpose-coordinator /snapshot-binaries/criu-pinned-exec /snapshot-binaries/snapshot-cuda/cuinterpose-launch; do \
      ph_out="$(readelf -l "$sbin")"; \
      if printf '%s\n' "$ph_out" | grep -qE 'INTERP|program interpreter'; then \
        echo "ERROR: $sbin must be static (found PT_INTERP)" >&2; \
        exit 1; \
      fi; \
    done; \
    for f in /snapshot-binaries/criu /snapshot-binaries/cuda-checkpoint-helper; do \
      readelf -l "$f" | grep -q '/tmp/snapshot-binaries/libc/ld-linux-x86-64.so.2'; \
    done; \
    for f in /snapshot-binaries/criu /snapshot-binaries/cuda-checkpoint-helper /snapshot-binaries/cuinterpose-coordinator; do \
      if ! readelf -l "$f" 2>/dev/null | grep -q 'Program interpreter'; then \
        continue; \
      fi; \
      readelf -l "$f" | grep -q '/tmp/snapshot-binaries/libc/ld-linux-x86-64.so.2'; \
      escaped=$(env -i /tmp/snapshot-binaries/libc/ld-linux-x86-64.so.2 --inhibit-cache --list "$f" \
                | awk '/=> \//{print $3}' | grep -Ev '^/tmp/snapshot-binaries/|/libcuda\.so' || true); \
      if [ -n "$escaped" ]; then \
        echo "ERROR: $f resolves shared libraries outside /tmp/snapshot-binaries:" >&2; \
        echo "$escaped" >&2; \
        env -i /tmp/snapshot-binaries/libc/ld-linux-x86-64.so.2 --inhibit-cache --list "$f" >&2; \
        exit 1; \
      fi; \
    done; \
    bash /tmp/test-criu-confinement.sh --run /snapshot-binaries/criu /snapshot-binaries/nsrestore /tmp/criu-test-artifacts; \
    rm -rf /tmp/criu-test-artifacts /tmp/test-criu-confinement.sh /run/criu.kdat

# =============================================================================
# Stage: Runtime - Final slim GKE Hibernaut image
# =============================================================================
FROM ubuntu:24.04@${UBUNTU_DIGEST} AS runtime

ENV DEBIAN_FRONTEND=noninteractive

# Upgrade all installed Ubuntu 24.04 (noble-20261214) packages from noble-security
# and noble-updates (including glibc, shadow >= 1:4.13+dfsg1-4ubuntu3.4 for
# CVE-2026-150246, perl, gcc-14, dpkg, libzstd, and util-linux/libuuid1) so
# fixable OS CVEs are patched and libuuid1 matches the bundle stage.
RUN apt-get update && apt-get upgrade -y --no-install-recommends \
    && apt-get install -y --no-install-recommends \
    ca-certificates \
    libacl1 \
    libbsd0 \
    libcap2 \
    libgnutls30t64 \
    libnet1 \
    libnftables1 \
    libnl-3-200 \
    libnl-route-3-200 \
    libprotobuf32t64 \
    libprotobuf-c1 \
    libselinux1 \
    libuuid1 \
    tar \
    util-linux \
    && install -d -m 0755 \
      /legal \
      /legal/hibernaut \
      /legal/CRIU \
      /legal/THIRD_PARTY_NOTICES \
      /legal/THIRD_PARTY_NOTICES/musl-ubuntu \
      /legal/THIRD_PARTY_NOTICES/ubuntu-snapshot-binaries \
      /legal/THIRD_PARTY_NOTICES/ubuntu-runtime \
      /usr/local/lib/snapshot \
      /usr/local/libexec \
      /usr/local/libexec/hibernaut-criu-bin \
    && rm -rf /var/lib/apt/lists/*

COPY --chmod=0444 LICENSE NOTICE THIRD_PARTY_NOTICES.md Dockerfile /legal/hibernaut/
COPY --chmod=0444 THIRD_PARTY_NOTICES.md /legal/THIRD_PARTY_NOTICES.md
COPY --from=go-builder /go-notices/ /legal/THIRD_PARTY_NOTICES/
COPY --from=c-helper-builder /musl-notices/ /legal/THIRD_PARTY_NOTICES/musl-ubuntu/
COPY --from=cuinterpose-builder /rust-notices/ /legal/THIRD_PARTY_NOTICES/
COPY --chmod=0444 --from=bundle /bundle-legal/snapshot-binaries-dpkg-manifest.txt /legal/snapshot-binaries-dpkg-manifest.txt
COPY --from=bundle /bundle-legal/ubuntu-snapshot-binaries/ /legal/THIRD_PARTY_NOTICES/ubuntu-snapshot-binaries/
COPY --chmod=0444 --from=criu-builder /tmp/criu/COPYING /legal/CRIU/COPYING
COPY --chmod=0444 --from=criu-builder /tmp/criu-src.tar.gz /legal/CRIU/criu-src.tar.gz
COPY --chmod=0444 --from=criu-builder /tmp/criu-gke-hibernaut.patch /legal/CRIU/criu-gke-hibernaut.patch
COPY --chmod=0444 --from=criu-builder /tmp/BUILD_INSTRUCTIONS.txt /legal/CRIU/BUILD_INSTRUCTIONS.txt
COPY --chmod=0444 third_party/ai-dynamo-snapshot/agent/plugins/inet-remap/snapshot_inet_remap.c /legal/CRIU/snapshot_inet_remap.c

COPY --chmod=0755 --from=c-helper-builder /cuda-checkpoint-helper /usr/local/bin/cuda-checkpoint-helper
COPY --chmod=0755 --from=c-helper-builder /ns-bind-mount /usr/local/sbin/ns-bind-mount
COPY --chmod=0755 --from=c-helper-builder /criu-pinned-exec /usr/local/libexec/criu-pinned-exec
COPY --chmod=0755 --from=c-helper-builder /criu-agent-nsenter /usr/local/libexec/criu-agent-nsenter
COPY --from=criu-builder /criu-install/usr/local/lib/snapshot/ /usr/local/lib/snapshot/
COPY --chmod=0755 --from=cuinterpose-builder /cuinterpose/build/cuinterpose-coordinator /usr/local/bin/cuinterpose-coordinator
COPY --chmod=0755 --from=cuinterpose-builder /cuinterpose/build/cuinterpose-launch /usr/local/bin/cuinterpose-launch
COPY --chmod=0644 --from=cuinterpose-builder /cuinterpose/build/libcuinterpose.so /usr/local/lib/snapshot/libcuinterpose.so
COPY --chmod=0644 --from=cuinterpose-builder /cuinterpose/build/libcuinterpose_core.so /usr/local/lib/snapshot/libcuinterpose_core.so
COPY --from=bundle /snapshot-binaries/ /snapshot-binaries/
COPY --chmod=0755 --from=go-builder /out/hibernaut-agent /usr/local/bin/hibernaut-agent
COPY --chmod=0755 --from=go-builder /out/hibernaut-controller /usr/local/bin/hibernaut-controller
COPY --chmod=0755 --from=go-builder /out/hibernaut-gzip /usr/local/libexec/hibernaut-criu-bin/gzip
COPY --chmod=0755 cmd/hibernaut-agent/entrypoint/hibernaut-agent-entrypoint.sh /usr/local/bin/hibernaut-agent-entrypoint.sh

RUN set -eu; \
    mkdir -p /checkpoints /var/criu-work /var/run/snapshot /legal/THIRD_PARTY_NOTICES/ubuntu-runtime; \
    printf '# path\tbinary_package\tsource_package\tsource_version\tbinary_version\tsection\n' > /legal/runtime-dpkg-manifest.txt; \
    for pkg in libc6 libc-bin ca-certificates libacl1 libbsd0 libcap2 libgnutls30t64 libnet1 libnftables1 libnl-3-200 libnl-route-3-200 libprotobuf32t64 libprotobuf-c1 libselinux1 libuuid1 tar util-linux; do \
      test -f "/usr/share/doc/${pkg}/copyright"; \
      mkdir -p "/legal/THIRD_PARTY_NOTICES/ubuntu-runtime/${pkg}"; \
      cp -f "/usr/share/doc/${pkg}/copyright" "/legal/THIRD_PARTY_NOTICES/ubuntu-runtime/${pkg}/copyright"; \
      meta="$(dpkg-query -W -f='${Package}\t${source:Package}\t${source:Version}\t${Version}\t${Section}' "${pkg}")"; \
      test -n "${meta}"; \
      printf 'runtime\t%s\n' "${meta}" >> /legal/runtime-dpkg-manifest.txt; \
    done; \
    chmod 0444 /legal/runtime-dpkg-manifest.txt; \
    test "$(grep -cv '^#' /legal/runtime-dpkg-manifest.txt | tr -d '[:space:]')" -eq 17; \
    shadow_ver="$(dpkg-query -W -f='${source:Version}' passwd)"; \
    dpkg --compare-versions "${shadow_ver}" ge "1:4.13+dfsg1-4ubuntu3.4"; \
    for aligned_pkg in libc6 libbsd0 libgnutls30t64 libnet1 libnftables1 libnl-3-200 libprotobuf-c1 libuuid1; do \
      bundle_ver="$(awk -F '\t' -v p="${aligned_pkg}" '$0 !~ /^#/ && $2 == p { print $5; exit }' /legal/snapshot-binaries-dpkg-manifest.txt)"; \
      bundle_src_ver="$(awk -F '\t' -v p="${aligned_pkg}" '$0 !~ /^#/ && $2 == p { print $4; exit }' /legal/snapshot-binaries-dpkg-manifest.txt)"; \
      runtime_ver="$(dpkg-query -W -f='${Version}' "${aligned_pkg}")"; \
      runtime_src_ver="$(dpkg-query -W -f='${source:Version}' "${aligned_pkg}")"; \
      test -n "${bundle_ver}" && test -n "${runtime_ver}" && test -n "${bundle_src_ver}" && test -n "${runtime_src_ver}"; \
      if [ "${bundle_ver}" != "${runtime_ver}" ] || [ "${bundle_src_ver}" != "${runtime_src_ver}" ]; then \
        echo "ERROR: ${aligned_pkg} version mismatch between bundle (${bundle_ver}, src=${bundle_src_ver}) and runtime (${runtime_ver}, src=${runtime_src_ver})" >&2; \
        exit 1; \
      fi; \
    done; \
    test "$(dpkg-query -W -f='${source:Version}' libuuid1)" = "$(dpkg-query -W -f='${source:Version}' util-linux)"; \
    criu_patch_sha="$(sha256sum /legal/CRIU/criu-gke-hibernaut.patch | awk '{print $1}')"; \
    test "${#criu_patch_sha}" -eq 64; \
    grep -qF "sha256=${criu_patch_sha}" /legal/CRIU/BUILD_INSTRUCTIONS.txt; \
    grep -qF "${criu_patch_sha}  criu-gke-hibernaut.patch" /legal/CRIU/BUILD_INSTRUCTIONS.txt; \
    grep -qF "criu swrk" /legal/CRIU/BUILD_INSTRUCTIONS.txt; \
    grep -qF "socketpair" /legal/CRIU/BUILD_INSTRUCTIONS.txt; \
    find /legal -type d ! -perm 0755 -exec chmod 00755 {} +; \
    find /legal -type f ! -perm 0444 -exec chmod 0444 {} +; \
    bad_legal_dirs="$(find /legal -type d ! -perm 0755)"; \
    if [ -n "${bad_legal_dirs}" ]; then \
      echo "ERROR: expected mode 0755 on all directories under /legal:" >&2; \
      echo "${bad_legal_dirs}" >&2; \
      exit 1; \
    fi; \
    bad_legal_files="$(find /legal -type f ! -perm 0444)"; \
    if [ -n "${bad_legal_files}" ]; then \
      echo "ERROR: expected exact mode 0444 on all files under /legal:" >&2; \
      echo "${bad_legal_files}" >&2; \
      exit 1; \
    fi; \
    test -z "$(find /legal -type f ! -perm 0444)"; \
    test -z "$(find /legal -type d ! -perm 0755)"; \
    test "$(stat -c '%a' /usr/local/lib/snapshot)" = "755"; \
    test "$(stat -c '%a:%u:%g' /usr/local/libexec/hibernaut-criu-bin)" = "755:0:0"; \
    ln -sfn /snapshot-binaries /tmp/snapshot-binaries; \
    install -m 0755 /snapshot-binaries/criu /usr/local/sbin/criu; \
    [ -f /snapshot-binaries/empty-preload ] && [ ! -L /snapshot-binaries/empty-preload ] && [ ! -s /snapshot-binaries/empty-preload ]; \
    test "$(stat -c '%a:%u:%g' /snapshot-binaries/empty-preload)" = "444:0:0"; \
    for f in \
      /usr/local/bin/cuda-checkpoint-helper \
      /usr/local/bin/cuinterpose-coordinator \
      /usr/local/bin/cuinterpose-launch \
      /usr/local/libexec/criu-pinned-exec \
      /usr/local/libexec/criu-agent-nsenter \
      /usr/local/libexec/hibernaut-criu-bin/gzip \
      /usr/local/sbin/ns-bind-mount \
      /usr/local/sbin/criu \
      /usr/local/bin/hibernaut-agent \
      /usr/local/bin/hibernaut-controller \
      /usr/local/bin/hibernaut-agent-entrypoint.sh; do \
      test "$(stat -c '%a' "${f}")" = "755"; \
    done; \
    /usr/local/bin/hibernaut-controller --version; \
    /usr/local/bin/hibernaut-agent --version; \
    /usr/local/libexec/hibernaut-criu-bin/gzip --version; \
    /usr/local/libexec/criu-agent-nsenter --help >/dev/null; \
    env -i /usr/local/sbin/criu --version; \
    env -i /usr/local/libexec/criu-pinned-exec --version 4</snapshot-binaries/libc/ld-linux-x86-64.so.2 5</snapshot-binaries/criu >/dev/null; \
    [ ! -e /snapshot-binaries/tar ]; \
    [ ! -e /snapshot-binaries/gzip ]; \
    /usr/local/bin/cuinterpose-launch --library /usr/local/lib/snapshot/libcuinterpose.so -- /bin/true; \
    /snapshot-binaries/snapshot-cuda/cuinterpose-launch --library /snapshot-binaries/snapshot-cuda/libcuinterpose.so -- /bin/true

USER root
ENTRYPOINT ["/usr/local/bin/hibernaut-agent-entrypoint.sh"]
