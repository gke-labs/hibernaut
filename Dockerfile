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
# Compiles all Go binaries (hibernaut-controller, hibernaut-agent, nsrestore,
# snapshot-restore-proxy), patched upstream CRIU development snapshot
# f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b (post-v4.2.1, v4.2.1-dev),
# cuda-checkpoint-helper, ns-bind-mount, snapshot_inet_remap.so, and CuInterpose
# from source onto a slim Ubuntu 24.04 runtime (<300 MB) with zero host binary
# dependencies and zero GPLv3 build tools (patchelf / binutils) in the final
# runtime stage.

ARG GO_VERSION=1.27.5
ARG GO_IMAGE_DIGEST=sha256:69a66737734b5ce5a8fd0d5f4a6f2cfa052d4c5771d9617947b0603680551deb
ARG UBUNTU_DIGEST=sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391
ARG CUDA_HEADERS_IMAGE=nvcr.io/nvidia/cuda-dl-base:26.08-cuda13.4-devel-ubuntu24.04@sha256:843a5e81ed49ad2a2787aa10e48e926dc1f9440522a122ec2a637c27039fc77d

FROM ${CUDA_HEADERS_IMAGE} AS cuda-headers
FROM gcc:15.2.0-bookworm@sha256:9ca91b05c7b07d2979f16413e8b2cd6ec8a7c80ffca4121ccab0aeba33f90460 AS gcc-15

# =============================================================================
# Stage: Go Builder - Compile static Hibernaut binaries from source
# =============================================================================
FROM golang:${GO_VERSION}@${GO_IMAGE_DIGEST} AS go-builder

ARG TARGETOS=linux
ARG TARGETARCH=amd64
ARG VERSION=0.2.1
ARG GIT_COMMIT=unknown

WORKDIR /workspace
COPY go.mod go.sum ./
COPY third_party/ai-dynamo-snapshot/api/go.mod third_party/ai-dynamo-snapshot/api/go.sum ./third_party/ai-dynamo-snapshot/api/
COPY third_party/ai-dynamo-snapshot/agent/go.mod third_party/ai-dynamo-snapshot/agent/go.sum ./third_party/ai-dynamo-snapshot/agent/
RUN go mod download && cd third_party/ai-dynamo-snapshot/agent && go mod download

COPY cmd/ ./cmd/
COPY pkg/ ./pkg/
COPY third_party/ai-dynamo-snapshot/api/ ./third_party/ai-dynamo-snapshot/api/
COPY third_party/ai-dynamo-snapshot/agent/ ./third_party/ai-dynamo-snapshot/agent/

RUN set -eu; \
    LDFLAGS="-w -s -X github.com/gke-labs/hibernaut/pkg/buildinfo.Version=${VERSION} -X github.com/gke-labs/hibernaut/pkg/buildinfo.GitCommit=${GIT_COMMIT}"; \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -ldflags="${LDFLAGS}" -o /out/hibernaut-controller ./cmd/hibernaut-controller; \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -ldflags="${LDFLAGS}" -o /out/hibernaut-agent ./cmd/hibernaut-agent; \
    cd /workspace/third_party/ai-dynamo-snapshot/agent; \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -ldflags="-w -s" -o /out/nsrestore ./cmd/nsrestore; \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -ldflags="-w -s" -o /out/snapshot-restore-proxy ./cmd/snapshot-restore-proxy

# =============================================================================
# Stage: C Helper Builder - Compile cuda-checkpoint-helper & ns-bind-mount
# =============================================================================
FROM ubuntu:24.04@${UBUNTU_DIGEST} AS c-helper-builder

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends build-essential \
    && rm -rf /var/lib/apt/lists/*

COPY --from=cuda-headers /usr/local/cuda/include/ /opt/cuda/include/
COPY --from=cuda-headers /usr/local/cuda/lib64/stubs/ /opt/cuda/lib64/stubs/

WORKDIR /workspace
COPY third_party/ai-dynamo-snapshot/agent/cmd/cuda-checkpoint-helper/ ./cmd/cuda-checkpoint-helper/
COPY third_party/ai-dynamo-snapshot/agent/cmd/ns-bind-mount/main.c ./cmd/ns-bind-mount/main.c
COPY third_party/ai-dynamo-snapshot/agent/cmd/criu-pinned-exec/main.c ./cmd/criu-pinned-exec/main.c
COPY third_party/ai-dynamo-snapshot/agent/cmd/criu-agent-nsenter/main.c ./cmd/criu-agent-nsenter/main.c

RUN make -C cmd/cuda-checkpoint-helper helper CUDA_ROOT=/opt/cuda \
    && cp cmd/cuda-checkpoint-helper/bin/cuda-checkpoint-helper /cuda-checkpoint-helper \
    && gcc -O2 -D_FORTIFY_SOURCE=3 -Wall -Wextra -Werror -o /ns-bind-mount cmd/ns-bind-mount/main.c \
    && gcc -static -O2 -D_FORTIFY_SOURCE=3 -Wall -Wextra -Werror -o /criu-pinned-exec cmd/criu-pinned-exec/main.c \
    && gcc -static -O2 -D_FORTIFY_SOURCE=3 -Wall -Wextra -Werror -o /criu-agent-nsenter cmd/criu-agent-nsenter/main.c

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
    printf '%s\n' \
      "GKE Hibernaut Patched CRIU Build Instructions (Upstream Snapshot f3c21d70, post-v4.2.1)" \
      "=======================================================================================" \
      "" \
      "Upstream repo:  https://github.com/checkpoint-restore/criu" \
      "Upstream ref:   upstream CRIU development snapshot ${CRIU_UPSTREAM_COMMIT} (post-v4.2.1, v4.2.1-dev)" \
      "Upstream URL:   https://github.com/checkpoint-restore/criu/archive/${CRIU_UPSTREAM_COMMIT}.tar.gz" \
      "Source archive: /legal/CRIU/criu-src.tar.gz (sha256=${CRIU_SRC_SHA256})" \
      "Patch file:     /legal/CRIU/criu-gke-hibernaut.patch" \
      "Plugin source:  /legal/CRIU/snapshot_inet_remap.c" \
      "Dockerfile:     /legal/hibernaut/Dockerfile" \
      "License:        /legal/CRIU/COPYING (GPL-2.0-only)" \
      "" \
      "1. Install build dependencies (Ubuntu 24.04):" \
      "  apt-get update && apt-get install -y --no-install-recommends \\" \
      "    binutils build-essential ca-certificates curl libbsd-dev libcap-dev \\" \
      "    libgnutls28-dev libnet1-dev libnftables-dev libnl-3-dev \\" \
      "    libnl-route-3-dev libprotobuf-c-dev libprotobuf-dev patch patchelf \\" \
      "    pkg-config protobuf-c-compiler protobuf-compiler python3 \\" \
      "    python3-protobuf tar uuid-dev" \
      "" \
      "2. Verify checksum, extract, patch, and compile CRIU + plugin:" \
      "  echo '${CRIU_SRC_SHA256}  criu-src.tar.gz' | sha256sum -c -" \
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
      "  # Copy Ubuntu 24.04 glibc (libc.so.6, libm.so.6, libdl.so.2, libpthread.so.0, librt.so.1," \
      "  # libresolv.so.2) into /snapshot-binaries/libc/ and CRIU runtime shared libraries into" \
      "  # /snapshot-binaries/lib/ (see /legal/hibernaut/Dockerfile bundle stage for exact ldd list)." \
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
       musl-tools make gcc binutils \
    && rm -rf /var/lib/apt/lists/* \
    && cargo install cbindgen --version 0.29.4 --locked \
    && rustup target add "${arch}-unknown-linux-musl" \
    && rustup component add rust-src rustfmt clippy

WORKDIR /cuinterpose
COPY third_party/ai-dynamo-snapshot/agent/cmd/cuinterpose/ ./
RUN make test-native

FROM scratch AS cuinterpose-export
COPY --from=cuinterpose-builder /cuinterpose/build/ /

FROM cuinterpose-builder AS cuinterpose-gpu-tests-builder
RUN set -eu; \
    arch="$(uname -m)"; \
    cd /cuinterpose/rust; \
    cargo test --no-run --locked -p cuinterpose-gpu-tests --test gpu --target "${arch}-unknown-linux-gnu"; \
    test_bin="$(find "target/${arch}-unknown-linux-gnu/debug/deps" -maxdepth 1 -type f -executable -name 'gpu-*' | head -n 1)"; \
    test -n "${test_bin}"; \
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

# Upgrade glibc (libc6, libc-bin) from noble-security (>= 2.39-0ubuntu8.13, CVE-2026-136270)
# because the pinned ubuntu:24.04 digest (noble-20261120.1) still ships 2.39-0ubuntu8.12.
RUN apt-get update && apt-get install -y --no-install-recommends \
    --only-upgrade libc6 libc-bin \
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
    cp -Lf "$(ldd /bin/tar | awk '/ld-linux/ && !/=>/ {print $1}')" /snapshot-binaries/libc/ld-linux-x86-64.so.2; \
    for f in /snapshot-binaries/criu /usr/local/bin/cuda-checkpoint-helper /usr/local/bin/cuinterpose-coordinator /usr/lib/x86_64-linux-gnu/libprotobuf.so* /usr/lib/x86_64-linux-gnu/libgnutls.so*; do \
      [ -e "$f" ] || continue; \
      ldd "$f" 2>/dev/null | awk '/=> \//{print $3}'; \
    done | sort -u \
    | grep -Ev '^/(tmp/)?snapshot-binaries/' \
    | grep -E '/(libc|libm|libmvec|libdl|libpthread|librt|libresolv|libutil|libanl|libnsl)[.-]' \
    | xargs -r -I{} cp -Lf {} /snapshot-binaries/libc/; \
    for f in /snapshot-binaries/* /snapshot-binaries/criu-plugins/*.so; do \
      [ -f "$f" ] || continue; \
      ldd "$f" 2>/dev/null | awk '/=> \//{print $3}'; \
    done | sort -u \
    | grep -Ev '^/(tmp/)?snapshot-binaries/|/(ld-linux|libc|libm|libmvec|libdl|libpthread|librt|libresolv|libutil|libanl|libnsl|libthread_db|libcuda|libnvidia)[.-]' \
    | xargs -r -I{} cp -Lf {} /snapshot-binaries/lib/; \
    for f in /snapshot-binaries/criu /snapshot-binaries/cuda-checkpoint-helper /snapshot-binaries/cuinterpose-coordinator; do \
      [ -f "$f" ] || continue; \
      if readelf -l "$f" 2>/dev/null | grep -q 'ld-linux'; then \
        patchelf \
          --set-interpreter /tmp/snapshot-binaries/libc/ld-linux-x86-64.so.2 \
          --set-rpath /tmp/snapshot-binaries/libc:/tmp/snapshot-binaries/lib \
          "$f"; \
        ! readelf -d "$f" | grep -q '(RPATH)'; \
        readelf -d "$f" | grep -q '(RUNPATH)'; \
      fi; \
    done; \
    for so in /snapshot-binaries/criu-plugins/*.so; do \
      [ -f "$so" ] || continue; \
      patchelf --set-rpath /tmp/snapshot-binaries/libc:/tmp/snapshot-binaries/lib "$so"; \
      ! readelf -d "$so" | grep -q '(RPATH)'; \
      readelf -d "$so" | grep -q '(RUNPATH)'; \
    done; \
    : > /snapshot-binaries/empty-preload; \
    chown 0:0 /snapshot-binaries/empty-preload; \
    chmod 0444 /snapshot-binaries/empty-preload; \
    chmod 0644 \
      /snapshot-binaries/snapshot-cuda/libcuinterpose.so \
      /snapshot-binaries/snapshot-cuda/libcuinterpose_core.so; \
    chmod 0755 \
      /snapshot-binaries/criu \
      /snapshot-binaries/criu-pinned-exec \
      /snapshot-binaries/nsrestore \
      /snapshot-binaries/snapshot-restore-proxy \
      /snapshot-binaries/cuda-checkpoint-helper \
      /snapshot-binaries/cuinterpose-coordinator \
      /snapshot-binaries/snapshot-cuda/cuinterpose-launch; \
    [ ! -e /snapshot-binaries/tar ]; \
    [ -f /snapshot-binaries/empty-preload ] && [ ! -L /snapshot-binaries/empty-preload ] && [ ! -s /snapshot-binaries/empty-preload ]; \
    test "$(stat -c '%a:%u:%g' /snapshot-binaries/empty-preload)" = "444:0:0"; \
    ! readelf -l /snapshot-binaries/nsrestore | grep -q 'Program interpreter'; \
    ! readelf -l /snapshot-binaries/cuinterpose-coordinator | grep -q 'Program interpreter'; \
    ! readelf -l /snapshot-binaries/criu-pinned-exec | grep -q 'Program interpreter'; \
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

# Upgrade glibc (libc6, libc-bin) from noble-security (>= 2.39-0ubuntu8.13, CVE-2026-136270)
# because the pinned ubuntu:24.04 digest (noble-20261120.1) still ships 2.39-0ubuntu8.12.
RUN apt-get update && apt-get install -y --no-install-recommends \
    --only-upgrade libc6 libc-bin \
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
    tar \
    util-linux \
    && rm -rf /var/lib/apt/lists/*

COPY LICENSE NOTICE THIRD_PARTY_NOTICES.md Dockerfile /legal/hibernaut/
COPY --from=criu-builder /tmp/criu/COPYING /legal/CRIU/COPYING
COPY --from=criu-builder /tmp/criu-src.tar.gz /legal/CRIU/criu-src.tar.gz
COPY --from=criu-builder /tmp/criu-gke-hibernaut.patch /legal/CRIU/criu-gke-hibernaut.patch
COPY --from=criu-builder /tmp/BUILD_INSTRUCTIONS.txt /legal/CRIU/BUILD_INSTRUCTIONS.txt
COPY third_party/ai-dynamo-snapshot/agent/plugins/inet-remap/snapshot_inet_remap.c /legal/CRIU/snapshot_inet_remap.c

COPY --from=c-helper-builder /cuda-checkpoint-helper /usr/local/bin/cuda-checkpoint-helper
COPY --from=c-helper-builder /ns-bind-mount /usr/local/sbin/ns-bind-mount
COPY --from=c-helper-builder /criu-pinned-exec /usr/local/libexec/criu-pinned-exec
COPY --from=c-helper-builder /criu-agent-nsenter /usr/local/libexec/criu-agent-nsenter
COPY --from=criu-builder /criu-install/usr/local/lib/snapshot/ /usr/local/lib/snapshot/
COPY --from=cuinterpose-builder /cuinterpose/build/cuinterpose-coordinator /usr/local/bin/cuinterpose-coordinator
COPY --from=cuinterpose-builder /cuinterpose/build/cuinterpose-launch /usr/local/bin/cuinterpose-launch
COPY --from=cuinterpose-builder /cuinterpose/build/libcuinterpose.so /usr/local/lib/snapshot/libcuinterpose.so
COPY --from=cuinterpose-builder /cuinterpose/build/libcuinterpose_core.so /usr/local/lib/snapshot/libcuinterpose_core.so
COPY --from=bundle /snapshot-binaries/ /snapshot-binaries/
COPY --from=go-builder /out/hibernaut-agent /usr/local/bin/hibernaut-agent
COPY --from=go-builder /out/hibernaut-controller /usr/local/bin/hibernaut-controller
COPY cmd/hibernaut-agent/entrypoint/hibernaut-agent-entrypoint.sh /usr/local/bin/hibernaut-agent-entrypoint.sh

RUN set -eu; \
    mkdir -p /checkpoints /var/criu-work /var/run/snapshot; \
    ln -sfn /snapshot-binaries /tmp/snapshot-binaries; \
    cp -Lf /snapshot-binaries/criu /usr/local/sbin/criu; \
    [ -f /snapshot-binaries/empty-preload ] && [ ! -L /snapshot-binaries/empty-preload ] && [ ! -s /snapshot-binaries/empty-preload ]; \
    test "$(stat -c '%a:%u:%g' /snapshot-binaries/empty-preload)" = "444:0:0"; \
    chmod 0755 \
      /usr/local/bin/cuda-checkpoint-helper \
      /usr/local/bin/cuinterpose-coordinator \
      /usr/local/bin/cuinterpose-launch \
      /usr/local/libexec/criu-pinned-exec \
      /usr/local/libexec/criu-agent-nsenter \
      /usr/local/sbin/ns-bind-mount \
      /usr/local/sbin/criu \
      /usr/local/bin/hibernaut-agent \
      /usr/local/bin/hibernaut-controller \
      /usr/local/bin/hibernaut-agent-entrypoint.sh; \
    /usr/local/bin/hibernaut-controller --version; \
    /usr/local/bin/hibernaut-agent --version; \
    /usr/local/libexec/criu-agent-nsenter --help >/dev/null; \
    env -i /usr/local/sbin/criu --version; \
    env -i /usr/local/libexec/criu-pinned-exec --version 4</snapshot-binaries/libc/ld-linux-x86-64.so.2 5</snapshot-binaries/criu >/dev/null; \
    [ ! -e /snapshot-binaries/tar ]; \
    /usr/local/bin/cuinterpose-launch --library /usr/local/lib/snapshot/libcuinterpose.so -- /bin/true; \
    /snapshot-binaries/snapshot-cuda/cuinterpose-launch --library /snapshot-binaries/snapshot-cuda/libcuinterpose.so -- /bin/true

USER root
ENTRYPOINT ["/usr/local/bin/hibernaut-agent-entrypoint.sh"]
