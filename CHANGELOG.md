# Changelog

All notable changes to **GKE Hibernaut** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.5] - 2026-12-04

Security and dependency maintenance release that resolves all open Dependabot, `govulncheck`, and Artifact Analysis Go/stdlib vulnerability findings (`GHSA-vwhp-8p66-mq4f`, `GHSA-mjcv-p78q-w5fw`, `GHSA-q7gw-24fr-5p69`, `GHSA-fpmh-frq8-7rj8`, `GO-2026-6859`, `GO-2026-6860`, `GO-2026-6866`, and `go 1.27.3` stdlib/toolchain advisories), updates Go to `1.27.4`, Go modules, the `CuInterpose` Rust build toolchain (`rust:1.100.0-slim-bookworm`), and GitHub Actions workflow pins, synchronizes `THIRD_PARTY_NOTICES.md`, and cleans up synthetic secret-scanner test fixtures and documentation wording. This release introduces zero feature, CRD, CRIU, CUDA, or storage-engine logic changes relative to `v0.1.2`.

### Upgrade notes

1. No CRD schema or webhook changes are required when upgrading from `v0.1.2`, `v0.1.3`, or `v0.1.4` (when upgrading from `v0.1.1`, follow the `v0.1.2` upgrade steps below first).
2. Rebuild the runtime image from `v0.1.5` to pick up Go `1.27.4`, the patched Go module dependencies, and the updated Rust `1.100.0` `CuInterpose` toolchain, set `image.tag: "v0.1.5"` and the matching `image.digest` in `my-values.yaml`, and upgrade with `-f my-values.yaml`. Do not use `--reuse-values`.
3. Because recompiling `libcuinterpose_core.so` with Rust `1.100.0` changes its SHA-256 relative to `v0.1.2` through `v0.1.4`, already-running GPU Pods continue training uninterrupted across the upgrade, emit `Warning CuInterposeVersionSkew`, and perform a one-time fast cold restart on their next preemption before warm-restoring normally. Upgrade all MultiKueue worker clusters together before cross-cluster failover.

### Security

- Upgraded the Go toolchain from `1.27.3` to `1.27.4` across `Dockerfile` (SHA-pinned `golang:1.27.4`), `go.work`, `go.mod`, `third_party/ai-dynamo-snapshot/{agent,api}/go.mod`, `CONTRIBUTING.md`, and `docs/quickstart.md` to resolve `CVE-2026-97054` (`GO-2026-6859`) and `go 1.27.3` toolchain/stdlib advisories (`CVE-2026-97033` through `CVE-2026-97043`).
- Upgraded `github.com/containerd/containerd/v2` (`v2.3.6` -> `v2.4.2`) to resolve High advisory `GHSA-vwhp-8p66-mq4f` (`CVE-2026-95839`).
- Upgraded `github.com/klauspost/compress` (`v1.19.0` -> `v1.20.2`) to resolve reachable advisory `GHSA-fpmh-frq8-7rj8` (`CVE-2026-116591` / `GO-2026-6865`).
- Upgraded `github.com/moby/sys/user` (`v0.4.0` -> `v0.4.1`) to resolve Medium advisory `GHSA-mjcv-p78q-w5fw` (`CVE-2026-61801`).
- Upgraded `go.opentelemetry.io/otel`, `go.opentelemetry.io/otel/metric`, and `go.opentelemetry.io/otel/trace` (`v1.46.0` -> `v1.47.0`), and added transitive `go.opentelemetry.io/otel/log` and `go.opentelemetry.io/otel/sdk` at `v1.47.0`, across workspace modules to resolve Medium advisory `GHSA-q7gw-24fr-5p69` (`CVE-2026-128085`).
- Upgraded `golang.org/x/net` (`v0.60.0` -> `v0.62.0`, along with transitive `golang.org/x/term` `v0.47.0` and `golang.org/x/text` `v0.43.0`) across workspace modules to resolve `CVE-2026-97045` (`GO-2026-6866`) and `CVE-2026-78661` (`GO-2026-6860`).

### Changed

- Updated Go dependencies across `go.mod`, `go.sum`, `go.work.sum`, and `third_party/ai-dynamo-snapshot/{agent,api}/go.{mod,sum}` (including `k8s.io/*` `v0.37.0` -> `v0.37.3`, `google.golang.org/grpc` `v1.83.2` -> `v1.85.0`, `google.golang.org/protobuf` -> `v1.36.12`, `github.com/checkpoint-restore/go-criu/v8` `v8.4.0` -> `v8.5.0`, `github.com/klauspost/compress` `v1.19.0` -> `v1.20.2`, `github.com/cyphar/filepath-securejoin` `v0.6.0` -> `v0.7.0`, `golang.org/x/net` `v0.60.0` -> `v0.62.0`, and `golang.org/x/sys` `v0.48.0` -> `v0.49.0`).
- Updated the SHA-pinned `CuInterpose` Rust builder image in `Dockerfile` from `rust:1.95.0-slim-bookworm` to `rust:1.100.0-slim-bookworm` (and matching `rustc` version check and `docs/quickstart.md` build prerequisite).
- Updated SHA-pinned GitHub Actions in `.github/workflows/ci.yml` (`actions/checkout` `v6.1.0` -> `v7.0.1`, `actions/setup-go` `v6.5.0` -> `v7.1.0`).
- Synchronized `THIRD_PARTY_NOTICES.md` 1:1 with the updated Go dependency graph, `filepath-securejoin` `v0.7.0` `MPL-2.0` notice, and Rust `1.100.0` build-stage toolchain entry.
- Updated benchmark context notes in `README.md` and `docs/benchmarks.md` to document the `v0.1.5` dependency updates and live GKE GPU regression verification accurately, and standardized regional Cloud Storage bucket terminology in `docs/known-issues.md`.

### Fixed

- Split synthetic dummy JWT test literals in `hack/collect_debug_test.py` via runtime string concatenation to eliminate false-positive secret-scanner triggers while keeping all redaction assertions unchanged.

## [0.1.4] - 2026-12-03

Documentation-only release that reframes the guides around the three supported GKE scenarios and consolidates the S3-compatible storage setup. This release introduces zero runtime, CRIU, CUDA, CRD, Helm template, or storage-engine behavior changes relative to `v0.1.3` and `v0.1.2`, and adds no new third-party dependencies.

### Upgrade notes

1. No CRD schema, webhook, or runtime image changes are required when upgrading from `v0.1.3` to `v0.1.4` (existing `v0.1.3` installations do not need to redeploy; when upgrading from `v0.1.1` or `v0.1.2`, follow the `v0.1.2` and `v0.1.3` upgrade notes below).
2. If you build and deploy `v0.1.4` from source, set `image.tag: "v0.1.4"` and the matching `image.digest` in `my-values.yaml`, and upgrade with `-f my-values.yaml`. Do not use `--reuse-values`.

### Changed

- Reframed `README.md`, `docs/quickstart.md`, `docs/architecture.md`, and `examples/README.md` around GKE Standard and Cloud Storage with equal upfront coverage of Spot VM preemption, Kueue priority preemption and workload mixing, and MultiKueue cross-region failover.
- Consolidated the S3-compatible storage setup (`storage.provider: "s3"`, static credentials Secret, `make docker-build`, and `examples/s3-minio-values.yaml`) from `docs/quickstart.md` Section 9 into `docs/storage.md`, keeping the setup that needs no Google Cloud account complete in one place.
- Replaced versioned future roadmap commitments across `docs/known-issues.md`, `README.md`, `docs/benchmarks.md`, `docs/security-model.md`, and `docs/troubleshooting-and-uninstall.md` with an unversioned Planned Areas of Work section that points to GitHub Issues and `CONTRIBUTING.md`.
- Removed offline source archive commands and internal terminology from user-facing documentation.
- Pinned `git clone --branch v0.1.4` across `docs/configuration.md`, `docs/multikueue.md`, `docs/storage.md`, `docs/upgrading.md`, and `docs/workloads.md`, and extended `hack/set-version.sh`, `hack/verify-compliance.sh`, and `hack/chart_template_test.py` to keep `docs/upgrading.md`, `docs/storage.md`, and `docs/known-issues.md` synchronized on future releases.
- Grouped Dependabot updates in `.github/dependabot.yml` (`open-pull-requests-limit: 1` per ecosystem, monthly for Go, Cargo, and Docker, weekly for GitHub Actions, preserving the 7-day cooldown).

### Fixed

- The Cloud Build commands in the README and quickstart now pass `_GIT_COMMIT`. `.gcloudignore` excludes `.git`, and `cloudbuild.yaml` refuses release builds with an unknown commit.
- Corrected the kubelet shutdown grace budget and `KubeletShutdownGraceTooShort` threshold descriptions in `docs/architecture.md`, `docs/known-issues.md`, and `docs/storage.md` to match `hibernaut-agent` behavior (warning and metric below 100 s; 8 s margin above 30 s and 2 s margin at 30 s or less).
- Replaced the nonexistent `SnapshotFailed` event in `docs/troubleshooting-and-uninstall.md` with the actual capture-failure signals (`status.message`, `ColdRestartFallback`, `FallbackFailHalted`).
- Removed "encrypted" from the checkpoint object store description in `docs/configuration.md`: Hibernaut signs checkpoints with HMAC, and encryption at rest comes from the storage service.
- Removed a duplicate horizontal rule and a stale `v0.1.3` fix note in `docs/benchmarks.md`, and repaired the bottom compare links in `CHANGELOG.md`.

## [0.1.3] - 2026-12-02

Pre-public repository hygiene, module path alignment (`github.com/gke-labs/hibernaut`), Helm values JSON Schema validation, GitHub Actions CI, and zero-behavior-change domain file organization. This release introduces zero runtime, CRIU, CUDA, CRD, or storage-engine behavior changes relative to `v0.1.2`.

### Upgrade notes

1. No CRD schema or webhook changes are required when upgrading from `v0.1.2` to `v0.1.3` (when upgrading from `v0.1.1`, follow the `v0.1.2` upgrade steps below first).
2. `deploy/charts/gke-hibernaut/values.schema.json` now rejects unknown or misspelled Helm keys at install/upgrade time (users who intentionally pass custom keys on Helm `>= 3.16` can pass `--skip-schema-validation`).
3. Set `image.tag: "v0.1.3"` and the matching `image.digest` in `my-values.yaml`, and upgrade with `-f my-values.yaml`. Do not use `--reuse-values`.

### Added

- Helm values JSON Schema (`deploy/charts/gke-hibernaut/values.schema.json`, Draft-07) rejecting unknown or misspelled configuration keys across root and fixed-structure sections while keeping permissive scalar unions for existing templates and S3/GCS installs (users who intentionally pass custom keys on Helm `>= 3.16` can opt out with `--skip-schema-validation`), plus `home` and `sources` metadata in `Chart.yaml` and hidden-key documentation in `docs/configuration.md`.
- GitHub Actions CI workflow (`.github/workflows/ci.yml`) with 40-hex SHA-pinned GitHub-owned actions, read-only permissions, `go` (fmt/tidy/vet/build/race tests with `hack/check-go-test-skips.py` skip-budget enforcement), `repo` (Helm lint, manifest parity, compliance, `.git`-free source archive build), and `helm-compat` (Helm `v3.14.4`) jobs, plus Dependabot `github-actions` updates and GitHub issue/pull request templates redirecting security vulnerability reports to `https://g.co/vulnz`.
- `make verify-fmt` and `make verify-tidy` targets wired into `make check`.

### Changed

- Aligned the Go module path to `github.com/gke-labs/hibernaut`, defaulted unstamped `pkg/buildinfo.Version` to `"dev"`, and included root `go.mod` and `go.sum` in `SOURCE_COMMIT` provenance tracking.
- Pinned customer installation `git clone` commands to `--branch v0.1.3` and wired them along with secondary versioned doc headings into `hack/set-version.sh` and `hack/verify-compliance.sh`.
- Renamed Go and Python test files, test functions, and live gate drivers (`tier-a-regressions`, `tier-b-8gpu`) to descriptive domain names, and split `cmd/hibernaut-agent/main.go`, `cmd/hibernaut-controller/main.go`, and `pkg/gcsstore/gcsstore.go` into domain-scoped files with zero behavior changes.

## [0.1.2] - 2026-11-30

S3-compatible checkpoint storage, GCS Zonal Rapid Storage support, configurable snapshot retention and maximum snapshot age, upstream Kueue Pod and PodGroup support, custom controller owners, and MultiKueue stockout hold backoff. This release adds no new Go, Rust, or OS package dependencies relative to `v0.1.1`.

### Upgrade notes

1. Apply the updated CRD before you run `helm upgrade`, so that the API server accepts the new `status.lastSnapshotCreatedAt` and `status.previousSnapshotCreatedAt` fields:
   `kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml`
2. Set `image.tag: "v0.1.2"` and the matching `image.digest` in `my-values.yaml`, and upgrade with `-f my-values.yaml`. Do not use `--reuse-values`. Existing GKE and Cloud Storage installations keep the same defaults (`storage.provider: "gcs"`, `gcs.protocol: "auto"`, `controller.maxFallbackSnapshots: 1`, `controller.maxSnapshotAge: ""`).
3. The default `controller.webhookName` is now `z-hibernaut-webhook`. `helm upgrade` replaces the old `hibernaut-webhook` object automatically. If you installed from `deploy/manifests/install.yaml`, delete the old object:
   `kubectl delete mutatingwebhookconfiguration hibernaut-webhook --ignore-not-found`

For the full procedure, see [Upgrade GKE Hibernaut](docs/upgrading.md).

### Added

- S3-compatible checkpoint storage (`storage.provider: "s3"`), with AWS Signature Version 4 signing implemented on the Go standard library, static credentials from a Kubernetes Secret (`storage.s3.credentialsSecretRef`), and conditional writes with `If-None-Match` and `If-Match`. Conditional deletes fall back to an ETag check with `HEAD` on stores that return HTTP 501. Verified end to end with in-cluster MinIO on GKE GPU nodes; S3 mode makes no Google Cloud API calls. `agent.nvidiaDriverHostPath` (default `/home/kubernetes/bin/nvidia`) allows overriding the host NVIDIA driver mount path on non-GKE nodes whose workload containers expose `/usr/local/nvidia`.
- GCS Zonal Rapid Storage support through `gcs.protocol`. With `"auto"` (the default), regional and multi-regional buckets keep the JSON API, and buckets that reject JSON media operations switch to the XML API without needing the `storage.buckets.get` permission. `"json"` and `"xml"` force a protocol.
- Snapshot retention and expiry: `controller.maxFallbackSnapshots` (`0` or `1`) and `controller.maxSnapshotAge`, with the per-Pod overrides `hibernaut.gke.io/max-fallback-snapshots` and `hibernaut.gke.io/max-snapshot-age`, the `SnapshotExpired` event, and the `status.lastSnapshotCreatedAt` and `status.previousSnapshotCreatedAt` fields. Helm validates both values.
- Upstream Kueue Pod and PodGroup workloads (`kueue.x-k8s.io/pod-group-name`), and Pods owned by custom controllers through `hibernaut.gke.io/workload-key` and `hibernaut.gke.io/replica-index`.
- Queue-wait retention for suspended Kueue Pods: `controller.suspendedPodRetentionSeconds` (24 hours by default) and the per-Pod `hibernaut.gke.io/orphan-grace-period` annotation.
- Geometric MultiKueue stockout hold backoff: `controller.multiKueueStockoutHold.maxHoldDuration` (`15m` by default) and `backoffFactor` (`2.0` by default; set `1.0` for constant holds).
- `computeClasses.forceRender`, which renders the turnkey ComputeClasses even when `storage.provider` is `"s3"`.
- Recognition of the `karpenter.sh/disrupted` taint as an eviction signal.
- Guides for preemption scenarios, workload types, MultiKueue, checkpoint storage, and upgrades, and examples for manual node pools, PriorityClass preemption, custom controllers, StatefulSets, Indexed sweeps, Zonal Rapid Storage, and MultiKueue workers.

### Changed

- The default `controller.webhookName` is `z-hibernaut-webhook`, so that Kubernetes runs Hibernaut's webhook after Kueue's webhook. This keeps the `kueue.x-k8s.io/role-hash` annotation identical on cold-start and warm-restore PodGroup Pods.
- The ceiling for `controller.multiKueueStockoutHold.holdDuration` is now `60m` (was `5m`). The default stays `45s`.
- With `storage.provider: "s3"`, the chart skips the ComputeClasses and their `cloud.google.com` RBAC rule, turns off Workload Identity enforcement and the Spot Capacity Advisor, and also schedules `hibernaut-agent` on nodes labeled `nvidia.com/gpu.present=true`.
- `hack/setup-tester-namespace.sh` takes `--principal` and `--iam-member`. The previous flag names still work.
- Restructured the documentation: a shorter README and quickstart, and task guides in `docs/`.

### Fixed

- Setting `controller.failedSnapshotTTLHours`, `controller.defaultCrossClusterStockoutEvictAfter`, or `agent.minHostAvailableMiB` to `0` (or `controller.defaultCrossClusterStockoutEvictAfter` to `false`) no longer reverts silently to the chart default. Helm now rejects invalid values for these settings.
- `controller.failedSnapshotTTLHours` now also applies to `hibernaut-agent`. Previously, the agent always used the default of 24 hours.

### Security

- Node-scoped controller actions, such as restore claims, restore slot checks, and Pod annotation patches, reject cross-node requests and forged snapshot IDs, and fail closed on transient API server errors.
- S3 endpoints must use HTTPS unless `storage.s3.allowInsecureHTTP` is `true`. Hibernaut rejects endpoints that resolve to link-local, cloud metadata, loopback, unspecified, or multicast addresses, and checks the address again when it connects. `hack/collect-debug.sh` redacts S3 credentials and Signature Version 4 headers.

## [0.1.1] - 2026-11-23

Performance, multi-GPU collective quiesce reliability, zero-config multi-process peer discovery, MultiKueue-only stockout hold scoping, and onboarding improvements (`hibernaut.gke.io/v1alpha1` API) with zero third-party dependency changes relative to `v0.1.0`.

### Upgrade notes

1. **Apply the updated CRD first:** Always run `kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml` **before** running `helm upgrade` (Helm 3 does not upgrade files in `crds/`).
2. **Do not use `--reuse-values`:** Both `image.repository` and `image.digest` (`sha256:<64-hex>`) are required by default in Helm (`image.allowTagOnly: true` opts into mutable tag-only local dev installs). Update `image.repository`, `image.tag` (`v0.1.1`), and `image.digest` in `my-values.yaml` (or pass all three `--set image.repository=... --set image.tag=v0.1.1 --set image.digest=sha256:...` with `--reset-then-reuse-values`).
3. **One-time `CuInterposeVersionSkew` cold restart for already-running GPU Pods:** Because `v0.1.1` updates `libcuinterpose.so` and `libcuinterpose_core.so`, GPU Pods that were already running before `helm upgrade` continue training uninterrupted across the upgrade, emit `Warning CuInterposeVersionSkew`, and perform a fast (`< 0.5 s` `4 KiB` `manifest.yaml` preflight, `0` chunk downloads) one-time `ColdRestartFallback` on their next preemption before warm-restoring on all subsequent hops. Upgrade all MultiKueue worker clusters together before cross-cluster failover.

### Added

- **Parallel Multi-Thread Sidecar Carrier Save (`write_parallel`) & Elastic Bounce Window (`CuInterpose`):**
  - Added multi-threaded parallel sidecar carrier evacuation (`CUINTERPOSE_SIDECAR_WRITE_THREADS`, default `4` pre-spawned worker threads per GPU rank across `256 MiB` stripes, `CUINTERPOSE_SIDECAR_WRITE_STRIPE_MIB` clamped `16..256`) using a lock-free `ftruncate` + `mmap(MAP_SHARED)` `tmpfs` fast path (`CUINTERPOSE_SIDECAR_WRITE_MMAP=1`) with `2 MiB` `madvise(MADV_POPULATE_WRITE)` sub-chunk pre-faulting, monotonic post-join `.wm` watermark updates, torn-free double-`Pread` reads in `hibernaut-agent`, and automatic `pwrite64` fallback (with clean `N -> N-1` snapshot rollback if staging `tmpfs` fills).
  - Accelerates pure GPU `DtoH` capture by **`1.36x - 2.64x`** across all `9` GKE Standard multi-GPU Spot machine families compared to `v0.1.0` (including `2.41x - 2.64x` on `~563-565 GiB` `8x H100`, cutting `VRAM-Max` local capture from `~44 s` to `~21 s` and end-to-end Spot save to `44.05-47.81 s`).
  - Updated elastic multi-rank bounce buffer sizing (`CUINTERPOSE_SIDECAR_WINDOW_MIB`) to preserve the `4 GiB` aggregate ceiling (`512 MiB`/rank on `8` GPUs) under tight Pod memory (`<= 32 GiB` net headroom) while scaling smoothly up to `2,048 MiB`/rank (`16 GiB` aggregate) on unconstrained large-RAM `8-GPU` hosts (`>= 68 GiB` net headroom).
- **Zero-Config Multi-Process Peer Discovery (`mp.spawn`, Single-Node `Ray` & Fractional GPUs up to `64` Ranks):**
  - `cuinterpose-coordinator` now counts active carrier-bearing CUDA processes (`active_peers`, up to `64` local ranks) dynamically on every checkpoint and restore pass and enforces a `max(explicit_env, active_peers)` safety floor, enabling `torch.multiprocessing.spawn` (`mp.spawn`), single-node `Ray` (`ray.init(num_gpus=N)`), and custom Python `multiprocessing` launchers to size per-rank bounce buffers automatically without setting `LOCAL_WORLD_SIZE`.
  - Deferred `dlopen("libcuinterpose_core.so")` inside `libcuinterpose.so` until `cuInit` succeeds so non-CUDA helper processes (`raylet`, `gcs_server`, CPU data-loader workers) remain untouched.

### Changed

- **Mid-Collective Multi-Rank Quiesce Catch-Up & Bounded `WorkloadState` Persistence:**
  - Improved multi-GPU split-collective quiesce (`QuiesceProcessTreeForCuInterpose`) to selectively reopen and re-pause `CuInterpose` futex hook gates on lagging ranks across up to `6` catch-up sub-rounds (`HIBERNAUT_QUIESCE_CATCHUP_R1_MS`..`R6_MS`) with immediate busy-rank collective drain detection and fail-closed abort if any rank remains partially locked before `ptrace` detach.
  - Isolated `SaveWorkloadState` inside a dedicated bounded `context.WithoutCancel` budget (`30 s` nominal, clamped within remaining host shutdown / Pod termination / `SIGTERM` grace) with detached `5 s` `WorkloadStateSyncFailed` `Event` reporting and unified reference-clock orphan-sweep evaluation.
- **Turnkey MultiKueue-Only Stockout Hold, Strict Helm Booleans & Onboarding Polish:**
  - Enabled `controller.multiKueueStockoutHold.enabled: true` (`holdDuration: "45s"`, validated between `5s` and `5m`) by default while scoping `LocalQueue` `stopPolicy: Hold` **strictly to MultiKueue (`kueue.x-k8s.io/multikueue-origin`) and `hibernaut.gke.io/cross-cluster: "true"` workloads** (never touching single-cluster Kueue `LocalQueue`s), narrowing `localqueues` RBAC to `get/list/watch/update`, preserving operator `Hold` / `HoldAndDrain` policies set prior to stockout, and enforcing strict fail-closed boolean validation across all Helm chart flags.
  - Expanded `1x NVIDIA L4` `ComputeClass` fallbacks (`g2-standard-12 -> g2-standard-16 -> g2-standard-8`) in `hibernaut-spot-l4` and `hibernaut-flex-start-l4`, added `examples/workloads/pytorch-spot-1gpu-job.yaml`, hardened `SOURCE_COMMIT` root resolution across `Makefile`, `cloudbuild.yaml`, and `hack/build-customer-bundle.sh`, and improved `hack/collect-debug.sh` `port-forward` readiness polling (`8 s` poll + `/dev/tcp` fallback) while preserving all `15` secret redactions.

## [0.1.0] - 2026-11-17

Initial experimental release (`hibernaut.gke.io/v1alpha1` API) of **GKE Hibernaut** for zero-code, state-preserving GPU checkpoint and warm restore on Google Kubernetes Engine (GKE) Standard clusters.

### Added

- **Streaming GPU + Host Checkpoint/Restore Engine (`CuInterpose` + `PE_DIRECT_PROC_VM`):**
  - Node-local `hibernaut-agent` (`DaemonSet`, `system-node-critical`) paired with `500 ms` GCE Spot metadata preemption polling and authenticated `/prestop` (`127.0.0.1:18443/prestop` `HMAC-v1`) lifecycle gating to checkpoint multi-GPU workloads inside GCE's `120 s` Spot preemption window (`~107 s` effective capture budget on `120 s / 5 s` `ComputeClass` nodes).
  - Combines NVIDIA `cuda-checkpoint` (`R580+`) + `CuInterpose` virtual-memory/NVLink P2P remapping with metadata-only CRIU `page-server` (`PE_DIRECT_PROC_VM`, upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, post-`v4.2.1`), concurrent `process_vm_readv` workers, zero-chunk elision, adaptive `zstd` compression, `LiveTail` schedule-time pre-staging, `/checkpoints` `2 MiB` PMD hugepage `tmpfs` staging, `/ephemeral-staging` disk spillover, and commit-gated `N-1` GCS garbage collection.
- **Kubernetes, Kueue (`v1beta2`) & MultiKueue Orchestration:**
  - Unprivileged 2-replica HA `hibernaut-controller` (`Deployment`) supporting single-node GPU `batch/v1` `Job`, `JobSet` (`v1alpha2`), single-Pod Kubeflow `PyTorchJob` (`v1`, `1..8` GPUs), single-cluster Kueue `WorkloadPriorityClass` in-place preemption, MultiKueue cross-cluster/cross-region continuation (via HMAC-signed `WorkloadState` in GCS), GCE Spot Capacity Advisor zone scoring, turnkey 9-SKU `hibernaut-spot-*` `ComputeClass` templates (`L4`, `RTX PRO 6000`, `A100-40GB`, `16x A100-40GB`, experimental `A100-80GB` with `pauseNvmlCollectors=auto`, `H100`, `H100 Mega`, `H200`, `B200`), and fast `< 0.5 s` compatibility preflight fallback (`ColdRestart` or `Fail`).
  - Experimental support for opted-in `apps/v1` `StatefulSet` (`allow-statefulset: "true"`), plain `kube-scheduler` `PriorityClass` preemption, DWS Flex-Start `ComputeClass`es, and `Indexed` `Job`/`JobSet` `independent-tasks` arrays, plus live-verified Cloud Filestore (`RWX`), GCE Persistent Disk (`RWO`), read-only Cloud Storage FUSE (`gcsfuse`), `Distroless` (`glibc >= 2.35`), and `readOnlyRootFilesystem: true` GPU Pod support.
- **Agent-Rooted Confinement, Admission Fencing & Supply-Chain Provenance:**
  - Agent-rooted `criu restore` (`criu-agent-nsenter` + `criu-pinned-exec`), `fexecve`-based `nsrestore --extract-criu-tmpfs-fd` `/dev/shm` extraction, `openat2`-confined `(st_dev, st_ino)` overlay/`emptyDir` capture and restore with `setuid`/`setgid`/`security.capability` stripping, permanent `MS_RDONLY` `/proc/sys` confinement, pod-slice frozen-cgroup `/proc` alignment, and two-layer `workload.PodRequiresSecurityBypass` admission/runtime refusal.
  - Keyless GKE Workload Identity Federation, namespace-bound `HMAC-SHA256` manifest signing with live zero-restart `Secret` rotation, `TokenReview`-authenticated `/internal/agent-action` proxy, three chart-managed CEL `ValidatingAdmissionPolicy` guards (`hibernaut-agent-node-scope-status`, `hibernaut-pod-annotation-guard`, `hibernaut-spec-guard`), immutable Helm `@sha256` image digest validation, Cloud Build SLSA provenance + SPDX/CycloneDX SBOM generation (`cloudbuild.yaml`), `hack/setup-tester-namespace.sh`, and `hack/collect-debug.sh`.

[Unreleased]: https://github.com/gke-labs/hibernaut/compare/v0.1.5...HEAD
[0.1.5]: https://github.com/gke-labs/hibernaut/compare/v0.1.4...v0.1.5
[0.1.4]: https://github.com/gke-labs/hibernaut/compare/v0.1.3...v0.1.4
[0.1.3]: https://github.com/gke-labs/hibernaut/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/gke-labs/hibernaut/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/gke-labs/hibernaut/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/gke-labs/hibernaut/releases/tag/v0.1.0
