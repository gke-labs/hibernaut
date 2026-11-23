# Changelog

All notable changes to **GKE Hibernaut** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.1] - 2026-11-23

Performance, multi-GPU collective quiesce reliability, zero-config multi-process peer discovery, MultiKueue-only stockout hold scoping, and onboarding improvements (`hibernaut.gke.io/v1alpha1` API) with zero third-party dependency changes relative to `v0.1.0`.

> **Mandatory Upgrade Steps (`v0.1.0` -> `v0.1.1`):**
> 1. **Apply the updated CRD first:** Always run `kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml` **before** running `helm upgrade` (Helm 3 does not upgrade files in `crds/`).
> 2. **Do not use `--reuse-values`:** Both `image.repository` and `image.digest` (`sha256:<64-hex>`) are required by default in Helm (`image.allowTagOnly: true` opts into mutable tag-only local dev installs). Update `image.repository`, `image.tag` (`v0.1.1`), and `image.digest` in `my-values.yaml` (or pass all three `--set image.repository=... --set image.tag=v0.1.1 --set image.digest=sha256:...` with `--reset-then-reuse-values`).
> 3. **One-time `CuInterposeVersionSkew` cold restart for already-running GPU Pods:** Because `v0.1.1` updates `libcuinterpose.so` and `libcuinterpose_core.so`, GPU Pods that were already running before `helm upgrade` continue training uninterrupted across the upgrade, emit `Warning CuInterposeVersionSkew`, and perform a fast (`< 0.5 s` `4 KiB` `manifest.yaml` preflight, `0` chunk downloads) one-time `ColdRestartFallback` on their next preemption before warm-restoring on all subsequent hops. Upgrade all MultiKueue worker clusters together before cross-cluster failover.

### Added, Changed & Fixed

- **Parallel Multi-Thread Sidecar Carrier Save (`write_parallel`) & Elastic Bounce Window (`CuInterpose`):**
  - Added multi-threaded parallel sidecar carrier evacuation (`CUINTERPOSE_SIDECAR_WRITE_THREADS`, default `4` pre-spawned worker threads per GPU rank across `256 MiB` stripes, `CUINTERPOSE_SIDECAR_WRITE_STRIPE_MIB` clamped `16..256`) using a lock-free `ftruncate` + `mmap(MAP_SHARED)` `tmpfs` fast path (`CUINTERPOSE_SIDECAR_WRITE_MMAP=1`) with `2 MiB` `madvise(MADV_POPULATE_WRITE)` sub-chunk pre-faulting, monotonic post-join `.wm` watermark updates, torn-free double-`Pread` reads in `hibernaut-agent`, and automatic `pwrite64` fallback (with clean `N -> N-1` snapshot rollback if staging `tmpfs` fills).
  - Accelerates pure GPU `DtoH` capture by **`1.36x - 2.64x`** across all `9` GKE Standard multi-GPU Spot machine families compared to `v0.1.0` (including `2.41x - 2.64x` on `~563-565 GiB` `8x H100`, cutting `VRAM-Max` local capture from `~44 s` to `~21 s` and end-to-end Spot save to `44.05-47.81 s`).
  - Updated elastic multi-rank bounce buffer sizing (`CUINTERPOSE_SIDECAR_WINDOW_MIB`) to preserve the `4 GiB` aggregate ceiling (`512 MiB`/rank on `8` GPUs) under tight Pod memory (`<= 32 GiB` net headroom) while scaling smoothly up to `2,048 MiB`/rank (`16 GiB` aggregate) on unconstrained large-RAM `8-GPU` hosts (`>= 68 GiB` net headroom).
- **Zero-Config Multi-Process Peer Discovery (`mp.spawn`, Single-Node `Ray` & Fractional GPUs up to `64` Ranks):**
  - `cuinterpose-coordinator` now counts active carrier-bearing CUDA processes (`active_peers`, up to `64` local ranks) dynamically on every checkpoint and restore pass and enforces a `max(explicit_env, active_peers)` safety floor, enabling `torch.multiprocessing.spawn` (`mp.spawn`), single-node `Ray` (`ray.init(num_gpus=N)`), and custom Python `multiprocessing` launchers to size per-rank bounce buffers automatically without setting `LOCAL_WORLD_SIZE`.
  - Deferred `dlopen("libcuinterpose_core.so")` inside `libcuinterpose.so` until `cuInit` succeeds so non-CUDA helper processes (`raylet`, `gcs_server`, CPU data-loader workers) remain untouched.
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
