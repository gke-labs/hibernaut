# Changelog

All notable changes to **Hibernaut** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.0] - 2026-12-27

> Hibernaut is experimental open-source software and is not an officially supported Google product.

Experimental opt-in multi-node GPU and x86_64 CPU-only gang checkpoint and warm restore over TCP/IP (including double opt-in KubeRay `RayCluster`/`RayJob`, 0-worker KubeRay `127.0.0.2` loopback heads, and 1-GPU-per-process JAX/XLA on CUDA), cross-cluster multi-node MultiKueue failover, `WorkloadState` v2 (`hmacV2`) retry-loop hardening and cross-cluster single-replica `Deployment` continuation, parallel RFC 1952 `/dev/shm` compression (`hibernaut-gzip`), `StatefulSet` `spec.ordinals.start` support, an expanded 10-case SDK compatibility gate, and Ubuntu OS / release-packaging hardening. The `Hibernaut` CRD (`crds/hibernauts.yaml`) is byte-identical to `v0.2.2`, and default Helm-rendered single-node manifests (with `multiNode` omitted or `false`) remain byte-identical to `v0.2.2` modulo the `0.2.2` to `0.3.0` version bump. `CuInterpose` Rust source is unchanged; the C frontend `libcuinterpose.so` adds `dlsym` chaining for `nccl*`.

### Upgrade notes

1. **Apply the CRD before `helm upgrade`:** `crds/hibernauts.yaml` is unchanged relative to `v0.2.2`, and default `values.yaml` keeps the same 119 active leaf keys. Still run `kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml` before `helm upgrade`.
2. **Expect a one-time `CuInterposeVersionSkew` cold restart for already-running GPU Pods:** Although `CuInterpose` Rust source (`libcuinterpose_core.so`) is unchanged, `libcuinterpose.so` now chains `dlsym` for `nccl*` with `libhibernaut_nccl_gate.so`, changing the hashed bundle SHA-256. Running GPU Pods keep training uninterrupted across the upgrade, emit `Warning CuInterposeVersionSkew`, and perform one cold restart on their next preemption before warm-restoring normally. Healthy-agent `SIGTERM` rollout protection from `v0.2.2` preserves `restoreAttempts` (up to 6 `status.restoreInterruptions`).
3. **Two-step staged enable for `multiNode.enabled` (and `multiNode.ray.enabled`):** Keep `multiNode` unset during the initial upgrade to `v0.3.0`. After every controller and agent Pod runs `v0.3.0`, enable `multiNode.enabled: true` (and optionally `multiNode.ray.enabled: true`) in a second `helm upgrade`. See [`docs/upgrading.md`](./docs/upgrading.md#from-v022-to-v030) and [`docs/multi-node.md`](./docs/multi-node.md#1-explicit-opt-in-and-upgrade-flow).
4. **Drain before disabling `multiNode.enabled` or rolling back:** When `multiNode.enabled` is `false`, gang GC pin scans are skipped. Drain, complete, or delete all active and suspended multi-node and opted-in KubeRay workloads with `--wait=true` before disabling `multiNode.enabled` or rolling back to `v0.2.2`, or GC may delete their `Hibernaut` resources and checkpoints.
5. **Upgrade all MultiKueue writers together for `hmacV2`:** `WorkloadState` v2 keeps v1 fields and `hmacSha256` byte-identical for rolling-upgrade compatibility, while `v0.2.2` writers omit `ext` and `hmacV2`. Upgrade every MultiKueue worker to `v0.3.0` (with matching `multiNode.vipCIDR` when using multi-node) before relying on cross-cluster single-replica `Deployment` warm restore or persisted cross-cluster restore-attempt caps. See [`docs/multikueue.md`](./docs/multikueue.md#cross-cluster-single-replica-deployment-continuation).
6. **Rebuild from source and upgrade with `-f my-values.yaml`:** Rebuild the runtime image from `v0.3.0` source per [`docs/quickstart.md`](./docs/quickstart.md), update `image.tag: "v0.3.0"` and `image.digest` in `my-values.yaml`, and upgrade with `-f my-values.yaml` (never `--reuse-values`).

### Added

- **Opt-in multi-node gang checkpoint and restore (Experimental, `multiNode.enabled: true` + `hibernaut.gke.io/multi-node: "true"`):**
  - Added deterministic per-gang Pod-local IPv4 VIPs on `hvn0` (`multiNode.vipCIDR`, default `198.18.0.0/24`, `/8` to `/30`, capped at `N <= 254` members), stateless `nftables` `raw` (`notrack`) 1:1 IPv4 translation, `hostAliases` and `hibernaut-gang-init` injection, CRIU `soccr` `TCP_MAXSEG` restoration (`multiNode.restoreMssFix`, default `"criu"`), Cilium conntrack priming (`multiNode.conntrackPrimer`, default `"auto"`, auto-disabling on non-Cilium CNIs such as legacy `netd`), and NUMA thread-affinity restoration.
  - Added the zero-NVIDIA-header `libhibernaut_nccl_gate.so` collective-alignment gate (read-only `/hibernaut-gang/cmd` + `process_vm_readv`), 8-shard `hibernaut-gang-state-0..7` ConfigMap state store (`700/896/980 KiB` watermarks, `240 KiB` Pod metadata budget) with batched async fan-out, decoupled assembly (`30m`) / staged-restore (`MemberStaged -> restoreGo`, where `WaitForRestoreGo` waits before invoking CRIU restore (`nsrestore`), with a `60 s` ordered-controller escape valve for controllers that create later Pods only after earlier ones are Ready, such as `LeaderWorkerSet` with `startupPolicy: LeaderReady`) / barrier (`multiNode.restoreBarrierTimeout`, default `15m`) clocks, and two-wave `hibernaut.gke.io/gang-restore` scheduling gating for standalone (non-Kueue) gangs suspended by escalation or a full-gang (`M2`) cut and warm-restore replacements arriving during `Escalating` or full-gang `Cutting` (Kueue-managed gangs normally skip the gate on both leader and standby replicas, except on the leader when a synced Kueue `Workload` cache holds zero matching `Workload` CRs; previously preempted indexes bind first, then remaining members).
  - Added resolvers for `batch/v1` `IndexedJob` (GPU and CPU), `JobSet`, `PyTorchJob` (non-elastic), Kubeflow Trainer v2 `TrainJob`, and `LeaderWorkerSet` (default `RecreateGroupOnPodRestart` runs `M2`; `restartPolicy: None` allows worker `M1` while leader `index == 0` forces `M2`; `independent-tasks` conflict emits `GangConfigConflict`), plus 8 digest-pinned runnable manifests under `examples/multi-node/` and the guide in [`docs/multi-node.md`](./docs/multi-node.md).
  - Added per-class survivor-hold policy (`multiNode.holdPolicy.{spotGPU,nonSpotGPU,spotCPU,nonSpotCPU}`, all defaulting to `auto`: `480s`/`900s`/`8` for GPU and `180s`/`300s`/`16` for CPU, plus `idleBudgetGPUHours: 0`), per-workload `hibernaut.gke.io/gang-mode`, `gang-hold-timeout`, and `gang-restore-barrier-timeout` annotations, and forced immediate `M2` on plain `kube-scheduler` `PriorityClass` preemption, Kueue eviction, root suspend/delete, Eviction API, and DWS Flex-Start `maxRunDuration`.
  - Added automatic TCP/socket NCCL/Gloo/OpenMPI env pinning on gang Pods, admission and runtime RDMA/GPUDirect/TCPX/TCPXO fail-open guards (`Warning RDMAUnsupported`), dual-stack IPv4/IPv6 support (IPv4 VIPs + external IPv6 remap; direct IPv6 peer sockets declined with `GangDirectPeerConnect`; IPv6-only declined fail-open), and 23 optional schema-validated `multiNode.*` Helm keys (with all 7 `HIBERNAUT_MULTI_NODE_*` env vars blocked in `validateExtraEnv`). See [`docs/configuration.md`](./docs/configuration.md#29-optional-multi-node-gang-coordination-keys-multinode---23-optional-keys-experimental).
- **Double opt-in KubeRay (Experimental, `multiNode.enabled: true` + `multiNode.ray.enabled: true`):**
  - Added whole-cluster `M2` hibernation for fixed-size `RayCluster` and `RayJob` (standalone `RayJob` requires explicit `spec.submissionMode: HTTPMode`, as omitted defaults to `K8sJobMode` and is declined fail-open with `Warning GangConfigConflict`; `K8sJobMode` or omitted is supported only for Kueue-managed `RayJob`, and non-empty `spec.clusterSelector` is declined with `Warning GangConfigConflict`), including multi-GPU-per-node, silent GPU workers (at most 1 NCCL collective group per gang), deferred resume, opt-in CRIU orphan-epoll skip (`HIBERNAUT_SKIP_ORPHAN_EPOLL`), and `KubeRay` + `MultiKueue` failover.
  - Added a non-gang 0-worker `RayCluster`/`RayJob` head path (same `RayJob` `submissionMode` and `clusterSelector` rules) binding `--node-ip-address=127.0.0.2`, `--dashboard-host=0.0.0.0`, and rewriting `RAY_ADDRESS=127.0.0.2:6379`, plus Plasma `GhostLimit` derivation (`object-store-memory + 64 MiB`, clamped to `[512 MiB, 4294967295]`, emitting `Warning GangRayGhostLimitCapped` only when exceeding the `4294967295` upper ceiling, not on the `512 MiB` floor) and pre-freeze deleted-FD refusal (`Warning GhostFileTooLarge`).
- **Multi-node JAX/XLA on CUDA (Experimental, 1 GPU per process):**
  - Added transparent `dlsym` NCCL gate interception chained with `libcuinterpose.so` for `RTLD_LOCAL` NCCL (supporting serialized 1-GPU-per-process JAX/XLA collectives with explicit heartbeat timeout `> 100 s`), reversible `Warning GangNCCLNotIntercepted` after `120 s` of unintercepted busy GPU work, and steady-state `Warning GangNCCLUnalignable` with fail-open pre-freeze cut decline on concurrent multi-GPU-per-process launches or multiple NCCL providers.
- **Cross-cluster multi-node failover, multi-bucket gang GC pinning, and `WorkloadState` v2 (`hmacV2`):**
  - Added HMAC-SHA256-signed `GangState` manifests (`<prefix>/gangs/<safeKey>/state.json`, `schemaVersion: 1`) with CAS `claimed` leases (`30m` TTL, `10m` renewal, pre-Open release, retryable HTTP `503` on live foreign claim) and an irrevocable `opening` fence (strict mutual exclusion under `fallback-policy: Fail`; `Warning GangOpeningFenceExpired` and cold start after `30m` under `ColdRestart`).
  - Added fail-closed multi-bucket gang GC pinning across `A` (`O` union `gcs.allowedBuckets`), covering `gcs.bucketsByZone`, `gcs.bucketsByQueue`, and `gcs.retiredBuckets` (preventing premature `RetiredBucketDrained`), with leader-only `24 h` tombstone pruning strictly in owned buckets `O` (`0` mutations on `A \ O`).
  - Added `WorkloadState` v2 (`ext` + `hmacV2`) with persisted restore-attempt caps (`2` local default, `6` global attempts, `6` global exempt interruptions; `FallbackFailHalted` + `spec.active=false` + parent Job suspend under `fallback-policy: Fail`) and Experimental cross-cluster single-replica `Deployment` warm restore via portable `TemplateHashV2` (`th2-<40hex>`).
- **Parallel `/dev/shm` compression (`hibernaut-gzip`) and workload/test breadth:**
  - Added `cmd/hibernaut-gzip` (static Go RFC 1952 stream filter using `klauspost/compress/gzip` at `BestSpeed`, `1 MiB` blocks), enabled by default on CRIU `tmpfs` dumps and configurable via `HIBERNAUT_FAST_TMPFS_GZIP` and `HIBERNAUT_TMPFS_GZIP_WORKERS` (falling back to system GNU `gzip` when disabled or on unsupported flags, `-df`, or positional file arguments).
  - Added non-zero `spec.ordinals.start` support for opted-in `StatefulSet` workloads across desired-state reconciliation, GC, and Kueue-evicted capture; see [`docs/workloads.md`](./docs/workloads.md#statefulset-experimental).
  - Expanded `test/live/sdk_compat_gate.py` from 6 to 10 cases (`bigquery`, `postgres`, `sqlite`, `ipython_kernel`) with digest-pinned default images, and added `TestGangScaleGate` (`N = 64/128/254`).

### Changed

- **MultiKueue stockout backoff reset:** `LocalQueue` stockout hold backoff now resets only on a durable `Resumed` warm restore (`hibernaut.gke.io/restored: "true"`, matching CR UID, Pod UID, and snapshot ID, and all `N` members `Open` for gangs), never on plain `PodRunning` or cold starts.
- **Reserved `hibernaut-gang` volume name:** Added `hibernaut-gang` to the reserved internal volume names for all opted-in Pods (including when `multiNode.enabled` is `false` or omitted); Pods declaring or referencing it are bypassed fail-open (admitted unmutated with `Warning PrivilegedUnsupported`). User-defined `hibernaut-gang-init` init containers remain untouched on single-node Pods and are declined fail-open with `Warning GangOptInDeclined` on opted-in multi-node gang Pods.
- **Support tiers (pre-freeze, no premature graduations):** New `v0.3.0` multi-node TCP gangs, double opt-in KubeRay (multi-node and 0-worker), 1-GPU-per-process multi-node JAX/XLA, and cross-cluster single-replica `Deployment` continuation enter as `Experimental`. `gcs.bucketsByQueue`, opted-in `StatefulSet`, native `LeaderWorkerSet` (`size: 1`), Kubeflow Trainer v2 `TrainJob` (`numNodes: 1`), DWS Flex-Start `maxRunDuration`, and CPU-only `c3d`, `c3`, `e2`, `n4d`, `c2d`, and `t2d` remain `Experimental`. Refreshed Helm `NOTES.txt` and `values.yaml` inline comments to match [`docs/known-issues.md`](./docs/known-issues.md).
- **Dependencies and CRIU patch:** Root `go.mod` adds direct `github.com/google/nftables v0.3.0` and `github.com/vishvananda/netlink v1.3.1` (plus 4 indirect modules; `api` and `agent` `go.mod`/`go.sum` are unchanged). `third_party/criu/criu-gke-hibernaut.patch` grows from 764 to 867 lines (SHA-256 `d6300bc6423675c64159920911219f14c33b4ac313ee599e6a2abeb705f106fb`) for `soccr` `TCP_MAXSEG` restore and opt-in `HIBERNAUT_SKIP_ORPHAN_EPOLL`.
- **Pre-freeze verification summary:** Verified H100 Mega 2x8 DDP (`0/5` slow bimodal on hardware-equivalent `a3-megagpu-8g` vs. `6/8` prior on `a3-highgpu-8g`; 16-flow `-19.5%` golden step time, `n = 1` golden run), 8-node RTX PRO 6000 DDP (`+1.12%` median / `+0.37%` pooled incremental `M2` vs. pre-cut; `+13.32%` static VIP opt-in overhead disclosed separately) and FSDP bf16 (`n = 1`), 4-node A100 MultiKueue (`3/3` bit-exact, `0` overlaps), 2-node JAX/XLA GPU (`9 s` cut / `2.35 s` restore, bit-exact) plus negative `GangNCCLUnalignable`, `CuInterpose` GPU tests (`72/72`), 512 MiB `/dev/shm` `hibernaut-gzip` (`15.37x` CRIU dump speedup, `7.75 s -> 0.50 s`, total capture `9.71 s -> 2.00 s`), live CPU scale through `N = 64` (`19 s` Gloo / `12 s` OpenMPI cut, `29 s` restore) and synthetic `N = 254` (`500 ms` p99), `10/10` SDK compatibility, KubeRay (0-worker, `RayCluster`, `RayJob` `HTTPMode` and Kueue-managed `K8sJobMode`, 2x2 A100, MultiKueue), legacy `netd` (without Calico NetworkPolicy), dual-stack `IPV4_IPV6`, and Kueue `v0.20.11` (`v1beta2` only). See [`docs/benchmarks.md`](./docs/benchmarks.md#v030-verification-results).

### Fixed

- Persisted `WorkloadState` before emitting `SnapshotSaved`, bounded post-persist commit contexts, and hardened manual MultiKueue `HoldAndDrain` documentation and UID/resourceVersion/policy-guarded rollback semantics.
- Tightened Kueue `Workload` matching to a strict 3-tier order (owner-verified explicit Kueue workload-name label, `pod-group-name`, then `ownerUID` only when uniquely matched and not a multi-group LWS).
- Skipped terminating Pods proven already finished (restored or cold-restarted) in `hasInformerPodRestoringFrom`, and failed closed in `isOwnedSnapshotActivelyRestoring` when the Pod informer is unsynced.
- Deleted `FixedPodIdentity` Pods before terminating the source container so kubelet reaps the stopped container without a transient restart, and bounded orphan-epoll / log-tail reads.
- Hardened `libhibernaut_nccl_gate.so` `fork()` barrier, caller-DSO PLT scoping, `DT_SONAME` checks, stack sizing, and `write@plt`/`nanosleep@plt` hygiene, plus `tmpfs` tar EOF handling and `sdk_compat_gate.py` owner-token / Pod-UID checks.

### Security

- `govulncheck` reports `0` reachable vulnerabilities across all 3 Go modules (root, `third_party/ai-dynamo-snapshot/api`, and `third_party/ai-dynamo-snapshot/agent`) on Go `1.27.5`.
- Upgraded Ubuntu 24.04 `bundle` and `runtime` OS packages (enforcing `shadow >= 1:4.13+dfsg1-4ubuntu3.4` for `CVE-2026-150246`) and aligned 8 shared package versions between `bundle` and `runtime` (including `libc6` and `libuuid1` matching `util-linux`).
- Enforced `00755` directory and exact `0444` file permissions under `/legal`, added the `criu swrk` `socketpair` boundary note and CRIU patch SHA-256 to `/legal/CRIU/BUILD_INSTRUCTIONS.txt`, expanded `hack/release/legal_source_resolver.py` and `package-legal-and-gpl-source.sh` to bundle all 17 required Ubuntu source packages (5 `noble/main` runtime + 12 `/snapshot-binaries`) with `.dsc` SHA-256 verification, and updated `THIRD_PARTY_NOTICES.md`.
- Hardened `hack/release/promote-release.sh` to reject draft GitHub Releases by default and upload and verify the legal/GPL source archive (`state`, `size`, and `sha256:` digest) strictly before copying any release artifact, updated `hack/release/create-draft-release.sh` to rewrite relative `./docs/` links automatically, migrated `.github/workflows/build-staging.yaml` to SHA-pinned `actions/attest` (`v4.2.2`), and set `org.opencontainers.image.ref.name` in `hack/release/build-and-push-staging.sh`.
- Audited GitHub Actions workflows and `.github/dependabot.yml` with `zizmor --pedantic` (0 findings).

## [0.2.2] - 2026-12-23

> Hibernaut is experimental open-source software and is not an officially supported Google product.

Safety and runtime-isolation guards, dual-stack IPv6 and external TCP checkpoint/restore hardening, environment-drift warnings, `Experimental` opt-in per-queue Cloud Storage routing (`gcs.bucketsByQueue`), healthy `hibernaut-agent` `SIGTERM` rollout restore preservation, dedicated explicit snapshot-deletion retries, least-privilege Cloud Storage IAM documentation, and evidence-first graduation of six capabilities to `Supported` (CPU-only `c4d`, `n2`, and `c4`, `a2-ultragpu-*`, single-replica `Deployment` hibernation, and `gcs.bucketsByZone`), plus new `Experimental` CPU-only `n4d`, `c2d`, and `t2d` support. Default Helm-rendered single-cluster GPU manifests remain byte-identical to `v0.2.1` modulo the `0.2.1` to `0.2.2` version bump (plus the additive CRD `uploadBucketOverride` `maxLength: 63` -> `222` widening in `deploy/manifests/install.yaml`), with zero changes to `go.mod`/`go.sum`, `CuInterpose` Rust source, or the CRIU patch.

### Upgrade notes

1. **Apply the updated CRD before `helm upgrade`:** `status.uploadBucketOverride` `maxLength` widens from `63` to `222` characters to support domain-named dotted Cloud Storage buckets (each dot-separated label remains 1 to 63 characters; `status.templateHash` stays `63`). Run `kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml` before `helm upgrade`.
2. **Set `controller.allowedRuntimeClasses` before upgrading:** By default, only Pods with `spec.runtimeClassName` unset, `""`, or exact `"runc"` are admitted (`"nvidia"`, `"gvisor"`, and `"kata"` are excluded). Add any other `runc`-compatible `spec.runtimeClassName` used by existing opted-in workloads to `controller.allowedRuntimeClasses` before upgrading so the first post-upgrade GC pass does not treat those workloads as undesired and delete their snapshots. Do not add `gvisor` (GKE Sandbox).
3. **Recover any non-Spot node latched by `v0.2.1` GCE live migration:** `v0.2.2` ignores GCE `MIGRATE_ON_HOST_MAINTENANCE` without cordoning or capturing. If a healthy non-Spot node remains cordoned and latched from `v0.2.1`, run the one-line recovery command in [`docs/upgrading.md`](./docs/upgrading.md#from-v021-to-v022).
4. **Upgrade when no Pod is actively `Restoring`:** Because the `v0.2.1 -> v0.2.2` rollout terminates the older `v0.2.1` agent binary, plan this upgrade between restore waves when no Pod is actively `Restoring`. Healthy-agent `SIGTERM` restore preservation protects subsequent `v0.2.2 -> v0.2.3+` upgrades. Existing `v0.2.1` snapshots captured without `securityFingerprint` remain restorable and emit a one-time `Warning LegacySnapshotSecurityFingerprint`.
5. **Two-step staged enable for `gcs.bucketsByQueue` (Experimental, opt-in, new in `v0.2.2`):** Keep `gcs.bucketsByQueue` unset during the initial upgrade to `v0.2.2`. Once every controller and agent Pod runs `v0.2.2`, enable `gcs.bucketsByQueue` in a second `helm upgrade` (if staging new queue buckets in `gcs.allowedBuckets` first, remove them from `gcs.allowedBuckets` when adding them to `gcs.bucketsByQueue`). See [`docs/upgrading.md`](./docs/upgrading.md#from-v021-to-v022).
6. **Rebuild from source and upgrade with `-f my-values.yaml`:** Rebuild the runtime image from `v0.2.2` source per [`docs/quickstart.md`](./docs/quickstart.md), update `image.tag: "v0.2.2"` and `image.digest` in `my-values.yaml`, and upgrade with `-f my-values.yaml` (never `--reuse-values`). Upgrade all MultiKueue worker clusters together. `CuInterpose` Rust source is unchanged relative to `v0.2.1`.

### Added

- **Per-queue Cloud Storage routing (`gcs.bucketsByQueue`, Experimental, opt-in, new in `v0.2.2`):**
  - Added `gcs.bucketsByQueue` (omitted from rendered manifests when empty) mapping Kueue `LocalQueue` names (`namespace/queue` preferred over bare `queue`) to writable Cloud Storage buckets in `W`, with upload precedence `upload-bucket -> queue -> zone -> local -> bucket` (`hibernaut.gke.io/use-local-bucket: "false"` does not bypass `gcs.bucketsByQueue`).
  - Enforced disjointness from `gcs.allowedBuckets` and `gcs.retiredBuckets`, fail-closed rejection under `storage.provider: "s3"`, and `validateExtraEnv` blocking for `GCS_BUCKETS_BY_QUEUE` (and `HIBERNAUT_ALLOWED_RUNTIME_CLASSES`).
- **Safety and runtime-isolation guards:**
  - Added `spec.runtimeClassName` allowlisting (default unset, `""`, or `"runc"`, with opt-in `controller.allowedRuntimeClasses`, omitted when empty): non-allowlisted Pods are bypassed fail-open at admission with `Warning RuntimeClassUnsupported`, and `hibernaut-agent` verifies containerd `Runtime.Name == io.containerd.runc.v2` (failing closed on inspection errors for custom entries), exporting `hibernaut_runtime_info_errors_total{outcome}` and `hibernaut_runtime_name_refused_total{runtime}`.
  - Added HMAC-verified `securityFingerprint` checking on warm restore covering `runtimeClassName`, `hostUsers`, Pod `runAsUser`/`runAsGroup`/`runAsNonRoot`/`fsGroup`/`supplementalGroups`, and `containers[0]` `runAsUser`/`runAsGroup`/`runAsNonRoot`/`privileged`/`allowPrivilegeEscalation`/`capabilities.add`/`capabilities.drop`/`procMount` (`SecurityFingerprintMismatch` on drift; one-time `Warning LegacySnapshotSecurityFingerprint` on pre-`v0.2.2` snapshots, live-verified with a `v0.2.1 -> v0.2.2` cross-node warm restore).
  - Added 3-minute CPU-only cross-family restore fallback parity (`HIBERNAUT_INCOMPATIBLE_ACCEL_PENDING_TIMEOUT`, default `3m`): when a 0-GPU replacement Pod stays `Unschedulable` with hard hostname `NotIn` affinity covering `status.incompatibleRestoreNodes`, Hibernaut transitions to `ColdRestart` or `Failed` with `IncompatibleRestoreNodeUnschedulable` and clears `restoreAttempts`, `restoreInterruptions`, and `incompatibleRestoreNodes`.
  - Added `hle` and `rtm` to `userSpaceISAExactFlags` for CPU compatibility preflight, and widened RDMA bypass detection to DRA `ResourceClaims`/`Resources.Claims` using whole-token `roce` matching (avoiding false positives on names such as `data-processing`).
- **Networking, environment-drift visibility, and SDK compatibility gate:**
  - Added dual-stack IPv6 (`AF_INET6` and IPv4-mapped `::ffff:`) Pod IP remapping in `snapshot_inet_remap.c` and `inet_remap.go`.
  - Restored unpaired non-`ESTABLISHED` external TCP sockets (`SYN_SENT`, `FIN_WAIT1`, `FIN_WAIT2`, `CLOSE_WAIT`, `LAST_ACK`, `CLOSING`, plus `TCP_CLOSE` with `dst_port > 0`) in a disconnected state in `restore_images.go`, with an `INETSK` length guard.
  - Added `dnsNameservers` capture with `Warning DNSResolverChanged` on resolver drift, and a bounded writable-FUSE open-FD scan emitting a 24-hour deduplicated `Warning WritableFUSEMount` (0 warnings on read-only Cloud Storage FUSE).
  - Added the 6-case live SDK compatibility gate (`test/live/sdk_compat_gate.py`) covering Cloud Storage, Hugging Face streaming, gRPC, OpenTelemetry, Weights & Biases (offline plus sync), and expired-token refresh.
- **Controller, agent, and observability improvements:**
  - Added healthy `hibernaut-agent` `SIGTERM` rollout restore preservation: cancels in-flight restores into `status.restoreInterruptions` (cap 6, clearing `status.preemptedNode`) without charging `restoreAttempts`, keeping pre-CRIU Pods in `Migrating` (`AgentShutdownRestoreInterrupted`) and recreating post-CRIU Pods (unless controllerless).
  - Added discovery-backed 4-state probing (`absent`, `forbidden`, `unsynced`, `synced`) for optional CRDs (3 s discovery plus `Limit: 1` dynamic `LIST`, no startup stall when absent, retaining snapshots on `unsynced` and `forbidden`).
  - Added Kueue `status.requeueState.requeueAt` ownership tracking to auto-clear expired unheld controller-owned `requeueAt` values while preserving foreign-owned values.
  - Added a terminating-root missing-owner restore-claim fallback for direct `Job` and `StatefulSet` Pods with matching `Hibernaut` CR, UID, and `specFingerprint` (returning typed HTTP 403 denials otherwise).
  - Added a brief `tmpfs` `MemAvailable` settle retry before spilling to ephemeral disk on small shortfalls.
  - Added the leader-only `hibernaut_last_snapshot_age_seconds{namespace,name}` gauge (0 series on standbys and for terminal, deleted, or snapshot-less resources) and `hibernaut_gce_live_migration_events_ignored_total{endpoint}`.
  - Added `MAINTAINERS.md`, `.github/CODEOWNERS`, OCI image labels, and source-release and GPL-source-archive packaging scripts under `hack/release/` and `.github/workflows/`.

### Changed

- **Evidence-first support-matrix graduations (6 graduated to `Supported`):**
  - **CPU-only `c4d`:** `Supported` (5/5 cumulative organic Spot warm restores: 4/4 `v0.2.1` + 1/1 `v0.2.2`, 0 cold restarts).
  - **CPU-only `n2`:** `Supported` (5/5 cumulative organic Spot warm restores: 1/1 `v0.2.1` + 4/4 `v0.2.2` across 3 regions, 0 cold restarts; the 2 Deployment organic restores on `n2-standard-4` were tracked separately and not double-counted).
  - **CPU-only `c4`:** `Supported` (8/8 `v0.2.2` organic Spot warm restores across `us-central1` [4] and `us-east1` [4], 8/8 GCE preemptions matched, plus the `v0.2.1` 25/25 envelope and AMX `EINVAL` check, 0 cold restarts).
  - **`a2-ultragpu-*`:** `Supported` (`a2-ultragpu-1g` and `a2-ultragpu-8g` directly verified; 12 h `a2-ultragpu-8g` Flex-Start NVML-pause soak with 11/11 `KueuePreemption` cycles plus 1/1 unscheduled `TerminateOnHostMaintenance` clean rollback and cross-node restore, plus `a2-ultragpu-1g` pass, 0 Xids, 0 cold restarts; keep `agent.pauseNvmlCollectors: "auto"` and the `1g` vs. `2g`/`4g`/`8g` NVSwitch topology rule).
  - **Single-replica `Deployment` (`replicas = 1`) hibernate:** `Supported` (26/26 controlled `1 -> 0 -> 1` cycles, 4/4 `maxSurge: 0` rollouts, and 2/2 `v0.2.2` organic Spot warm restores [3/3 cumulative with `v0.2.1`], 0 cold restarts; cross-cluster `WorkloadState` hydration remains skipped in `v0.2.2`).
  - **`gcs.bucketsByZone` (opt-in):** `Supported` (7-day extended multi-zone run over 168.05 h across 2 clusters sharing `gcs.bucket` and 3 `n2d-standard-8` Spot zones: 455/455 hops [152 intra-cluster, 303 MultiKueue; 250/250 before and 205/205 after a 2026-12-20 harness repin following 1 explained floating-tag restore refusal and ~3.4 h MultiKueue eviction loop; the repin cleared the stale snapshot and `WorkloadState` and re-created both test workloads from step 0 on a pinned digest], 0 Hibernaut cold restarts, 0 peer deletes, 0 writable-set violations, 3/3 sentinels intact, 20,173 full orphan-sweep cycles [10,080 + 10,093] with 8 transient fail-closed peer-bucket timeout skips, 0 RBAC 403s).
  - **New `Experimental`:** CPU-only `n4d`, `c2d`, and `t2d` (smoke-tested on a pre-freeze build with 256 MiB incompressible payloads, 1/1 each, 0 cold restarts, 0 OOM kills, bit-exact), and `gcs.bucketsByQueue` (opt-in, new in `v0.2.2`; 5/5 routing tiers on a pre-freeze build plus 6/6 warm restores in the 48.04 h soak, 0 cold restarts).
  - **Kept `Experimental`:** CPU-only `c3d` (2/5 cumulative organic Spot warm restores; 1 explained pre-pin floating-tag image-digest cold restart, 0 unexplained), `c3`, `e2`, DWS Flex-Start `maxRunDuration` (51/51 on `g2-standard-12`, `v0.2.1` 38/38 on `g2-standard-4`, and 2-Pod `g2-standard-24` are all NVIDIA L4 `g2` shapes; `a2-ultragpu-8g` Flex-Start did not exercise `maxRunDuration` expiry, so no non-L4 `maxRunDuration` soak has run yet), native `LeaderWorkerSet` (`size: 1`), Kubeflow Trainer v2 `TrainJob` (`numNodes: 1`), and opted-in `StatefulSet`.
  - **`a4-highgpu-8g` kept `Supported`:** Retained from `v0.2.1` with 0 lines changed in upload or `CuInterpose` Rust paths; `v0.2.2` re-measurement and the 120 s host-RAM check were skipped due to capacity unavailability (0/8 provisioning attempts: 0/3 pre-freeze, 0/3 release-candidate, 0/2 follow-on retries).
- **Least-privilege Cloud Storage IAM and documentation:**
  - Switched documented default Cloud Storage IAM bindings from `roles/storage.objectAdmin` to `roles/storage.objectUser` plus `roles/storage.bucketViewer` (including `storage.folders.*` for HNS buckets; `roles/storage.objectAdmin` remains compatible).
  - Added explicit `experimental` wording to the top `README.md` disclaimer, updated `W`/`O` bucket-set and precedence docs to include `gcs.bucketsByQueue`, and documented pinned `@sha256:...` image digests with `hibernaut.gke.io/stockout-evict-after` `>= 5m` (default `10m`) for MultiKueue, webhook `failurePolicy: Fail` coupling, `tmpfs` working-set tradeoffs, single-node `ray.init()` caveats (`RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER=0`, no `runtime_env`), `containers[0]`-only / Istio guidance, and manual MultiKueue `HoldAndDrain` ordering.
- **Verification summary:** On the single frozen `v0.2.2` release-candidate image digest, completed 12/12 core regressions (including `v0.2.1 -> v0.2.2` legacy snapshot restore, 2-Pod `g2-standard-24` Flex-Start, `LeaderWorkerSet` `v1.1.0`, and `TrainJob` `v2.4.0`), 19/19 8-GPU warm restores across 5 machine types (VRAM-Max and VRAM+RAM-Max, with watch notes for cross-zone/regional Cloud Storage variance and harness chunk-count deltas), 8/8 co-packed 1-GPU restores on `g4-standard-384` (mean 21.31 s save), 8-GPU L4 `CuInterpose` A/B (+0.0369%, bit-exact loss), the 12 h `a2-ultragpu-8g` soak plus `1g` check, the 48.04 h soak (175/175 warm restores, 17 organic Spot including 1 cross-continent MultiKueue failover, 51 Flex-Start `maxRunDuration`, 107 controlled, 4/4 `maxSurge: 0` rollouts, 0 cold restarts, 19.105 s HA failover, mid-restore `SIGTERM` rollout, 53,020 orphan-sweep full passes with 5 transient fail-closed skips, 0 RBAC 403s), the 168.05 h extended multi-zone `gcs.bucketsByZone` run (455/455 hops), and the CPU-only organic Spot follow-on run. Pre-freeze builds also passed the 6/6 SDK compatibility gate, 10/10 dual-stack IPv6 L4 Spot hops, and 5/5 `gcs.bucketsByQueue` tier-precedence checks (`namespace/queue`, bare `queue`, `zone`, `local`, `bucket`). See [`docs/benchmarks.md`](./docs/benchmarks.md#v022-verification-results).

### Fixed

- Ignored GCE `MIGRATE_ON_HOST_MAINTENANCE` on `maintenance_event` and `upcoming_maintenance` so non-Spot live migrations no longer cordon nodes or trigger captures.
- Gave explicit status-first async snapshot deletions (Deployment rollout/invalidation and leader-term-fenced ABI-skew GC) dedicated non-sweep retry semantics, with an active-restore guard and standby fail-closed deferral.
- Re-checked deferred-kill collision exemptions before finalizing admission to close an admission TOCTOU window, and bypassed Deployment rollout `templateHash` changes while an exempted prior-revision Pod is still live instead of abandoning its snapshot early.
- Preserved structured `Incompatible` error wrapping in `nsrestore` output.
- Included the `ns/<namespace>/` segment in `SnapshotSaved` event URIs when `gcs.namespaceIsolation: true`.
- Widened `status.uploadBucketOverride` `maxLength` from `63` to `222` and tightened `ValidateBucketName` to enforce dotted-label lengths and reject consecutive dots (`..`).
- Removed `/bin/sh` forking from the 500 ms deadline test in `cuinterpose_test.go` to eliminate contention flakes under `-race`.
- Added a dict-key collision guard and underscore-delimited identifier sanitization to `test/live/single_digest_gates.py`.

### Security

- `govulncheck` reports `0` reachable vulnerabilities across all 3 Go modules (root, `third_party/ai-dynamo-snapshot/api`, and `third_party/ai-dynamo-snapshot/agent`) on Go `1.27.5`.
- Documented that `CVE-2026-95837` (`GCP-2026-061`) is not applicable to Hibernaut in [`docs/security-model.md`](./docs/security-model.md).
- Enforced `spec.runtimeClassName` allowlisting (`io.containerd.runc.v2` agent check) and HMAC-verified `securityFingerprint` validation on warm restore to prevent restoring snapshots across mismatched runtimes or tightened Pod/container security contexts.
- Statically linked `criu-pinned-exec` and `criu-agent-nsenter` against `musl` (and added a `PT_INTERP` check on `cuinterpose-launch`), narrowed the compile-time CUDA copy to `cuda.h` and `libcuda.so`, enforced `0755` permissions on `/legal` directories, and updated `THIRD_PARTY_NOTICES.md` and bundled notices (including `musl` and Rust `1.100.0` stdlib notices and the `criu-plugin.h` `GPL-2.0-or-later` license classification).
- Audited GitHub Actions workflows and `.github/dependabot.yml` with `zizmor --pedantic` (0 findings).

## [0.2.1] - 2026-12-15

Multi-zone Cloud Storage routing (`gcs.bucketsByZone`) with strict owned-only decoupled orphan garbage collection (`W <= O <= A`), prompt cleanup of ABI-incompatible snapshots, DWS Flex-Start `maxRunDuration` hardening, Experimental single-replica `Deployment` hibernation, native single-worker `LeaderWorkerSet` (`size: 1`) and Kubeflow Trainer v2 `TrainJob` (`numNodes: 1`) support, opt-in CPU startup readiness tainting, standby webhook latency and deferred-kill collision fixes, security dependency updates, and evidence-first graduation of plain kube-scheduler `PriorityClass` preemption and x86_64 CPU-only `n2d` and `n4` families to `Supported`, while preserving byte-identical `v0.2.0` default single-cluster GPU manifests and zero extra Helm flags.

### Upgrade notes

1. **Apply the updated CRD before `helm upgrade`:** The CRD adds four additive status fields: `status.coldRestartCause` (`maxLength: 128`), `status.incompatibleSnapshotIDs` (`maxItems: 16`, item `maxLength: 253`), `status.uploadBucketOverride` (`maxLength: 63`), and `status.templateHash` (`maxLength: 63`). Always run `kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml` before `helm upgrade` so the API server preserves these fields without emitting `StaleHibernautCRDSchema`.
2. **Read-only RBAC addition for `Deployment` hibernation:** Both `hibernaut-controller-role` and `hibernaut-agent-role` add read-only `get`, `list`, and `watch` on `apps` `deployments` and `replicasets` (no write verbs, no HPA RBAC, and no `LeaderWorkerSet` or `TrainJob` RBAC).
3. **Auto-enrollment for labeled single-replica `Deployment` and native `LeaderWorkerSet` (`size: 1`):** Pre-existing labeled `Deployment` objects with `spec.replicas <= 1` and `Recreate` or `maxSurge: 0`, and labeled `LeaderWorkerSet` (`size: 1`) groups without `hibernaut.gke.io/allow-statefulset: "true"`, are now enrolled automatically (single-worker `LeaderWorkerSet` workloads that already set `allow-statefulset: "true"` keep their `sts-<pod>` CR names). Wait until all agent Pods finish rolling out to `v0.2.1` before relying on these features.
4. **Staged rollout for `gcs.bucketsByZone` (Experimental):** Keep `gcs.bucketsByZone` and `gcs.retiredBuckets` unset during the initial upgrade to `v0.2.1`. Once every controller and agent Pod runs `v0.2.1`, stage new zonal buckets in `gcs.allowedBuckets` for one full rollout, then move them into `gcs.bucketsByZone`. See [`docs/upgrading.md`](./docs/upgrading.md#from-v020-to-v021) for the full rollout and rollback steps.
5. **Agent `/readyz` seccomp gate:** Both `hibernaut-agent` and `hibernaut-agent-cpu` install `hibernaut-runtime-default.json` at earliest startup and return HTTP 503 on `/readyz` until installation succeeds (in addition to Workload Identity / Cloud Storage token readiness).
6. **Rebuild and upgrade with `-f my-values.yaml`:** Rebuild the runtime image from `v0.2.1`, update `image.tag: "v0.2.1"` and `image.digest` in `my-values.yaml`, and upgrade with `-f my-values.yaml` (never `--reuse-values`). Upgrade all MultiKueue worker clusters together. `CuInterpose` Rust source is unchanged relative to `v0.2.0`.

### Added

- **Multi-zone Cloud Storage routing (`gcs.bucketsByZone`, Experimental) and `W <= O <= A` bucket partitioning:**
  - Added `gcs.bucketsByZone` (map of single-region GCE zone keys, including AI zones such as `us-central1-ai1a`, to Cloud Storage buckets) and `gcs.retiredBuckets` (owned buckets being drained: excluded from new uploads, preserved for restores, swept until 2 consecutive clean full passes emit `Normal RetiredBucketDrained` and export `hibernaut_owned_bucket_snapshots{bucket}`). Both values fail closed in Helm and at runtime if set with `storage.provider: "s3"` or if overlapping `gcs.allowedBuckets`.
  - Partitioned buckets into writable (`W`), owned (`O`), and allowed restore (`A`) sets so every GC path deletes strictly inside `O` and peer buckets in `gcs.allowedBuckets` (`A \ O`) receive zero upload or delete calls.
  - Promoted first-launch user-supplied `hibernaut.gke.io/snapshot-bucket` annotations matching a bucket in `W` to controller-owned, VAP-locked `hibernaut.gke.io/upload-bucket` persisted in `Hibernaut.status.uploadBucketOverride`; values outside `W` are stripped with `Warning SnapshotBucketNotWritable`.
  - Added frozen `v0.2.0` basic-install golden snapshot tests verifying default single-cluster GPU manifests remain byte-identical when new opt-in keys are unset.
- **Decoupled resumable multi-bucket orphan sweeper:**
  - Moved orphan sweeping onto a dedicated leader-only goroutine with leader-term and staleness fencing, bounded-parallel fail-closed `WorkloadState` reference scanning across `A` (aborting all deletions on any read error), and resumable paginated round-robin sweeping across `O` with wave-computed cycle deadlines when `HIBERNAUT_ORPHAN_SWEEP_TIMEOUT` is unset, so slow buckets never block `reconcileLoop`.
  - Exported `hibernaut_orphan_sweep_duration_seconds{phase,bucket}`, `hibernaut_orphan_sweep_candidates_total{bucket,result}`, `hibernaut_orphan_sweep_full_passes_total{bucket}`, `hibernaut_orphan_sweep_skipped_total{reason}`, and `hibernaut_owned_bucket_snapshots{bucket}`.
- **Prompt async GC of ABI-incompatible snapshots:**
  - Recorded `status.coldRestartCause` (`ClusterWideABISkew`) and `status.incompatibleSnapshotIDs` when node upgrades make snapshots incompatible across all matching Ready nodes, clearing references status-first and scheduling async deletion strictly in owned buckets under non-`Fail` fallback policies (preserving snapshots untouched under `fallback-policy: Fail`).
- **DWS Flex-Start `maxRunDuration` hardening (Experimental):**
  - Added `computeClasses.flexStartRecycleLeadSeconds` (default `3600`, range `0` to `604800`, `0` to omit) emitting `flexStart.nodeRecycling.leadTimeSeconds` on opt-in `hibernaut-flex-start-*` and `flexStartFallback` priorities (Spot priorities unchanged).
  - Detected Flex-Start nodes via either `cloud.google.com/gke-flex-start: "true"` or `cloud.google.com/gke-provisioning: "flex-start"`, polled `/computeMetadata/v1/instance/shutdown-details/?recursive=true` for `PENDING_STOP`, scheduled deduplicated one-shot `FlexStartPlannedHandoff` captures ahead of `node.gke.io/machine-termination-datetime` using a non-preempting fallback cordon (`preempting: false`) so sibling co-packed Pods on the same node are not clamped into shutdown captures, preserved the planned-handoff status prefix across anti-affinity relaxation, and added `HIBERNAUT_FLEX_ACPI_CAPTURE_TIMEOUT_SECONDS` (default `78`, clamped `10` to `88`) when kubelet graceful node shutdown is disabled or unreadable (while keeping the 13 s default-GNS capture budget with clean N-1 rollback on raw expiry).
- **Single-replica `Deployment` hibernate (Experimental):**
  - Added support for `apps/v1` `Deployment` with `spec.replicas <= 1` and `Recreate` or `RollingUpdate` (`maxSurge: 0` / `"0%"`) using CR name `deploy-<name>`, `status.templateHash` rollout invalidation and old-snapshot async GC, `1 -> 0 -> 1` scale-to-zero hibernation (opt out via `hibernaut.gke.io/hibernate-on-scale-zero: "false"`), `1 -> 2 -> 1` stale-snapshot invalidation with active-restore guards, and [`examples/deployment-hibernate.yaml`](./examples/deployment-hibernate.yaml). `WorkloadState` hydration is skipped for `Deployment` in `v0.2.1` to preserve `v0.2.0` HMAC compatibility across rollbacks.
- **Native single-worker `LeaderWorkerSet` (`size: 1`) and Kubeflow Trainer v2 `TrainJob` (`numNodes: 1`) (Experimental):**
  - Resolved `LeaderWorkerSet` (`size: 1`) natively to `lws-<name>-<groupIndex>` without requiring `hibernaut.gke.io/allow-statefulset: "true"` (preserving `sts-<pod>` when explicitly set), with 2-hop Kueue eviction tracking through cached `StatefulSet` objects and [`examples/workloads/lws-single-node.yaml`](./examples/workloads/lws-single-node.yaml).
  - Excluded non-opted-in JobSet initializer `replicatedJobs` reached strictly via acyclic `dependsOn` `status: "Complete"` chains so single-node Kubeflow Trainer v2 `TrainJob` (`numNodes: 1`) workloads work via `runtimePatches` with 2-hop Kueue eviction tracking through cached `JobSet` objects and [`examples/trainjob-single-node.yaml`](./examples/trainjob-single-node.yaml).
  - Added single-node `ray.init()` `batch/v1` Job collapse guidance in [`docs/workloads.md`](./docs/workloads.md).
- **Opt-in CPU startup readiness taint:**
  - Added leader-only conflict-safe removal of `startup-taint.cluster-autoscaler.kubernetes.io/hibernaut-agent-cpu=pending:NoSchedule` once `hibernaut-agent-cpu` passes `/readyz` (zero Node write RBAC on the agent), exporting `hibernaut_cpu_startup_taint_removals_total`, emitting `Warning CPUStartupTaintStuck` after 10 minutes, and shipping [`examples/spot-cpu-computeclass-startup-taint.yaml`](./examples/spot-cpu-computeclass-startup-taint.yaml) (keeping `examples/spot-cpu-computeclass.yaml` taint-free).
- **Optional agent loopback `pprof` profiling:**
  - Added `HIBERNAUT_AGENT_PPROF=1` (off by default) registering `net/http/pprof` strictly on `127.0.0.1:18443/debug/pprof/` (never on `:2113`), plus 6 Go `runtime/metrics` series.

### Changed

- **Graduation outcomes (evidence-first):**
  - Graduated **plain kube-scheduler `PriorityClass` preemption** to `Supported` (6/6 standalone Kueue-disabled cycles plus 6/6 in the 36.10 h soak, 0 node cordons, 0 cold restarts).
  - Graduated x86_64 CPU-only **`n2d`** (25/25 envelope cycles, 9/9 organic Spot workload warm restores across 10 GCE events in the 36.10 h soak) and **`n4`** (31/31 envelope cycles, AMX `EINVAL` + `io_uring` `ENOSYS` verified, 7/7 organic Spot workload warm restores) to `Supported`.
  - Kept x86_64 CPU-only **`c4d`** (4/4 organic Spot, 1 shy of the 5-event bar), **`n2`** (1/1 organic Spot plus 3 controlled moves), **`c3d`** (1/1 organic Spot plus 3 controlled moves), **`c4`** (0/0 organic Spot), **`c3`** (25/25 benchmarked, not soaked), and **`e2`** (18/18 benchmarked up to 96 GiB, 128 GiB VM ceiling, not soaked) as `Experimental`.
  - Kept `gcs.bucketsByZone` (opt-in), DWS Flex-Start `maxRunDuration`, single-replica `Deployment` hibernate, native `LeaderWorkerSet` (`size: 1`), Kubeflow Trainer v2 `TrainJob` (`numNodes: 1`), `a2-ultragpu-8g` (4/4 Flex-Start VRAM-Max verified, 555.9 GiB, 0 Xids; 12 h soak not run), and opted-in `StatefulSet` as `Experimental`.
- **Admission index verification timeout & parallelization:** Raised and parallelized snapshot index verification on large chunk counts with bounded cache reuse, and improved `pod-info.json` and standby webhook fast paths so standby replicas avoid live `Pods.List` calls on admission.
- **Documentation & messaging:** Updated runtime bypass strings to remove stale `v0.1.0` references, added `v0.2.1` 8-GPU, controller scale, `a2-ultragpu-8g` Flex-Start, 8-family x86_64 CPU-only envelope, and 36.10 h soak results in [`docs/benchmarks.md`](./docs/benchmarks.md), and aligned storage, security, architecture, and configuration guides with the `W <= O <= A` bucket model and decoupled orphan sweeper.

### Fixed

- **Deferred-kill collision exemption:** Allowed replacement Pods admitted during an active `Snapshotting` window to attach via `pending:<snapID>` and warm-restore cleanly instead of hitting `WorkloadKeyCollision` while the terminating source Pod completes capture.
- **Standby webhook & restore-done retries:** Eliminated standby disowned-Pod live `Pods.List` latency spikes, tightened `pod-info.json` TOCTOU handling, fixed stale snapshot ID retries in `maybeRetryMarkPodRestoreDone`, and improved `classifyAgentActionForbiddenReason` labeling for `/internal/agent-action` HTTP 403 telemetry.
- **Flex-Start metadata query, grace log, and sibling-Pod cordon:** Added `/?recursive=true` to the GCE `shutdown-details` metadata query (avoiding HTTP 301 directory listings), tailored Flex-Start kubelet grace logging so non-Spot nodes do not emit Spot `--system-config-from-file` warnings, and ensured both agent-initiated and controller-fallback `FlexStartPlannedHandoff` cordons pass `preempting: false` and preserve the planned-handoff status prefix across anti-affinity relaxation.

### Security

- Upgraded the Go toolchain from `1.27.4` to `1.27.5` (SHA-pinned `golang:1.27.5` in `Dockerfile`, `go.work`, `go.mod`, and `third_party/ai-dynamo-snapshot/{agent,api}/go.mod`), `golang.org/x/net` (`v0.62.0` -> `v0.64.0`), `golang.org/x/sync` (`v0.24.0` -> `v0.25.0`), `golang.org/x/sys` (`v0.49.0` -> `v0.50.0`), `golang.org/x/term` (`v0.47.0` -> `v0.48.0`), and `golang.org/x/text` (`v0.43.0` -> `v0.44.0`).
- Upgraded `libc6` and `libc-bin` to `2.39-0ubuntu8.13` from `noble-security` in `Dockerfile` (resolving `CVE-2026-136270`). The frozen `v0.2.1` runtime image passes with `0` Critical and `0` High `effectiveSeverity` Artifact Analysis CVEs and `0` reachable `govulncheck` vulnerabilities across all three Go modules.
- Extended `hack/verify-compliance.sh` internal audit-ID and naming hygiene checks and synchronized `THIRD_PARTY_NOTICES.md`.

## [0.2.0] - 2026-12-10

Safety hardening, sub-node 8x 1-GPU co-packing, high-concurrency Kueue controller scaling, audited least-privilege RBAC trims, soak reliability fixes, and Experimental single-node x86_64 CPU-only workload support, while keeping a single container image/digest and zero extra Helm configuration flags for basic single-cluster GPU installs.

### Upgrade notes

1. **Apply the updated CRD before `helm upgrade`:** The CRD adds `status.hostFaultRestoreNodes`, `status.collision`, and `status.collisionPods`. Always run `kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml` before `helm upgrade` so the API server preserves these fields without emitting `StaleHibernautCRDSchema`.
2. **New `hibernaut-agent-cpu` DaemonSet (Experimental CPU-only, zero extra Helm flags):** When `agent.gpuNodesOnly: true` (default) and `agent.nodeSelector` does not set `hibernaut-enabled` to a non-`"true"` value, the chart renders a companion `hibernaut-agent-cpu` DaemonSet (same single image and digest, zero `/usr/local/nvidia` mount) targeting non-GPU/non-TPU nodes matching `merge(agent.nodeSelector, {"hibernaut-enabled": "true"})`. It schedules 0 Pods on unlabeled CPU pools and `kube-system`, and enabling CPU pools later triggers zero GPU DaemonSet rollout. **Important:** Any pre-existing CPU node pool already carrying `hibernaut-enabled=true` (and matching `agent.nodeSelector`) will receive `hibernaut-agent-cpu` automatically on upgrade.
3. **Controller resource sizing (`2 CPU` / `4 GiB`):** Default `controller.resources` requests and limits are `2 CPU` and `4 GiB` with `RollingUpdate` (`maxSurge: 0`, `maxUnavailable: 1` for `replicas >= 2`) for high-concurrency Kueue fleets. On small test clusters whose system nodes have fewer than 2 allocatable vCPUs or 4 GiB RAM, override `controller.resources.requests` in `my-values.yaml`.
4. **Rebuild and upgrade with `-f my-values.yaml`:** Rebuild the runtime image from `v0.2.0`, update `image.tag: "v0.2.0"` and `image.digest` in `my-values.yaml`, and upgrade with `-f my-values.yaml` (never `--reuse-values`). Verify any `CuInterposeVersionSkew` events on already-running GPU Pods and upgrade all MultiKueue worker clusters together.

### Added

- **Experimental CPU-only workload support (`hibernaut-agent-cpu`):**
  - Added zero-flag companion DaemonSet `deploy/charts/gke-hibernaut/templates/agent-cpu-daemonset.yaml` (`app: hibernaut-agent-cpu`, same single image and digest, `hibernaut-agent-sa`, `system-node-critical`, `HIBERNAUT_NODE_CLASS="cpu"`, `100m` CPU / `256Mi` memory requests with no memory limit for cgroup v2 `tmpfs` safety, zero `/usr/local/nvidia` mounts or NVIDIA env vars) targeting `amd64`/`linux` non-GPU/non-TPU nodes (`cloud.google.com/gke-accelerator: DoesNotExist`, `nvidia.com/gpu.present: NotIn ["true"]`, `cloud.google.com/gke-tpu-accelerator: DoesNotExist`, `kubernetes.io/arch: In ["amd64"]`, `kubernetes.io/os: In ["linux"]`) via AND-composed `effectiveCPUSelector = merge(agent.nodeSelector, {"hibernaut-enabled": "true"})` wired to controller `HIBERNAUT_CPU_AGENT_NODE_SELECTOR`.
  - Added safe Helm skip guards when `agent.gpuNodesOnly=false` or `agent.nodeSelector` sets `hibernaut-enabled` to a value other than `"true"` (handling YAML boolean `true` cleanly), omitting `hibernaut-agent-cpu`, `HIBERNAUT_CPU_AGENT_NODE_SELECTOR`, and `PodMonitoring/hibernaut-agent-cpu-metrics` while emitting clear `NOTES.txt` warnings instead of colliding on `hostNetwork` ports `18443`/`2113`.
  - Added third `PodMonitoring/hibernaut-agent-cpu-metrics` targeting `app: hibernaut-agent-cpu` when `metrics.podMonitoring.enabled: true` and CPU agent is enabled, and updated `hack/collect-debug.sh` to query `-l 'app in (hibernaut-agent,hibernaut-agent-cpu)'` and allowlist `HIBERNAUT_NODE_CLASS`.
  - Added homogeneous Spot CPU `ComputeClass` example ([`examples/spot-cpu-computeclass.yaml`](./examples/spot-cpu-computeclass.yaml)) using Warden-safe `hibernaut-enabled: "true"`, `nodePoolAutoCreation.enabled: true`, and the 120 s Spot preemption notice (`shutdownGracePeriodSeconds: 120`, `shutdownGracePeriodCriticalPodsSeconds: 5`; ComputeClass graceful-shutdown fields need GKE 1.36.0-gke.3204000 or later) alongside 30s fallback support across `n2d`, `n4`, `n2`, `c4d`, and `e2` x86_64 families.
  - Added 0-GPU runtime support across controller and agent: 0-GPU restore bandwidth floor (10 Gbps minimum scaling with snapshot size), kernel-only cluster skew checks on Ready labeled `amd64`/`linux` non-GPU/non-TPU nodes, strict CPU-only `ComputeClass` validation, source machine-family restore steering and per-hostname `status.incompatibleRestoreNodes` exclusion on `CPUFeatures` mismatch across heterogeneous `e2` fleets, `CapacityAdvisor` 0-GPU no-op, single CPU-worded Node grace warning under `HIBERNAUT_NODE_CLASS=cpu`, and dropping `amx_` from required restore ISA checks (matching Hibernaut's AMX-blocking seccomp profile).
- **Five fail-open admission safety guards:**
  - `WorkloadKeyCollision`: 3-layer protection across admission webhook (`podByMigrationIndex`), controller reconciler (`status.collision` and `status.collisionPods`), and agent capture UID verification so concurrent active Pods sharing a workload key without distinct replica indexes never corrupt sibling checkpoints.
  - Multi-worker LeaderWorkerSet (`LWS_GROUP_SIZE > 1` and `leaderworkerset.sigs.k8s.io/size > 1` evaluated before StatefulSet owner matching) and container argument `--nnodes > 1` scanning (`MultiNodeUnsupported`).
  - Per-Pod `RDMAUnsupported` admission bypass (for `rdma/*`, `networking.gke.io.networks/*`, `/dev/infiniband`, and GKE RDMA annotations) plus defense-in-depth agent `/dev/infiniband/uverbs*` open-FD check, allowing non-RDMA 1-GPU Pods on RDMA nodes to warm-restore normally.
  - `RayUnsupported` admission bypass for KubeRay `RayCluster` and `RayJob` Pods (including `K8sJobMode` submitter Jobs), directing users to single-node `ray.init()` inside a `batch/v1` Job.
  - `CPUOnlyUnsupported` and `TPUUnsupported` admission bypasses for `google.com/tpu` Pods and for 0-GPU Pods without Ready labeled CPU nodes or an eligible CPU-only `ComputeClass`.
- **High-concurrency Kueue controller scaling:**
  - Scoped controller Pod informer to `hibernaut.gke.io/enabled=true`, added slim informer object transforms, incremental Kueue `Workload` eviction indexing, controller and agent CR informer wake filters, enlarged snapshot-index and `TokenReview` caches, raised client-go QPS/burst, bounded 16-worker async Cloud Storage snapshot deletion pool, reconcile-pass and webhook latency histograms, and synthetic high-concurrency scale benchmarks.
- **Manual trigger RBAC & Indexed sweep examples:**
  - Added least-privilege namespaced `Role`/`RoleBinding` ([`examples/manual-trigger-rbac.yaml`](./examples/manual-trigger-rbac.yaml)) for custom controllers invoking `hibernaut.gke.io/trigger-preemption: "true"`, added [`examples/workloads/jobset-sweep.yaml`](./examples/workloads/jobset-sweep.yaml), and graduated Indexed `Job` and Indexed `JobSet` sweeps to `Supported`.

### Changed

- **Sub-node co-packing hardening (8x 1-GPU Pods per 8-GPU host):**
  - Narrowed the shared node-wide compressed upload buffer pool when `gcs.maxCompressedInflightMiB > 0` instead of replacing it with per-session limiters, and enabled the shared node-wide upload worker semaphore (`HIBERNAUT_GCS_SHARED_UPLOAD_WORKERS`) by default to prevent connection oversubscription across simultaneous co-packed captures.
  - Capped each node's aggregate restore egress lease charge at `min(sum(node_leases), controller.estimatedNodeRestoreGbps)` so 8 concurrent 1-GPU restores on one node cannot claim the full regional egress budget and starve sibling nodes.
  - Resolved per-Pod live VRAM via kubelet `PodResources` with pre-NVML-pause caching and bounded static memcg fallback.
- **Controller rollout & ComputeClass ergonomics:**
  - Raised default `controller.resources` to `2 CPU` / `4 GiB` and configured `RollingUpdate` (`maxSurge: 0`, `maxUnavailable: 1`) when `controller.replicas >= 2`.
  - Moved `shutdownGracePeriodSeconds` onto per-priority Spot rules when `computeClasses.flexStartFallback: true` so mixed Spot and Flex-Start ComputeClasses never attach Spot grace settings to Flex-Start priorities.
- **Admission and Kueue API efficiency:** Spot Capacity Advisor lookups no longer block Pod admission (cached zone scores with a deduplicated background refresh), and the controller no longer issues redundant Kueue `v1beta1` `LocalQueue` list calls that emitted deprecation warnings.
- **Documentation:** Documented `containers[0]`-only multi-container checkpointing and sidecar cold-start semantics, `controller.regionalEgressBudgetGbps: 1000` tuning for 1 Tbps Cloud Storage quotas, Cloud Storage prefix-scoped IAM Conditions and optional minimal custom role, and updated LeaderWorkerSet and Experimental CPU-only setup guides.

### Fixed

- **Multi-rank CUDA quiesce unlock parallelism:** Parallelized `unlockLockedQuiescePIDs`, bounded ambiguous `getState` checks, and scaled quiesce timeouts from the capture budget so a single wedged or busy rank cannot exhaust the multi-rank quiesce budget serially.
- **Post-CRIU fast-exit restore handling:** Treated `ENOENT`/`ESRCH` during post-CRIU `nsrestore --fixup-restored-proc` as clean completion strictly when the restored container is verified to have exited cleanly with exit code 0, while failing closed on non-zero or unconfirmed exit status.
- **Uncordoned faulty GPU node avoidance:** Added hard node avoidance (`status.hostFaultRestoreNodes`) for host GPU hardware faults (such as `Xid 79`) without consuming restore attempts on healthy snapshots.
- **Zonal Rapid quota fast-fail & rollback hygiene:** Failed fast on HTTP 429 `rapid_zonal_bytes` quota errors with `SnapshotQuotaExhausted` instead of prolonged retry storms, and ensured fallback restores keep accurate `restore-from` annotations.
- **First-launch `snapshot-bucket` guard & MultiKueue backoff:** Stripped and warned on user-supplied `hibernaut.gke.io/snapshot-bucket` annotations on first-launch Pods while preserving controller-stamped restore routing; fixed the MultiKueue stockout hold backoff decay window so multi-cluster 10-minute round-trips properly escalate hold durations; and preserved Kueue `PodGroup` `role-hash` parity across warm restores.
- **Multi-bucket snapshot lookup:** When a snapshot index is missing, Hibernaut now checks the recorded and primary buckets in priority order and then the remaining `gcs.allowedBuckets` in parallel with a bound, so `fallback-policy: Fail` and `ColdRestart` take effect promptly on clusters with many peer buckets instead of timing out with HTTP 500 retries, and `ColdRestart` no longer disowns replacement Pods repeatedly.
- **Cloud Build pre-build verification:** Added `go vet` and `go test` across all three Go modules as the first step in `cloudbuild.yaml`.

### Security

- **Audited least-privilege RBAC trims (`deploy/charts/gke-hibernaut/templates/rbac.yaml`):** Removed unused `events.k8s.io`, `namespaces`, `statefulsets/status`, `jobs/status`, `jobsets/status`, `pytorchjobs/status`, non-`create` core `events` verbs, and unused `patch` verbs across `hibernaut-controller-role`, controller `Role`, and `hibernaut-agent-role`, and narrowed `persistentvolumeclaims` to `get` (while retaining required `batch/jobs:patch`, ungated `update` for `fallback-policy: Fail` halting and single-cluster stockout eviction, and `serviceaccounts/token:create`), enforced by an automated RBAC-vs-clientset unit test.
- **Runtime image hardening:** Refreshed the SHA-pinned `ubuntu:24.04` runtime base image digest (`UBUNTU_DIGEST`) in `Dockerfile`, removed unused `procps` and `uuid-runtime` runtime packages, added `HIBERNAUT_CPU_AGENT_NODE_SELECTOR` and `HIBERNAUT_NODE_CLASS` to Helm `validateExtraEnv` reserved keys, and added a structured log and the `hibernaut_agent_action_forbidden_total` metric for rejected node agent requests.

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

For the full procedure, see [Upgrade Hibernaut](docs/upgrading.md).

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

Initial experimental release (`hibernaut.gke.io/v1alpha1` API) of **Hibernaut** for zero-code, state-preserving GPU checkpoint and warm restore on Google Kubernetes Engine (GKE) Standard clusters.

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

[Unreleased]: https://github.com/gke-labs/hibernaut/compare/v0.2.2...HEAD
[0.2.2]: https://github.com/gke-labs/hibernaut/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/gke-labs/hibernaut/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/gke-labs/hibernaut/compare/v0.1.5...v0.2.0
[0.1.5]: https://github.com/gke-labs/hibernaut/compare/v0.1.4...v0.1.5
[0.1.4]: https://github.com/gke-labs/hibernaut/compare/v0.1.3...v0.1.4
[0.1.3]: https://github.com/gke-labs/hibernaut/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/gke-labs/hibernaut/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/gke-labs/hibernaut/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/gke-labs/hibernaut/releases/tag/v0.1.0
