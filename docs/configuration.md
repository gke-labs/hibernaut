# Configuration & Helm Values Reference (`v0.1.1`)

This reference documents every Helm chart value (`96` leaf keys in [`deploy/charts/gke-hibernaut/values.yaml`](../deploy/charts/gke-hibernaut/values.yaml)), Customer PoC Artifact Registry image configuration, validated `controller.extraEnv` and `agent.extraEnv` runtime tuning knobs, and workload-Pod environment variables (`snapshot-restore-proxy` vs `CuInterpose`) for **GKE Hibernaut** (`v0.1.1`).

---

## 1. Customer PoC Image & Registry Override Guide

> [!IMPORTANT]
> **Single Image Powers All 3 Runtime Roles (Immutable `@sha256` Digest Required by Default):**
> Setting `image.repository`, `image.tag`, and `image.digest` in Helm updates `Deployment/hibernaut-controller`, `DaemonSet/hibernaut-agent`, and `HIBERNAUT_INIT_IMAGE` (used by `/mutate-pods` for all webhook-injected `hibernaut-cuinterpose-init`, `hibernaut-control-init`, and `hibernaut-restore-init` containers) simultaneously. By default (`image.allowTagOnly: false`), Helm fails fast at render time unless both `image.repository` and a valid `image.digest` (`sha256:<64-hex>`) are set so every node and pod runs identical immutable binaries.

### 1.1 Build the Runtime Image in Your GCP Project

Clone `https://github.com/gke-labs/hibernaut.git` (or extract `gke-hibernaut-v0.1.1-poc.tar.gz`), enable the required Google Cloud APIs (`container`, `compute`, `storage`, `serviceusage`, `cloudresourcemanager`, `iam`, `artifactregistry`, `cloudbuild`, `containeranalysis`), create a regional Artifact Registry Docker repository and dedicated `hibernaut-builder-sa` Cloud Build Service Account, run `gcloud builds submit --project="${CUSTOMER_PROJECT}" --config=cloudbuild.yaml --service-account="projects/${CUSTOMER_PROJECT}/serviceAccounts/hibernaut-builder-sa@${CUSTOMER_PROJECT}.iam.gserviceaccount.com" --substitutions="_IMAGE_REPO=${CUSTOMER_REGION}-docker.pkg.dev/${CUSTOMER_PROJECT}/${CUSTOMER_AR_REPO}/gke-hibernaut" .` (adding `--machine-type=e2-highcpu-8` on brand-new projects with a default `10`-vCPU Cloud Build quota, or running `gcloud auth configure-docker "${CUSTOMER_REGION}-docker.pkg.dev" && make docker-build IMAGE_REPO=... && docker push ...`), and look up the pushed `@sha256:...` digest via `gcloud artifacts docker images describe` (see **[`docs/quickstart.md` Section 2](./quickstart.md#2-build-the-runtime-image-in-your-gcp-project)**).

### 1.2 Customer PoC Image & Registry Override Table

| Helm Value Key | Default in `values.yaml` | Customer PoC Value | `--set` CLI Flag | Rendered Manifest Effect |
| :--- | :--- | :--- | :--- | :--- |
| **`image.repository`** | `""` *(required via Helm `required` check)* | `${CUSTOMER_REGION}-docker.pkg.dev/${CUSTOMER_PROJECT}/${CUSTOMER_AR_REPO}/gke-hibernaut` | `--set image.repository=${CUSTOMER_REGION}-docker.pkg.dev/${CUSTOMER_PROJECT}/${CUSTOMER_AR_REPO}/gke-hibernaut` | Base image path for `hibernaut-controller`, `hibernaut-agent`, and `HIBERNAUT_INIT_IMAGE`. |
| **`image.tag`** | `v0.1.1` | `v0.1.1` | `--set image.tag=v0.1.1` | Renders `<repository>:<tag>@<digest>` (or `<repository>:<tag>` only when `image.allowTagOnly=true` and `image.digest=""`). |
| **`image.digest`** | `""` *(required unless `image.allowTagOnly=true`)* | `sha256:<YOUR_BUILT_IMAGE_DIGEST>` | `--set image.digest=sha256:<YOUR_BUILT_IMAGE_DIGEST>` | Enforces immutable `@sha256` digest pulls across controller, agent, and injected workload initContainers. |
| **`image.allowTagOnly`** | `false` | `false` | `--set image.allowTagOnly=false` | Keep `false` on all Customer PoC and shared clusters; set `true` only for local mutable-tag developer iteration. |
| **`image.pullPolicy`** | `IfNotPresent` | `IfNotPresent` | `--set image.pullPolicy=IfNotPresent` | Avoids redundant Artifact Registry pulls once cached on node boot or secondary boot disks. |

Recommended `my-values.yaml` for Customer PoC installs (preferred over inline `--set` so future `helm upgrade -f my-values.yaml` commands never require `--reuse-values`; always run `kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml` before `helm upgrade`):

```yaml
# my-values.yaml (Customer PoC)
image:
  repository: "us-central1-docker.pkg.dev/<CUSTOMER_GCP_PROJECT_ID>/gke-hibernaut/gke-hibernaut"
  tag: "v0.1.1"
  digest: "sha256:<YOUR_BUILT_IMAGE_DIGEST>"
  pullPolicy: IfNotPresent

gcs:
  bucket: "<CUSTOMER_REGIONAL_SNAPSHOT_BUCKET>"

workloadIdentity:
  workloadIdentityPool: "<CUSTOMER_GCP_PROJECT_ID>.svc.id.goog"

agent:
  nodeSelector:
    hibernaut-enabled: "true"
```

---

## 2. Complete Helm `values.yaml` Reference (All `96` Leaf Keys)

### 2.1 Container Image (`image.*` - `5` Keys)

| Helm Value | Type | Default | Target Component | Description |
| :--- | :---: | :--- | :--- | :--- |
| `image.repository` | `string` | `""` *(required)* | Controller, Agent, InitContainers | Container image repository for all Hibernaut components (for example `us-central1-docker.pkg.dev/<PROJECT_ID>/gke-hibernaut/gke-hibernaut`). |
| `image.tag` | `string` | `"v0.1.1"` | Controller, Agent, InitContainers | Container image tag rendered into `<repository>:<tag>@<digest>` (or `<repository>:<tag>` when `allowTagOnly=true`). |
| `image.digest` | `string` | `""` *(required unless `allowTagOnly=true`)* | Controller, Agent, InitContainers | Immutable `sha256:<64-hex>` image digest required on all Customer PoC and shared clusters. |
| `image.allowTagOnly` | `bool` | `false` | Helm template validation | Explicit opt-in permitting an empty `image.digest` (`<repository>:<tag>`) strictly for local unpublished dev builds. |
| `image.pullPolicy` | `string` | `"IfNotPresent"` | Controller, Agent | Kubernetes `imagePullPolicy` on `hibernaut-controller` and `hibernaut-agent`. |

### 2.2 Google Cloud Storage & Cryptographic Signing (`gcs.*` - `16` Keys)

| Helm Value | Type | Default | Env Var & Component | Description |
| :--- | :---: | :--- | :--- | :--- |
| `gcs.bucket` | `string` | `""` *(required unless `gcs.localBucket` is set)* | `GCS_BUCKET` (Controller & Agent) | Primary GCS bucket for `WorkloadState` (`state.json`) and snapshots. Shared across peer clusters on MultiKueue (`S3`). |
| `gcs.localBucket` | `string` | `""` | `GCS_LOCAL_BUCKET` (Controller & Agent) | Optional co-located single-region GCS bucket for local chunk streaming while `gcs.bucket` stores cross-cluster `WorkloadState`. |
| `gcs.allowedBuckets` | `list[string]` | `[]` | `GCS_ALLOWED_BUCKETS` (Controller & Agent) | Additional allowlisted peer regional buckets readable during MultiKueue cross-region warm restore and orphan reference checks (orphan GC never deletes from `allowedBuckets`). |
| `gcs.prefix` | `string` | `"hibernaut"` | `GCS_PREFIX` (Controller & Agent) | Root object key prefix inside the GCS bucket: cross-cluster `WorkloadState` pointers live at `gs://<bucket>/<prefix>/workloads/<namespace>__<key>/state.json`, while snapshot chunks and manifests live at `gs://<bucket>/<prefix>/ns/<namespace>/<4hex>-snap-.../` (when `namespaceIsolation: true`). |
| `gcs.namespaceIsolation` | `bool` | `true` | `GCS_NAMESPACE_ISOLATION` (Controller & Agent) | Partitions snapshot chunks and `gcs-index.json` under `<prefix>/ns/<namespace>/<4hex>-snap-...` (vs `<prefix>/<4hex>-snap-...` when `false`, while `WorkloadState` always uses `<prefix>/workloads/`). **Must remain `true` on shared clusters.** |
| `gcs.requireSignedManifests` | `bool` | `true` | `GCS_REQUIRE_SIGNED_MANIFESTS` (Controller & Agent) | Requires namespace-bound `HMAC-SHA256` verification on `gcs-index.json` (`SnapshotIndex`) and `state.json`. |
| `gcs.manifestHmacSecretRef.name` | `string` | `""` *(auto-uses `hibernaut-manifest-hmac` / `hibernaut-internal-auth`)* | `HIBERNAUT_MANIFEST_HMAC_SECRET_NAME` (Controller & Agent) | Optional Secret name in `hibernaut-system` holding a shared MultiKueue manifest HMAC key (reloaded live without restarts). |
| `gcs.manifestHmacSecretRef.key` | `string` | `"manifest-hmac-key"` | `HIBERNAUT_MANIFEST_HMAC_SECRET_KEY` / `HIBERNAUT_MANIFEST_HMAC_KEY` (Controller & Agent) | Primary signing/verification data key within `manifestHmacSecretRef.name`. |
| `gcs.manifestHmacSecretRef.previousKey` | `string` | `""` | `HIBERNAUT_MANIFEST_HMAC_PREVIOUS_KEY` / `HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY` (Controller & Agent) | Optional previous Secret key accepted during zero-downtime HMAC key rotation while `key` signs new manifests. |
| `gcs.chunkSizeMiB` | `int` | `64` | `GCS_CHUNK_SIZE_MIB` (**`hibernaut-agent` only**) | Target uncompressed chunk size in MiB for `pages-*.img` and `carriers/*.bin`. Set `0` to autotune by NIC link speed (`32 MiB` on `<= 50 Gbps`, `64 MiB` above `50 Gbps`). |
| `gcs.httpTransports` | `int` | `0` | `GCS_HTTP_TRANSPORTS` (Controller & Agent when `> 0`) | Override HTTP/1.1 connection pool shard count (`0` auto-scales on agent: `32` shards on `>= 1 TiB` RAM hosts, `16` below `1 TiB`). |
| `gcs.tcpBufferMiB` | `int` | `0` | `GCS_TCP_BUFFER_MIB` (Controller & Agent) | Socket buffer override in MiB (`0` keeps Linux kernel `tcp_rmem`/`tcp_wmem` autotuning up to `4-6 MiB`, avoiding `208 KiB` `wmem_max` clamping). |
| `gcs.uploadConcurrency` | `int` | `0` | `GCS_UPLOAD_CONCURRENCY` (**`hibernaut-agent` only** when `> 0`) | Parallel GCS chunk upload workers (`0` autotunes by NIC speed, vCPUs, and RAM: `64`-worker floor on `>= 10 Gbps` VMs, `96` on `>= 256 GiB` RAM, `352`-`384` on `>= 1 TiB` GPU hosts). |
| `gcs.downloadConcurrency` | `int` | `0` | `GCS_DOWNLOAD_CONCURRENCY` (**`hibernaut-agent` only** when `> 0`) | Parallel GCS chunk download workers (`0` autotunes by NIC speed, vCPUs, and RAM: `96` default/floor on `>= 10 Gbps` VMs, `128` on `>= 256 GiB` RAM, `224`-`256` on `>= 1 TiB` GPU hosts). |
| `gcs.maxCompressedInflightMiB` | `int` | `0` | `GCS_MAX_COMPRESSED_INFLIGHT_MIB` (**`hibernaut-agent` only** when `> 0`) | Optional cap on in-flight `zstd`-compressed upload buffers in MiB (`0` uses host-RAM auto-scaled `compByteLimiter`). |
| `gcs.liveChunkTailing` | `bool` | `true` | `HIBERNAUT_LIVE_CHUNK_TAILING` (**`hibernaut-agent` only**) | Enables `LiveTail` so scheduled replacement Pods stream already-uploaded chunks in parallel while the source node is still capturing. |

### 2.3 GKE Workload Identity Federation (`workloadIdentity.*` - `5` Keys)

| Helm Value | Type | Default | Env Var & Component | Description |
| :--- | :---: | :--- | :--- | :--- |
| `workloadIdentity.requireWorkloadIdentity` | `bool` | `true` | `GCP_REQUIRE_WORKLOAD_IDENTITY` (Controller & Agent) | Enforces keyless GKE Workload Identity Federation and fails closed instead of falling back to VM metadata tokens when `gcpServiceAccount` is unset. |
| `workloadIdentity.gcpServiceAccount` | `string` | `""` | `GCP_SERVICE_ACCOUNT` + `iam.gke.io/gcp-service-account` (Agent & default Controller) | Optional IAM Service Account email (`<name>@<project>.iam.gserviceaccount.com`). Leave `""` when binding `roles/storage.objectAdmin` directly to `principal://.../sa/hibernaut-*-sa`. |
| `workloadIdentity.controllerGcpServiceAccount` | `string` | `""` | `GCP_SERVICE_ACCOUNT` + `iam.gke.io/gcp-service-account` (Controller) | Optional dedicated IAM Service Account for `hibernaut-controller` (falls back to `workloadIdentity.gcpServiceAccount` when `""`). |
| `workloadIdentity.workloadIdentityPool` | `string` | `""` | `GCP_WORKLOAD_IDENTITY_POOL` + `wi-ksa-token` volume (Controller & Agent) | Workload Identity Pool (`<project-id>.svc.id.goog`). Auto-detected from GCE metadata when `""`; setting explicitly is required for cross-project Fleet pools and mounts projected KSA token volumes. |
| `workloadIdentity.workloadIdentityProvider` | `string` | `""` | `GCP_WORKLOAD_IDENTITY_PROVIDER` (Controller & Agent) | Optional explicit STS Workload Identity Provider path for `hostNetwork` token exchange. |

### 2.4 Control Plane (`controller.*` - `20` Keys)

| Helm Value | Type | Default | Env Var / Manifest Target | Description |
| :--- | :---: | :--- | :--- | :--- |
| `controller.replicas` | `int` | `2` | `Deployment.spec.replicas` | Number of HA `hibernaut-controller` replicas (`Lease` leader election gates reconcile/GC while all replicas serve `/mutate-pods` and `/internal/agent-action`). |
| `controller.pdb.enabled` | `bool` | `true` | `PodDisruptionBudget` | Renders `PodDisruptionBudget/hibernaut-controller` when `controller.replicas > 1`. |
| `controller.pdb.minAvailable` | `int/str` | `1` | `PodDisruptionBudget.spec.minAvailable` | Minimum available controller pods preserved during voluntary node disruptions. |
| `controller.webhookName` | `string` | `"hibernaut-webhook"` | `WEBHOOK_NAME` & `MutatingWebhookConfiguration` | Name of the cluster-wide `MutatingWebhookConfiguration` patched with the self-signed TLS CA bundle. |
| `controller.orphanSweepGraceSeconds` | `int` | `1800` | `HIBERNAUT_ORPHAN_SWEEP_GRACE` | Minimum object age in seconds (`30m` default) before unreferenced/partial snapshots in owned buckets are deleted by orphan sweep. |
| `controller.failedSnapshotTTLHours` | `int` | `24` | `HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS` | Hours (`24h` default) to protect failed warm-restore or `IncompatibleAcceleratorFallback` snapshots from orphan sweep for post-mortem triage. |
| `controller.regionalEgressBudgetGbps` | `int` | `200` | `HIBERNAUT_REGIONAL_EGRESS_BUDGET_GBPS` | Regional GCS egress bandwidth budget (Gbps) used by FIFO restore-wave admission control (`hibernaut-restore-slots`). |
| `controller.estimatedNodeRestoreGbps` | `int` | `80` | `HIBERNAUT_ESTIMATED_NODE_RESTORE_GBPS` | Estimated per-node GCS download demand (Gbps) charged against `regionalEgressBudgetGbps` per concurrent large restore. |
| `controller.defaultCrossClusterStockoutEvictAfter` | `string` | `"10m"` | `HIBERNAUT_DEFAULT_CROSS_CLUSTER_STOCKOUT_EVICT_AFTER` | Default `Unschedulable` stockout eviction timeout applied automatically to MultiKueue (`multikueue-origin`) or `cross-cluster: "true"` Kueue workloads (`"0"` disables; single-cluster `S2` Kueue workloads can opt into stockout eviction via explicit `hibernaut.gke.io/stockout-evict-after`). |
| `controller.multiKueueStockoutHold.enabled` | `bool` | `true` | `HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_ENABLED` + `rbac.yaml` | Enables temporary `LocalQueue` `stopPolicy=Hold` cooldown **strictly on MultiKueue / `cross-cluster` worker stockout eviction** (never touching single-cluster `S2` Kueue queues; prevents `6s` lowest-RTT same-cluster re-admission ping-pong, preserves any operator `Hold` / `HoldAndDrain` policy set prior to stockout [an operator `Hold` re-asserted mid-window is cleared when `holdDuration` expires], and emits `Warning StockoutHoldReleaseFailed` on `403` if downgraded mid-hold) **and** gates `update` RBAC (`get/list/watch/update`, never `patch`; `get/list/watch` when `false`) on `kueue.x-k8s.io/localqueues`. Use separate `LocalQueue`s per GPU flavor on MultiKueue workers. |
| `controller.multiKueueStockoutHold.holdDuration` | `string` | `"45s"` | `HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_DURATION` | Duration (`[5s, 5m]`, validated at Helm render and clamped at controller startup) `LocalQueue` remains on `Hold` during MultiKueue stockout eviction when `multiKueueStockoutHold.enabled=true`. Increase up to `"5m"` when `3+` MultiKueue worker clusters are configured and multiple low-RTT regions can stock out simultaneously. |
| `controller.cuInterposeCarriersForAll` | `bool` | `true` | `HIBERNAUT_CUINTERPOSE_CARRIERS_FOR_ALL` | Injects `CuInterpose` sidecar VRAM carrier streaming (`CUINTERPOSE_CARRIERS_FOR_ALL=1`) onto all admitted GPU Pods. |
| `controller.capacityAdvisor.enabled` | `bool` | `true` | `ENABLE_CAPACITY_ADVISOR` | Queries GCE Spot Capacity Advisor (`/compute/beta/.../advice/capacity`, `60s` cache) to inject preferred zone scheduling weights onto Spot GPU Pods. |
| `controller.extraEnv` | `list[EnvVar]` | `[]` | `hibernaut-controller` `env` | Validated Kubernetes `EnvVar` entries appended to `hibernaut-controller` (chart-managed and security-critical env names are blocked at render time; see [Section 3](#3-advanced-controller--agent-extraenv-runtime-knobs)). |
| `controller.nodeSelector` | `map[string]string` | `{}` | `Deployment.spec.template.spec.nodeSelector` | Optional `nodeSelector` for `hibernaut-controller` Pods (for example pinning to system CPU node pools). |
| `controller.tolerations` | `list[Toleration]` | `[]` | `Deployment.spec.template.spec.tolerations` | Optional `tolerations` for `hibernaut-controller` Pods. |
| `controller.resources.requests.cpu` | `string` | `"100m"` | `hibernaut-controller` `resources.requests.cpu` | CPU request per controller replica. |
| `controller.resources.requests.memory` | `string` | `"512Mi"` | `hibernaut-controller` `resources.requests.memory` | Memory request per controller replica. |
| `controller.resources.limits.cpu` | `string` | `"1"` | `hibernaut-controller` `resources.limits.cpu` | CPU limit per controller replica. |
| `controller.resources.limits.memory` | `string` | `"2Gi"` | `hibernaut-controller` `resources.limits.memory` | Memory limit per controller replica. |

### 2.5 Node Agent (`agent.*` - `25` Keys)

| Helm Value | Type | Default | Env Var / Manifest Target | Description |
| :--- | :---: | :--- | :--- | :--- |
| `agent.gpuNodesOnly` | `bool` | `true` | `DaemonSet` `nodeAffinity` (`cloud.google.com/gke-accelerator Exists`) | Scopes `hibernaut-agent` to GPU nodes. Keep `true` in `v0.1.1` (CPU-only workloads are unsupported). |
| `agent.nodeSelector` | `map[string]string` | `{}` | `DaemonSet.nodeSelector`, `HIBERNAUT_AGENT_NODE_SELECTOR`, `ComputeClass.nodeLabels` | Scopes `hibernaut-agent` and opted-in Pods to dedicated GPU pools (for example `{"hibernaut-enabled": "true"}`). **Required on shared clusters with non-Hibernaut GPU pools**; avoid `gke.io`/`kubernetes.io`/`k8s.io`/`cloud.google.com` keys. |
| `agent.autoPatchKubelet` | `bool` | `false` | `HIBERNAUT_AUTO_PATCH_KUBELET` | **Deprecated.** Keep `false`; configure `120 s / 5 s` `GracefulNodeShutdown` via Hibernaut `ComputeClass`es or `deploy/cluster/system-config.yaml`. |
| `agent.tmpfsSizePercent` | `int` | `85` | `TMPFS_SIZE_PERCENT` | Maximum size of `/checkpoints` `tmpfs` mount as a percentage of host RAM (`MemTotal`). |
| `agent.tmpfsHugepages` | `bool` | `true` | `HIBERNAUT_TMPFS_HUGEPAGES` | Enables transparent `2 MiB` PMD hugepages on `/checkpoints` `tmpfs` for multi-GiB/s `process_vm_readv` and `pread64`/`pwrite64` throughput. |
| `agent.tmpfsHugeMode` | `string` | `"always"` | `TMPFS_HUGE_MODE` | Linux `tmpfs` `huge=` mount option (`"always"`, `"within_size"`, or `"advise"`) when `tmpfsHugepages=true`. |
| `agent.ephemeralStaging.enabled` | `bool` | `true` | `HIBERNAUT_EPHEMERAL_STAGING_DIR` + `ephemeral-staging` `emptyDir` | Enables automatic node ephemeral-disk spillover when combined RAM + VRAM exceeds `/checkpoints` `tmpfs` headroom. |
| `agent.ephemeralStaging.mountPath` | `string` | `"/ephemeral-staging"` | `HIBERNAUT_EPHEMERAL_STAGING_DIR` + `volumeMounts` | Container mount path for node ephemeral-storage spillover staging. |
| `agent.ephemeralStaging.sizeLimit` | `string` | `""` | `ephemeral-staging.emptyDir.sizeLimit` | Optional Kubernetes quantity cap (for example `"350Gi"`) on the `ephemeral-staging` `emptyDir` volume. |
| `agent.prestageOnSchedule` | `bool` | `true` | `HIBERNAUT_PRESTAGE_ON_SCHEDULE` | Starts `GatePreflight` + GCS chunk pre-staging into `/checkpoints` as soon as a warm-restore Pod is bound (`spec.nodeName` set). |
| `agent.criuAutoDedup` | `bool` | `true` | `HIBERNAUT_CRIU_AUTO_DEDUP` | Enables CRIU `--auto-dedup` punch-as-you-read page reclamation during restore. |
| `agent.relaxMemcgOnEvacuate` | `bool` | `true` | `HIBERNAUT_RELAX_MEMCG_ON_EVACUATE` | Crash-safely elevates Pod slice and container `cgroup v2` `memory.max` / `memory.high` (backed by atomic on-disk markers and bounded restore `SnapshotIndex` headroom) during terminal evacuation and warm restore, preventing `Guaranteed` QoS OOM kills. |
| `agent.minHostAvailableMiB` | `int` | `4096` | `HIBERNAUT_MIN_HOST_AVAILABLE_MIB` | Minimum host `MemAvailable` floor (`4 GiB` default) preserved by `/checkpoints` `tmpfs` staging headroom and `CuInterpose` backpressure. |
| `agent.maxRestoreAttemptsPerSnapshot` | `int` | `2` | `HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT` | Bounded warm-restore attempts per snapshot (`N -> N-1 -> ColdRestart` or `Fail`; mid-restore Spot VM preemptions do not burn attempts up to `restoreInterruptions <= 6`). |
| `agent.spotCaptureTimeoutSeconds` | `int` | `110` | `HIBERNAUT_SPOT_CAPTURE_TIMEOUT_SECONDS` | Upper Spot capture ceiling in seconds (`min(110s, nonCritGrace - 8s) = 107s` on `120s/5s` nodes). |
| `agent.restoreTimeoutSeconds` | `int` | `300` | `HIBERNAUT_RESTORE_TIMEOUT_SECONDS` | Base warm-restore timeout in seconds (`300s`), auto-scaled up to `1800s` for large/spilled snapshots unless `restoreTimeoutStrict=true`. |
| `agent.restoreTimeoutStrict` | `bool` | `false` | `HIBERNAUT_RESTORE_TIMEOUT_STRICT` | When `true`, disables size/spillover restore timeout auto-scaling and enforces `restoreTimeoutSeconds` strictly. |
| `agent.deferSourceKill` | `string` | `"commit"` | `HIBERNAUT_DEFER_SOURCE_KILL` | Controls CRIU page-server & source-process termination mode (`"commit"` default holds frozen source until GCS commit; `"workers_async"` opt-in). |
| `agent.pauseNvmlCollectors` | `string` | `"auto"` | `HIBERNAUT_PAUSE_NVML_COLLECTORS` | Pauses allowlisted host NVML telemetry collectors (`dcgm-exporter`, `nvidia-metrics-collector`, `gke-metrics-collector`) during CUDA lock/restore (`"auto"` = `A100-SXM4-80GB` only; `"always"`; `"off"`). |
| `agent.cudaCheckpointConcurrency` | `int` | `0` | `HIBERNAUT_CUDA_CHECKPOINT_CONCURRENCY` (when `> 0`) | Optional cap on concurrent per-rank `cuda-checkpoint` calls (`0` = all GPU ranks in parallel). |
| `agent.goMemLimitMiB` | `int` | `0` | `HIBERNAUT_GO_MEMLIMIT_MIB` (when `> 0`) | Override Go runtime soft memory cap (`GOMEMLIMIT`) in MiB (`0` auto-scales: `62.5 GiB` on `>= 1 TiB` hosts, `12 GiB` otherwise; no container `limits.memory` is set so `/checkpoints` `tmpfs` shmem pages do not OOM-kill the agent). |
| `agent.nodeMemoryBudgetMiB` | `int` | `0` | `HIBERNAUT_NODE_MEMORY_BUDGET_MIB` (when `> 0`) | Override node-wide `gcsstore` raw + compressed transfer buffer pool in MiB (`0` auto-scales: `50 GiB` [`30 GiB` raw + `20 GiB` comp] on `>= 1 TiB` hosts, `9 GiB` on `>= 256 GiB`, `5 GiB` otherwise). |
| `agent.extraEnv` | `list[EnvVar]` | `[]` | `hibernaut-agent` `env` | Validated Kubernetes `EnvVar` entries appended to `hibernaut-agent` (chart-managed and security-critical env names are blocked at render time; see [Section 3](#3-advanced-controller--agent-extraenv-runtime-knobs)). |
| `agent.resources.requests.cpu` | `string` | `"250m"` | `hibernaut-agent` `resources.requests.cpu` | CPU request per GPU node agent Pod. |
| `agent.resources.requests.memory` | `string` | `"1Gi"` | `hibernaut-agent` `resources.requests.memory` | Memory request per GPU node agent Pod (intentionally no `resources.limits.memory` because Linux `cgroup v2` charges `/checkpoints` `tmpfs` pages to the writer cgroup; also exempt `hibernaut-system` from cluster-wide `LimitRange` default memory limits). |

### 2.6 Metrics, NetworkPolicy & RBAC / Admission Policies (`metrics.*`, `networkPolicy.*`, `rbac.*` - `12` Keys)

| Helm Value | Type | Default | Target Resource | Description |
| :--- | :---: | :--- | :--- | :--- |
| `metrics.enabled` | `bool` | `true` | Controller & Agent `METRICS_ADDR` + `Service` | Exposes Prometheus `/metrics` endpoints on controller and agent. |
| `metrics.controllerPort` | `int` | `2112` | `hibernaut-controller` `:2112/metrics` | Prometheus metrics TCP port on `hibernaut-controller` (`Deployment` & `Service`). |
| `metrics.agentPort` | `int` | `2113` | `hibernaut-agent` `127.0.0.1:2113/metrics` | Prometheus metrics TCP port on `hibernaut-agent`. |
| `metrics.bindAllInterfaces` | `bool` | `false` | `hibernaut-agent` `METRICS_ADDR` | Binds agent metrics on `:<agentPort>` instead of loopback `127.0.0.1:<agentPort>` on `hostNetwork` GPU nodes. |
| `metrics.podMonitoring.enabled` | `bool` | `false` | `monitoring.googleapis.com/v1` `PodMonitoring` | Renders Google Cloud Managed Service for Prometheus (GMP) `PodMonitoring` CRs (also binds agent `:<agentPort>`). |
| `metrics.podMonitoring.interval` | `string` | `"30s"` | `PodMonitoring.spec.endpoints[].interval` | GMP scrape interval when `metrics.podMonitoring.enabled=true`. |
| `networkPolicy.enabled` | `bool` | `false` | `networking.k8s.io/v1` `NetworkPolicy` | Renders ingress `NetworkPolicy` restricting `hibernaut-controller` traffic to webhook (`8443`) and metrics (`2112`) ports. |
| `rbac.criticalPodsQuota.enabled` | `bool` | `true` | `ResourceQuota/hibernaut-critical-pods` | Creates `system-node-critical` `ResourceQuota` in `hibernaut-system` required by GKE to admit `system-node-critical` pods outside `kube-system`. |
| `rbac.criticalPodsQuota.pods` | `int` | `10000` | `ResourceQuota.spec.hard.pods` | Maximum `system-node-critical` agent pods allowed in `hibernaut-system`. |
| `rbac.statusValidatingAdmissionPolicy.enabled` | `bool` | `true` | `ValidatingAdmissionPolicy/hibernaut-agent-node-scope-status` | Enforces node-fenced `hibernauts/status` updates via Kubernetes CEL `ValidatingAdmissionPolicy`. |
| `rbac.podValidatingAdmissionPolicy.enabled` | `bool` | `true` | `ValidatingAdmissionPolicy/hibernaut-pod-annotation-guard` | Blocks non-system users from spoofing or mutating internal `hibernaut.gke.io/*` or `nvidia.com/*` Pod metadata. |
| `rbac.specValidatingAdmissionPolicy.enabled` | `bool` | `true` | `ValidatingAdmissionPolicy/hibernaut-spec-guard` | Restricts `Hibernaut` CR `CREATE` and `Hibernaut.spec` mutations exclusively to `hibernaut-controller-sa` (while allowing namespace editors to patch `metadata.annotations` such as `trigger-preemption=true`). |

### 2.7 Turnkey GKE Custom Compute Classes (`computeClasses.*` - `13` Keys)

| Helm Value | Type | Default | Target Resource | Description |
| :--- | :---: | :--- | :--- | :--- |
| `computeClasses.enabled` | `bool` | `true` | `cloud.google.com/v1` `ComputeClass` (`9` Spot classes) | Renders turnkey homogeneous `hibernaut-spot-*` `ComputeClass`es (`l4` [`g2-standard-12 -> g2-standard-16 -> g2-standard-8 -> 24 -> 48 -> 96`], `rtx-pro-6000`, `a100`, `a100-mega`, `a100-80gb`, `h100`, `h100-mega`, `h200`, `b200`) with bottom-up `1g -> 2g -> 4g -> 8g` shape ordering and `500 GiB` `pd-balanced` boot disks. |
| `computeClasses.gvnic` | `bool` | `true` | `ComputeClass` `gvnic.enabled` | Enables Google Virtual NIC (`gVNIC`) on auto-created GPU node pools for `32-200+ Gbps` GCS throughput. |
| `computeClasses.bundledLocalSSD` | `bool` | `true` | `ComputeClass` `localSsdCount` (`A2 Ultra`, `A3`, `A4`) | Mounts zero-extra-quota bundled NVMe Local SSDs as kubelet ephemeral storage on `A2 Ultra`, `A3`, and `A4` shapes. |
| `computeClasses.optionalLocalSSD` | `bool` | `false` | `ComputeClass` `localSsdCount` (`G2`, `G4`, `A2`) | Mounts optional NVMe Local SSDs on `G2`, `G4`, and `A2 Standard/Mega` shapes (`false` by default so `0` LSSD quota never blocks Spot scale-up). |
| `computeClasses.driverVersion` | `string` | `"latest"` | `ComputeClass` `gpu.driverVersion` | GPU driver version (`"latest"` on `cos_containerd`; automatically normalized to `"default"` on `ubuntu_containerd` where GKE API rejects `LATEST`). |
| `computeClasses.flexStartFallback` | `bool` | `false` | `hibernaut-spot-*` priorities | Appends experimental DWS Flex-Start fallback priority rules after Spot priority rules in `hibernaut-spot-*` classes. |
| `computeClasses.flexStartClasses` | `bool` | `false` | `hibernaut-flex-start-*` `ComputeClass`es | Renders dedicated `hibernaut-flex-start-*` `ComputeClass` objects for pure DWS Flex-Start workloads (`Experimental / Preview`). |
| `computeClasses.shutdownGracePeriodSeconds` | `int` | `120` | `kubeletConfig.shutdownGracePeriodSeconds` | Total kubelet `GracefulNodeShutdown` window in seconds (`120s` matching GCE's Spot preemption window). |
| `computeClasses.shutdownGracePeriodCriticalPodsSeconds` | `int` | `5` | `kubeletConfig.shutdownGracePeriodCriticalPodsSeconds` | Critical-pod shutdown slice (`5s`), giving workload `preStop` captures `115s` non-critical grace (`107s` effective capture budget). |
| `computeClasses.zones` | `list[string]` | `[]` | `location.zones` | Optional explicit zone allowlist (include only verified GPU-capable zones for the target SKU and align GKE `--autoprovisioning-locations` to the exact same zones; in custom multi-zone `ComputeClass`es, prefer separate single-zone `spec.priorities[]` entries for instant zone fallback). |
| `computeClasses.nodeLabels` | `map[string]string` | `{}` | `spec.nodePoolConfig.nodeLabels` | Additional node labels merged onto auto-created `ComputeClass` node pools alongside `agent.nodeSelector` (`nodeLabels` wins on collision). |
| `computeClasses.secondaryBootDisks` | `list[object]` | `[]` | `storage.secondaryBootDisks` + `imageStreaming` | Optional GKE Secondary Boot Disks (`{diskImageName, project, mode: CONTAINER_IMAGE_CACHE}`) accelerating cold Spot node container pulls. |
| `computeClasses.classOverrides` | `map[string]object` | `{}` | Per-class `ComputeClass` overrides | Per-`ComputeClass` overrides keyed by class name (for example `classOverrides.hibernaut-spot-h200.secondaryBootDisks`). |

---

## 3. Advanced Controller & Agent `extraEnv` Runtime Knobs

Advanced control-plane and node-agent tuning variables can be passed via `controller.extraEnv` and `agent.extraEnv` in `my-values.yaml`. At render time, `gke-hibernaut.validateExtraEnv` blocks any `extraEnv` entry that collides with a chart-managed `env[].name` key (preventing Kubernetes Server-Side Apply duplicate-key errors) or attempts to override reserved security, integrity, path, or transport variables (`GCS_ENDPOINT`, `GCE_ACCESS_TOKEN`, `GCP_ALLOW_METADATA_FALLBACK`, `HIBERNAUT_REQUIRE_MANIFEST_HMAC`, `HIBERNAUT_CHUNK_SHA256`, `HIBERNAUT_USE_LOCAL_BUCKET`, `HIBERNAUT_ENABLE_POD_SLICE_CGROUP_STAGE`, `HIBERNAUT_CAPTURE_SPILLOVER_DIR`, `CRIU_LIBS_DIR`, `CUDA_CHECKPOINT_JOB_FILE`, `GOMEMLIMIT`, `GCS_CONCURRENCY`, `KUBE_API_SERVER_URL`, `KUBERNETES_SERVICE_HOST`, `KUBERNETES_SERVICE_PORT`, `CONTROLLER_SERVICE_URL`, `HIBERNAUT_SA_TOKEN_PATH`, `HIBERNAUT_ENABLE_TEST_FAULT_ANNOTATIONS`, `METRICS_BIND_ALL`, `SSL_CERT_FILE`, `SSL_CERT_DIR`, `HTTPS_PROXY`, `HTTP_PROXY`, `NO_PROXY`, `GODEBUG`; use first-class chart values such as `agent.ephemeralStaging.mountPath` or `agent.goMemLimitMiB` instead).

```yaml
controller:
  extraEnv:
    - name: HIBERNAUT_INCOMPATIBLE_ACCEL_PENDING_TIMEOUT
      value: "3m"
    - name: HIBERNAUT_ORPHAN_SWEEP_TIMEOUT
      value: "30s"
    - name: HIBERNAUT_ANTIAFFINITY_RELAX_AFTER
      value: "30s"
    - name: HIBERNAUT_GC_MAX_RETRY_AGE
      value: "1h"
    - name: HIBERNAUT_INCOMPATIBLE_ACCEL_RETRY_MAX_RUNNING_AGE
      value: "10m"

agent:
  extraEnv:
    - name: HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS
      value: "100"
    # Optional floor in MiB/s extending warm-restore download deadline on throttled links:
    # - name: HIBERNAUT_DOWNLOAD_MIN_MBPS
    #   value: "250"
```

### 3.1 Controller `extraEnv` Knobs (`controller.extraEnv`)

| Environment Variable | Default | Description |
| :--- | :---: | :--- |
| `HIBERNAUT_INCOMPATIBLE_ACCEL_PENDING_TIMEOUT` | `3m` | Maximum duration a warm-restore replacement Pod carrying hard `NotIn` `status.incompatibleAccelerators` `nodeAffinity` may stay `Pending` (`Unschedulable`) before `hibernaut-controller` emits `Warning IncompatibleAcceleratorFallback` and transitions to `ColdRestart` (or `Failed` under `fallbackPolicy: Fail`). |
| `HIBERNAUT_INCOMPATIBLE_ACCEL_RETRY_MAX_RUNNING_AGE` | `10m` | Maximum `Running`/`Ready` age within which a delayed `pendingRecreateReason=IncompatibleAcceleratorFallback` disown-and-recreate retry will still replace a Pod that got bound concurrently during retry backoff. |
| `HIBERNAUT_ANTIAFFINITY_RELAX_AFTER` | `30s` | Duration after which `hibernaut-controller` relaxes transient failed-node `kubernetes.io/hostname` avoidance on an `Unschedulable` replacement Pod so 1-node or capacity-constrained pools can reschedule onto the sole available GPU host. |
| `HIBERNAUT_ORPHAN_SWEEP_TIMEOUT` | `30s` | Hard context deadline bounding each periodic `sweepOrphanSnapshots` GCS pass so a throttled or unreachable GCS endpoint cannot block `reconcileLoop`. |
| `HIBERNAUT_GC_MAX_RETRY_AGE` | `1h` | Maximum duration `hibernaut-controller` retains `hibernaut.gke.io/gcs-cleanup` with exponential backoff (`2s -> 5m` cap) on transient owned-bucket GCS delete errors before emitting `Warning GCSCleanupIncomplete` (listing exact `gs://` paths) and releasing the finalizer. |
| `HIBERNAUT_KUBE_QPS` / `HIBERNAUT_KUBE_BURST` | `50` / `100` | Reconciler `kube-apiserver` client-go rate limiter QPS and burst (`HIBERNAUT_WEBHOOK_KUBE_QPS` / `HIBERNAUT_WEBHOOK_KUBE_BURST` default to `100` / `200` on `/mutate-pods`). |

### 3.2 Agent `extraEnv` Knobs (`agent.extraEnv`)

| Environment Variable | Default | Description |
| :--- | :---: | :--- |
| `HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS` | `100` (`100 MiB/s`) | Assumed disk throughput (in `MiB/s`) used when sizing the dynamic warm-restore timeout `max(base, min(1800s, 90s + tmpfsGiB / 3.5 + spilledMiB / MBps))` for restore bytes expected to stage on node ephemeral storage (`agent.ephemeralStaging.mountPath`) instead of `/checkpoints` `tmpfs`. Raise for NVMe Local SSDs; lower for slower disks. |
| `HIBERNAUT_DOWNLOAD_MIN_MBPS` | unset (`0`) | Optional minimum GCS download rate floor (in `MiB/s`). When positive, adds an uncapped `TotalBytes / MBps + 15s` floor on top of the warm-restore download deadline. |
| `HIBERNAUT_MEMCG_PER_GPU_EVACUATION_GIB` | `192` (`192 GiB/GPU`) | Per-GPU upper ceiling used when `agent.relaxMemcgOnEvacuate: true` temporarily raises container/pod-slice `cgroup v2` `memory.max` during terminal GPU evacuation (capped by live host `MemAvailable`; restore-side elevation is bounded directly from committed `SnapshotIndex` / `manifest.yaml` bytes plus bounce headroom). |
| `HIBERNAUT_QUIESCE_CATCHUP_R1_MS` .. `HIBERNAUT_QUIESCE_CATCHUP_R6_MS` | `60` / `120` / `180` / `240` / `300` / `650` (`ms`) | Per-sub-round catch-up ceilings during split multi-rank NCCL collective quiesce (reopening `CuInterpose` hooks selectively on lagging ranks while watching busy-rank collective drain for immediate early exit, with `100 ms`/`200 ms` split lock probes and attempt-scaled ceilings up to `800 ms`). |
| `HIBERNAUT_QUIESCE_RETRY_MIN_MS` / `HIBERNAUT_QUIESCE_RETRY_JITTER_MS` | `80` / `120` (`80-200 ms`) | Outer retry backoff window between `cuCheckpointProcessLock` quiesce attempts when an asynchronous CUDA stream reports `CUDA_ERROR_NOT_READY`. |
| `HIBERNAUT_KUBE_QPS` / `HIBERNAUT_KUBE_BURST` | `15` / `30` | Node-agent `kube-apiserver` client-go rate limiter QPS and burst. |

---

## 4. Workload-Pod Environment Variables (Set on User Workload Containers, NOT Controller/Agent)

The environment variables below execute inside **user workload Pods** (either inside `/snapshot-control/snapshot-restore-proxy` on warm-restore replacement Pods or inside `libcuinterpose_core.so` / NCCL in the training container). Set them on `Pod.spec.containers[].env` in your `Job` / `JobSet` / `PyTorchJob` manifest, **not** on `hibernaut-controller` or `hibernaut-agent`.

### 4.1 In-Pod `snapshot-restore-proxy` Environment Variables (PID 1 Placeholder on Warm Restore)

| Workload Container Env Var | Default | Behavior |
| :--- | :---: | :--- |
| `SNAPSHOT_RESTORE_WAIT_TIMEOUT_SECONDS` | `900` (`15m`; `0` disables) | Initial seconds `/snapshot-control/snapshot-restore-proxy` waits for `hibernaut-agent` restore control before falling back to step-0 `ColdRestart` (after a `5s` `DefaultColdRestartPrepTimeout`). Automatically extended while `hibernaut-agent` refreshes `.restore-heartbeat`. |
| `SNAPSHOT_RESTORE_QUEUE_TIMEOUT_SECONDS` | `1800` (`30m`) | Queue budget term used to compute the hard heartbeat extension ceiling `max(3600s, queueTimeout + 2 * maxRestoreTimeout)` (`90m` at defaults, capped at `4h`). |
| `SNAPSHOT_MAX_RESTORE_TIMEOUT_SECONDS` | `1800` (`30m`) | Per-attempt restore budget term used in `snapshot-restore-proxy`'s hard heartbeat extension ceiling (`max(3600s, queueTimeout + 2 * maxRestoreTimeout)`). |

### 4.2 Workload Container `CuInterpose` (`libcuinterpose_core.so`) & NCCL Environment Variables

| Workload Container Env Var | Default | Behavior |
| :--- | :---: | :--- |
| `LOCAL_WORLD_SIZE` (also `NPROC_PER_NODE`, `OMPI_COMM_WORLD_LOCAL_SIZE`, `MPI_LOCALNRANKS`, `SLURM_LOCAL_TASKS`, `SLURM_NTASKS_PER_NODE`) | Optional override (auto-detected via `active_peers` when unset) | Optional explicit override (clamped `1..64` for fractional-GPU single-node `Ray` actors) for local GPU peer count. When unset (for example under `torch.multiprocessing.spawn` / `mp.spawn`, single-node `Ray` `ray.init(num_gpus=N)`, or custom Python `multiprocessing`), `cuinterpose-coordinator` automatically counts active carrier-bearing GPU processes (`expected_bytes > 0`, ignoring `0`-byte CPU helpers) on every checkpoint and restore pass and updates `DYNAMIC_PEER_COUNT` dynamically across multi-hop scaling. When both an explicit peer env var and coordinator `active_peers` are non-zero, `libcuinterpose_core.so` enforces a safety floor `max(explicit_env, active_peers)` (logging a warning if `explicit_env < active_peers`, so never set `LOCAL_WORLD_SIZE` or `NPROC_PER_NODE` below active GPU process count). Precedence: `CUINTERPOSE_SIDECAR_WINDOW_MIB` (for window size) > `max(explicit peer env var, coordinator active_peers)` > fallback `1`. |
| `CUINTERPOSE_SIDECAR_WINDOW_MIB` | Auto (elastic `16..2048 MiB` by `peer_count` & net RAM headroom) | Explicit override (in `MiB`, minimum `64 MiB`) for per-process `CuInterpose` host bounce-buffer window size (`512 MiB` x `8` = `4 GiB` aggregate ceiling when net free RAM `<= 32 GiB`, clamping down to `16-256 MiB` in tight cgroups and scaling up to `2,048 MiB` x `8` = `16 GiB` when net host and cgroup headroom `>= 68 GiB`; set `CUINTERPOSE_SIDECAR_WINDOW_MIB=512` to enforce a `4 GiB` `8-GPU` bounce cap even on large-RAM hosts). |
| `CUINTERPOSE_SIDECAR_WRITE_THREADS` | `4` (clamped `1..8`) | Number of pre-spawned `cuinterpose-io*` worker threads per GPU process used for parallel NUMA-bound sidecar carrier writes (`write_parallel`) during `DtoH` evacuation (`0` `pthread_create` calls while threads are seized; `4` threads x `8` GPUs = `32` writer threads inside the workload container's CPU cgroup - capping an `8x L4` Pod to `limits.cpu: 16` adds `+2.80s` `DtoH` [`9.93s -> 12.73s`, `27.57s` total save], and setting `CUINTERPOSE_SIDECAR_WRITE_THREADS=1` + `CUINTERPOSE_SIDECAR_WRITE_MMAP=0` restores single-threaded writes on ultra-tight CPU cgroups). |
| `CUINTERPOSE_SIDECAR_WRITE_STRIPE_MIB` | `256` (`256 MiB`, clamped `16..256`) | Contiguous carrier write stripe size (in `MiB`, capped at `256 MiB` matching the per-rank cgroup/OOM safety reserve) per coordinator headroom reservation and monotonic `carrier.bin.wm` watermark commit (`256 MiB` = `4 x 64 MiB` GCS chunk-aligned sub-slices across `4` writer threads). |
| `CUINTERPOSE_SIDECAR_WRITE_MMAP` | `"1"` (enabled) | Enables the lock-free `ftruncate` + `mmap(MAP_SHARED)` parallel stripe copy fast path on `/checkpoints` `tmpfs` when `.wm` is active and `tmpfs` headroom is ample, pre-faulting backing `tmpfs` pages in `2 MiB` L2-cache-resident sub-chunks via `madvise(MADV_POPULATE_WRITE)` before `memcpy` (bypassing per-inode `shmem_file_write_iter` write-lock serialization and joining all workers + truncating + falling back automatically to `pwrite64` on non-`tmpfs`, pre-`5.14` kernels, or mid-stripe `tmpfs` exhaustion; `"0"` forces `pwrite64`). If an eviction-time capture fails (for example because the node's staging `tmpfs` is full), the training process exits after returning a structured error and the replacement Pod resumes from the previous (`N-1`) committed snapshot, or cold-restarts according to `fallback-policy` if none exists. |
| `CUINTERPOSE_SIDECAR_READ_THREADS` | `4` (clamped `1..8`) | Number of pre-spawned `cuinterpose-io*` worker threads per GPU process used for parallel `pread64` (`read_parallel`) during `HtoD` sidecar carrier reload on restore. |
| `CUINTERPOSE_CARRIER_THROTTLE_TIMEOUT_SECS` | `90` (`90s`; `0` disables) | Maximum seconds `libcuinterpose_core.so` waits under live node `MemAvailable` or pod-cgroup `tmpfs` carrier staging backpressure before aborting capture cleanly rather than risking host OOM. |
| `CUINTERPOSE_CARRIER_THROTTLE_POLL_MS` | `10` (`10 ms`, clamped `1..250 ms`) | Poll interval in milliseconds while waiting for `/dev/shm`, host `MemAvailable`, or pod-cgroup headroom during `DtoH` carrier slice allocation. |
| `CUINTERPOSE_UPLOADER_RESERVE_MIB` | Auto-propagated from `compByteLimiter` (`1024` fallback) | Host RAM reserve (in `MiB`) subtracted by `libcuinterpose_core.so` for `gcsstore` upload/compression buffers when checking `tmpfs` carrier staging headroom (`hibernaut-agent` propagates `compByteLimiter` automatically via `cuinterpose-coordinator`). |
| `CUINTERPOSE_SIDECAR_DOUBLE_BUFFER` | `"1"` (enabled) | Enables NUMA-pinned ping-pong double buffering during `DtoH` sidecar VRAM carrier evacuation (`"0"` disables). |
| `RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER` | Ray default | Set `value: "0"` in Pod YAML (`env: [{name: RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER, value: "0"}]` or `export RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER=0` in shell) **from initial launch before `ray.init()`** when a single-node `Ray` script dynamically spawns new `@ray.remote` actors after a cross-node Spot restore changes the Pod IP. Applies to all workers in that Ray instance and binds Ray internal services and metrics/dashboard endpoints to `127.0.0.1` instead of Pod IP. |
| `NCCL_NVLS_ENABLE` | NCCL default | **Set `"0"` when combining CUDA Graphs (`torch.cuda.CUDAGraph` / `cuGraphInstantiate*`) with multi-GPU NCCL on `H100`, `H200`, or `B200` shapes** so NCCL does not allocate NVLS multicast (`cuMulticastCreate` / `cuMulticastBindMem`) buffers alongside CUDA Graphs (which fail closed to `ColdRestart`). |

---

## 5. Workload Pod Labels & Annotations Reference

| Key | Placement | Values & Default | Scope & Behavior |
| :--- | :---: | :--- | :--- |
| `hibernaut.gke.io/enabled` | **Pod `metadata.labels` (Required)** | `"true"` | Routes the Pod through `MutatingWebhookConfiguration/hibernaut-webhook` `objectSelector`. |
| `hibernaut.gke.io/fallback-policy` | Pod `metadata.annotations` | `"ColdRestart"` (default) or `"Fail"` | `"ColdRestart"` execs step 0 cleanly on unrecoverable snapshot/compat failure; `"Fail"` suspends the parent workload (`FallbackFailHalted`) and rejects replacement Pods (`403`). |
| `hibernaut.gke.io/cross-cluster` | Pod `annotations` (or `labels`) | `"true"` / `"false"` | Marks Kueue workloads for cross-cluster `WorkloadState` persistence and `10m` default stockout eviction (auto-detected when `kueue.x-k8s.io/multikueue-origin` is present). |
| `hibernaut.gke.io/stockout-evict-after` | Pod `metadata.annotations` | `"10m"` default on MultiKueue / `cross-cluster` (`"0"` disables) | Per-workload `Unschedulable` timeout before evicting a Kueue `Workload` (`S2` single-cluster when explicitly set, or `S3` MultiKueue / `cross-cluster` with `10m` automatic default; `LocalQueue` `stopPolicy=Hold` fires strictly on MultiKueue / `cross-cluster` workloads, and plain non-Kueue `Job`s emit `Warning StockoutAnnotationIgnored`). |
| `hibernaut.gke.io/independent-tasks` | `Job`/`JobSet` or Pod `annotations` | `"true"` | Enables independent per-index `Hibernaut` CRs (`<job>-<index>`) on single-node **`Indexed`** (`completionMode: Indexed`) **`Job` and `JobSet`** sweeps with `parallelism > 1` (`NonIndexed` multi-pod jobs bypass fail-open; `PyTorchJob` supports single-Pod `1..8` GPU workloads only). |
| `hibernaut.gke.io/allow-statefulset` | Pod `annotations` (or `labels`) | `"true"` | Opts an `apps/v1` `StatefulSet` into **Experimental / Preview** independent per-ordinal protection (`podManagementPolicy: Parallel` recommended). |
| `hibernaut.gke.io/workload-key` | Pod `annotations` (or `labels`) | `<key>` (no `/` allowed) | Optional logical key override within the Pod's own namespace (cross-namespace `/` prefixes are rejected). |
| `hibernaut.gke.io/purge-on-delete` | `Hibernaut` CR or Pod `annotations` | `"true"` | Instructs `hibernaut-controller` and `hibernaut-agent` to skip failover checkpointing and purge GCS state when permanently deleting a MultiKueue / `cross-cluster` workload. |
| `hibernaut.gke.io/trigger-preemption` | **`Hibernaut` CR `metadata.annotations`** | `"true"` (literal) | Triggers an immediate in-place simulated preemption capture on `hibernaut-agent` without cordoning the GPU node (cleared automatically post-capture). |
