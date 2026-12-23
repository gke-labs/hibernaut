# Configuration & Helm Values Reference (`v0.2.2`)

This reference lists every Helm value in [`deploy/charts/gke-hibernaut/values.yaml`](../deploy/charts/gke-hibernaut/values.yaml) (119 leaf keys), the advanced `extraEnv` tuning variables, the environment variables you can set on workload containers, and the Pod labels and annotations that Hibernaut reads. For task-oriented guidance, see [`storage.md`](./storage.md), [`multikueue.md`](./multikueue.md), [`workloads.md`](./workloads.md), and [`upgrading.md`](./upgrading.md).

---

## 1. Container Image & Registry Configuration

> [!IMPORTANT]
> One image runs all Hibernaut components. `image.repository`, `image.tag`, and `image.digest` set the image for `Deployment/hibernaut-controller`, `DaemonSet/hibernaut-agent`, and the init containers that the webhook injects into workload Pods (`HIBERNAUT_INIT_IMAGE`). By default (`image.allowTagOnly: false`), Helm fails at render time unless both `image.repository` and a valid `image.digest` (`sha256:<64-hex>`) are set, so every node and Pod runs the same immutable build.

### 1.1 Build the Runtime Image in Your GCP Project

Clone the repository (`git clone --branch v0.2.2 https://github.com/gke-labs/hibernaut.git`) and build the image with Cloud Build or local Docker BuildKit into your own Artifact Registry repository, then look up the pushed digest with `gcloud artifacts docker images describe`. For the full procedure, including the least-privilege Cloud Build service account, see [quickstart section 2](./quickstart.md#2-build-the-runtime-image-in-your-gcp-project). Outside Google Cloud, run `make docker-build IMAGE_REPO="<YOUR_IMAGE_REPO>"` and push the image to any OCI registry that your nodes can pull from; see [Use S3-compatible storage](./storage.md#use-s3-compatible-storage).

### 1.2 Container Image & Registry Override Table

The following table lists the image values and how to set them:

| Helm value | Default in `values.yaml` | Recommended value | `--set` flag | Effect |
| :--- | :--- | :--- | :--- | :--- |
| `image.repository` | `""` (required) | `${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/gke-hibernaut` | `--set image.repository=${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/gke-hibernaut` | Image path for `hibernaut-controller`, `hibernaut-agent`, and `HIBERNAUT_INIT_IMAGE`. |
| `image.tag` | `v0.2.2` | `v0.2.2` | `--set image.tag=v0.2.2` | Renders `<repository>:<tag>@<digest>`, or `<repository>:<tag>` only when `image.allowTagOnly=true` and `image.digest` is empty. |
| `image.digest` | Tagged releases: `""`. Development branches of this repository can pin a release build digest (for example `sha256:<64-hex>`). | `sha256:<YOUR_BUILT_IMAGE_DIGEST>` | `--set image.digest=sha256:<YOUR_BUILT_IMAGE_DIGEST>` | Pulls by immutable digest for the controller, the agent, and injected init containers. When you build into your own registry, always set the digest of your build; a pinned upstream digest does not exist in your registry. |
| `image.allowTagOnly` | `false` | `false` | `--set image.allowTagOnly=false` | Keep `false` on evaluation and shared clusters. Set `true` only for local development with mutable tags. |
| `image.pullPolicy` | `IfNotPresent` | `IfNotPresent` | `--set image.pullPolicy=IfNotPresent` | Avoids repeated pulls once the image is cached on the node or on a secondary boot disk. |

Keep your values in a file such as `my-values.yaml`, so that every later `helm upgrade -f my-values.yaml` keeps them without `--reuse-values`. Apply the CRD before each upgrade; see [`upgrading.md`](./upgrading.md):

```yaml
# my-values.yaml
image:
  repository: "us-central1-docker.pkg.dev/<YOUR_GCP_PROJECT_ID>/gke-hibernaut/gke-hibernaut"
  tag: "v0.2.2"
  digest: "sha256:<YOUR_BUILT_IMAGE_DIGEST>"
  pullPolicy: IfNotPresent

gcs:
  bucket: "<YOUR_GCS_SNAPSHOT_BUCKET>"

workloadIdentity:
  workloadIdentityPool: "<YOUR_GCP_PROJECT_ID>.svc.id.goog"

agent:
  nodeSelector:
    hibernaut-enabled: "true"
```

---

## 2. Complete Helm `values.yaml` Reference (All `119` Leaf Keys)

### 2.1 Container Image (`image.*` - `5` Keys)

| Helm Value | Type | Default | Target Component | Description |
| :--- | :---: | :--- | :--- | :--- |
| `image.repository` | `string` | `""` *(required)* | Controller, Agent, InitContainers | Container image repository for all Hibernaut components (for example `us-central1-docker.pkg.dev/<YOUR_GCP_PROJECT_ID>/gke-hibernaut/gke-hibernaut`). |
| `image.tag` | `string` | `"v0.2.2"` | Controller, Agent, InitContainers | Container image tag rendered into `<repository>:<tag>@<digest>` (or `<repository>:<tag>` when `allowTagOnly=true`). |
| `image.digest` | `string` | `""` in tagged releases (development branches can pin the release build digest) *(required unless `allowTagOnly=true`)* | Controller, Agent, InitContainers | Immutable `sha256:<64-hex>` digest of the image you built. Required on all evaluation and shared clusters. |
| `image.allowTagOnly` | `bool` | `false` | Helm template validation | Explicit opt-in permitting an empty `image.digest` (`<repository>:<tag>`) strictly for local unpublished dev builds. |
| `image.pullPolicy` | `string` | `"IfNotPresent"` | Controller, Agent | Kubernetes `imagePullPolicy` on `hibernaut-controller` and `hibernaut-agent`. |

### 2.2 Checkpoint Object Store Provider & S3 / GCS Settings (`storage.*` & `gcs.*`)

> **Checkpoint Object Store vs. Workload Mounted Volumes:**
> - **Checkpoint Object Store (`storage.provider`):** Where Hibernaut stores HMAC-signed GPU/CPU checkpoints (`gcs` for Regional, Multi-Regional, and Zonal Rapid Storage buckets; `s3` for AWS S3, MinIO, Ceph RGW, or S3-compatible stores).
> - **Workload Mounted Volumes:** Filesystems mounted inside user training Pods across CRIU dump/restore (`emptyDir`, Cloud Filestore / NFS `RWX`, GCE Persistent Disk `RWO`, and read-only GCS FUSE CSI).

This section covers 30 keys: 10 `storage.*` keys and 20 `gcs.*` keys. Despite their prefix, most `gcs.*` keys also apply when `storage.provider` is `"s3"`: `prefix`, `namespaceIsolation`, `requireSignedManifests`, `manifestHmacSecretRef.*`, `allowedBuckets` (used as the S3 bucket allowlist), `chunkSizeMiB`, `httpTransports`, `tcpBufferMiB`, `uploadConcurrency`, `downloadConcurrency`, `maxCompressedInflightMiB`, and `liveChunkTailing`. `gcs.bucket`, `gcs.localBucket`, `gcs.bucketsByZone`, `gcs.bucketsByQueue`, `gcs.retiredBuckets`, and `gcs.protocol` are specific to Cloud Storage (Helm render fails closed if `bucketsByZone`, `bucketsByQueue`, or `retiredBuckets` is set with `storage.provider=s3`). For bucket choices, routing, and the required Cloud Storage IAM matrix across the `W / O / A` bucket sets (writable `W`: controller and agent `roles/storage.objectUser` + `roles/storage.bucketViewer`; retired owned `O \ W`: controller `roles/storage.objectUser` + `roles/storage.bucketViewer`, agent `roles/storage.objectViewer`; read-only peer `A \ O`: controller and agent `roles/storage.objectViewer`), see [How Hibernaut chooses buckets](./storage.md#required-cloud-storage-iam-by-bucket-set-w--o--a). For a complete S3 configuration, start from [`examples/s3-minio-values.yaml`](../examples/s3-minio-values.yaml).

| Helm Value | Type | Default | Env Var & Component | Description |
| :--- | :---: | :--- | :--- | :--- |
| `storage.provider` | `string` | `"gcs"` | `HIBERNAUT_STORAGE_PROVIDER` (Controller & Agent) | Object storage backend: `"gcs"` (Google Cloud Storage) or `"s3"` (AWS S3 / MinIO / S3-compatible). Setting `"s3"` automatically disables `GCP_REQUIRE_WORKLOAD_IDENTITY`, disables `CapacityAdvisor`, and skips GKE `ComputeClass` rendering unless `computeClasses.forceRender=true`. |
| `storage.s3.bucket` | `string` | `""` *(required when `storage.provider=s3`)* | `S3_BUCKET` (Controller & Agent) | Target S3 / S3-compatible bucket name. |
| `storage.s3.region` | `string` | `"us-east-1"` | `S3_REGION` (Controller & Agent) | AWS SigV4 signing region. |
| `storage.s3.endpoint` | `string` | `""` | `S3_ENDPOINT` (Controller & Agent) | Optional custom S3 endpoint URL (for example `"http://minio.minio.svc:9000"`). Hibernaut rejects link-local and cloud metadata addresses (`169.254.0.0/16`, `fe80::/10`, `metadata.google.internal`), loopback, unspecified, and multicast addresses, and URLs with embedded credentials, queries, or fragments. Plain `http://` requires `storage.s3.allowInsecureHTTP: true`. |
| `storage.s3.forcePathStyle` | `bool` | `false` | `S3_FORCE_PATH_STYLE` (Controller & Agent) | Use path-style URLs (`<endpoint>/<bucket>/<key>`) instead of virtual-hosted-style URLs (`<bucket>.<host>/<key>`). Set `true` for MinIO / Ceph RGW. |
| `storage.s3.allowInsecureHTTP` | `bool` | `false` | `S3_ALLOW_INSECURE_HTTP` (Controller & Agent) | Permit plaintext `http://` S3 endpoints (for example cluster-internal MinIO). |
| `storage.s3.credentialsSecretRef.name` | `string` | `""` *(required when `storage.provider=s3`)* | `secretKeyRef` on Controller & Agent only | Kubernetes `Secret` name in `hibernaut-system` containing S3 static credentials (never mounted into user workload Pods). |
| `storage.s3.credentialsSecretRef.accessKeyIdKey` | `string` | `"AWS_ACCESS_KEY_ID"` | `AWS_ACCESS_KEY_ID` (Controller & Agent) | Data key in `credentialsSecretRef.name` for the S3 access key ID. |
| `storage.s3.credentialsSecretRef.secretAccessKeyKey` | `string` | `"AWS_SECRET_ACCESS_KEY"` | `AWS_SECRET_ACCESS_KEY` (Controller & Agent) | Data key in `credentialsSecretRef.name` for the S3 secret access key. |
| `storage.s3.credentialsSecretRef.sessionTokenKey` | `string` | `""` | `AWS_SESSION_TOKEN` (Controller & Agent, optional) | Optional data key in `credentialsSecretRef.name` for a temporary session token. |
| `gcs.protocol` | `string` | `"auto"` | `GCS_PROTOCOL` (Controller & Agent) | Cloud Storage only. Wire protocol: `"auto"` uses the JSON API and switches to the XML API for Zonal Rapid Storage buckets, without the `storage.buckets.get` permission; `"json"` or `"xml"` force one API. For the Zonal Rapid quota, see [Size the Zonal Rapid quota](./storage.md#size-the-zonal-rapid-quota). |
| `gcs.bucket` | `string` | `""` *(required when `storage.provider=gcs` unless `gcs.localBucket` is set)* | `GCS_BUCKET` (Controller & Agent) | Cloud Storage only. Primary bucket for `WorkloadState` (`state.json`) and, when `gcs.localBucket` is empty, for snapshots. Use the same value on every MultiKueue worker. |
| `gcs.localBucket` | `string` | `""` | `GCS_LOCAL_BUCKET` (Controller & Agent) | Cloud Storage only. Optional bucket in the cluster's region. When set, new snapshots are uploaded here (unless a Pod sets `hibernaut.gke.io/use-local-bucket: "false"`), while `gcs.bucket` keeps the cross-cluster `WorkloadState`. |
| `gcs.allowedBuckets` | `list[string]` | `[]` | `GCS_ALLOWED_BUCKETS` / `S3_ALLOWED_BUCKETS` (Controller & Agent) | Additional allowlisted peer regional buckets readable during MultiKueue cross-region warm restore and orphan reference checks in both `gcs` (`GCS_ALLOWED_BUCKETS`) and `s3` (`S3_ALLOWED_BUCKETS`) provider modes (strictly read-only: zero uploads and zero delete attempts). |
| `gcs.bucketsByZone` | `map[string]string` | `{}` | `GCS_BUCKETS_BY_ZONE` (Controller & Agent, omitted when empty) | Cloud Storage only (opt-in). Optional map of single-region GCE zone keys (`^[a-z]+-[a-z]+[0-9]+-([a-z]|ai[0-9]+[a-z])$`, for example `us-central1-a` or `us-central1-ai1a`) to GCS bucket names for zone-local snapshot uploads. List only this cluster's zones; values belong to `W` and must be disjoint from `gcs.allowedBuckets` and `gcs.retiredBuckets`. |
| `gcs.bucketsByQueue` | `map[string]string` | `{}` | `GCS_BUCKETS_BY_QUEUE` (Controller & Agent, omitted when empty) | Cloud Storage only (Experimental, opt-in, new in `v0.2.2`). Optional map of Kueue `LocalQueue` name (`train-lq`) or namespace-qualified key (`team-a/train-lq`, lowercase RFC 1123 labels) to GCS bucket name for per-queue snapshot upload routing. Upload precedence is controller-stamped `upload-bucket`, then `queue` (preferring exact `namespace/queue` over bare `queue`), then `zone`, then `local`, then `bucket`. Values belong to `W` and must be disjoint from `gcs.allowedBuckets` and `gcs.retiredBuckets`. |
| `gcs.retiredBuckets` | `list[string]` | `[]` | `GCS_RETIRED_BUCKETS` (Controller & Agent, omitted when empty) | Cloud Storage only. Optional list of owned GCS buckets being drained (`O \ W`: excluded from new uploads, preserved for restores, swept by the decoupled orphan sweeper until 2 clean full passes emit `RetiredBucketDrained`). Must be disjoint from `W` (`gcs.bucket`, `gcs.localBucket`, `gcs.bucketsByZone`, `gcs.bucketsByQueue`) and from `gcs.allowedBuckets`. |
| `gcs.prefix` | `string` | `"hibernaut"` | `GCS_PREFIX` (Controller & Agent) | Root object key prefix inside the GCS bucket: cross-cluster `WorkloadState` pointers live at `gs://<bucket>/<prefix>/workloads/<namespace>__<key>/state.json`, while snapshot chunks and manifests live at `gs://<bucket>/<prefix>/ns/<namespace>/<4hex>-snap-.../` (when `namespaceIsolation: true`). |
| `gcs.namespaceIsolation` | `bool` | `true` | `GCS_NAMESPACE_ISOLATION` (Controller & Agent) | Partitions snapshot chunks and `gcs-index.json` under `<prefix>/ns/<namespace>/<4hex>-snap-...` (vs `<prefix>/<4hex>-snap-...` when `false`, while `WorkloadState` always uses `<prefix>/workloads/`). **Must remain `true` on shared clusters.** |
| `gcs.requireSignedManifests` | `bool` | `true` | `GCS_REQUIRE_SIGNED_MANIFESTS` (Controller & Agent) | Requires namespace-bound `HMAC-SHA256` verification on `gcs-index.json` (`SnapshotIndex`) and `state.json`. |
| `gcs.manifestHmacSecretRef.name` | `string` | `""` *(auto-uses `hibernaut-manifest-hmac` / `hibernaut-internal-auth`)* | `HIBERNAUT_MANIFEST_HMAC_SECRET_NAME` (Controller & Agent) | Optional Secret name in `hibernaut-system` holding a shared MultiKueue manifest HMAC key (reloaded live without restarts). |
| `gcs.manifestHmacSecretRef.key` | `string` | `"manifest-hmac-key"` | `HIBERNAUT_MANIFEST_HMAC_SECRET_KEY` / `HIBERNAUT_MANIFEST_HMAC_KEY` (Controller & Agent) | Primary signing/verification data key within `manifestHmacSecretRef.name`. |
| `gcs.manifestHmacSecretRef.previousKey` | `string` | `""` | `HIBERNAUT_MANIFEST_HMAC_PREVIOUS_KEY` / `HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY` (Controller & Agent) | Optional previous Secret key accepted during zero-downtime HMAC key rotation while `key` signs new manifests. |
| `gcs.chunkSizeMiB` | `int` | `64` | `GCS_CHUNK_SIZE_MIB` (**`hibernaut-agent` only**) | Target uncompressed chunk size in MiB for `pages-*.img` and `carriers/*.bin`. Set `0` to autotune by NIC link speed (`32 MiB` on `<= 50 Gbps`, `64 MiB` above `50 Gbps`). |
| `gcs.httpTransports` | `int` | `0` | `GCS_HTTP_TRANSPORTS` (Controller & Agent when `> 0`) | Override HTTP/1.1 connection pool shard count (`0` auto-scales on agent: `32` shards on `>= 1 TiB` RAM hosts, `16` below `1 TiB`). |
| `gcs.tcpBufferMiB` | `int` | `0` | `GCS_TCP_BUFFER_MIB` (Controller & Agent) | Socket buffer override in MiB (`0` keeps Linux kernel `tcp_rmem`/`tcp_wmem` autotuning up to `4-6 MiB`, avoiding `208 KiB` `wmem_max` clamping). |
| `gcs.uploadConcurrency` | `int` | `0` | `GCS_UPLOAD_CONCURRENCY` (**`hibernaut-agent` only** when `> 0`) | Parallel chunk upload workers. `0` autotunes by NIC speed, vCPUs, and RAM: 64 on 10 to 32 Gbps NICs, 96 at 32 Gbps or faster or on hosts with at least 256 GiB of RAM, and 352 to 384 on hosts with at least 1 TiB. Concurrent co-packed captures on a node share a node-wide upload worker semaphore by default (`HIBERNAUT_GCS_SHARED_UPLOAD_WORKERS`), sized to the host default or `gcs.uploadConcurrency` when set higher. |
| `gcs.downloadConcurrency` | `int` | `0` | `GCS_DOWNLOAD_CONCURRENCY` (**`hibernaut-agent` only** when `> 0`) | Parallel chunk download workers. `0` autotunes by NIC speed, vCPUs, and RAM: at least 64 on 10 to 32 Gbps NICs, 96 at 32 Gbps or faster, 128 on hosts with at least 256 GiB of RAM, and 224 to 256 on hosts with at least 1 TiB. |
| `gcs.maxCompressedInflightMiB` | `int` | `0` | `GCS_MAX_COMPRESSED_INFLIGHT_MIB` (**`hibernaut-agent` only** when `> 0`) | Optional node-wide cap on total in-flight `zstd`-compressed upload buffers in MiB (`0` uses host-RAM auto-scaled `compByteLimiter`; positive values narrow the shared node pool across all concurrent co-packed captures rather than multiplying per session, and never widen above `agent.nodeMemoryBudgetMiB`). |
| `gcs.liveChunkTailing` | `bool` | `true` | `HIBERNAUT_LIVE_CHUNK_TAILING` (**`hibernaut-agent` only**) | Enables `LiveTail` so scheduled replacement Pods stream already-uploaded chunks in parallel while the source node is still capturing. |

### 2.3 GKE Workload Identity Federation (`workloadIdentity.*` - `5` Keys)

| Helm Value | Type | Default | Env Var & Component | Description |
| :--- | :---: | :--- | :--- | :--- |
| `workloadIdentity.requireWorkloadIdentity` | `bool` | `true` | `GCP_REQUIRE_WORKLOAD_IDENTITY` (Controller & Agent) | Enforces keyless GKE Workload Identity Federation and fails closed instead of falling back to VM metadata tokens when `gcpServiceAccount` is unset. |
| `workloadIdentity.gcpServiceAccount` | `string` | `""` | `GCP_SERVICE_ACCOUNT` + `iam.gke.io/gcp-service-account` (Agent & default Controller) | Optional IAM Service Account email (`<name>@<project>.iam.gserviceaccount.com`). Leave `""` when binding `roles/storage.objectUser` and `roles/storage.bucketViewer` directly to `principal://.../sa/hibernaut-*-sa`. |
| `workloadIdentity.controllerGcpServiceAccount` | `string` | `""` | `GCP_SERVICE_ACCOUNT` + `iam.gke.io/gcp-service-account` (Controller) | Optional dedicated IAM Service Account for `hibernaut-controller` (falls back to `workloadIdentity.gcpServiceAccount` when `""`). |
| `workloadIdentity.workloadIdentityPool` | `string` | `""` | `GCP_WORKLOAD_IDENTITY_POOL` + `wi-ksa-token` volume (Controller & Agent) | Workload Identity Pool (`<project-id>.svc.id.goog`). Auto-detected from GCE metadata when `""`; setting explicitly is required for cross-project Fleet pools and mounts projected KSA token volumes. |
| `workloadIdentity.workloadIdentityProvider` | `string` | `""` | `GCP_WORKLOAD_IDENTITY_PROVIDER` (Controller & Agent) | Optional explicit STS Workload Identity Provider path for `hostNetwork` token exchange. |

### 2.4 Control Plane (`controller.*` - `26` Keys)

| Helm Value | Type | Default | Env Var / Manifest Target | Description |
| :--- | :---: | :--- | :--- | :--- |
| `controller.replicas` | `int` | `2` | `Deployment.spec.replicas` | Number of HA `hibernaut-controller` replicas (`Lease` leader election gates reconcile/GC while all replicas serve `/mutate-pods` and `/internal/agent-action`). When `controller.replicas >= 2`, `controller.yaml` sets `RollingUpdate` with `maxSurge: 0` and `maxUnavailable: 1` (aligned with `PodDisruptionBudget` `minAvailable: 1`) so `2 CPU` / `4 GiB` upgrades complete cleanly on 2-node 4-vCPU system pools without surge deadlock. |
| `controller.pdb.enabled` | `bool` | `true` | `PodDisruptionBudget` | Renders `PodDisruptionBudget/hibernaut-controller` when `controller.replicas > 1`. |
| `controller.pdb.minAvailable` | `int/str` | `1` | `PodDisruptionBudget.spec.minAvailable` | Minimum available controller pods preserved during voluntary node disruptions. |
| `controller.webhookName` | `string` | `"z-hibernaut-webhook"` | `WEBHOOK_NAME` & `MutatingWebhookConfiguration` | Name of the cluster-wide `MutatingWebhookConfiguration` patched with the self-signed TLS CA bundle. Prefixed with `"z-"` so Kubernetes invokes Hibernaut after `kueue-mutating-webhook-configuration` (`reinvocationPolicy: Never`), preserving identical Kueue `PodGroup` `role-hash` values across cold start and warm restore. |
| `controller.orphanSweepGraceSeconds` | `int` | `1800` | `HIBERNAUT_ORPHAN_SWEEP_GRACE` | Minimum object age in seconds (`30m` default) before unreferenced/partial snapshots in owned buckets are deleted by orphan sweep. |
| `controller.failedSnapshotTTLHours` | `number/string` | `24` | `HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS` (Controller & Agent) | Hours (`24` = `24h` default; accepts non-negative numbers such as `0.5` or `48`, non-negative Go durations such as `"2h"`, or `0` / `"0"` / `"0s"` to disable protection immediately) to protect failed warm-restore or `IncompatibleAcceleratorFallback` snapshots from orphan sweep and agent-side superseded snapshot GC for post-mortem triage. |
| `controller.maxFallbackSnapshots` | `int` | `1` | `HIBERNAUT_DEFAULT_MAX_FALLBACK_SNAPSHOTS` | Number of fallback snapshots retained in object storage after warm restore completes (`0` = prune restored snapshot once `Resumed` Pod is verified `Running` + `Ready` on a healthy node; `1` = retain `N-1` fallback as in `v0.1.1`). Overridable per Pod via `hibernaut.gke.io/max-fallback-snapshots`. |
| `controller.maxSnapshotAge` | `string` | `""` | `HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE` (Controller & Agent) | Optional maximum snapshot staleness age before restore (Go duration `>= 1m`, or `""`/`"0"` for unlimited). Enforced by both `hibernaut-controller` and `hibernaut-agent` (including rollback/fallback paths). Expired snapshots emit `Warning SnapshotExpired`, are deleted from owned buckets, and follow `fallback-policy` (`ColdRestart` vs `Fail`). Overridable per Pod via `hibernaut.gke.io/max-snapshot-age`. |
| `controller.suspendedPodRetentionSeconds` | `int` | `86400` | `HIBERNAUT_SUSPENDED_POD_RETENTION_SECONDS` | Retention grace period (`24h` default) protecting Kueue-evicted or suspended `KindPod` / `PodGroup` and scaled-to-zero single-replica `Deployment` `Hibernaut` CRs from the `60 s` missing-desired orphan GC while waiting for quota or scale-up. A CR whose matching Kueue `Workload` is still unfinished stays retained until that `Workload` finishes, and, when no `hibernaut.gke.io/orphan-grace-period` is set, the grace period is capped by `maxSnapshotAge` when shorter (unless `fallback-policy=Fail`). Overridable per Pod via `hibernaut.gke.io/orphan-grace-period`. |
| `controller.regionalEgressBudgetGbps` | `int` | `200` | `HIBERNAUT_REGIONAL_EGRESS_BUDGET_GBPS` | Regional egress bandwidth budget (Gbps) used by FIFO restore-wave admission control (`hibernaut-restore-slots`). Large full-node restores charge `controller.estimatedNodeRestoreGbps` (`80` Gbps default), small 1 to 7 GPU Pods charge `25` Gbps each, 0-GPU restores charge a `10` Gbps floor (scaling with snapshot size), and each node's aggregate lease charge is capped at `min(sum(node_leases), controller.estimatedNodeRestoreGbps)` so 8 co-packed 1-GPU restores on one node never claim `200` Gbps and starve sibling nodes. Raise this value to match higher Cloud Storage egress quotas (for example set `controller.regionalEgressBudgetGbps: 1000` for a `1 Tbps` GCS bucket quota). |
| `controller.estimatedNodeRestoreGbps` | `int` | `80` | `HIBERNAUT_ESTIMATED_NODE_RESTORE_GBPS` | Estimated per-node download demand (Gbps) charged against `regionalEgressBudgetGbps` per concurrent large restore, and upper per-node cap on aggregate restore leases across co-packed small Pods sharing a node. |
| `controller.defaultCrossClusterStockoutEvictAfter` | `string` | `"10m"` | `HIBERNAUT_DEFAULT_CROSS_CLUSTER_STOCKOUT_EVICT_AFTER` | Default `Unschedulable` stockout eviction timeout applied automatically to MultiKueue (`multikueue-origin`) or `cross-cluster: "true"` Kueue workloads (`"0"` disables; single-cluster Kueue workloads can opt into stockout eviction via explicit `hibernaut.gke.io/stockout-evict-after`). |
| `controller.multiKueueStockoutHold.enabled` | `bool` | `true` | `HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_ENABLED` + `rbac.yaml` | Enables temporary `LocalQueue` `stopPolicy=Hold` cooldown **strictly on MultiKueue / `cross-cluster` worker stockout eviction** (never touching single-cluster Kueue queues) **and** gates `update` RBAC on `kueue.x-k8s.io/localqueues`. |
| `controller.multiKueueStockoutHold.holdDuration` | `string` | `"45s"` | `HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_DURATION` | Base hold duration (`5s` to `60m`, validated at Helm render and clamped at controller startup) `LocalQueue` remains on `Hold` during MultiKueue stockout eviction. |
| `controller.multiKueueStockoutHold.maxHoldDuration` | `string` | `"15m"` | `HIBERNAUT_MULTIKUEUE_STOCKOUT_MAX_HOLD_DURATION` | Upper ceiling (`holdDuration` to `60m`) for geometric stockout hold backoff across repeated MultiKueue stockouts on the same `LocalQueue`. |
| `controller.multiKueueStockoutHold.backoffFactor` | `float` | `2.0` | `HIBERNAUT_MULTIKUEUE_STOCKOUT_BACKOFF_FACTOR` | Geometric multiplier (`>= 1.0`; `1.0` disables backoff for constant `holdDuration`) applied on repeated MultiKueue stockouts within `max(45m, 3*stockoutEvictAfter, 2*prevHold)`; resets when a MultiKueue Pod reaches `PodRunning`. |
| `controller.cuInterposeCarriersForAll` | `bool` | `true` | `HIBERNAUT_CUINTERPOSE_CARRIERS_FOR_ALL` | Injects `CuInterpose` sidecar VRAM carrier streaming (`CUINTERPOSE_CARRIERS_FOR_ALL=1`) onto all admitted GPU Pods. |
| `controller.allowedRuntimeClasses` | `list[string]` | `[]` | `HIBERNAUT_ALLOWED_RUNTIME_CLASSES` (Controller, GPU Agent, and CPU Agent; omitted when empty) | Optional list of additional `spec.runtimeClassName` values permitted alongside the default allowlist (unset, `""`, and exact `"runc"`; `"nvidia"` is excluded by default). The node agent still verifies containerd's `Runtime.Name == io.containerd.runc.v2` and fails closed on inspection errors for custom entries. |
| `controller.capacityAdvisor.enabled` | `bool` | `true` | `ENABLE_CAPACITY_ADVISOR` | Queries GCE Spot Capacity Advisor (`/compute/beta/.../advice/capacity`, `60s` cache) to inject preferred zone scheduling weights onto Spot GPU Pods. |
| `controller.extraEnv` | `list[EnvVar]` | `[]` | `hibernaut-controller` `env` | Validated Kubernetes `EnvVar` entries appended to `hibernaut-controller` (chart-managed and security-critical env names are blocked at render time; see [Section 3](#3-advanced-controller--agent-extraenv-runtime-knobs)). |
| `controller.nodeSelector` | `map[string]string` | `{}` | `Deployment.spec.template.spec.nodeSelector` | Optional `nodeSelector` for `hibernaut-controller` Pods (for example pinning to system CPU node pools). |
| `controller.tolerations` | `list[Toleration]` | `[]` | `Deployment.spec.template.spec.tolerations` | Optional `tolerations` for `hibernaut-controller` Pods. |
| `controller.resources.requests.cpu` | `string` | `"2"` | `hibernaut-controller` `resources.requests.cpu` | CPU request per controller replica (default 2 CPU for high-concurrency Kueue scale headroom). |
| `controller.resources.requests.memory` | `string` | `"4Gi"` | `hibernaut-controller` `resources.requests.memory` | Memory request per controller replica (default 4 GiB for high-concurrency Kueue scale headroom). |
| `controller.resources.limits.cpu` | `string` | `"2"` | `hibernaut-controller` `resources.limits.cpu` | CPU limit per controller replica (default 2 CPU). |
| `controller.resources.limits.memory` | `string` | `"4Gi"` | `hibernaut-controller` `resources.limits.memory` | Memory limit per controller replica (default 4 GiB). |

> [!NOTE]
> **Small-cluster controller sizing and rolling upgrades:** The default `controller.resources` (`2 CPU` / `4 GiB` requests and limits across `2` replicas) is sized for high-concurrency Kueue fleets. When `controller.replicas >= 2`, `controller.yaml` configures `RollingUpdate` with `maxSurge: 0` and `maxUnavailable: 1` so `2 CPU` / `4 GiB` upgrades succeed cleanly on 2-node 4-vCPU system pools without surge deadlock while keeping 1 HA replica serving. On small development or test clusters whose CPU/system node pool has fewer than `2` allocatable vCPUs or less than `4 GiB` allocatable RAM per node (for example `e2-medium` or `e2-standard-2` default pools), override the requests at install or upgrade time so both replicas schedule cleanly (for example `--set controller.resources.requests.cpu=250m --set controller.resources.requests.memory=512Mi`).

### 2.5 Node Agent (`agent.*` - `26` Keys)

| Helm Value | Type | Default | Env Var / Manifest Target | Description |
| :--- | :---: | :--- | :--- | :--- |
| `agent.gpuNodesOnly` | `bool` | `true` | GPU `DaemonSet` `nodeAffinity` (`cloud.google.com/gke-accelerator Exists` or `nvidia.com/gpu.present=true`); also gates `hibernaut-agent-cpu` | Scopes `hibernaut-agent` to GPU nodes and enables the companion `hibernaut-agent-cpu` DaemonSet (x86_64 CPU-only: `n2d`/`n4`/`c4d`/`n2`/`c4` Supported, `c3d`/`c3`/`e2`/`n4d`/`c2d`/`t2d` Experimental; 0 Pods until a CPU pool is labeled `hibernaut-enabled=true`). Keep `true`; setting `false` skips `hibernaut-agent-cpu` and omits `HIBERNAUT_CPU_AGENT_NODE_SELECTOR` (with a `NOTES.txt` warning) to avoid `hostNetwork` port 18443/2113 collisions. |
| `agent.nodeSelector` | `map[string]string` | `{}` | `DaemonSet.nodeSelector`, `HIBERNAUT_AGENT_NODE_SELECTOR`, `HIBERNAUT_CPU_AGENT_NODE_SELECTOR`, `ComputeClass.nodeLabels` | Scopes `hibernaut-agent` and opted-in GPU Pods to dedicated GPU pools (for example `{"hibernaut-enabled": "true"}`). For x86_64 CPU-only pools, `hibernaut-agent-cpu` AND-composes `merge(agent.nodeSelector, {"hibernaut-enabled": "true"})` (if `agent.nodeSelector` sets `hibernaut-enabled` to any value other than `"true"`, `hibernaut-agent-cpu` is skipped with a `NOTES.txt` warning). **Required on shared clusters with non-Hibernaut GPU pools**; avoid `gke.io`/`kubernetes.io`/`k8s.io`/`cloud.google.com` keys. |
| `agent.nvidiaDriverHostPath` | `string` | `"/home/kubernetes/bin/nvidia"` | `DaemonSet` volume `nvidia-install-dir-host` (`hostPath.path`, mounted `ro` at `/usr/local/nvidia`) | Host directory containing the NVIDIA driver installation (`lib64/libcuda.so.1` and `bin/nvidia-smi`). Defaults to GKE's path; override on Kubernetes distributions that install host drivers elsewhere (must be an absolute normalized path). |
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
| `agent.maxRestoreAttemptsPerSnapshot` | `int` | `2` | `HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT` | Bounded warm-restore attempts per snapshot (`N -> N-1 -> ColdRestart` or `Fail`; mid-restore Spot VM preemptions and healthy `v0.2.2+` agent `SIGTERM` rollouts do not burn attempts up to `restoreInterruptions <= 6`). |
| `agent.spotCaptureTimeoutSeconds` | `int` | `110` | `HIBERNAUT_SPOT_CAPTURE_TIMEOUT_SECONDS` | Upper Spot capture ceiling in seconds (`min(110s, nonCritGrace - 8s) = 107s` on `120s/5s` nodes). On DWS Flex-Start nodes when kubelet graceful node shutdown is disabled or unreadable, override the ACPI capture cap via `agent.extraEnv` with `HIBERNAUT_FLEX_ACPI_CAPTURE_TIMEOUT_SECONDS` (default `78`, clamped to `[10, 88]`). |
| `agent.restoreTimeoutSeconds` | `int` | `300` | `HIBERNAUT_RESTORE_TIMEOUT_SECONDS` | Base warm-restore timeout in seconds (`300s`), auto-scaled up to `1800s` for large/spilled snapshots unless `restoreTimeoutStrict=true`. |
| `agent.restoreTimeoutStrict` | `bool` | `false` | `HIBERNAUT_RESTORE_TIMEOUT_STRICT` | When `true`, disables size/spillover restore timeout auto-scaling and enforces `restoreTimeoutSeconds` strictly. |
| `agent.deferSourceKill` | `string` | `"commit"` | `HIBERNAUT_DEFER_SOURCE_KILL` | Controls CRIU page-server & source-process termination mode (`"commit"` default holds frozen source until GCS commit; `"workers_async"` opt-in). |
| `agent.pauseNvmlCollectors` | `string` | `"auto"` | `HIBERNAUT_PAUSE_NVML_COLLECTORS` | Pauses allowlisted host NVML telemetry collectors (`dcgm-exporter`, `nvidia-metrics-collector`, `gke-metrics-collector`) during CUDA lock/restore (`"auto"` = `A100-SXM4-80GB` only; `"always"`; `"off"`). |
| `agent.cudaCheckpointConcurrency` | `int` | `0` | `HIBERNAUT_CUDA_CHECKPOINT_CONCURRENCY` (when `> 0`) | Optional cap on concurrent per-rank `cuda-checkpoint` calls (`0` = all GPU ranks in parallel). |
| `agent.goMemLimitMiB` | `int` | `0` | `HIBERNAUT_GO_MEMLIMIT_MIB` (when `> 0`) | Override for the Go runtime soft memory limit (`GOMEMLIMIT`) in MiB. `0` auto-scales to `max(12288 MiB, 1.25 x transfer buffer budget)`, which is 62.5 GiB on hosts with at least 1 TiB of RAM. The chart sets no container memory limit, so `/checkpoints` tmpfs pages cannot OOM-kill the agent. For measured agent memory, see [`benchmarks.md`](./benchmarks.md#26-daemon-memory-and-file-descriptors). |
| `agent.nodeMemoryBudgetMiB` | `int` | `0` | `HIBERNAUT_NODE_MEMORY_BUDGET_MIB` (when `> 0`) | Override node-wide `gcsstore` raw + compressed transfer buffer pool in MiB (`0` auto-scales: `50 GiB` [`30 GiB` raw + `20 GiB` comp] on `>= 1 TiB` hosts, `9 GiB` on `>= 256 GiB`, `5 GiB` otherwise). |
| `agent.extraEnv` | `list[EnvVar]` | `[]` | `hibernaut-agent` `env` | Validated Kubernetes `EnvVar` entries appended to `hibernaut-agent` (chart-managed and security-critical env names are blocked at render time; see [Section 3](#3-advanced-controller--agent-extraenv-runtime-knobs)). |
| `agent.resources.requests.cpu` | `string` | `"250m"` | `hibernaut-agent` `resources.requests.cpu` | CPU request per GPU node agent Pod. |
| `agent.resources.requests.memory` | `string` | `"1Gi"` | `hibernaut-agent` `resources.requests.memory` | Memory request per GPU node agent Pod. There is intentionally no memory limit, because cgroup v2 charges `/checkpoints` tmpfs pages to the writer's cgroup; also exempt `hibernaut-system` from cluster-wide `LimitRange` default memory limits. Idle agents use 67 MiB to 144 MiB, and large captures use more; see [`benchmarks.md`](./benchmarks.md#26-daemon-memory-and-file-descriptors). |

### 2.6 Metrics, NetworkPolicy & RBAC / Admission Policies (`metrics.*`, `networkPolicy.*`, `rbac.*` - `12` Keys)

| Helm Value | Type | Default | Target Resource | Description |
| :--- | :---: | :--- | :--- | :--- |
| `metrics.enabled` | `bool` | `true` | Controller & Agent `METRICS_ADDR` + `Service` | Exposes Prometheus `/metrics` endpoints on controller and agent. |
| `metrics.controllerPort` | `int` | `2112` | `hibernaut-controller` `:2112/metrics` | Prometheus metrics TCP port on `hibernaut-controller` (`Deployment` & `Service`). |
| `metrics.agentPort` | `int` | `2113` | `hibernaut-agent` `127.0.0.1:2113/metrics` | Prometheus metrics TCP port on `hibernaut-agent`. |
| `metrics.bindAllInterfaces` | `bool` | `false` | `hibernaut-agent` `METRICS_ADDR` | Binds agent metrics on `:<agentPort>` instead of loopback `127.0.0.1:<agentPort>` on `hostNetwork` GPU nodes. |
| `metrics.podMonitoring.enabled` | `bool` | `false` | `monitoring.googleapis.com/v1` `PodMonitoring` | Renders Google Cloud Managed Service for Prometheus (GMP) `PodMonitoring` CRs (`hibernaut-controller-metrics`, `hibernaut-agent-metrics`, and `hibernaut-agent-cpu-metrics` when `hibernaut-agent-cpu` is enabled; also binds agent `:<agentPort>`). |
| `metrics.podMonitoring.interval` | `string` | `"30s"` | `PodMonitoring.spec.endpoints[].interval` | GMP scrape interval when `metrics.podMonitoring.enabled=true`. |
| `networkPolicy.enabled` | `bool` | `false` | `networking.k8s.io/v1` `NetworkPolicy` | Renders ingress `NetworkPolicy` restricting `hibernaut-controller` traffic to webhook (`8443`) and metrics (`2112`) ports. |
| `rbac.criticalPodsQuota.enabled` | `bool` | `true` | `ResourceQuota/hibernaut-critical-pods-quota` | Creates `system-node-critical` `ResourceQuota` in `hibernaut-system` required by GKE to admit `system-node-critical` pods outside `kube-system`. |
| `rbac.criticalPodsQuota.pods` | `int` | `10000` | `ResourceQuota.spec.hard.pods` | Maximum `system-node-critical` agent pods allowed in `hibernaut-system`. |
| `rbac.statusValidatingAdmissionPolicy.enabled` | `bool` | `true` | `ValidatingAdmissionPolicy/hibernaut-agent-node-scope-status` | Enforces node-fenced `hibernauts/status` updates via Kubernetes CEL `ValidatingAdmissionPolicy`. |
| `rbac.podValidatingAdmissionPolicy.enabled` | `bool` | `true` | `ValidatingAdmissionPolicy/hibernaut-pod-annotation-guard` | Blocks non-system users from spoofing or mutating internal `hibernaut.gke.io/*` or `nvidia.com/*` Pod metadata. |
| `rbac.specValidatingAdmissionPolicy.enabled` | `bool` | `true` | `ValidatingAdmissionPolicy/hibernaut-spec-guard` | Restricts `Hibernaut` CR `CREATE`, `Hibernaut.spec` mutations, and controller-owned `hibernaut.gke.io/*` / `kueue.x-k8s.io/*` annotation or label mutations exclusively to `hibernaut-controller-sa` (while allowing namespace editors to patch `hibernaut.gke.io/trigger-preemption=true` and `hibernaut.gke.io/purge-on-delete=true`). |

> [!NOTE]
> **Key controller and agent observability metrics:** In addition to capture/restore and API-client counters, `hibernaut-controller` (`:2112/metrics`) exports multi-bucket orphan sweep metrics (`hibernaut_orphan_sweep_duration_seconds{phase,bucket}`, `hibernaut_orphan_sweep_candidates_total{bucket,result}`, `hibernaut_orphan_sweep_full_passes_total{bucket}`, `hibernaut_orphan_sweep_skipped_total{reason}`, `hibernaut_owned_bucket_snapshots{bucket}`) and `hibernaut_cpu_startup_taint_removals_total` for opt-in CPU startup taint removal, plus the read-only `hibernaut_last_snapshot_age_seconds{namespace,name}` gauge (cardinality: one series per active non-terminal `Hibernaut` with a snapshot) reporting seconds elapsed since `status.lastSnapshotCreatedAt` for each active non-terminal `Hibernaut` resource holding a committed snapshot (series are removed automatically when a resource is deleted, enters `Completed`/`Failed`, has no snapshot, or when a controller replica steps down from leadership). `hibernaut-agent` and `hibernaut-agent-cpu` (`:2113/metrics`) also export `hibernaut_gce_live_migration_events_ignored_total{endpoint}` (GCE `MIGRATE_ON_HOST_MAINTENANCE` signals ignored without cordoning or capturing), `hibernaut_runtime_info_errors_total{outcome}` (containerd runtime inspection errors by bounded outcome: `fallback_allowlist`, `custom_fail_closed`, or `none`), and `hibernaut_runtime_name_refused_total{runtime}` (capture or restore operations refused because containerd `Runtime.Name` was not `io.containerd.runc.v2`).

### 2.7 Turnkey GKE Custom Compute Classes (`computeClasses.*` - `15` Keys)

| Helm Value | Type | Default | Target Resource | Description |
| :--- | :---: | :--- | :--- | :--- |
| `computeClasses.enabled` | `bool` | `true` | `cloud.google.com/v1` `ComputeClass` (`9` Spot classes) | Renders turnkey homogeneous `hibernaut-spot-*` `ComputeClass`es (`l4` [`g2-standard-12 -> g2-standard-16 -> g2-standard-8 -> 24 -> 48 -> 96`], `rtx-pro-6000`, `a100`, `a100-mega`, `a100-80gb`, `h100`, `h100-mega`, `h200`, `b200`) with bottom-up `1g -> 2g -> 4g -> 8g` shape ordering and `500 GiB` boot disks (`pd-balanced` on `L4` / `A100-40GB` / `A100-80GB`, `pd-ssd` on `H100`, and `hyperdisk-balanced` on `RTX PRO 6000` / `H100 Mega` / `H200` / `B200`). |
| `computeClasses.forceRender` | `bool` | `false` | `computeclass.yaml` & `rbac.yaml` | Forces rendering GKE `cloud.google.com/v1` `ComputeClass`es and `cloud.google.com` RBAC even when `storage.provider=s3` (skipped by default in S3 mode for non-GKE clusters). |
| `computeClasses.gvnic` | `bool` | `true` | `ComputeClass` `gvnic.enabled` | Enables Google Virtual NIC (`gVNIC`) on auto-created GPU node pools for `32-200+ Gbps` GCS throughput. |
| `computeClasses.bundledLocalSSD` | `bool` | `true` | `ComputeClass` `localSsdCount` (`A2 Ultra`, `A3`, `A4`) | Mounts zero-extra-quota bundled NVMe Local SSDs as kubelet ephemeral storage on `A2 Ultra`, `A3`, and `A4` shapes. |
| `computeClasses.optionalLocalSSD` | `bool` | `false` | `ComputeClass` `localSsdCount` (`G2`, `G4`, `A2`) | Mounts optional NVMe Local SSDs on `G2`, `G4`, and `A2 Standard/Mega` shapes (`false` by default so `0` LSSD quota never blocks Spot scale-up). |
| `computeClasses.driverVersion` | `string` | `"latest"` | `ComputeClass` `gpu.driverVersion` | GPU driver version (`"latest"` on `cos_containerd`; automatically normalized to `"default"` on `ubuntu_containerd` where GKE API rejects `LATEST`). |
| `computeClasses.flexStartFallback` | `bool` | `false` | `hibernaut-spot-*` priorities | Appends experimental DWS Flex-Start fallback priority rules after Spot priority rules in `hibernaut-spot-*` classes. |
| `computeClasses.flexStartClasses` | `bool` | `false` | `hibernaut-flex-start-*` `ComputeClass`es | Renders dedicated `hibernaut-flex-start-*` `ComputeClass` objects for pure DWS Flex-Start workloads (`Experimental`). |
| `computeClasses.flexStartRecycleLeadSeconds` | `int` | `3600` | Flex-Start `ComputeClass` priorities | Emits `flexStart.nodeRecycling.leadTimeSeconds` on opt-in `hibernaut-flex-start-*` and `flexStartFallback` priorities (integer `0` to `604800`; `0` omits the field; never emitted on Spot priorities). |
| `computeClasses.shutdownGracePeriodSeconds` | `int` | `120` | `kubeletConfig.shutdownGracePeriodSeconds` | Total kubelet `GracefulNodeShutdown` window in seconds (`120s` matching GCE's Spot preemption window). |
| `computeClasses.shutdownGracePeriodCriticalPodsSeconds` | `int` | `5` | `kubeletConfig.shutdownGracePeriodCriticalPodsSeconds` | Critical-pod shutdown slice (`5s`), giving workload `preStop` captures `115s` non-critical grace (`107s` effective capture budget). |
| `computeClasses.zones` | `list[string]` | `[]` | `location.zones` | Optional explicit zone allowlist (include only verified GPU-capable zones for the target SKU and align GKE `--autoprovisioning-locations` to the exact same zones; in custom multi-zone `ComputeClass`es, prefer separate single-zone `spec.priorities[]` entries for instant zone fallback). |
| `computeClasses.nodeLabels` | `map[string]string` | `{}` | `spec.nodePoolConfig.nodeLabels` | Additional node labels merged onto auto-created `ComputeClass` node pools alongside `agent.nodeSelector` (`nodeLabels` wins on collision). |
| `computeClasses.secondaryBootDisks` | `list[object]` | `[]` | `storage.secondaryBootDisks` + `imageStreaming` | Optional GKE Secondary Boot Disks (`{diskImageName, project, mode: CONTAINER_IMAGE_CACHE}`) accelerating cold Spot node container pulls. |
| `computeClasses.classOverrides` | `map[string]object` | `{}` | Per-class `ComputeClass` overrides | Per-`ComputeClass` overrides keyed by class name (for example `classOverrides.hibernaut-spot-h200.secondaryBootDisks`). |

### 2.8 Additional Optional Override Keys (`values.schema.json`)

The Helm chart includes [`deploy/charts/gke-hibernaut/values.schema.json`](../deploy/charts/gke-hibernaut/values.schema.json) to reject unknown key typos at `helm template`, `helm lint`, and `helm install`/`helm upgrade` time (Helm 3.16+ also supports `--skip-schema-validation` if an override escape hatch is needed). In addition to the 119 default leaf keys in `values.yaml`, the chart templates and schema accept the following optional override keys:

| Helm Value | Type | Default | Description |
| :--- | :---: | :--- | :--- |
| `nameOverride` | `string` | `""` (`Chart.Name`) | Overrides the chart name helper (`gke-hibernaut.name`) truncated to 63 characters. |
| `computeClasses.imageStreaming` | `bool` | Auto (`true` when `secondaryBootDisks` is set) | Explicitly enables or disables `spec.nodePoolConfig.imageStreaming.enabled` on rendered `ComputeClass` resources. |
| `computeClasses.overrides` | `map[string]object` | `{}` | Alias for `computeClasses.classOverrides` evaluated before `classOverrides` (supports `secondaryBootDisks`, `nodeLabels`, `gvnic`, `bundledLocalSSD`, `optionalLocalSSD`, `driverVersion`, and `flexStartFallback`). |
| `computeClasses.hibernaut-spot-*` | `object` | unset | Direct per-class override block keyed by Spot `ComputeClass` name (for example `computeClasses.hibernaut-spot-h200.gvnic: false`); evaluated with the same supported fields as `computeClasses.classOverrides`. |

---

## 3. Advanced Controller & Agent `extraEnv` Runtime Knobs

You can pass advanced tuning variables to the controller and the agent with `controller.extraEnv` and `agent.extraEnv` in `my-values.yaml`. At render time, the chart's `validateExtraEnv` check rejects:

- Entries without a name, and duplicate names (which Server-Side Apply rejects).
- Any variable that the chart already manages, such as `GCS_BUCKET`, `GCS_BUCKETS_BY_ZONE`, `GCS_BUCKETS_BY_QUEUE`, `GCS_RETIRED_BUCKETS`, `GCS_PROTOCOL`, `HIBERNAUT_STORAGE_PROVIDER`, `HIBERNAUT_ALLOWED_RUNTIME_CLASSES`, `HIBERNAUT_AGENT_NODE_SELECTOR`, `HIBERNAUT_CPU_AGENT_NODE_SELECTOR`, `HIBERNAUT_NODE_CLASS`, the `HIBERNAUT_DEFAULT_*` retention defaults, the HMAC key names, and the S3 credential variables.
- Reserved security, integrity, and path variables, such as `HIBERNAUT_REQUIRE_MANIFEST_HMAC`, `HIBERNAUT_CHUNK_SHA256`, `HIBERNAUT_USE_LOCAL_BUCKET`, `HIBERNAUT_CAPTURE_SPILLOVER_DIR`, `CRIU_LIBS_DIR`, `CUDA_CHECKPOINT_JOB_FILE`, `GOMEMLIMIT`, `GCS_CONCURRENCY`, `GCS_ENDPOINT`, `GCE_ACCESS_TOKEN`, `GCP_ALLOW_METADATA_FALLBACK`, `KUBE_API_SERVER_URL`, `KUBERNETES_SERVICE_HOST`, `KUBERNETES_SERVICE_PORT`, `CONTROLLER_SERVICE_URL`, `METRICS_BIND_ALL`, `SSL_CERT_FILE`, `SSL_CERT_DIR`, and `HIBERNAUT_ENABLE_TEST_FAULT_ANNOTATIONS`.
- Proxy overrides (`HTTPS_PROXY`, `HTTP_PROXY`, `NO_PROXY`, and their lowercase forms) and runtime or dynamic-linker overrides (`GODEBUG`, `PATH`, `LD_PRELOAD`, `LD_AUDIT`, `LD_LIBRARY_PATH`, and `GLIBC_TUNABLES`).

Use the first-class chart values instead, such as `agent.ephemeralStaging.mountPath`, `agent.goMemLimitMiB`, `gcs.uploadConcurrency`, and `gcs.downloadConcurrency`. The variables in the following tables are safe to set:

```yaml
controller:
  extraEnv:
    - name: HIBERNAUT_INCOMPATIBLE_ACCEL_PENDING_TIMEOUT
      value: "3m"
    # Leave HIBERNAUT_ORPHAN_SWEEP_TIMEOUT unset to use wave-computed multi-bucket sizing.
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
| `HIBERNAUT_INCOMPATIBLE_ACCEL_PENDING_TIMEOUT` | `3m` | Maximum duration a warm-restore replacement Pod carrying hard `NotIn` `status.incompatibleAccelerators` `nodeAffinity` (or, for 0-GPU CPU-only Pods, hard hostname `NotIn` affinity covering `status.incompatibleRestoreNodes`) may stay `Pending` (`Unschedulable`) before `hibernaut-controller` emits `Warning IncompatibleAcceleratorFallback` (or `Warning IncompatibleRestoreNodeUnschedulable` for CPU-only Pods) and transitions to `ColdRestart` (or `Failed` under `fallbackPolicy: Fail`). |
| `HIBERNAUT_INCOMPATIBLE_ACCEL_RETRY_MAX_RUNNING_AGE` | `10m` | Maximum `Running`/`Ready` age within which a delayed `pendingRecreateReason=IncompatibleAcceleratorFallback` disown-and-recreate retry will still replace a Pod that got bound concurrently during retry backoff. |
| `HIBERNAUT_ANTIAFFINITY_RELAX_AFTER` | `30s` | Duration after which `hibernaut-controller` relaxes transient failed-node `kubernetes.io/hostname` avoidance on an `Unschedulable` replacement Pod so 1-node or capacity-constrained pools can reschedule onto the sole available GPU host. |
| `HIBERNAUT_ORPHAN_SWEEP_TIMEOUT` | Unset (wave-computed) | Optional hard override disabling wave-computed multi-bucket cycle sizing for the dedicated leader-only decoupled orphan sweeper goroutine. When unset, the controller computes the outer cycle deadline from Phase 1 reference-scan waves (`ceil(|A| / 8) * 20 s`) plus Phase 2 owned-bucket list waves (`ceil(|O| / 4) * 25 s`) plus `10 s` (floored at `30 s`), so every owned bucket gets a full slice even across 13+ buckets without blocking `reconcileLoop`. Setting an explicit value (such as `"30s"`) overrides that formula and can starve sweeps on large bucket sets. |
| `HIBERNAUT_GC_MAX_RETRY_AGE` | `1h` | Maximum duration `hibernaut-controller` retains `hibernaut.gke.io/gcs-cleanup` with exponential backoff (`2s -> 5m` cap) on transient owned-bucket GCS delete errors before emitting `Warning GCSCleanupIncomplete` (listing exact `gs://` paths) and releasing the finalizer. |
| `HIBERNAUT_KUBE_QPS` / `HIBERNAUT_KUBE_BURST` | `100` / `200` | Reconciler `kube-apiserver` client-go rate limiter QPS and burst (`HIBERNAUT_WEBHOOK_KUBE_QPS` / `HIBERNAUT_WEBHOOK_KUBE_BURST` default to `150` / `300` on `/mutate-pods`). |

### 3.2 Agent `extraEnv` Knobs (`agent.extraEnv`)

| Environment Variable | Default | Description |
| :--- | :---: | :--- |
| `HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS` | `100` (`100 MiB/s`) | Assumed disk throughput (in `MiB/s`) used when sizing the dynamic warm-restore timeout `max(base, min(1800s, 90s + tmpfsGiB / 3.5 + spilledMiB / MBps))` for restore bytes expected to stage on node ephemeral storage (`agent.ephemeralStaging.mountPath`) instead of `/checkpoints` `tmpfs`. Raise for NVMe Local SSDs; lower for slower disks. |
| `HIBERNAUT_DOWNLOAD_MIN_MBPS` | unset (`0`) | Optional minimum GCS download rate floor (in `MiB/s`). When positive, adds an uncapped `TotalBytes / MBps + 15s` floor on top of the warm-restore download deadline. |
| `HIBERNAUT_MEMCG_PER_GPU_EVACUATION_GIB` | `192` (`192 GiB/GPU`) | Per-GPU upper ceiling (`maxBound = n * HIBERNAUT_MEMCG_PER_GPU_EVACUATION_GIB`) used when `agent.relaxMemcgOnEvacuate: true` temporarily raises container/pod-slice `cgroup v2` `memory.max` during terminal GPU evacuation (capped by live host `MemAvailable`). Live per-Pod VRAM is attributed via kubelet PodResources and cached before pausing NVML collectors; when live VRAM is unavailable, the static fallback uses `min(maxBound, pageAlign4K(T + max(4 GiB, headroom(n), T/4)))` where `T = n * min(HIBERNAUT_MEMCG_PER_GPU_EVACUATION_GIB, gpuMemoryTotal)`, keeping fallback elevation at least as large as the known-VRAM path at full GPU memory while honoring explicit overrides. Restore-side elevation is bounded directly from committed `SnapshotIndex` / `manifest.yaml` bytes plus bounce headroom. |
| `HIBERNAUT_QUIESCE_CATCHUP_R1_MS` .. `HIBERNAUT_QUIESCE_CATCHUP_R6_MS` | `60` / `120` / `180` / `240` / `300` / `650` (`ms`) | Per-sub-round catch-up ceilings during split multi-rank NCCL collective quiesce (reopening `CuInterpose` hooks selectively on lagging ranks while watching busy-rank collective drain for immediate early exit, with `100 ms`/`200 ms` split lock probes and attempt-scaled ceilings up to `800 ms`). |
| `HIBERNAUT_QUIESCE_RETRY_MIN_MS` / `HIBERNAUT_QUIESCE_RETRY_JITTER_MS` | `80` / `120` (`80-200 ms`) | Outer retry backoff window between `cuCheckpointProcessLock` quiesce attempts when an asynchronous CUDA stream reports `CUDA_ERROR_NOT_READY`. |
| `HIBERNAUT_GCS_SHARED_UPLOAD_WORKERS` | Enabled (host default upload concurrency, or higher explicit `gcs.uploadConcurrency`) | Bounds aggregate concurrent GCS upload I/O across all co-packed captures on a node using a shared node-wide semaphore (default ON when unset, `"true"`, `"yes"`, or `"on"`). Set a positive integer for an exact node-wide worker cap, or set `"0"`, `"false"`, `"no"`, or `"off"` (case-insensitive) to disable the shared semaphore. |
| `HIBERNAUT_KUBE_QPS` / `HIBERNAUT_KUBE_BURST` | `15` / `30` | Node-agent `kube-apiserver` client-go rate limiter QPS and burst. |
| `HIBERNAUT_FLEX_ACPI_CAPTURE_TIMEOUT_SECONDS` | `78` (clamped `10` to `88`) | Capture and `WorkloadState` persistence timeout cap (in seconds) on DWS Flex-Start nodes when kubelet graceful node shutdown (GNS) is disabled or unreadable (roughly 90 s ACPI window). |
| `HIBERNAUT_AGENT_PPROF` | Unset (off) | Set `"1"` temporarily to register Go `net/http/pprof` handlers strictly on loopback `127.0.0.1:18443/debug/pprof/` (never on `:2113`). See [`troubleshooting-and-uninstall.md`](./troubleshooting-and-uninstall.md). |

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
| `LOCAL_WORLD_SIZE` (also `NPROC_PER_NODE`, `OMPI_COMM_WORLD_LOCAL_SIZE`, `MPI_LOCALNRANKS`, `SLURM_LOCAL_TASKS`, `SLURM_NTASKS_PER_NODE`) | Not set (Hibernaut counts the active GPU processes) | Optional explicit number of local GPU processes, from 1 to 64. Usually leave it unset: on every capture and restore, Hibernaut counts the GPU processes that hold device memory, including under `mp.spawn`, single-node Ray, and custom `multiprocessing` launchers. When both values exist, Hibernaut uses the larger one and logs a warning if your value is lower, so never set it below the number of GPU processes. `CUINTERPOSE_SIDECAR_WINDOW_MIB` takes precedence for the bounce-buffer size. |
| `CUINTERPOSE_SIDECAR_WINDOW_MIB` | Auto (elastic `16..2048 MiB` by `peer_count` & net RAM headroom) | Explicit override (in `MiB`, minimum `64 MiB`) for per-process `CuInterpose` host bounce-buffer window size (`512 MiB` x `8` = `4 GiB` aggregate ceiling when net free RAM `<= 32 GiB`, clamping down to `16-256 MiB` in tight cgroups and scaling up to `2,048 MiB` x `8` = `16 GiB` when net host and cgroup headroom `>= 68 GiB`; set `CUINTERPOSE_SIDECAR_WINDOW_MIB=512` to enforce a `4 GiB` `8-GPU` bounce cap even on large-RAM hosts). |
| `CUINTERPOSE_SIDECAR_WRITE_THREADS` | `4` (clamped `1..8`) | Number of pre-spawned `cuinterpose-io*` worker threads per GPU process used for parallel NUMA-bound sidecar carrier writes (`write_parallel`) during `DtoH` evacuation (`0` `pthread_create` calls while threads are seized; `4` threads x `8` GPUs = `32` writer threads inside the workload container's CPU cgroup - capping an `8x L4` Pod to `limits.cpu: 16` adds `+2.80s` `DtoH` [`9.93s -> 12.73s`, `27.57s` total save], and setting `CUINTERPOSE_SIDECAR_WRITE_THREADS=1` + `CUINTERPOSE_SIDECAR_WRITE_MMAP=0` restores single-threaded writes on ultra-tight CPU cgroups). |
| `CUINTERPOSE_SIDECAR_WRITE_STRIPE_MIB` | `256` (`256 MiB`, clamped `16..256`) | Contiguous carrier write stripe size (in `MiB`, capped at `256 MiB` matching the per-rank cgroup/OOM safety reserve) per coordinator headroom reservation and monotonic `carrier.bin.wm` watermark commit (`256 MiB` = `4 x 64 MiB` GCS chunk-aligned sub-slices across `4` writer threads). |
| `CUINTERPOSE_SIDECAR_WRITE_MMAP` | `"1"` (enabled) | Enables the parallel `mmap` stripe copy fast path on the `/checkpoints` tmpfs, which pre-faults pages in 2 MiB chunks and avoids per-file write-lock contention. Hibernaut falls back to `pwrite64` automatically on other file systems, on kernels older than 5.14, or when tmpfs fills up. Set `"0"` to always use `pwrite64`, for example together with `CUINTERPOSE_SIDECAR_WRITE_THREADS=1` on very tight CPU limits. |
| `CUINTERPOSE_SIDECAR_READ_THREADS` | `4` (clamped `1..8`) | Number of pre-spawned `cuinterpose-io*` worker threads per GPU process used for parallel `pread64` (`read_parallel`) during `HtoD` sidecar carrier reload on restore. |
| `CUINTERPOSE_CARRIER_THROTTLE_TIMEOUT_SECS` | `90` (`90s`; `0` disables) | Maximum seconds `libcuinterpose_core.so` waits under live node `MemAvailable` or pod-cgroup `tmpfs` carrier staging backpressure before aborting capture cleanly rather than risking host OOM. |
| `CUINTERPOSE_CARRIER_THROTTLE_POLL_MS` | `10` (`10 ms`, clamped `1..250 ms`) | Poll interval in milliseconds while waiting for `/dev/shm`, host `MemAvailable`, or pod-cgroup headroom during `DtoH` carrier slice allocation. |
| `CUINTERPOSE_UPLOADER_RESERVE_MIB` | Auto-propagated from `compByteLimiter` (`1024` fallback) | Host RAM reserve (in `MiB`) subtracted by `libcuinterpose_core.so` for `gcsstore` upload/compression buffers when checking `tmpfs` carrier staging headroom (`hibernaut-agent` propagates `compByteLimiter` automatically via `cuinterpose-coordinator`). |
| `CUINTERPOSE_SIDECAR_DOUBLE_BUFFER` | `"1"` (enabled) | Enables NUMA-pinned ping-pong double buffering during `DtoH` sidecar VRAM carrier evacuation (`"0"` disables). |
| `RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER` | Ray default | Set `value: "0"` in Pod YAML (`env: [{name: RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER, value: "0"}]` or `export RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER=0` in shell) **from initial launch before `ray.init()`** for single-Pod `Ray` workloads so spawning new `@ray.remote` actors succeeds after a warm restore (without it, spawning a new actor after restore stalls). Applies to all workers in that Ray instance and binds Ray internal services and metrics/dashboard endpoints to `127.0.0.1` instead of Pod IP. Do not combine with `runtime_env` (fails capture with CRIU `Dump eventpoll` `-1 err:0`). |
| `NCCL_NVLS_ENABLE` | NCCL default | **Set `"0"` when combining CUDA Graphs (`torch.cuda.CUDAGraph` / `cuGraphInstantiate*`) with multi-GPU NCCL on `H100`, `H200`, or `B200` shapes** so NCCL does not allocate NVLS multicast (`cuMulticastCreate` / `cuMulticastBindMem`) buffers alongside CUDA Graphs (which fail closed to `ColdRestart`). |

---

## 5. Workload Pod Labels & Annotations Reference

Hibernaut reads the following keys. Set Pod keys in the workload's Pod template. When a Pod is created, Hibernaut keeps the `hibernaut.gke.io/*` annotations in the first table and strips all other `hibernaut.gke.io/*` annotations; on first-launch Pods, a user-supplied `hibernaut.gke.io/snapshot-bucket` is accepted only when it belongs to the cluster's writable bucket set `W` (and converted into controller-owned `hibernaut.gke.io/upload-bucket`).

### User-settable on Pods

| Key | Placement | Values and default | Behavior |
| :--- | :--- | :--- | :--- |
| `hibernaut.gke.io/enabled` | Pod label (required) | `"true"` | Opts the Pod in. The `z-hibernaut-webhook` object selector matches this label. |
| `hibernaut.gke.io/fallback-policy` | Pod annotation | `"ColdRestart"` (default) or `"Fail"` | What happens when a warm restore is not possible. `"ColdRestart"` starts the workload again from the beginning or from its own checkpoint; `"Fail"` suspends the workload (`FallbackFailHalted`) and rejects replacement Pods. |
| `hibernaut.gke.io/workload-key` | Pod annotation or label | `<key>`, or `<namespace>/<key>` only when the namespace equals the Pod's namespace | Stable identity for standalone Pods and Pods owned by custom resources. Keys that point to another namespace are rejected. See [`workloads.md`](./workloads.md#custom-controllers-and-standalone-pods). |
| `hibernaut.gke.io/replica-index` | Pod annotation or label | Up to 32 characters: letters, digits, and hyphens, without a leading or trailing hyphen (lowercased) | Replica discriminator for Kueue PodGroups and multi-replica custom workloads. Appended to the `Hibernaut` resource name. |
| `hibernaut.gke.io/independent-tasks` | Job or JobSet annotation, or Pod template annotation | `"true"` | Gives each index of an Indexed (`completionMode: Indexed`) Job or JobSet its own `Hibernaut` resource. `NonIndexed` multi-Pod Jobs are bypassed. |
| `hibernaut.gke.io/allow-statefulset` | Pod annotation or label | `"true"` | Opts StatefulSet Pods in (Experimental). Use `podManagementPolicy: Parallel`. |
| `hibernaut.gke.io/cross-cluster` | Pod annotation or label | `"true"` or `"false"` | Marks Kueue workloads for cross-cluster `WorkloadState` and the 10m default stockout eviction. Detected automatically when `kueue.x-k8s.io/multikueue-origin` is present. |
| `hibernaut.gke.io/stockout-evict-after` | Pod annotation | Go duration; `"10m"` by default on MultiKueue and `cross-cluster` workloads; `"0"` disables | How long a Kueue workload may stay unschedulable before Hibernaut evicts it. Workloads without Kueue emit `StockoutAnnotationIgnored`. |
| `hibernaut.gke.io/max-fallback-snapshots` | Pod annotation | `"0"` or `"1"` | Overrides `controller.maxFallbackSnapshots` for this workload. |
| `hibernaut.gke.io/max-snapshot-age` | Pod annotation | Go duration of at least `1m`, or `"0"`, `"off"`, `"disabled"`, or `"none"` | Overrides `controller.maxSnapshotAge`. The disable values turn the age limit off for this workload; invalid values and values below 1 minute are ignored. |
| `hibernaut.gke.io/orphan-grace-period` | Pod annotation | Go duration (default: `controller.suspendedPodRetentionSeconds`, 24h) | How long Hibernaut keeps the snapshot of an evicted or suspended Kueue Pod, PodGroup, or scaled-to-zero single-replica Deployment while it waits for a replacement Pod. |
| `hibernaut.gke.io/hibernate-on-scale-zero` | Deployment or Pod annotation | `"false"` to disable (default enabled) | Disables checkpoint capture when an eligible single-replica Deployment scales from 1 to 0, while keeping preemption capture active. |
| `hibernaut.gke.io/use-local-bucket` | Pod annotation | `"true"` or `"false"` (default: `true` when `gcs.localBucket` or `gcs.bucketsByZone` is set) | `"false"` bypasses `gcs.bucketsByZone[zone]` and `gcs.localBucket`, uploading this workload's snapshots to `gcs.bucket` (unless an explicit writable `upload-bucket` override or a matching `gcs.bucketsByQueue` entry is active; it does not bypass `gcs.bucketsByQueue`). |
| `hibernaut.gke.io/prestage-on-schedule` | Pod annotation | `"true"` or `"false"` (default: `agent.prestageOnSchedule`) | Starts the restore preflight and chunk download as soon as a replacement Pod is bound to a node. |
| `hibernaut.gke.io/live-chunk-tailing` | Pod annotation | `"true"` or `"false"` (default: `gcs.liveChunkTailing`) | Streams chunks to the replacement node while the source node is still uploading (LiveTail). |
| `hibernaut.gke.io/criu-auto-dedup` | Pod annotation | `"true"` or `"false"` (default: `agent.criuAutoDedup`) | Controls CRIU `--auto-dedup` page reclamation during restore. |
| `hibernaut.gke.io/cuinterpose-carriers-for-all` | Pod annotation | `"true"` or `"false"` (default: `controller.cuInterposeCarriersForAll`) | Controls CuInterpose GPU memory carrier streaming for this Pod. |
| `hibernaut.gke.io/relax-memcg-on-evacuate` | Pod annotation | `"true"` or `"false"` (default: `agent.relaxMemcgOnEvacuate`) | Controls the temporary cgroup v2 memory limit increase during capture and restore. |
| `hibernaut.gke.io/purge-on-delete` | Pod annotation, or the `Hibernaut` resource | `"true"` | Skips the failover checkpoint and removes saved state when you permanently delete a MultiKueue or `cross-cluster` workload. |

### Set on the `Hibernaut` resource

| Key | Values | Behavior |
| :--- | :--- | :--- |
| `hibernaut.gke.io/trigger-preemption` | `"true"` (literal) | Triggers an in-place capture without a node cordon (releasing GPUs before publishing `Migrating` status), followed by a warm restore. Hibernaut clears the annotation after the capture. Supported for `Job`, `JobSet`, `PyTorchJob`, and controllerless or custom-controller `restartPolicy: Never` Pods; see [`preemption.md`](./preemption.md#manual-checkpoint-trigger-for-custom-controllers) and [`examples/manual-trigger-rbac.yaml`](../examples/manual-trigger-rbac.yaml). |
| `hibernaut.gke.io/purge-on-delete` | `"true"` | Same as the Pod annotation. Set it on the worker's `Hibernaut` resource before you delete a MultiKueue workload on the manager. |

### Controller-managed (read-only)

| Key | Where | Meaning |
| :--- | :--- | :--- |
| `hibernaut.gke.io/bypassed` | Pod annotation | `"true"` when Hibernaut admitted the Pod unchanged and does not checkpoint it. See [Unsupported workloads and bypass](./workloads.md#unsupported-workloads-and-bypass). |
| `hibernaut.gke.io/snapshot-bucket` | Pod annotation | Bucket that holds the snapshot to restore (set by the controller on warm restores). On first-launch Pods, a user-supplied value in the writable bucket set `W` is promoted to controller-owned `hibernaut.gke.io/upload-bucket` and persisted in `Hibernaut.status.uploadBucketOverride`; non-writable values are stripped with a `SnapshotBucketNotWritable` warning. See [`storage.md`](./storage.md#how-hibernaut-chooses-buckets). |
| `hibernaut.gke.io/upload-bucket` | Pod annotation | Controller-stamped, VAP-locked writable upload bucket override propagated from first-launch `hibernaut.gke.io/snapshot-bucket` via `Hibernaut.status.uploadBucketOverride`. Takes highest precedence during agent upload bucket selection while the bucket remains in `W`. |
| `hibernaut.gke.io/restore-from` | Pod annotation | Snapshot that the replacement Pod restores from. |
| `hibernaut.gke.io/gcs-cleanup` | Finalizer on the `Hibernaut` resource | Makes sure Hibernaut deletes the resource's snapshots and `WorkloadState` before the resource goes away. |
| `hibernaut.gke.io/stockout-hold-until` | `LocalQueue` annotation | End of an active MultiKueue stockout hold on that queue. |

Other `hibernaut.gke.io/*` annotations, such as `hibernaut.gke.io/injected` and `hibernaut.gke.io/migration`, are internal. The `hibernaut-pod-annotation-guard` and `hibernaut-spec-guard` admission policies prevent users from setting them.
