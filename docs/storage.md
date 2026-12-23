# Checkpoint storage

Hibernaut streams each checkpoint to object storage and reads it back on restore. This guide helps you choose a storage backend, set up Cloud Storage buckets including Zonal Rapid Storage, control how long snapshots are kept, understand how Hibernaut chooses buckets, and set up S3-compatible storage.

## Choose a backend

The following table compares the supported backends:

| Backend | Setting | Best for | Notes |
| :--- | :--- | :--- | :--- |
| Regional or multi-regional Cloud Storage bucket | `storage.provider: "gcs"` (default) | Most GKE installs | Create the bucket in the same region as your GPU nodes. |
| Cloud Storage Zonal Rapid Storage bucket | `storage.provider: "gcs"` with `gcs.protocol: "auto"` | Lowest latency, with GPU nodes in a single zone | 1 TiB default quota per zone; see [Size the Zonal Rapid quota](#size-the-zonal-rapid-quota). |
| S3-compatible object storage | `storage.provider: "s3"` | Clusters that cannot use Cloud Storage | Verified with in-cluster MinIO. Static credentials. No GCE metadata preemption signal. |

On GKE, use Cloud Storage. Hibernaut authenticates with Workload Identity Federation, so it needs no static keys, and it can read the GCE metadata preemption signal.

## Use a regional bucket

A regional bucket in the same region as your GPU nodes gives the highest streaming bandwidth without cross-region network charges. The [quickstart](./quickstart.md) creates one and grants `roles/storage.objectUser` and `roles/storage.bucketViewer` to the `hibernaut-controller-sa` and `hibernaut-agent-sa` service accounts (omitting `roles/storage.objectAdmin`'s object IAM-policy and retention-override permissions; `roles/storage.bucketViewer` lets startup read bucket metadata and location without a benign HTTP 403 and is currently in `BETA` stage in IAM, while `roles/storage.objectAdmin` remains compatible if already granted or required for retention/ACL administration). To restrict object access strictly to `gs://<bucket>/<prefix>/*` via IAM Conditions or use a minimal custom role, see [Narrowing Cloud Storage IAM](./security-model.md#12-narrowing-cloud-storage-iam-with-iam-conditions--optional-custom-role).

Attach the lifecycle rule in [`deploy/gcs-lifecycle.json`](../deploy/gcs-lifecycle.json) as a safety net. It deletes objects under the `hibernaut/` prefix that are older than 30 days, which covers snapshots that were left behind, for example after a cluster was deleted without an uninstall:

```bash
gcloud storage buckets update "gs://${SNAPSHOT_BUCKET}" \
  --lifecycle-file=./deploy/gcs-lifecycle.json
```

If you change `gcs.prefix`, update `matchesPrefix` in the lifecycle file to match. Keep datasets and model weights out of the `hibernaut/` prefix, because Hibernaut periodically scans it for orphaned snapshots. Use a separate bucket for them.

With the default `gcs.prefix: "hibernaut"` and `gcs.namespaceIsolation: true`, Hibernaut writes objects to these paths:

- Snapshots: `hibernaut/ns/<namespace>/<4hex>-snap-.../`, including the chunk objects, `manifest.yaml`, and the signed `gcs-index.json`.
- Workload state pointers: `hibernaut/workloads/<namespace>__<workload-key>/state.json`.

## Use a Zonal Rapid Storage bucket

Cloud Storage Rapid Storage keeps objects in one zone, close to the GPU nodes. Hibernaut detects zonal buckets and switches to the Cloud Storage XML API automatically when `gcs.protocol` is `"auto"`, which is the default. The detection does not need the `storage.buckets.get` permission.

### Before you begin

- Choose the zone that runs your GPU nodes. Rapid Storage is not available in every zone, and bucket creation fails in zones without it or without quota.
- Review the zonal quota rules in [Size the Zonal Rapid quota](#size-the-zonal-rapid-quota).
- Set the variables:

  ```bash
  export PROJECT_ID="<YOUR_GCP_PROJECT_ID>"
  export PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')"
  export REGION="us-central1"
  export ZONE="us-central1-a"
  export RAPID_BUCKET="<YOUR_ZONAL_RAPID_BUCKET>"
  ```

### Steps

1. Create the bucket in the GPU zone:

   ```bash
   gcloud storage buckets create "gs://${RAPID_BUCKET}" \
     --project="${PROJECT_ID}" \
     --location="${REGION}" \
     --placement="${ZONE}" \
     --default-storage-class=RAPID \
     --enable-hierarchical-namespace \
     --uniform-bucket-level-access
   ```

2. Grant the Hibernaut service accounts access. `roles/storage.objectUser` already includes all five `storage.folders.*` permissions (`create`, `delete`, `get`, `list`, `rename`) needed for hierarchical namespace (HNS) and Zonal Rapid buckets, so no separate `roles/storage.folderAdmin` or `roles/storage.objectAdmin` binding is required unless you also manage object IAM policies or retention (if you restrict access with a prefix-scoped IAM Condition, include `projects/_/buckets/${RAPID_BUCKET}/folders/` alongside `/objects/`):

   ```bash
   for KSA in hibernaut-controller-sa hibernaut-agent-sa; do
     for ROLE in roles/storage.objectUser roles/storage.bucketViewer; do
       gcloud storage buckets add-iam-policy-binding "gs://${RAPID_BUCKET}" \
         --member="principal://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/subject/ns/hibernaut-system/sa/${KSA}" \
         --role="${ROLE}"
     done
   done
   ```

3. Copy [`examples/gcs-zonal-rapid-values.yaml`](../examples/gcs-zonal-rapid-values.yaml), replace the bucket and zone placeholders, and apply it on top of your values file:

   ```bash
   helm upgrade --install gke-hibernaut ./deploy/charts/gke-hibernaut \
     --namespace hibernaut-system \
     -f my-values.yaml \
     -f gcs-zonal-rapid-values.yaml
   ```

   The overlay sets `computeClasses.zones` to the bucket zone, so that ComputeClasses create GPU nodes only in that zone. Set the cluster `--autoprovisioning-locations` to the same zone. The overlay also sets `controller.maxFallbackSnapshots: 0` to stay within the zonal quota.

### Verify

1. Run a workload and trigger a [simulated preemption](./preemption.md#simulated-preemption-for-testing).
2. Confirm that the `Hibernaut` resource reports `SnapshotSaved` and `RestoreSucceeded`, and that the snapshot objects exist in the zonal bucket:

   ```bash
   gcloud storage ls "gs://${RAPID_BUCKET}/hibernaut/ns/"
   ```

### Clean up

Delete your workloads with `--wait=true` first, so that Hibernaut removes its snapshots. Then delete the bucket if you no longer need it:

```bash
gcloud storage rm --recursive "gs://${RAPID_BUCKET}"
```

For measured save and restore times on Zonal Rapid Storage compared with regional buckets, see [`benchmarks.md`](./benchmarks.md).

### Size the Zonal Rapid quota

Zonal Rapid Storage has a default `rapid_zonal_bytes` quota of 1 TiB per zone. With the default `controller.maxFallbackSnapshots: 1`, each workload keeps its previous snapshot while it uploads the next one, so it briefly stores two snapshots. Use one of these options:

- Keep at least twice the total snapshot size of all concurrent workloads in the zone within the quota, or request a higher quota.
- Set `controller.maxFallbackSnapshots: 0`, or `hibernaut.gke.io/max-fallback-snapshots: "0"` on individual workloads, so that only one snapshot per workload is stored.

When an upload exceeds the quota, Cloud Storage returns HTTP 429. Hibernaut discards the partial snapshot and restores the previous committed snapshot, or cold-restarts the workload if there is none.

For a 30-day safety net, you can attach [`deploy/gcs-lifecycle.json`](../deploy/gcs-lifecycle.json) as for a regional bucket, after you confirm that Object Lifecycle Management is available for zonal buckets in your project.

## Control retention and expiry

Hibernaut deletes snapshots that it no longer needs. The following table shows the settings that change how long snapshots are kept:

| Goal | Setting | Effect |
| :--- | :--- | :--- |
| Keep a rollback copy after each restore (default) | `controller.maxFallbackSnapshots: 1` | Hibernaut keeps the restored snapshot as a fallback, so the workload can roll back to it if the next capture fails. |
| Minimize storage, for example on Zonal Rapid Storage | `controller.maxFallbackSnapshots: 0` | Hibernaut deletes the restored snapshot after the resumed workload is healthy. |
| Never restore stale state | `controller.maxSnapshotAge`, for example `"4h"` | Snapshots older than the limit are not restored. Hibernaut emits `SnapshotExpired`, deletes them from its own buckets, and applies the workload's `fallback-policy`. |
| Override a cluster default for one workload | `hibernaut.gke.io/max-fallback-snapshots` and `hibernaut.gke.io/max-snapshot-age` Pod annotations | The annotation takes precedence over the Helm value. |

`maxFallbackSnapshots` accepts only 0 or 1. `maxSnapshotAge` takes a Go duration of at least 1 minute. On a workload, `"0"`, `"off"`, `"disabled"`, or `"none"` turns off the age limit; Hibernaut ignores invalid values and values below 1 minute.

Snapshots of evicted or suspended Kueue Pods and PodGroups are kept for `controller.suspendedPodRetentionSeconds`, which is 24 hours by default. For details, see the [workload integration guide](./workloads.md#kueue-pod-and-podgroup).

## How Hibernaut chooses buckets

Hibernaut partitions configured Cloud Storage buckets into three nested sets (`W <= O <= A`):

- **Writable upload buckets (`W`)**: `gcs.bucket`, `gcs.localBucket`, the bucket values of `gcs.bucketsByZone`, and the bucket values of `gcs.bucketsByQueue`. Agents upload new snapshots strictly to buckets in `W`.
- **Owned GC and sweep buckets (`O`)**: `W` union `gcs.retiredBuckets`. All deletions (per-snapshot completion, N-1 retention, expiry, purge, ABI-skew prompt GC, and decoupled orphan sweeps) target buckets in `O` only.
- **Allowed restore source buckets (`A`)**: `O` union `(gcs.allowedBuckets \ O)`. Peer buckets in `A \ O` are strictly read-only: Hibernaut never uploads to or issues delete calls against peer buckets.

Hibernaut applies the following rules for each bucket operation:

- **Uploads**: Agents cache their node zone once at startup from the `topology.kubernetes.io/zone` Node label (falling back to GCE metadata `instance/zone`) and select the upload bucket in precedence order:
  1. Controller-stamped `hibernaut.gke.io/upload-bucket` (when in `W`).
  2. `gcs.bucketsByQueue` (matched by the workload's `kueue.x-k8s.io/queue-name` label/annotation, preferring exact `namespace/queue` over bare `queue`).
  3. `gcs.bucketsByZone[zone]` (unless the Pod sets `hibernaut.gke.io/use-local-bucket: "false"`).
  4. `gcs.localBucket` (unless `hibernaut.gke.io/use-local-bucket: "false"`).
  5. `gcs.bucket`.
- **Restores**: Hibernaut reads from the bucket recorded with the committed snapshot. That bucket must be in `A` (`O` or `gcs.allowedBuckets`).
- **Per-workload upload bucket override (`hibernaut.gke.io/snapshot-bucket`)**: On first-launch Pod admission, if the user supplies `hibernaut.gke.io/snapshot-bucket: <bucket>` and `<bucket>` is in `W`, the webhook stamps the controller-owned, VAP-locked `hibernaut.gke.io/upload-bucket: <bucket>` annotation and persists `Hibernaut.status.uploadBucketOverride` so replacement Pods inherit the override across migrations. If `<bucket>` is not in `W` (for example a read-only peer bucket or a retired bucket), the webhook strips it and emits a `SnapshotBucketNotWritable` warning.
- **Multi-zone storage routing (`gcs.bucketsByZone`, Supported, opt-in) and bucket retirement (`gcs.retiredBuckets`)**: Set `gcs.bucketsByZone` as a map of GCE zone keys (for example `"us-central1-a"` or AI zones such as `"us-central1-ai1a"`) to Cloud Storage bucket names to keep uploads zone-local across multi-zone clusters. List only this cluster's zones in `gcs.bucketsByZone` (all keys must belong to a single GCE region; list peer-region buckets in `gcs.allowedBuckets` instead). `values(gcs.bucketsByZone)`, `values(gcs.bucketsByQueue)`, and `gcs.retiredBuckets` must all be disjoint from `gcs.allowedBuckets`, and `gcs.retiredBuckets` must be disjoint from `W`. To retire a zonal bucket cleanly without disrupting in-flight restores, move it from `gcs.bucketsByZone` to `gcs.retiredBuckets`: new uploads stop immediately (`O \ W`), restores continue seamlessly (`O <= A`), and the decoupled orphan sweeper drains remaining objects, exporting `hibernaut_owned_bucket_snapshots{bucket}` and emitting a Normal `RetiredBucketDrained` event once 2 consecutive full sweep passes observe 0 references and 0 snapshot objects. `gcs.bucketsByZone` graduated to `Supported` (opt-in) in `v0.2.2` after completing a 7-day extended multi-zone run (168.05 h, 2 clusters sharing `gcs.bucket`, 3 `n2d-standard-8` Spot zones, 455/455 hops [152 intra-cluster, 303 MultiKueue; 250/250 before and 205/205 after a 2026-12-20 harness repin following 1 explained floating-tag restore refusal and ~3.4 h MultiKueue eviction loop; the repin cleared the stale snapshot and `WorkloadState` and re-created both test workloads from step 0 on a pinned digest], 0 Hibernaut cold restarts, 0 peer deletes, 0 writable-set violations, 3/3 sentinels intact, 20,173 full orphan-sweep cycles with 8 transient fail-closed peer-bucket timeout skips, 0 RBAC 403s). For the safe staged rollout and rollback procedure when enabling or removing `gcs.bucketsByZone` across live upgrades, see [From v0.2.0 to v0.2.1 in upgrading.md](./upgrading.md#from-v020-to-v021).
- **Per-queue storage routing (`gcs.bucketsByQueue`, Experimental, opt-in, new in `v0.2.2`)**: Values belong to `W` and must be disjoint from `gcs.allowedBuckets` and `gcs.retiredBuckets`. Removing a queue mapping requires moving its bucket to `gcs.retiredBuckets` first so existing snapshots remain in `A`/`O` while draining. MultiKueue peers must list source queue buckets in `gcs.allowedBuckets` and keep queue buckets region-co-located. Bare queue keys are selectable from any namespace, and `hibernaut.gke.io/use-local-bucket: "false"` does not opt out. For the two-step staged enable during upgrade, see [From v0.2.1 to v0.2.2 in upgrading.md](./upgrading.md#from-v021-to-v022).
- **Garbage collection**: A dedicated leader-only orphan sweeper goroutine scans `WorkloadState` references fail-closed in bounded parallel across all buckets in `A` (aborting all deletions for that cycle on any reference read error) and runs resumable paginated sweeps in parallel strictly over owned buckets `O`. Peer buckets in `gcs.allowedBuckets` (`A \ O`) receive zero delete attempts from any GC path (completion, N-1, expiry, purge, ABI-skew, or orphan sweep). List only buckets that share the same `gcs.manifestHmacSecretRef` HMAC key in `gcs.allowedBuckets` and exclude standalone clusters with distinct keys, because reference scans verify manifests fail-closed.

### Required Cloud Storage IAM by bucket set (`W / O / A`)

| Bucket set | Helm fields | `hibernaut-controller-sa` | `hibernaut-agent-sa` | Operations |
| :--- | :--- | :--- | :--- | :--- |
| Writable (`W`) | `gcs.bucket`, `gcs.localBucket`, `gcs.bucketsByZone` values, `gcs.bucketsByQueue` values | `roles/storage.objectUser` + `roles/storage.bucketViewer` | `roles/storage.objectUser` + `roles/storage.bucketViewer` | Upload new snapshots, restore, read bucket metadata/location, and delete (completion, N-1, expiry, purge, ABI-skew, orphan sweep); `objectUser` includes `storage.folders.*` for HNS/Rapid buckets |
| Retired owned (`O \ W`) | `gcs.retiredBuckets` | `roles/storage.objectUser` + `roles/storage.bucketViewer` | `roles/storage.objectViewer` | No new uploads; read-only restore; controller drains remaining objects until `RetiredBucketDrained` |
| Read-only peer (`A \ O`) | `gcs.allowedBuckets` (excluding `O`) | `roles/storage.objectViewer` | `roles/storage.objectViewer` | Strictly read-only restores and fail-closed `WorkloadState` reference scans; zero uploads or deletes |

`roles/storage.objectUser` omits the four object IAM-policy and retention permissions from `roles/storage.objectAdmin` (`storage.objects.getIamPolicy`, `storage.objects.setIamPolicy`, `storage.objects.setRetention`, `storage.objects.overrideUnlockedRetention`) while retaining all object, multipart-upload, managed-folder, and `storage.folders.*` permissions (verified on HNS buckets). `roles/storage.bucketViewer` (currently IAM `BETA`) grants `storage.buckets.get` so startup verifies bucket location without a benign HTTP 403 (`roles/storage.objectUser` alone still works, including `gcs.protocol: "auto"` Zonal Rapid detection, because `CheckBucketAccess` tolerates HTTP 403 on bucket metadata and falls back to object listing; `roles/storage.objectAdmin` also remains optional/compatible for existing installs or workflows requiring object ACL/retention or extra folder-admin operations).

Under `roles/storage.objectViewer`, best-effort agent-side superseded (N-2) and `maxSnapshotAge` deletes against retired buckets fail closed with HTTP 403 before any object is deleted, and `hibernaut-controller`'s orphan sweeper reclaims those snapshots asynchronously. Grant `hibernaut-agent-sa` `roles/storage.objectUser` on retired buckets until `RetiredBucketDrained` if you want immediate agent-side reclamation.

For the multi-cluster bucket layout, see [Run Hibernaut with MultiKueue](./multikueue.md#plan-buckets-and-access).

## Use S3-compatible storage

Hibernaut can store checkpoints in S3-compatible object storage (`storage.provider: "s3"`) instead of Cloud Storage, with no Google Cloud API or account dependency. S3 mode is verified end to end with in-cluster MinIO on GKE GPU nodes, plus AWS Signature Version 4 unit tests that cover the HTTP 501 fallback for conditional deletes. It is not yet benchmarked on AWS S3 or on non-GKE Kubernetes distributions. On GKE, prefer Cloud Storage, because S3 mode turns off the GCE metadata server preemption check.

### Before you begin (S3 mode)

- **Source:** Run the commands from the root of a clone of the release (`git clone --branch v0.2.2 https://github.com/gke-labs/hibernaut.git`).
- **GPU driver layout:** `hibernaut-agent` mounts the host NVIDIA driver (R570 or later; R580 or later on GKE) from `agent.nvidiaDriverHostPath` (default `/home/kubernetes/bin/nvidia`), expecting `lib64/libcuda.so.1` and `bin/nvidia-smi`, and workload containers must see the same driver at `/usr/local/nvidia`. Warm restore checks that the container's `libcuda.so.1` is the same file, by device and inode, as the host driver. Override `agent.nvidiaDriverHostPath` if your nodes install that driver layout elsewhere (for example `/opt/nvidia`). Driver layouts that place `libcuda.so.1` outside `lib64/libcuda.so.1` (such as NVIDIA GPU Operator under `/run/nvidia/driver/usr/lib/x86_64-linux-gnu`) are not supported (see [Known limitations](./known-issues.md#33-known-limitations)).
- **Nodes:** Linux nodes with `containerd` and `cgroup v2`. GPU nodes must carry the `nvidia.com/gpu.present=true` label (NVIDIA GPU Operator or Node Feature Discovery) or the `cloud.google.com/gke-accelerator` label (GKE).
- **Kubelet shutdown grace:** Set `shutdownGracePeriodSeconds: 120` and `shutdownGracePeriodCriticalPodsSeconds: 5` on GPU nodes. Whenever non-critical grace is below 100 s, Hibernaut sets `hibernaut_kubelet_grace_insufficient=1` and emits `KubeletShutdownGraceTooShort`, limiting the capture budget to `nonCriticalGrace - 8 s` (or `max(2 s, nonCriticalGrace - 2 s)` when non-critical grace is 30 s or less).
- **Storage and registry:** An S3 bucket, an access key with permission to read, write, list, and delete objects in it, and a container registry that your nodes can pull from.

### What changes in S3 mode

- **No Google Cloud calls:** Hibernaut makes no Google Cloud API, Workload Identity, or GCE metadata server (`169.254.169.254`) calls. Workload Identity enforcement and the Spot Capacity Advisor are off.
- **ComputeClasses skipped:** The chart skips the GKE ComputeClasses and their `cloud.google.com` RBAC rule unless you set `computeClasses.forceRender: true`, so schedule GPU workloads with your own node selectors.
- **Credentials:** Hibernaut reads static credentials from the Kubernetes Secret named in `storage.s3.credentialsSecretRef`. Only `hibernaut-controller` and `hibernaut-agent` mount it; workload Pods never receive it.
- **Endpoint safety:** Hibernaut refuses to send storage traffic to link-local, cloud metadata, loopback, unspecified, or multicast addresses. A plain `http://` endpoint requires `storage.s3.allowInsecureHTTP: true`; use it only for services inside the cluster.
- **Preemption signals:** Without the GCE metadata server, preemption detection relies on kubelet graceful node shutdown, the `DisruptionTarget` Pod condition, and, on non-GKE clusters, the `karpenter.sh/disrupted` taint. The 500 ms GCE metadata check is off, even on GKE nodes.
- **Shared settings:** These `gcs.*` values still apply: `prefix`, `namespaceIsolation`, `requireSignedManifests`, `manifestHmacSecretRef.*`, `allowedBuckets` (used as the S3 bucket allowlist), `chunkSizeMiB`, `httpTransports`, `tcpBufferMiB`, `uploadConcurrency`, `downloadConcurrency`, `maxCompressedInflightMiB`, and `liveChunkTailing`. `gcs.bucket`, `gcs.localBucket`, `gcs.bucketsByZone`, `gcs.bucketsByQueue`, `gcs.retiredBuckets`, and `gcs.protocol` are specific to Cloud Storage (Helm render and runtime startup fail closed if `gcs.bucketsByZone`, `gcs.bucketsByQueue`, or `gcs.retiredBuckets` is set with `storage.provider: "s3"`).

### Install with Helm (S3 mode)

1. **Build and push the runtime image** locally with Docker BuildKit (`linux/amd64` workstation with Docker 24 or later and GNU `make`), using your own registry path:

   ```bash
   export IMAGE_REPO="<YOUR_IMAGE_REPO>"
   make docker-build IMAGE_REPO="${IMAGE_REPO}"
   docker push "${IMAGE_REPO}:v0.2.2"
   ```

   `docker push` prints the image digest (`sha256:...`). You need it in step 3.

2. **Create the `hibernaut-system` namespace and the Secret that holds the S3 credentials:**

   ```bash
   kubectl create namespace hibernaut-system --dry-run=client -o yaml | kubectl apply -f -
   kubectl -n hibernaut-system create secret generic hibernaut-s3-creds \
     --from-literal=AWS_ACCESS_KEY_ID="<YOUR_ACCESS_KEY_ID>" \
     --from-literal=AWS_SECRET_ACCESS_KEY="<YOUR_SECRET_ACCESS_KEY>"
   ```

3. **Edit [`examples/s3-minio-values.yaml`](../examples/s3-minio-values.yaml):** set `image.repository`, `image.digest`, `storage.s3.bucket`, and `storage.s3.region`. For AWS S3, set `storage.s3.endpoint: ""`, `forcePathStyle: false`, and `allowInsecureHTTP: false`. For in-cluster MinIO, set `endpoint: "http://minio.minio.svc:9000"`, `forcePathStyle: true`, and `allowInsecureHTTP: true`. Then apply the CRD and install:

   ```bash
   kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
   helm upgrade --install gke-hibernaut ./deploy/charts/gke-hibernaut \
     --namespace hibernaut-system \
     -f examples/s3-minio-values.yaml
   ```

### Verify (S3 mode)

1. Wait for the controller and the agent to roll out:

   ```bash
   kubectl -n hibernaut-system rollout status deploy/hibernaut-controller
   kubectl -n hibernaut-system rollout status ds/hibernaut-agent
   ```

2. Create a workload namespace with Pod Security Admission `baseline` pinned to `v1.33`:

   ```bash
   export WORKLOAD_NS="ml-spot"
   kubectl create namespace "${WORKLOAD_NS}" --dry-run=client -o yaml | kubectl apply -f -
   kubectl label namespace "${WORKLOAD_NS}" \
     pod-security.kubernetes.io/enforce=baseline \
     pod-security.kubernetes.io/enforce-version=v1.33 \
     --overwrite
   ```

3. Run the cloud-neutral 1-GPU example (it requests `nvidia.com/gpu: "1"` with no GKE ComputeClass or cloud-specific selectors):

   ```bash
   kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/pytorch-generic-gpu-job.yaml
   kubectl get hibernauts -n "${WORKLOAD_NS}" -w
   ```

   If your GPU nodes need a custom node selector or tolerations, copy [`examples/workloads/pytorch-generic-gpu-job.yaml`](../examples/workloads/pytorch-generic-gpu-job.yaml) and add them before you apply it.

4. When `kubectl logs -n "${WORKLOAD_NS}" job/pytorch-generic-gpu` shows training steps, trigger a checkpoint:

   ```bash
   HB_NAME="$(kubectl get hibernauts -n "${WORKLOAD_NS}" -o jsonpath='{.items[0].metadata.name}')"
   kubectl annotate hibernaut -n "${WORKLOAD_NS}" "${HB_NAME}" \
     hibernaut.gke.io/trigger-preemption=true --overwrite
   ```

5. Check the result as described in [quickstart Section 4.3](./quickstart.md#43-expected-pass-signals): the `SnapshotSaved` and `RestoreSucceeded` events, the `Resumed` phase, and training steps that continue after the checkpoint. The snapshot objects are stored under the `hibernaut/` prefix in your bucket.

### Clean up (S3 mode)

Delete the example Job:

```bash
kubectl delete -n "${WORKLOAD_NS}" -f ./examples/workloads/pytorch-generic-gpu-job.yaml --wait=true
```

To remove Hibernaut, follow the [ordered uninstall runbook](./troubleshooting-and-uninstall.md#3-ordered-clean-uninstall-runbook), which also covers S3 object cleanup.

## Data protection and cost

Checkpoints contain the full memory of your training processes, including any secrets they hold. To encrypt snapshots with customer-managed keys, review retention windows, and understand storage and network costs, see [`security-model.md`](./security-model.md#5-data-handling-secrets-in-ramvram-spillover-cmek-retention--cost-drivers).

## What's next

- [Run Hibernaut with MultiKueue](./multikueue.md): shared, regional, and peer buckets across clusters.
- [Configuration reference](./configuration.md): every `gcs.*` and `storage.*` Helm value.
- [Benchmarks](./benchmarks.md): regional and Zonal Rapid Storage results.
