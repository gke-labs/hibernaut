# Checkpoint storage

Hibernaut streams each checkpoint to object storage and reads it back on restore. This guide helps you choose a storage backend, set up Cloud Storage buckets including Zonal Rapid Storage, control how long snapshots are kept, and understand how Hibernaut chooses buckets.

## Choose a backend

The following table compares the supported backends:

| Backend | Setting | Best for | Notes |
| :--- | :--- | :--- | :--- |
| Regional or multi-regional Cloud Storage bucket | `storage.provider: "gcs"` (default) | Most GKE installs | Create the bucket in the same region as your GPU nodes. |
| Cloud Storage Zonal Rapid Storage bucket | `storage.provider: "gcs"` with `gcs.protocol: "auto"` | Lowest latency, with GPU nodes in a single zone | 1 TiB default quota per zone; see [Size the Zonal Rapid quota](#size-the-zonal-rapid-quota). |
| S3-compatible object storage | `storage.provider: "s3"` | Clusters that cannot use Cloud Storage | Verified with in-cluster MinIO. Static credentials. No GCE metadata preemption signal. |

On GKE, use Cloud Storage. Hibernaut authenticates with Workload Identity Federation, so it needs no static keys, and it can read the GCE metadata preemption signal.

## Use a regional bucket

A regional bucket in the same region as your GPU nodes gives the highest streaming bandwidth without cross-region network charges. The [quickstart](./quickstart.md) creates one and grants `roles/storage.objectAdmin` to the `hibernaut-controller-sa` and `hibernaut-agent-sa` service accounts.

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

2. Grant the Hibernaut service accounts access:

   ```bash
   for KSA in hibernaut-controller-sa hibernaut-agent-sa; do
     gcloud storage buckets add-iam-policy-binding "gs://${RAPID_BUCKET}" \
       --member="principal://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/subject/ns/hibernaut-system/sa/${KSA}" \
       --role="roles/storage.objectAdmin"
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

Hibernaut uses the following rules for each bucket operation:

- **Uploads**: Hibernaut writes new snapshots to `gcs.localBucket` when it is set, unless the Pod sets `hibernaut.gke.io/use-local-bucket: "false"`. Otherwise, it writes to `gcs.bucket`.
- **Restores**: Hibernaut reads from the bucket recorded with the committed snapshot. That bucket must be `gcs.bucket`, `gcs.localBucket`, or listed in `gcs.allowedBuckets`.
- **The `hibernaut.gke.io/snapshot-bucket` annotation**: The controller manages this annotation to route restores. In this release, it does not select the upload bucket. If you set it, Hibernaut accepts only an allowed bucket and replaces the value on restore. Per-workload upload bucket selection is planned for a later release.
- **Garbage collection**: Hibernaut deletes objects only in `gcs.bucket` and `gcs.localBucket`. It never deletes from buckets that appear only in `gcs.allowedBuckets`.

For the multi-cluster bucket layout, see [Run Hibernaut with MultiKueue](./multikueue.md#plan-buckets-and-access).

## Use S3-compatible storage

Set `storage.provider: "s3"` to store checkpoints in an S3-compatible service. Start from [`examples/s3-minio-values.yaml`](../examples/s3-minio-values.yaml) and follow [quickstart section 9](./quickstart.md#9-alternative-setup-generic-kubernetes--s3--minio).

- **Credentials**: Hibernaut reads static credentials from the Kubernetes Secret named in `storage.s3.credentialsSecretRef`. Only `hibernaut-controller` and `hibernaut-agent` mount it; workload Pods never receive it.
- **No Google Cloud calls**: In S3 mode, Hibernaut makes no Google Cloud API, Workload Identity, or GCE metadata server calls. The chart skips the ComputeClasses, and the Spot Capacity Advisor is off.
- **Shared settings**: These `gcs.*` values also apply in S3 mode: `prefix`, `namespaceIsolation`, `requireSignedManifests`, `manifestHmacSecretRef.*`, `allowedBuckets` (used as the S3 bucket allowlist), `chunkSizeMiB`, `httpTransports`, `tcpBufferMiB`, `uploadConcurrency`, `downloadConcurrency`, `maxCompressedInflightMiB`, and `liveChunkTailing`. Only `gcs.bucket`, `gcs.localBucket`, and `gcs.protocol` are specific to Cloud Storage.
- **Endpoint safety**: Hibernaut refuses to send storage traffic to link-local, cloud metadata, loopback, unspecified, or multicast addresses. A plain `http://` endpoint requires `storage.s3.allowInsecureHTTP: true`; use it only for services inside the cluster.
- **Preemption signals**: Without the GCE metadata server, Spot detection relies on kubelet graceful node shutdown. On non-GKE clusters, Hibernaut also recognizes the `karpenter.sh/disrupted` taint.
- **GPU node layout**: `hibernaut-agent` mounts the host NVIDIA driver from `agent.nvidiaDriverHostPath` (default `/home/kubernetes/bin/nvidia`, expecting `lib64/libcuda.so.1` and `bin/nvidia-smi`) at `/usr/local/nvidia`, and expects workload containers to see the same driver at `/usr/local/nvidia`. Override `agent.nvidiaDriverHostPath` if your nodes install that layout elsewhere; layouts that place `libcuda.so.1` outside `lib64/libcuda.so.1` (such as NVIDIA GPU Operator under `/run/nvidia/driver/usr/lib/...`) are not supported in `v0.1.2`.
- **Verification scope**: S3 mode is verified end to end with in-cluster MinIO on GKE GPU nodes, plus AWS Signature Version 4 unit tests that cover the HTTP 501 fallback for conditional deletes. It is not yet benchmarked on AWS S3 or on non-GKE Kubernetes distributions.

## Data protection and cost

Checkpoints contain the full memory of your training processes, including any secrets they hold. To encrypt snapshots with customer-managed keys, review retention windows, and understand storage and network costs, see [`security-model.md`](./security-model.md#5-data-handling-secrets-in-ramvram-spillover-cmek-retention--cost-drivers).

## What's next

- [Run Hibernaut with MultiKueue](./multikueue.md): shared, regional, and peer buckets across clusters.
- [Configuration reference](./configuration.md): every `gcs.*` and `storage.*` Helm value.
- [Benchmarks](./benchmarks.md): regional and Zonal Rapid Storage results.
