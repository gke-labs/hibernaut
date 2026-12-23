# Run Hibernaut with MultiKueue

With [Kueue MultiKueue](https://kueue.sigs.k8s.io/docs/concepts/multikueue/), a manager cluster dispatches workloads to worker clusters in different regions. When you run Hibernaut on every worker, a workload that loses its Spot capacity in one region continues in another region from its last checkpoint instead of restarting. This guide shows how to set up the buckets, the workers, and the manager, and how to tune stockout behavior.

## How it works

1. The manager dispatches the Job to a worker cluster.
2. On the worker, Hibernaut writes snapshots to that worker's regional bucket (`gcs.localBucket`) and a small signed `state.json` pointer to the bucket that all workers share (`gcs.bucket`).
3. If a preempted workload cannot get capacity again within `controller.defaultCrossClusterStockoutEvictAfter` (10 minutes by default), Hibernaut evicts its Kueue `Workload`. Before the eviction, Hibernaut holds that worker's `LocalQueue` for 45 s, doubling on repeated stockouts up to 15 minutes, so the manager dispatches the workload to another worker instead of the same one.
4. The new worker reads the pointer from the shared bucket, reads the snapshot from the first worker's regional bucket, and warm-restores the workload.

The following diagram shows the data flow between two workers:

```mermaid
flowchart LR
  M["Manager cluster: Kueue MultiKueue"] -->|"dispatch"| A["Worker A, region 1"]
  M -->|"dispatch after stockout"| B["Worker B, region 2"]
  A -->|"snapshot chunks"| RA[("Regional bucket A")]
  A -->|"state.json pointer"| S[("Shared state bucket")]
  B -->|"read pointer"| S
  B -->|"read snapshot"| RA
```

## Before you begin

- Install Kueue 0.19.10 or later, or 0.20 or later, with the `kueue.x-k8s.io/v1beta2` API on the manager and on every worker.
- Install Hibernaut on every worker with the same image digest. Hibernaut runs where the workload Pods run, so the manager only needs Kueue.
- Keep GKE node patch versions aligned across workers. See [Keep node versions aligned](#keep-node-versions-aligned).
- On the manager, enable only the Kueue frameworks whose CRDs exist on every worker. If the manager enables `kubeflow.org/pytorchjob` and a worker lacks the PyTorchJob CRD, Kueue marks that worker inactive and stops dispatching to it.
- Run the commands from the root of a local clone of the repository (`git clone --branch v0.2.2 https://github.com/gke-labs/hibernaut.git`), with kubectl contexts for the manager and for each worker.

The commands in this guide use the following variables. Set the worker variables again for each worker:

```bash
export PROJECT_ID="<YOUR_GCP_PROJECT_ID>"
export PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')"
export WORKLOAD_NS="ml-spot"
export MANAGER_CONTEXT="<MANAGER_KUBECTL_CONTEXT>"
export SHARED_BUCKET="<YOUR_SHARED_STATE_BUCKET>"

# Per worker:
export WORKER_CONTEXT="<WORKER_KUBECTL_CONTEXT>"
export REGION="<WORKER_REGION>"
export SNAPSHOT_BUCKET="<YOUR_GCS_SNAPSHOT_BUCKET>"
```

## Plan buckets and access

Each worker uses three kinds of buckets. The following table shows the Helm value and the IAM role that the worker's `hibernaut-controller-sa` and `hibernaut-agent-sa` service accounts need on each:

| Bucket | Helm value | Purpose | Role for the worker |
| :--- | :--- | :--- | :--- |
| Shared state bucket | `gcs.bucket`, same value on every worker | Small `state.json` pointers under `hibernaut/workloads/` | `roles/storage.objectUser` + `roles/storage.bucketViewer` |
| This worker's regional bucket | `gcs.localBucket` | Snapshot chunks, in the same region as the worker's GPU nodes | `roles/storage.objectUser` + `roles/storage.bucketViewer` |
| Peer workers' regional buckets | `gcs.allowedBuckets` | Snapshots to restore after a move from another region | `roles/storage.objectViewer` |

All garbage collection paths (per-snapshot completion, N-1 retention, expiry, purge, ABI-skew prompt GC, and decoupled periodic orphan sweeps) delete objects strictly within a worker's own buckets `O` (`gcs.bucket`, `gcs.localBucket`, `gcs.bucketsByZone`, `gcs.bucketsByQueue`, and `gcs.retiredBuckets`). List only this cluster's zones in `gcs.bucketsByZone` (all keys must belong to a single GCE region, and `gcs.bucketsByZone` values, `gcs.bucketsByQueue` values, and `gcs.retiredBuckets` must all be disjoint from `gcs.allowedBuckets`, with `gcs.retiredBuckets` also disjoint from `W`). Peer buckets listed in `gcs.allowedBuckets` (`A \ O`) are strictly read-only: a worker never uploads to or issues delete calls against peer buckets, relying on each owning worker's orphan sweep and the 30-day lifecycle rule in [`deploy/gcs-lifecycle.json`](../deploy/gcs-lifecycle.json) to reclaim snapshots stored in that peer's buckets.

Workload Identity Federation treats a Kubernetes service account with the same namespace and name as one identity across all clusters in a project. When all workers run in one project, every worker therefore uses the same principals, so granting `roles/storage.objectUser` (and `roles/storage.bucketViewer`) on each regional bucket gives every worker IAM write access across all regional buckets (while Hibernaut still enforces strict owned-only uploads and deletions in software). To enforce IAM-level read-only isolation on peer buckets, run workers in separate projects and grant only `roles/storage.objectViewer` on peer buckets.

Include only MultiKueue peer buckets that share the same `gcs.manifestHmacSecretRef` HMAC key in `gcs.allowedBuckets`. Exclude standalone single-cluster buckets signed with a distinct HMAC key; otherwise periodic reference scans verify manifests fail-closed against the local key and emit repeated sweep warnings.

## Set up the workers

### Create the buckets and grant access

1. Create the shared state bucket once. It holds only small pointer files, so a multi-region location works well:

   ```bash
   gcloud storage buckets create "gs://${SHARED_BUCKET}" \
     --project="${PROJECT_ID}" \
     --location=US \
     --uniform-bucket-level-access
   gcloud storage buckets update "gs://${SHARED_BUCKET}" \
     --lifecycle-file=./deploy/gcs-lifecycle.json
   ```

2. For each worker, create a regional bucket in the worker's region:

   ```bash
   gcloud storage buckets create "gs://${SNAPSHOT_BUCKET}" \
     --project="${PROJECT_ID}" \
     --location="${REGION}" \
     --uniform-bucket-level-access
   gcloud storage buckets update "gs://${SNAPSHOT_BUCKET}" \
     --lifecycle-file=./deploy/gcs-lifecycle.json
   ```

3. Grant the Hibernaut service accounts access. In a single project, this loop covers every worker. Run the inner command for the shared bucket and for each regional bucket:

   ```bash
   for BUCKET in "${SHARED_BUCKET}" "<YOUR_GCS_SNAPSHOT_BUCKET_1>" "<YOUR_GCS_SNAPSHOT_BUCKET_2>"; do
     for KSA in hibernaut-controller-sa hibernaut-agent-sa; do
       for ROLE in roles/storage.objectUser roles/storage.bucketViewer; do
         gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" \
           --member="principal://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/subject/ns/hibernaut-system/sa/${KSA}" \
           --role="${ROLE}"
       done
     done
   done
   ```

### Create the shared HMAC Secret

Hibernaut signs snapshot manifests with an HMAC key. A single-cluster install creates its own key, but MultiKueue workers must verify each other's manifests, so they need one shared key.

1. Generate the key once and keep it in your secret manager:

   ```bash
   HMAC_KEY="$(openssl rand -hex 32)"
   ```

2. Create the Secret with the same key on every worker:

   ```bash
   kubectl --context="${WORKER_CONTEXT}" create namespace hibernaut-system \
     --dry-run=client -o yaml | kubectl --context="${WORKER_CONTEXT}" apply -f -
   kubectl --context="${WORKER_CONTEXT}" -n hibernaut-system create secret generic hibernaut-manifest-hmac \
     --from-literal=manifest-hmac-key="${HMAC_KEY}"
   ```

Hibernaut picks up changes to the Secret contents without restarts. During a key rotation, set `gcs.manifestHmacSecretRef.previousKey` to the Secret data key that holds the old key, so that snapshots signed with the old key still verify until they expire.

### Install Hibernaut on each worker

1. Copy [`examples/multikueue-worker-values.yaml`](../examples/multikueue-worker-values.yaml) to a file for each worker, such as `worker-1-values.yaml`, and fill in the shared bucket, the worker's regional bucket, and the peer buckets. Keep your image and Workload Identity settings in `my-values.yaml`, as in the [quickstart](./quickstart.md).
2. Install the chart on the worker:

   ```bash
   kubectl --context="${WORKER_CONTEXT}" apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
   helm --kube-context="${WORKER_CONTEXT}" upgrade --install gke-hibernaut ./deploy/charts/gke-hibernaut \
     --namespace hibernaut-system \
     -f my-values.yaml \
     -f worker-1-values.yaml
   ```

### Create the namespace and queues on each worker

MultiKueue creates the worker copy of a Job in the same namespace and `LocalQueue` as on the manager, so every worker needs both. The worker `ClusterQueue` has no admission check:

```bash
kubectl --context="${WORKER_CONTEXT}" create namespace "${WORKLOAD_NS}" --dry-run=client -o yaml \
  | kubectl --context="${WORKER_CONTEXT}" apply -f -
kubectl --context="${WORKER_CONTEXT}" label namespace "${WORKLOAD_NS}" \
  pod-security.kubernetes.io/enforce=baseline \
  pod-security.kubernetes.io/enforce-version=v1.33 \
  --overwrite

kubectl --context="${WORKER_CONTEXT}" apply -f - <<EOF
apiVersion: kueue.x-k8s.io/v1beta2
kind: ResourceFlavor
metadata:
  name: hibernaut-spot-l4-rf
spec:
  nodeLabels:
    cloud.google.com/compute-class: hibernaut-spot-l4
---
apiVersion: kueue.x-k8s.io/v1beta2
kind: ClusterQueue
metadata:
  name: cq-hibernaut-multikueue
spec:
  namespaceSelector: {}
  resourceGroups:
  - coveredResources: ["cpu", "memory", "nvidia.com/gpu"]
    flavors:
    - name: hibernaut-spot-l4-rf
      resources:
      - name: "cpu"
        nominalQuota: 128
      - name: "memory"
        nominalQuota: 512Gi
      - name: "nvidia.com/gpu"
        nominalQuota: 16
---
apiVersion: kueue.x-k8s.io/v1beta2
kind: LocalQueue
metadata:
  name: lq-hibernaut-mk
  namespace: ${WORKLOAD_NS}
spec:
  clusterQueue: cq-hibernaut-multikueue
EOF
```

## Set up the manager

1. For each worker, create a kubeconfig Secret in the `kueue-system` namespace of the manager. Build the kubeconfig from a long-lived credential, such as a `kubernetes.io/service-account-token` Secret for a worker service account with the minimal MultiKueue RBAC from the Kueue documentation. A token from `kubectl create token` expires after 1 hour by default; after that, the worker turns inactive and MultiKueue stops dispatching to it.

   ```bash
   kubectl --context="${MANAGER_CONTEXT}" -n kueue-system create secret generic worker-1-kubeconfig \
     --from-file=kubeconfig=./worker-1.kubeconfig
   ```

2. Create the namespace and the MultiKueue objects on the manager. This example registers two workers:

   ```bash
   kubectl --context="${MANAGER_CONTEXT}" create namespace "${WORKLOAD_NS}" --dry-run=client -o yaml \
     | kubectl --context="${MANAGER_CONTEXT}" apply -f -

   kubectl --context="${MANAGER_CONTEXT}" apply -f - <<EOF
   apiVersion: kueue.x-k8s.io/v1beta2
   kind: ResourceFlavor
   metadata:
     name: hibernaut-spot-l4-rf
   spec:
     nodeLabels:
       cloud.google.com/compute-class: hibernaut-spot-l4
   ---
   apiVersion: kueue.x-k8s.io/v1beta2
   kind: MultiKueueCluster
   metadata:
     name: worker-1
   spec:
     clusterSource:
       kubeConfig:
         locationType: Secret
         location: worker-1-kubeconfig
   ---
   apiVersion: kueue.x-k8s.io/v1beta2
   kind: MultiKueueCluster
   metadata:
     name: worker-2
   spec:
     clusterSource:
       kubeConfig:
         locationType: Secret
         location: worker-2-kubeconfig
   ---
   apiVersion: kueue.x-k8s.io/v1beta2
   kind: MultiKueueConfig
   metadata:
     name: hibernaut-multikueue-cfg
   spec:
     clusters:
     - worker-1
     - worker-2
   ---
   apiVersion: kueue.x-k8s.io/v1beta2
   kind: AdmissionCheck
   metadata:
     name: hibernaut-multikueue
   spec:
     controllerName: kueue.x-k8s.io/multikueue
     parameters:
       apiGroup: kueue.x-k8s.io
       kind: MultiKueueConfig
       name: hibernaut-multikueue-cfg
   ---
   apiVersion: kueue.x-k8s.io/v1beta2
   kind: ClusterQueue
   metadata:
     name: cq-hibernaut-multikueue
   spec:
     namespaceSelector: {}
     admissionChecksStrategy:
       admissionChecks:
       - name: hibernaut-multikueue
     resourceGroups:
     - coveredResources: ["cpu", "memory", "nvidia.com/gpu"]
       flavors:
       - name: hibernaut-spot-l4-rf
         resources:
         - name: "cpu"
           nominalQuota: 128
         - name: "memory"
           nominalQuota: 512Gi
         - name: "nvidia.com/gpu"
           nominalQuota: 16
   ---
   apiVersion: kueue.x-k8s.io/v1beta2
   kind: LocalQueue
   metadata:
     name: lq-hibernaut-mk
     namespace: ${WORKLOAD_NS}
   spec:
     clusterQueue: cq-hibernaut-multikueue
   EOF
   ```

3. Submit the example Job to the manager:

   ```bash
   kubectl --context="${MANAGER_CONTEXT}" apply -n "${WORKLOAD_NS}" -f ./examples/multikueue-spot-job.yaml
   ```

The example sets `hibernaut.gke.io/cross-cluster: "true"` and `hibernaut.gke.io/stockout-evict-after: "10m"` on the Job and its Pod template.

## Verify

1. Confirm that every worker is active on the manager. Each line ends with `True`:

   ```bash
   kubectl --context="${MANAGER_CONTEXT}" get multikueueclusters \
     -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.conditions[?(@.type=="Active")].status}{"\n"}{end}'
   ```

2. Find the worker that runs the Job. On that worker, the `Hibernaut` resource `multikueue-spot-trainer` exists:

   ```bash
   kubectl --context="${WORKER_CONTEXT}" get hibernauts -n "${WORKLOAD_NS}"
   ```

3. Trigger a [simulated preemption](./preemption.md#simulated-preemption-for-testing) on that worker. After the capture, the shared bucket holds a `state.json` pointer for the workload:

   ```bash
   gcloud storage ls -r "gs://${SHARED_BUCKET}/hibernaut/workloads/"
   ```

4. Confirm that no worker reports a missing shared bucket. The following command returns no events:

   ```bash
   kubectl --context="${WORKER_CONTEXT}" get events -A --field-selector reason=CrossClusterBucketUnset
   ```

## Tune stockout behavior

The following table lists the settings that control how fast a workload leaves a region without capacity:

| Setting | Default | Effect |
| :--- | :--- | :--- |
| `controller.defaultCrossClusterStockoutEvictAfter` | `10m` | How long a preempted MultiKueue or `cross-cluster` workload waits for capacity before Hibernaut evicts it. `"0"` turns off the automatic timeout. |
| `hibernaut.gke.io/stockout-evict-after` | Not set | Per-workload override. Single-cluster Kueue workloads can also set it. Plain Jobs without Kueue ignore it and emit `StockoutAnnotationIgnored`. |
| `controller.multiKueueStockoutHold.enabled` | `true` | Holds the worker's `LocalQueue` before the eviction, so the manager does not dispatch the workload straight back to the same region. Applies only to MultiKueue and `cross-cluster` workloads. |
| `controller.multiKueueStockoutHold.holdDuration` | `45s` | First hold. Accepted range: 5s to 60m. |
| `controller.multiKueueStockoutHold.backoffFactor` | `2.0` | Multiplies the hold for each repeated stockout on the same queue within `max(45m, 3 x the workload's stockout eviction timeout, 2 x previous hold)`. `1.0` keeps the hold constant. |
| `controller.multiKueueStockoutHold.maxHoldDuration` | `15m` | Upper limit for the growing hold, up to 60m. The streak resets when a MultiKueue Pod on that queue reaches `Running`. |

For fleets with three or more workers and long regional stockouts, increase `holdDuration` and `maxHoldDuration`. Use a separate `LocalQueue` for each GPU flavor on the workers, so that a hold for one flavor does not pause the others. Within a region, list each verified GPU zone as its own entry in custom ComputeClass priorities, and set the cluster `--autoprovisioning-locations` to the same zones, so that a single-zone stockout moves to a sibling zone before the cross-region timer runs out.

> [!NOTE]
> **Pin workload image digests and keep `hibernaut.gke.io/stockout-evict-after` at `5m` or higher:** Always pin MultiKueue workload container images by immutable digest (`@sha256:...`), and keep `hibernaut.gke.io/stockout-evict-after` (and `controller.defaultCrossClusterStockoutEvictAfter`, default `10m`) at `>= 5m`. If a mutable image tag drifts mid-run, Hibernaut's image-digest compatibility check refuses the warm restore on a replacement node that pulls the new digest. With a very short `stockout-evict-after` (for example `15s`, especially under `fallback-policy: "Fail"` when peer workers lack quota), stockout eviction can fire before retry exhaustion and bounce the workload across MultiKueue eviction cycles: re-hydrating from Cloud Storage `WorkloadState` resets `restoreAttempts` to `0`, and the `LocalQueue` hold backoff streak currently resets when the replacement Pod reaches `Running` before CRIU restore finishes.

Manual `HoldAndDrain` coordination is not yet automated across MultiKueue peers. To drain a worker on purpose, for example before maintenance, follow this exact order so the manager cannot dispatch a workload to a peer before its checkpoint finishes uploading:

1. Verify that no `Hibernaut` resources on the source worker are actively `Snapshotting` (`kubectl --context="${WORKER_CONTEXT}" get hibernauts -A` and wait for any in-flight capture to finish).
2. Set `stopPolicy: Hold` on the matching `LocalQueue` of every peer worker cluster (`kubectl --context="${PEER_CONTEXT}" patch localqueue -n "${WORKLOAD_NS}" <QUEUE> --type=merge -p '{"spec":{"stopPolicy":"Hold"}}'`).
3. Set `stopPolicy: HoldAndDrain` on the source worker's `LocalQueue` (`kubectl --context="${WORKER_CONTEXT}" patch localqueue -n "${WORKLOAD_NS}" <QUEUE> --type=merge -p '{"spec":{"stopPolicy":"HoldAndDrain"}}'`).
4. Wait until every drained `Hibernaut` resource on the source worker emits a `SnapshotSaved` event and transitions out of `Snapshotting` to `Migrating` or `Suspended`, then reset `stopPolicy: None` on the peer workers.

Otherwise the manager can dispatch the workload to a peer within seconds, before the checkpoint finishes uploading, causing a cold restart instead of a warm restore. Hibernaut never overrides a `stopPolicy` that you set.

## Keep node versions aligned

A warm restore needs the same Linux kernel and NVIDIA driver versions on the source and target nodes. GKE release channels roll out node patch versions region by region, so workers in different regions can run different versions for a while. When the versions differ, Hibernaut refuses the restore in a fast preflight check, without downloading snapshot data, and the workload falls back to a cold restart.

To keep cross-region restores warm, pin the same GKE node version on every worker, or coordinate maintenance windows and exclusions across the fleet. Upgrade Hibernaut on all workers together; see [Upgrade a MultiKueue fleet](./upgrading.md#upgrade-a-multikueue-fleet).

## Clean up

1. Mark the workload for permanent deletion on the worker that runs it. Without this annotation, MultiKueue's deletion of the worker copy looks like a move to another region, and Hibernaut takes a checkpoint for it:

   ```bash
   kubectl --context="${WORKER_CONTEXT}" annotate hibernaut -n "${WORKLOAD_NS}" multikueue-spot-trainer \
     hibernaut.gke.io/purge-on-delete="true" --overwrite
   ```

   You can also set `hibernaut.gke.io/purge-on-delete: "true"` on the workload before you delete it.

2. Delete the Job on the manager:

   ```bash
   kubectl --context="${MANAGER_CONTEXT}" delete -n "${WORKLOAD_NS}" -f ./examples/multikueue-spot-job.yaml
   ```

3. To remove the whole setup, delete the Kueue objects on the manager and the workers, uninstall Hibernaut from each worker by following the [uninstall runbook](./troubleshooting-and-uninstall.md#3-ordered-clean-uninstall-runbook), and delete the buckets.

## What's next

- [Checkpoint storage](./storage.md): bucket routing, retention, and Zonal Rapid Storage.
- [Upgrade Hibernaut](./upgrading.md): upgrade order for worker fleets.
- [Preemption scenarios](./preemption.md): single-cluster Spot and Kueue preemption.
