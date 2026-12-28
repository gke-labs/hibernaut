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

- Install Kueue 0.19.10 or later, or 0.20 or later (verified on `v0.19.10` and `v0.20.11` with `v1beta2` served/stored and `v1beta1` unserved), with the `kueue.x-k8s.io/v1beta2` API on the manager and on every worker. For multi-node gangs, set `waitForPodsReady.timeout` above the 30-minute gang assembly timeout (for example `45m`).
- Install Hibernaut on every worker with the same image digest. Hibernaut runs where the workload Pods run, so the manager only needs Kueue.
- Keep GKE node patch versions aligned across workers. See [Keep node versions aligned](#keep-node-versions-aligned).
- On the manager, enable only the Kueue frameworks whose CRDs exist on every worker. If the manager enables `kubeflow.org/pytorchjob` and a worker lacks the PyTorchJob CRD, Kueue marks that worker inactive and stops dispatching to it.
- Run the commands from the root of a local clone of the repository (`git clone --branch v0.3.0 https://github.com/gke-labs/hibernaut.git`), with kubectl contexts for the manager and for each worker.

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
| Shared state bucket | `gcs.bucket`, same value on every worker | Small `state.json` pointers under `hibernaut/workloads/` (and `hibernaut/gangs/` when `multiNode.enabled=true`) | `roles/storage.objectUser` + `roles/storage.bucketViewer` |
| This worker's regional bucket | `gcs.localBucket` | Snapshot chunks, in the same region as the worker's GPU nodes | `roles/storage.objectUser` + `roles/storage.bucketViewer` |
| Peer workers' regional buckets | `gcs.allowedBuckets` | Snapshots to restore after a move from another region | `roles/storage.objectViewer` |

All garbage collection paths (per-snapshot completion, N-1 retention, expiry, purge, ABI-skew prompt GC, and decoupled periodic orphan sweeps) delete objects strictly within a worker's own buckets `O` (`gcs.bucket`, `gcs.localBucket`, `gcs.bucketsByZone`, `gcs.bucketsByQueue`, and `gcs.retiredBuckets`). List only this cluster's zones in `gcs.bucketsByZone` (all keys must belong to a single GCE region, and `gcs.bucketsByZone` values, `gcs.bucketsByQueue` values, and `gcs.retiredBuckets` must all be disjoint from `gcs.allowedBuckets`, with `gcs.retiredBuckets` also disjoint from `W`). Peer buckets listed in `gcs.allowedBuckets` (`A \ O`) are strictly read-only: a worker never uploads to or issues delete calls against peer buckets, relying on each owning worker's orphan sweep and the 30-day lifecycle rule in [`deploy/gcs-lifecycle.json`](../deploy/gcs-lifecycle.json) to reclaim snapshots stored in that peer's buckets. When `multiNode.enabled=true`, every worker also scans `<prefix>/gangs/` across all buckets in `A` fail-closed before deleting any owned snapshot (and prunes expired `24 h` gang tombstones strictly in `O`, with `0` mutations on `A \ O`).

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

## Cross-cluster multi-node failover (Experimental)

When `multiNode.enabled: true` is set on every worker (plus `multiNode.ray.enabled: true` for KubeRay), opted-in multi-node gangs continue across MultiKueue worker clusters with zero overlapping running intervals (verified on 4-node A100 DDP, 4-node CPU Gloo, KubeRay + MultiKueue, and 2-node L4 GPU on legacy `netd`; see [benchmarks](./benchmarks.md#v030-verification-results) and [multi-node guide](./multi-node.md)):

- **Matching worker configuration:** Set the same `gcs.bucket`, shared HMAC Secret, Hibernaut image digest, and `multiNode.vipCIDR` (default `"198.18.0.0/24"`) on every participating worker, and list every peer's regional/zonal/queue snapshot buckets in `gcs.allowedBuckets`.
- **Signed gang manifest:** After a full-gang (`M2`) cut commits all `N` member snapshots, the source worker writes an HMAC-SHA256-signed `GangState` manifest (`schemaVersion: 1`, domain `hibernaut/gang-state/v1\n`) to `gs://<SHARED_BUCKET>/<prefix>/gangs/<safeKey>/state.json`. Unclaimed manifests have a `max(24 h, controller.maxSnapshotAge)` TTL (`24 h` by default), and completed/tombstoned manifests are retained for `24 h` before leader-only pruning in owned buckets `O`. Once an unclaimed manifest passes `max(24 h, controller.maxSnapshotAge)`, automatic warm-restore eligibility ends (`ColdRestart` starts from step 0, while `Fail` halts if the member `Hibernaut` resource retains a recorded snapshot); raising `controller.maxSnapshotAge` extends that window, at the trade-off of also enforcing that staleness cap and expiring older snapshots cluster-wide (including single-node workloads, unless overridden per Pod with `hibernaut.gke.io/max-snapshot-age`).
- **CAS claim lease and pre-Open release:** Each worker identifies itself by the UID of its `hibernaut-gang-state-0` ConfigMap and acquires a `claimed` lease via compare-and-swap (`30m` TTL, renewed every `10m`). If the worker hits a stockout, suspension, or deletion before opening traffic, it releases the claim so another worker can take over immediately. If a second worker encounters a live foreign claim or a manifest read error, admission returns a retryable HTTP `503` instead of starting cold.
- **Irrevocable `opening` fence:** Before issuing `Open` to resume the restored gang, the claiming worker writes an irrevocable `opening` CAS fence. Under `hibernaut.gke.io/fallback-policy: "Fail"`, another worker enforces strict mutual exclusion even after the `30m` lease expires. Under `"ColdRestart"`, once the `30m` lease expires, a new worker emits `Warning GangOpeningFenceExpired` and starts cold. Set `fallback-policy: "Fail"` whenever you require strict mutual exclusion across partitioned clusters.
- **Aborted cuts and `GangHydrationSkipped` (`Fail` vs. `ColdRestart`):** When `GangState` hydration is skipped (`Warning GangHydrationSkipped`, for example on a `vipCIDR`, gang size, member count, or `specFingerprint` mismatch, an expired unclaimed manifest, or a stale/incomplete manifest) or when gang admission refuses a member's snapshot or aborts an active cut, `hibernaut.gke.io/fallback-policy: "ColdRestart"` (default) starts the replacement Pod cold from step 0. Under `fallback-policy: "Fail"`, whenever the member `Hibernaut` resource still holds a recorded snapshot that gang admission clears (or when an active cut is aborted, or the required gang snapshot is exhausted or locally incompatible), Hibernaut marks the `Hibernaut` resource `Failed`, preserves `lastSnapshotID` and `previousSnapshotID` without queuing snapshot deletions or newly marking the snapshot slot exhausted, emits `Warning FallbackFailHalted`, and rejects admission with HTTP `403`. Fresh first launches, `specFingerprint`-drift runs, and recreated MultiKueue workloads whose member `Hibernaut` resource has no recorded snapshot still start cold cleanly under `Fail`. For a non-Kueue cross-cluster gang halted under `Fail`, deleting and recreating the workload alone does not recover because `WorkloadState` still names the snapshot; set `hibernaut.gke.io/fallback-policy: "ColdRestart"` or use a new `hibernaut.gke.io/workload-key`.

## Cross-cluster single-replica Deployment continuation

Starting in `v0.3.0`, single-replica `apps/v1` `Deployment` workloads (`replicas == 1`, `Recreate` or `maxSurge: 0`, with `hibernaut.gke.io/cross-cluster: "true"` or MultiKueue) can warm-restore across clusters (Experimental) using `WorkloadState` v2:

- **`hmacV2` format and rolling-upgrade compatibility:** `WorkloadState` v2 keeps all v1 fields and `hmacSha256` byte-identical (so `v0.2.2` readers continue to verify v1 pointers during rolling upgrades) and appends an optional `ext` block (`v: 2`, `templateHashV2`, `resetEpoch`, and up to 2 snapshot-attempt slots `[newest, previous]`) signed by `hmacV2` (domain `hibernaut/workload-state/v2\n`). When both `ext` and `hmacV2` are absent, `v0.3.0` applies legacy `v0.2.2` semantics (`restoreAttempts = 0`, Deployment starts cold). Partial fields, an invalid `hmacV2`, or `ext.v != 2` are rejected fail-closed.
- **Portable `TemplateHashV2`:** Because Kubernetes `pod-template-hash` can drift across clusters, `v0.3.0` computes a portable `th2-<40hex>` hash (`hibernaut.gke.io/template-hash-v2` and `ext.templateHashV2`). A target worker hydrates a `Deployment` only when `hmacV2` verifies, the source phase is `Suspended` or `Migrating`, and `TemplateHashV2` matches. Template drift starts cleanly in `ColdRestart`.
- **Upgrade all writers together:** Upgrade every MultiKueue worker to `v0.3.0` before relying on cross-cluster `Deployment` warm restore or cross-cluster persisted restore-attempt caps, because a `v0.2.2` writer omits `ext` and `hmacV2`.

## Tune stockout behavior

The following table lists the settings that control how fast a workload leaves a region without capacity:

| Setting | Default | Effect |
| :--- | :--- | :--- |
| `controller.defaultCrossClusterStockoutEvictAfter` | `10m` | How long a preempted MultiKueue or `cross-cluster` workload waits for capacity before Hibernaut evicts it. `"0"` turns off the automatic timeout. |
| `hibernaut.gke.io/stockout-evict-after` | Not set | Per-workload override. Single-cluster Kueue workloads can also set it. Plain Jobs without Kueue ignore it and emit `StockoutAnnotationIgnored`. |
| `controller.multiKueueStockoutHold.enabled` | `true` | Holds the worker's `LocalQueue` before the eviction, so the manager does not dispatch the workload straight back to the same region. Applies only to MultiKueue and `cross-cluster` workloads. |
| `controller.multiKueueStockoutHold.holdDuration` | `45s` | First hold. Accepted range: 5s to 60m. |
| `controller.multiKueueStockoutHold.backoffFactor` | `2.0` | Multiplies the hold for each repeated stockout on the same queue within `max(45m, 3 x the workload's stockout eviction timeout, 2 x previous hold)`. `1.0` keeps the hold constant. |
| `controller.multiKueueStockoutHold.maxHoldDuration` | `15m` | Upper limit for the growing hold, up to 60m. The streak resets only on a durable `Resumed` warm restore (not on `PodRunning` or cold start). |

For fleets with three or more workers and long regional stockouts, increase `holdDuration` and `maxHoldDuration`. Use a separate `LocalQueue` for each GPU flavor on the workers, so that a hold for one flavor does not pause the others. Within a region, list each verified GPU zone as its own entry in custom ComputeClass priorities, and set the cluster `--autoprovisioning-locations` to the same zones, so that a single-zone stockout moves to a sibling zone before the cross-region timer runs out.

> [!NOTE]
> **Retry-loop hardening, pinned image digests, and `stockout-evict-after >= 5m`:** Always pin MultiKueue workload container images by immutable digest (`@sha256:...`), and keep `hibernaut.gke.io/stockout-evict-after` (and `controller.defaultCrossClusterStockoutEvictAfter`, default `10m`) at `>= 5m`. If a mutable image tag drifts mid-run, Hibernaut's image-digest compatibility check refuses the warm restore on a replacement node that pulls the new digest. Starting in `v0.3.0`, two guards prevent indefinite eviction bounce loops when all MultiKueue writers run `v0.3.0`:
> - **`Resumed`-only backoff reset:** The `LocalQueue` stockout hold backoff streak resets only when a warm restore reaches durable `Resumed` (`hibernaut.gke.io/restored: "true"`, matching CR UID, Pod UID, and snapshot ID, and all `N` members `Open` for multi-node gangs). Plain `PodRunning` (before CRIU restore completes) and cold starts never reset the streak.
> - **Persisted restore-attempt cap (`WorkloadState` v2 `hmacV2`):** Hibernaut persists bounded restore-attempt counters across `WorkloadState` re-hydration (up to 2 slots, `[newest, previous]`): the local cap is `agent.maxRestoreAttemptsPerSnapshot` (`2` by default), the global cross-cluster cap is `6` attempts per snapshot, and up to `6` exempt interruptions are allowed globally (the 7th and later charge attempts). Cluster-local ABI, `CuInterpose`, or runtime skew does not globally exhaust a snapshot (so a compatible peer can still restore it), whereas reaching the attempt cap or hitting a `securityFingerprint` mismatch does. Under `hibernaut.gke.io/fallback-policy: "Fail"`, an exhausted snapshot hydrates as `Failed`, emits `Warning FallbackFailHalted`, denies replacement Pod admission, deactivates the worker Kueue `Workload` (`spec.active=false`), suspends the parent Job, and preserves both the snapshot and `WorkloadState` for inspection. During a mixed `v0.2.2`/`v0.3.0` rollout, a `v0.2.2` writer omits `hmacV2`, so full cross-cluster cap reliability requires `v0.3.0` on all writers.

Manual `HoldAndDrain` coordination is not yet automated across MultiKueue peers. To drain a worker on purpose, for example before maintenance, follow this exact order so the manager cannot dispatch a workload to a peer before its checkpoint finishes uploading:

1. Run the source, namespace, and peer-ownership preflight before patching any queue:
   - Verify that no `Hibernaut` resources on the source worker are actively `Snapshotting` (`kubectl --context="${WORKER_CONTEXT}" get hibernauts -A` and wait for any in-flight capture to finish).
   - Enumerate every target namespace to cover: for a `LocalQueue`, list the matching namespace (and every namespace sharing the same queue mapping); for a `ClusterQueue`, enumerate every namespace with a `LocalQueue` backed by that `ClusterQueue` on the source and on every peer worker cluster.
   - For each matching peer `LocalQueue` (and each peer `ClusterQueue` when draining a `ClusterQueue`), inspect and record `metadata.uid`, `metadata.resourceVersion`, original `spec.stopPolicy`, `metadata.annotations["hibernaut.gke.io/stockout-hold-until"]`, and `metadata.annotations["hibernaut.gke.io/stockout-prev-stop-policy"]`.
   - Classify each peer queue's ownership. Leave queues already at `HoldAndDrain` untouched (never downgrade `HoldAndDrain`), and leave operator-owned `Hold` queues (where `hibernaut.gke.io/stockout-hold-until` is absent) untouched. If ownership is ambiguous (for example, `hibernaut.gke.io/stockout-hold-until` is set while `spec.stopPolicy` is not `Hold`, is malformed, or `hibernaut.gke.io/stockout-prev-stop-policy` is set without `hibernaut.gke.io/stockout-hold-until`), fail closed and resolve it before draining.
2. Place or take over `stopPolicy: Hold` on every remaining matching peer queue using a `resourceVersion`-conditional merge patch (on a `409 Conflict`, re-read and re-classify the queue before retrying; fail closed on ambiguous ownership):
   - For an unheld peer `LocalQueue` (or `ClusterQueue`, omitting `-n` and using `clusterqueue`):
     `kubectl --context="${PEER_CONTEXT}" patch localqueue -n "${WORKLOAD_NS}" <QUEUE> --type=merge -p '{"metadata":{"resourceVersion":"<RV>"},"spec":{"stopPolicy":"Hold"}}'`
   - For a peer queue with an active Hibernaut stockout `Hold` (`spec.stopPolicy == "Hold"` with `hibernaut.gke.io/stockout-hold-until` set), take over the hold in one `resourceVersion`-conditional merge patch that keeps `Hold` and clears both stockout-hold annotations so Hibernaut's expiry sweep does not reopen the peer mid-drain:
     `kubectl --context="${PEER_CONTEXT}" patch localqueue -n "${WORKLOAD_NS}" <QUEUE> --type=merge -p '{"metadata":{"resourceVersion":"<RV>","annotations":{"hibernaut.gke.io/stockout-hold-until":null,"hibernaut.gke.io/stockout-prev-stop-policy":null}},"spec":{"stopPolicy":"Hold"}}'`
   - Before moving to step 3, re-read every peer queue and verify that `spec.stopPolicy` is `Hold` and `hibernaut.gke.io/stockout-hold-until` is absent on all held peers (and that any untouched `HoldAndDrain` peer remains `HoldAndDrain`).
3. Set `stopPolicy: HoldAndDrain` on the source worker's `LocalQueue` (`kubectl --context="${WORKER_CONTEXT}" patch localqueue -n "${WORKLOAD_NS}" <QUEUE> --type=merge -p '{"spec":{"stopPolicy":"HoldAndDrain"}}'`), or on the source `ClusterQueue` when draining a `ClusterQueue`.
4. Wait until every drained `Hibernaut` resource on the source worker (across every namespace enumerated in step 1) emits a `SnapshotSaved` event and transitions out of `Snapshotting` to `Migrating` or `Suspended`, then verify both checks before releasing any peer:
   - Confirm that every drained source Pod has exited, that no `WorkloadStateSyncFailed` event was emitted, and that the shared `WorkloadState` pointer in Cloud Storage matches the new snapshot ID and bucket (although `v0.3.0` persists `WorkloadState` before emitting `SnapshotSaved`, do not rely on `SnapshotSaved` alone).
   - For multi-node gangs, wait for the cross-cluster gang manifest (`gs://${SHARED_BUCKET}/<prefix>/gangs/<safeKey>/state.json`) to flush with the new generation and confirm its claim is released (not `claimed` or `opening` by the source worker) before releasing peer queues.
5. Restore only the peer queues placed or taken over by this drain (leave pre-existing `HoldAndDrain` and operator-owned `Hold` queues untouched). For each such queue, re-read it and verify that `metadata.uid` still matches the UID recorded in step 1, `spec.stopPolicy` is still `Hold`, and `hibernaut.gke.io/stockout-hold-until` is still absent; skip and investigate on any mismatch. Restore the queue with a `resourceVersion`-conditional merge patch to the recorded `hibernaut.gke.io/stockout-prev-stop-policy` for taken-over stockout holds (defaulting to `None` when unset), or to the recorded original `stopPolicy` for newly placed holds (defaulting to `None`). You do not need to wait out the old stockout timer; if a peer is still stocked out, Hibernaut re-applies a new stockout hold on the next eviction.

Otherwise the manager can dispatch the workload to a peer within seconds, before the checkpoint finishes uploading, causing a cold restart instead of a warm restore. Hibernaut never overrides a `stopPolicy` that you set once `hibernaut.gke.io/stockout-hold-until` is absent or cleared.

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

- [Multi-node gang checkpoint and restore](./multi-node.md): opt-in multi-node architecture, hold policy, and KubeRay.
- [Checkpoint storage](./storage.md): bucket routing, retention, and Zonal Rapid Storage.
- [Upgrade Hibernaut](./upgrading.md): upgrade order for worker fleets.
- [Preemption scenarios](./preemption.md): single-cluster Spot and Kueue preemption.
