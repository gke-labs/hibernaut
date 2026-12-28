# Upgrade Hibernaut

This runbook upgrades an existing Hibernaut installation in place with Helm, verifies the result, and rolls back if needed. Use it for every version upgrade.

## Before you begin

- Read the upgrade notes for the target version in [`CHANGELOG.md`](../CHANGELOG.md) and in [Version-specific notes](#version-specific-notes).
- Keep your Helm values in a file, such as `my-values.yaml`, under version control. Every upgrade starts from that file.
- Build the image from source for the new version and note its digest. See [quickstart section 2](./quickstart.md#2-build-the-runtime-image-in-your-gcp-project).
- Check out the new release in your local clone of the repository (`git clone --branch v0.3.0 https://github.com/gke-labs/hibernaut.git`), so that the chart and the CRD match the image.
- Plan `v0.2.1 -> v0.2.2` upgrades between restore waves, when no Pod is actively `Restoring`. Running GPU workloads keep training while Hibernaut upgrades. Starting with `v0.2.2 -> v0.3.0+` upgrades (once the terminating agent runs `v0.2.2` or newer), a healthy `hibernaut-agent` `SIGTERM` rollout preserves `restoreAttempts` by counting `status.restoreInterruptions` (cap 6, clearing `status.preemptedNode`), keeps pre-CRIU Pods in place (`Migrating`, `failureReason: AgentShutdownRestoreInterrupted`) for the replacement agent, and deletes post-CRIU Pods (unless controllerless). Upgrading from `v0.2.1` still terminates the `v0.2.1` agent, which counts a canceled in-flight restore toward `agent.maxRestoreAttemptsPerSnapshot` (2 by default).

## Upgrade Hibernaut

1. Apply the CRD from the new release before you upgrade the chart:

   ```bash
   kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
   ```

   Helm does not upgrade files in the chart's `crds/` directory. If you skip this step, the API server drops new status fields, and `hibernaut-controller` emits a `StaleHibernautCRDSchema` warning that includes this command.

2. Update the image settings in `my-values.yaml`:

   ```yaml
   image:
     repository: "<YOUR_IMAGE_REPO>"
     tag: "v0.3.0"
     digest: "sha256:<YOUR_BUILT_IMAGE_DIGEST>"
   ```

   The chart requires both `image.repository` and `image.digest`, unless you set `image.allowTagOnly: true` for development.

3. Upgrade the release with your values file:

   ```bash
   helm upgrade gke-hibernaut ./deploy/charts/gke-hibernaut \
     --namespace hibernaut-system \
     -f my-values.yaml
   ```

> [!WARNING]
> Do not use `--reuse-values` for version upgrades. It keeps the image tag and digest of the previous release, so the old `hibernaut-controller` and `hibernaut-agent` keep running without an error.

If you manage values on the command line instead of in a file, use `--reset-then-reuse-values` (Helm 3.14 or later) and pass all three image settings:

```bash
helm upgrade gke-hibernaut ./deploy/charts/gke-hibernaut \
  --namespace hibernaut-system \
  --reset-then-reuse-values \
  --set image.repository="<YOUR_IMAGE_REPO>" \
  --set image.tag=v0.3.0 \
  --set image.digest="sha256:<YOUR_BUILT_IMAGE_DIGEST>"
```

## Verify the upgrade

1. Wait for the rollouts to finish:

   ```bash
   kubectl rollout status -n hibernaut-system deployment/hibernaut-controller
   kubectl rollout status -n hibernaut-system daemonset/hibernaut-agent
   # If CPU-only pools are labeled (hibernaut-enabled=true):
   kubectl rollout status -n hibernaut-system daemonset/hibernaut-agent-cpu
   ```

2. Confirm that every Hibernaut Pod runs the new digest. Each line ends with the digest you set:

   ```bash
   kubectl get pods -n hibernaut-system \
     -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.containerStatuses[0].imageID}{"\n"}{end}'
   ```

3. Confirm that the CRD is current. The following command returns no events:

   ```bash
   kubectl get events -A --field-selector reason=StaleHibernautCRDSchema
   ```

4. Confirm that only the current webhook configuration exists. The output lists `z-hibernaut-webhook` and no `hibernaut-webhook`:

   ```bash
   kubectl get mutatingwebhookconfigurations | grep hibernaut
   ```

## Version-specific notes

### From v0.2.2 to v0.3.0

- **Unchanged CRD and default single-node Helm render**: `deploy/charts/gke-hibernaut/crds/hibernauts.yaml` is byte-identical to `v0.2.2`, and default Helm-rendered manifests (with `multiNode` omitted or `multiNode.enabled: false`) are byte-identical to `v0.2.2` modulo the version string. Still run `kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml` before `helm upgrade` as standard practice.
- **One-time `CuInterposeVersionSkew` cold restart for already-running GPU Pods**: `CuInterpose` Rust source (`libcuinterpose_core.so`) is unchanged, but the C frontend `libcuinterpose.so` adds `dlsym` chaining for `nccl*` with `libhibernaut_nccl_gate.so`. Because Hibernaut hashes both `libcuinterpose.so` and `libcuinterpose_core.so`, already-running GPU Pods keep training uninterrupted across the upgrade, emit `Warning CuInterposeVersionSkew`, and perform a one-time cold restart on their next preemption before warm-restoring normally.
- **Healthy-agent `SIGTERM` rollout protection**: Because the terminating agent runs `v0.2.2`, healthy `hibernaut-agent` `SIGTERM` rollouts preserve `restoreAttempts` (recording `status.restoreInterruptions`, capped at `6`).
- **Two-step staged enable for `multiNode.enabled` (and `multiNode.ray.enabled`)**: Keep `multiNode` unset during the initial upgrade to `v0.3.0` so mixed-version nodes never receive gang-mutated Pods. Once every controller and agent Pod runs `v0.3.0`, enable `multiNode.enabled: true` (and optionally `multiNode.ray.enabled: true`) in a second `helm upgrade`. See [`multi-node.md`](./multi-node.md#1-explicit-opt-in-and-upgrade-flow).
- **Drain before disabling `multiNode.enabled` or rolling back**: When `multiNode.enabled` is `false` (or on `v0.2.2`), gang GC pin scans are skipped. Drain, complete, or delete all active and suspended multi-node and opted-in KubeRay workloads with `--wait=true` before setting `multiNode.enabled: false` or rolling back to `v0.2.2`; otherwise garbage collection may delete their `Hibernaut` resources and checkpoints.
- **`WorkloadState` v2 (`hmacV2`) rolling upgrade on MultiKueue**: `v0.3.0` keeps v1 `WorkloadState` fields and `hmacSha256` byte-identical and adds optional `ext` + `hmacV2`. Upgrade all MultiKueue worker clusters together to `v0.3.0` before relying on cross-cluster single-replica `Deployment` warm restore or persisted cross-cluster restore-attempt caps, because `v0.2.2` writers omit `ext` and `hmacV2`.
- **Reserved `hibernaut-gang` volume name**: `hibernaut-gang` is now a reserved Hibernaut internal volume name for all opted-in Pods, including single-node Pods when `multiNode.enabled` is `false` or omitted. Pods that declare or reference a volume named `hibernaut-gang` are bypassed fail-open (admitted unmutated with `hibernaut.gke.io/bypassed: "true"` and `Warning PrivilegedUnsupported`); rename that volume before upgrading if you want those Pods checkpointed. (A user-defined `hibernaut-gang-init` init container is left untouched on single-node Pods and declined fail-open with `Warning GangOptInDeclined` on opted-in multi-node gang Pods.)

### From v0.2.1 to v0.2.2

- **CRD update (`kubectl apply` required before `helm upgrade`)**: `status.uploadBucketOverride` `maxLength` is widened from `63` to `222` characters to support domain-named dotted Cloud Storage buckets (each dot-separated label remains 1 to 63 characters; `status.templateHash` stays at `63`). Apply `kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml` before running `helm upgrade`.
- **Set `controller.allowedRuntimeClasses` before upgrading**: By default, only Pods with `spec.runtimeClassName` unset, `""`, or exact `"runc"` are admitted (including `"nvidia"` excluded by default). If existing opted-in workloads use another `runc`-compatible `spec.runtimeClassName`, add it to `controller.allowedRuntimeClasses` in your Helm values *before* upgrading; otherwise the controller's first garbage-collection pass after upgrade treats those workloads as undesired and deletes their snapshots. Do not add `gvisor` (GKE Sandbox), whose `warden-validating` webhook rejects Hibernaut's `Localhost` seccomp profile and whose runtime shim is refused by `hibernaut-agent`.
- **Recovering a non-Spot node latched by `v0.2.1` GCE live migration**: In `v0.2.1`, GCE `MIGRATE_ON_HOST_MAINTENANCE` events could cordon and latch a node. `v0.2.2` ignores `MIGRATE_ON_HOST_MAINTENANCE` (counting it in `hibernaut_gce_live_migration_events_ignored_total`) without cordoning or capturing. If a node is already stuck from `v0.2.1`, verify it is healthy and not actually undergoing `TERMINATE_ON_HOST_MAINTENANCE`, then clear the latch and uncordon it with one command:

  ```bash
  kubectl label node <NODE> hibernaut.gke.io/preempting- && kubectl annotate node <NODE> hibernaut.gke.io/preempted-at- hibernaut.gke.io/preempted-boot-id- && kubectl uncordon <NODE>
  ```

- **Agent `SIGTERM` rollout protection timing and legacy snapshots**: Because the `v0.2.1 -> v0.2.2` rollout terminates the older `v0.2.1` agent binary, in-flight restore preservation during `SIGTERM` protects subsequent `v0.2.2 -> v0.3.0+` upgrades (not `v0.2.1 -> v0.2.2` itself). Existing `v0.2.1` snapshots created before `securityFingerprint` recording remain restorable and emit a one-time `LegacySnapshotSecurityFingerprint` warning.
- **Two-step staged enable for `gcs.bucketsByQueue`**: Keep `gcs.bucketsByQueue` unset while first upgrading to `v0.2.2` so mixed-version nodes never see unknown queue upload buckets. After all controller and agent Pods finish rolling out to `v0.2.2`, enable `gcs.bucketsByQueue` in a second `helm upgrade`. If you stage new queue buckets in `gcs.allowedBuckets` first for zero-disruption live restores across a rolling update, move those buckets back out of `gcs.allowedBuckets` when adding them to `gcs.bucketsByQueue` (Helm enforces disjointness between `gcs.bucketsByQueue` and `gcs.allowedBuckets`, matching `gcs.bucketsByZone` below).

### From v0.2.0 to v0.2.1

- **CRD fields (`kubectl apply` required before `helm upgrade`)**: The CRD adds `status.coldRestartCause` (string, `maxLength: 128`), `status.incompatibleSnapshotIDs` (array, `maxItems: 16`, item `maxLength: 253`) for controller-driven prompt async GC of ABI-incompatible snapshots, `status.uploadBucketOverride` (string, `maxLength: 63`) to propagate writable per-workload upload bucket overrides across migrations, and `status.templateHash` (string, `maxLength: 63`) to track the active `pod-template-hash` for Experimental single-replica Deployment hibernation and rollout invalidation. Apply `kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml` before running `helm upgrade` so the Kubernetes API server preserves these fields without triggering `StaleHibernautCRDSchema`.
- **Read-only RBAC addition for Deployment hibernation**: Both `hibernaut-controller-role` and `hibernaut-agent-role` add read-only `get`, `list`, and `watch` access on `apps` `deployments` and `replicasets` (no write verbs, no HPA RBAC, and no `LeaderWorkerSet` or `TrainJob` RBAC).
- **DWS Flex-Start `ComputeClass` default**: Opt-in Flex-Start priorities (`computeClasses.flexStartClasses` or `flexStartFallback`) now emit `flexStart.nodeRecycling.leadTimeSeconds: 3600` by default via `computeClasses.flexStartRecycleLeadSeconds` (0 to 604800; set to `0` to disable). Default Spot GPU `ComputeClass` manifests are unchanged.
- **Auto-enrollment, mixed-version order, and rollback for Deployment hibernate and native single-node LWS**: Any pre-existing `apps/v1` Deployment labeled `hibernaut.gke.io/enabled: "true"` with `spec.replicas <= 1` and `Recreate` or `maxSurge: 0` (and any labeled single-worker `LeaderWorkerSet` with `size: 1` and no `hibernaut.gke.io/allow-statefulset: "true"`) that `v0.2.0` bypassed will be enrolled automatically after upgrading to `v0.2.1` (single-worker LWS workloads that already set `hibernaut.gke.io/allow-statefulset: "true"` keep their `sts-<pod>` CR names). Wait until all `hibernaut-agent` Pods finish rolling out to `v0.2.1` before relying on Deployment hibernation or native `size: 1` LWS. Rolling back the controller to `v0.2.0` treats `deploy-*` and `lws-*` CRs as absent from desired state and garbage-collects them after the missing-desired grace window.
- **MultiKueue / cross-cluster Deployment continuation**: In `v0.2.1`, `WorkloadState` hydration is skipped for all `Deployment` CRs (preserving `v0.2.0` HMAC compatibility during rolling upgrades and rollbacks), so cross-cluster Deployment continuation starts cleanly in `ColdRestart`.
- **Safe staged rollout and rollback for `gcs.bucketsByZone` (Experimental in `v0.2.1`, graduated to Supported in `v0.2.2`)**: Keep `gcs.bucketsByZone` and `gcs.retiredBuckets` unset when first upgrading from `v0.2.0` to `v0.2.1` so mixed-version nodes never see unknown upload buckets. Wait for all controller and agent Pods to finish rolling out to `v0.2.1`, then stage the new zonal buckets in `gcs.allowedBuckets` for one full rollout (so every agent permits restores from them), and finally move them from `gcs.allowedBuckets` into `gcs.bucketsByZone` (listing only this cluster's single-region zones). To retire or roll back a zonal bucket while staying on `v0.2.1`, move it from `gcs.bucketsByZone` to `gcs.retiredBuckets` until the controller emits `RetiredBucketDrained` after 2 clean full sweep passes. If you roll back the chart to `v0.2.0` while snapshots remain in former zonal buckets, retain those buckets in `gcs.allowedBuckets` so `v0.2.0` agents can still restore them.
- **First-launch `hibernaut.gke.io/snapshot-bucket` promotion**: In `v0.2.0`, user-supplied `hibernaut.gke.io/snapshot-bucket` values on first-launch Pods were always stripped with `SnapshotBucketIgnored`. In `v0.2.1`, a first-launch value matching any writable bucket in `W` (`gcs.bucket`, `gcs.localBucket`, or `gcs.bucketsByZone`, including `gcs.bucket` itself) is promoted to controller-owned, VAP-locked `hibernaut.gke.io/upload-bucket` and persisted in `status.uploadBucketOverride`. Values outside `W` (such as peer buckets in `gcs.allowedBuckets` or buckets in `gcs.retiredBuckets`) are stripped with `SnapshotBucketNotWritable`.
- **Agent `/readyz` seccomp readiness gate (GPU and CPU agents)**: Both `hibernaut-agent` and `hibernaut-agent-cpu` now install the host seccomp profile (`hibernaut-runtime-default.json`) at earliest startup and return HTTP 503 on `/readyz` until installation succeeds (in addition to Workload Identity / GCS token readiness). Ensure `/var/lib/kubelet/seccomp` remains writable on both GPU and opted-in CPU nodes.
- **Strict owned-only deletions**: All GC paths now target owned buckets `O` only (`0` delete attempts against peer buckets in `gcs.allowedBuckets`).

### From v0.1.5 to v0.2.0

- **CRD fields (`kubectl apply` required before `helm upgrade`)**: The CRD adds `status.hostFaultRestoreNodes`, `status.collision`, and `status.collisionPods`. Apply `kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml` before running `helm upgrade` so the Kubernetes API server preserves these fields without triggering `StaleHibernautCRDSchema`.
- **New `hibernaut-agent-cpu` DaemonSet (Experimental CPU-only, zero extra Helm flags)**: When `agent.gpuNodesOnly: true` (default) and `agent.nodeSelector` does not set `hibernaut-enabled` to a non-`"true"` value, the chart renders a second DaemonSet (`hibernaut-agent-cpu`, same container image and digest, zero `/usr/local/nvidia` mount) targeting non-GPU/non-TPU nodes matching `merge(agent.nodeSelector, {"hibernaut-enabled": "true"})`. It schedules 0 Pods on unlabeled CPU pools and `kube-system`, and enabling CPU pools later causes zero `hibernaut-agent` GPU DaemonSet churn. **Important:** Any pre-existing CPU node pool already carrying `hibernaut-enabled=true` (and matching `agent.nodeSelector`) will receive `hibernaut-agent-cpu` automatically on upgrade.
- **Controller default resource sizing (`2 CPU` / `4 GiB`)**: Default `controller.resources` requests and limits are `2 CPU` and `4 GiB` with `RollingUpdate` (`maxSurge: 0`, `maxUnavailable: 1` for `replicas >= 2`) to support high-concurrency Kueue fleets. On small test clusters with fewer than 2 allocatable vCPUs or 4 GiB RAM per system node, override `controller.resources.requests` in `my-values.yaml`.
- **Audited least-privilege RBAC reductions**: Unused `events.k8s.io`, `namespaces`, `*/status` writes, and unused `patch` verbs have been removed from `hibernaut-controller-role` and `hibernaut-agent-role` (keeping required `batch/jobs:patch`, ungated `update` for `fallback-policy: Fail` halting and single-cluster stockout eviction, and `serviceaccounts/token:create`).
- **One-time `CuInterposeVersionSkew` check**: Upgrading to `v0.2.0` refreshes the Ubuntu 24.04 runtime image digest and agent binaries; running GPU Pods keep training uninterrupted across the rollout. Verify whether any running Pods emit `CuInterposeVersionSkew`, and upgrade all MultiKueue worker clusters together before cross-cluster failover.

### From v0.1.4 to v0.1.5

- **Security and dependency updates (zero CRD or webhook changes)**: `v0.1.5` updates Go modules, the `CuInterpose` Rust build toolchain (`rust:1.100.0-slim-bookworm`), and GitHub Actions workflow pins to resolve Dependabot vulnerability advisories, with zero feature, CRD, CRIU, CUDA, or storage-engine logic changes relative to `v0.1.2`.
- **One-time `CuInterposeVersionSkew` cold restart for already-running GPU Pods**: Recompiling `libcuinterpose_core.so` with Rust `1.100.0` changes the library SHA-256 relative to `v0.1.2` through `v0.1.4`. Running GPU Pods continue training without interruption across the upgrade, emit a `CuInterposeVersionSkew` warning, and perform one fast cold restart on their next preemption before warm-restoring normally. Upgrade all MultiKueue worker clusters together before cross-cluster failover.

### From v0.1.3 to v0.1.4

- **Documentation-only release (zero CRD or runtime changes)**: `v0.1.4` updates documentation, release version synchronization, and compliance tests with zero runtime, CRIU, CUDA, CRD, or storage-engine changes relative to `v0.1.3` and `v0.1.2`. CuInterpose libraries are unchanged (zero `CuInterposeVersionSkew`). Existing `v0.1.3` clusters do not need to rebuild or redeploy images solely for `v0.1.4`.

### From v0.1.2 to v0.1.3

- **Zero CRD or runtime changes**: `v0.1.3` aligns the Go module path to `github.com/gke-labs/hibernaut`, adds Helm values schema validation, adds GitHub Actions CI, and reorganizes Go source and test files with zero behavior changes relative to `v0.1.2`. CuInterpose libraries are unchanged (zero `CuInterposeVersionSkew`).
- **Helm values schema (`values.schema.json`)**: `helm upgrade` now rejects unknown or misspelled top-level and section keys. If you intentionally pass custom keys on Helm 3.16 or later, pass `--skip-schema-validation`.

### From v0.1.1 to v0.1.2

- **CRD fields**: The CRD adds `status.lastSnapshotCreatedAt` and `status.previousSnapshotCreatedAt`, which `maxSnapshotAge` uses. Apply the CRD before `helm upgrade`.
- **Webhook name**: The default `controller.webhookName` changes from `hibernaut-webhook` to `z-hibernaut-webhook`, so that Hibernaut runs after the Kueue webhook. For details, see [webhook ordering](./workloads.md#webhook-ordering). `helm upgrade` replaces the old configuration. If you installed v0.1.1 from `deploy/manifests/install.yaml` with `kubectl apply`, delete the old configuration once:

  ```bash
  kubectl delete mutatingwebhookconfiguration hibernaut-webhook --ignore-not-found
  ```

- **New Helm values**: `storage.*` for S3-compatible storage, `gcs.protocol`, `controller.maxFallbackSnapshots`, `controller.maxSnapshotAge`, `controller.suspendedPodRetentionSeconds`, `controller.multiKueueStockoutHold.maxHoldDuration`, `controller.multiKueueStockoutHold.backoffFactor`, and `computeClasses.forceRender`. The storage and retention defaults keep the v0.1.1 behavior for existing GKE and Cloud Storage installs.
- **MultiKueue stockout holds**: Repeated holds on the same `LocalQueue` now grow geometrically by default (`backoffFactor: 2.0`, up to `maxHoldDuration: 15m`). To keep a constant hold as in v0.1.1, set `controller.multiKueueStockoutHold.backoffFactor: 1.0`.

### CuInterpose version skew

Hibernaut injects the CuInterpose libraries, `libcuinterpose.so` and `libcuinterpose_core.so`, into GPU workloads. After an agent upgrade, `hibernaut-agent` compares the SHA-256 of both libraries recorded for each running GPU Pod with its own copies. If either library differs, the agent emits a `CuInterposeVersionSkew` warning for that Pod. If both libraries are identical, no skew occurs.

A Pod with version skew keeps training without interruption. At its next preemption, a fast preflight check, which downloads no snapshot data, refuses the warm restore, and the workload cold-restarts once from its own application checkpoint. Later preemptions warm-restore normally. Upgrades from v0.1.0 to v0.1.1 changed the libraries and caused this one-time cold restart.

To check whether an upgrade caused skew, look for the warning after the agent rollout:

```bash
kubectl get events -A --field-selector reason=CuInterposeVersionSkew
```

### Reserved `extraEnv` keys

`controller.extraEnv` and `agent.extraEnv` cannot override variables that the chart manages or reserves; the chart fails the upgrade if they do. Use the matching Helm values instead, such as `agent.ephemeralStaging.mountPath`, `agent.goMemLimitMiB`, `gcs.uploadConcurrency`, and `gcs.downloadConcurrency`. For the list of reserved keys, see [`configuration.md`](./configuration.md#3-advanced-controller--agent-extraenv-runtime-knobs).

## Upgrade a MultiKueue fleet

Upgrade Hibernaut on all worker clusters together, before you rely on cross-cluster restores again. A workload that moves between workers with different CuInterpose libraries cold-restarts once, as described in [CuInterpose version skew](#cuinterpose-version-skew). Keep the same image digest, the same HMAC Secret, and the same bucket settings on every worker. For the full setup, see [Run Hibernaut with MultiKueue](./multikueue.md).

## Roll back

1. Find the previous revision and roll back to it:

   ```bash
   helm history gke-hibernaut -n hibernaut-system
   helm rollback gke-hibernaut <REVISION> -n hibernaut-system
   ```

2. Keep the newer CRD. Its new fields are additive, and the previous version ignores them.
3. Run the checks in [Verify the upgrade](#verify-the-upgrade) with the previous digest. If you rolled back from v0.1.2 to a release that used the `hibernaut-webhook` name, confirm that only one Hibernaut webhook configuration exists.

A rollback that changes the CuInterpose libraries causes the same one-time cold restart for running GPU workloads as an upgrade does.

## What's next

- [Troubleshooting](./troubleshooting-and-uninstall.md): diagnose failed rollouts and collect debug bundles.
- [Configuration reference](./configuration.md): all Helm values and their defaults.
- [`CHANGELOG.md`](../CHANGELOG.md): changes in each release.
