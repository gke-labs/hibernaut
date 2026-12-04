# Upgrade GKE Hibernaut

This runbook upgrades an existing Hibernaut installation in place with Helm, verifies the result, and rolls back if needed. Use it for every version upgrade.

## Before you begin

- Read the upgrade notes for the target version in [`CHANGELOG.md`](../CHANGELOG.md) and in [Version-specific notes](#version-specific-notes).
- Keep your Helm values in a file, such as `my-values.yaml`, under version control. Every upgrade starts from that file.
- Build or mirror the image for the new version and note its digest. See [quickstart section 2](./quickstart.md#2-build-the-runtime-image-in-your-gcp-project).
- Check out the new release in your local clone of the repository (`git clone --branch v0.1.5 https://github.com/gke-labs/hibernaut.git`), so that the chart and the CRD match the image.
- Plan the upgrade between restore waves. Running GPU workloads keep training while Hibernaut upgrades. However, when `hibernaut-agent` restarts on a node during the DaemonSet rollout, it cancels any warm restore in progress on that node, and the cancellation counts as one of the `agent.maxRestoreAttemptsPerSnapshot` attempts (2 by default).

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
     tag: "v0.1.5"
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
  --set image.tag=v0.1.5 \
  --set image.digest="sha256:<YOUR_BUILT_IMAGE_DIGEST>"
```

## Verify the upgrade

1. Wait for the rollouts to finish:

   ```bash
   kubectl rollout status -n hibernaut-system deployment/hibernaut-controller
   kubectl rollout status -n hibernaut-system daemonset/hibernaut-agent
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
