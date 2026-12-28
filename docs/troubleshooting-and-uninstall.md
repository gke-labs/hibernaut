# Troubleshooting & Clean Uninstall Guide (`v0.3.0`)

This guide shows how to collect a diagnostic bundle, look up common symptoms by area, and uninstall Hibernaut cleanly.

---

## 1. Collect Diagnostics First (`hack/collect-debug.sh`)

Before you delete a stuck workload or uninstall the chart, capture a redacted diagnostic bundle. It contains the Helm status and values, `Hibernaut` resources, Pod YAML and descriptions, events, Node GPU/CPU and condition status, and `hibernaut-controller`, `hibernaut-agent`, and `hibernaut-agent-cpu` (`app in (hibernaut-agent,hibernaut-agent-cpu)`) logs and metrics:

```bash
bash ./hack/collect-debug.sh \
  --namespace "${WORKLOAD_NS}" \
  --workload "<WORKLOAD_NAME>"
```

- **File permissions:** The script runs under `umask 077`, so its staging directory and output `.tar.gz` archive are readable only by you. It needs `python3` with PyYAML.
- **Metrics:** The script scrapes `hibernaut-agent` metrics on `127.0.0.1:2113` through a short `port-forward`, with a pure-bash `/dev/tcp` fallback for clusters or shells without `curl`.
- **Automatic redactions:** The script removes `Authorization` headers (Bearer and AWS Signature Version 4), OAuth access tokens, Cloud Storage and S3 signed URLs and continuation tokens, credentials embedded in URLs, static AWS and S3 credentials, probe and lifecycle `httpHeaders`, `/prestop` tokens, the prestop and manifest HMAC keys (current and previous), the `kubectl.kubernetes.io/last-applied-configuration` annotation, Secret payloads, and container `env` values and Helm `extraEnv` entries outside a diagnostic allowlist.
- **Not redacted:** Container `command` and `args`, Pod and `Hibernaut` annotations (other than `last-applied-configuration`), and process command lines in `hibernaut-agent` logs. Never pass secrets in command-line arguments or annotations, and review the extracted files before you share them.

---

## 2. Diagnostic Reference

Find your symptom in the section for its area. Event names appear on the `Hibernaut` resource, the Pod, or the Node; check them with `kubectl describe`.

### 2.1 Safe Helm Upgrade Recipe (Upgrading to `v0.3.0`)

Upgrades have their own runbook: [Upgrade Hibernaut](./upgrading.md). In short, apply the new CRD before `helm upgrade`, upgrade with `-f my-values.yaml` instead of `--reuse-values`, and verify the Pod image digests afterward.

### 2.2 Installation, images, and control plane

| Symptom | Likely cause | Fix |
| :--- | :--- | :--- |
| `StaleHibernautCRDSchema` warning on a `Hibernaut` resource or in `hibernaut-controller` logs | `helm upgrade` ran before the new CRD was applied. Helm does not upgrade files in `crds/`, so the API server drops new status fields such as `hostFaultRestoreNodes`, `collision`, `collisionPods`, `lastSnapshotCreatedAt`, and `previousSnapshotCreatedAt`. | Apply the CRD; no restart is needed: `kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml`. |
| Cloud Build fails with `refusing non-dev image build ... with GIT_COMMIT=unknown` | You ran `gcloud builds submit` from a Git checkout without `_GIT_COMMIT`. `.gcloudignore` excludes `.git`, so Cloud Build cannot read the commit. | Add `_GIT_COMMIT=$(git rev-parse --short=12 HEAD)` to `--substitutions`, as in [quickstart Section 2.2](./quickstart.md#2-build-the-runtime-image-in-your-gcp-project). |
| Workload Pod or `hibernaut-agent` in `ImagePullBackOff` or `ErrImagePull` | The node service account lacks `roles/artifactregistry.reader` on your repository, or `image.repository`, `image.tag`, or `image.digest` does not match the image you built. | Grant the reader role to the node service account (see the [quickstart](./quickstart.md)). Get the digest with `gcloud artifacts docker images describe ... --format='value(image_summary.digest)'` and set all three image values (see [`configuration.md`](./configuration.md#1-container-image--registry-configuration)). |
| `hibernaut-controller` stays `0/1 Ready` (HTTP 503 on `/readyz`) | The first Workload Identity token exchange or Cloud Storage token mint failed. `/readyz` reports unready until the first mint succeeds. | Check `kubectl -n hibernaut-system logs deploy/hibernaut-controller`. Confirm that the cluster has a workload pool, that `workloadIdentity.workloadIdentityPool` matches it, and that both Hibernaut service accounts have `roles/storage.objectUser` and `roles/storage.bucketViewer` on the bucket. |
| `hibernaut-agent` in `CrashLoopBackOff` with `bind: address already in use` (`127.0.0.1:18443`) | A second agent DaemonSet runs on the cluster, for example from `deploy/manifests/install.yaml` applied next to a Helm release. | Run `kubectl get ds -A \| grep hibernaut` and remove the duplicate non-Helm resources. Install Hibernaut only once per cluster. |
| Capture or restore refused because the node has no unified cgroup v2 hierarchy | The GPU node runs cgroup v1, so `cgroup.freeze` and `memory.max` are unavailable. | Use GKE node images with cgroup v2 (`COS_CONTAINERD` or `UBUNTU_CONTAINERD` on GKE 1.35 or later). |

### 2.3 Admission and opt-in

| Symptom | Likely cause | Fix |
| :--- | :--- | :--- |
| Job `FailedCreate`, or Pod rejected with `forbidden: host field is not allowed` (`PodSecurity "baseline:latest"`) | The namespace enforces Pod Security `baseline` without pinning `enforce-version: v1.33`. On Kubernetes 1.34 and later, `baseline:latest` forbids the host field in the loopback `preStop` hook that Hibernaut injects. | Pin the policy version: `kubectl label namespace "${WORKLOAD_NS}" pod-security.kubernetes.io/enforce=baseline pod-security.kubernetes.io/enforce-version=v1.33 --overwrite`. `hack/setup-tester-namespace.sh` sets this automatically. For the residual risk, see [`security-model.md`](./security-model.md#41-why-prestophttpget-12700118443--psa-enforce-version-v133-are-used-and-kep-4940-ssrf-risk). |
| The Pod runs, but `kubectl get hibernauts` is empty, and the Pod has `hibernaut.gke.io/bypassed: "true"` | Hibernaut bypassed the Pod: for example a bare Pod without a workload identity, a multi-Pod group without a replica discriminator, an active `WorkloadKeyCollision`, an RDMA-attached Pod (`RDMAUnsupported`), a KubeRay `RayCluster`/`RayJob` (`RayUnsupported`, unless opted in via `multiNode.enabled=true` and `multiNode.ray.enabled=true`, plus `hibernaut.gke.io/multi-node: "true"` for multi-node), a Cloud TPU Pod (`TPUUnsupported`), a 0-GPU Pod with no labeled CPU pool or eligible CPU-only ComputeClass (`CPUOnlyUnsupported`), an unsupported owner, a multi-node workload (`MultiNodeUnsupported`, unless opted in via `multiNode.enabled=true` and `hibernaut.gke.io/multi-node: "true"`), or a privileged or host-namespace Pod. The warning event names the exact reason. | Check `kubectl describe pod` and `hibernaut_webhook_bypassed_total{reason}` on `hibernaut-controller:2112/metrics`, then adjust the workload (or label a Spot CPU pool with `hibernaut-enabled=true` / apply [`examples/spot-cpu-computeclass.yaml`](../examples/spot-cpu-computeclass.yaml) for x86_64 CPU-only workloads); see [Unsupported workloads and bypass](./workloads.md#unsupported-workloads-and-bypass). Mount scratch volumes outside `/tmp`, for example at `/workspace/scratch`. |
| `hibernaut-pod-annotation-guard` or `hibernaut-spec-guard` denies `kubectl annotate pod` or `kubectl patch hibernaut` | Users cannot set internal `hibernaut.gke.io/*` annotations on Pods, create `Hibernaut` resources, or change their spec. | To test a capture, annotate the `Hibernaut` resource: `kubectl annotate hibernaut -n "${WORKLOAD_NS}" <HIBERNAUT_NAME> hibernaut.gke.io/trigger-preemption=true --overwrite`. To change `fallback-policy`, update the workload template and recreate the workload. |
| Kueue PodGroup replacement Pods do not start after a warm restore, and their `kueue.x-k8s.io/role-hash` differs from the original Pod | The Hibernaut mutating webhook runs before the Kueue webhook, for example because a cluster upgraded from `v0.1.1` still has the old `hibernaut-webhook` configuration or uses a custom `controller.webhookName`. | Keep the default `controller.webhookName: "z-hibernaut-webhook"` (or another name that sorts after `kueue-mutating-webhook-configuration`) and delete any legacy configuration: `kubectl delete mutatingwebhookconfiguration hibernaut-webhook --ignore-not-found`. See [webhook ordering](./workloads.md#webhook-ordering). |
| Brief `FailedCreatePodSandBox`, `CreateContainerConfigError`, or `CreateContainerError` (`hibernaut-runtime-default.json: no such file or directory`) on a new Spot node | A 1 s to 3 s startup race: the kubelet tried to start the workload before `hibernaut-agent` (or `hibernaut-agent-cpu` on CPU-only nodes) wrote its seccomp profile. | No action needed; the kubelet retries and the Pod starts with `restartCount` 0. Investigate only if the error lasts more than 30 s, and check that `hibernaut-agent` or `hibernaut-agent-cpu` runs on that node. |

### 2.4 Scheduling and capacity

| Symptom | Likely cause | Fix |
| :--- | :--- | :--- |
| Opted-in Pod stuck in `Pending` | The namespace GPU `ResourceQuota` is used up, a manual GPU node pool lacks the `agent.nodeSelector` label, or the selected ComputeClass has no Spot capacity in the region. | Run `kubectl describe pod` and `kubectl get resourcequota -n "${WORKLOAD_NS}"`. Label manual node pools to match `agent.nodeSelector` (for example `--node-labels=hibernaut-enabled=true`). During long stockouts, use another GPU type or [MultiKueue](./multikueue.md). |
| `PendingPodNotRecreated` warning | A replacement Pod stayed `Pending` with hostname avoidance past `HIBERNAUT_ANTIAFFINITY_RELAX_AFTER` (30 s) or with incompatible-accelerator affinity past `HIBERNAUT_INCOMPATIBLE_ACCEL_PENDING_TIMEOUT` (3m). The Pod has no controller owner, so Hibernaut does not delete it. | Delete and recreate the Pod, or run the workload under a Job, JobSet, PyTorchJob, or a custom controller that sets a controller owner reference. |
| `KubeletShutdownGraceTooShort` warning (`hibernaut_kubelet_grace_insufficient` is 1) | The GPU or Spot CPU node pool was created without `--system-config-from-file=deploy/cluster/system-config.yaml` (or ComputeClass `120s/5s` kubeletConfig), so non-critical grace is 15 s and the Spot capture budget is clamped to 13 s. On CPU-only nodes (`HIBERNAUT_NODE_CLASS=cpu`), `hibernaut-agent-cpu` emits at most one CPU-worded Node warning recommending GKE 1.35+ `120s` Spot preemption notice. | Use a Hibernaut ComputeClass (or [`examples/spot-cpu-computeclass.yaml`](../examples/spot-cpu-computeclass.yaml) for CPU-only), or recreate the node pool with `--system-config-from-file=./deploy/cluster/system-config.yaml` on GKE 1.35+; see [`preemption.md`](./preemption.md#spot-vm-preemption-on-manual-node-pools). |
| `CPUStartupTaintStuck` warning on a CPU Node | A node carrying `startup-taint.cluster-autoscaler.kubernetes.io/hibernaut-agent-cpu=pending:NoSchedule` kept it for 10 minutes or longer because `hibernaut-agent-cpu` did not reach `Ready` (remember `/readyz` requires both host seccomp profile installation and Workload Identity / GCS token readiness), because the controller's Node patch failed repeatedly, or because the taint key was configured with a mismatched value or effect. | Inspect `kubectl -n hibernaut-system get pods -l app=hibernaut-agent-cpu -o wide` and `kubectl describe pod` / `kubectl logs` on that node, plus `hibernaut-controller` logs. Verify the node carries `hibernaut-enabled=true` (plus any custom `agent.nodeSelector` keys), the exact taint `pending:NoSchedule`, a writable `/var/lib/kubelet/seccomp` directory, and working Workload Identity / GCS token exchange. |

### 2.5 Capture and restore

| Symptom | Likely cause | Fix |
| :--- | :--- | :--- |
| Capture fails at eviction time (`status.message` reports `"Snapshot <id> did not complete"`, `ColdRestartFallback` or `FallbackFailHalted` is emitted, `ENOSPC` occurs on staging, or the Spot deadline passes) | Node staging (`/checkpoints` tmpfs plus `/ephemeral-staging`) ran out of space, or the state did not upload within the 107 s Spot budget. The replacement Pod restores the previous committed snapshot, or cold-restarts according to `fallback-policy` if none exists. | Size host memory within the [Spot envelope](./known-issues.md#2-9-sku-state-sizing-guide-against-the-107-s-gce-spot-preemption-budget), and keep `agent.ephemeralStaging.enabled: true`. `lastSnapshotID` stays on the previous verified snapshot. |
| `ColdRestartFallback` with a `gpu-model`, `gpu-count`, `mig-slice`, or NVSwitch topology mismatch, or `IncompatibleAcceleratorFallback` after 3m in `Pending` | A custom ComputeClass mixes GPU architectures, the GPU count changed, MIG was enabled, or an `a2-ultragpu` workload moved between `a2-ultragpu-1g` and a larger NVSwitch shape. | Use single-architecture ComputeClasses, such as the turnkey `hibernaut-spot-*` classes. Pin 1-GPU workloads on `hibernaut-spot-a100-80gb` to `node.kubernetes.io/instance-type: a2-ultragpu-1g`. |
| `ColdRestartFallback` on a workload that uses CUDA Graphs on multiple GPUs | CUDA Graphs combined with peer-to-peer, IPC, or NVLS multicast buffers cannot be checkpointed. | Set `NCCL_NVLS_ENABLE=0` in the container environment on multi-GPU H100, H200, or B200 nodes. |
| `ColdRestartFallback` with a `kernel-version`, `driver-version`, `driver-minimum`, or `image-digest` mismatch | The target node runs a different GKE node patch version or an NVIDIA driver older than R580, or the workload image uses a mutable tag that resolved to a different digest. The preflight check refuses the restore in a few seconds without downloading snapshot data. | Use GKE-managed R580 or later drivers and align node versions across node pools and MultiKueue workers. Pin workload images by digest (`@sha256:...`). |
| `ColdRestartFallback` with a `/usr/local/nvidia` (`libcuda.so.1`) or mount provenance failure | `agent.nvidiaDriverHostPath` does not match the host driver mounted at `/usr/local/nvidia` in workload containers, a container mount shadows `/usr/local/nvidia` or `/tmp/snapshot-cuda`, or a dataset volume that existed at capture is missing on the replacement Pod. | Point `agent.nvidiaDriverHostPath` at the host NVIDIA driver directory (default `/home/kubernetes/bin/nvidia` on GKE) matching `/usr/local/nvidia` in workload containers, do not shadow those paths, and make sure every volume mounts in the target zone. |
| `ColdRestartFallback` with `post_restore_crash` | The restored process exited with an error within 60 s, three times in a row, for example because a client did not handle a reset socket after the Pod IP changed. | Check `kubectl logs <POD_NAME> --previous` and `status.lastColdRestartReason`. Configure external clients to reconnect after a connection reset. |
| `ColdRestartFallback` after a restore timeout | The replacement Pod waited longer than the 900 s restore control timeout, or the restore exceeded its budget (`max(300 s, min(1800 s, 90 s + tmpfsGiB / 3.5 + spilledMiB / 100))`), because of slow downloads, slow spillover disks, or a missing `hibernaut-agent`. | Confirm that `hibernaut-agent` runs on the node, that the bucket is in the same region as the GPU nodes, and that gVNIC is enabled. If staging spills to slow disks, lower `HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS` or raise `agent.restoreTimeoutSeconds`. |
| A multi-GPU workload falls back to a cold restart, or stops with `fallback-policy: Fail`, although capture budget remained, and the agent log shows a quiesce timeout | A training step queued more than about 2.5 s to 4.0 s of GPU work without yielding, so the quiesce retry window ran out. This is a known limitation. | Shorten the GPU work queued per step if this repeats. See [known limitations](./known-issues.md#33-known-limitations). |
| After a restore falls back to the previous snapshot, `hibernaut-agent` logs HTTP 403 retries for the restore-done update | A restore-done retry after a rollback, for example after a Zonal Rapid HTTP 429, still uses the abandoned snapshot ID. This is a known limitation. | No action needed; the workload restored correctly from the previous snapshot. |
| `CuInterposeVersionSkew` warning after an upgrade | The upgrade changed the CuInterpose libraries while GPU Pods injected by the previous build kept running. | Expected. Each affected Pod cold-restarts once at its next preemption, without downloading snapshot data, and restores warm afterward. See [`upgrading.md`](./upgrading.md#cuinterpose-version-skew). |
| `FallbackFailHalted` warning, and the replacement Pod is rejected (403) | The workload uses `fallback-policy: "Fail"`, and the capture or the restore retries failed. Hibernaut suspends the workload instead of restarting it from the beginning; in Indexed sweeps, only the failed index stops. | Collect a debug bundle, read `status.message` on the `Hibernaut` resource, then delete and recreate the workload. |
| OOM in a multi-process (`mp.spawn` or single-node Ray) workload with a tight `limits.memory` | Steady-state memory plus the minimum per-rank bounce buffer (16 MiB to 128 MiB) exceeds the limit while `agent.relaxMemcgOnEvacuate` is `false`, or a `CUINTERPOSE_SIDECAR_WINDOW_MIB` override is too large. | Keep `agent.relaxMemcgOnEvacuate: true` (the default) or leave 4 GiB to 8 GiB of headroom. Do not set `LOCAL_WORLD_SIZE` below the GPU process count, and remove oversized window overrides. |
| `NVMLCollectorsPaused` or `NVMLCollectorsSkipped` on A100 80GB nodes | Expected behavior of `agent.pauseNvmlCollectors=auto` on `a2-ultragpu-*`; collectors whose probes would fail within 75 s are skipped. | Confirm that `NVMLCollectorsResumed` follows within 75 s. See [`known-issues.md`](./known-issues.md#31-hibernaut-spot-a100-80gb-a2-ultragpu---agentpausenvmlcollectorsauto), and set `agent.pauseNvmlCollectors=off` only on drivers where the GSP issue is fixed. |

### 2.6 Kueue and MultiKueue

| Symptom | Likely cause | Fix |
| :--- | :--- | :--- |
| `StockoutAnnotationIgnored` warning | `hibernaut.gke.io/stockout-evict-after` is set on a Job, JobSet, or PyTorchJob that Kueue does not manage. | Remove the annotation from workloads without Kueue. |
| `StockoutHoldReleaseFailed` warning on a `LocalQueue` | `controller.multiKueueStockoutHold.enabled` was set to `false`, which removes the `LocalQueue` update permission, while a hold was still active. | Run the `kubectl patch localqueue` command printed in the event, and check for active holds before you turn off the hold feature. |
| MultiKueue keeps dispatching back to nearby regions that are out of capacity | With three or more workers, a short hold on one worker expires while another worker still waits out its stockout timer. | Increase `controller.multiKueueStockoutHold.holdDuration` and `maxHoldDuration` (up to 60m), and optionally lower `controller.defaultCrossClusterStockoutEvictAfter`. See [Tune stockout behavior](./multikueue.md#tune-stockout-behavior). |
| Kueue Pods or PyTorchJobs stay unqueued | The `pod` or `kubeflow.org/pytorchjob` framework is not enabled in `kueue-manager-config`, or the namespace has no `LocalQueue`. | Enable the frameworks and restart `kueue-controller-manager`, then create the `LocalQueue` (or use `hack/setup-tester-namespace.sh --with-kueue`). |
| Kueue evicts a workload during restore with `PodsReadyTimeout` | `waitForPodsReady.timeout` (5m in some installs) expired during cold Spot node provisioning and a large restore. | Set `waitForPodsReady.timeout` to at least 30m. |
| `WorkloadStateHydrationFailed` warning, and Pod admission is retried (HTTP 500) | A transient Cloud Storage or API server error occurred while Hibernaut read `state.json`, verified a snapshot index, or wrote initial status. Admission fails closed so the workload retries instead of losing progress. | Check the event and `hibernaut-controller` logs. Confirm `roles/storage.objectUser` and `roles/storage.bucketViewer` on `gcs.bucket` and `gcs.localBucket`, the same manifest HMAC key on every MultiKueue cluster, and network access to Cloud Storage. |
| `CrossClusterBucketUnset` warning | A Pod sets `hibernaut.gke.io/cross-cluster: "true"`, but `gcs.bucket` is empty on that cluster. | Set `gcs.bucket` to the shared state bucket on every MultiKueue worker. See [`multikueue.md`](./multikueue.md#plan-buckets-and-access). |

### 2.7 Storage and garbage collection

| Symptom | Likely cause | Fix |
| :--- | :--- | :--- |
| `WorkloadStateSyncFailed` warning | Missing `roles/storage.objectUser` on `gcs.bucket` or `gcs.localBucket`, a deleted bucket, or a transient Cloud Storage outage. | Check the event message, the bucket, and the IAM bindings for both Hibernaut service accounts. |
| `OrphanSweepFailed` with `signed with untrusted keyId` | A `state.json` in an owned or peer bucket was signed by a cluster whose manifest HMAC key this cluster does not trust. The sweep stops for all buckets until the object is re-signed, removed, or older than 7 days (or `controller.failedSnapshotTTLHours`, if longer). | Share one HMAC key across all clusters that use a shared or peer bucket (see [`multikueue.md`](./multikueue.md#create-the-shared-hmac-secret)), or delete the stale `state.json` named in the event after you confirm no workload needs it. |
| `Hibernaut` resource stays `Terminating` with the `hibernaut.gke.io/gcs-cleanup` finalizer, or `GCSCleanupIncomplete` warning | Deleting objects in an owned bucket (`gcs.bucket`, `gcs.localBucket`, `gcs.bucketsByZone`, `gcs.bucketsByQueue`, or `gcs.retiredBuckets`) returned an error other than not found. Hibernaut retries with backoff for up to `HIBERNAUT_GC_MAX_RETRY_AGE` (1h), then emits `GCSCleanupIncomplete` with the exact object paths and releases the finalizer. Peer buckets in `gcs.allowedBuckets` are strictly read-only and never receive delete calls. | Transient errors clear on their own. For lasting 403 errors, grant `roles/storage.objectUser` and `roles/storage.bucketViewer` on all owned buckets (`gcs.bucket`, `gcs.localBucket`, `gcs.bucketsByZone`, `gcs.bucketsByQueue`, and `gcs.retiredBuckets`). If you deleted an owned bucket manually, remove the finalizer: `kubectl patch hibernaut -n "${WORKLOAD_NS}" <HIBERNAUT_NAME> --type=merge -p '{"metadata":{"finalizers":null}}'`. |
| Capture on a Zonal Rapid bucket fails with `SnapshotQuotaExhausted` (HTTP 429 `rapid_zonal_bytes`), and the workload restores the previous snapshot | The zone's Rapid quota (1 TiB by default) cannot hold both the retained fallback snapshot and the new snapshot. Hibernaut fails fast without a retry storm and discards the partial upload. | Request a quota of at least twice the total snapshot size in the zone, or set `controller.maxFallbackSnapshots: 0` or `hibernaut.gke.io/max-fallback-snapshots: "0"`. See [Size the Zonal Rapid quota](./storage.md#size-the-zonal-rapid-quota). |
| `gcloud storage buckets create ... --default-storage-class=RAPID` fails with HTTP 400 or a quota error | Rapid Storage is not available in that zone for your project, or the zone has no Rapid quota. | Choose another zone that offers your GPU type and Rapid Storage, or request quota, then align `computeClasses.zones` with the bucket zone. |
| `SnapshotExpired` warning, and the workload cold-restarts or fails | The newest snapshot is older than `maxSnapshotAge`. Hibernaut deletes it from its own buckets and applies `fallback-policy`. | Expected when you set an age limit. Increase `controller.maxSnapshotAge` or `hibernaut.gke.io/max-snapshot-age`, or set it to `"0"` on a workload to turn it off. See [`storage.md`](./storage.md#control-retention-and-expiry). |
| `SnapshotBucketNotWritable` warning, or snapshots go to `gcs.bucketsByQueue` / `gcs.bucketsByZone` / `gcs.localBucket` / `gcs.bucket` instead of `hibernaut.gke.io/snapshot-bucket` | A first-launch Pod requested a `hibernaut.gke.io/snapshot-bucket` outside the cluster's writable bucket set `W` (for example a read-only peer bucket in `gcs.allowedBuckets` or a retired bucket in `gcs.retiredBuckets`), so Hibernaut stripped it. | Choose a bucket in `W` (`gcs.bucket`, `gcs.localBucket`, `gcs.bucketsByZone`, or `gcs.bucketsByQueue`) or rely on automatic queue/zone/local routing. See [How Hibernaut chooses buckets](./storage.md#how-hibernaut-chooses-buckets). |
| In S3 mode, the controller or agent logs `insecure http storage endpoint ... rejected` or `storage endpoint SSRF protection` | The S3 endpoint uses plain `http://` without `storage.s3.allowInsecureHTTP: true`, or it points at a link-local, cloud metadata, or loopback address, or it embeds credentials or query parameters. | Use an `https://` endpoint. For an S3 service inside the cluster, set `storage.s3.allowInsecureHTTP: true`. Keep credentials in the Secret named by `storage.s3.credentialsSecretRef`. |

### 2.8 Metrics and health

| Symptom | Likely cause | Fix |
| :--- | :--- | :--- |
| `hibernaut_k8s_client_requests_total` shows 429, 5xx, `4xx_auth`, or timeout results | API server throttling or errors on controller, webhook, or agent traffic. | Check API Priority and Fairness and API server latency. |
| `hibernaut_events_dropped_total` is above 0 | The event queue filled up (more than 1,024 pending events), or the API server rejected events. | Check API server latency and load. Hibernaut keeps working; only events are dropped. |
| `hibernaut_capacity_advisor_errors_total` is above 0 | A Spot Capacity Advisor call failed. Pods still schedule by ComputeClass priority order. | For `4xx_auth` errors, grant the `compute.advice.capacity` permission to `hibernaut-controller-sa`. |
| `PrestopLiveGetFailed` warning (`hibernaut_prestop_live_get_failures_total`) | During `/prestop`, the agent could not confirm the Pod deletion with the API server within 2 s, so it failed safe. | Check API server connectivity from the GPU node and the agent's `get`, `list`, and `watch` permissions on Pods. |
| `hibernaut_gce_live_migration_events_ignored_total{endpoint}` increments on `:2113/metrics` | Informational: the agent saw a GCE `MIGRATE_ON_HOST_MAINTENANCE` signal (`maintenance_event` or `upcoming_maintenance`) and intentionally ignored it without cordoning or capturing. | No action needed. Non-Spot VMs live-migrate transparently; only `TERMINATE_ON_HOST_MAINTENANCE` triggers capture. |
| `hibernaut_runtime_info_errors_total{outcome}` is above 0 on `:2113/metrics` | containerd runtime inspection failed during capture or restore (`fallback_allowlist` for default/unset/`runc` Pods, `custom_fail_closed` for `controller.allowedRuntimeClasses` Pods). | Check containerd health on the node; for opted-in custom runtime classes, the agent fails closed until containerd reports `io.containerd.runc.v2`. |
| `hibernaut_runtime_name_refused_total{runtime}` is above 0 on `:2113/metrics` | A Pod ran under a containerd runtime other than `io.containerd.runc.v2`, so capture or restore was refused (`RuntimeClassUnsupported`). | Move the workload to the default `runc` runtime class and remove non-`runc` shims (such as `gvisor`) from `controller.allowedRuntimeClasses`. |

Both control-plane and node-agent components expose metrics: `hibernaut-controller` on port 2112, and `hibernaut-agent` / `hibernaut-agent-cpu` on port 2113 (including Go runtime heap and GC metrics `hibernaut_go_heap_*` and `hibernaut_go_gc_cycles_total`). The debug bundle includes them under `metrics/`, and `metrics.podMonitoring.enabled: true` renders `PodMonitoring` CRs for all active components.

#### Optional agent `pprof` profiling (`HIBERNAUT_AGENT_PPROF=1`)

Go `net/http/pprof` endpoints are disabled by default. To capture live heap, goroutine, or CPU profiles during memory or RSS investigations, set `HIBERNAUT_AGENT_PPROF=1` via `agent.extraEnv`. Handlers register exclusively on the agent's loopback mux (`127.0.0.1:18443/debug/pprof/`, never on `:2113`).

- **Security note (`hostNetwork: true`):** Because `hibernaut-agent` runs in the host network namespace, `127.0.0.1:18443` is reachable from the node's host loopback interface and from other `hostNetwork: true` Pods on the same node. Enable `HIBERNAUT_AGENT_PPROF=1` only during bounded diagnostic windows on trusted nodes, and unset it afterward.
- **Profile duration limit (use `seconds=30`):** The loopback HTTP server enforces a 60 s `WriteTimeout`, so CPU and execution trace requests must use a duration strictly below 60 s (for example `http://127.0.0.1:18443/debug/pprof/profile?seconds=30` or `http://127.0.0.1:18443/debug/pprof/heap?gc=1`).

---

## 3. Ordered Clean Uninstall Runbook

Follow these steps in order, so that `Hibernaut` finalizers (`hibernaut.gke.io/gcs-cleanup`) remove snapshots from your bucket and any MultiKueue `LocalQueue` holds expire before the controller is removed. Set `WORKLOAD_NS` to each namespace that ran opted-in workloads and repeat Step 1 for each one.

### Step 1: Delete Opted-In Workloads (`--wait=true`), Check MultiKueue `LocalQueue` Holds & Verify `Hibernaut` CRs Drain

Delete opted-in workloads while `hibernaut-controller` is still running:

- Delete parent workloads, such as RayJobs, RayClusters, TrainJobs, LeaderWorkerSets, JobSets, and PyTorchJobs, before their child Jobs and StatefulSets, so their controllers do not recreate children during teardown.
- Run optional CRD types in separate commands, so that `kubectl` does not stop when a CRD is not installed.
- On MultiKueue setups, annotate active `Hibernaut` resources on the workers with `hibernaut.gke.io/purge-on-delete="true"` before you delete the workloads on the manager, so that the worker copies are deleted without a failover checkpoint.

```bash
export WORKLOAD_NS="ml-spot"

# List all active Hibernaut CRs cluster-wide:
kubectl get hibernauts -A

# Delete optional parent ecosystem CRD workloads first (safe when optional CRDs are absent):
kubectl delete rayjobs -n "${WORKLOAD_NS}" --all --wait=true 2>/dev/null || true
kubectl delete rayclusters -n "${WORKLOAD_NS}" --all --wait=true 2>/dev/null || true
kubectl delete trainjobs -n "${WORKLOAD_NS}" --all --wait=true 2>/dev/null || true
kubectl delete leaderworkersets -n "${WORKLOAD_NS}" --all --wait=true 2>/dev/null || true
kubectl delete jobsets -n "${WORKLOAD_NS}" --all --wait=true 2>/dev/null || true
kubectl delete pytorchjobs -n "${WORKLOAD_NS}" --all --wait=true 2>/dev/null || true

# Delete core batch/stateful workloads in the namespace:
kubectl delete jobs,statefulsets -n "${WORKLOAD_NS}" --all --ignore-not-found --wait=true

# Delete any remaining Kueue Workload objects (safe when Kueue CRD is absent):
kubectl delete workloads.kueue.x-k8s.io -n "${WORKLOAD_NS}" --all --wait=true 2>/dev/null || true

# Ensure any remaining pods or Hibernaut CRs in the namespace are drained completely (--wait=true):
kubectl delete pods -l hibernaut.gke.io/enabled=true -n "${WORKLOAD_NS}" --ignore-not-found --wait=true
kubectl delete hibernauts --all -n "${WORKLOAD_NS}" --ignore-not-found --wait=true

# Confirm zero Hibernaut CRs remain across all namespaces:
kubectl get hibernauts -A

# On Kueue / MultiKueue clusters, verify no LocalQueue is currently mid-hold.
# If HOLD_UNTIL is not empty, wait for the hold to expire (45s by default, up to
# maxHoldDuration) so that hibernaut-controller clears it before Step 2:
kubectl get localqueues -A -o custom-columns='NAMESPACE:.metadata.namespace,NAME:.metadata.name,STOP_POLICY:.spec.stopPolicy,HOLD_UNTIL:.metadata.annotations.hibernaut\.gke\.io/stockout-hold-until' 2>/dev/null || true
```

If a `Hibernaut` resource stays `Terminating` because you already deleted its bucket, remove its finalizer: `kubectl patch hibernaut -n "${WORKLOAD_NS}" <HIBERNAUT_NAME> --type=merge -p '{"metadata":{"finalizers":null}}'`.

### Step 2: Uninstall the Helm Release

```bash
helm uninstall gke-hibernaut --namespace hibernaut-system
kubectl delete namespace hibernaut-system --ignore-not-found
```

Deleting the `hibernaut-system` namespace also deletes the HMAC and S3 credential Secrets that you created there.

### Step 3: Remove Retained CRD & Any Raw-Manifest Cluster-Scoped Resources

Helm does not delete CRDs from `crds/` on `helm uninstall`, and raw-manifest installs can leave cluster-scoped objects behind:

```bash
# Remove the Hibernaut CRD (only after Step 1 confirmed zero Hibernaut CRs remain):
kubectl delete crd hibernauts.hibernaut.gke.io --ignore-not-found

# Verify no leftover webhook, ValidatingAdmissionPolicy, RBAC, or ComputeClass objects remain:
kubectl delete mutatingwebhookconfiguration z-hibernaut-webhook hibernaut-webhook --ignore-not-found
kubectl delete validatingadmissionpolicybinding \
  hibernaut-agent-node-scope-status-binding \
  hibernaut-pod-annotation-guard-binding \
  hibernaut-spec-guard-binding --ignore-not-found
kubectl delete validatingadmissionpolicy \
  hibernaut-agent-node-scope-status \
  hibernaut-pod-annotation-guard \
  hibernaut-spec-guard --ignore-not-found
kubectl delete clusterrolebinding hibernaut-controller-binding hibernaut-agent-binding --ignore-not-found
kubectl delete clusterrole hibernaut-controller-role hibernaut-agent-role --ignore-not-found
kubectl delete computeclasses -l app.kubernetes.io/part-of=gke-hibernaut --ignore-not-found
# (Covers turnkey Spot ComputeClasses: hibernaut-spot-l4, hibernaut-spot-rtx-pro-6000,
#  hibernaut-spot-a100, hibernaut-spot-a100-mega, hibernaut-spot-a100-80gb,
#  hibernaut-spot-h100, hibernaut-spot-h100-mega, hibernaut-spot-h200, hibernaut-spot-b200,
#  plus any optional hibernaut-flex-start-* classes.)
```

Also delete the workload namespaces that you created for evaluation, for example `kubectl delete namespace "${WORKLOAD_NS}"`.

### Step 4: Host GPU Node & NVML Collector Cleanup (Automatic for `ComputeClass` Pools; Optional for Long-Lived Static Pools)

- **ComputeClass and other autoscaled Spot node pools:** After Step 1, the cluster autoscaler removes idle Spot GPU VMs within about 10 minutes, together with all node-local state.
- **Paused NVML collectors:** On shutdown, `hibernaut-agent` resumes any NVML telemetry collectors that it paused (`dcgm-exporter`, `nvidia-metrics-collector`, `gke-metrics-collector`) and removes `/run/hibernaut/paused-nvml-collectors.json`. If an agent on a long-lived A100 80GB node was killed during a pause and then uninstalled, resume the collectors from a privileged debug Pod on that node. The script matches executables and command lines, not the truncated process name, and removes the state file only after no matched collector remains stopped:

  ```bash
  nsenter -t 1 -m -p -- sh -c '
    matched_pids=""
    for proc_dir in /proc/[0-9]*; do
      pid="${proc_dir#/proc/}"
      [ "$pid" -gt 1 ] 2>/dev/null || continue
      [ "$pid" != "$$" ] || continue
      exe="$(readlink "$proc_dir/exe" 2>/dev/null || true)"
      exe="${exe% (deleted)}"
      case "${exe##*/}" in
        nsenter) continue ;;
      esac
      cmd01="$(tr "\000" "\n" < "$proc_dir/cmdline" 2>/dev/null | sed -n "1,2p" | tr "\n" " ")"
      case "$exe $cmd01" in
        */dcgm-exporter*|dcgm-exporter*|*/nv-hostengine*|nv-hostengine*|*/nvidia-metrics-collector*|nvidia-metrics-collector*|*/gke-metrics-collector*|gke-metrics-collector*|*/gke-metrics-agent*|gke-metrics-agent*|*nvml*collector*)
          kill -CONT "$pid" 2>/dev/null || true
          matched_pids="$matched_pids $pid"
          ;;
      esac
    done
    still_stopped=0
    for pid in $matched_pids; do
      if grep -Eq "^State:[[:space:]]+T" "/proc/$pid/status" 2>/dev/null; then
        echo "ERROR: collector PID $pid remains stopped (State: T)" >&2
        still_stopped=1
      fi
    done
    if [ "$still_stopped" -eq 0 ]; then
      rm -f /run/hibernaut/paused-nvml-collectors.json
    else
      echo "ERROR: keeping /run/hibernaut/paused-nvml-collectors.json because stopped collector PIDs remain" >&2
      exit 1
    fi
  '
  ```

- **Long-lived static GPU node pools (and labeled CPU-only pools that ran `hibernaut-agent-cpu`):** Uninstalling the DaemonSets stops the agents, unmounts their container mounts, and releases their `systemd-inhibit` locks. To also remove the host files that the agent created without recycling the nodes, run the following command from a privileged debug Pod or node shell on each node. It removes the 4 kubelet seccomp profiles, the `logind` drop-ins (and reloads `systemd-logind`), the `/var/lib/hibernaut/bin` and `/var/lib/hibernaut/checkpoints` mounts, and the `/run/hibernaut`, `/var/lib/hibernaut`, and `/checkpoints` directories:

  ```bash
  nsenter -t 1 -m -p -- sh -c '
    rm -f /var/lib/kubelet/seccomp/profiles/hibernaut-runtime-default.json \
          /var/lib/kubelet/seccomp/profiles/hibernaut-criu.json \
          /var/lib/kubelet/seccomp/profiles/criu-seccomp.json \
          /var/lib/kubelet/seccomp/profiles/block-iouring.json \
          /etc/systemd/logind.conf.d/99-zz-hibernaut.conf \
          /etc/systemd/logind.conf.d/99-hibernaut.conf
    systemctl kill -s HUP systemd-logind 2>/dev/null || true
    umount -l /var/lib/hibernaut/bin 2>/dev/null || true
    umount -l /var/lib/hibernaut/checkpoints 2>/dev/null || true
    rm -rf /run/hibernaut /var/lib/hibernaut /checkpoints
  '
  ```

### Step 5: Delete the GCS Snapshot Bucket (Optional)

If you created the snapshot bucket only for Hibernaut and do not need any snapshots, delete it:

```bash
gcloud storage rm --recursive "gs://${SNAPSHOT_BUCKET}"
```

Delete any other buckets that you created for Hibernaut in the same way, such as a Zonal Rapid bucket (`gs://${RAPID_BUCKET}`) or the MultiKueue shared state bucket (`gs://${SHARED_BUCKET}`). If you raised the `rapid_zonal_bytes` quota only for the evaluation, you can lower it again.

For S3-compatible storage, delete the objects under the Hibernaut prefix (`hibernaut/` by default, or your `gcs.prefix`) with your storage tool, for example `aws s3 rm "s3://<YOUR_S3_BUCKET>/hibernaut/" --recursive` for AWS S3 or `mc rm --recursive --force <MINIO_ALIAS>/<YOUR_S3_BUCKET>/hibernaut/` for MinIO, and then delete the bucket if you created it only for Hibernaut.
