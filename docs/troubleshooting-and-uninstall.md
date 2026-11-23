# Troubleshooting & Clean Uninstall Guide (`v0.1.1`)

This guide provides a symptom-to-fix diagnostic reference, upgrade notes, instructions for collecting sanitized support bundles (`hack/collect-debug.sh`, including `8s` `port-forward` readiness polling, pure-bash `/dev/tcp` fallback, and host kubelet grace summary), and the ordered clean uninstall runbook for **GKE Hibernaut** (`v0.1.1`).

---

## 1. Collect Diagnostics First (`hack/collect-debug.sh`)

Before deleting a stuck workload or uninstalling the chart, capture a timestamped, redacted diagnostic bundle (`Helm` status/values, `Hibernaut` CRs, `Pod` YAML & `describe`, `Events`, `Node` GPU/condition status, and `hibernaut-controller` / `hibernaut-agent` logs & `/metrics`):

```bash
bash ./hack/collect-debug.sh \
  --namespace "<WORKLOAD_NAMESPACE>" \
  --workload "<JOB_OR_WORKLOAD_NAME>"
```

*(Runs under `umask 077` so temporary staging directories and output `.tar.gz` archives are created owner-only `0700`/`0600`. Scrapes `hibernaut-agent` `127.0.0.1:2113/metrics` via an `8s` [`16 x 0.5s`] `port-forward` readiness poll with automatic pure-bash `/dev/tcp/127.0.0.1/2113` fallback for `--dns-endpoint` clusters or minimal shells without `curl`. Any `Authorization: Bearer ...` headers, `ya29.*` OAuth access tokens, GCS signed URLs, probe/lifecycle `httpHeaders`, `X-Hibernaut-Prestop-Token` values, dual-key `prestop-hmac-key` / `previous-prestop-hmac-key` and `manifest-hmac-key` / `previous-manifest-hmac-key` secrets, `kubectl.kubernetes.io/last-applied-configuration` annotations, Kubernetes `Secret` payloads, and Pod container `env[].value` as well as Helm `extraEnv` [`controller.extraEnv` / `agent.extraEnv`] entries outside the explicit diagnostic name allowlist are automatically redacted before archiving; `python3` with `PyYAML` is checked upfront. **Non-redacted fields warning:** `hack/collect-debug.sh` **does NOT redact** container `command` / `args`, Pod or CR `metadata.annotations` [other than `kubectl.kubernetes.io/last-applied-configuration`], or workload process command lines logged in `hibernaut-agent` logs - never pass secrets or tokens via CLI arguments or annotations, and inspect extracted files before sharing externally.)*

---

## 2. Diagnostic Reference (`Symptom -> Cause -> Fix`)

| Symptom / Event | Likely Root Cause | Verification & Resolution |
| :--- | :--- | :--- |
| **`Warning StaleHibernautCRDSchema` on `Hibernaut` CR or in `hibernaut-controller` logs** | `helm upgrade` was executed without first applying the updated `crds/hibernauts.yaml` manifest (Helm 3 does not upgrade CRDs in `crds/`), causing `kube-apiserver` to strip newly added `Hibernaut.status` fields (`abandonedSnapshots`, `gcFirstFailedAt`, `hydratedStateUID`, `restoreInterruptions`) on `/status` read-back. | Apply the updated CRD immediately (no controller restart required):<br/>`kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml`<br/>Verify `kubectl get crd hibernauts.hibernaut.gke.io -o yaml` includes `required: [spec]` and the latest `status` properties. |
| **Opted-in Pod stuck `Pending`** | 1. Namespace GPU `ResourceQuota` reached (`tester-<id>`).<br/>2. Manual GPU node pool missing `agent.nodeSelector` label (`hibernaut-enabled=true`).<br/>3. Regional GCE Spot GPU stockout on the selected `ComputeClass`. | Run `kubectl describe pod <pod>`.<br/>- Check `kubectl get resourcequota -n <ns>`.<br/>- On Helm installs, `agent.nodeSelector` propagates automatically to `ComputeClass` `nodeLabels`; for manual node pools, add `--node-labels=hibernaut-enabled=true`.<br/>- On prolonged regional Spot stockout, switch SKU (`hibernaut-spot-l4` / `hibernaut-spot-rtx-pro-6000` / `hibernaut-spot-h100`) or use MultiKueue failover. |
| **`Job` `FailedCreate` or Pod creation rejected with `forbidden: host field is not allowed` (`PodSecurity "baseline:latest"`)** | Workload namespace enforces `pod-security.kubernetes.io/enforce: baseline` without pinning `enforce-version: v1.33`. On Kubernetes `1.34+` / GKE `1.35+` (`1.36+` / `1.37+`), `KEP-4940` forbids `lifecycle.preStop.httpGet.host` under `baseline:latest` (because `kubelet` originates probes from the node host network namespace), rejecting Hibernaut's webhook-injected `127.0.0.1:18443` loopback `preStop` hook. | Pin the workload namespace Pod Security policy version to `v1.33`:<br/>`kubectl label namespace <ns> pod-security.kubernetes.io/enforce=baseline pod-security.kubernetes.io/enforce-version=v1.33 --overwrite`<br/>*(Note: [`hack/setup-tester-namespace.sh`](../hack/setup-tester-namespace.sh) [`--email <user@domain>` required] sets `enforce-version: "v1.33"` automatically; see [`docs/security-model.md` Section 4.1](./security-model.md#41-why-prestophttpget-12700118443--psa-enforce-version-v133-are-used-and-kep-4940-ssrf-risk) for the node-originated blind SSRF / `NetworkPolicy` residual and optional admission policy restriction.)* |
| **Transient `FailedCreatePodSandBox` / `CreateContainerConfigError` (`open /var/lib/kubelet/seccomp/profiles/hibernaut-runtime-default.json: no such file or directory`) on cold `0 -> 1` Spot node scale-up** | Benign `1-3 s` startup race on a freshly provisioned Spot GPU VM when kubelet attempts to create the workload sandbox right before the `system-node-critical` `hibernaut-agent` DaemonSet pod finishes writing `/var/lib/kubelet/seccomp/profiles/hibernaut-runtime-default.json`. | No manual action needed; `hibernaut-agent` writes the seccomp profile during startup and kubelet's next sync retry (`1-3 s`) starts the Pod cleanly (`restartCount == 0`). Only investigate if the error persists past `30 s` (check `kubectl -n hibernaut-system get pods -o wide` for `hibernaut-agent` on that node). |
| **Pod or `hibernaut-agent` in `ImagePullBackOff` / `ErrImagePull`** | 1. Dedicated minimal GKE node VM service account lacks `roles/artifactregistry.reader` on your Artifact Registry repository.<br/>2. `image.repository`, `image.tag`, or `image.digest` in `my-values.yaml` does not match the image built in your Artifact Registry repository. | 1. Grant `roles/artifactregistry.reader` on your Artifact Registry repository to the dedicated minimal GKE node VM service account (see [Quickstart](./quickstart.md)).<br/>2. Retrieve the exact `@sha256:...` digest from Artifact Registry (`gcloud artifacts docker images describe ... --format='value(image_summary.digest)'`) and pass **all three** `image.repository`, `image.tag=v0.1.1`, and `image.digest=sha256:...` (see [`docs/configuration.md` Section 1](./configuration.md#1-customer-poc-image--registry-override-guide)). |
| **Pod runs, but `kubectl get hibernauts` is empty (`Bypassed Fail-Open`, `hibernaut.gke.io/bypassed: "true"`, `hibernaut_webhook_bypassed_total{reason}`)** | 1. Bare Pod, missing `blockOwnerDeletion: true` on `ownerReference`, or Pod `SpecFingerprint` mismatch against parent template (`Warning UnsupportedWorkload`).<br/>2. `StatefulSet` missing `hibernaut.gke.io/allow-statefulset: "true"`.<br/>3. Multi-Pod workload (`replicas > 1` or `parallelism > 1`) without `hibernaut.gke.io/independent-tasks: "true"`, multi-Pod `PyTorchJob` (`PyTorchJob` supports single-Pod `1..8` GPU workloads only), or a `NonIndexed` (`completionMode != Indexed`) multi-pod `Job` even with `independent-tasks: "true"` (`Warning MultiNodeUnsupported`).<br/>4. Security bypass (`workload.PodRequiresSecurityBypass`): `securityContext.privileged: true`, `hostNetwork` / `hostPID` / `hostIPC`, `spec.shareProcessNamespace: true`, `hostPath` volume, `volumeMounts` covering `/`, `/etc`, `/etc/ld.so.*`, `/var`, or user-defined `volumeMounts` at `/tmp` or `/tmp/*` (note: `/etc/localtime`, `/etc/ssl/certs`, and Hibernaut's internal `/tmp/snapshot-cuda` and isolated per-container `hibernaut-tmp*` mounts are allowed), capabilities (`SYS_ADMIN`, `SYS_PTRACE`, `SYS_RAWIO`, `DAC_READ_SEARCH`, `ALL`), `procMount: Unmasked`, `seccompProfile: Unconfined` or custom non-Hibernaut `seccompProfile: Localhost`, active `ephemeralContainers`, reserved `hostPort` `18443`/`2113`, Slinky `NodeSet` / `slurmd` Pod (`Warning SlurmUnsupported`; planned for `v0.2`), or CPU-only Pod (`nvidia.com/gpu == 0`). *(GPU pods with `readOnlyRootFilesystem: true` are supported.)* | Run `kubectl describe pod <pod>` (`Events` + `hibernaut.gke.io/bypassed: "true"` annotation) and inspect `hibernaut_webhook_bypassed_total{reason}` on `hibernaut-controller:2112/metrics`. Wrap single-node non-privileged training in a `batch/v1` `Job`, single-node `JobSet`, or single-Pod Kubeflow `PyTorchJob` (`1..8` GPUs), and mount scratch volumes outside `/tmp` (for example `/workspace/scratch` or `/var/run/scratch`). For independent single-node `Indexed` `Job` or `JobSet` arrays/sweeps with `parallelism > 1` (`completionMode: Indexed`, no cross-pod gang collective state), set `hibernaut.gke.io/independent-tasks: "true"` on the `Job` / `JobSet` or Pod template annotations. |
| **`Warning StockoutAnnotationIgnored`, `Warning StockoutHoldReleaseFailed`, MultiKueue `3+` worker low-RTT ping-pong, Kueue `PyTorchJob` unqueued, or premature Kueue `PodsReadyTimeout` eviction** | 1. `hibernaut.gke.io/stockout-evict-after` was set on a plain non-Kueue `Job`, `JobSet`, or `PyTorchJob` (the annotation applies to Kueue `S2` / `S3` workloads; `LocalQueue` `stopPolicy=Hold` fires strictly on MultiKueue / `cross-cluster` workloads).<br/>2. `Warning StockoutHoldReleaseFailed` on `LocalQueue`: `controller.multiKueueStockoutHold.enabled` was downgraded to `false` (removing `localqueues` `update` RBAC) while an active `hibernaut.gke.io/stockout-hold-until` hold was still expiring.<br/>3. Across `3+` MultiKueue worker clusters, two nearby low-RTT regions are simultaneously `100%` stocked out, so worker A's default `45s` `holdDuration` expires while worker B is still waiting out its `10m` stockout timer, allowing low-RTT workers to out-race distant capacity-rich regions.<br/>4. `kubeflow.org/pytorchjob` missing from `integrations.frameworks` in `kueue-manager-config`, or workload namespace missing `LocalQueue`.<br/>5. Kueue global `waitForPodsReady.timeout` (`5m` default in some Kueue installs) expired during cold Spot GPU node scale-up + large `8-GPU` warm restore download. | 1. Remove `hibernaut.gke.io/stockout-evict-after` from non-Kueue manifests.<br/>2. Run the exact `kubectl patch localqueue` command printed in the `StockoutHoldReleaseFailed` `Event` message (and check active holds before disabling `multiKueueStockoutHold`).<br/>3. Increase `--set controller.multiKueueStockoutHold.holdDuration=5m` (and optionally lower `controller.defaultCrossClusterStockoutEvictAfter`, e.g. `"3m"`) on `3+`-worker MultiKueue fleets.<br/>4. Enable `kubeflow.org/pytorchjob` in `kueue-manager-config` and provision namespaces with `hack/setup-tester-namespace.sh --ldap <id> --email <user@domain> --with-kueue` (using separate `LocalQueue`s per GPU flavor on MultiKueue workers).<br/>5. Set **`waitForPodsReady.timeout >= 30m`** in `kueue-manager-config` for large `8-GPU` shapes (matching Hibernaut's up to `30m` / `1800 s` warm-restore budget). |
| **`hibernaut-controller` stuck `0/1 Ready` (`HTTP 503` on `/readyz`)** | Initial Workload Identity Federation STS exchange or GCS token mint failed (`/readyz` latches unready until the **first** token mint succeeds). | Inspect `kubectl -n hibernaut-system logs deploy/hibernaut-controller`. Verify `--workload-pool` is enabled on the cluster, `workloadIdentity.workloadIdentityPool` matches Fleet/project pool, and `roles/storage.objectAdmin` is granted to `hibernaut-controller-sa` & `hibernaut-agent-sa` (or pass `--set workloadIdentity.requireWorkloadIdentity=false` on VM-SA-only dev clusters). |
| **`Warning WorkloadStateHydrationFailed` (`hibernaut_workload_state_sync_failures_total{component="hydrate"}`) & Pod admission retried (`500 Internal Server Error`)** | `hibernaut-controller` hit a transient GCS or `kube-apiserver` error (`503`, `429`, `403`, or timeout) while hydrating `WorkloadState` (`state.json`), verifying a committed snapshot's `gcs-index.json`, or persisting initial `Hibernaut` `/status`. Admission fails closed (`HTTP 500`) so `job-controller` retries with backoff without rolling `N -> N-1` or wiping progress to step-0 `ColdRestart`. | Inspect `kubectl describe job <job>` / `kubectl describe hibernaut <name>` for the `WorkloadStateHydrationFailed` `Event` message and check `hibernaut-controller` logs. Verify `roles/storage.objectAdmin` on `gcs.bucket` / `gcs.localBucket`, matching `HIBERNAUT_MANIFEST_HMAC_SECRET_NAME` / `hibernaut-internal-auth` HMAC keys across MultiKueue clusters, and GCS endpoint reachability. |
| **`Warning WorkloadStateSyncFailed` (`hibernaut_workload_state_sync_failures_total{component="controller"\|"agent"}`) or `OrphanSweepFailed`** | 1. Missing `roles/storage.objectAdmin` (`storage.objects.create/delete/list`) on `gcs.bucket` / `gcs.localBucket`, bucket deleted, or transient GCS outage.<br/>2. `OrphanSweepFailed` with `Skipping orphan snapshot sweep across all buckets: ReferencedWorkloadSnapshots failed on ... bucket gs://<bucket>: ... signed with untrusted keyId`: a `workloads/<logicalKey>/state.json` in `gcs.bucket`, `gcs.localBucket`, or a peer `gcs.allowedBuckets` entry was signed by another cluster whose manifest HMAC key this cluster does not trust. The sweep fails closed across **all** buckets until the object is re-signed with a trusted key, removed, or its GCS object `updated` time is older than `7d` (or `controller.failedSnapshotTTLHours`, if longer). | 1. Check the `Event` message on `kubectl describe hibernaut <name>` or `-n hibernaut-system`. Verify bucket existence and IAM bindings for both `hibernaut-controller-sa` and `hibernaut-agent-sa`.<br/>2. Share the same manifest HMAC key set across every cluster that reads or writes a shared or peer bucket ([Quickstart Section 5.2](./quickstart.md#52-multikueue-cross-region-setup-s3-kueuex-k8siov1beta2), live zero-restart rotation via `hibernaut-manifest-hmac`), or delete the stale foreign-signed `state.json` named in the `Event` after confirming no live workload still needs it. |
| **Elevated Control-Plane Health Counters (`hibernaut_k8s_client_requests_total`, `hibernaut_events_dropped_total`, `hibernaut_capacity_advisor_errors_total`)** | 1. `hibernaut_k8s_client_requests_total{component,status_class}` shows `429` / `5xx` / `4xx_auth` / `timeout` on `controller`, `webhook`, or `agent` `kube-apiserver` traffic.<br/>2. `hibernaut_events_dropped_total > 0`: async Event queue saturated (`> 1,024` pending Events) or `Events.Create` rejected by `kube-apiserver`.<br/>3. `hibernaut_capacity_advisor_errors_total > 0`: cold-cache GCE Capacity Advisor (`/compute/beta/.../advice/capacity`) call failed (pods still schedule normally via `ComputeClass` priority order). | Scrape `:2112/metrics` (`hibernaut-controller`) and `:2113/metrics` (`hibernaut-agent`), or inspect `metrics/*.txt` in `hack/collect-debug.sh`. For `4xx_auth` on Capacity Advisor, verify `compute.advice.capacity` permission on `hibernaut-controller-sa`; for `429`/`5xx`/`hibernaut_events_dropped_total`, check `kube-apiserver` API Priority and Fairness (APF) latency. |
| **`Warning CrossClusterBucketUnset`** | Pod opted into `hibernaut.gke.io/cross-cluster: "true"` (MultiKueue), while Helm was configured with `gcs.localBucket` only and `gcs.bucket=""`. | Set `--set gcs.bucket=<SHARED_MULTIKUEUE_BUCKET>` across all MultiKueue worker clusters so cross-cluster `WorkloadState` pointers are shared. |
| **`ValidatingAdmissionPolicy` (`hibernaut-pod-annotation-guard` or `hibernaut-spec-guard`) denies `kubectl annotate pod` or `kubectl patch hibernaut`** | Non-system user attempted to write internal `hibernaut.gke.io/*` annotations directly onto a `Pod` (blocked by `hibernaut-pod-annotation-guard`) or attempted to create a `Hibernaut` CR or modify `Hibernaut.spec` (blocked by `hibernaut-spec-guard`). | Annotate `metadata.annotations` on the **`Hibernaut` CR** with literal `true` instead:<br/>`kubectl annotate hibernaut -n <ns> <name> hibernaut.gke.io/trigger-preemption=true --overwrite`<br/>*(To change `fallback-policy`, update the annotation on your parent `Job` / `JobSet` / `PyTorchJob` template and recreate the workload.)* |
| **`Warning PrestopLiveGetFailed` (`hibernaut_prestop_live_get_failures_total`)** | During `/prestop`, informer cache showed `DeletionTimestamp == nil` and the `2 s` quorum `Pods(ns).Get` refresh to `kube-apiserver` timed out or failed. Agent fails safe without using the prestop token alone as proof of deletion. | Check `kube-apiserver` connectivity / latency from the GPU node and ensure `hibernaut-agent-sa` RBAC has `get`/`list`/`watch` on `pods`. |
| **`Warning KubeletShutdownGraceTooShort` (`hibernaut_kubelet_grace_insufficient == 1`)** | GPU node pool was created manually without `--system-config-from-file=deploy/cluster/system-config.yaml` (defaulting to `30 s / 15 s` = `15 s` non-critical grace instead of `120 s / 5 s`, leaving `nonCrit - 2 s = 13 s` Spot capture budget). | Recreate or update the GPU node pool using a Hibernaut `ComputeClass` (`120 s / 5 s` built in) or pass `--system-config-from-file=deploy/cluster/system-config.yaml`. |
| **`NVMLCollectorsPaused` / `NVMLCollectorsSkipped` on `A100-SXM4-80GB` (`a2-ultragpu-*`)** | Expected behavior of `agent.pauseNvmlCollectors=auto` (`hibernaut-spot-a100-80gb` [`a2-ultragpu-1g/2g/4g/8g`] is **Experimental / Preview**, live-verified on `a2-ultragpu-1g` under `simulate-maintenance-event` on Spot VMs and backed by `6/6` simulated-eviction warm-restore cycles with `0` bit errors and `0` Xids on `a2-ultragpu-8g` `NVSwitch` in the `v0.1.0-rc.1` baseline plus `40` `dcgm-exporter` NVML pause/resume validation cycles on `a2-ultragpu-1g`), which pauses `dcgm-exporter` / `nvidia-metrics-collector` / `gke-metrics-collector` during `A100 80GB` CUDA checkpoint/restore to guard against R580 GSP `Xid 119 / Xid 62` timeouts. If collector `livenessProbe` or active `startupProbe` windows (`(failureThreshold - 1) * periodSeconds + timeoutSeconds`) are `< 75 s`, the agent emits `Warning NVMLCollectorsSkipped` on the `Node`. | Verify matching `NVMLCollectorsResumed` `Event` arrives within `< 75 s` (`hibernaut-agent` also sends `SIGCONT` automatically on `SIGTERM` shutdown). Only if testing a newer driver where GSP polling is fixed and you want continuous metrics, set `--set agent.pauseNvmlCollectors=off`. |
| **`Warning ColdRestartFallback`: `gpu-model` / `gpu-count` / `mig-slice` or `NVSwitch` topology mismatch, or `Warning IncompatibleAcceleratorFallback` after `3m` `Pending`** | Custom `ComputeClass` mixed multiple GPU architectures (for example `L4` and `RTX PRO 6000` / `A100`), GPU count changed, MIG slices were enabled, or an `a2-ultragpu` workload hopped between `a2-ultragpu-1g` (`non-NVSwitch`) and `a2-ultragpu-2g/4g/8g` (`NVSwitch`). When a warm-restore Pod with `status.incompatibleAccelerators` (`NotIn` `nodeAffinity`) remains `Pending` (`Unschedulable`) past `HIBERNAUT_INCOMPATIBLE_ACCEL_PENDING_TIMEOUT` (default `3m`), `hibernaut-controller` emits `Warning IncompatibleAcceleratorFallback` and either recreates the Pod for step-0 `ColdRestart` (`ColdRestart`) or transitions to `Failed` (`failureReason: IncompatibleAcceleratorUnschedulable` under `Fail`). | Use homogeneous single-architecture `ComputeClass` definitions (`hibernaut-spot-l4`, `hibernaut-spot-h100`, etc.) and never mix GPU families inside one `ComputeClass`. On `hibernaut-spot-a100-80gb`, pin `node.kubernetes.io/instance-type: a2-ultragpu-1g` for `1-GPU` workloads so `non-NVSwitch` and `NVSwitch` shapes never mix. |
| **`Warning ColdRestartFallback` on CUDA Graphs with Multi-GPU P2P, IPC, or NVLS Multicast** | Workload captured a `CUDAGraph` (`torch.cuda.CUDAGraph` / `cuGraphInstantiate*`) alongside cross-GPU P2P (`peer_access_granted`), IPC (`shared`), or NVLS multicast (`cuMulticastCreate` / `cuMulticastBindMem`) buffers, which fail closed during `CuInterpose` inspection to `ColdRestart`. | Private `CUDAGraph` allocations warm-restore cleanly. When combining CUDA Graphs with NCCL on multi-GPU `H100`, `H200`, or `B200` shapes, export **`NCCL_NVLS_ENABLE=0`** in the workload container `env` so NCCL does not bind NVLS multicast buffers alongside graph capture. |
| **`Warning PendingPodNotRecreated`** | A replacement Pod stayed `Pending` (`Unschedulable`) with hard hostname avoidance past `HIBERNAUT_ANTIAFFINITY_RELAX_AFTER` (default `30s`) or hard `NotIn` `status.incompatibleAccelerators` `nodeAffinity` past `HIBERNAUT_INCOMPATIBLE_ACCEL_PENDING_TIMEOUT` (default `3m`), and the Pod has no controller owner so `hibernaut-controller` never deletes it. | Delete and recreate the Pod manually, or run the workload under a `Job`, `JobSet`, or `PyTorchJob` controller, whose stuck replacement Pods `hibernaut-controller` recreates automatically. |
| **`Hibernaut` stays `Terminating` with `hibernaut.gke.io/gcs-cleanup`, `Warning GCSCleanupIncomplete`, or `Warning GCSCleanupPeerBucketSkipped`** | Deleting `WorkloadState` (`state.json`) or a recorded snapshot in one of this cluster's **owned** buckets (`gcs.bucket` / `gcs.localBucket`) returned a non-`NotFound` error (`5xx`, `429`, or `403`). `hibernaut-controller` retries with per-UID exponential backoff (`2s -> 5m` cap) up to `HIBERNAUT_GC_MAX_RETRY_AGE` (default `1h`) before emitting `Warning GCSCleanupIncomplete` with exact `gs://...` paths and releasing the finalizer. Errors deleting snapshots in read-only peer `gcs.allowedBuckets` (`403` / `404`) emit `Warning GCSCleanupPeerBucketSkipped` without blocking finalizer removal. | Transient errors on owned buckets clear automatically with backoff. For persistent `403`s on owned buckets, grant `hibernaut-controller-sa` `roles/storage.objectAdmin` on `gcs.bucket` and `gcs.localBucket` (`roles/storage.objectViewer` suffices on peer `gcs.allowedBuckets`). |
| **`Warning CuInterposeVersionSkew` & Fast `< 0.5s` Preflight `ColdRestartFallback`** | Upgrading across releases or release-candidate digests that modify `CuInterpose` (`libcuinterpose.so` / `libcuinterpose_core.so`, for example `v0.1.0 -> v0.1.1`, `v0.1.1-rc.1 -> v0.1.1-rc.2 -> v0.1.1-rc.3`, rolling back `v0.1.1 -> v0.1.0`, or running mixed Hibernaut digests across MultiKueue worker clusters) while GPU pods injected by the previous build are already running. | Expected one-time upgrade transition: already-running GPU pods continue running undisturbed until their next preemption, at which point `GatePreflight` (`< 0.5s` `4 KiB` `manifest.yaml` header check, **`0` wasted snapshot chunk downloads**) triggers a clean one-time `ColdRestartFallback` resuming from the workload's latest application-level checkpoint. Subsequent preemptions warm-restore normally (upgrade all MultiKueue worker clusters together so cross-cluster restores match `CuInterpose` identity). |
| **`Warning ColdRestartFallback`: `kernel-version`, `driver-version` / `driver-minimum`, or `image-digest` (`container-image`) mismatch** | 1. Cross-region MultiKueue worker pools or node pools are on staggered GKE release-channel patch waves (`RAPID` / `REGULAR` rolling out `6.8.0-1062-gke` / `580.65` in one region while another region runs `6.8.0-1066-gke` / `580.178`), or target GPU node runs an NVIDIA driver older than `R580+`. `GatePreflight` catches the kernel/driver ABI skew in `< 6s` (`0` wasted chunk downloads) and safely falls back to `ColdRestart`.<br/>2. Workload image uses a mutable tag (`:latest`) that resolved to a different `@sha256` digest on the replacement node. | 1. Standardize GPU node pools on GKE-managed `R580+` drivers (`ComputeClass` defaults) and align GKE node pool patch versions (or coordinate maintenance exclusions) across all MultiKueue worker clusters in a `MultiKueueConfig`.<br/>2. Pin training container images by immutable `@sha256:...` digest. |
| **Eviction-time checkpoint capture fails (`Warning SnapshotFailed`, `ENOSPC` staging `tmpfs` exhaustion, or Spot `107 s` deadline exceeded)** | Node staging `tmpfs` (`/checkpoints`) + `/ephemeral-staging` ran out of space, or total state exceeded the `~107 s` GCE Spot capture budget under regional GCS upload variance. If an eviction-time capture fails (for example because the node's staging `tmpfs` is full), the training process exits after returning a structured error and the replacement Pod resumes from the previous (`N-1`) committed snapshot, or cold-restarts according to `fallback-policy` if none exists. | Size workload host RAM within the GCE Spot safe operating envelope in [`docs/known-issues.md` Section 4](./known-issues.md#4-9-sku-state-sizing-guide-against-the-107-s-gce-spot-preemption-budget) (for example `<= 650 GiB` host RAM on `8x H100`, `<= 24 GiB` steady-state RAM when landing on `g2-standard-8`), keep `agent.ephemeralStaging.enabled: true`, and verify zero corrupt manifests (`lastSnapshotID` remains pinned to the prior verified `N-1` commit). |
| **Multi-GPU `mp.spawn` or single-node `Ray` bounce-buffer sizing under tight `limits.memory`** | In `v0.1.1+`, `cuinterpose-coordinator` automatically counts active carrier-bearing GPU processes (`active_peers` -> `DYNAMIC_PEER_COUNT`, `1..64` ranks) on every checkpoint and restore pass and enforces a safety floor `max(explicit_env, active_peers)`, so `torch.multiprocessing.spawn` (`mp.spawn`) and single-node `Ray` (`ray.init(num_gpus=N)`) divide cgroup bounce headroom automatically even if `LOCAL_WORLD_SIZE` is unset or under-set. A memory OOM on `v0.1.1+` indicates steady-state workload RSS plus minimum bounce floor (`16-128 MiB`/rank) exceeds `limits.memory` when `agent.relaxMemcgOnEvacuate: false` (or an explicit `CUINTERPOSE_SIDECAR_WINDOW_MIB` override was set too high). | Keep `agent.relaxMemcgOnEvacuate: true` (default) or leave at least `>= 4-8 GiB` cgroup headroom above steady-state multi-rank RSS, never set `LOCAL_WORLD_SIZE` / `NPROC_PER_NODE` below active GPU process count, and remove oversized `CUINTERPOSE_SIDECAR_WINDOW_MIB` overrides. |
| **`Warning ColdRestartFallback`: `/usr/local/nvidia` (`libcuda.so.1`) or `mount` provenance failure** | 1. Longest-prefix `(dev, ino)` provenance check on `/usr/local/nvidia/lib64` (`libcuda.so.1`), agent `/snapshot-binaries`, or `/tmp/snapshot-cuda` failed (for example operator-managed `gpu-operator` drivers instead of GKE `/home/kubernetes/bin/nvidia`, or container mount shadowing).<br/>2. Externalized dataset CSI/NFS mount present at capture is missing on the replacement Pod. | 1. Use GKE-managed NVIDIA drivers (`/home/kubernetes/bin/nvidia` -> `/usr/local/nvidia`) and never shadow `/usr/local/nvidia` or `/tmp/snapshot-cuda` inside the container.<br/>2. Verify all CSI/GCSFuse/NFS volumes mount cleanly in the target zone before container restore. |
| **`Warning ColdRestartFallback` or capture/restore refusal: missing `cgroup v2` unified hierarchy** | GPU node runs legacy `cgroup v1` hierarchy instead of unified Linux `cgroup v2` (`cgroup.freeze` and `memory.max` unavailable). | Use modern GKE `1.35+` / `1.36+` `COS_CONTAINERD` or `UBUNTU_CONTAINERD` node images with unified `cgroup v2` enabled (default on GKE `1.34+`). |
| **`Warning ColdRestartFallback`: `post_restore_crash` within `60 s` window (`3`-strike cap / `postRestoreCrashCount`)** | Restored workload process exited non-zero within `60 s` after warm restore completed (`hibernaut_fallback_cold_restarts_total{reason="post_restore_crash"}`), exhausting bounded retries (`3`-strike post-restore crash cap across `N -> N-1 -> ColdRestart`). Common cause: application crashes on a stale external TCP database/RPC socket after Pod IP change. | Inspect `kubectl logs <pod> --previous` and `status.lastColdRestartReason` on the `Hibernaut` CR. Configure external dataset/logging/RPC clients with automatic retry/reconnect on transient socket reset after Pod IP change. |
| **`Warning ColdRestartFallback`: `900 s` `snapshot-restore-proxy` timeout or warm-restore deadline exceeded** | Replacement Pod waited longer than the `900 s` `snapshot-restore-proxy` control sentinel timeout, or exceeded the agent restore budget (`max(300s, min(1800s, 90s + tmpfsGiB / 3.5 + spilledMiB / 100))`), due to regional GCS throttling, slow spillover disk throughput, or unready `hibernaut-agent` on the node. | Verify `hibernaut-agent` is `Running` on the target node (`kubectl -n hibernaut-system get pods -o wide`), confirm the GCS bucket is co-located in the **same region** as GPU nodes with `gVNIC` enabled, and lower `HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS` (or raise `agent.restoreTimeoutSeconds`) if staging spills onto slow disks. |
| **`Warning FallbackFailHalted` & replacement Pod rejected (`403 Forbidden`)** | Workload opted into `hibernaut.gke.io/fallback-policy: "Fail"` and checkpoint or bounded restore retries failed (`Hibernaut.status.phase == "Failed"`). Parent `Job`/`JobSet`/`PyTorchJob` is suspended intentionally rather than cold-restarting from step 0 (on `hibernaut.gke.io/independent-tasks: "true"` `Indexed` `Job`/`JobSet` sweeps, only the failed task index is isolated while sibling tasks continue). | Collect logs with `hack/collect-debug.sh`, inspect `status.message` on the `Hibernaut` CR, then delete and recreate the parent `Job`/`JobSet`/`PyTorchJob` (a new parent UID resets the halted state while `24h` failed-snapshot retention is preserved). |
| **`hibernaut-agent` CrashLoopBackOff with `bind: address already in use` (`127.0.0.1:18443`)** | Duplicate `hibernaut-agent` DaemonSet installed on the same cluster (for example raw `install.yaml` applied alongside Helm). | Check `kubectl get ds -A \| grep hibernaut` and remove the duplicate non-Helm DaemonSet/manifest resources. |

### 2.1 Safe Helm Upgrade Recipe (Upgrading to `v0.1.1`)

1. **Apply the updated CRD before running `helm upgrade`** (because Helm 3 does not upgrade `crds/`; skipping this triggers `Warning StaleHibernautCRDSchema` when new status fields are pruned on `/status` writes):
   ```bash
   kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
   ```
2. **Do NOT use `--reuse-values`; upgrade with `-f my-values.yaml` (Primary Recommended) or `--reset-then-reuse-values` (Secondary Alternative, Helm `>= 3.14`):**
   - Passing `--reuse-values` pins the previous release's `image.tag` and `image.digest` and silently keeps old `hibernaut-controller` and `hibernaut-agent` pods running!
   - **Primary Recommended Command (`-f my-values.yaml`):** Update `image.repository`, `image.tag` (`v0.1.1`), and `image.digest` in `my-values.yaml`, then run:
     ```bash
     helm upgrade gke-hibernaut ./deploy/charts/gke-hibernaut -n hibernaut-system -f my-values.yaml
     ```
   - **Secondary Inline-Values Alternative (`--reset-then-reuse-values`, Requires Helm `>= 3.14`):**
     ```bash
     helm upgrade gke-hibernaut ./deploy/charts/gke-hibernaut -n hibernaut-system \
       --reset-then-reuse-values \
       --set image.repository="us-central1-docker.pkg.dev/<YOUR_GCP_PROJECT_ID>/gke-hibernaut/gke-hibernaut" \
       --set image.tag=v0.1.1 \
       --set image.digest="sha256:<YOUR_BUILT_IMAGE_DIGEST>"
     ```
3. **Verify Post-Upgrade Pod `imageID` Digests:**
   ```bash
   kubectl get pods -n hibernaut-system -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.containerStatuses[0].imageID}{"\n"}{end}'
   ```
4. **In-Place `CuInterposeVersionSkew` Recovery:**
   - Any in-place upgrade across releases or release-candidate digests that changes `CuInterpose` (`libcuinterpose.so` / `libcuinterpose_core.so`, such as `v0.1.0 -> v0.1.1`, `v0.1.1-rc.1 -> v0.1.1-rc.2 -> v0.1.1-rc.3`, rolling back `v0.1.1 -> v0.1.0`, or running mixed digests across MultiKueue worker clusters) causes `hibernaut-agent` to emit a **`CuInterposeVersionSkew` `Warning` `Event`** on already-running GPU pods and recover via a fast (`< 0.5s` `4 KiB` `manifest.yaml` preflight) **one-time `ColdRestartFallback`** on their next preemption (with **`0` wasted snapshot chunk downloads**), resuming from their latest application-level checkpoint. Upgrade all MultiKueue worker clusters together before cross-cluster failover.

---

## 3. Ordered Clean Uninstall Runbook

Follow these steps **in exact order** so `Hibernaut` finalizers (`hibernaut.gke.io/gcs-cleanup`) purge GCS snapshots cleanly and any MultiKueue `LocalQueue` stockout cooldowns expire before the controller is removed.

### Step 1: Delete Opted-In Workloads (`--wait=true`), Check MultiKueue `LocalQueue` Holds & Verify `Hibernaut` CRs Drain
Delete active opted-in workloads across evaluation namespaces first with `--wait=true` while `hibernaut-controller` is still running so `hibernaut.gke.io/gcs-cleanup` finalizers finish purging GCS objects before `helm uninstall` (on MultiKueue setups, annotate active `Hibernaut` CRs with `hibernaut.gke.io/purge-on-delete="true"` before deleting parent jobs on the manager so worker mirror deletion skips failover checkpointing; delete parent operator workloads such as `jobsets` and `pytorchjobs` **before** child `jobs,statefulsets` so `jobset-controller` never recreates child `Job`s during teardown, and keep optional third-party CRDs in separate commands so `kubectl` never aborts deleting core `jobs` when an optional CRD is not installed on the cluster):

```bash
# List all active Hibernaut CRs cluster-wide:
kubectl get hibernauts -A

# Delete optional parent ecosystem CRD workloads first (safe when optional CRDs are absent):
kubectl delete jobsets -n tester-alice --all --wait=true 2>/dev/null || true
kubectl delete pytorchjobs -n tester-alice --all --wait=true 2>/dev/null || true

# Delete core batch/stateful workloads in each test namespace (example: tester-alice):
kubectl delete jobs,statefulsets -n tester-alice --all --ignore-not-found --wait=true

# Delete any remaining Kueue Workload objects (safe when Kueue CRD is absent):
kubectl delete workloads.kueue.x-k8s.io -n tester-alice --all --wait=true 2>/dev/null || true

# Ensure any remaining pods or Hibernaut CRs in the namespace are drained completely (--wait=true):
kubectl delete pods -l hibernaut.gke.io/enabled=true -n tester-alice --ignore-not-found --wait=true
kubectl delete hibernauts --all -n tester-alice --ignore-not-found --wait=true

# Confirm zero Hibernaut CRs remain across all namespaces:
kubectl get hibernauts -A

# On Kueue / MultiKueue clusters, verify no LocalQueue is currently mid-hold
# (if HOLD_UNTIL is non-empty, wait <= holdDuration [45s default, up to 5m] for hibernaut-controller to clear it before Step 2):
kubectl get localqueues -A -o custom-columns='NAMESPACE:.metadata.namespace,NAME:.metadata.name,STOP_POLICY:.spec.stopPolicy,HOLD_UNTIL:.metadata.annotations.hibernaut\.gke\.io/stockout-hold-until' 2>/dev/null || true
```

*(If a `Hibernaut` CR is ever wedged in `Terminating` after its GCS bucket was already deleted manually, clear its finalizer with `kubectl patch hibernaut -n <ns> <name> --type=merge -p '{"metadata":{"finalizers":null}}'`.)*

### Step 2: Uninstall the Helm Release

```bash
helm uninstall gke-hibernaut --namespace hibernaut-system
kubectl delete namespace hibernaut-system --ignore-not-found
```

### Step 3: Remove Retained CRD & Any Raw-Manifest Cluster-Scoped Resources
By design, Helm v3 does not delete CRDs in `crds/` on `helm uninstall` (and raw `kubectl apply -f deploy/manifests/...` installs may also leave cluster-scoped objects):

```bash
# Remove the Hibernaut CRD (only after Step 1 confirmed zero Hibernaut CRs remain):
kubectl delete crd hibernauts.hibernaut.gke.io --ignore-not-found

# Verify no leftover webhook, ValidatingAdmissionPolicy, RBAC, or ComputeClass objects remain:
kubectl delete mutatingwebhookconfiguration hibernaut-webhook --ignore-not-found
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

*(Also delete any `tester-<id>` namespaces created during evaluation via `kubectl delete namespace tester-<id>`.)*

### Step 4: Host GPU Node & NVML Collector Cleanup (Automatic for `ComputeClass` Pools; Optional for Long-Lived Static Pools)
- **`ComputeClass` / Autoscaled Spot Node Pools:** Once test workloads are deleted in Step 1, GKE's cluster autoscaler terminates idle Spot GPU VMs automatically within ~10 minutes, reclaiming all node-local state.
- **Paused NVML Telemetry Collector Recovery:** `hibernaut-agent` automatically sends starttime-verified `SIGCONT` to any paused NVML telemetry collectors (`dcgm-exporter`, `nvidia-metrics-collector`, `gke-metrics-collector`) and cleans up `/run/hibernaut/paused-nvml-collectors.json` on `SIGTERM` shutdown. If an agent pod on a long-lived static `A100-SXM4-80GB` node was ever forcibly `SIGKILL`ed and uninstalled mid-pause, resume collectors manually from a privileged debug pod on that node (matching `/proc/<pid>/exe` symlinks and `/proc/<pid>/cmdline` rather than 15-char truncated `/proc/<pid>/comm`, and removing the state file only after verifying zero matched collector PIDs remain in `State: T`):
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
- **Long-Lived Static GPU Node Pools (if `hibernaut-agent` ran on persistent nodes):** Uninstalling the DaemonSet stops `hibernaut-agent`, unmounts its container mounts, and releases active `systemd-inhibit` FD locks automatically. If you want to scrub all static host directories, the `4` kubelet seccomp profiles, the `/var/lib/hibernaut/bin` bind mount, and the `logind` drop-in immediately without recycling the nodes, run a one-shot privileged cleanup job or node command removing:
  - `/var/lib/kubelet/seccomp/profiles/hibernaut-runtime-default.json`, `/var/lib/kubelet/seccomp/profiles/hibernaut-criu.json`, `/var/lib/kubelet/seccomp/profiles/criu-seccomp.json`, and `/var/lib/kubelet/seccomp/profiles/block-iouring.json`
  - `/etc/systemd/logind.conf.d/99-zz-hibernaut.conf` and `/etc/systemd/logind.conf.d/99-hibernaut.conf` (followed by `systemctl kill -s HUP systemd-logind`)
  - `/var/lib/hibernaut/bin` mount (`umount -l /var/lib/hibernaut/bin 2>/dev/null || true` and `umount -l /var/lib/hibernaut/checkpoints 2>/dev/null || true`), followed by `/run/hibernaut`, `/var/lib/hibernaut`, and `/checkpoints`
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
If the GCS snapshot bucket was created exclusively for Hibernaut evaluation and no snapshots need to be retained:

```bash
gcloud storage rm --recursive "gs://${SNAPSHOT_BUCKET}"
```
