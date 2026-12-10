# Support Matrix, Sizing Guide, Known Issues & FAQ (`v0.2.0`)

This page lists the hardware, workload, and storage configurations that Hibernaut supports, a sizing guide for the GCE Spot preemption budget, operational guardrails, known limitations, planned areas of work, and answers to frequently asked questions.

---

## 1. Tested Platform Baseline, Hardware & Workload Support Matrix

**Tested Platform Baseline:** GKE Standard 1.37 on Ubuntu (Linux 6.8) and Container-Optimized OS (Linux 6.18) containerd node images, with NVIDIA R570 or later drivers (R580 or later on GKE). S3-compatible storage (`storage.provider=s3`) is also available for clusters that cannot use Cloud Storage; see [section 3.3](#33-known-limitations) for its verification scope.

### 1.1 Hardware Support & Datacenter (`SM >= 8.0`) Spot Verification Matrix

Hibernaut requires NVIDIA datacenter GPUs with compute capability (SM) 8.0 or later. The following table lists each GKE Spot GPU machine family, its turnkey ComputeClass, and the `v0.1.2` measurements ([`benchmarks.md`](./benchmarks.md#21-results-by-machine-type) has the full data):

| Machine family and GPU | Turnkey ComputeClass | Status | Verification |
| :--- | :--- | :--- | :--- |
| G2: NVIDIA L4 (`g2-standard-*`, 1 to 8 GPUs) | `hibernaut-spot-l4` | Supported | 1, 4, and 8 GPUs verified on Spot VMs. 8x L4: 169.3 GiB VRAM-Max saved in 27.75 s and restored in 33.68 s; real Spot save 26.86 s. |
| G4: NVIDIA RTX PRO 6000 Blackwell (`g4-standard-*`, 1 to 8 GPUs) | `hibernaut-spot-rtx-pro-6000` | Supported | 1, 2, 4, and 8 GPUs verified. 8 GPUs: 665.0 GiB in 56.33 s / 49.48 s; real Spot save 67.80 s; 1,119.0 GiB VRAM+RAM-Max saved in 96.25 s. |
| A2 High: NVIDIA A100 40GB (`a2-highgpu-*`, 1 to 8 GPUs) | `hibernaut-spot-a100` | Supported | 1, 2, and 8 GPUs verified. 8 GPUs: 292.3 GiB in 46.60 s / 60.85 s; real Spot save 44.41 s; 528.3 GiB saved in 76.33 s. |
| A2 Mega: 16x NVIDIA A100 40GB (`a2-megagpu-16g`) | `hibernaut-spot-a100-mega` | Supported | 582.4 GiB in 91.97 s / 152.45 s; real Spot save 94.97 s (12.0 s margin); 1,054.4 GiB VRAM+RAM-Max is eviction only. |
| A2 Ultra: NVIDIA A100 80GB (`a2-ultragpu-*`, 1 to 8 GPUs) | `hibernaut-spot-a100-80gb` | Experimental | 1 and 8 GPUs verified in `v0.1.1` (not re-measured in `v0.1.2`; Spot capacity unavailable). 8 GPUs: 558.3 GiB in 80.79 s / 117.65 s; real Spot save 93.47 s with `agent.pauseNvmlCollectors=auto`. See [section 3.1](#31-experimental-hibernaut-spot-a100-80gb-a2-ultragpu---agentpausenvmlcollectorsauto). |
| A3 High: NVIDIA H100 80GB (`a3-highgpu-*`, 1 to 8 GPUs) | `hibernaut-spot-h100` | Supported | 1 and 8 GPUs verified. 8 GPUs: 564.7 GiB in 48.05 s / 58.22 s; real Spot save 51.90 s; 1.42 TiB VRAM+RAM-Max is eviction only. |
| A3 Mega: 8x NVIDIA H100 80GB Mega (`a3-megagpu-8g`) | `hibernaut-spot-h100-mega` | Supported | 562.7 GiB in 50.68 s / 57.16 s; real Spot save 47.51 s; 1.42 TiB saved in 113.60 s (eviction only). |
| A3 Ultra: 8x NVIDIA H200 141GB (`a3-ultragpu-8g`) | `hibernaut-spot-h200` | Supported | 969.7 GiB in 66.59 s / 69.85 s; real Spot save 66.29 s; 2.24 TiB VRAM+RAM-Max is eviction only. |
| A4 High: 8x NVIDIA B200 180GB (`a4-highgpu-8g`) | `hibernaut-spot-b200` | Supported | 1.20 TiB (1,232.6 GiB) in 89.01 s / 105.58 s; real Spot save 87.57 s (19.4 s margin); 3.01 TiB VRAM+RAM-Max is best effort and eviction only. |
| N1: NVIDIA T4 (`n1-standard-*`, SM 7.5) | None | Not supported | `cuda-checkpoint` requires SM 8.0 or later. Hibernaut falls back to a cold restart (`IncompatibleAcceleratorFallback`). |

### 1.2 Workload, Storage & Confinement Matrix

The following table summarizes support for workload types, storage, and platforms:

| Capability | Status | Notes |
| :--- | :--- | :--- |
| Checkpoint storage on Cloud Storage: regional, multi-regional, and Zonal Rapid Storage buckets | Supported | `storage.provider: "gcs"` is the default. `gcs.protocol: "auto"` switches to the XML API for zonal buckets without the `storage.buckets.get` permission. See [`storage.md`](./storage.md). |
| Checkpoint storage on S3-compatible services (`storage.provider: "s3"`) | Supported, verified with MinIO | Static credentials from a Kubernetes Secret; no Google Cloud API calls. See [section 3.3](#33-known-limitations) for the verification scope. |
| `batch/v1` Job, single-node JobSet, single-Pod Kubeflow PyTorchJob, Kueue Pod and PodGroup, and custom owners with `hibernaut.gke.io/workload-key` | Supported | 1 to 8 GPUs per Pod (16 on `a2-megagpu-16g`). For Jobs with `podReplacementPolicy: Failed`, set `restartPolicy: Never`. See [`workloads.md`](./workloads.md). |
| Indexed Job and JobSet sweeps (`completionMode: Indexed` and `hibernaut.gke.io/independent-tasks: "true"`) | Supported | Independent single-node tasks with one `Hibernaut` resource per index. `NonIndexed` sweeps are bypassed. See [`workloads.md`](./workloads.md#indexed-job-and-jobset-sweeps). |
| Single-cluster Kueue with `WorkloadPriorityClass` preemption | Supported | Kueue 0.19.10 or later (`v1beta2`), and `waitForPodsReady.timeout` of at least 30m. See [`preemption.md`](./preemption.md#kueue-priority-preemption). |
| MultiKueue cross-region continuation (Job, JobSet, single-Pod PyTorchJob) | Supported | Shared `gcs.bucket`, regional `gcs.localBucket`, peer `gcs.allowedBuckets`, and a shared HMAC Secret. See [`multikueue.md`](./multikueue.md). |
| Multi-process launchers (`torchrun`, `mp.spawn`, single-node Ray, up to 64 GPU processes) | Supported | No configuration needed. Never set `LOCAL_WORLD_SIZE` or `NPROC_PER_NODE` below the number of GPU processes. |
| Persistent volumes: Filestore (RWX), Persistent Disk (RWO, including `subPath`), and read-only Cloud Storage FUSE | Supported | Prefer RWX: an RWO disk must detach from the preempted VM first (48 s to 314 s observed, `RWOPVCAttachDelayWarning`). Pod-local `emptyDir` volumes are also supported. |
| Plain kube-scheduler `PriorityClass` preemption | Experimental | See [`preemption.md`](./preemption.md#priorityclass-preemption-experimental). |
| Opted-in StatefulSet (`hibernaut.gke.io/allow-statefulset: "true"`) | Experimental | Each ordinal is an independent single-node workload. See [`workloads.md`](./workloads.md#statefulset-experimental). |
| DWS Flex-Start ComputeClasses (`computeClasses.flexStartClasses` or `computeClasses.flexStartFallback`) | Experimental | Renders or appends Flex-Start priority rules for DWS Flex-Start workloads. See [`configuration.md`](./configuration.md#27-turnkey-gke-custom-compute-classes-computeclasses---14-keys). |
| Managed Lustre and writable Cloud Storage FUSE | Not yet supported | Writable FUSE mounts need application `fsync` or `close` for remote durability, because `syncfs(2)` only flushes the local page cache on FUSE. |
| Kubeflow Trainer v2 `TrainJob` (`trainer.kubeflow.org/v1alpha1`) | Not yet supported | Use a PyTorchJob, Job, JobSet, or a custom owner with `hibernaut.gke.io/workload-key`. |
| Single-node x86_64 CPU-only workloads (`n2d`, `n4`, `n2`, `c4d`, `e2`) | Experimental | Zero extra Helm flags via companion `hibernaut-agent-cpu` DaemonSet (same image/digest, zero `/usr/local/nvidia` mount) on persistently labeled `amd64`/`linux` non-GPU/non-TPU pools (`hibernaut-enabled=true`) or strictly CPU-only ComputeClasses ([`examples/spot-cpu-computeclass.yaml`](../examples/spot-cpu-computeclass.yaml)). Supports GKE 1.35+ 120s Spot notice (~107 s budget) and default 30s Spot CPU pools (~13 s budget). ARM64 (`c4a`/`n4a`/`t2a`) is not supported. Enabling CPU pools triggers zero GPU DaemonSet rollout. See [`preemption.md`](./preemption.md#spot-vm-preemption-for-cpu-only-workloads-experimental). |
| GKE Autopilot and Cloud TPU workloads | Not supported | `hibernaut-agent` needs privileged node access, which Autopilot blocks. Pods requesting `google.com/tpu` are admitted unchanged with `TPUUnsupported`. |
| RDMA-attached Pods and KubeRay (`RayCluster` / `RayJob`) | Not supported (bypassed) | RDMA Pods (`rdma/*`, `/dev/infiniband`, or GKE RDMA network annotations) are bypassed fail-open with `RDMAUnsupported` (non-RDMA 1-GPU Pods on RDMA nodes still warm-restore normally); KubeRay `RayCluster` and `RayJob` Pods (including `K8sJobMode` submitter Jobs) are bypassed with `RayUnsupported`. |
| Slinky Slurm `NodeSet` and `slurmd` Pods | Not supported (bypassed) | Admitted unchanged with a `SlurmUnsupported` warning. |
| Multi-node gang training (multi-Pod LeaderWorkerSet or PyTorchJob, multi-node DDP, `--nnodes > 1`) | Not supported (bypassed) | Admitted unchanged with a `MultiNodeUnsupported` warning. |
| Concurrent active Pods colliding on the same workload key without a distinct `replica-index` | Not supported (bypassed) | Newcomer admitted unchanged with `WorkloadKeyCollision`; active conflicts are also surfaced on `Hibernaut.status.collision`. |
| Privileged, host-namespace, or reserved-mount Pods, and bare Pods without a workload identity | Not supported (bypassed) | See [Unsupported workloads and bypass](./workloads.md#unsupported-workloads-and-bypass) and [`security-model.md`](./security-model.md). |

---

## 2. 9-SKU State Sizing Guide Against the `~107 s` GCE Spot Preemption Budget

When GCE reclaims a Spot VM, Hibernaut must finish the checkpoint before the node shuts down. Hibernaut computes the Spot capture budget from the kubelet's non-critical shutdown grace:

`Effective GCE Spot Capture Budget = min(110 s, nonCriticalGrace - 8 s) - detection lag`

Hibernaut ComputeClass nodes, and manual node pools created with [`deploy/cluster/system-config.yaml`](../deploy/cluster/system-config.yaml), use 120 s of total shutdown grace and 5 s for critical Pods, so non-critical grace is 115 s and the budget is `min(110 s, 115 s - 8 s) = 107 s`, minus the GCE preemption detection lag (metadata polling every 500 ms).

Whenever non-critical grace is below 100 s, Hibernaut sets `hibernaut_kubelet_grace_insufficient=1` and emits a `KubeletShutdownGraceTooShort` warning. When non-critical grace is 30 s or less, Hibernaut uses `max(2 s, nonCriticalGrace - 2 s)` instead of `nonCriticalGrace - 8 s`. Default manual node pools (30 s total, 15 s critical) therefore get a 13 s budget.

The following envelopes are based on the `v0.1.2` benchmarks, and on `v0.1.1` for `a2-ultragpu-8g` (see [`benchmarks.md`](./benchmarks.md#2-checkpoint-and-restore-results-v012)):

| Machine type | Spot envelope (fits within about 107 s) | Kueue and API eviction envelope (`terminationGracePeriodSeconds` of at least 330) |
| :--- | :--- | :--- |
| `g2-standard-96` (8x L4, 384 GiB RAM) | Full VRAM (155 GiB) plus about 150 GiB of host RAM (27.75 s to 45.81 s). When 1-GPU jobs can land on `g2-standard-8`, keep steady-state host RAM at or below 24 GiB. | Up to 79% of host memory (297 GiB total, 45.81 s). |
| `g4-standard-384` (8x RTX PRO 6000, 1,536 GiB RAM) | Full VRAM (648 GiB) plus about 475 GiB of host RAM (56.33 s to 96.25 s). | Up to 79% of host memory (1,119 GiB total, 96.25 s). |
| `a2-highgpu-8g` (8x A100 40GB, 680 GiB RAM) | Full VRAM (278 GiB) plus about 250 GiB of host RAM (46.60 s to 76.33 s in a high-bandwidth region; up to 106.2 s in slower regional Cloud Storage buckets in `v0.1.1`). | Up to 79% of host memory (528 GiB total, 76.33 s to 106.2 s). |
| `a3-highgpu-8g` and `a3-megagpu-8g` (8x H100, 1,872 GiB RAM) | Full VRAM (about 544 GiB to 565 GiB, 47.51 s to 51.90 s real Spot saves) plus at most 650 GiB of host RAM (about 1.2 TiB total). The 1.42 TiB profile depends on upload bandwidth: in `v0.1.2` (`europe-west4`), 1 of 3 captures on `a3-highgpu-8g` fit 107 s (best 106.43 s, mean 112.47 s) and 0 of 3 on `a3-megagpu-8g` (best 108.88 s, mean 113.60 s), so treat 1.42 TiB as best effort on Spot. | Up to 79% of host memory (1,455 GiB total, 112.47 s to 113.60 s). |
| `a2-megagpu-16g` (16x A100 40GB, 1,360 GiB RAM) | Full VRAM (555 GiB) plus at most 150 GiB of host RAM (582.4 GiB VRAM-Max: 91.97 s warm, 94.97 s real Spot). | 1,054.4 GiB total in 155.21 s, eviction only. |
| `a2-ultragpu-8g` (8x A100 80GB, 1,360 GiB RAM, Experimental) | Full VRAM (545 GiB) plus at most 200 GiB of host RAM (558.3 GiB VRAM-Max: 80.79 s warm, 93.47 s real Spot, `v0.1.1`). | 1,056.3 GiB in 142.87 s save and 223.40 s restore, eviction only (`v0.1.1`). |
| `a3-ultragpu-8g` (8x H200, 2,944 GiB RAM) | Full VRAM (954 GiB, 66.29 s to 66.59 s) plus at most 450 GiB of host RAM. | 2,293.8 GiB total in 150.68 s, eviction only. |
| `a4-highgpu-8g` (8x B200, 4,000 GiB RAM) | Full VRAM (1,215 GiB, 87.57 s to 89.01 s) plus at most 250 GiB of host RAM. | 3,084.6 GiB (3.01 TiB) total in 203.45 s, eviction only, with `terminationGracePeriodSeconds: 360`. Best effort: in `v0.1.2`, 1 of 3 captures committed and 2 rolled back cleanly to the previous snapshot. |

> [!IMPORTANT]
> `terminationGracePeriodSeconds` extends the capture budget only for API evictions, Kueue and PriorityClass preemptions, and simulated preemptions (`min(300 s, terminationGracePeriodSeconds - 10 s)`). It cannot extend the GCE Spot shutdown clock. Warm-restore timeouts scale with the snapshot size as `max(300 s, min(1800 s, 90 s + tmpfsGiB / 3.5 + spilledMiB / 100))`; set `agent.restoreTimeoutStrict: true` to use `agent.restoreTimeoutSeconds` (300 by default) as a fixed limit instead.

---

## 3. Operational Guardrails, Experimental `A100-80GB` Behavior & Known Limitations

### 3.1 Experimental `hibernaut-spot-a100-80gb` (`a2-ultragpu-*`) & `agent.pauseNvmlCollectors=auto`

- **Status:** All A2 Ultra shapes (`a2-ultragpu-1g`, `2g`, `4g`, and `8g`, with NVIDIA A100-SXM4-80GB) are Experimental. The other GPU families in [section 1.1](#11-hardware-support--datacenter-sm--80-spot-verification-matrix) are Supported.
- **Cause:** On A100-SXM4-80GB with GSP firmware under R580 or later drivers, especially `a2-ultragpu-8g` with NVSwitch, host NVML telemetry polling during multi-GPU `cuda-checkpoint` transitions can saturate the GSP RPC queue and trigger `Xid 119` (GSP RPC timeout) or `Xid 62` GPU resets.
- **Workaround:** With the default `agent.pauseNvmlCollectors: "auto"`, `hibernaut-agent` pauses NVML telemetry collectors only on A100-SXM4-80GB nodes, and only during captures and restores. `"always"` applies the pause on every GPU type, and `"off"` disables it.
  - Only `dcgm-exporter`, `nvidia-metrics-collector`, and `gke-metrics-collector` processes are paused (`SIGSTOP` and `SIGCONT`). The NVIDIA device plugin, kubelet, and containerd are never paused.
  - Before pausing a collector, the agent checks its liveness and startup probes and any systemd watchdog, and skips processes whose failure window is shorter than 75 s (`NVMLCollectorsSkipped` on the Node).
  - The agent records paused processes in `/run/hibernaut/paused-nvml-collectors.json` and resumes them on shutdown, on startup recovery, early during capture, and after a 75 s restore watchdog.
  - Expect `NVMLCollectorsPaused` and `NVMLCollectorsResumed` Node events and a 20 s to 45 s gap in GPU metrics during each capture or restore.
- **Topology rule:** `a2-ultragpu-1g` has no NVSwitch, while `a2-ultragpu-2g`, `4g`, and `8g` do. Warm restore needs the same GPU count and NVSwitch topology, so pin 1-GPU workloads on `hibernaut-spot-a100-80gb` with `nodeSelector: {node.kubernetes.io/instance-type: a2-ultragpu-1g}`.

### 3.2 Operational & Practitioner Guardrails

1. **Manual node pools default to a 13 s capture budget:** GPU node pools created with `gcloud container node-pools create` without `--system-config-from-file=deploy/cluster/system-config.yaml` use 30 s of total shutdown grace and 15 s for critical Pods. That leaves 15 s of non-critical grace and a 13 s capture budget (`nonCriticalGrace - 2 s`), with `hibernaut_kubelet_grace_insufficient=1` and a `KubeletShutdownGraceTooShort` warning. Use Hibernaut ComputeClasses, or pass the system config file on manual pools; see [`preemption.md`](./preemption.md#spot-vm-preemption-on-manual-node-pools).
2. **Keep `/dev/shm` small and memory-backed:** CRIU compresses `/dev/shm` with single-threaded `gzip` (about 8 to 21 MB/s), so keep it dense and below 512 MiB on Spot workloads. If you mount a custom `/dev/shm` volume, use `emptyDir: {medium: Memory}`; a disk-backed `emptyDir` at `/dev/shm` is not supported for warm restore.
3. **Do not limit `hibernaut-agent` memory:** Under cgroup v2 first-touch accounting, `/checkpoints` tmpfs pages and pages that the agent writes into workload `/dev/shm` and memory-backed `emptyDir` volumes during capture and restore are charged to the agent's cgroup. Never set `agent.resources.limits.memory`, exempt `hibernaut-system` from default `LimitRange` memory limits, and set `sizeLimit` on workload memory-backed volumes on shared GPU nodes.
4. **Kueue settings:** Set `waitForPodsReady.timeout` to at least 30m for large 8-GPU shapes, and add `pod` and `kubeflow.org/pytorchjob` to `integrations.frameworks` when you use Kueue Pods or PyTorchJobs. `hibernaut.gke.io/stockout-evict-after` applies to single-cluster Kueue workloads that set it and to MultiKueue workloads (10m by default). The `LocalQueue` stockout hold applies only to MultiKueue and `cross-cluster` workloads.
5. **Zones, CPU limits, and data locations:**
   - When you set `computeClasses.zones`, list only zones that offer your GPU type, and set the cluster `--autoprovisioning-locations` to the same zones. In custom multi-zone ComputeClasses, list each GPU zone as its own priority entry.
   - GPU memory evacuation uses 4 writer threads per GPU process inside the workload's CPU cgroup. Capping an 8x L4 Pod at `limits.cpu: 16` added 2.80 s to the DtoH copy. On very tight CPU limits, set `CUINTERPOSE_SIDECAR_WRITE_THREADS=1` and `CUINTERPOSE_SIDECAR_WRITE_MMAP=0`.
   - If a capture fails, for example because the staging tmpfs is full, the replacement Pod restores the previous committed snapshot, or cold-restarts according to `fallback-policy` if none exists.
   - Keep model weights and datasets out of `gs://<bucket>/hibernaut/`, because Hibernaut scans that prefix for orphaned snapshots. Use a separate bucket or a read-only CSI mount.
6. **GKE node upgrades and fallback snapshots:** A GKE node upgrade that changes the kernel or NVIDIA driver makes earlier snapshots incompatible, so the next restore on an upgraded node cold-restarts. On production training clusters, use GKE maintenance windows and exclusions to control when node upgrades happen, and keep the default `controller.maxFallbackSnapshots: 1` where storage quota allows, so that a workload that fails after a warm restore can restore the retained snapshot instead of cold-starting.

### 3.3 Known Limitations

- **Multi-container Pods (`containers[0]`-only checkpointing; sidecars cold-start):** Hibernaut checkpoints and warm-restores only the first container in `spec.containers` (`containers[0]`). Any additional containers in `spec.containers` and any native `initContainer` sidecars (`restartPolicy: Always`, such as `gke-gcsfuse-sidecar` or logging/telemetry agents) are not checkpointed and always cold-start on the replacement Pod. Put the stateful GPU workload in `spec.containers[0]` and make sure sidecars can reconnect or re-initialize cleanly after restore.
- **CUDA Graphs with cross-GPU memory:** Private CUDA Graph allocations warm-restore cleanly. CUDA Graphs combined with peer-to-peer, IPC, or NVLS multicast buffers fall back to a cold restart. Set `NCCL_NVLS_ENABLE=0` when you use CUDA Graphs on multi-GPU H100, H200, or B200 nodes.
- **Long asynchronous kernel queues:** Steps that queue more than about 2.5 s to 4.0 s of GPU work without yielding can exceed the quiesce retry window and fall back to a cold restart or failure, depending on `fallback-policy`.
- **Zonal Rapid Storage quota:** Zonal Rapid buckets have a default `rapid_zonal_bytes` quota of 1 TiB per zone. With the default `controller.maxFallbackSnapshots: 1`, workloads with snapshots above about 400 GiB to 500 GiB can exceed it while they keep the previous snapshot and upload the next (HTTP 429). Hibernaut fails fast without a prolonged retry storm, emits `SnapshotQuotaExhausted`, discards the partial snapshot, and restores the previous one. Request a quota of at least twice the total snapshot size per zone, or set `hibernaut.gke.io/max-fallback-snapshots: "0"`. See [`storage.md`](./storage.md#size-the-zonal-rapid-quota).
- **`snapshot-bucket` annotation:** Hibernaut manages `hibernaut.gke.io/snapshot-bucket` to route restores; user-supplied values on first-launch Pods are stripped with a warning event. Uploads always go to `gcs.localBucket` or `gcs.bucket`. See [`storage.md`](./storage.md#how-hibernaut-chooses-buckets).
- **Bare Pods need external recreation:** Kubernetes does not recreate bare Kueue Pods or standalone Pods after a preemption or eviction. Your launcher must create the replacement with the same `pod-group-name` and replica index, or the same `workload-key`, within the retention window. See [`workloads.md`](./workloads.md#recreate-bare-pods-after-preemption).
- **`emptyDir` `subPath` targets:** Directory `subPath` mounts on Pod-local `emptyDir` volumes keep files, subdirectories, and relative symlinks. Replacing the `subPath` target with a symlink, following symlinks out of the mount, or renaming or unmounting the mountpoint after container start falls back to a cold restart.
- **File modes on restore:** Warm restore strips `setuid`, `setgid`, and `security.capability` from files created at runtime in the container root file system and `/dev/shm`. It fails closed if `/dev/shm` contains device nodes or hard links to symlinks, or if `/tmp` is a symlink.
- **External TCP connections:** Loopback sockets (for example `c10d` and intra-node NCCL) are preserved and remapped. External clients, such as experiment trackers, Cloud Storage HTTP clients, dataset loaders, and databases, must tolerate a reconnect after the Pod IP changes.
- **POSIX message queues:** CRIU restores SysV IPC objects and IPC namespace sysctls, but not active POSIX message queue descriptors (`mq_open`) or their queued messages.
- **Agent rollouts during restores:** A `hibernaut-agent` rollout on a healthy node cancels any warm restore in progress on that node and counts as one of `agent.maxRestoreAttemptsPerSnapshot` (2 by default). Upgrade between restore waves; see [`upgrading.md`](./upgrading.md). Multiple hard links among excluded-but-kept overlay files are restored as independent files.
- **RWO volume attach delay:** Restores that mount a `ReadWriteOnce` Persistent Disk wait until Kubernetes detaches it from the preempted VM (48 s to 314 s observed, `RWOPVCAttachDelayWarning`). Prefer Filestore RWX, which remounts in about 2 s to 4 s. Snapshots abandoned after an `IncompatibleAcceleratorFallback` stay in `Hibernaut.status.abandonedSnapshots` for `controller.failedSnapshotTTLHours` (24 by default).
- **Jobs with `manualSelector: true`:** Hibernaut's Pod disownment removes the standard Job labels but not custom selector labels, so the Job controller can adopt the Pod again. After 3 attempts, Hibernaut emits `PendingPodRecreateRetrying`; delete the Pod manually if it stays `Pending`.
- **S3-compatible storage and non-GKE nodes:** S3 mode is verified end to end with in-cluster MinIO on GKE GPU nodes, plus AWS Signature Version 4 unit tests. It is not yet benchmarked on AWS S3 or on non-GKE Kubernetes distributions. `hibernaut-agent` mounts the host NVIDIA driver from `agent.nvidiaDriverHostPath` (default `/home/kubernetes/bin/nvidia`, expecting `lib64/libcuda.so.1` and `bin/nvidia-smi`) at `/usr/local/nvidia`, and warm restore checks that the workload's `/usr/local/nvidia/lib64/libcuda.so.1` is the same file (by device and inode) as the host driver. Override `agent.nvidiaDriverHostPath` on nodes that install that layout elsewhere; driver layouts that place `libcuda.so.1` outside `lib64/libcuda.so.1` (such as NVIDIA GPU Operator under `/run/nvidia/driver/usr/lib/...`) are not supported. S3 mode also turns off the GCE metadata preemption signal, so prefer Cloud Storage on GKE.

---

## 4. Planned Areas of Work

Hibernaut is an experimental open-source project, and priorities evolve with community feedback. High-level areas of ongoing exploration include:

- **Reliability and failure handling:** Faster cleanup of snapshots that node upgrades make incompatible, closer coordination with GKE node upgrades and manual MultiKueue drains, and better agent memory diagnostics.
- **Workload and storage breadth:** Topology-aware zone bucket routing (`gcs.bucketsByZone`) and owned-only per-Pod bucket overrides, broader workload controller support (such as Kubeflow Trainer v2 `TrainJob`, single-replica `Deployment` workstations, and native single-node LeaderWorkerSet indexing), additional storage mounts (such as Managed Lustre and writable Cloud Storage FUSE), and multi-node gang checkpoint and restore.
- **Security and operational hardening:** Downscoped per-workload storage credentials (Credential Access Boundary tokens with controller-side manifest signing), further reducing runtime container mount surfaces, and closer alignment with multi-tenant isolation requirements (until then, separate trust domains require separate clusters, buckets, and HMAC Secrets; see [`security-model.md`](./security-model.md)).

No specific release versions or dates are committed for these areas. To track proposals, request features, or contribute, see [GitHub Issues](https://github.com/gke-labs/hibernaut/issues) and [`CONTRIBUTING.md`](../CONTRIBUTING.md).

---

## 5. Safe Helm Upgrade Notes

Follow [Upgrade GKE Hibernaut](./upgrading.md) for every upgrade. Upgrading to `v0.2.0` adds new CRD status fields (`status.hostFaultRestoreNodes`, `status.collision`, `status.collisionPods`) and introduces the zero-flag `hibernaut-agent-cpu` DaemonSet for Experimental CPU-only support (any pre-existing CPU node pool already carrying `hibernaut-enabled=true` and matching `agent.nodeSelector` will receive `hibernaut-agent-cpu` on upgrade). Always apply the CRD before `helm upgrade`:

1. Apply the CRD first: `kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml`. If you skip this step, the API server drops the new status fields and `hibernaut-controller` emits `StaleHibernautCRDSchema`.
2. Update `image.repository`, `image.tag`, and `image.digest` in `my-values.yaml`, and upgrade with `-f my-values.yaml`. Do not use `--reuse-values`, which keeps the old image running.
3. If you upgrade from `v0.1.1` or earlier, the default webhook name changes to `z-hibernaut-webhook`. `helm upgrade` removes the old `hibernaut-webhook`; for raw-manifest installs, run `kubectl delete mutatingwebhookconfiguration hibernaut-webhook --ignore-not-found`.

---

## 6. Frequently Asked Questions (FAQ)

### Q1: Does Hibernaut support `Distroless` or `Alpine` (`musl`) workload container images?

Yes, with the usual NVIDIA `glibc` requirement for GPU workloads. Hibernaut runs all restore tooling from the agent and static helper binaries, so the workload container needs no shell, `tar`, or other utilities.

- **Distroless and minimal glibc images** (`glibc` 2.35 or later, such as `gcr.io/distroless/cc-debian12`, `python3-debian12`, or Ubuntu 22.04 and 24.04 minimal) are fully supported, including CuInterpose.
- **Alpine (`musl`) images** checkpoint and restore without a shell, but the NVIDIA `libcuda.so.1` driver library and `libcuinterpose.so` both need `glibc`. Pure `musl` containers work only without CuInterpose (`controller.cuInterposeCarriersForAll: false`). For CUDA workloads, use a `glibc`-based image.

### Q2: Are `Ray` (`KubeRay` `RayJob` / `RayCluster`) workloads supported?

- **KubeRay `RayCluster` and `RayJob`:** Not supported. Multi-Pod Ray clusters keep cross-node sessions and gang actor state, and `RayJob` `K8sJobMode` submitter Jobs mismatch Kueue eviction lifecycles, so Hibernaut bypasses them fail-open with `Warning RayUnsupported`.
- **Single-node Ray:** Supported without configuration when you run `ray.init()` inside one Pod, for example in a `batch/v1` Job, with 1 to 8 GPUs (16 on `a2-megagpu-16g`) and fractional-GPU actors up to 64 processes. If your script starts new `@ray.remote` actors after a restore on another node, set `RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER=0` in the container environment before `ray.init()` runs. This binds Ray's internal services and dashboard to `127.0.0.1`. See [`workloads.md`](./workloads.md#multi-process-launchers-and-cuda-graphs).

### Q3: Is `LeaderWorkerSet` (`LWS`) supported?

Not for multi-worker gang groups. Hibernaut evaluates `LWS_GROUP_SIZE > 1` and the `leaderworkerset.sigs.k8s.io/size > 1` annotation (with label compatibility fallback) before StatefulSet owner checks and always bypasses multi-worker LeaderWorkerSet gangs fail-open with a `MultiNodeUnsupported` warning, even if `hibernaut.gke.io/allow-statefulset` or `hibernaut.gke.io/workload-key` is set. Because LeaderWorkerSet Pods are owned by a `StatefulSet`, single-worker (`size: 1`) LeaderWorkerSet Pods can opt in only via Experimental StatefulSet support (`hibernaut.gke.io/allow-statefulset: "true"`). For single-node GPU jobs, prefer a Job, JobSet, single-Pod PyTorchJob, Kueue Pod or PodGroup, or an opted-in StatefulSet.

### Q4: How does `Kubeflow Trainer v2` (`TrainJob`) work compared to v1 (`PyTorchJob`)?

- **Kubeflow Training Operator v1 (`kubeflow.org/v1` PyTorchJob):** Supported with direct Kubernetes, single-cluster Kueue, and MultiKueue for single-Pod training (one `Master`, no `Worker` replicas, 1 to 8 GPUs). See [`pytorchjob-spot.yaml`](../examples/workloads/pytorchjob-spot.yaml). For multi-task sweeps, use an Indexed Job or JobSet.
- **Kubeflow Trainer v2 (`trainer.kubeflow.org/v1alpha1` TrainJob):** Not yet supported. Use a PyTorchJob, a Job or JobSet, or a custom owner with `hibernaut.gke.io/workload-key`.

### Q5: Are `torch.compile` (Triton / TorchInductor JIT) and `CUDAGraph` supported?

Yes, with one exception for cross-GPU memory:

- `torch.compile` and `torch.cuda.CUDAGraph` allocate device memory through CUDA driver APIs that CuInterpose tracks and NVIDIA `cuda-checkpoint` (R580 or later) checkpoints. Private CUDA Graph allocations warm-restore cleanly.
- CUDA Graphs combined with peer-to-peer, IPC, or NVLS multicast buffers fall back to a cold restart. On multi-GPU H100, H200, or B200 nodes, set `NCCL_NVLS_ENABLE=0` when you use CUDA Graphs with NCCL.
- Compiled Triton kernel caches (for example in `/tmp/torchinductor_*`) are preserved when the source and target nodes have the same GPU model. If you use custom Triton or CUTLASS extensions, run a one-hop [simulated preemption](./preemption.md#simulated-preemption-for-testing) during onboarding.

### Q6: Can I opt in an `apps/v1` `StatefulSet`?

Yes, as an Experimental feature. Add the label `hibernaut.gke.io/enabled: "true"` and the annotation `hibernaut.gke.io/allow-statefulset: "true"` to the Pod template, and use `podManagementPolicy: Parallel`. Hibernaut checkpoints each ordinal as an independent single-node workload, not as a gang. RWO volumes trigger `StatefulSetPVCWarning` and `RWOPVCAttachDelayWarning` because of detach delays after a Spot preemption. See [`statefulset-spot.yaml`](../examples/workloads/statefulset-spot.yaml).

### Q7: Should I use `ReadWriteOnce` (`RWO` PD) or `ReadWriteMany` (`RWX` Filestore) PVCs?

Prefer `ReadWriteMany` Filestore for low downtime on Spot. Both Persistent Disk RWO (including single-file `subPath` mounts) and Filestore RWX are verified to preserve on-disk data and open file offsets across Spot preemptions and abrupt VM resets, without application `fsync` calls. However, after an abrupt VM loss, Kubernetes can take 48 s to 314 s to detach an RWO disk before the replacement Pod can start, while Filestore remounts in about 2 s to 4 s. With RWO disks and Kueue, keep `waitForPodsReady.timeout` at 30m or more.

### Q8: Does Hibernaut run on `GKE Autopilot`?

No. On GKE, Hibernaut requires GKE Standard rather than Autopilot, because `hibernaut-agent` runs as a privileged DaemonSet (`CAP_SYS_ADMIN`, `CAP_SYS_PTRACE`, `hostPID: true`, and host paths such as `/sys/fs/cgroup` and `agent.nvidiaDriverHostPath`) to drive CRIU and `cuda-checkpoint`, which Autopilot does not allow. On GKE Standard, the turnkey ComputeClasses scale Spot GPU nodes from zero and back to zero, so idle GPUs cost nothing.

### Q9: How do I perform a 100% clean uninstall, including host node artifacts?

Follow the [ordered uninstall runbook](./troubleshooting-and-uninstall.md#3-ordered-clean-uninstall-runbook):

1. Delete opted-in workloads and `Hibernaut` resources with `--wait=true` before you uninstall the chart, so that Hibernaut removes their snapshots. On MultiKueue clusters, first confirm that no `LocalQueue` has an active `hibernaut.gke.io/stockout-hold-until` annotation.
2. Run `helm uninstall gke-hibernaut -n hibernaut-system`, then delete the CRD, the three `ValidatingAdmissionPolicy` objects, and any remaining chart objects (`-l app.kubernetes.io/part-of=gke-hibernaut`).
3. ComputeClass Spot GPU nodes scale down automatically within about 10 minutes. On long-lived static GPU node pools, remove the host files that the agent created; see [Step 4](./troubleshooting-and-uninstall.md#step-4-host-gpu-node--nvml-collector-cleanup-automatic-for-computeclass-pools-optional-for-long-lived-static-pools) for the exact commands.
