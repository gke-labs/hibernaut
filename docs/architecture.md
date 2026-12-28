# Architecture

Hibernaut separates cluster-wide lifecycle orchestration, done by `hibernaut-controller`, from privileged node-local process and GPU checkpoint and restore, done by `hibernaut-agent` on GPU nodes (and `hibernaut-agent-cpu` on explicitly labeled non-GPU/non-TPU nodes for x86_64 CPU-only workloads, using the exact same container image and digest with zero `/usr/local/nvidia` mounts). Together they protect single-node GPU and x86_64 CPU-only workloads on GKE Standard across Spot VM preemption, Kueue and plain `PriorityClass` priority preemption, and MultiKueue cross-region failover; [Section 2.1](#21-preemption-signals--capture-time-budgets) describes the signal and capture budget for each. Hibernaut uses NVIDIA `cuda-checkpoint`, `CuInterpose`, and CRIU to checkpoint and restore workloads.

```mermaid
flowchart TB
    subgraph CP["Control plane (hibernaut-system)"]
        WH["hibernaut-controller (2 replicas)<br/>Mutating webhook, reconciler, Capacity Advisor"]
        CRD["Hibernaut resource (hibernaut.gke.io/v1alpha1)"]
        WH <--> CRD
    end

    subgraph Node["GKE GPU node"]
        AG["hibernaut-agent (DaemonSet)<br/>Preemption watcher, CRIU and CUDA checkpoint orchestration"]
        POD["Workload Pod (hibernaut.gke.io/enabled=true)<br/>CuInterpose, snapshot-restore-proxy on restore"]
        TMP["Node tmpfs (/checkpoints) and optional disk spillover"]
        AG -->|"cuda-checkpoint and CRIU"| POD
        AG <-->|"process_vm_readv, auto-dedup restore"| TMP
    end

    GCS[("Object storage: Cloud Storage (JSON or XML API) or S3-compatible<br/>Sharded zstd chunks, signed snapshot index, WorkloadState")]

    AG -->|"HTTPS /internal/agent-action (TLS and TokenReview)"| WH
    AG <-->|"Sharded streaming, LiveTail, pre-staging"| GCS
    WH <-->|"Fallback and finalizer GC, cross-cluster WorkloadState"| GCS
```

---

## 1. Pod Admission & Execution Modes

When a Pod with the label `hibernaut.gke.io/enabled: "true"` is created, the `z-hibernaut-webhook` mutating webhook (`failurePolicy: Fail`, `reinvocationPolicy: IfNeeded`, `sideEffects: NoneOnDryRun`) sends it to `hibernaut-controller`. The webhook has no namespace selector, so it handles labeled Pods in every namespace. The controller resolves the Pod's workload (see [`workloads.md`](./workloads.md)) and verifies its owner by live UID, `blockOwnerDeletion: true` for built-in controllers, and a fingerprint of the Pod template. It then checks the `Hibernaut` resource and the cross-cluster `WorkloadState` for a committed snapshot.

**Webhook ordering:** Kubernetes calls mutating webhooks in alphabetical order of their configuration names. The default name `z-hibernaut-webhook` sorts after `kueue-mutating-webhook-configuration`, so Kueue computes `kueue.x-k8s.io/role-hash` on the user's Pod spec before Hibernaut mutates it. The original Pod and its warm-restore replacement therefore get the same role hash.

The webhook then admits the Pod in one of three ways:

- **Bypass:** Unsupported or privileged Pods, and multi-node Pods unless opted into multi-node via `multiNode.enabled=true` and `hibernaut.gke.io/multi-node: "true"` (see [`multi-node.md`](./multi-node.md)), are admitted unchanged with `hibernaut.gke.io/bypassed: "true"`, a warning event, and the `hibernaut_webhook_bypassed_total{reason}` metric. Hibernaut creates no `Hibernaut` resource for them. See [Unsupported workloads and bypass](./workloads.md#unsupported-workloads-and-bypass).
- **Fresh launch (no committed snapshot):**
  - A non-root init container stages the CuInterpose libraries (`libcuinterpose.so`, `libcuinterpose_core.so`) and `cuinterpose-launch` into `/tmp/snapshot-cuda`. For Pods without CuInterpose, a smaller control init container runs instead.
  - The container command runs under `cuinterpose-launch` (or with `LD_PRELOAD` for images that only define an `ENTRYPOINT`), so that CUDA memory allocations and NVLink or PCIe peer mappings can be remapped onto different physical GPUs after a restore. `libcuinterpose.so` loads its core only after `cuInit` succeeds, so non-CUDA helper processes stay untouched.
  - Hibernaut adds an authenticated loopback `preStop` hook and a `RuntimeDefault`-based seccomp profile that blocks `io_uring_setup` and Intel AMX state, which CRIU cannot checkpoint.
- **Warm restore (committed snapshot available):**
  - An init container stages `snapshot-restore-proxy`, which replaces the container entrypoint and holds PID 1 while `hibernaut-agent` restores the checkpoint into the container. Hibernaut extends non-exec startup probes to allow at least 900 s for the restore, without lowering larger user values.
  - If the compatibility checks fail, for example because of a different GPU model, an older driver, changed CuInterpose libraries, or a different image digest, and `fallback-policy` is `ColdRestart`, `snapshot-restore-proxy` runs the original command from the beginning. The first check reads only a 4 KiB manifest header, so no snapshot data is downloaded.

At startup, `hibernaut-controller` reports unready on `/readyz` until its first Workload Identity token mint succeeds (immediately in S3 mode), so the webhook does not admit Pods before it can check object storage. Both components share one storage client for the Cloud Storage JSON API, the Zonal Rapid Storage XML API (selected automatically with `gcs.protocol: "auto"`), and S3 / MinIO or other S3-compatible services.

---

## 2. Preemption Detection, Capture Budgets & Checkpoint Pipeline

### 2.1 Preemption Signals & Capture Time Budgets

Hibernaut starts a capture on whichever signal arrives first:

- **GCE Spot preemption and maintenance (Cloud Storage mode):** `hibernaut-agent` polls the GCE metadata server every 500 ms (`/computeMetadata/v1/instance/preempted`, `/maintenance-event`, and `/upcoming-maintenance`). It also watches `systemd-logind` `PreparingForShutdown` and the Pod `DisruptionTarget` condition. On ComputeClass nodes, or manual node pools created with [`deploy/cluster/system-config.yaml`](../deploy/cluster/system-config.yaml), the capture budget is `min(110 s, 115 s - 8 s) = 107 s`, minus the detection lag. Whenever non-critical kubelet grace is below 100 s, Hibernaut sets `hibernaut_kubelet_grace_insufficient=1` and emits `KubeletShutdownGraceTooShort`; at 30 s or less, the budget switches from `nonCriticalGrace - 8 s` to `max(2 s, nonCriticalGrace - 2 s)`.
- **S3 mode and non-GKE clusters:** The agent does not query the GCE metadata server. It relies on kubelet graceful node shutdown (`PreparingForShutdown` and the `preStop` hook), the `DisruptionTarget` condition, and the `karpenter.sh/disrupted` taint.
- **Simulated preemption:** `hibernaut-agent` watches the `Hibernaut` resource of each opted-in Pod on its node. When `hibernaut.gke.io/trigger-preemption: "true"` is set, the agent checkpoints the Pod in place without cordoning the node and clears the annotation afterward.
- **API eviction, Kueue preemption, and PriorityClass preemption:** `hibernaut-controller` watches Kueue `Workload` objects (`kueue.x-k8s.io/v1beta2`, falling back to `v1beta1`) for `Evicted=True`. `hibernaut-agent` detects API evictions and kube-scheduler preemptions through the `DisruptionTarget` and `TerminationTarget` conditions and the `preStop` hook. Hibernaut checkpoints these Pods in place without cordoning the healthy node, with a budget of `min(300 s, terminationGracePeriodSeconds - 10 s)`.
- **Stockout failover:** For MultiKueue and `cross-cluster` workloads that cannot get capacity within `controller.defaultCrossClusterStockoutEvictAfter` (10m), `hibernaut-controller` holds the worker's `LocalQueue` and then evicts the Kueue `Workload`, so the manager dispatches it elsewhere. See [`multikueue.md`](./multikueue.md).

The following simplified diagram shows the phases of a `Hibernaut` resource:

```mermaid
stateDiagram-v2
    state "Migrating (ColdRestart)" as MigratingCold
    state "Running (ColdRestart)" as RunningCold
    [*] --> Pending
    Pending --> Running: Pod starts
    Running --> Snapshotting: Preemption signal
    Snapshotting --> Migrating: Snapshot committed, Pod replaced
    Snapshotting --> Suspended: Kueue eviction
    Suspended --> Restoring: Kueue admits the workload again
    Migrating --> Restoring: Replacement Pod scheduled
    Restoring --> Resumed: Warm restore succeeded
    Resumed --> Snapshotting: Next preemption
    Restoring --> MigratingCold: Restore not possible, ColdRestart
    MigratingCold --> RunningCold: Replacement starts from the beginning
    Restoring --> Failed: Restore not possible, Fail
    Running --> Completed
    Resumed --> Completed
    RunningCold --> Completed
    Completed --> [*]
```

### 2.2 Checkpoint Execution (`third_party/ai-dynamo-snapshot/`)

1. **Quiesce and GPU evacuation:** The agent pauses CuInterpose hooks, seizes the application threads, and copies GPU memory allocations into host-side carriers with NUMA-pinned double buffers and 4 writer threads per GPU process. It then runs `cuda-checkpoint` to lock and checkpoint the CUDA state and freezes the container cgroup. On A100 80GB nodes, it pauses allowlisted NVML collectors during this step (see [`known-issues.md`](./known-issues.md#31-hibernaut-spot-a100-80gb-a2-ultragpu---agentpausenvmlcollectorsauto)). CUDA Graphs combined with peer-to-peer, IPC, or NVLS multicast buffers fall back to a cold restart.
2. **Metadata-only CRIU dump:** CRIU, built from an upstream development snapshot after v4.2.1 and patched for `PE_DIRECT_PROC_VM`, emits small page descriptors instead of copying memory through a single pipe.
3. **Direct streaming:** Agent workers read process memory with `process_vm_readv` and stream memory pages and GPU carriers directly to object storage in sharded, zstd-compressed chunks, with CRC32C and SHA-256 verification and memory backpressure. After the dump, the agent freezes the cgroup again, archives the writable container layer and Pod-local `emptyDir` volumes, and runs `syncfs(2)` on writable persistent volumes.
4. **Atomic commit:** The agent writes the HMAC-SHA256 signed snapshot index (`gcs-index.json`), promotes `Hibernaut.status.lastSnapshotID` with a compare-and-swap update, updates `state.json` for cross-cluster workloads, verifies the identity of the frozen source process before terminating it, and deletes older snapshots according to `controller.maxFallbackSnapshots`.

### 2.3 Object Storage Layout & Bucket Routing

Hibernaut stores snapshots under `<prefix>/ns/<namespace>/<4hex>-snap-.../` and cross-cluster `WorkloadState` pointers under `<prefix>/workloads/<namespace>__<key>/state.json`, where the prefix is `hibernaut` by default. Configured Cloud Storage buckets are partitioned into three nested sets (`W <= O <= A`): uploads go strictly to writable buckets `W` (selecting controller-stamped `hibernaut.gke.io/upload-bucket`, then `gcs.bucketsByQueue` preferring exact `namespace/queue` over bare `queue`, then `gcs.bucketsByZone[zone]`, then `gcs.localBucket`, then `gcs.bucket`); restores read from the bucket recorded with the committed snapshot inside the allowed set `A` (`O` union peer `gcs.allowedBuckets`); and all garbage collection paths (including the decoupled leader-only resumable orphan sweeper, which uses a wave-computed cycle deadline when `HIBERNAUT_ORPHAN_SWEEP_TIMEOUT` is unset) delete strictly inside owned buckets `O` (`W` union `gcs.retiredBuckets`), issuing zero delete calls against peer buckets in `A \ O`. For details and the `W / O / A` IAM matrix, see [How Hibernaut chooses buckets](./storage.md#how-hibernaut-chooses-buckets).

---

## 3. Low-Latency Restore Pipeline

1. **Pre-staging:** As soon as a replacement Pod is bound to a node, `hibernaut-agent` checks the snapshot manifest header and starts downloading chunks into `/checkpoints` (tmpfs with 2 MiB huge pages, spilling to node ephemeral storage when needed). With LiveTail, the download can start while the source node is still uploading. If `agent.relaxMemcgOnEvacuate` is `true`, the agent raises the container's cgroup memory limits for the restore, bounded by the snapshot size, and records the change on disk so that it can undo it after a crash. The restore timeout scales with the snapshot size: `max(300 s, min(1800 s, 90 s + tmpfsGiB / 3.5 + spilledMiB / 100))`. If the target node is itself preempted during a restore, the attempt does not count against `agent.maxRestoreAttemptsPerSnapshot`.
2. **Compatibility checks:** The agent verifies cgroup v2, CPU instruction set, GPU model, GPU count and NVSwitch topology, NVIDIA driver version (R580 or later), CuInterpose library hashes, the container image digest, read-only root file system handling, and the identity of the mounted NVIDIA driver and Hibernaut binaries. A replacement Pod that cannot schedule onto a compatible GPU (or compatible CPU node after an incompatible-node refusal) falls back after 3 minutes (`IncompatibleAcceleratorFallback`, or `IncompatibleRestoreNodeUnschedulable` for CPU-only `status.incompatibleRestoreNodes`).
3. **Agent-rooted CRIU restore:** The agent runs CRIU from its own read-only root file system, not from the workload container, in an isolated mount namespace. It extracts the container layer and `emptyDir` archives with path-confined `openat2` calls, keeps `/proc/sys` read-only except for a short allowlist of namespaced sysctls, and keeps the restored processes stopped and frozen until the restore completes.
4. **CUDA restore and resume:** A helper in the agent's host root file system restores the CUDA state, CuInterpose reloads GPU memory from the carriers with 4 parallel readers per process and remaps GPU UUIDs and peer mappings, and the agent resumes the process tree.

---

## 4. Security, Multi-Tenancy & Further Reading

- **Privilege separation:** `hibernaut-controller` runs as non-root with a read-only root file system and no capabilities. `hibernaut-agent` (GPU nodes) and `hibernaut-agent-cpu` (labeled x86_64 CPU-only nodes, zero `/usr/local/nvidia` mount) run as privileged, node-scoped DaemonSets sharing `hibernaut-agent-sa` with `hostPID: true` and narrow host mounts, refuse unsafe Pods at runtime, and have no Kubernetes write permissions on Nodes, Pods, or Kueue Workloads.
- **Agent authentication:** The agent requests control-plane changes, such as cordoning a node, through `hibernaut-controller`'s `/internal/agent-action` endpoint over TLS. The controller verifies the agent's service account token with `TokenReview` and checks that it is bound to the node it acts on. `ValidatingAdmissionPolicy` objects (`hibernaut-agent-node-scope-status`, `hibernaut-pod-annotation-guard`, and `hibernaut-spec-guard`) and CRD validation rules fence the rest of the API surface.
- **Trust domains:** One installation is one trust domain. `hibernaut-agent` can read and write the whole snapshot bucket and holds the cluster's manifest HMAC key, so separate or untrusted tenants need separate clusters, buckets, and HMAC Secrets.

For the complete threat model, host mounts, data handling, encryption, retention, and break-glass procedures, see [`security-model.md`](./security-model.md). For Helm values, see [`configuration.md`](./configuration.md). For shared clusters, see [`shared-cluster.md`](./shared-cluster.md).
