# Workload integration guide

Hibernaut checkpoints single-node GPU workloads (and Experimental single-node x86_64 CPU-only workloads on explicitly labeled non-GPU pools) without application changes. This guide lists the workload types that Hibernaut supports, the labels and annotations each one needs, and a runnable example for each type.

## Supported workload types

Each opted-in workload replica gets its own `Hibernaut` resource, which tracks snapshots and restores for that replica. The following table summarizes the contract for each workload type:

| Workload type | Requirements | `Hibernaut` resource name | Status | Example |
| :--- | :--- | :--- | :--- | :--- |
| [`batch/v1` Job](#batchv1-job) | One Pod at a time; `restartPolicy: Never` with `podReplacementPolicy: Failed` | `<job>` | Supported | [`pytorch-spot-1gpu-job.yaml`](../examples/workloads/pytorch-spot-1gpu-job.yaml) |
| [JobSet](#jobset) (`jobset.x-k8s.io/v1alpha2`) | Single node: `replicas: 1`, `parallelism: 1`, `completions: 1` | `<jobset>-<replicatedJob>-0` | Supported | [`jobset-spot.yaml`](../examples/workloads/jobset-spot.yaml) |
| [Kubeflow PyTorchJob](#kubeflow-pytorchjob) (`kubeflow.org/v1`) | One `Master` replica with 1 to 8 GPUs, no `Worker` replicas | `<pytorchjob>-master-0` | Supported | [`pytorchjob-spot.yaml`](../examples/workloads/pytorchjob-spot.yaml) |
| [Kueue Pod and PodGroup](#kueue-pod-and-podgroup) | `kueue.x-k8s.io/pod-group-name`; a replica discriminator when the group has more than one Pod | `podgroup-<group>-<replica>` | Supported | [`kueue-pod-job.yaml`](../examples/kueue-pod-job.yaml) |
| [Custom controller or standalone Pod](#custom-controllers-and-standalone-pods) | `hibernaut.gke.io/workload-key`; `hibernaut.gke.io/replica-index` for multiple replicas | `<key>-<replica>`, or `<key>` without a replica index | Supported | [`workload-key-pod.yaml`](../examples/workloads/workload-key-pod.yaml) |
| [StatefulSet](#statefulset-experimental) | `hibernaut.gke.io/allow-statefulset: "true"`; `podManagementPolicy: Parallel` recommended | `sts-<pod>`, for example `sts-<statefulset>-0` | Experimental | [`statefulset-spot.yaml`](../examples/workloads/statefulset-spot.yaml) |
| [Indexed Job or JobSet sweep](#indexed-job-and-jobset-sweeps) | `completionMode: Indexed` and `hibernaut.gke.io/independent-tasks: "true"` | Job: `<job>` / `<job>-<index>`; JobSet: `<jobset>-<replicatedJob>-<jobIndex>` (plus `-<index>` for completion index > 0) | Supported | [`indexed-sweep-job.yaml`](../examples/workloads/indexed-sweep-job.yaml), [`jobset-sweep.yaml`](../examples/workloads/jobset-sweep.yaml) |

Multi-node gang workloads, such as multi-node DDP, multi-Pod PyTorchJobs, multi-node Ray clusters, and LeaderWorkerSet groups, are not supported. Hibernaut admits them unchanged and does not checkpoint them. See [Unsupported workloads and bypass](#unsupported-workloads-and-bypass).

## Before you begin

- Install Hibernaut on a GKE Standard cluster. See the [quickstart](./quickstart.md).
- Create a workload namespace with Pod Security Admission `baseline` pinned to `v1.33`, and export its name as `WORKLOAD_NS`. See [Preemption scenarios](./preemption.md#before-you-begin).
- Install the controller for each workload type you plan to use: the [JobSet](https://jobset.sigs.k8s.io/) controller for JobSets, the Kubeflow Training Operator for `kubeflow.org/v1` PyTorchJobs, and [Kueue](https://kueue.sigs.k8s.io/) for Kueue Pods and PodGroups.
- Run the commands in this guide from the root of a local clone of the repository (`git clone --branch v0.2.0 https://github.com/gke-labs/hibernaut.git`).

## Opt in a workload

These rules apply to every workload type:

- Add the label `hibernaut.gke.io/enabled: "true"` to the Pod template. The examples also put it on the workload object. The admission webhook only mutates Pods that carry this label.
- Run each replica on a single node, with 1 to 8 GPUs per Pod (16 on `a2-megagpu-16g`), or 0 GPUs on an Experimental labeled x86_64 CPU pool (`hibernaut-enabled=true`, see [Spot VM preemption for CPU-only workloads](./preemption.md#spot-vm-preemption-for-cpu-only-workloads-experimental)). `cuda-checkpoint` restores onto the same GPU model and GPU count, so keep each GPU node pool or ComputeClass to one GPU architecture.
- Set `terminationGracePeriodSeconds` high enough for in-place captures. The examples use 180, which gives Kueue, PriorityClass, and simulated preemptions a 170 s budget (`min(300 s, terminationGracePeriodSeconds - 10 s)`).
- Use `hibernaut.gke.io/fallback-policy` to choose what happens when a warm restore is not possible. The default, `ColdRestart`, starts the workload again from the beginning, or from its own application checkpoint if it writes one. `Fail` stops the workload instead.
- **Multi-container Pods (`containers[0]` only):** Hibernaut checkpoints and warm-restores only the primary container (`spec.containers[0]`). Secondary application containers and sidecars (such as logging, metrics, or proxy sidecars, as well as native `initContainer` sidecars with `restartPolicy: Always`) are **not** checkpointed and always **cold-start** on the replacement Pod alongside the warm-restored `containers[0]`. Place the GPU workload you want checkpointed in `spec.containers[0]`, and ensure sidecars tolerate restarting cleanly after a preemption.

For the full list of Pod labels and annotations, see [`configuration.md`](./configuration.md#5-workload-pod-labels--annotations-reference).

## Test an example

Every example in this guide uses the same test procedure. Replace `<EXAMPLE_FILE>` with the path of the example, such as `./examples/workloads/jobset-spot.yaml`.

1. Submit the example and watch the `Hibernaut` resource appear:

   ```bash
   kubectl apply -n "${WORKLOAD_NS}" -f <EXAMPLE_FILE>
   kubectl get hibernauts -n "${WORKLOAD_NS}" -w
   ```

2. When the workload log shows training steps, trigger a capture with a [simulated preemption](./preemption.md#simulated-preemption-for-testing) or a [real Spot preemption](./preemption.md#spot-vm-preemption-with-computeclasses).
3. Verify the restore. `kubectl describe hibernaut -n "${WORKLOAD_NS}" <HIBERNAUT_NAME>` shows the events `SnapshotSaved` and `RestoreSucceeded`, the phase `Resumed`, and a `coldRestartCount` of 0 or unset. The workload log continues from the step after the checkpoint.
4. Clean up with `--wait=true`, so that Hibernaut deletes the snapshots before the `Hibernaut` resource is removed:

   ```bash
   kubectl delete -n "${WORKLOAD_NS}" -f <EXAMPLE_FILE> --wait=true
   ```

## `batch/v1` Job

A Job with one Pod at a time is the simplest workload type.

- Set `restartPolicy: Never` and `podReplacementPolicy: Failed`, so that the Job controller creates the replacement Pod only after the preempted Pod has fully terminated.
- Keep `parallelism: 1`. For several independent Pods, see [Indexed Job and JobSet sweeps](#indexed-job-and-jobset-sweeps).
- The `Hibernaut` resource has the same name as the Job.

Examples:

- [`pytorch-spot-1gpu-job.yaml`](../examples/workloads/pytorch-spot-1gpu-job.yaml): 1 L4 GPU on the `hibernaut-spot-l4` ComputeClass.
- [`pytorch-spot-job.yaml`](../examples/workloads/pytorch-spot-job.yaml) and [`spot-pytorch-fsdp-job.yaml`](../examples/spot-pytorch-fsdp-job.yaml): 2 L4 GPUs with `torchrun` DDP or FSDP.
- [`pytorch-spot-nodepool-job.yaml`](../examples/workloads/pytorch-spot-nodepool-job.yaml): 1 L4 GPU on a manual Spot node pool, without a ComputeClass.

## JobSet

Hibernaut supports single-node JobSets (`jobset.x-k8s.io/v1alpha2`).

- Set `replicas: 1` on the replicated Job, and `parallelism: 1` and `completions: 1` on its Job template.
- The example uses `restartPolicy: OnFailure` in the Pod template.
- The `Hibernaut` resource is named after the child Job: `<jobset>-<replicatedJob>-0`. For [`jobset-spot.yaml`](../examples/workloads/jobset-spot.yaml), that is `jobset-spot-trainer-0`.

```bash
kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/jobset-spot.yaml
kubectl get hibernauts,jobsets,pods -n "${WORKLOAD_NS}" -w
```

## Kubeflow PyTorchJob

Hibernaut supports single-Pod PyTorchJobs (`kubeflow.org/v1`).

- Use one `Master` replica with 1 to 8 GPUs and no `Worker` replicas. Hibernaut bypasses multi-Pod PyTorchJobs with a `MultiNodeUnsupported` warning.
- The example uses `restartPolicy: OnFailure` on the replica spec.
- The `Hibernaut` resource is named `<pytorchjob>-master-0`. For [`pytorchjob-spot.yaml`](../examples/workloads/pytorchjob-spot.yaml), that is `pytorchjob-spot-master-0`.
- If you install the Kubeflow Training Operator after Hibernaut, `hibernaut-controller` starts watching PyTorchJobs within 60 s.

```bash
kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/pytorchjob-spot.yaml
kubectl get hibernauts,pytorchjobs,pods -n "${WORKLOAD_NS}" -w
```

Kubeflow Trainer v2 `TrainJob` is planned for a later release. Until then, use a PyTorchJob, a Job, a JobSet, or a custom controller with `hibernaut.gke.io/workload-key`.

## Kueue Pod and PodGroup

Hibernaut supports plain Pods that Kueue manages as a Pod or a PodGroup.

### Requirements

- Enable the `pod` framework under `integrations.frameworks` in `ConfigMap/kueue-manager-config`, and make sure Kueue manages the namespace. Otherwise the Pod keeps its `kueue.x-k8s.io/admission` scheduling gate and never starts.
- Set `kueue.x-k8s.io/pod-group-name` and `kueue.x-k8s.io/queue-name` labels, and the `kueue.x-k8s.io/pod-group-total-count` annotation.
- When the group has more than one Pod, give each Pod a replica discriminator. Hibernaut checks, in order, the `hibernaut.gke.io/replica-index` annotation or label, the `kueue.x-k8s.io/pod-group-pod-index` label, and the `batch.kubernetes.io/job-completion-index` label. Hibernaut does not manage a multi-Pod group member without a discriminator, so two replicas never share one checkpoint, and it emits an `UnsupportedWorkload` warning.
- A single-Pod group needs either `kueue.x-k8s.io/pod-group-total-count: "1"`, a discriminator, or a `hibernaut.gke.io/workload-key`.
- The `Hibernaut` resource is named `podgroup-<group>-<replica>`. For [`kueue-pod-job.yaml`](../examples/kueue-pod-job.yaml), that is `podgroup-demo-kueue-pg-0`.

### Webhook ordering

The Kueue mutating webhook computes the `kueue.x-k8s.io/role-hash` value from the Pod spec when the Pod is created. Kubernetes calls mutating webhooks in alphabetical order of their configuration names. The default Hibernaut webhook name, `z-hibernaut-webhook`, sorts after `kueue-mutating-webhook-configuration`, so Hibernaut mutates the Pod after Kueue. As a result, the original Pod and its warm-restore replacement get the same role hash, and Kueue treats them as the same group member.

Keep the default `controller.webhookName`. If you change it, choose a name that sorts after `kueue-mutating-webhook-configuration`.

### Recreate bare Pods after preemption

Kubernetes does not recreate a bare Pod with `restartPolicy: Never` after a Spot preemption or a Kueue eviction. Your launcher or controller must create the replacement Pod, with the same `kueue.x-k8s.io/pod-group-name` and the same replica discriminator. The Pod name can change. Hibernaut matches the replacement to the `Hibernaut` resource and warm-restores it. Create the replacement only after the preempted Pod is gone; a replacement created while the previous Pod is still terminating is bypassed with `WorkloadKeyCollision` and cold-starts.

Hibernaut keeps the snapshot of an evicted or suspended Pod for `controller.suspendedPodRetentionSeconds`, which is 24 hours by default. To set a different window for one workload, add the `hibernaut.gke.io/orphan-grace-period` annotation with a Go duration, such as `12h`. If you do not set that annotation and the workload has a shorter `maxSnapshotAge`, Hibernaut uses `maxSnapshotAge` as the window, unless `fallback-policy` is `Fail`.

### Try it

```bash
kubectl apply -n "${WORKLOAD_NS}" -f ./examples/kueue-pod-job.yaml
kubectl get hibernauts,pods -n "${WORKLOAD_NS}" -w
```

The example expects a `LocalQueue` named `lq-hibernaut` in the namespace. To create one, see [Kueue priority preemption](./preemption.md#kueue-priority-preemption).

## Custom controllers and standalone Pods

Use `hibernaut.gke.io/workload-key` for Pods created by your own controller, a custom resource, or a launcher script. The key gives the Pods a stable identity across replacements.

- Set `hibernaut.gke.io/workload-key` as a Pod annotation or label. Use a plain key, such as `demo-standalone`. A `<namespace>/<key>` value is accepted only when the namespace equals the Pod namespace; Hibernaut rejects keys that point to another namespace.
- For workloads with several replicas, set `hibernaut.gke.io/replica-index` on each Pod. The value can have up to 32 characters: letters, digits, and hyphens, without a leading or trailing hyphen. Hibernaut converts it to lowercase.
- Set a controller owner reference on the Pods your controller creates. When a replacement Pod is stuck in `Pending` and must be recreated to pick up new scheduling constraints, Hibernaut deletes it and your controller recreates it. Without an owner, Hibernaut leaves the Pod in place and emits a `PendingPodNotRecreated` warning; delete and recreate the Pod yourself.
- Pods owned by a Deployment, ReplicaSet, DaemonSet, a StatefulSet without opt-in, or a Slurm `NodeSet` are not supported, even with a workload key. Multi-worker LeaderWorkerSet gangs (`LWS_GROUP_SIZE > 1` or the `leaderworkerset.sigs.k8s.io/size > 1` annotation, with label compatibility fallback) are always bypassed fail-open with `MultiNodeUnsupported`, even when `allow-statefulset` or `workload-key` is set. Because LeaderWorkerSet Pods are owned by a `StatefulSet`, single-worker LeaderWorkerSet replicas (`size: 1`) require `hibernaut.gke.io/allow-statefulset: "true"`.

[`workload-key-pod.yaml`](../examples/workloads/workload-key-pod.yaml) is a standalone Pod with `workload-key: demo-standalone` and `replica-index: "0"`. Its `Hibernaut` resource is named `demo-standalone-0`. The Pod uses `generateName`, so create it with `kubectl create` instead of `kubectl apply`:

```bash
kubectl create -n "${WORKLOAD_NS}" -f ./examples/workloads/workload-key-pod.yaml
kubectl get hibernauts,pods -n "${WORKLOAD_NS}" -w
```

Kubernetes does not recreate a bare Pod after a preemption. Run the same `kubectl create` command again: the new Pod gets a new name, keeps the same workload key and replica index, and warm-restores from the last snapshot.

To clean up, delete the Pods and then the `Hibernaut` resource, which removes its snapshots:

```bash
kubectl delete pods -n "${WORKLOAD_NS}" -l app.kubernetes.io/name=demo-standalone --wait=true
kubectl delete hibernaut -n "${WORKLOAD_NS}" demo-standalone-0 --ignore-not-found --wait=true
```

## StatefulSet (Experimental)

Hibernaut can checkpoint each StatefulSet Pod as an independent single-node workload. It does not coordinate ordinals as a gang.

- Add the annotation `hibernaut.gke.io/allow-statefulset: "true"` and the label `hibernaut.gke.io/enabled: "true"` to the Pod template.
- Use `podManagementPolicy: Parallel`, so that a restoring ordinal does not block the others.
- Prefer `ReadWriteMany` volumes, such as Filestore. A `ReadWriteOnce` Persistent Disk must detach from the preempted VM before the replacement Pod starts, which took 48 s to 314 s in testing. Hibernaut emits `StatefulSetPVCWarning` and `RWOPVCAttachDelayWarning` for such volumes.
- The `Hibernaut` resource is named `sts-<pod>`. For [`statefulset-spot.yaml`](../examples/workloads/statefulset-spot.yaml), that is `sts-statefulset-spot-0`.

```bash
kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/statefulset-spot.yaml
kubectl get hibernauts,statefulsets,pods -n "${WORKLOAD_NS}" -w
```

## Indexed Job and JobSet sweeps

Hyperparameter sweeps and other arrays of independent single-node tasks can run in parallel when each task has its own checkpoint. Indexed `batch/v1` Job sweeps and Indexed `JobSet` sweeps are `Supported`; `StatefulSet` remains `Experimental`.

- Use `completionMode: Indexed` on the `Job` or `JobSet` `replicatedJobs[].template.spec`.
- Set `hibernaut.gke.io/independent-tasks: "true"` on the `Job` or `JobSet`, or on the Pod template. Hibernaut bypasses `NonIndexed` multi-Pod Jobs and `NonIndexed` multi-Pod JobSet `replicatedJobs` that set this annotation with a `MultiNodeUnsupported` warning.
- Do not set multi-node environment variables (such as `NNODES` or `GROUP_WORLD_SIZE` above 1, or `WORLD_SIZE` above the Pod's GPU count) or `--nnodes > 1` container arguments. Hibernaut treats such Pods as multi-node and bypasses them.
- Each index gets its own `Hibernaut` resource and fails independently of the others:
  - For an Indexed `batch/v1` `Job`: `<job>` for index 0, and `<job>-<index>` for indexes > 0.
  - For an Indexed `JobSet` sweep: `<jobset>-<replicatedJob>-<jobIndex>` for completion index 0, and `<jobset>-<replicatedJob>-<jobIndex>-<completionIndex>` for completion indexes > 0.

Examples:

- [`indexed-sweep-job.yaml`](../examples/workloads/indexed-sweep-job.yaml): two independent 1-GPU tasks in a `batch/v1` Indexed `Job` (`Hibernaut` resources `indexed-sweep` and `indexed-sweep-1`).
- [`jobset-sweep.yaml`](../examples/workloads/jobset-sweep.yaml): two independent 1-GPU trials in an Indexed `JobSet` (`Hibernaut` resources `jobset-sweep-trial-0` and `jobset-sweep-trial-0-1`).

```bash
kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/indexed-sweep-job.yaml
kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/jobset-sweep.yaml
kubectl get hibernauts,jobsets,pods -n "${WORKLOAD_NS}" -w
```

## Multi-Pod loosely coupled workloads matrix and gotchas

Hibernaut supports running many independent single-node GPU Pods concurrently under one parent resource, queue, or GPU node, as long as each Pod owns an independent checkpoint stream and does not require cross-node collective communication (such as multi-node NCCL or RDMA).

| Pattern | Required identity / opt-in | Per-Pod `Hibernaut` CR | Status | Notes |
| :--- | :--- | :--- | :--- | :--- |
| Indexed `batch/v1` `Job` sweep | `completionMode: Indexed` + `hibernaut.gke.io/independent-tasks: "true"` | `<job>` (index 0), `<job>-<index>` | Supported | `NonIndexed` sweeps are bypassed (`MultiNodeUnsupported`). |
| Indexed `JobSet` sweep | `completionMode: Indexed` + `hibernaut.gke.io/independent-tasks: "true"` | `<jobset>-<replicatedJob>-<jobIndex>` (plus `-<completionIndex>` when > 0) | Supported | Supports scaling both `completions`/`parallelism` and `replicatedJobs[].replicas` when each task is independent. |
| Multi-Pod Kueue `PodGroup` | `kueue.x-k8s.io/pod-group-name` + per-Pod replica discriminator (`hibernaut.gke.io/replica-index`, `kueue.x-k8s.io/pod-group-pod-index`, or `batch.kubernetes.io/job-completion-index`) | `podgroup-<group>-<replica>` | Supported | Multi-Pod groups without a discriminator are bypassed (`UnsupportedWorkload`). |
| Custom controller / standalone Pod array | `hibernaut.gke.io/workload-key` + distinct `hibernaut.gke.io/replica-index` per Pod | `<key>-<replica>` | Supported | Set a controller `OwnerReference` so pending Pods can be recreated automatically; supports manual CR `trigger-preemption` for `restartPolicy: Never`. |
| `StatefulSet` (independent ordinals) | `hibernaut.gke.io/allow-statefulset: "true"` + `podManagementPolicy: Parallel` | `sts-<pod>` | Experimental | Remains Experimental because RWO PVC detach delays and ordinal/DNS coupling are workload-managed. |

Keep five operational gotchas in mind when running loosely coupled multi-Pod workloads:

1. **Per-Pod workload keys and collision protection:** Every concurrently running Pod must map to a unique `Hibernaut` CR via a distinct `hibernaut.gke.io/workload-key` or `hibernaut.gke.io/replica-index`. If a second active Pod resolves to an already-bound `Hibernaut` CR without a distinct replica index, Hibernaut bypasses the newcomer fail-open (`Warning WorkloadKeyCollision`) and refuses conflicting commits so sibling Pods never overwrite each other's checkpoints.
2. **PodGroup, Indexed Job, and JobSet sweep semantics:** Multi-Pod `PodGroup` members must carry a replica discriminator, and multi-Pod `Job` / `JobSet` sweeps must declare both `completionMode: Indexed` and `hibernaut.gke.io/independent-tasks: "true"`. Any Pod with multi-node environment variables (`NNODES > 1`, `GROUP_WORLD_SIZE > 1`, `WORLD_SIZE > podGPUs`, `LWS_GROUP_SIZE > 1`), `--nnodes > 1` arguments, or multi-worker LeaderWorkerSet annotations (`leaderworkerset.sigs.k8s.io/size > 1`) is bypassed fail-open (`MultiNodeUnsupported`).
3. **Sub-node co-packing on multi-GPU nodes (for example 8x 1-GPU Pods on an 8-GPU host):** Co-packed captures share both the node-wide upload worker semaphore (`HIBERNAUT_GCS_SHARED_UPLOAD_WORKERS`, enabled by default so concurrent captures do not oversubscribe upload connections) and the node-wide transfer buffer pool (`agent.nodeMemoryBudgetMiB`), narrowing the shared compressed pool when `gcs.maxCompressedInflightMiB` is set explicitly (never multiplying per session). `hibernaut-agent` attributes live per-Pod VRAM via kubelet PodResources (caching VRAM before pausing NVML collectors) and bounds the static memcg fallback to `min(maxBound, pageAlign4K(T + max(4 GiB, headroom(n), T/4)))` where `T = n * min(HIBERNAUT_MEMCG_PER_GPU_EVACUATION_GIB, gpuMemoryTotal)`. On restore, `hibernaut-controller` caps each node's aggregate restore egress charge at `controller.estimatedNodeRestoreGbps` so 8 concurrent 1-GPU restores on one host do not starve restores on other nodes.
4. **Multi-container sidecar cold-start (`containers[0]` only):** Hibernaut checkpoints and warm-restores only `spec.containers[0]`. Secondary application containers, logging/metrics/proxy sidecars, and native `initContainer` sidecars with `restartPolicy: Always` always cold-start on the replacement Pod alongside the warm-restored primary container.
5. **Preemption and failure independence:** Each Pod replica has its own `Hibernaut` CR and checkpoint lifecycle. A Spot preemption, Kueue eviction, manual `hibernaut.gke.io/trigger-preemption: "true"` capture, or `fallback-policy: Fail` halt affects only that individual replica index without stopping or checkpointing healthy sibling Pods.

## Multi-process launchers and CUDA Graphs

Hibernaut works with common single-node launchers without extra configuration:

- `torchrun`, `torch.multiprocessing.spawn`, and custom `multiprocessing` scripts work as is. Hibernaut counts the active GPU processes on each capture and restore, up to 64 local processes.
- Do not set `LOCAL_WORLD_SIZE` or `NPROC_PER_NODE` lower than the number of GPU processes. Hibernaut raises a lower value to the active process count and logs a warning.
- Single-node Ray, started with `ray.init()` inside one Pod, is supported, including fractional-GPU actors. If your script starts new `@ray.remote` actors after a restore on another node, set `RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER=0` in the container environment from the start, before `ray.init()` runs. This setting binds Ray's internal services and dashboard to `127.0.0.1`.
- CUDA Graphs restore when their memory is private to one GPU. CUDA Graphs combined with peer-to-peer, IPC, or NVLS multicast buffers fall back to a cold restart. When you use CUDA Graphs with NCCL on multi-GPU H100, H200, or B200 nodes, set `NCCL_NVLS_ENABLE=0`.
- Containers with `securityContext.readOnlyRootFilesystem: true` are supported.

## Unsupported workloads and bypass

When an opted-in Pod does not meet the requirements, Hibernaut admits it unchanged and does not checkpoint it. Hibernaut adds the annotation `hibernaut.gke.io/bypassed: "true"` to the Pod, emits a warning event, and increments the `hibernaut_webhook_bypassed_total` metric. The following table lists the common causes:

| Cause | Warning event |
| :--- | :--- |
| Multi-node or multi-Pod workloads: Jobs with `parallelism` above 1 without `independent-tasks`, multi-Pod PyTorchJobs, multi-worker LeaderWorkerSet gangs (`LWS_GROUP_SIZE > 1` or the `leaderworkerset.sigs.k8s.io/size > 1` annotation, with label compatibility fallback), `NonIndexed` sweeps, or Pods with multi-node environment variables or `--nnodes > 1` args | `MultiNodeUnsupported` |
| Concurrent active non-terminal Pod resolving to an already-bound `Hibernaut` resource without a distinct `hibernaut.gke.io/replica-index` | `WorkloadKeyCollision` |
| Pods requesting RDMA resources (`rdma/*`, `networking.gke.io.networks/*`), mounting `/dev/infiniband`, or carrying GKE RDMA network annotations (non-RDMA 1-GPU Pods on RDMA nodes are still admitted normally) | `RDMAUnsupported` |
| KubeRay `RayCluster` or `RayJob` Pods (including `K8sJobMode` submitter Jobs; run single-node `ray.init()` inside a `batch/v1` Job instead) | `RayUnsupported` |
| 0-GPU / 0-TPU Pods when no Ready non-GPU/non-TPU node matching `HIBERNAUT_CPU_AGENT_NODE_SELECTOR` exists and no eligible CPU-only `ComputeClass` is selected (or when `hibernaut-agent-cpu` is skipped) | `CPUOnlyUnsupported` |
| Cloud TPU Pods requesting `google.com/tpu` | `TPUUnsupported` |
| Unsupported owners: Deployment, ReplicaSet, DaemonSet, StatefulSet without opt-in (including single-worker LeaderWorkerSet without `allow-statefulset`), or bare Pods without `workload-key` or `pod-group-name` | `UnsupportedWorkload` |
| Slurm (Slinky `NodeSet` or `slurmd`) Pods | `SlurmUnsupported` |
| Privileged containers | `PrivilegedUnsupported` |
| `hostNetwork`, `hostPID`, or `hostIPC` | `HostNamespaceUnsupported` |

Pods with `hostPath` volumes, a shared process namespace, elevated Linux capabilities, or mounts over system paths are also bypassed. For the complete list, see [`security-model.md`](./security-model.md).

To check whether a Pod was bypassed:

```bash
kubectl get pod -n "${WORKLOAD_NS}" <POD_NAME> \
  -o jsonpath='{.metadata.annotations.hibernaut\.gke\.io/bypassed}{"\n"}'
kubectl get events -n "${WORKLOAD_NS}" --field-selector reason=UnsupportedWorkload
```

For other symptoms, see [Troubleshooting](./troubleshooting-and-uninstall.md).

## What's next

- [Preemption scenarios](./preemption.md): test Spot, Kueue, and PriorityClass preemption.
- [Checkpoint storage](./storage.md): retention settings such as `max-fallback-snapshots` and `max-snapshot-age`.
- [Configuration reference](./configuration.md): every Helm value, label, and annotation.
