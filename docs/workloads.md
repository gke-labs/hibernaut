# Workload integration guide

Hibernaut checkpoints single-node GPU workloads and single-node x86_64 CPU-only workloads on explicitly labeled non-GPU pools (`n2d`, `n4`, `c4d`, `n2`, and `c4` Supported; `c3d`, `c3`, `e2`, `n4d`, `c2d`, and `t2d` Experimental) without application changes. Starting in `v0.3.0`, it also supports Experimental, opt-in multi-node TCP gang workloads and double opt-in KubeRay (see [Multi-node gang checkpoint and restore](./multi-node.md)). This guide lists the workload types that Hibernaut supports, the labels and annotations each one needs, and a runnable example for each type.

## Supported workload types

Each opted-in workload replica gets its own `Hibernaut` resource, which tracks snapshots and restores for that replica. The following table summarizes the contract for each workload type:

| Workload type | Requirements | `Hibernaut` resource name | Status | Example |
| :--- | :--- | :--- | :--- | :--- |
| [`batch/v1` Job](#batchv1-job) | One Pod at a time; `restartPolicy: Never` with `podReplacementPolicy: Failed` | `<job>` | Supported | [`pytorch-spot-1gpu-job.yaml`](../examples/workloads/pytorch-spot-1gpu-job.yaml) |
| [JobSet](#jobset) (`jobset.x-k8s.io/v1alpha2`) | Single node: `replicas: 1`, `parallelism: 1`, `completions: 1` | `<jobset>-<replicatedJob>-0` | Supported | [`jobset-spot.yaml`](../examples/workloads/jobset-spot.yaml) |
| [Kubeflow PyTorchJob](#kubeflow-pytorchjob) (`kubeflow.org/v1`) | One `Master` replica with 1 to 8 GPUs, no `Worker` replicas | `<pytorchjob>-master-0` | Supported | [`pytorchjob-spot.yaml`](../examples/workloads/pytorchjob-spot.yaml) |
| [Kueue Pod and PodGroup](#kueue-pod-and-podgroup) | `kueue.x-k8s.io/pod-group-name`; a replica discriminator when the group has more than one Pod | `podgroup-<group>-<replica>` | Supported | [`kueue-pod-job.yaml`](../examples/kueue-pod-job.yaml) |
| [Custom controller or standalone Pod](#custom-controllers-and-standalone-pods) | `hibernaut.gke.io/workload-key`; `hibernaut.gke.io/replica-index` for multiple replicas | `<key>-<replica>`, or `<key>` without a replica index | Supported | [`workload-key-pod.yaml`](../examples/workloads/workload-key-pod.yaml) |
| [StatefulSet](#statefulset-experimental) | `hibernaut.gke.io/allow-statefulset: "true"`; `podManagementPolicy: Parallel` recommended; supports non-zero `spec.ordinals.start` | `sts-<pod>`, for example `sts-<statefulset>-0` | Experimental | [`statefulset-spot.yaml`](../examples/workloads/statefulset-spot.yaml) |
| [Deployment (`replicas: 1`)](#deployment-replicas--1-hibernate) | `spec.replicas <= 1` and `Recreate` or `RollingUpdate` with `maxSurge: 0` (`"0%"`) | `deploy-<deployment>` | Supported (cross-cluster Experimental) | [`deployment-hibernate.yaml`](../examples/deployment-hibernate.yaml) |
| [LeaderWorkerSet (`size: 1`)](#leaderworkerset-size-1-experimental) | `leaderworkerset.sigs.k8s.io/name` and group size `1` (no `allow-statefulset` needed) | `lws-<name>-<groupIndex>` | Experimental | [`lws-single-node.yaml`](../examples/workloads/lws-single-node.yaml) |
| [Kubeflow Trainer v2 TrainJob (`numNodes: 1`)](#kubeflow-trainer-v2-trainjob-numnodes-1-experimental) | `numNodes: 1`; opt in only the trainer `replicatedJob` via `runtimePatches` | `<trainjob>-node-0` | Experimental | [`trainjob-single-node.yaml`](../examples/trainjob-single-node.yaml) |
| [Indexed Job or JobSet sweep](#indexed-job-and-jobset-sweeps) | `completionMode: Indexed` and `hibernaut.gke.io/independent-tasks: "true"` | Job: `<job>` / `<job>-<index>`; JobSet: `<jobset>-<replicatedJob>-<jobIndex>` (plus `-<index>` for completion index > 0) | Supported | [`indexed-sweep-job.yaml`](../examples/workloads/indexed-sweep-job.yaml), [`jobset-sweep.yaml`](../examples/workloads/jobset-sweep.yaml) |
| [Multi-node `IndexedJob`](./multi-node.md#4-supported-multi-node-workloads) (GPU and CPU, incl. JAX/XLA 1 GPU/proc) | `multiNode.enabled: true`, `hibernaut.gke.io/multi-node: "true"`, `completionMode: Indexed`, `completions == parallelism >= 2` | `<job>` (index 0), `<job>-<index>` | Experimental (opt-in) | [`indexed-job.yaml`](../examples/multi-node/indexed-job.yaml), [`jax-multinode-gpu.yaml`](../examples/multi-node/jax-multinode-gpu.yaml) |
| [Multi-node `JobSet`](./multi-node.md#4-supported-multi-node-workloads) (`jobset.x-k8s.io/v1alpha2`) | `multiNode.enabled: true`, `hibernaut.gke.io/multi-node: "true"`; non-opted-in `dependsOn: Complete` initializers excluded | `<jobset>-<replicatedJob>-<jobIndex>` (plus `-<index>` for index > 0) | Experimental (opt-in) | [`jobset-ddp.yaml`](../examples/multi-node/jobset-ddp.yaml) |
| [Multi-node `PyTorchJob`](./multi-node.md#4-supported-multi-node-workloads) (`kubeflow.org/v1`) | `multiNode.enabled: true`, `hibernaut.gke.io/multi-node: "true"`; `Master` (0 or 1) + `Worker`, no `elasticPolicy` | `<pytorchjob>-<master\|worker>-<index>` | Experimental (opt-in) | [`pytorchjob.yaml`](../examples/multi-node/pytorchjob.yaml) |
| [Multi-node `TrainJob`](./multi-node.md#4-supported-multi-node-workloads) (`numNodes >= 2`) | `multiNode.enabled: true`, `hibernaut.gke.io/multi-node: "true"` on trainer `replicatedJob` via `runtimePatches` | `<trainjob>-<replicatedJob>-<jobIndex>` (plus `-<index>` for index > 0) | Experimental (opt-in) | [`trainjob.yaml`](../examples/multi-node/trainjob.yaml) |
| [Multi-node `LeaderWorkerSet`](./multi-node.md#4-supported-multi-node-workloads) (`size >= 2`) | `multiNode.enabled: true`, `hibernaut.gke.io/multi-node: "true"`; default `M2`, `restartPolicy: None` allows worker `M1` | `sts-<pod>` (one gang per replica group) | Experimental (opt-in) | [`lws.yaml`](../examples/multi-node/lws.yaml) |
| [KubeRay `RayCluster` / `RayJob`](./multi-node.md#41-opt-in-multi-node-kuberay-multinoderayenabledtrue) (multi-node) | `multiNode.enabled: true`, `multiNode.ray.enabled: true`, `hibernaut.gke.io/multi-node: "true"`; standalone `RayJob` requires explicit `spec.submissionMode: HTTPMode` (`K8sJobMode` or omitted is Kueue-managed only; no `spec.clusterSelector`); always `M2` | `<name>-<group>-<slot>` | Experimental (double opt-in) | [`kuberay-cluster.yaml`](../examples/multi-node/kuberay-cluster.yaml) |
| [0-worker KubeRay `RayCluster` / `RayJob`](./multi-node.md#42-zero-worker-kuberay-non-gang-127002-loopback-path) | `multiNode.enabled: true`, `multiNode.ray.enabled: true`, `enabled: "true"` on head template; same `RayJob` `submissionMode` and `clusterSelector` rules (non-gang `127.0.0.2` loopback) | `<name>-headgroup-0` | Experimental (double opt-in) | [`kuberay-zero-worker.yaml`](../examples/multi-node/kuberay-zero-worker.yaml) |

By default (`multiNode.enabled: false`, or without `hibernaut.gke.io/multi-node: "true"`), multi-node gang workloads and KubeRay clusters stay bypassed fail-open and are admitted unchanged; `hibernaut.gke.io/enabled: "true"` alone stays 100% single-node. See [Multi-node gang checkpoint and restore](./multi-node.md) for opt-in setup, JAX/XLA requirements, and KubeRay caveats, and [Unsupported workloads and bypass](#unsupported-workloads-and-bypass) for bypass reasons.

## Before you begin

- Install Hibernaut on a GKE Standard cluster. See the [quickstart](./quickstart.md).
- Create a workload namespace with Pod Security Admission `baseline` pinned to `v1.33`, and export its name as `WORKLOAD_NS`. See [Preemption scenarios](./preemption.md#before-you-begin).
- Install the controller for each workload type you plan to use: the [JobSet](https://jobset.sigs.k8s.io/) controller (`v0.13.0` verified), the Kubeflow Training Operator (`v1.9.4` verified) for `kubeflow.org/v1` PyTorchJobs, Kubeflow Trainer v2 (`v2.4.0` verified), LeaderWorkerSet (`v1.1.0` verified), KubeRay (`v1.6.2` verified, for opt-in KubeRay), and [Kueue](https://kueue.sigs.k8s.io/) (`v0.19.10` or `v0.20.x` with `kueue.x-k8s.io/v1beta2`; verified on `v0.20.11` with `v1beta1` unserved, including TAS, FairSharing, `WorkloadPriorityClass`, `WorkloadRequestUseMergePatch`, and MultiKueue).
- Run the commands in this guide from the root of a local clone of the repository (`git clone --branch v0.3.0 https://github.com/gke-labs/hibernaut.git`).

## Opt in a workload

These rules apply to every workload type:

- Add the label `hibernaut.gke.io/enabled: "true"` to the Pod template. The examples also put it on the workload object. The admission webhook only mutates Pods that carry this label.
- Run each replica on a single node, with 1 to 8 GPUs per Pod (16 on `a2-megagpu-16g`), or 0 GPUs on a labeled x86_64 CPU pool (`hibernaut-enabled=true`; `n2d`, `n4`, `c4d`, `n2`, and `c4` Supported, other listed x86_64 families Experimental; see [Spot VM preemption for CPU-only workloads](./preemption.md#spot-vm-preemption-for-cpu-only-workloads)). `cuda-checkpoint` restores onto the same GPU model and GPU count, so keep each GPU node pool or ComputeClass to one GPU architecture.
- Set `terminationGracePeriodSeconds` high enough for in-place captures. The examples use 180, which gives Kueue, PriorityClass, and simulated preemptions a 170 s budget (`min(300 s, terminationGracePeriodSeconds - 10 s)`).
- Use `hibernaut.gke.io/fallback-policy` to choose what happens when a warm restore is not possible. The default, `ColdRestart`, starts the workload again from the beginning, or from its own application checkpoint if it writes one. `Fail` stops the workload instead.
- **Multi-container Pods (`containers[0]` only):** Hibernaut checkpoints and warm-restores only the primary container (`spec.containers[0]`). Secondary application containers and sidecars (such as logging, metrics, or proxy sidecars, as well as native `initContainer` sidecars with `restartPolicy: Always`) are **not** checkpointed and always **cold-start** on the replacement Pod alongside the warm-restored `containers[0]`. Place the workload you want checkpointed in `spec.containers[0]`, and ensure sidecars tolerate restarting cleanly after a preemption. Multi-container Istio/Envoy sidecars are out of scope: standard Istio injection is **not** automatically bypassed (`NET_ADMIN` and `NET_RAW` are outside `isBypassedLinuxCapability`, and Istio CNI adds none), and `holdApplicationUntilProxyStarts` can place `istio-proxy` at `containers[0]` (causing Hibernaut to checkpoint the proxy instead of the workload); require `sidecar.istio.io/inject: "false"` on opted-in Pods.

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

- Use one `Master` replica with 1 to 8 GPUs and no `Worker` replicas for single-node mode. Without `multiNode.enabled: true` and `hibernaut.gke.io/multi-node: "true"`, Hibernaut bypasses multi-Pod PyTorchJobs with a `MultiNodeUnsupported` warning (for opt-in multi-node PyTorchJobs, see [`multi-node.md`](./multi-node.md#4-supported-multi-node-workloads)).
- The example uses `restartPolicy: OnFailure` on the replica spec.
- The `Hibernaut` resource is named `<pytorchjob>-master-0`. For [`pytorchjob-spot.yaml`](../examples/workloads/pytorchjob-spot.yaml), that is `pytorchjob-spot-master-0`.
- If you install the Kubeflow Training Operator after Hibernaut, `hibernaut-controller` starts watching PyTorchJobs within 60 s.

```bash
kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/pytorchjob-spot.yaml
kubectl get hibernauts,pytorchjobs,pods -n "${WORKLOAD_NS}" -w
```

## Kubeflow Trainer v2 TrainJob (`numNodes: 1`) (Experimental)

Hibernaut supports single-node Kubeflow Trainer v2 `TrainJob` workloads (`numNodes: 1`) backed by JobSet without adding `TrainJob` ClusterRole RBAC.

- Use `spec.runtimePatches` to attach `hibernaut.gke.io/enabled: "true"`, `terminationGracePeriodSeconds`, and your `nodeSelector` strictly to the trainer `replicatedJob` Pod template (do not label the top-level JobSet or initializer jobs).
- Non-opted-in initializer `replicatedJobs` (such as `dataset-initializer` and `model-initializer`) are excluded from the single-Pod JobSet count when every active opted-in `replicatedJob` reaches them strictly via JobSet `dependsOn` edges with `status: "Complete"` through uniquely named, acyclic, non-opted-in intermediates (supporting both direct edges and multi-hop chains such as `node -> model-initializer -> dataset-initializer`). Concurrent, `status: "Ready"`, reversed, cyclic, opted-in intermediate, and `numNodes > 1` jobs stay bypassed fail-open with `MultiNodeUnsupported` (for opt-in `numNodes >= 2` `TrainJob` gangs, enable `multiNode.enabled: true` and `hibernaut.gke.io/multi-node: "true"`; see [`multi-node.md`](./multi-node.md#4-supported-multi-node-workloads)).
- Kueue eviction detection walks up to two `ownerReferences` hops through cached JobSet objects (`JobSet -> TrainJob`), requiring no extra RBAC.
- **Verification scope (`v0.2.2`):** Verified end to end in `v0.2.1` with a non-opted-in `dataset-initializer` (`dependsOn` `Complete`), `runtimePatches`, real 2-hop Kueue preemption, `numNodes: 2` bypass, and zero `TrainJob` RBAC, and re-verified on the frozen `v0.2.2` release-candidate digest with Kubeflow Trainer `v2.4.0` (cross-node warm restore, 1.468 s save / 798 ms restore, 0 cold restarts, zero `TrainJob` RBAC). Remains `Experimental` pending multi-day soak coverage.

```bash
kubectl apply -n "${WORKLOAD_NS}" -f ./examples/trainjob-single-node.yaml
kubectl get hibernauts,jobsets,pods -n "${WORKLOAD_NS}" -w
```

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

Kubernetes does not recreate a bare Pod with `restartPolicy: Never` after a Spot preemption or a Kueue eviction. Your launcher or controller must create the replacement Pod, with the same `kueue.x-k8s.io/pod-group-name` and the same replica discriminator. The Pod name can change. Hibernaut matches the replacement to the `Hibernaut` resource and warm-restores it. Prefer creating the replacement after the preempted Pod exits; in `v0.2.1`, a replacement admitted while the source Pod is still completing an active `Snapshotting` capture attaches via `pending:<snapID>` and warm-restores once committed, whereas a second concurrent active Pod outside that capture window is bypassed with `WorkloadKeyCollision` and cold-starts.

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
- Pods owned by a Deployment with `replicas > 1` or `maxSurge > 0`, a standalone ReplicaSet, a DaemonSet, a StatefulSet without opt-in, or a Slurm `NodeSet` are not supported, even with a workload key. Multi-worker LeaderWorkerSet gangs (`LWS_GROUP_SIZE > 1` or the `leaderworkerset.sigs.k8s.io/size > 1` annotation, with label compatibility fallback) are bypassed fail-open with `MultiNodeUnsupported` unless opted into multi-node gang mode (`multiNode.enabled: true` and `hibernaut.gke.io/multi-node: "true"`), even when `allow-statefulset` or `workload-key` is set. Single-worker LeaderWorkerSet groups (`size: 1`) are resolved natively without `hibernaut.gke.io/allow-statefulset: "true"`.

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
- Non-zero `spec.ordinals.start` is supported in `v0.3.0`: Hibernaut tracks absolute ordinals `[start, start + replicas)` across desired-state reconciliation, garbage collection, and Kueue-evicted capture.
- The `Hibernaut` resource is named `sts-<pod>`. For [`statefulset-spot.yaml`](../examples/workloads/statefulset-spot.yaml), that is `sts-statefulset-spot-0`.

```bash
kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/statefulset-spot.yaml
kubectl get hibernauts,statefulsets,pods -n "${WORKLOAD_NS}" -w
```

<a id="deployment-replicas--1-hibernate-experimental"></a>

## Deployment (`replicas = 1`) hibernate

Hibernaut can checkpoint and warm-restore a single-replica `apps/v1` `Deployment` on Spot preemption, Kueue or Pod disruption, and scale-to-zero hibernation (`1 -> 0 -> 1`).

- **Eligibility:** `spec.replicas` must be `<= 1` (omitted defaults to `1` in Kubernetes), and `spec.strategy.type` must be `Recreate`, or `RollingUpdate` (or omitted default) with `maxSurge: 0` (or `"0%"`). Deployments with `replicas > 1` or `maxSurge > 0`, or whose lookup fails transiently, are admitted unchanged with an `UnsupportedWorkload` warning.
- **Identity and rollout safety:** Hibernaut creates one CR named `deploy-<name>` (hash-truncated to 63 characters when long) and stamps `status.templateHash` with the Pod's `pod-template-hash` on first admission. A Pod warm-restores only when its `pod-template-hash` equals `status.templateHash`. On an image or template rollout (hash mismatch), admission abandons prior snapshots in status first (scheduling async deletion strictly in cluster-owned buckets), updates `status.templateHash`, and admits the new Pod in a clean `ColdRestart`.
- **Zero rollout waste and scale-to-zero capture:** On an API delete without a disruption signal, `hibernaut-agent` captures only when `spec.replicas == 0`, the Deployment is not being deleted, and the Pod matches the Deployment's current ReplicaSet and template (simultaneous template edits plus scale-to-zero skip capture). Normal `replicas: 1` rollouts and `kubectl delete deployment` skip capture. Manually deleting a Pod (`kubectl delete pod`) while `replicas: 1` skips capture and the replacement Pod restores the last committed snapshot; run `kubectl rollout restart deployment/<name>` for a clean cold start. To disable capture on scale-to-zero while keeping preemption capture, add `hibernaut.gke.io/hibernate-on-scale-zero: "false"` to the Deployment or Pod template annotations.
- **Retention and cross-cluster scope:** Scaled-to-zero snapshots stay retained in `Suspended` phase for `controller.suspendedPodRetentionSeconds` (86400 s / 24 h default), overridable via `hibernaut.gke.io/orphan-grace-period`. Deleting the Deployment or exceeding the retention window deletes the CR and removes its owned snapshots. Starting in `v0.3.0`, cross-cluster single-replica `Deployment` continuation (`replicas == 1`, `cross-cluster: "true"` or MultiKueue, Experimental) warm-restores when `WorkloadState` carries a verified `hmacV2`, source phase `Suspended` or `Migrating`, and a matching portable `TemplateHashV2` (`th2-<40hex>`, immune to cross-cluster `pod-template-hash` drift). Legacy `v0.2.2` pointers without `hmacV2` and template-drift rollouts start cleanly in `ColdRestart`; see [Cross-cluster single-replica Deployment continuation](./multikueue.md#cross-cluster-single-replica-deployment-continuation).
- **Verification scope (`v0.2.2`):** Graduated to `Supported` in `v0.2.2` after 26/26 controlled `1 -> 0 -> 1` hibernation cycles and 4/4 `maxSurge: 0` template rollouts (clean fresh starts) in the 48.04 h soak, plus 2/2 organic GCE Spot warm restores in the `v0.2.2` CPU-only follow-on run (3/3 cumulative organic Spot with `v0.2.1`, 0 cold restarts).

```bash
kubectl apply -n "${WORKLOAD_NS}" -f ./examples/deployment-hibernate.yaml
kubectl get hibernauts,deployments,pods -n "${WORKLOAD_NS}" -w
# Hibernate (scale to zero) and wake back up (warm restore):
kubectl scale deployment -n "${WORKLOAD_NS}" deployment-hibernate --replicas=0
kubectl scale deployment -n "${WORKLOAD_NS}" deployment-hibernate --replicas=1
```

## LeaderWorkerSet (`size: 1`) (Experimental)

Single-worker `LeaderWorkerSet` groups (`size: 1`) resolve natively to `lws-<name>-<groupIndex>` (`FixedPodIdentity: true`) without requiring `hibernaut.gke.io/allow-statefulset: "true"`. If `hibernaut.gke.io/allow-statefulset: "true"` is explicitly set, Hibernaut keeps the legacy `sts-<pod>` CR name for `v0.2.0` compatibility. Multi-worker groups (`size > 1` or `LWS_GROUP_SIZE > 1`) stay bypassed fail-open with `MultiNodeUnsupported` unless opted into multi-node gang mode with `multiNode.enabled: true` and `hibernaut.gke.io/multi-node: "true"` (see [`multi-node.md`](./multi-node.md#4-supported-multi-node-workloads)).

- Kueue eviction tracking walks up to two `ownerReferences` hops using already-cached `StatefulSet` objects (`Pod -> StatefulSet -> LeaderWorkerSet`), with no extra `LeaderWorkerSet` ClusterRole RBAC.
- Each group replica uses its own independent checkpoint stream.
- **Verification scope (`v0.2.2`):** Verified end to end in `v0.2.1` without `allow-statefulset` (including 2-hop Kueue preemption, `size: 2` bypass, and zero `LeaderWorkerSet` RBAC), and re-verified on the frozen `v0.2.2` release-candidate digest with LeaderWorkerSet `v1.1.0` (1.081 s save / 908 ms restore, `size: 2` bypassed). During the `v0.2.1` 36.10 h soak, it captured 1 organic Spot preemption cleanly and stayed `Suspended` awaiting `us-central1` L4 Spot capacity; remains `Experimental` pending full organic-soak restore coverage.

```bash
kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/lws-single-node.yaml
kubectl get hibernauts,statefulsets,pods -n "${WORKLOAD_NS}" -w
```

## KubeRay guidance

By default (`multiNode.ray.enabled: false`), KubeRay `RayCluster`, `RayJob`, and `RayService` Pods are bypassed fail-open with `RayUnsupported`. Starting in `v0.3.0`, enabling both `multiNode.enabled: true` and `multiNode.ray.enabled: true` unlocks Experimental KubeRay support for:

- **Multi-node `RayCluster` and `RayJob`:** Whole-cluster full-gang (`M2`) checkpoint/restore (with `hibernaut.gke.io/multi-node: "true"`), including multi-GPU-per-node and `MultiKueue` failover. Standalone `RayJob` requires explicit `spec.submissionMode: HTTPMode` (omitted defaults to `K8sJobMode` and is declined fail-open with `Warning GangConfigConflict`), while `K8sJobMode` (or omitted) is supported only for Kueue-managed `RayJob`; non-empty `spec.clusterSelector` is also declined with `Warning GangConfigConflict`. See [`multi-node.md` section 4.1](./multi-node.md#41-opt-in-multi-node-kuberay-multinoderayenabledtrue) and [`examples/multi-node/kuberay-cluster.yaml`](../examples/multi-node/kuberay-cluster.yaml).
- **0-worker `RayCluster` and `RayJob` (non-gang `127.0.0.2` loopback):** Head-only clusters (`enabled: "true"` on the head template; `multi-node: "true"` not required; same `RayJob` `submissionMode` and `clusterSelector` rules as above) bind `--node-ip-address=127.0.0.2` and `--dashboard-host=0.0.0.0` with `0` gang-state ConfigMap entries. Review the `127.0.0.2` caveats (`64 MiB` Plasma ghost-limit headroom, `4 GiB` `uint32` `GhostLimit` ceiling, `NO_PROXY`, TLS SANs, Ray Client `:10001` local-only vs. `:8265` Jobs API external, and `VLLM_HOST_IP=127.0.0.2`) in [`multi-node.md` section 4.2](./multi-node.md#42-zero-worker-kuberay-non-gang-127002-loopback-path) and [`examples/multi-node/kuberay-zero-worker.yaml`](../examples/multi-node/kuberay-zero-worker.yaml).

`RayService` remains bypassed fail-open.

### Collapse single-node Ray to a `batch/v1` Job

For single-node or 1-worker Ray workflows (up to 8 GPUs on one host, or supported CPU-only nodes), collapse the workload into a `batch/v1` `Job` calling `ray.init()` locally instead of deploying a `RayCluster`. Always set `RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER=0` (without it, spawning new `@ray.remote` actors after restore stalls) and do not use `runtime_env` (which fails capture with CRIU `Dump eventpoll` `-1 err:0`). Note the 512 MiB CRIU ghost-file limit if large unlinked Plasma objects accumulate:

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: ray-single-node
  labels:
    hibernaut.gke.io/enabled: "true"
spec:
  backoffLimit: 6
  podReplacementPolicy: Failed
  template:
    metadata:
      labels:
        hibernaut.gke.io/enabled: "true"
    spec:
      restartPolicy: Never
      terminationGracePeriodSeconds: 180
      nodeSelector:
        cloud.google.com/compute-class: hibernaut-spot-l4
      containers:
      - name: ray-job
        image: rayproject/ray-ml:2.40.0-py311-gpu
        env:
        - name: RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER
          value: "0"
        command: ["python3", "-u", "-c"]
        args:
        - |
          import ray
          ray.init()
          print("Cluster resources:", ray.cluster_resources(), flush=True)
        resources:
          limits:
            nvidia.com/gpu: "1"
```

### Why multi-Pod `RayCluster` requires whole-cluster `M2` (not single-Pod mode)

Migrating a single worker Pod of a `RayCluster` (for example a CPU head Pod plus one GPU worker Pod) independently in single-node mode is not safe without coordinating the whole cluster, which is why opt-in KubeRay always uses full-gang (`M2`) over stable VIPs:

- **Static IP-bound raylet sockets:** Restoring the GPU worker Pod on a new node changes its Pod IP, breaking live TCP connections and raylet endpoints bound to the old address.
- **Rejected `DEAD` `NodeID` self-termination:** The GCS on the head Pod marks the paused worker's `NodeID` as `DEAD` once heartbeat timeouts expire across the migration window and rejects or forces self-termination if the restored raylet reconnects with that ID.
- **`K8sJobMode` submitter breakage:** Disconnecting the worker or driver across capture/restore breaks job submission state tracked by the KubeRay `K8sJobMode` submitter Job.
- **Kueue whole-cluster suspension:** Kueue suspends and evicts the entire `RayCluster` as one unit, so head and worker cannot migrate independently.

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
4. **Multi-container sidecar cold-start (`containers[0]` only):** Hibernaut checkpoints and warm-restores only `spec.containers[0]`. Secondary application containers, logging/metrics/proxy sidecars, and native `initContainer` sidecars with `restartPolicy: Always` always cold-start on the replacement Pod alongside the warm-restored primary container. Multi-container Istio/Envoy sidecars are out of scope: standard Istio injection is **not** automatically bypassed (`NET_ADMIN` and `NET_RAW` are outside `isBypassedLinuxCapability`, and Istio CNI adds none), and `holdApplicationUntilProxyStarts` can place `istio-proxy` at `containers[0]` (causing Hibernaut to checkpoint the proxy instead of the workload); require `sidecar.istio.io/inject: "false"` on opted-in Pods.
5. **Preemption and failure independence:** Each Pod replica has its own `Hibernaut` CR and checkpoint lifecycle. A Spot preemption, Kueue eviction, manual `hibernaut.gke.io/trigger-preemption: "true"` capture, or `fallback-policy: Fail` halt affects only that individual replica index without stopping or checkpointing healthy sibling Pods.

## Multi-process launchers and CUDA Graphs

Hibernaut works with common single-node launchers without extra configuration:

- `torchrun`, `torch.multiprocessing.spawn`, and custom `multiprocessing` scripts work as is. Hibernaut counts the active GPU processes on each capture and restore, up to 64 local processes.
- Do not set `LOCAL_WORLD_SIZE` or `NPROC_PER_NODE` lower than the number of GPU processes. Hibernaut raises a lower value to the active process count and logs a warning.
- Single-node Ray, started with `ray.init()` inside one Pod, warm-restores existing actors and spawns new `@ray.remote` actors when `RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER=0` is set from initial launch before `ray.init()` runs (binding Ray's internal services and dashboard to `127.0.0.1`) and `runtime_env` is **not** used. Verified live on `rayproject/ray:2.40.0-py311-cpu` (`n2d-standard-8`, `16Gi` memory limit) with both default Plasma sizing and `object_store_memory=256MiB` (note CRIU's 512 MiB ghost-file limit if large unlinked Plasma objects accumulate). Without `RAY_ENABLE_WINDOWS_OR_OSX_CLUSTER=0`, spawning a new `@ray.remote` actor after restore stalls; with `runtime_env` enabled, capture fails with CRIU `Dump eventpoll` (`-1 err:0`). Without `multiNode.enabled: true` and `multiNode.ray.enabled: true`, KubeRay `RayCluster`/`RayJob` remain bypassed fail-open (`RayUnsupported`).
- **JAX/XLA on CUDA (1 GPU per process):** Single-node JAX/XLA warm-restores with both `XLA_PYTHON_CLIENT_PREALLOCATE=true` and `false` when host RAM accommodates XLA CUDA-Graph carrier demotion; multi-node JAX/XLA (Experimental, opt-in) supports 1-GPU-per-process serialized collective launches via transparent `dlsym` NCCL gate interception with an explicit heartbeat timeout `> 100 s` (for example `1800 s`). Multi-GPU-per-process concurrent launches emit `Warning GangNCCLUnalignable` and decline cuts fail-open. See [`multi-node.md` section 5](./multi-node.md#5-multi-node-jaxxla-on-cuda).
- CUDA Graphs restore when their memory is private to one GPU. CUDA Graphs combined with peer-to-peer, IPC, or NVLS multicast buffers fall back to a cold restart. When you use CUDA Graphs with NCCL on multi-GPU H100, H200, or B200 nodes, set `NCCL_NVLS_ENABLE=0`.
- Containers with `securityContext.readOnlyRootFilesystem: true` are supported.

## Unsupported workloads and bypass

When an opted-in Pod does not meet the requirements, Hibernaut admits it unchanged and does not checkpoint it. Hibernaut adds the annotation `hibernaut.gke.io/bypassed: "true"` to the Pod, emits a warning event, and increments the `hibernaut_webhook_bypassed_total` metric. The following table lists the common causes:

| Cause | Warning event |
| :--- | :--- |
| Multi-node or multi-Pod workloads without multi-node opt-in (`multiNode.enabled: true` + `hibernaut.gke.io/multi-node: "true"`): Jobs with `parallelism` above 1 without `independent-tasks`, multi-Pod PyTorchJobs, multi-worker LeaderWorkerSet gangs (`LWS_GROUP_SIZE > 1` or `leaderworkerset.sigs.k8s.io/size > 1`), `NonIndexed` sweeps, or Pods with multi-node environment variables or `--nnodes > 1` args | `MultiNodeUnsupported` |
| Opted-in multi-node workload (`IndexedJob`, `JobSet`, `PyTorchJob`, `TrainJob`, `LeaderWorkerSet`, or KubeRay) failing gang eligibility or spec-shape checks (for example `completions != parallelism`, missing owner/label, unmapped slot, reserved `hibernaut-gang` volume, exceeded projected Pod metadata budget, or an existing live bypassed Pod in the `RayCluster`) | `GangOptInDeclined` |
| Conflicting multi-node configuration (for example both `multi-node: "true"` and `independent-tasks: "true"`, standalone `RayJob` with `K8sJobMode` or omitted `submissionMode`, non-empty `spec.clusterSelector`, other unsupported KubeRay options, or opted-in multi-node / 0-worker `RayService` Pods when `multiNode.ray.enabled=true`) | `GangConfigConflict` |
| Concurrent active non-terminal Pod resolving to an already-bound `Hibernaut` resource without a distinct `hibernaut.gke.io/replica-index` | `WorkloadKeyCollision` |
| Pods requesting RDMA/GPUDirect resources (`rdma/*`, `nvidia.com/rdma*`, `mellanox.com/*`, or `networking.gke.io.networks/*` with RDMA-named suffixes only), mounting `/dev/infiniband`, referencing DRA `roce`, carrying GKE RDMA network annotations, including `tcpxo-daemon`/`rxdm` sidecars, or setting RDMA/TCPX/TCPXO NCCL overrides; multi-node gang Pods additionally decline `devices.gke.io/*rdma*`, **any** DRA `spec.resourceClaims` / `resources.claims` (including non-RDMA GPU DRA claims), and **any** multi-network Pod (`> 1` interface across `networking.gke.io/interfaces`, `networking.gke.io/networks`, or `k8s.v1.cni.cncf.io/networks`); non-RDMA 1-GPU Pods on RDMA nodes and standard TCP-pinned multi-node GPU Pods are still admitted normally | `RDMAUnsupported` |
| KubeRay `RayCluster`, `RayJob`, or `RayService` Pods when `multiNode.ray.enabled` is `false`, or non-opted-in multi-worker `RayCluster`/`RayJob`/`RayService` Pods without `hibernaut.gke.io/multi-node: "true"` (when `multiNode.ray.enabled=true`, opted-in multi-node or 0-worker `RayService` Pods emit `Warning GangConfigConflict` instead; enable `multiNode.enabled: true` and `multiNode.ray.enabled: true` for `RayCluster`/`RayJob`, or run single-node `ray.init()` inside a `batch/v1` Job) | `RayUnsupported` |
| 0-GPU / 0-TPU Pods when no Ready non-GPU/non-TPU node matching `HIBERNAUT_CPU_AGENT_NODE_SELECTOR` exists and no eligible CPU-only `ComputeClass` is selected (or when `hibernaut-agent-cpu` is skipped) | `CPUOnlyUnsupported` |
| Cloud TPU Pods requesting `google.com/tpu` | `TPUUnsupported` |
| Unsupported owners: Deployment (`replicas > 1`, `maxSurge > 0`, or lookup error), standalone ReplicaSet, DaemonSet, StatefulSet without opt-in (multi-worker LWS hits `MultiNodeUnsupported`), or bare Pods without `workload-key` or `pod-group-name` | `UnsupportedWorkload` |
| Slurm (Slinky `NodeSet` or `slurmd`) Pods | `SlurmUnsupported` |
| Privileged containers | `PrivilegedUnsupported` |
| `hostNetwork`, `hostPID`, or `hostIPC` | `HostNamespaceUnsupported` |
| `spec.runtimeClassName` other than unset, `""`, exact `"runc"`, or an entry in `controller.allowedRuntimeClasses` (including `"nvidia"`, `"gvisor"`, and `"kata"`), or a containerd runtime other than `io.containerd.runc.v2` | `RuntimeClassUnsupported` |

Pods with `hostPath` volumes, a shared process namespace, elevated Linux capabilities, or mounts over system paths are also bypassed. For the complete list, see [`security-model.md`](./security-model.md).

To check whether a Pod was bypassed:

```bash
kubectl get pod -n "${WORKLOAD_NS}" <POD_NAME> \
  -o jsonpath='{.metadata.annotations.hibernaut\.gke\.io/bypassed}{"\n"}'
kubectl get events -n "${WORKLOAD_NS}" --field-selector reason=UnsupportedWorkload
```

For other symptoms, see [Troubleshooting](./troubleshooting-and-uninstall.md).

## What's next

- [Multi-node gang checkpoint and restore](./multi-node.md): opt-in multi-node TCP gangs, JAX/XLA, and KubeRay.
- [Preemption scenarios](./preemption.md): test Spot, Kueue, and PriorityClass preemption.
- [Checkpoint storage](./storage.md): retention settings such as `max-fallback-snapshots` and `max-snapshot-age`.
- [Configuration reference](./configuration.md): every Helm value, label, and annotation.
