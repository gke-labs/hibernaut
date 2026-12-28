# Hibernaut runnable examples

This directory contains Kubernetes manifests and Helm values files that show Hibernaut checkpointing and warm-restoring GPU and x86_64 CPU-only workloads on GKE Standard with Cloud Storage, without application changes. The examples cover Spot VM preemption, Kueue and plain `PriorityClass` priority preemption, and MultiKueue failover across regions. Each file starts with comments that explain its purpose and how to run it.

## Prerequisites

- Hibernaut v0.3.0 installed in the `hibernaut-system` namespace. See [`docs/quickstart.md`](../docs/quickstart.md).
- A workload namespace with Pod Security Admission `baseline` pinned to `v1.33`, which Kubernetes 1.34 and later need for the Hibernaut `preStop` hook:

  ```bash
  export WORKLOAD_NS="ml-spot"
  kubectl create namespace "${WORKLOAD_NS}" --dry-run=client -o yaml | kubectl apply -f -
  kubectl label namespace "${WORKLOAD_NS}" \
    pod-security.kubernetes.io/enforce=baseline \
    pod-security.kubernetes.io/enforce-version=v1.33 \
    --overwrite
  ```

- Spot quota for the GPUs that each example requests. Most examples use the turnkey `hibernaut-spot-l4` ComputeClass and NVIDIA L4 GPUs.
- For Kueue examples: Kueue 0.19.10 or later with the `kueue.x-k8s.io/v1beta2` API, a `LocalQueue` named `lq-hibernaut`, and the frameworks you use (`batch/job`, `pod`, `kubeflow.org/pytorchjob`) enabled under `integrations.frameworks`. See [Kueue priority preemption](../docs/preemption.md#kueue-priority-preemption).
- For the MultiKueue example: a manager cluster and worker clusters, with Hibernaut installed on every worker. See [Run Hibernaut with MultiKueue](../docs/multikueue.md).

## Helm values files

Apply these files on top of your own values file with an extra `-f` flag:

| File | Use it to | Guide |
| :--- | :--- | :--- |
| [`gcs-zonal-rapid-values.yaml`](./gcs-zonal-rapid-values.yaml) | Store snapshots in a Cloud Storage Zonal Rapid Storage bucket | [Checkpoint storage](../docs/storage.md#use-a-zonal-rapid-storage-bucket) |
| [`multikueue-worker-values.yaml`](./multikueue-worker-values.yaml) | Configure one MultiKueue worker cluster: shared, regional, and peer buckets, the shared HMAC Secret, and stockout timing | [Run Hibernaut with MultiKueue](../docs/multikueue.md) |
| [`s3-minio-values.yaml`](./s3-minio-values.yaml) | Store snapshots in S3-compatible storage, such as in-cluster MinIO | [Checkpoint storage](../docs/storage.md#use-s3-compatible-storage) |

## Preemption scenarios

The following examples show each scenario:

| File | Scenario | GPUs | Guide |
| :--- | :--- | :--- | :--- |
| [`workloads/pytorch-spot-1gpu-job.yaml`](./workloads/pytorch-spot-1gpu-job.yaml) | Spot Job on the `hibernaut-spot-l4` ComputeClass; the quickstart default | 1 L4 | [Spot VM with ComputeClasses](../docs/preemption.md#spot-vm-preemption-with-computeclasses) |
| [`workloads/pytorch-spot-nodepool-job.yaml`](./workloads/pytorch-spot-nodepool-job.yaml) | Spot Job on a manual GKE node pool, without a ComputeClass | 1 L4 | [Spot VM on manual node pools](../docs/preemption.md#spot-vm-preemption-on-manual-node-pools) |
| [`spot-pytorch-fsdp-job.yaml`](./spot-pytorch-fsdp-job.yaml) | `torchrun` FSDP training on Spot | 2 L4 | [Spot VM with ComputeClasses](../docs/preemption.md#spot-vm-preemption-with-computeclasses) |
| [`workloads/pytorch-spot-job.yaml`](./workloads/pytorch-spot-job.yaml) | `torchrun` DDP training on Spot | 2 L4 | [Spot VM with ComputeClasses](../docs/preemption.md#spot-vm-preemption-with-computeclasses) |
| [`workloads/kueue-priority-preemption.yaml`](./workloads/kueue-priority-preemption.yaml) | Kueue `WorkloadPriorityClass` preemption, checkpointed in place without a node cordon | 2 L4 | [Kueue priority preemption](../docs/preemption.md#kueue-priority-preemption) |
| [`workloads/priorityclass-preemption.yaml`](./workloads/priorityclass-preemption.yaml) | Plain kube-scheduler `PriorityClass` preemption | 1 L4 | [PriorityClass preemption](../docs/preemption.md#priorityclass-preemption) |
| [`multikueue-spot-job.yaml`](./multikueue-spot-job.yaml) | MultiKueue cross-region Spot Job with stockout eviction | 1 L4 | [Run Hibernaut with MultiKueue](../docs/multikueue.md) |
| [`workloads/pytorch-generic-gpu-job.yaml`](./workloads/pytorch-generic-gpu-job.yaml) | Cloud-neutral 1-GPU Job with no GKE ComputeClass or cloud-specific selectors (for `storage.provider: "s3"` or generic Kubernetes) | 1 GPU | [Use S3-compatible storage](../docs/storage.md#use-s3-compatible-storage) |
| [`spot-cpu-computeclass.yaml`](./spot-cpu-computeclass.yaml) | Homogeneous Spot CPU ComputeClass (`n2d` AMD Milan, Warden-safe `hibernaut-enabled: "true"`, `nodePoolAutoCreation.enabled: true`, 120s/5s Spot preemption notice, taint-free default) for x86_64 CPU-only workloads | 0 GPUs (CPU-only) | [Spot VM preemption for CPU-only workloads](../docs/preemption.md#spot-vm-preemption-for-cpu-only-workloads) |
| [`spot-cpu-computeclass-startup-taint.yaml`](./spot-cpu-computeclass-startup-taint.yaml) | Opt-in Spot CPU ComputeClass adding `startup-taint.cluster-autoscaler.kubernetes.io/hibernaut-agent-cpu=pending:NoSchedule` to wait for `hibernaut-agent-cpu` `/readyz` on cold 0 -> 1 scale-up (verified on GKE 1.37.3+) | 0 GPUs (CPU-only) | [Spot VM preemption for CPU-only workloads](../docs/preemption.md#spot-vm-preemption-for-cpu-only-workloads) |
| [`manual-trigger-rbac.yaml`](./manual-trigger-rbac.yaml) | Least-privilege namespaced RBAC `Role` and `RoleBinding` for custom controllers triggering `hibernaut.gke.io/trigger-preemption: "true"` on `Hibernaut` CRs | N/A | [Manual checkpoint trigger](../docs/preemption.md#manual-checkpoint-trigger-for-custom-controllers) |

## Workload types

The following examples cover each supported workload type:

| File | Workload type | Status | Guide |
| :--- | :--- | :--- | :--- |
| [`workloads/jobset-spot.yaml`](./workloads/jobset-spot.yaml) | Single-node JobSet (`jobset.x-k8s.io/v1alpha2`) | Supported | [JobSet](../docs/workloads.md#jobset) |
| [`workloads/pytorchjob-spot.yaml`](./workloads/pytorchjob-spot.yaml) | Single-Pod Kubeflow PyTorchJob (`kubeflow.org/v1`) | Supported | [Kubeflow PyTorchJob](../docs/workloads.md#kubeflow-pytorchjob) |
| [`kueue-pod-job.yaml`](./kueue-pod-job.yaml) | Kueue Pod and PodGroup with `max-fallback-snapshots: "0"`, `max-snapshot-age: "4h"`, and queue-wait retention beyond the 60 s standalone GC floor (`orphan-grace-period: "12h"`) | Supported | [Kueue Pod and PodGroup](../docs/workloads.md#kueue-pod-and-podgroup) |
| [`workloads/workload-key-pod.yaml`](./workloads/workload-key-pod.yaml) | Standalone or custom-controller Pod with `workload-key` and `replica-index` | Supported | [Custom controllers and standalone Pods](../docs/workloads.md#custom-controllers-and-standalone-pods) |
| [`workloads/statefulset-spot.yaml`](./workloads/statefulset-spot.yaml) | Opted-in StatefulSet | Experimental | [StatefulSet](../docs/workloads.md#statefulset-experimental) |
| [`deployment-hibernate.yaml`](./deployment-hibernate.yaml) | Single-replica Deployment (`replicas: 1`, `Recreate`) with scale-to-zero hibernation | Supported | [Deployment hibernate](../docs/workloads.md#deployment-replicas--1-hibernate) |
| [`workloads/lws-single-node.yaml`](./workloads/lws-single-node.yaml) | Native single-worker LeaderWorkerSet (`size: 1`) | Experimental | [LeaderWorkerSet](../docs/workloads.md#leaderworkerset-size-1-experimental) |
| [`trainjob-single-node.yaml`](./trainjob-single-node.yaml) | Single-node Kubeflow Trainer v2 `TrainJob` (`numNodes: 1`) with `runtimePatches` | Experimental | [TrainJob](../docs/workloads.md#kubeflow-trainer-v2-trainjob-numnodes-1-experimental) |
| [`workloads/indexed-sweep-job.yaml`](./workloads/indexed-sweep-job.yaml) | Indexed Job sweep with `independent-tasks` | Supported | [Indexed sweeps](../docs/workloads.md#indexed-job-and-jobset-sweeps) |
| [`workloads/jobset-sweep.yaml`](./workloads/jobset-sweep.yaml) | Indexed JobSet sweep with `independent-tasks` | Supported | [Indexed sweeps](../docs/workloads.md#indexed-job-and-jobset-sweeps) |

The `batch/v1` Job examples and the Indexed JobSet sweep example (`workloads/jobset-sweep.yaml`) use `restartPolicy: Never` with `podReplacementPolicy: Failed`, so the controller creates a replacement Pod only after the preempted Pod has terminated. The single-node JobSet (`workloads/jobset-spot.yaml`) and PyTorchJob examples use `restartPolicy: OnFailure`, and the StatefulSet example uses the StatefulSet default, `Always`.

## Multi-node gang and KubeRay examples (Experimental, opt-in)

The [`multi-node/`](./multi-node) directory contains namespace-agnostic manifests with `@sha256:`-pinned public container images and `terminationGracePeriodSeconds: 300`. They require `multiNode.enabled: true` (and `multiNode.ray.enabled: true` for the KubeRay examples). See [Multi-node gang checkpoint and restore](../docs/multi-node.md).

| File | Workload type | GPUs | Extra Helm flag |
| :--- | :--- | :--- | :--- |
| [`multi-node/indexed-job.yaml`](./multi-node/indexed-job.yaml) | 2-node `batch/v1` Indexed Job (PyTorch NCCL DDP, with CPU notes) | 2 L4 (1/node) | `multiNode.enabled: true` |
| [`multi-node/jobset-ddp.yaml`](./multi-node/jobset-ddp.yaml) | 2-node `JobSet` (PyTorch NCCL DDP) | 2 L4 (1/node) | `multiNode.enabled: true` |
| [`multi-node/pytorchjob.yaml`](./multi-node/pytorchjob.yaml) | 2-node Kubeflow `PyTorchJob` (1 `Master` + 1 `Worker`) | 2 L4 (1/node) | `multiNode.enabled: true` |
| [`multi-node/trainjob.yaml`](./multi-node/trainjob.yaml) | 2-node Kubeflow Trainer v2 `TrainJob` (`numNodes: 2`) | 2 L4 (1/node) | `multiNode.enabled: true` |
| [`multi-node/lws.yaml`](./multi-node/lws.yaml) | 2-node `LeaderWorkerSet` (`size: 2`) | 2 L4 (1/node) | `multiNode.enabled: true` |
| [`multi-node/kuberay-cluster.yaml`](./multi-node/kuberay-cluster.yaml) | 2-node KubeRay `RayCluster` (1 head + 1 worker, whole-cluster `M2`) | 2 L4 (1/node) | `multiNode.enabled: true`, `multiNode.ray.enabled: true` |
| [`multi-node/kuberay-zero-worker.yaml`](./multi-node/kuberay-zero-worker.yaml) | 0-worker KubeRay `RayCluster` (non-gang `127.0.0.2` loopback) | 0 GPUs (CPU-only) | `multiNode.enabled: true`, `multiNode.ray.enabled: true` |
| [`multi-node/jax-multinode-gpu.yaml`](./multi-node/jax-multinode-gpu.yaml) | 2-node JAX/XLA on CUDA (1 GPU/process, `1800 s` heartbeat) | 2 L4 (1/node) | `multiNode.enabled: true` |

## Benchmark and soak manifests

The [`benchmarks/`](./benchmarks) directory contains larger manifests that need multi-GPU Spot quota:

| File | Purpose |
| :--- | :--- |
| [`benchmarks/pytorch-8gpu-bench.yaml`](./benchmarks/pytorch-8gpu-bench.yaml) | 8-GPU DDP multi-hop benchmark on `hibernaut-spot-l4` |
| [`benchmarks/a3-highgpu-8g-training-job.yaml`](./benchmarks/a3-highgpu-8g-training-job.yaml) | 8-GPU training job on `hibernaut-spot-h100` |
| [`benchmarks/pytorch-16gpu-a2mega-bench.yaml`](./benchmarks/pytorch-16gpu-a2mega-bench.yaml) | 16-GPU DDP benchmark on `a2-megagpu-16g` |
| [`benchmarks/busy-noncoop-consistency-job.yaml`](./benchmarks/busy-noncoop-consistency-job.yaml) | 8-GPU consistency stress test with busy asynchronous GPU work |
| [`benchmarks/soak-test-12h.yaml`](./benchmarks/soak-test-12h.yaml) and [`benchmarks/soak-fleet-6workloads.yaml`](./benchmarks/soak-fleet-6workloads.yaml) | Multi-hour Spot soak workloads that upload telemetry to `GCS_BUCKET` |

The soak manifests upload small status objects with the workload's Kubernetes service account, which needs access to the bucket. See the comments at the top of each file.

## Verify and clean up

After you apply an example, watch its `Hibernaut` resource and trigger a capture with a [simulated preemption](../docs/preemption.md#simulated-preemption-for-testing):

```bash
kubectl get hibernauts -n "${WORKLOAD_NS}" -w
```

A successful run shows the events `SnapshotSaved` and `RestoreSucceeded`, the phase `Resumed`, and training logs that continue from the step after the checkpoint.

Delete each example with `--wait=true`, so that Hibernaut removes its snapshots before the `Hibernaut` resource goes away:

```bash
kubectl delete -n "${WORKLOAD_NS}" -f <EXAMPLE_FILE> --wait=true
```

The standalone Pod example uses `generateName` and has its own cleanup commands in its header.
