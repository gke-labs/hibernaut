# Preemption scenarios

Hibernaut checkpoints an opted-in GPU workload when it is preempted and warm-restores it on the next node, so training continues from the step it reached. This guide shows how to set up and test each preemption path: GCE Spot VM reclamation with or without Hibernaut ComputeClasses, Kueue priority preemption, plain kube-scheduler `PriorityClass` preemption, and simulated preemption for testing.

## Choose a scenario

The following table compares the preemption paths that Hibernaut handles:

| Scenario | Trigger signal | Capture budget | Node cordoned | Status | Example |
| :--- | :--- | :--- | :--- | :--- | :--- |
| [Spot VM with ComputeClasses](#spot-vm-preemption-with-computeclasses) | GCE metadata preemption or maintenance signal, kubelet graceful node shutdown | About 107 s, minus detection lag | Yes | Supported | [`pytorch-spot-1gpu-job.yaml`](../examples/workloads/pytorch-spot-1gpu-job.yaml) |
| [Spot VM on manual node pools](#spot-vm-preemption-on-manual-node-pools) | Same as Spot VM with ComputeClasses | About 107 s with `system-config.yaml`; 13 s without it | Yes | Supported | [`pytorch-spot-nodepool-job.yaml`](../examples/workloads/pytorch-spot-nodepool-job.yaml) |
| [Spot VM for CPU-only workloads](#spot-vm-preemption-for-cpu-only-workloads) | GCE Spot metadata preemption signal, kubelet graceful node shutdown | About 107 s on GKE 1.35+ 120 s pools; 13 s on default 30 s Spot CPU pools | Yes | Supported (`n2d`, `n4`, `c4d`, `n2`, `c4`); Experimental (`c3d`, `c3`, `e2`, `n4d`, `c2d`, `t2d`) | [`spot-cpu-computeclass.yaml`](../examples/spot-cpu-computeclass.yaml) |
| [DWS Flex-Start maxRunDuration](#dws-flex-start-maxrunduration-experimental) | Node recycling (`leadTimeSeconds: 3600`), GCE `shutdown-details/?recursive=true` `PENDING_STOP`, `node.gke.io/machine-termination-datetime`, or kubelet shutdown | Up to 300 s on `PENDING_STOP` or planned handoff; 13 s under default 15 s GNS (78 s ACPI cap if GNS is off) | Yes (non-preempting for planned handoff) | Experimental | Opt-in `computeClasses.flexStartClasses` or `flexStartFallback` |
| [Kueue priority preemption](#kueue-priority-preemption) | Kueue `Workload` eviction | `min(300 s, terminationGracePeriodSeconds - 10 s)` | No | Supported | [`kueue-priority-preemption.yaml`](../examples/workloads/kueue-priority-preemption.yaml) |
| [PriorityClass preemption](#priorityclass-preemption) | `DisruptionTarget` Pod condition set by kube-scheduler | Same as Kueue | No | Supported | [`priorityclass-preemption.yaml`](../examples/workloads/priorityclass-preemption.yaml) |
| [Simulated and manual preemption](#simulated-preemption-for-testing) | `hibernaut.gke.io/trigger-preemption` annotation on the `Hibernaut` resource | Same as Kueue | No | Supported (testing and custom controllers) | Any opted-in workload; [`manual-trigger-rbac.yaml`](../examples/manual-trigger-rbac.yaml) |

The capture budget is the time Hibernaut has to write the checkpoint before the node or Pod goes away. To check whether your workload state fits the Spot budget, see the [sizing guide](./known-issues.md#2-9-sku-state-sizing-guide-against-the-107-s-gce-spot-preemption-budget). For measured capture and restore times, see [`benchmarks.md`](./benchmarks.md).

> [!NOTE]
> With S3-compatible storage (`storage.provider: "s3"`), Hibernaut does not query the GCE metadata server. Spot detection then relies on kubelet graceful node shutdown alone. On GKE Spot node pools, use the default `storage.provider: "gcs"`.

## Before you begin

Every scenario in this guide needs the following:

- A GKE Standard cluster with Hibernaut installed. If you have not installed it yet, follow the [quickstart](./quickstart.md).
- `kubectl`, `gcloud`, and `helm` configured for the cluster.
- A local clone of the repository. Run all commands from its root directory:

  ```bash
  git clone --branch v0.2.2 https://github.com/gke-labs/hibernaut.git
  cd hibernaut
  ```

- A workload namespace with Pod Security Admission `baseline` pinned to `v1.33`. Hibernaut injects a loopback `preStop` hook that newer Pod Security versions reject; see [`security-model.md`](./security-model.md#41-why-prestophttpget-12700118443--psa-enforce-version-v133-are-used-and-kep-4940-ssrf-risk) for the reasoning and the residual risk.

  ```bash
  export PROJECT_ID="<YOUR_GCP_PROJECT_ID>"
  export WORKLOAD_NS="ml-spot"

  kubectl create namespace "${WORKLOAD_NS}" --dry-run=client -o yaml | kubectl apply -f -
  kubectl label namespace "${WORKLOAD_NS}" \
    pod-security.kubernetes.io/enforce=baseline \
    pod-security.kubernetes.io/enforce-version=v1.33 \
    --overwrite
  ```

## Spot VM preemption with ComputeClasses

This is the default path. The chart renders turnkey `hibernaut-spot-*` ComputeClasses that create Spot GPU node pools on demand with a 120 s kubelet shutdown grace period and a 5 s critical-Pod grace period, which gives Hibernaut about 107 s to capture state.

When GCE reclaims the VM, `hibernaut-agent` detects the preemption signal within about 500 ms, cordons the node, holds the container `SIGTERM` behind its `preStop` hook, and streams GPU memory and process memory to your bucket. The Job then creates a replacement Pod, which warm-restores on a healthy Spot node.

### Before you begin

- Keep the default `computeClasses.enabled: true` in your Helm values.
- Make sure the project has Spot quota for at least 1 NVIDIA L4 GPU in the region, and that the cluster `--autoprovisioning-locations` include zones that offer L4 GPUs.

### Steps

1. Submit the 1-GPU example Job:

   ```bash
   kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/pytorch-spot-1gpu-job.yaml
   ```

2. Wait until the Pod is running and the log shows training steps such as `[Step 005/120]`:

   ```bash
   kubectl logs -n "${WORKLOAD_NS}" job/pytorch-spot-1gpu -f
   ```

3. Trigger a real Spot preemption of the node that runs the Pod:

   ```bash
   POD_NAME="$(kubectl get pods -n "${WORKLOAD_NS}" -l job-name=pytorch-spot-1gpu \
     -o jsonpath='{.items[0].metadata.name}')"
   NODE_NAME="$(kubectl get pod -n "${WORKLOAD_NS}" "${POD_NAME}" -o jsonpath='{.spec.nodeName}')"
   NODE_ZONE="$(kubectl get node "${NODE_NAME}" \
     -o jsonpath='{.metadata.labels.topology\.kubernetes\.io/zone}')"

   gcloud compute instances simulate-maintenance-event "${NODE_NAME}" \
     --project="${PROJECT_ID}" \
     --zone="${NODE_ZONE}"
   ```

For multi-GPU training, use [`spot-pytorch-fsdp-job.yaml`](../examples/spot-pytorch-fsdp-job.yaml) or [`pytorch-spot-job.yaml`](../examples/workloads/pytorch-spot-job.yaml) instead. Both need at least 2 Spot L4 GPUs.

### Verify

1. Check the `Hibernaut` resource for the Job:

   ```bash
   kubectl get hibernaut -n "${WORKLOAD_NS}" pytorch-spot-1gpu -o wide
   kubectl describe hibernaut -n "${WORKLOAD_NS}" pytorch-spot-1gpu
   ```

2. Confirm the following:
   - The events show `PreemptionDetected`, `SnapshotSaved`, `RestoreStarted`, and `RestoreSucceeded`, in that order.
   - The phase is `Resumed`, or `Completed` after the last step. `coldRestartCount` is 0 or unset, and `lastSnapshotID` is set.
   - The log of the replacement Pod continues from the step after the checkpoint, without checksum errors:

     ```bash
     kubectl logs -n "${WORKLOAD_NS}" -l job-name=pytorch-spot-1gpu --tail=50
     ```

### Clean up

Delete the Job with `--wait=true` so that Hibernaut removes its snapshots from the bucket before the `Hibernaut` resource goes away:

```bash
kubectl delete -n "${WORKLOAD_NS}" -f ./examples/workloads/pytorch-spot-1gpu-job.yaml --wait=true
```

GKE removes the idle Spot GPU node after the cluster autoscaler idle window, which is about 10 minutes.

## Spot VM preemption on manual node pools

Use this path when you manage GPU node pools yourself with `gcloud` or Terraform instead of using ComputeClasses. Manual node pools and ComputeClass node pools can coexist in the same cluster. Set `computeClasses.enabled: false` only if you do not want the chart to create the turnkey ComputeClasses.

A manual node pool needs the kubelet settings in [`deploy/cluster/system-config.yaml`](../deploy/cluster/system-config.yaml): a 120 s shutdown grace period and a 5 s critical-Pod grace period. Without that file, GKE nodes use 30 s and 15 s. That leaves 15 s of non-critical grace, so Hibernaut gets only a 13 s capture budget and emits a `KubeletShutdownGraceTooShort` warning.

### Before you begin

- Use GKE 1.35.0-gke.1171000 or later, which applies kubelet shutdown settings from `--system-config-from-file`.
- Create a dedicated minimal node service account, as described in [quickstart section 1.2](./quickstart.md), and export its email as `NODE_SA`.
- Pick a zone in your region that offers NVIDIA L4 GPUs.
- If you set `agent.nodeSelector` in your Helm values (recommended on shared clusters), label the node pool with the same key and value. The webhook adds a matching node affinity to opted-in Pods, so they only land on nodes that run `hibernaut-agent`. See [`shared-cluster.md`](./shared-cluster.md) for details.

```bash
export CLUSTER_NAME="<YOUR_CLUSTER_NAME>"
export REGION="us-central1"
export ZONE="us-central1-a"
export NODE_SA="hibernaut-node-sa@${PROJECT_ID}.iam.gserviceaccount.com"
```

### Steps

1. Create a 1-GPU Spot L4 node pool that starts at zero nodes and scales up on demand:

   ```bash
   gcloud container node-pools create hibernaut-l4-manual \
     --cluster="${CLUSTER_NAME}" \
     --project="${PROJECT_ID}" \
     --region="${REGION}" \
     --node-locations="${ZONE}" \
     --service-account="${NODE_SA}" \
     --workload-metadata=GKE_METADATA \
     --image-type=UBUNTU_CONTAINERD \
     --machine-type=g2-standard-12 \
     --accelerator=type=nvidia-l4,count=1,gpu-driver-version=default \
     --spot \
     --enable-gvnic \
     --num-nodes=0 \
     --enable-autoscaling --min-nodes=0 --max-nodes=2 \
     --node-labels=hibernaut-enabled=true \
     --system-config-from-file=./deploy/cluster/system-config.yaml
   ```

   The `--node-labels` flag matches `agent.nodeSelector: {hibernaut-enabled: "true"}`. Drop it if you leave `agent.nodeSelector` empty. A maximum of 2 nodes leaves room for the replacement node during a warm restore.

2. Submit the example Job. It selects nodes with `cloud.google.com/gke-spot: "true"` and `cloud.google.com/gke-accelerator: nvidia-l4` instead of a ComputeClass:

   ```bash
   kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/pytorch-spot-nodepool-job.yaml
   kubectl logs -n "${WORKLOAD_NS}" job/pytorch-spot-nodepool -f
   ```

3. After the log shows training steps, trigger a Spot preemption:

   ```bash
   POD_NAME="$(kubectl get pods -n "${WORKLOAD_NS}" -l job-name=pytorch-spot-nodepool \
     -o jsonpath='{.items[0].metadata.name}')"
   NODE_NAME="$(kubectl get pod -n "${WORKLOAD_NS}" "${POD_NAME}" -o jsonpath='{.spec.nodeName}')"

   gcloud compute instances simulate-maintenance-event "${NODE_NAME}" \
     --project="${PROJECT_ID}" \
     --zone="${ZONE}"
   ```

Warm restore needs a node with the same GPU model and GPU count. In this example, the autoscaler adds a second node to the same pool. In your own setup, keep at least one node pool with a matching shape available.

### Verify

1. Confirm that no node reports a short kubelet grace period:

   ```bash
   kubectl get events -A --field-selector reason=KubeletShutdownGraceTooShort
   ```

   The command returns no events for nodes in `hibernaut-l4-manual`.

2. Check the `Hibernaut` resource and the training log as in the [ComputeClass scenario](#verify), using the name `pytorch-spot-nodepool`:

   ```bash
   kubectl describe hibernaut -n "${WORKLOAD_NS}" pytorch-spot-nodepool
   kubectl logs -n "${WORKLOAD_NS}" -l job-name=pytorch-spot-nodepool --tail=50
   ```

### Clean up

```bash
kubectl delete -n "${WORKLOAD_NS}" -f ./examples/workloads/pytorch-spot-nodepool-job.yaml --wait=true

gcloud container node-pools delete hibernaut-l4-manual \
  --cluster="${CLUSTER_NAME}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --quiet
```

<a id="spot-vm-preemption-for-cpu-only-workloads-experimental"></a>

## Spot VM preemption for CPU-only workloads

Hibernaut checkpoints and warm-restores single-node x86_64 CPU-only workloads with zero extra Helm flags (`arm64` is not supported):

- **Supported (`v0.2.2`):** `n2d`, `n4`, `c4d`, `n2`, and `c4`, each verified up to 256 GiB under Kueue preemption and within the measured 120 s Spot NIC-egress envelope (plain `PriorityClass` shares the same in-place capture budget up to 256 GiB; 256 GiB incompressible median save 58.85 s on `c4d-highmem-64`, 63.66 s on `n4-highmem-64`, 78.37 s on `c4-highmem-48`, 80.41 s on `n2-highmem-64`, and 83.56 s on `n2d-highmem-48`), with 0 cold restarts across organic GCE Spot warm restores: `n2d` 9/9 (10 GCE events, `v0.2.1`), `n4` 7/7 (`v0.2.1`), `c4d` 5/5 cumulative (4/4 `v0.2.1` + 1/1 `v0.2.2`), `n2` 5/5 cumulative (1/1 `v0.2.1` + 4/4 `v0.2.2` across 3 regions; the 2 `Deployment` organic restores on `n2-standard-4` were tracked in a separate lane and not double-counted), and `c4` 8/8 in `v0.2.2` across 2 regions (`us-central1` 4x, `us-east1` 4x; 8/8 GCE preemptions matched, plus `v0.2.1` 25/25 envelope and AMX `EINVAL` + `io_uring` `ENOSYS`).
- **Experimental:** `c3d` (2/5 cumulative organic Spot: 1/1 `v0.2.1` + 1/1 `v0.2.2` 48.04 h soak; 0 post-pin organic Spot preemptions occurred in the follow-on run [3 more needed for the 5/5 bar], plus 1 explained pre-pin floating-tag `image-digest` cold restart; 0 unexplained cold restarts), `c3` (benchmarked 25/25 in `v0.2.1`, not soaked), `e2` (benchmarked 18/18 in `v0.2.1` up to 96 GiB; `e2-highmem-16` has a 128 GiB VM ceiling and is `zstd` CPU-bound on compressible payloads: 96 GiB compressible took 113.65 s median save, exceeding the 107 s Spot budget, while 96 GiB incompressible took 79.46 s), and `n4d`, `c2d`, and `t2d` (new in `v0.2.2`; 1/1 same-node 256 MiB incompressible smoke test each on a pre-freeze build, 0 cold restarts, 0 OOMs).

For full 16 to 384 GiB compressible and incompressible lookup numbers, see [`benchmarks.md`](./benchmarks.md#x86_64-cpu-only-envelope-and-nic-egress-lookup).

- **Zero-flag second DaemonSet (`hibernaut-agent-cpu`):** The chart renders a dedicated `hibernaut-agent-cpu` DaemonSet using the exact same container image and digest as `hibernaut-agent`, with `HIBERNAUT_NODE_CLASS=cpu`, smaller resource requests (`100m` CPU / `256Mi` memory), and zero `/usr/local/nvidia` hostPath mounts. It targets `amd64`/`linux` non-GPU, non-TPU nodes (`cloud.google.com/gke-accelerator: DoesNotExist`, `nvidia.com/gpu.present: NotIn ["true"]`, `cloud.google.com/gke-tpu-accelerator: DoesNotExist`, `kubernetes.io/arch: In ["amd64"]`, `kubernetes.io/os: In ["linux"]`) matching the AND-composed effective CPU selector `merge(agent.nodeSelector, {"hibernaut-enabled": "true"})`.
- **Zero pods on unlabeled pools and zero GPU DaemonSet churn:** Until you label a CPU node pool or apply a CPU-only ComputeClass with `hibernaut-enabled=true` (plus any custom `agent.nodeSelector` keys), `hibernaut-agent-cpu` schedules 0 Pods, keeping `kube-system` and unlabeled CPU pools completely free of privileged agents. Enabling a CPU pool never modifies or rolls the GPU `hibernaut-agent` DaemonSet.
- **120 s preemption notice vs. 30 s default:** Configure the 120 s Spot preemption notice with `120 s / 5 s` kubelet graceful shutdown through [`deploy/cluster/system-config.yaml`](../deploy/cluster/system-config.yaml) on manual node pools (GKE 1.35 or later) or through a ComputeClass (GKE 1.36.0-gke.3204000 or later) to get an approximately 107 s capture budget (106.97 s to 106.98 s measured in `v0.2.1`); on high-memory shapes across `c4d`, `n4`, `c3d`, `c4`, `n2`, `n2d`, and `c3`, real 120 s Spot preemptions at 64 GiB incompressible saved in 15.26 s to 20.08 s (7/7), and 256 GiB incompressible Kueue captures fit the 107 s Spot budget (58.85 s to 83.56 s median). On existing 30 s Spot CPU pools, `hibernaut-agent-cpu` clamps the capture budget to 13 s, which fit a 4 GiB workload (5.65 s) but not a 32 GiB workload (aborted cleanly after 13.07 s and cold-restarted in `v0.2.0` testing), and emits at most one CPU-worded Node warning recommending the 120 s notice.
- **Opt-in startup readiness taint for cold 0 -> 1 scale-up:** `hibernaut-agent-cpu` installs the host seccomp profile (`hibernaut-runtime-default.json`) at earliest startup before passing `/readyz` (note that `/readyz` requires both host seccomp profile installation and Workload Identity / GCS token readiness). On Node Auto-Provisioning or scaled-to-zero CPU ComputeClass pools, use the opt-in [`examples/spot-cpu-computeclass-startup-taint.yaml`](../examples/spot-cpu-computeclass-startup-taint.yaml) manifest (which adds `startup-taint.cluster-autoscaler.kubernetes.io/hibernaut-agent-cpu=pending:NoSchedule` in `spec.nodePoolConfig.taints`; the default `examples/spot-cpu-computeclass.yaml` stays taint-free) so kube-scheduler holds workload Pods until `hibernaut-agent-cpu` is Ready on the new node. The leader `hibernaut-controller` watches `hibernaut-agent-cpu` Pods, strips only that exact taint using a conflict-safe JSON Patch once the agent Pod is Ready (incrementing `hibernaut_cpu_startup_taint_removals_total`, with zero Node write RBAC on the agent), and emits a `CPUStartupTaintStuck` Node Warning if the taint persists for 10 minutes or longer (including if Node patch fails or the key uses a mismatched value/effect). Custom ComputeClass `nodePoolConfig.taints` with `startup-taint.cluster-autoscaler.kubernetes.io/` is supported on GKE control plane versions whose ComputeClass admission allows that prefix (verified on GKE 1.37.3+); verify taint propagation on auto-provisioned pools in your cluster version before relying on it. On earlier GKE versions where ComputeClass admission rejects `kubernetes.io` taint keys, attach the taint directly on manually created node pools via `--node-taints=startup-taint.cluster-autoscaler.kubernetes.io/hibernaut-agent-cpu=pending:NoSchedule`, or use Image Streaming / `secondaryBootDisks` to warm the agent image.
- **Persistent labels only:** Always configure `hibernaut-enabled=true` persistently via `gcloud container node-pools create --node-labels` or ComputeClass `spec.nodePoolConfig.nodeLabels`, never with ephemeral `kubectl label nodes` (which is lost on node replacement and auto-scaling).

### Option A: Scaled-to-zero Spot CPU ComputeClass

Apply [`examples/spot-cpu-computeclass.yaml`](../examples/spot-cpu-computeclass.yaml) (homogeneous `n2d` `AMD Milan` with `nodePoolAutoCreation.enabled: true`, Warden-safe `hibernaut-enabled: "true"`, and 120s/5s graceful shutdown):

```bash
kubectl apply -f ./examples/spot-cpu-computeclass.yaml
```

If you set additional keys in Helm `agent.nodeSelector` (for example `team: ml`), add those same key/value pairs under `spec.nodePoolConfig.nodeLabels` in the ComputeClass. Schedule opted-in 0-GPU Pods with `hibernaut.gke.io/enabled: "true"` and `nodeSelector: {cloud.google.com/compute-class: hibernaut-spot-cpu-n2d}`. Hibernaut verifies the ComputeClass is strictly CPU-only and auto-created before admitting the Pod, allowing GKE 0 -> 1 scale-up cleanly.

### Option B: Manual Spot CPU node pool

Create a dedicated Spot CPU node pool with `--node-labels=hibernaut-enabled=true` (plus any custom `agent.nodeSelector` labels) and `--system-config-from-file=./deploy/cluster/system-config.yaml`:

```bash
gcloud container node-pools create hibernaut-spot-cpu-n2d \
  --cluster="${CLUSTER_NAME}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --service-account="${NODE_SA}" \
  --workload-metadata=GKE_METADATA \
  --image-type=COS_CONTAINERD \
  --machine-type=n2d-standard-16 \
  --min-cpu-platform="AMD Milan" \
  --spot \
  --enable-gvnic \
  --num-nodes=0 \
  --enable-autoscaling --min-nodes=0 --max-nodes=4 \
  --node-labels=hibernaut-enabled=true \
  --system-config-from-file=./deploy/cluster/system-config.yaml
```

Without at least one Ready labeled `amd64`/`linux` non-GPU/non-TPU node in the cluster (or an eligible CPU-only ComputeClass), Hibernaut admits 0-GPU Pods unchanged with `Warning CPUOnlyUnsupported`. On heterogeneous `e2` pools (mixed Intel and AMD hosts) or accidental cross-family placement, Hibernaut refuses the restore in preflight before downloading chunks (517 ms measured for `c3d` -> `n2d`), records each incompatible node hostname in `status.incompatibleRestoreNodes` without charging `restoreAttempts`, and excludes those hostnames on subsequent restore retries. Starting in `v0.2.2`, if the replacement Pod stays `PodScheduled=False` (`Unschedulable`) for `3m` (the same `HIBERNAUT_INCOMPATIBLE_ACCEL_PENDING_TIMEOUT` default timer as GPU `IncompatibleAcceleratorFallback`) while its hard hostname `NotIn` affinity covers `status.incompatibleRestoreNodes`, Hibernaut transitions to `ColdRestart` (clearing `restoreAttempts`, `restoreInterruptions`, and `incompatibleRestoreNodes`) or `Failed` (`failureReason: IncompatibleRestoreNodeUnschedulable`); see [known limitations](./known-issues.md#33-known-limitations) for the mixed-pool tradeoff.

## DWS Flex-Start maxRunDuration (Experimental)

GKE Dynamic Workload Scheduler (DWS) Flex-Start VMs terminate when their `maxRunDuration` expires. GKE `NodeKubeletConfig` restricts custom `shutdownGracePeriodSeconds` to Spot node pools (`0`, `30`, or `120`), so Hibernaut never emits `shutdownGracePeriodSeconds` on Flex-Start `ComputeClass` priorities. Instead, Hibernaut layers four mechanisms on Flex-Start nodes (detected via either `cloud.google.com/gke-flex-start: "true"` or `cloud.google.com/gke-provisioning: "flex-start"`):

- **Default 3600 s node recycling lead time:** Opt-in chart-rendered Flex-Start priorities (`computeClasses.flexStartClasses: true` or `flexStartFallback: true`) emit `flexStart.nodeRecycling.leadTimeSeconds: 3600` by default (`computeClasses.flexStartRecycleLeadSeconds`, `0` to `604800`, set to `0` to omit). This lets GKE start recycling a Flex-Start VM up to one hour before expiry. Default Spot GPU `ComputeClass` manifests are unchanged.
- **Metadata `PENDING_STOP` polling:** `hibernaut-agent` polls `/computeMetadata/v1/instance/shutdown-details/?recursive=true` alongside the existing preemption and maintenance endpoints. When `stopState` is `PENDING_STOP`, it triggers capture with budget `min(maxDuration - elapsed - 10 s, 300 s)`. Standard Spot preemption signals still take precedence when both fire.
- **Planned handoff on termination annotation:** When a Flex-Start Node carries a valid RFC3339 `node.gke.io/machine-termination-datetime` annotation, `hibernaut-agent` schedules a one-shot planned handoff at `T_term - (estimatedCapture + 60 s)` using `FlexStartPlannedHandoff`, cordoning the expiring node with a non-preempting cordon (`preempting: false`, including on the controller fallback cordon, so sibling co-packed Pods on the same node continue running until their own planned handoff instead of being clamped into a 13 s shutdown capture). Handoffs are deduplicated per workload and deadline, skip Pods started or restored after the window opens, preserve the planned-handoff status prefix across anti-affinity relaxation while `Snapshotting`, and cap capture at `max(5 s, until(T_term) - 10 s)` within the configured checkpoint timeout and `terminationGracePeriodSeconds - 10 s`.
- **Raw `maxRunDuration` fallback (best effort):** Under default GKE graceful node shutdown (GNS, 30 s total / 15 s critical), non-critical Pods receive 15 s, so Hibernaut preserves its kubelet-grace computation (13 s capture budget). Heavy checkpoints that exceed 13 s on raw expiry are best effort: Hibernaut aborts cleanly, leaves any prior committed snapshot intact via N-1 rollback, and falls back to cold restart if none remains. When GNS is disabled or unreadable on a Flex-Start node (roughly 90 s ACPI shutdown window), `hibernaut-agent` caps capture timeout (and WorkloadState persistence timeout) at `HIBERNAUT_FLEX_ACPI_CAPTURE_TIMEOUT_SECONDS` (set via `agent.extraEnv`, default `78`, clamped to `[10, 88]`).

DWS Flex-Start `maxRunDuration` stays `Experimental` in `v0.2.2`: the 51/51 `g2-standard-12` soak captures, the `v0.2.1` 38/38 `g2-standard-4` soak captures, and the 2-Pod `g2-standard-24` planned-handoff checks are all NVIDIA L4 `g2` shapes, and the 12 h `a2-ultragpu-8g` Flex-Start soak did not run `maxRunDuration` expiry (no non-L4 `maxRunDuration` soak has run yet).

## Kueue priority preemption

When a higher-priority Kueue workload needs quota held by a lower-priority one, Kueue evicts the lower-priority workload. Hibernaut checkpoints it in place without cordoning the healthy GPU node, so the higher-priority workload can start on that node right away. The `Hibernaut` resource enters the `Suspended` phase and stays protected from garbage collection for `controller.suspendedPodRetentionSeconds` (24 hours by default). When Kueue admits the workload again, it warm-restores.

This path supports `Job`, single-node `JobSet`, single-Pod `PyTorchJob`, and Kueue `Pod` and `PodGroup` workloads.

### Before you begin

- Install Kueue 0.19.10 or later, or 0.20 or later, with the `kueue.x-k8s.io/v1beta2` API.
- In `ConfigMap/kueue-manager-config` (namespace `kueue-system`), list every framework you use under `integrations.frameworks`: `batch/job`, `jobset.x-k8s.io/jobset`, `pod` (for Kueue `Pod` and `PodGroup`), and `kubeflow.org/pytorchjob`. Restart `deploy/kueue-controller-manager` after you edit the ConfigMap.
- If `waitForPodsReady` is enabled, set `waitForPodsReady.timeout` to `30m` or more. Cold Spot node provisioning plus the warm-restore budget can take up to 30 minutes on large 8-GPU shapes, and a shorter timeout evicts the workload during restore.
- Make sure the project has Spot quota for 2 NVIDIA L4 GPUs. Both example Jobs request 2 GPUs, and the example `ClusterQueue` holds exactly 2.

### Steps

1. Create the priority classes, the resource flavor, the `ClusterQueue`, and the `LocalQueue`. A cluster administrator usually does this once:

   ```bash
   kubectl apply -f - <<EOF
   apiVersion: kueue.x-k8s.io/v1beta2
   kind: WorkloadPriorityClass
   metadata:
     name: hibernaut-low-priority
   value: 100
   description: "Preemptible low-priority GPU training jobs"
   ---
   apiVersion: kueue.x-k8s.io/v1beta2
   kind: WorkloadPriorityClass
   metadata:
     name: hibernaut-high-priority
   value: 1000
   description: "Urgent high-priority GPU jobs that preempt low-priority quota"
   ---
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
     name: cq-hibernaut
   spec:
     namespaceSelector: {}
     preemption:
       withinClusterQueue: LowerPriority
     resourceGroups:
     - coveredResources: ["cpu", "memory", "nvidia.com/gpu"]
       flavors:
       - name: hibernaut-spot-l4-rf
         resources:
         - name: "cpu"
           nominalQuota: 64
         - name: "memory"
           nominalQuota: 256Gi
         - name: "nvidia.com/gpu"
           nominalQuota: 2
   ---
   apiVersion: kueue.x-k8s.io/v1beta2
   kind: LocalQueue
   metadata:
     name: lq-hibernaut
     namespace: ${WORKLOAD_NS}
   spec:
     clusterQueue: cq-hibernaut
   EOF
   ```

   On shared clusters, `hack/setup-tester-namespace.sh --with-kueue` can create the namespace and the `LocalQueue` instead. See [`shared-cluster.md`](./shared-cluster.md).

2. Submit only the low-priority Job. The `sed` command keeps everything before the first `---` separator:

   ```bash
   sed '/^---$/,$d' ./examples/workloads/kueue-priority-preemption.yaml \
     | kubectl apply -n "${WORKLOAD_NS}" -f -
   ```

3. Wait until the log shows several training steps, such as `[Step 005/090]`:

   ```bash
   kubectl logs -n "${WORKLOAD_NS}" -l job-name=hibernaut-kueue-low-prio -f
   ```

4. Submit the high-priority Job:

   ```bash
   sed -n '/^---$/,$p' ./examples/workloads/kueue-priority-preemption.yaml \
     | kubectl apply -n "${WORKLOAD_NS}" -f -
   kubectl get hibernauts,pods -n "${WORKLOAD_NS}" -w
   ```

### Verify

1. Confirm that the low-priority workload checkpointed without a node cordon:
   - `kubectl describe hibernaut -n "${WORKLOAD_NS}" hibernaut-kueue-low-prio` shows the phase `Suspended` and the events `SnapshotSaved` and `KueueSuspended`.
   - `kubectl get nodes` shows no `SchedulingDisabled` status on the GPU node.
   - The high-priority Job runs on the same node.
2. After the high-priority Job finishes its 20-step burst, Kueue admits the low-priority Job again. Confirm that its phase changes to `Resumed`, that `coldRestartCount` is 0 or unset, and that the log continues from the step after the checkpoint.

### Clean up

1. Delete both Jobs:

   ```bash
   kubectl delete -n "${WORKLOAD_NS}" -f ./examples/workloads/kueue-priority-preemption.yaml --wait=true
   ```

2. If you created the Kueue objects only for this test, delete them:

   ```bash
   kubectl delete localqueue -n "${WORKLOAD_NS}" lq-hibernaut
   kubectl delete clusterqueue cq-hibernaut
   kubectl delete resourceflavor hibernaut-spot-l4-rf
   kubectl delete workloadpriorityclass hibernaut-low-priority hibernaut-high-priority
   ```

<a id="priorityclass-preemption-experimental"></a>

## PriorityClass preemption

Without Kueue, kube-scheduler can preempt a lower-priority Pod to make room for a higher-priority one. kube-scheduler marks the victim with the `DisruptionTarget` condition and deletes it with its normal termination grace period. Hibernaut checkpoints the victim in place without cordoning the healthy GPU node. The higher-priority Pod starts on that node, and the replacement for the lower-priority Pod warm-restores when GPU capacity becomes free.

### Before you begin

- Keep the turnkey ComputeClasses enabled. The example uses `hibernaut-spot-l4`.
- Make sure you can create cluster-scoped `PriorityClass` objects.
- Make sure the project has Spot quota for at least 1 NVIDIA L4 GPU. With quota for 2 GPUs, the replacement Pod can restore on a new node before the high-priority Job finishes.
- Kueue is not required. If your Kueue configuration manages Jobs without a queue name (`manageJobsWithoutQueueName: true`), run this scenario in a namespace that Kueue does not manage.

### Steps

1. Create the two priority classes:

   ```bash
   kubectl apply -f - <<'EOF'
   apiVersion: scheduling.k8s.io/v1
   kind: PriorityClass
   metadata:
     name: hibernaut-low-priority
   value: 1000
   globalDefault: false
   description: "Preemptible GPU training jobs checkpointed by Hibernaut"
   ---
   apiVersion: scheduling.k8s.io/v1
   kind: PriorityClass
   metadata:
     name: hibernaut-high-priority
   value: 100000
   globalDefault: false
   description: "Urgent GPU jobs that preempt lower-priority Pods"
   EOF
   ```

2. Submit the low-priority Job and wait for training steps in its log:

   ```bash
   sed '/^---$/,$d' ./examples/workloads/priorityclass-preemption.yaml \
     | kubectl apply -n "${WORKLOAD_NS}" -f -
   kubectl logs -n "${WORKLOAD_NS}" job/hibernaut-pc-low -f
   ```

3. Submit the high-priority Job, pinned to the node that runs the low-priority Pod:

   ```bash
   NODE_NAME="$(kubectl get pods -n "${WORKLOAD_NS}" -l job-name=hibernaut-pc-low \
     -o jsonpath='{.items[0].spec.nodeName}')"

   sed -n '/^---$/,$p' ./examples/workloads/priorityclass-preemption.yaml \
     | sed "s/REPLACE_WITH_NODE_NAME/${NODE_NAME}/" \
     | kubectl apply -n "${WORKLOAD_NS}" -f -
   ```

The high-priority Job is not opted in to Hibernaut, so only the low-priority Job gets a `Hibernaut` resource.

### Verify

1. Confirm that the low-priority Pod was checkpointed in place:
   - `kubectl describe hibernaut -n "${WORKLOAD_NS}" hibernaut-pc-low` shows the events `PreemptionDetected` and `SnapshotSaved`.
   - `kubectl get nodes` shows no `SchedulingDisabled` status on the GPU node, and the high-priority Pod runs there.
2. When GPU capacity is free again, confirm that the replacement Pod restored: the events show `RestoreSucceeded`, the phase is `Resumed`, and the log of `job/hibernaut-pc-low` continues from the step after the checkpoint.

### Clean up

```bash
kubectl delete -n "${WORKLOAD_NS}" -f ./examples/workloads/priorityclass-preemption.yaml --wait=true
kubectl delete priorityclass hibernaut-low-priority hibernaut-high-priority
```

## Simulated preemption for testing

To test checkpoint and warm restore without losing a VM, or to trigger a manual checkpoint from a custom controller, annotate the `Hibernaut` resource with `hibernaut.gke.io/trigger-preemption=true`. Use the literal value `true`, not a timestamp.

```bash
HB_NAME="$(kubectl get hibernauts -n "${WORKLOAD_NS}" -o jsonpath='{.items[0].metadata.name}')"
kubectl annotate hibernaut -n "${WORKLOAD_NS}" "${HB_NAME}" \
  hibernaut.gke.io/trigger-preemption=true --overwrite
```

`hibernaut-agent` on the Pod's node checkpoints the Pod in place without cordoning the node, terminates the stopped source container so GPUs are released before publishing `Migrating` status, and clears the annotation after the capture. The replacement Pod then warm-restores. The capture budget is `min(300 s, terminationGracePeriodSeconds - 10 s)`, the same as for Kueue preemption.

Annotate the `Hibernaut` resource, not the Pod. The `hibernaut-pod-annotation-guard` admission policy blocks non-system callers from setting internal `hibernaut.gke.io/*` annotations on Pods, and `hibernaut-spec-guard` lets only `hibernaut-controller-sa` create `Hibernaut` resources or change `Hibernaut.spec` and controller-owned metadata. Namespace-authorized callers can still patch `hibernaut.gke.io/trigger-preemption` on `Hibernaut` metadata.

### Manual checkpoint trigger for custom controllers

Custom job controllers and schedulers that manage preemption outside Kueue can use the same `Hibernaut` CR annotation (`hibernaut.gke.io/trigger-preemption: "true"`) with a least-privilege namespaced RBAC `Role`.

- **Supported workloads:** `batch/v1` `Job`, single-node `JobSet` (and Indexed `JobSet` sweeps), single-Pod `PyTorchJob`, and controllerless or custom-controller `restartPolicy: Never` Pods carrying `hibernaut.gke.io/workload-key` (or `kueue.x-k8s.io/pod-group-name`).
- **Least-privilege RBAC:** Apply [`examples/manual-trigger-rbac.yaml`](../examples/manual-trigger-rbac.yaml) in the workload namespace after setting your controller `ServiceAccount`. It grants only `get`, `list`, and `patch` on `hibernauts.hibernaut.gke.io` inside that namespace (zero cluster-wide rights, zero `create`/`delete`, and zero `hibernauts/status` writes). `hibernaut-spec-guard` blocks non-controller callers from creating `Hibernaut` CRs, mutating `spec`, or modifying controller-owned `hibernaut.gke.io/*` and `kueue.x-k8s.io/*` annotations or labels (except `hibernaut.gke.io/trigger-preemption` and `hibernaut.gke.io/purge-on-delete`), while leaving other metadata fields such as `finalizers` and `ownerReferences` outside the policy, so grant this `Role` only to trusted workload controllers.
- **Programmatic trigger:** Patch the target `Hibernaut` CR metadata (for example via merge patch):

  ```bash
  kubectl patch hibernaut -n "${WORKLOAD_NS}" "${HB_NAME}" \
    --type=merge \
    -p '{"metadata":{"annotations":{"hibernaut.gke.io/trigger-preemption":"true"}}}'
  ```

- **Replacement scheduling:** On surviving nodes, `hibernaut-agent` releases the stopped container's GPUs before reporting `Migrating` so a higher-priority Pod or replacement Pod can claim the freed GPU immediately. For `Job`, `JobSet`, and `PyTorchJob`, the built-in controller recreates the replacement Pod; for controllerless or custom-controller `restartPolicy: Never` Pods, your controller recreates the replacement Pod with the same `hibernaut.gke.io/workload-key` (and `hibernaut.gke.io/replica-index`) whenever capacity is ready.

To verify, run the [checks from the ComputeClass scenario](#verify) with your `Hibernaut` resource name.

## What's next

- [Workload integration guide](./workloads.md): requirements for each supported workload type.
- [Run Hibernaut with MultiKueue](./multikueue.md): continue workloads in another region after a stockout.
- [Checkpoint storage](./storage.md): bucket choices, retention, and Zonal Rapid Storage.
- [Troubleshooting](./troubleshooting-and-uninstall.md): diagnose captures that fall back to a cold restart.
