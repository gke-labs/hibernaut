# Preemption scenarios

Hibernaut checkpoints an opted-in GPU workload when it is preempted and warm-restores it on the next node, so training continues from the step it reached. This guide shows how to set up and test each preemption path: GCE Spot VM reclamation with or without Hibernaut ComputeClasses, Kueue priority preemption, plain kube-scheduler `PriorityClass` preemption, and simulated preemption for testing.

## Choose a scenario

The following table compares the preemption paths that Hibernaut handles:

| Scenario | Trigger signal | Capture budget | Node cordoned | Status | Example |
| :--- | :--- | :--- | :--- | :--- | :--- |
| [Spot VM with ComputeClasses](#spot-vm-preemption-with-computeclasses) | GCE metadata preemption or maintenance signal, kubelet graceful node shutdown | About 107 s, minus detection lag | Yes | Supported | [`pytorch-spot-1gpu-job.yaml`](../examples/workloads/pytorch-spot-1gpu-job.yaml) |
| [Spot VM on manual node pools](#spot-vm-preemption-on-manual-node-pools) | Same as Spot VM with ComputeClasses | About 107 s with `system-config.yaml`; 13 s without it | Yes | Supported | [`pytorch-spot-nodepool-job.yaml`](../examples/workloads/pytorch-spot-nodepool-job.yaml) |
| [Kueue priority preemption](#kueue-priority-preemption) | Kueue `Workload` eviction | `min(300 s, terminationGracePeriodSeconds - 10 s)` | No | Supported | [`kueue-priority-preemption.yaml`](../examples/workloads/kueue-priority-preemption.yaml) |
| [PriorityClass preemption](#priorityclass-preemption-experimental) | `DisruptionTarget` Pod condition set by kube-scheduler | Same as Kueue | No | Experimental | [`priorityclass-preemption.yaml`](../examples/workloads/priorityclass-preemption.yaml) |
| [Simulated preemption](#simulated-preemption-for-testing) | `hibernaut.gke.io/trigger-preemption` annotation on the `Hibernaut` resource | Same as Kueue | No | Supported for testing | Any opted-in workload |

The capture budget is the time Hibernaut has to write the checkpoint before the node or Pod goes away. To check whether your workload state fits the Spot budget, see the [sizing guide](./known-issues.md#2-9-sku-state-sizing-guide-against-the-107-s-gce-spot-preemption-budget). For measured capture and restore times, see [`benchmarks.md`](./benchmarks.md).

> [!NOTE]
> With S3-compatible storage (`storage.provider: "s3"`), Hibernaut does not query the GCE metadata server. Spot detection then relies on kubelet graceful node shutdown alone. On GKE Spot node pools, use the default `storage.provider: "gcs"`.

## Before you begin

Every scenario in this guide needs the following:

- A GKE Standard cluster with Hibernaut installed. If you have not installed it yet, follow the [quickstart](./quickstart.md).
- `kubectl`, `gcloud`, and `helm` configured for the cluster.
- A local clone of the repository. Run all commands from its root directory:

  ```bash
  git clone --branch v0.1.3 https://github.com/gke-labs/hibernaut.git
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

## PriorityClass preemption (Experimental)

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

To test checkpoint and warm restore without losing a VM, annotate the `Hibernaut` resource with `hibernaut.gke.io/trigger-preemption=true`. Use the literal value `true`, not a timestamp.

```bash
HB_NAME="$(kubectl get hibernauts -n "${WORKLOAD_NS}" -o jsonpath='{.items[0].metadata.name}')"
kubectl annotate hibernaut -n "${WORKLOAD_NS}" "${HB_NAME}" \
  hibernaut.gke.io/trigger-preemption=true --overwrite
```

`hibernaut-agent` on the Pod's node checkpoints the Pod in place without cordoning the node and clears the annotation after the capture. The replacement Pod then warm-restores. The capture budget is `min(300 s, terminationGracePeriodSeconds - 10 s)`, the same as for Kueue preemption.

Annotate the `Hibernaut` resource, not the Pod. The `hibernaut-pod-annotation-guard` admission policy blocks users from setting internal `hibernaut.gke.io/*` annotations on Pods, and `hibernaut-spec-guard` lets only the controller change the `Hibernaut` spec. Namespace editors can set this annotation on `Hibernaut` metadata.

To verify, run the [checks from the ComputeClass scenario](#verify) with your `Hibernaut` resource name.

## What's next

- [Workload integration guide](./workloads.md): requirements for each supported workload type.
- [Run Hibernaut with MultiKueue](./multikueue.md): continue workloads in another region after a stockout.
- [Checkpoint storage](./storage.md): bucket choices, retention, and Zonal Rapid Storage.
- [Troubleshooting](./troubleshooting-and-uninstall.md): diagnose captures that fall back to a cold restart.
