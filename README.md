# Hibernaut

Hibernaut checkpoints single-node GPU (and supported x86_64 CPU-only) training and batch workloads on Google Kubernetes Engine (GKE) and warm-restores them on replacement capacity, with no application code changes. Starting in `v0.3.0`, it also adds Experimental, opt-in coordinated checkpoint and warm restore for multi-node GPU and CPU workloads over TCP/IP (including double opt-in KubeRay). It preserves training progress across Spot VM preemption, Kueue and plain kube-scheduler `PriorityClass` priority preemption, and regional GPU capacity stockouts in MultiKueue setups.

> This is not an officially supported Google product. Eligibility for the [Google Open Source Software Vulnerability Rewards Program](https://bughunters.google.com/open-source-security) is determined by the [Google Open Source Software Vulnerability Reward Program Rules](https://bughunters.google.com/about/rules/open-source/google-open-source-software-vulnerability-reward-program-rules). Hibernaut (`v0.3.0`, `hibernaut.gke.io/v1alpha1`) is experimental open-source software licensed under the [Apache License 2.0](./LICENSE).

---

## Overview

Hibernaut is a Kubernetes controller and node agent for GKE Standard clusters. When an opted-in GPU or x86_64 CPU-only workload is preempted, Hibernaut captures the GPU memory (when present) and host process state of each Pod, streams it to Cloud Storage, and restores it into the replacement Pod, which can run on another node, in another zone, or, with MultiKueue, in another region. The workload continues where it stopped, with optimizer state, CUDA contexts, and process memory intact, and without framework-level checkpoint loops.

Hibernaut handles three scenarios:

- **Spot VM preemption:** When Compute Engine reclaims a Spot VM, Hibernaut commits the checkpoint within the roughly 107 s Spot capture budget, and the workload warm-restores on a healthy Spot node. See [Spot VM preemption](./docs/preemption.md#spot-vm-preemption-with-computeclasses).
- **Priority preemption and workload mixing:** Run high-priority and low-priority workloads on the same capacity. When Kueue or plain kube-scheduler `PriorityClass` preempts a lower-priority workload, Hibernaut checkpoints it in place without cordoning the healthy node, so the higher-priority job can start on that node right away. The preempted workload warm-restores when scheduled again. See [Kueue priority preemption](./docs/preemption.md#kueue-priority-preemption) and [PriorityClass preemption](./docs/preemption.md#priorityclass-preemption).
- **MultiKueue obtainability and cross-region failover:** When a MultiKueue workload cannot get GPU capacity in one cluster, Hibernaut evicts it after a timeout and holds that cluster's queue with growing backoff, so the MultiKueue manager dispatches the workload to another GKE cluster, for example in another region. If the workload already ran, it warm-restores there from its last checkpoint. See [Run Hibernaut with MultiKueue](./docs/multikueue.md).

Hibernaut uses NVIDIA `cuda-checkpoint`, `CuInterpose`, and CRIU to checkpoint and restore workloads.

### Key Capabilities

- **One-label opt-in:** Add `hibernaut.gke.io/enabled: "true"` to the Pod template of a Job, JobSet, single-Pod PyTorchJob, Kueue Pod or PodGroup, single-replica Deployment (`replicas = 1` hibernate), or custom controller (plus Experimental native single-worker LeaderWorkerSet, single-node Kubeflow Trainer v2 `TrainJob`, and opted-in StatefulSet). No code or image changes are needed.
- **Opt-in multi-node gang checkpoint/restore (Experimental, new in `v0.3.0`):** Enable `multiNode.enabled: true` in Helm and add `hibernaut.gke.io/multi-node: "true"` to coordinate TCP/IP (gVNIC) gangs up to `N <= 254` (live-verified through `N = 64` CPU and `8` GPU nodes) across `IndexedJob`, `JobSet`, `PyTorchJob`, `TrainJob`, `LeaderWorkerSet`, 1-GPU-per-process JAX/XLA on CUDA, and double opt-in KubeRay (`multiNode.ray.enabled: true`, including a 0-worker `127.0.0.2` loopback path), with survivor-hold (`M1`), full-gang (`M2`), and cross-cluster MultiKueue failover. When `multiNode.enabled` is omitted or `false`, default Helm manifests match `v0.2.2` byte-for-byte (modulo the version bump), and `hibernaut.gke.io/enabled: "true"` alone stays 100% single-node. See [Multi-node gang checkpoint and restore](./docs/multi-node.md).
- **Direct streaming to Cloud Storage:** Snapshots stream directly to regional, multi-regional, or Zonal Rapid Storage buckets (Hibernaut selects the XML API for Zonal buckets automatically) using Workload Identity Federation with no static keys. Optional `gcs.bucketsByZone` routing keeps uploads zone-local across multi-zone clusters, and optional `gcs.bucketsByQueue` routing (Experimental, opt-in, new in `v0.2.2`) directs uploads per Kueue `LocalQueue`, paired with `gcs.retiredBuckets` for graceful drain and strict owned-only garbage collection (`W <= O <= A`).
- **Fits the Spot shutdown window:** On all 8 machine types measured in `v0.1.2`, real Spot preemptions committed a VRAM-Max checkpoint (81% to 85% of GPU memory in use) within the 107 s budget, from 26.86 s on 8x L4 to 94.97 s on 16x A100 40GB. In `v0.2.1`, re-measuring 6 of those 8-GPU shapes on a single frozen image digest saved every SKU faster than `v0.2.0` with bit-exact warm restores (note that `v0.2.1` `g2-standard-96` and `g4-standard-384` used a lighter harness with fewer non-streamed chunks and slightly smaller logical sizes: `g2` 247/247, 165.2 GiB vs. `v0.2.0` 447/463, 169.1 GiB and `v0.2.2` 559/575, 168.1 GiB; `g4` 279/279, 657.3 GiB vs. `v0.2.0` 479/495, 664.7 GiB and `v0.2.2` 591/607, 663.2 GiB). In `v0.2.2`, 5 of those 8-GPU shapes completed 19 of 19 bit-exact warm restores across VRAM-Max and VRAM+RAM-Max profiles on a single frozen image digest (`a4-highgpu-8g` re-measurement was skipped due to capacity unavailability).
- **Safe fallback:** Compatibility checks run before every restore. If a capture or restore cannot complete, the workload resumes from the previous committed snapshot, or cold-restarts or stops according to its fallback policy, without crash loops.
- **Kueue, `PriorityClass`, and MultiKueue:** Both Kueue `WorkloadPriorityClass` (verified on Kueue `v0.19.10` and `v0.20.11` `v1beta2`) and plain kube-scheduler `PriorityClass` preemption checkpoint workloads in place without cordoning the node (and trigger immediate full-gang `M2` on opted-in multi-node gangs). MultiKueue workloads continue in another region after a regional Spot stockout, with `Resumed`-only geometric backoff reset, persisted `WorkloadState` v2 (`hmacV2`) restore-attempt caps, and cross-cluster single-replica `Deployment` continuation.
- **Retention you control:** `controller.maxFallbackSnapshots` and `controller.maxSnapshotAge`, with per-workload overrides, limit how many snapshots Hibernaut keeps and how old a restorable snapshot can be. Finalizers, a decoupled resumable multi-bucket orphan sweeper, prompt async cleanup of ABI-incompatible snapshots, and a 30-day bucket lifecycle rule clean up the rest.
- **Negligible training overhead:** In A/B tests, loading `CuInterpose` changed compute-bound training throughput by -0.05% to -0.20% (`v0.1.2`), +0.0003% (`v0.2.0`), +0.42% (`v0.2.1`), and +0.04% (`v0.2.2`, 8x L4), within run-to-run noise.

### Deployment Scope & Security Summary

> [!IMPORTANT]
> - **Tested platform:** GKE Standard 1.37 with Ubuntu (Linux 6.8) and Container-Optimized OS (Linux 6.18) containerd nodes and GKE-managed NVIDIA R580 or later drivers. GKE Standard 1.35 and 1.36 are compatible with the minimum versions listed in the [quickstart prerequisites](./docs/quickstart.md#prerequisites). GKE Autopilot is not supported. Single-node x86_64 CPU-only workloads run via the zero-flag `hibernaut-agent-cpu` DaemonSet on explicitly labeled non-GPU/non-TPU pools (`hibernaut-enabled=true`), with `n2d`, `n4`, `c4d`, `n2`, and `c4` **Supported** and `c3d`, `c3`, `e2`, `n4d`, `c2d`, and `t2d` **Experimental** in `v0.2.2`; unlabeled CPU pools and `kube-system` never receive agent Pods.
> - **One trust domain per cluster:** The privileged `hibernaut-agent` DaemonSet holds bucket-wide storage permissions and the cluster's manifest HMAC key, so compromising one GPU node exposes every snapshot in that cluster and bucket. Put mutually untrusted teams in separate clusters, buckets, and HMAC Secrets. On GKE, give GPU nodes a dedicated minimal service account with `--workload-metadata=GKE_METADATA`. See [`SECURITY.md`](./SECURITY.md) and the [security model](./docs/security-model.md).
> - **Pod Security on Kubernetes 1.34 and later:** Workload namespaces that enforce `baseline` must pin `pod-security.kubernetes.io/enforce-version: "v1.33"` for Hibernaut's loopback `preStop` hook. Pinning `v1.33` also allows probe and hook `host` fields, which kubelet calls from the node's network (KEP-4940), so add an admission policy that restricts them; see [security model Section 4.1](./docs/security-model.md#41-why-prestophttpget-12700118443--psa-enforce-version-v133-are-used-and-kep-4940-ssrf-risk).
> - **Checkpoints contain full process memory:** Snapshots include GPU memory, process RAM, environment variables, in-memory tokens, and writable container files. For sensitive models or data, use customer-managed encryption keys (CMEK) on the bucket and on node boot disks; see [security model Section 5](./docs/security-model.md#5-data-handling-secrets-in-ramvram-spillover-cmek-retention--cost-drivers).

---

## Documentation Map

| Goal | Guide |
| :--- | :--- |
| Install Hibernaut and protect a first workload | [Quickstart](./docs/quickstart.md) |
| Choose a preemption scenario: Spot VMs with or without ComputeClasses, Kueue priority, or PriorityClass | [Preemption scenarios](./docs/preemption.md) |
| Protect a specific workload type, such as a JobSet, PyTorchJob, Kueue PodGroup, or custom controller | [Workload integration guide](./docs/workloads.md) |
| Coordinate multi-node GPU/CPU gangs, JAX/XLA, or opt-in KubeRay (Experimental) | [Multi-node guide](./docs/multi-node.md) |
| Continue workloads across regional clusters | [Run Hibernaut with MultiKueue](./docs/multikueue.md) |
| Choose checkpoint storage, such as a regional or Zonal Rapid Storage bucket, and snapshot retention | [Checkpoint storage](./docs/storage.md) |
| Upgrade or roll back | [Upgrade Hibernaut](./docs/upgrading.md) |
| Look up a Helm value, runtime setting, or Pod annotation | [Configuration reference](./docs/configuration.md) |
| Share a cluster between teams | [Shared-cluster guide](./docs/shared-cluster.md) |
| Check supported hardware, sizing limits, known issues, and the FAQ | [Support matrix, sizing, and FAQ](./docs/known-issues.md) |
| Diagnose a problem or uninstall | [Troubleshooting and uninstall](./docs/troubleshooting-and-uninstall.md) |
| Understand the design | [Architecture](./docs/architecture.md) |
| Review the security model and data handling | [Security model](./docs/security-model.md) and [`SECURITY.md`](./SECURITY.md) |
| Review performance data | [Benchmarks](./docs/benchmarks.md) |
| Browse runnable manifests | [Examples](./examples/README.md) |

---

## Quickstart (`v0.3.0`)

These steps summarize the fastest walkthrough: building the image from source, installing Hibernaut on GKE Standard with a regional Cloud Storage bucket, and testing a 1-GPU Spot Job. The full [quickstart guide](./docs/quickstart.md) has every command including IAM setup, verification, cleanup, and optional Kueue and MultiKueue setup. To use manual node pools without ComputeClasses, see [Preemption scenarios](./docs/preemption.md#spot-vm-preemption-on-manual-node-pools).

Before you install, check that Hibernaut is not already installed. Install one release per cluster, and never apply `deploy/manifests/install.yaml` to a Helm-managed cluster:

```bash
helm status gke-hibernaut -n hibernaut-system
kubectl get mutatingwebhookconfigurations,crd | grep hibernaut
```

1. **Get the source and set variables:**

   ```bash
   git clone --branch v0.3.0 https://github.com/gke-labs/hibernaut.git
   cd hibernaut

   export PROJECT_ID="<YOUR_GCP_PROJECT_ID>"
   export REGION="us-central1"
   export CLUSTER_NAME="hibernaut-eval"
   export SNAPSHOT_BUCKET="<YOUR_GCS_SNAPSHOT_BUCKET>"
   export AR_REPO="gke-hibernaut"
   export IMAGE_REPO="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/gke-hibernaut"
   ```

2. **Create the cluster, bucket, and IAM bindings.** Follow [quickstart Section 1](./docs/quickstart.md#1-enable-google-cloud-apis-bootstrap-gke--bind-workload-identity-iam) to enable the APIs, create a minimal node service account and a GKE Standard cluster with Workload Identity Federation, create the snapshot bucket with its lifecycle rule, grant the bucket and Capacity Advisor roles, and create the Artifact Registry repository.

3. **Build and push `gke-hibernaut:v0.3.0`** with Cloud Build. First create the build service account as described in [quickstart Section 2.1](./docs/quickstart.md#21-create-a-dedicated-least-privilege-cloud-build-service-account-recommended-for-cloud-build), which also sets `BUILDER_SA` and `CB_STAGE_BUCKET`. On a new project with the default 10-vCPU Cloud Build quota, add `--machine-type=e2-highcpu-8`. Because `.gcloudignore` keeps the `.git` directory out of the uploaded source, the command passes the commit SHA in `_GIT_COMMIT`:

   ```bash
   gcloud builds submit \
     --project="${PROJECT_ID}" \
     --config=cloudbuild.yaml \
     --gcs-source-staging-dir="gs://${CB_STAGE_BUCKET}/source" \
     --service-account="projects/${PROJECT_ID}/serviceAccounts/${BUILDER_SA}" \
     --substitutions="_IMAGE_REPO=${IMAGE_REPO},_GIT_COMMIT=$(git rev-parse --short=12 HEAD),_SBOM_GCS_URI=gs://${CB_STAGE_BUCKET}/sbom/v0.3.0" \
     .
   ```

   To build locally instead, run `make docker-build IMAGE_REPO="${IMAGE_REPO}"`, then `docker push "${IMAGE_REPO}:v0.3.0"`.

4. **Install Hibernaut, pinned to the image digest:**

   ```bash
   export HIBERNAUT_DIGEST="$(gcloud artifacts docker images describe \
     "${IMAGE_REPO}:v0.3.0" \
     --format='value(image_summary.digest)')"

   cat <<EOF > my-values.yaml
   image:
     repository: "${IMAGE_REPO}"
     tag: "v0.3.0"
     digest: "${HIBERNAUT_DIGEST}"
   gcs:
     bucket: "${SNAPSHOT_BUCKET}"
   workloadIdentity:
     workloadIdentityPool: "${PROJECT_ID}.svc.id.goog"
   agent:
     nodeSelector:
       hibernaut-enabled: "true"
   EOF

   kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
   helm upgrade --install gke-hibernaut ./deploy/charts/gke-hibernaut \
     --namespace hibernaut-system \
     --create-namespace \
     -f my-values.yaml
   ```

5. **Run a workload and test a checkpoint.** Create a workload namespace with the required Pod Security labels and run the 1-GPU example:

   ```bash
   export WORKLOAD_NS="ml-spot"
   kubectl create namespace "${WORKLOAD_NS}" --dry-run=client -o yaml | kubectl apply -f -
   kubectl label namespace "${WORKLOAD_NS}" \
     pod-security.kubernetes.io/enforce=baseline \
     pod-security.kubernetes.io/enforce-version=v1.33 \
     --overwrite
   kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/pytorch-spot-1gpu-job.yaml
   ```

   When `kubectl logs -n "${WORKLOAD_NS}" job/pytorch-spot-1gpu` shows training steps, trigger a simulated preemption:

   ```bash
   HB_NAME="$(kubectl get hibernauts -n "${WORKLOAD_NS}" -o jsonpath='{.items[0].metadata.name}')"
   kubectl annotate hibernaut -n "${WORKLOAD_NS}" "${HB_NAME}" \
     hibernaut.gke.io/trigger-preemption=true --overwrite
   ```

   `kubectl describe hibernaut -n "${WORKLOAD_NS}" "${HB_NAME}"` then shows the `SnapshotSaved` and `RestoreSucceeded` events and the `Resumed` phase, and the training log continues from the step after the checkpoint. To clean up, see [quickstart Section 4.4](./docs/quickstart.md#44-clean-up).

### Safe Helm Upgrade Recipe

Upgrade from the same `my-values.yaml` every time. [Upgrade Hibernaut](./docs/upgrading.md) has the complete procedure, version-specific notes, and rollback steps.

- **Apply the CRD before `helm upgrade`.** Helm does not upgrade CRDs. With an outdated CRD, the API server drops new status fields, and `hibernaut-controller` emits `StaleHibernautCRDSchema`.
- **Do not use `--reuse-values`.** It keeps the previous image tag and digest, so the old controller and agent keep running. Update `image.repository`, `image.tag`, and `image.digest` in `my-values.yaml` instead.
- **Verify the running digests** after each upgrade.

```bash
kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
helm upgrade gke-hibernaut ./deploy/charts/gke-hibernaut -n hibernaut-system -f my-values.yaml
kubectl get pods -n hibernaut-system -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.containerStatuses[0].imageID}{"\n"}{end}'
```

An upgrade that changes `CuInterpose` lets running GPU Pods keep training, and each of them cold-restarts once at its next preemption. See [CuInterpose version skew](./docs/upgrading.md#cuinterpose-version-skew).

---

## Enabling Hibernaut on a Workload (Labels vs Annotations)

Add the label `hibernaut.gke.io/enabled: "true"` under the Pod template's `metadata.labels`. The admission webhook selects Pods by this label only. These optional annotations change behavior for specific cases:

| Annotation | Applies to | Purpose |
| :--- | :--- | :--- |
| `hibernaut.gke.io/fallback-policy` | All workloads | `ColdRestart` (default) starts the workload again when a warm restore is not possible; `Fail` stops it instead. |
| `hibernaut.gke.io/max-fallback-snapshots` | All workloads | Overrides `controller.maxFallbackSnapshots` (`"0"` or `"1"`). |
| `hibernaut.gke.io/max-snapshot-age` | All workloads | Overrides `controller.maxSnapshotAge`, for example `"4h"`; `"0"` or `"off"` turns the age limit off. |
| `hibernaut.gke.io/cross-cluster` | Kueue workloads | Marks a workload for cross-cluster continuation. MultiKueue workloads are detected automatically. |
| `hibernaut.gke.io/stockout-evict-after` | Kueue workloads | How long a workload may stay unschedulable before Hibernaut evicts it, for example `"10m"`. |
| `hibernaut.gke.io/independent-tasks` | Indexed Jobs and JobSets | Gives each index its own `Hibernaut` resource (cannot be combined with `multi-node: "true"`). |
| `hibernaut.gke.io/multi-node` | Multi-node gangs (with `multiNode.enabled=true`) | Opts a supported multi-node workload into coordinated gang checkpoint/restore (Experimental). |
| `hibernaut.gke.io/gang-mode`, `hibernaut.gke.io/gang-hold-timeout` | Multi-node gangs | Overrides the class cut mode (`auto`, `survivor-hold`, `full-gang`) and survivor-hold timeout (`10s` to `30m`). |
| `hibernaut.gke.io/allow-statefulset` | StatefulSets | Opts StatefulSet Pods in (Experimental). |
| `hibernaut.gke.io/workload-key`, `hibernaut.gke.io/replica-index` | Custom controllers and standalone Pods | Stable workload identity and replica discriminator. |

The controller sets `hibernaut.gke.io/snapshot-bucket` during warm restores to route the restore to the bucket that holds the snapshot. On first-launch Pods, a user-supplied value in the cluster's writable bucket set `W` (`gcs.bucket`, `gcs.localBucket`, `gcs.bucketsByZone`, or `gcs.bucketsByQueue`) is promoted to controller-owned `hibernaut.gke.io/upload-bucket` and persisted as the upload bucket override; values outside `W` are stripped with a `SnapshotBucketNotWritable` warning. For every label and annotation, see [configuration Section 5](./docs/configuration.md#5-workload-pod-labels--annotations-reference).

The following excerpt shows the fields that a Job needs. For a complete, runnable manifest, see [`examples/workloads/pytorch-spot-1gpu-job.yaml`](./examples/workloads/pytorch-spot-1gpu-job.yaml).

```yaml
# Excerpt, not a complete manifest.
apiVersion: batch/v1
kind: Job
metadata:
  name: pytorch-ddp-spot
spec:
  podReplacementPolicy: Failed
  backoffLimit: 6
  template:
    metadata:
      labels:
        hibernaut.gke.io/enabled: "true"
      annotations:
        hibernaut.gke.io/fallback-policy: "ColdRestart"
    spec:
      restartPolicy: Never
      terminationGracePeriodSeconds: 180
      nodeSelector:
        cloud.google.com/compute-class: hibernaut-spot-l4
      containers:
      - name: trainer
        image: pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime
        command: ["torchrun", "--standalone", "--nproc_per_node=8", "train.py"]
        resources:
          limits:
            nvidia.com/gpu: "8"
```

---

<a id="9-sku-benchmark-summary-v011"></a>

## 9-SKU Benchmark Summary (`v0.1.2`)

The full 9-SKU benchmark matrix below was measured on `v0.1.2`. `v0.2.2` re-measured 5 of these 8-GPU machine types on a single frozen image digest (19 of 19 bit-exact warm restores across VRAM-Max and VRAM+RAM-Max profiles, with `a4-highgpu-8g` skipped after 0 of 8 provisioning attempts due to capacity unavailability and 0 lines changed in upload or `CuInterpose` Rust paths), plus a 12 h `a2-ultragpu-8g` Flex-Start NVML-pause soak (11/11 Kueue preemptions plus 1/1 unscheduled host-maintenance rollback and cross-node restore, 0 Xids) and an `a2-ultragpu-1g` check that graduated `a2-ultragpu-*` to Supported; see [`v0.2.2` verification results](./docs/benchmarks.md#v022-verification-results). `v0.2.1` re-measured 6 of these 8-GPU machine types on a single frozen image digest (13 cycles including `a3-ultragpu-8g` 2,292.5 GiB VRAM+RAM-Max at 149.44 s save / 16.36 GiB/s upload), with every SKU saving faster than `v0.2.0` (on `g2-standard-96` and `g4-standard-384`, `v0.2.1` used a lighter harness: `g2` 247/247 non-streamed chunks and 165.2 GiB logical vs. `v0.2.0` 447/463 and 169.1 GiB, `v0.2.2` 559/575 and 168.1 GiB; `g4` 279/279 and 657.3 GiB vs. `v0.2.0` 479/495 and 664.7 GiB, `v0.2.2` 591/607 and 663.2 GiB) and bit-exact warm restores in all cycles, plus a 4-cycle `a2-ultragpu-8g` Flex-Start VRAM-Max check (555.9 GiB, 75.2 s to 82.0 s save, 0 Xids; stayed Experimental in `v0.2.1` because no 12 h soak ran) and a 211-cycle x86_64 CPU-only envelope benchmark across 8 families; see [`v0.2.1` verification results](./docs/benchmarks.md#v021-verification-results) and [`v0.2.0` verification results](./docs/benchmarks.md#v020-verification-results). All 8 machine types measured in `v0.1.2` committed a VRAM-Max checkpoint (81% to 85% of GPU memory) under a real GCE Spot preemption within the 107 s budget, from 26.86 s on 8x L4 to 94.97 s on 16x A100 40GB. On 8x B200, a 1.2 TiB checkpoint committed in 87.57 s. `a2-ultragpu-8g` retains its `v0.1.1` Spot baseline in the table below because `v0.1.2` Spot capacity was unavailable. Across 58 primary benchmark cycles (plus 6 `europe-west4` `1.42 TiB` re-run cycles), Hibernaut recorded 0 checksum errors and 0 NVIDIA Xid errors; 2 cycles at the largest profile (3.01 TiB) rolled back cleanly to the previous snapshot.

| Machine type (GPUs) | VRAM-Max stored | Real Spot save (margin) | VRAM-Max save / restore | Spot envelope (about 107 s) |
| :--- | ---: | :--- | :--- | :--- |
| g2-standard-96 (8x L4) | 169.3 GiB | 26.86 s (+80.1 s) | 27.75 s / 33.68 s | Full VRAM plus about 150 GiB of host RAM |
| g4-standard-384 (8x RTX PRO 6000) | 665.0 GiB | 67.80 s (+39.2 s) | 56.33 s / 49.48 s | Full VRAM plus about 475 GiB of host RAM |
| a2-highgpu-8g (8x A100 40GB) | 292.3 GiB | 44.41 s (+62.6 s) | 46.60 s / 60.85 s | Full VRAM plus about 250 GiB of host RAM |
| a2-megagpu-16g (16x A100 40GB) | 582.4 GiB | 94.97 s (+12.0 s) | 91.97 s / 152.45 s | Full VRAM plus at most 150 GiB of host RAM |
| a2-ultragpu-8g (8x A100 80GB) | 558.3 GiB (`v0.1.1`) | `v0.1.1`: 93.47 s (+13.5 s) | `v0.1.1`: 80.79 s / 117.65 s | Full VRAM plus at most 200 GiB of host RAM (`v0.1.1`) |
| a3-highgpu-8g (8x H100) | 564.7 GiB | 51.90 s (+55.1 s) | 48.05 s / 58.22 s | Full VRAM plus at most 650 GiB of host RAM |
| a3-megagpu-8g (8x H100 Mega) | 562.7 GiB | 47.51 s (+59.5 s) | 50.68 s / 57.16 s | Full VRAM plus at most 650 GiB of host RAM |
| a3-ultragpu-8g (8x H200) | 969.7 GiB | 66.29 s (+40.7 s) | 66.59 s / 69.85 s | Full VRAM plus at most 450 GiB of host RAM |
| a4-highgpu-8g (8x B200) | 1,232.6 GiB | 87.57 s (+19.4 s) | 89.01 s / 105.58 s | Full VRAM plus at most 250 GiB of host RAM |

Larger states fit API and Kueue evictions, which can use a longer grace period. For example, a3-highgpu-8g saved 1.42 TiB in 112.47 s and restored it in 177.50 s, a3-megagpu-8g saved 1.42 TiB in 113.60 s and restored it in 179.03 s, and a4-highgpu-8g saved 3.01 TiB (3,084.6 GiB) in 203.45 s and restored it in 301.03 s (1 of 3 cycles committed; the other 2 rolled back cleanly). The `v0.1.2` restore times include the full download, because LiveTail overlap was off during these tests; see the [methodology](./docs/benchmarks.md#12-methodology-and-definitions).

- **48 h organic Spot soak (`v0.2.2`):** 48.04 h across 8 active GKE 1.37 worker clusters plus a MultiKueue manager (36 of 36 Ready at exit, 0 code edits), recording 175 of 175 warm restores (100.0%): 17 organic GCE Spot workload captures (from 18 unique GCE preemption events, 1 on an idle/recreated `c4d` node; 15 `g4-standard-384` including 1 organic cross-continent MultiKueue failover from `us-east7-b` to `europe-north1-b` in 16.924 s restore with 0 overlaps, 1 `c4d`, and 1 `c3d`), 51 of 51 DWS Flex-Start `maxRunDuration` captures (`g2-standard-12`), and 107 controlled captures (3 multi-zone FSDP, 64 co-packed 8x 1-GPU, 26 Deployment `1 -> 0 -> 1`, 8 plain `PriorityClass`, and 6 `gcs.bucketsByQueue`), plus 4 of 4 planned Deployment `maxSurge: 0` template rollouts, with 0 cold restarts, 0 `SnapshotSuperseded`, 0 OOM kills, 0 corruptions, 0 daemon restarts, and 0 Hibernaut RBAC 403s. A forced controller leader failover took 19.105 s, a two-round mid-restore agent `SIGTERM` rollout (44 GiB, pre-CRIU and post-CRIU) restored bit-exact with 0 `restoreAttempts` charged, and 53,020 orphan-sweep full passes completed with 5 transient fail-closed HTTP timeout skips. See [section 4](./docs/benchmarks.md#4-multi-day-organic-gce-spot-soak-validation) for full details and caveats.
- **7-day extended multi-zone `gcs.bucketsByZone` run and CPU-only Spot follow-on (`v0.2.2`):** Over 168.05 h on 2 clusters sharing `gcs.bucket` across 3 `n2d-standard-8` Spot zones (0 code edits), `gcs.bucketsByZone` completed 455 of 455 hops (152 intra-cluster and 303 MultiKueue; 250/250 before and 205/205 after a 2026-12-20 harness repin following 1 explained floating-tag `python:3.11-slim` restore refusal and ~3.4 h MultiKueue eviction loop; the repin cleared the stale snapshot and `WorkloadState` and re-created both test workloads from step 0 on a pinned digest) with 0 Hibernaut cold restarts, 0 peer deletes, 0 writable-set violations, 3 of 3 sentinels intact, 20,173 full orphan-sweep cycles (8 transient fail-closed peer-bucket timeout skips), and 0 RBAC 403s. A parallel CPU-only organic Spot follow-on run recorded 2 of 2 Deployment `replicas = 1` (3/3 cumulative), 4 of 4 `n2` (5/5 cumulative), and 8 of 8 `c4` organic Spot warm restores with 0 cold restarts; on `c3d`, 0 post-pin organic Spot preemptions occurred (3 more needed for the 5/5 bar; 2/5 cumulative; 1 explained pre-pin floating-tag image-digest cold restart, 0 unexplained).
- **36 h high-coverage organic soak (`v0.2.1`):** 36.10 h across 7 concurrent workload scenarios on 8 active GKE 1.37 clusters plus a MultiKueue manager, recording 164 captures: 160 of 160 rescheduled workloads warm-restored (100.0%), 4 stayed cleanly `Suspended` awaiting `us-central1` L4 Spot capacity, 0 cold restarts, 0 anomaly events, and 0 checksum or NaN corruptions (plus 1 planned Deployment template rollout with a clean fresh start and old snapshot cleanup in 15 s). Totals include 32 organic GCE Spot workload captures (from 34 unique GCE preemption events, 2 on idle nodes), 38 of 38 DWS Flex-Start `maxRunDuration` captures, 64 of 64 co-packed 8x 1-GPU captures, 15 of 15 Deployment hibernate cycles, 6 of 6 plain `PriorityClass` preemptions, and 1 organic cross-region MultiKueue warm failover (vs. target 2 or more, 0 overlapping running intervals). A forced controller leader failover took 22.9 s, agent `pprof` heap profiles and goroutine counts remained flat across T0 to T+36 h, controller RSS stayed at 84.14 to 136.92 MiB at T+36 h (max 140.09 MiB across hours 12 to 36) with at most 39 open FDs, and 37,916 orphan sweep passes ran with 0 peer deletes and 0 Hibernaut RBAC 403s. See [section 4](./docs/benchmarks.md#4-multi-day-organic-gce-spot-soak-validation) for full details and caveats.
- **36 h multi-workload Spot soak (`v0.2.0`):** 36.13 h across 7 concurrent workload scenarios (8-GPU FSDP, 8x 1-GPU co-packing, Kueue Topology Aware Scheduling and PodGroup, MultiKueue failover, and Experimental CPU-only) with 118 real preemptions, including 43 organic GCE Spot preemptions. 114 warm restores completed with 0 checksum or NaN errors and 0 SnapshotSuperseded events, including 2 of 2 cross-region MultiKueue failovers. All 5 cold restarts were explained: 4 preemption-triggered (3 GKE node upgrades that changed the kernel or NVIDIA driver and 1 Zonal Rapid quota limit) plus 1 non-preemption process failure during a GKE upgrade that reinstalled the NVIDIA driver, on a test cluster that kept no fallback snapshot. A controller leader failover took 18.13 s, and controller memory stayed flat.
- **48 h organic Spot soak (`v0.1.2`):** 48.22 h across 8 sharded multi-GPU FSDP workloads on 5 GPU SKUs (278,280 training steps, 20 organic GCE Spot preemptions, 19 warm restores including 10/10 on 8x RTX PRO 6000 over Zonal Rapid Storage and 4 cross-continent MultiKueue warm failovers, 0 SnapshotSuperseded events, 0 checksum or NaN errors, and flat daemon memory and FDs across 238 samples). 3 cold restarts occurred on one 4x RTX PRO 6000 MultiKueue workload (1 from multi-rank quiesce cleanup and 2 from a hardware GPU Xid 79 fault on a dying host); a Kueue PodGroup webhook-ordering stall caught at Hour 19 is fixed in `v0.1.2` via the default `z-hibernaut-webhook` name.

For `v0.3.0` pre-freeze multi-node, JAX/XLA, `hibernaut-gzip` `/dev/shm` (`15.37x` CRIU dump speedup on 512 MiB), `N = 64` live CPU / `N = 254` synthetic scale, and 10/10 SDK compatibility results, plus per-phase timings, Zonal Rapid Storage A/B results, release comparisons, CPU-only envelopes, and soak results, see [`docs/benchmarks.md`](./docs/benchmarks.md#v030-verification-results). Measurements reflect point-in-time test runs (November 2026 for `v0.1.2`, December 2026 for `v0.2.0`, 2026-12-14 for `v0.2.1`, 2026-12-15 to 2026-12-23 for `v0.2.2`, and 2026-12-24 to 2026-12-27 for `v0.3.0` pre-freeze checks) on the listed configurations; actual save and restore times vary by workload memory layout, region, bucket bandwidth, and cluster conditions.

---

## Supported Configuration & Hardware Matrix

| Area | Supported | Experimental | Guide |
| :--- | :--- | :--- | :--- |
| Workload types | `batch/v1` Job, single-node JobSet, Indexed Job and JobSet sweeps, single-Pod PyTorchJob, Kueue Pod and PodGroup, single-replica Deployment (`replicas = 1`) hibernate, and custom controllers or standalone Pods with `hibernaut.gke.io/workload-key` | Opted-in StatefulSet (incl. `ordinals.start`); native LeaderWorkerSet (`size: 1`); Kubeflow Trainer v2 `TrainJob` (`numNodes: 1`); opt-in multi-node TCP gangs (`IndexedJob`, `JobSet`, `PyTorchJob`, `TrainJob`, `LeaderWorkerSet`, 1-GPU/proc JAX/XLA); double opt-in KubeRay `RayCluster`/`RayJob` (incl. 0-worker `127.0.0.2`); cross-cluster single-replica Deployment continuation | [Workloads](./docs/workloads.md), [Multi-node](./docs/multi-node.md) |
| Preemption | Spot VMs with turnkey ComputeClasses or manual node pools; Kueue `WorkloadPriorityClass` preemption; plain kube-scheduler `PriorityClass` preemption; MultiKueue cross-region continuation; Spot CPU-only pools (`n2d`, `n4`, `c4d`, `n2`, `c4` x86_64) | DWS Flex-Start `maxRunDuration` ComputeClasses; Spot CPU-only pools (`c3d`, `c3`, `e2`, `n4d`, `c2d`, `t2d` x86_64) | [Preemption](./docs/preemption.md), [MultiKueue](./docs/multikueue.md) |
| Checkpoint storage | Cloud Storage regional, multi-regional, and Zonal Rapid Storage buckets; multi-zone `gcs.bucketsByZone` routing (opt-in); S3-compatible storage, verified with MinIO | Per-queue `gcs.bucketsByQueue` routing (opt-in, new in `v0.2.2`) | [Storage](./docs/storage.md) |

| Machine family and GPU | Turnkey ComputeClass | Status | Verified GPU counts |
| :--- | :--- | :--- | :--- |
| G2: NVIDIA L4 (`g2-standard-*`) | `hibernaut-spot-l4` | Supported | 1, 4, 8 |
| G4: NVIDIA RTX PRO 6000 Blackwell (`g4-standard-*`) | `hibernaut-spot-rtx-pro-6000` | Supported | 1, 2, 4, 8 |
| A2 High: NVIDIA A100 40GB (`a2-highgpu-*`) | `hibernaut-spot-a100` | Supported | 1, 2, 8 |
| A2 Mega: NVIDIA A100 40GB (`a2-megagpu-16g`) | `hibernaut-spot-a100-mega` | Supported | 16 |
| A2 Ultra: NVIDIA A100 80GB (`a2-ultragpu-*`) | `hibernaut-spot-a100-80gb` | Supported ([notes](./docs/known-issues.md#31-hibernaut-spot-a100-80gb-a2-ultragpu---agentpausenvmlcollectorsauto)) | 1, 8 directly verified (`v0.1.1` Spot; `v0.2.2` 12 h Flex-Start 8g soak + 1g) |
| A3 High: NVIDIA H100 80GB (`a3-highgpu-*`) | `hibernaut-spot-h100` | Supported | 1, 8 |
| A3 Mega: NVIDIA H100 80GB Mega (`a3-megagpu-8g`) | `hibernaut-spot-h100-mega` | Supported | 8 |
| A3 Ultra: NVIDIA H200 141GB (`a3-ultragpu-8g`) | `hibernaut-spot-h200` | Supported | 8 |
| A4 High: NVIDIA B200 180GB (`a4-highgpu-8g`) | `hibernaut-spot-b200` | Supported | 8 (`v0.2.1`; `v0.2.2` re-measurement skipped due to capacity) |
| N1: NVIDIA T4 (`n1-standard-*`) | None | Not supported | Requires compute capability 8.0 or later |
| Spot CPU x86_64 (`n2d`, `n4`, `c4d`, `n2`, `c4`) | Custom ([`spot-cpu-computeclass.yaml`](./examples/spot-cpu-computeclass.yaml)) or labeled manual pool | Supported | 0 GPUs; zero extra Helm flags (`hibernaut-agent-cpu`, `hibernaut-enabled=true`); `arm64` not supported |
| Spot CPU x86_64 (`c3d`, `c3`, `e2`, `n4d`, `c2d`, `t2d`) | Custom ([`spot-cpu-computeclass.yaml`](./examples/spot-cpu-computeclass.yaml)) or labeled manual pool | Experimental | 0 GPUs; zero extra Helm flags (`hibernaut-agent-cpu`, `hibernaut-enabled=true`); `e2` max 128 GiB VM; `arm64` not supported |

### Storage & Volume Support

- **Checkpoint storage:** Cloud Storage (`storage.provider: "gcs"`, the default) supports regional, multi-regional, and Zonal Rapid Storage buckets; `gcs.protocol: "auto"` selects the XML API for Zonal buckets. S3-compatible storage (`storage.provider: "s3"`) is verified end to end with in-cluster MinIO on GKE; start from [`examples/s3-minio-values.yaml`](./examples/s3-minio-values.yaml) and see [Checkpoint storage](./docs/storage.md#use-s3-compatible-storage).
- **Volumes in workload Pods:** Pod-local `emptyDir`, Filestore and NFS (`ReadWriteMany`, recommended), Persistent Disk (`ReadWriteOnce`, including `subPath`; the disk must first detach from the preempted VM, which took 48 s to 314 s in tests), and read-only Cloud Storage FUSE. `hostPath` volumes in workload Pods are not supported. Managed Lustre and writable Cloud Storage FUSE are not yet supported.

Hibernaut admits unsupported Pods unchanged and marks them with `hibernaut.gke.io/bypassed: "true"`. By default, this includes multi-node gang training (multi-Pod LeaderWorkerSet, multi-Pod PyTorchJob, multi-node DDP, `--nnodes > 1`) unless opted in with `multiNode.enabled=true` and `hibernaut.gke.io/multi-node: "true"`, and KubeRay `RayCluster` and `RayJob` Pods (`RayUnsupported`) unless opted in with both `multiNode.enabled=true` and `multiNode.ray.enabled=true` (multi-node `RayCluster` and `RayJob` also require `hibernaut.gke.io/multi-node: "true"`; without it, `Warning RayUnsupported` still applies; `RayService` stays bypassed). It also bypasses Pods requesting RDMA/GPUDirect resources or `/dev/infiniband` (`RDMAUnsupported`), Cloud TPU Pods (`TPUUnsupported`), concurrent active Pods colliding on the same workload key (`WorkloadKeyCollision`), 0-GPU Pods without a labeled CPU pool or eligible CPU-only ComputeClass (`CPUOnlyUnsupported`), Pods with a `spec.runtimeClassName` outside the allowlist (`RuntimeClassUnsupported`), Slinky Slurm `NodeSet` and `slurmd` Pods (`SlurmUnsupported`), Deployments with `replicas > 1` or `maxSurge > 0`, standalone ReplicaSets, DaemonSets, privileged or reserved-mount Pods, and bare Pods without `hibernaut.gke.io/workload-key` or `kueue.x-k8s.io/pod-group-name`. GKE Autopilot is not supported.

Operational guardrails: keep `/dev/shm` dense, memory-backed, and bounded on Spot workloads (in `v0.3.0`, parallel `hibernaut-gzip` accelerates CRIU `/dev/shm` dumps by default, with GNU `gzip` fallback via `HIBERNAUT_FAST_TMPFS_GZIP=false`), set `NCCL_NVLS_ENABLE=0` when you combine CUDA Graphs with NCCL on H100, H200, or B200 nodes (auto-pinned on multi-node GPU gang Pods), set `restartPolicy: Never` with `podReplacementPolicy: Failed`, and size workload state to the [Spot envelope](./docs/known-issues.md#2-9-sku-state-sizing-guide-against-the-107-s-gce-spot-preemption-budget). The [FAQ](./docs/known-issues.md#6-frequently-asked-questions-faq) answers common questions.

---

## Repository Layout

| Path | Purpose |
| :--- | :--- |
| [`VERSION`](./VERSION) | Canonical Semantic Version (`0.3.0`) synchronized across Helm, Go binaries, and container builds |
| [`cmd/hibernaut-controller/`](./cmd/hibernaut-controller) | Control plane: mutating webhook, `Hibernaut` reconciler, leader election, Kueue and MultiKueue stockout handling, and Spot Capacity Advisor |
| [`cmd/hibernaut-agent/`](./cmd/hibernaut-agent) | Node agent: preemption detection, `preStop` checkpoints, warm restores, NVML collector pause, `tmpfs` staging, and opt-in multi-node VIP/`nftables` dataplane |
| [`cmd/hibernaut-gzip/`](./cmd/hibernaut-gzip) | Static parallel RFC 1952 `gzip` stream filter invoked during CRIU `tmpfs` (`/dev/shm`) dumps, with GNU `gzip` fallback |
| [`pkg/`](./pkg) | Shared Go packages, including [`gcsstore`](./pkg/gcsstore) (Cloud Storage JSON and XML, S3 SigV4, LiveTail, CRIU page server), [`gang`](./pkg/gang) (opt-in multi-node resolvers, VIPs, and hold policy), [`workload`](./pkg/workload), [`internalauth`](./pkg/internalauth), [`events`](./pkg/events), [`metrics`](./pkg/metrics), and [`buildinfo`](./pkg/buildinfo) |
| [`deploy/charts/gke-hibernaut/`](./deploy/charts/gke-hibernaut) | Helm chart: CRD, RBAC, ValidatingAdmissionPolicies, controller, webhook, GPU (`hibernaut-agent`) and CPU (`hibernaut-agent-cpu`) agent DaemonSets, optional GKE ComputeClasses, and optional Google Cloud Managed Service for Prometheus `PodMonitoring` |
| [`deploy/manifests/`](./deploy/manifests) | Rendered reference manifests (`install.yaml`, `computeclasses.yaml`) |
| [`deploy/cluster/system-config.yaml`](./deploy/cluster/system-config.yaml) | Kubelet shutdown grace settings for manual GKE node pools |
| [`deploy/gcs-lifecycle.json`](./deploy/gcs-lifecycle.json) | Recommended 30-day lifecycle safety-net rule for the `hibernaut/` prefix |
| [`examples/`](./examples) | Runnable manifests and Helm values ([`examples/README.md`](./examples/README.md)) |
| [`docs/`](./docs) | User guides; see [Documentation Map](#documentation-map) |
| [`hack/`](./hack) | Operator, bundle, and verification scripts (`setup-tester-namespace.sh`, `collect-debug.sh`, `build-customer-bundle.sh`, `test-criu-confinement.sh`, `render-manifests.sh`, `set-version.sh`, `pin-image-digest.sh`, `verify-compliance.sh`) |
| [`test/live/`](./test/live) | Parameterized live smoke tests and reference test drivers |
| [`third_party/`](./third_party) | Vendored [`ai-dynamo-snapshot`](./third_party/ai-dynamo-snapshot) runtime (Apache-2.0) and the [CRIU patch](./third_party/criu/criu-gke-hibernaut.patch) against upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b` (after `v4.2.1`) |

---

## Building & Testing Locally

```bash
# Run Go race tests, go vet, cuinterpose-test (when cargo is installed), Helm lint, manifest drift, and compliance checks
GOTOOLCHAIN=auto make check

# Build static Linux binaries into ./bin/ (stamped with VERSION and GIT_COMMIT / SOURCE_COMMIT)
GOTOOLCHAIN=auto make build
./bin/hibernaut-controller --version

# Build the container image from source
make docker-build IMAGE_REPO="us-central1-docker.pkg.dev/${PROJECT_ID}/gke-hibernaut/gke-hibernaut"
```

See [`CONTRIBUTING.md`](./CONTRIBUTING.md) for the development environment and contribution process.

---

## Releases and Contributions

Each release is published on the [Releases](https://github.com/gke-labs/hibernaut/releases) page as an annotated `vX.Y.Z` tag with GitHub-generated source archives (`Hibernaut vX.Y.Z`, exported as one squashed linear commit on `main` with `SOURCE_COMMIT` provenance, never force-pushed). Build the runtime image from source per [`docs/quickstart.md`](./docs/quickstart.md).

External pull requests are reviewed on GitHub after CLA verification, applied upstream with `Co-authored-by:`, and closed with a link to the release that ships them; Dependabot pull requests (monthly with a 7-day cooldown for Go, Cargo, and Docker; weekly with a 7-day cooldown for GitHub Actions) are batched upstream and shipped in the next release. See [`CONTRIBUTING.md`](./CONTRIBUTING.md#how-changes-reach-this-repository) and [`MAINTAINERS.md`](./MAINTAINERS.md).

---

## License, Google Cloud Usage & Security Reporting

- **License:** Hibernaut is licensed under the [Apache License, Version 2.0](./LICENSE). [`NOTICE`](./NOTICE) and [`THIRD_PARTY_NOTICES.md`](./THIRD_PARTY_NOTICES.md) list attributions, including NVIDIA `ai-dynamo-snapshot` (Apache-2.0), the Go modules and Rust crates, the upstream CRIU development snapshot (GPL-2.0-only, run as a separate process, with source and build instructions in `/legal/CRIU/` inside the image), Ubuntu 24.04 runtime libraries, and NVIDIA CUDA Toolkit compile-time headers and stubs.
- **Product status:** This is not an officially supported Google product.
- **Google Cloud usage and billing (optional):** Using Hibernaut with S3-compatible storage (`storage.provider: "s3"`) on another Kubernetes cluster requires no Google Cloud account and imposes no additional terms beyond the [Apache License 2.0](./LICENSE). If you choose to run on Google Cloud, your use of Google Cloud services (such as Google Kubernetes Engine, Compute Engine, Cloud Storage, Artifact Registry, and Cloud Build) is governed by the [Google Cloud Terms of Service](https://cloud.google.com/terms) and [Service Specific Terms](https://cloud.google.com/terms/service-terms), and incurs standard charges in your project.
- **Security vulnerabilities:** Report suspected vulnerabilities through <https://g.co/vulnz>, not through GitHub Issues. See [`SECURITY.md`](./SECURITY.md).
- **Bugs and questions:** Open a [GitHub issue](https://github.com/gke-labs/hibernaut/issues). Attach a sanitized [`hack/collect-debug.sh`](./hack/collect-debug.sh) bundle, never raw snapshots, memory dumps, or credentials.
