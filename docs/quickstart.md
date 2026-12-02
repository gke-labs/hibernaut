# Quickstart Guide (`v0.1.3`)

This guide installs Hibernaut on a GKE Standard cluster that stores checkpoints in Cloud Storage, then checkpoints and warm-restores a Spot GPU training Job. You enable the required APIs and IAM bindings, build the runtime image in your own project, install the Helm chart, and trigger a preemption to confirm that training resumes from the checkpoint. Sections 1 to 4 are the core path; Sections 5 to 8 cover optional Kueue, MultiKueue, image caching, workload, and tuning topics.

Running on another Kubernetes distribution or using S3-compatible object storage (such as AWS S3 or MinIO) without Google Cloud? See [Section 9](#9-alternative-setup-generic-kubernetes--s3--minio).

> [!NOTE]
> **Experimental Open-Source Project (`v0.1.3`, `v1alpha1` API):** The `hibernaut.gke.io/v1alpha1` API can change between releases. Before you upgrade an existing installation, read [Upgrade GKE Hibernaut](./upgrading.md).

---

## Prerequisites

| Requirement | Details |
| :--- | :--- |
| GKE version | GKE Standard `1.36.0-gke.3204000` or later, where the turnkey ComputeClasses set the kubelet shutdown grace period. GKE Standard `1.35.0-gke.1171000` or later also works with manual node pools that use [`deploy/cluster/system-config.yaml`](../deploy/cluster/system-config.yaml) (see [Preemption scenarios](./preemption.md#spot-vm-preemption-on-manual-node-pools)). Both set a 120 s shutdown grace period with 5 s for critical Pods, which gives a capture budget of about 107 s on Spot VMs. GKE Autopilot is not supported. |
| Node OS | `UBUNTU_CONTAINERD` or `COS_CONTAINERD` node images with `cgroup v2`. Nodes with `cgroup v1` are not supported. |
| GPUs and drivers | NVIDIA datacenter GPUs with compute capability 8.0 or later and GKE-managed R580 or later drivers. CPU-only workloads are not supported. |
| Workload Identity Federation | Enabled on the cluster (`--workload-pool=<YOUR_GCP_PROJECT_ID>.svc.id.goog`). Required when `storage.provider` is `"gcs"`, the default. Section 1.2 enables it. |
| Node service account | A dedicated minimal node service account with `--workload-metadata=GKE_METADATA`, instead of the Compute Engine default service account. Section 1.2 creates it. |
| Pod Security Admission | On Kubernetes 1.34 and later, workload namespaces that enforce `baseline` must pin `pod-security.kubernetes.io/enforce-version: "v1.33"` so that kubelet accepts Hibernaut's loopback `preStop` hook (see [`security-model.md` Section 4.1](./security-model.md#41-why-prestophttpget-12700118443--psa-enforce-version-v133-are-used-and-kep-4940-ssrf-risk)). Section 4 sets these labels. |
| Snapshot bucket | A regional Cloud Storage bucket in the same region as your GPU nodes, which Section 1.4 creates, or a Zonal Rapid Storage bucket (see [Checkpoint storage](./storage.md#use-a-zonal-rapid-storage-bucket)). |
| Client tools | `gcloud`, `kubectl`, and `helm` 3.14 or later. To build the image locally instead of with Cloud Build, Docker 24 or later with BuildKit, and GNU `make`. |
| Optional components | [Kueue](https://kueue.sigs.k8s.io/) `0.19.10+` or `0.20+` (`v1beta2` API), [JobSet](https://jobset.sigs.k8s.io/) (`v1alpha2`), or the Kubeflow Training Operator (`kubeflow.org/v1` PyTorchJob), if you run those workload types. |

> [!IMPORTANT]
> **Keep one GPU architecture per ComputeClass or node pool.** `cuda-checkpoint` restores only onto the same GPU model and GPU count. If a ComputeClass falls back from one GPU family to another, for example from L4 to A100, the restore fails the compatibility check and the workload falls back to a cold restart.
>
> - The turnkey multi-shape ComputeClasses order machine shapes from small to large (1, 2, 4, then 8 GPUs), so each workload gets the smallest shape that fits its GPU request. On `hibernaut-spot-l4`, the 1-GPU tier tries `g2-standard-12`, `g2-standard-16`, and `g2-standard-8` before larger shapes, which reduces single-shape Spot stockouts.
> - If you restrict `computeClasses.zones`, set the cluster's `--autoprovisioning-locations` to the same zones.
> - On `hibernaut-spot-a100-80gb`, `a2-ultragpu-1g` has a different NVSwitch topology than the 2, 4, and 8 GPU shapes, so pin 1-GPU jobs to it with `node.kubernetes.io/instance-type: a2-ultragpu-1g`.

### Get the source

Clone the repository and run every command in this guide from the root of the clone:

```bash
git clone --branch v0.1.3 https://github.com/gke-labs/hibernaut.git
cd hibernaut
```

(If you have an offline source archive instead, extract it and change into the extracted directory; [Section 2.2](#2-build-the-runtime-image-in-your-gcp-project) shows the command.)

### Variables used in this guide

The commands use the following shell variables. Each section sets the variables it introduces, so run the sections in order in one shell session.

| Variable | Value | Set in |
| :--- | :--- | :--- |
| `PROJECT_ID`, `PROJECT_NUMBER` | Your Google Cloud project ID and its project number | Section 1.1 |
| `REGION` | Region for the cluster, bucket, and Artifact Registry repository (`us-central1` in this guide) | Section 1.1 |
| `CLUSTER_NAME` | GKE Standard cluster name (`hibernaut-eval`) | Section 1.1 |
| `SNAPSHOT_BUCKET` | Regional Cloud Storage bucket that stores checkpoints | Section 1.1 |
| `AR_REPO`, `IMAGE_REPO` | Artifact Registry repository and the `gke-hibernaut` image path | Section 1.1 |
| `NODE_SA` | Minimal service account for GKE nodes | Section 1.2 |
| `BUILDER_SA`, `CB_STAGE_BUCKET` | Cloud Build service account and staging bucket | Section 2.1 |
| `HIBERNAUT_DIGEST` | `sha256:` digest of the image that you build | Section 2.2 |
| `WORKLOAD_NS` | Namespace for the example training Job (`ml-spot`) | Section 4 |
| `HB_NAME`, `JOB_NAME` | `Hibernaut` resource and Job names used to verify the restore | Sections 4.1 and 4.2 |

---

## 1. Enable Google Cloud APIs, Bootstrap GKE & Bind Workload Identity IAM

> [!WARNING]
> **Run Sections 1.1, 1.2, and 1.4 in order on a new project.** The Workload Identity pool `${PROJECT_ID}.svc.id.goog` does not exist until you create the first GKE cluster with `--workload-pool`, so IAM bindings to `principal://...` members fail before that with `HTTPError 400: Identity Pool does not exist`. If you already have a GKE Standard 1.36 or later cluster with Workload Identity enabled, run Section 1.1 and skip `gcloud container clusters create` in Section 1.2.

### 1.1 Enable Required Google Cloud APIs

Enable GKE, Compute Engine, Cloud Storage, Service Usage, Cloud Resource Manager, IAM, Artifact Registry, Cloud Build, and Container Analysis (`containeranalysis.googleapis.com` stores verified SLSA build provenance attestations for `--show-provenance`):

```bash
export PROJECT_ID="<YOUR_GCP_PROJECT_ID>"
export REGION="us-central1"
export CLUSTER_NAME="hibernaut-eval"
export SNAPSHOT_BUCKET="<YOUR_GCS_SNAPSHOT_BUCKET>"
export AR_REPO="gke-hibernaut"
export IMAGE_REPO="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/gke-hibernaut"

gcloud services enable \
  container.googleapis.com \
  compute.googleapis.com \
  storage.googleapis.com \
  serviceusage.googleapis.com \
  cloudresourcemanager.googleapis.com \
  iam.googleapis.com \
  artifactregistry.googleapis.com \
  cloudbuild.googleapis.com \
  containeranalysis.googleapis.com \
  --project="${PROJECT_ID}"

export PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')"
```

### 1.2 Create a Minimal Node Service Account & Bootstrap the GKE Standard Cluster

Create a dedicated node service account with minimal roles, then create a GKE Standard cluster with Workload Identity Federation (`--workload-pool`), `--workload-metadata=GKE_METADATA`, and the auto-provisioning service account and zones that the turnkey ComputeClasses use. The commands pass `--project="${PROJECT_ID}"` and `--condition=None` so that they run without prompts in organizations with conditional IAM policies. The ComputeClasses create GPU node pools through `nodePoolAutoCreation` (GKE 1.33.3 or later), so you do not need cluster-wide `--enable-autoprovisioning`:

```bash
export NODE_SA_NAME="hibernaut-node-sa"
export NODE_SA="${NODE_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"

gcloud iam service-accounts describe "${NODE_SA}" --project="${PROJECT_ID}" >/dev/null 2>&1 || \
  gcloud iam service-accounts create "${NODE_SA_NAME}" \
    --project="${PROJECT_ID}" \
    --display-name="GKE Hibernaut Minimal Node Service Account"

for NODE_ROLE in \
  roles/logging.logWriter \
  roles/monitoring.metricWriter \
  roles/monitoring.viewer \
  roles/stackdriver.resourceMetadata.writer \
  roles/autoscaling.metricsWriter; do
  gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
    --project="${PROJECT_ID}" \
    --member="serviceAccount:${NODE_SA}" \
    --role="${NODE_ROLE}" \
    --condition=None
done

# Skip `clusters create` if onboarding onto an existing GKE Standard >= 1.36 cluster
# that already has `--workload-pool="${PROJECT_ID}.svc.id.goog"` configured:
gcloud container clusters create "${CLUSTER_NAME}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --release-channel=rapid \
  --machine-type=e2-standard-4 \
  --num-nodes=1 \
  --service-account="${NODE_SA}" \
  --workload-pool="${PROJECT_ID}.svc.id.goog" \
  --workload-metadata=GKE_METADATA \
  --enable-gvnic \
  --autoprovisioning-service-account="${NODE_SA}" \
  --autoprovisioning-locations="${REGION}-a,${REGION}-b,${REGION}-c"

gcloud container clusters get-credentials "${CLUSTER_NAME}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}"
```

If you also enable cluster-wide node auto-provisioning for other Pods (`--enable-autoprovisioning` with `--min-cpu`, `--max-cpu`, `--min-memory`, and `--max-memory`), add `--max-accelerator=type=nvidia-l4,count=8` or your GPU type and count. Without `--max-accelerator`, cluster-wide auto-provisioning creates no GPU nodes.

### 1.3 Enterprise Landing Zone & `GKE_METADATA` Workload GCS IAM Notes

> [!NOTE]
> **Notes for locked-down organizations:**
> - **Shared VPC and Private Service Connect:** Make sure that the GKE subnet has enough secondary Pod and Service ranges for autoscaled GPU nodes, and that custom control-plane-to-node firewall rules allow TCP `8443` (`z-hibernaut-webhook`) and `10250` (kubelet).
> - **SSH and metadata policies:** Hibernaut does not use SSH. `hibernaut-agent` talks only to the Kubernetes API over TLS, to node loopback `127.0.0.1`, and to Cloud Storage over HTTPS, so OS Login, Shielded VMs, `constraints/compute.disableSerialPortAccess`, and `block-project-ssh-keys=TRUE` need no exceptions.
> - **Private nodes without external IPs:** Enable Private Google Access on the GKE subnet so that nodes reach `storage.googleapis.com` and `${REGION}-docker.pkg.dev`, and configure Cloud NAT or an Artifact Registry remote repository to pull public images such as `pytorch/pytorch`.
> - **Dataset access from workloads:** With `GKE_METADATA`, training containers do not inherit the node service account's credentials. Grant `roles/storage.objectViewer`, or bucket-specific roles, for your datasets, tokenizers, and base weights to the workload Pod's Kubernetes ServiceAccount (`principal://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/subject/ns/${WORKLOAD_NS}/sa/<WORKLOAD_KSA>`). These grants are separate from Hibernaut's own ServiceAccounts in `hibernaut-system`.

### 1.4 Create the Regional GCS Snapshot Bucket, Bind Workload Identity IAM & Configure Artifact Registry

Create the snapshot bucket in the same region as your GPU nodes, for full streaming bandwidth and no cross-region egress charges. Then attach the 30-day safety-net lifecycle rule ([`deploy/gcs-lifecycle.json`](../deploy/gcs-lifecycle.json)), grant the Workload Identity and Spot Capacity Advisor IAM roles, and create the Artifact Registry repository:

```bash
gcloud storage buckets create "gs://${SNAPSHOT_BUCKET}" \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --uniform-bucket-level-access

gcloud storage buckets update "gs://${SNAPSHOT_BUCKET}" \
  --lifecycle-file=./deploy/gcs-lifecycle.json

# Grant bucket-scoped storage.objectAdmin to Hibernaut controller & agent KSAs:
for KSA in hibernaut-controller-sa hibernaut-agent-sa; do
  gcloud storage buckets add-iam-policy-binding "gs://${SNAPSHOT_BUCKET}" \
    --member="principal://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/subject/ns/hibernaut-system/sa/${KSA}" \
    --role="roles/storage.objectAdmin"
done

# Grant compute.advice.capacity so GCE Spot Capacity Advisor can score zones by obtainability
# (checks existence first without silencing permission errors on `roles create`):
gcloud iam roles describe hibernautCapacityAdvisor --project="${PROJECT_ID}" >/dev/null 2>&1 || \
  gcloud iam roles create hibernautCapacityAdvisor \
    --project="${PROJECT_ID}" \
    --title="Hibernaut Spot Capacity Advisor" \
    --permissions="compute.advice.capacity"

gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --project="${PROJECT_ID}" \
  --member="principal://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/subject/ns/hibernaut-system/sa/hibernaut-controller-sa" \
  --role="projects/${PROJECT_ID}/roles/hibernautCapacityAdvisor" \
  --condition=None

# Create the regional Artifact Registry Docker repository and grant pull access to NODE_SA:
gcloud artifacts repositories create "${AR_REPO}" \
  --project="${PROJECT_ID}" \
  --repository-format=docker \
  --location="${REGION}" \
  --description="GKE Hibernaut runtime repository"

gcloud artifacts repositories add-iam-policy-binding "${AR_REPO}" \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --member="serviceAccount:${NODE_SA}" \
  --role="roles/artifactregistry.reader"
```

With the default `gcs.prefix: "hibernaut"` and `gcs.namespaceIsolation: true`, Hibernaut writes snapshot chunks, `manifest.yaml`, and `gcs-index.json` under `gs://${SNAPSHOT_BUCKET}/hibernaut/ns/<namespace>/<4hex>-snap-.../`, and small HMAC-signed workload state files under `gs://${SNAPSHOT_BUCKET}/hibernaut/workloads/<namespace>__<workload-key>/state.json`.

---

## 2. Build the Runtime Image in Your GCP Project

### 2.1 Create a Dedicated Least-Privilege Cloud Build Service Account (Recommended for Cloud Build)

Create a dedicated `hibernaut-builder-sa` service account for Cloud Build instead of granting build roles to the Compute Engine default service account. It needs these roles:
- `roles/logging.logWriter`, for the `CLOUD_LOGGING_ONLY` logging mode that `cloudbuild.yaml` uses.
- `roles/artifactregistry.writer` on your Artifact Registry repository.
- `roles/storage.objectViewer` and, for SBOM uploads, `roles/storage.objectCreator` on the Cloud Build staging bucket, so that build artifacts never touch the snapshot bucket. If you pass a custom `--gcs-log-dir="gs://<LOG_BUCKET>/..."`, also grant `storage.buckets.get` on that bucket, for example with `roles/storage.legacyBucketReader`.

The principal that runs `gcloud builds submit` needs `cloudbuild.builds.create` on the project (for example through `roles/cloudbuild.builds.editor`) and `roles/iam.serviceAccountUser` on `hibernaut-builder-sa`:

```bash
export BUILDER_SA_NAME="hibernaut-builder-sa"
export BUILDER_SA="${BUILDER_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
export CB_STAGE_BUCKET="${PROJECT_ID}_cloudbuild"

gcloud iam service-accounts describe "${BUILDER_SA}" --project="${PROJECT_ID}" >/dev/null 2>&1 || \
  gcloud iam service-accounts create "${BUILDER_SA_NAME}" \
    --project="${PROJECT_ID}" \
    --display-name="GKE Hibernaut Cloud Build Service Account"

# 1. Cloud Logging write access for build logs:
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --project="${PROJECT_ID}" \
  --member="serviceAccount:${BUILDER_SA}" \
  --role="roles/logging.logWriter" \
  --condition=None

# 2. Push access to your regional Artifact Registry repository:
gcloud artifacts repositories add-iam-policy-binding "${AR_REPO}" \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --member="serviceAccount:${BUILDER_SA}" \
  --role="roles/artifactregistry.writer"

# 3. Source tarball read access & optional SBOM write access on the Cloud Build staging bucket:
gcloud storage buckets describe "gs://${CB_STAGE_BUCKET}" >/dev/null 2>&1 || \
  gcloud storage buckets create "gs://${CB_STAGE_BUCKET}" \
    --project="${PROJECT_ID}" \
    --location="${REGION}" \
    --uniform-bucket-level-access
gcloud storage buckets add-iam-policy-binding "gs://${CB_STAGE_BUCKET}" \
  --member="serviceAccount:${BUILDER_SA}" \
  --role="roles/storage.objectViewer"
gcloud storage buckets add-iam-policy-binding "gs://${CB_STAGE_BUCKET}" \
  --member="serviceAccount:${BUILDER_SA}" \
  --role="roles/storage.objectCreator"

# 4. If submitting as a non-Owner IAM principal, grant actAs on BUILDER_SA to the caller:
# gcloud iam service-accounts add-iam-policy-binding "${BUILDER_SA}" \
#   --project="${PROJECT_ID}" \
#   --member="user:<YOUR_CALLER_EMAIL>" \
#   --role="roles/iam.serviceAccountUser"
```

### 2.2 Build & Push `gke-hibernaut:v0.1.3` (Cloud Build or Local Docker BuildKit)

1. **Start from the root of your clone.** If you have not cloned the repository yet (see [Get the source](#get-the-source)), run:
   ```bash
   git clone --branch v0.1.3 https://github.com/gke-labs/hibernaut.git
   cd hibernaut
   # Or, from an offline source archive:
   # tar -xzf gke-hibernaut-v0.1.3-poc.tar.gz && cd gke-hibernaut-v0.1.3
   ```
   Git checkouts and offline source archives both stamp `VERSION` and `SOURCE_COMMIT` automatically through `cloudbuild.yaml` and the `Makefile`.

2. **Build and push the image with Cloud Build (Option 1, recommended) or local Docker BuildKit (Option 2):**
   - **Option 1 - Google Cloud Build (`cloudbuild.yaml`):** The build runs on `E2_HIGHCPU_32` with a 2400 s timeout. On a new project with the default 10-vCPU Cloud Build quota, add `--machine-type=e2-highcpu-8` to the command; no file edits are needed. The build stamps `VERSION` (`0.1.3`) and `SOURCE_COMMIT`, records verified SLSA provenance (`options.requestedVerifyOption: VERIFIED`), and uses `syft` to generate SPDX (`gke-hibernaut-v0.1.3.spdx.json`) and CycloneDX (`gke-hibernaut-v0.1.3.cdx.json`) SBOMs, which it uploads under `<_SBOM_GCS_URI>/<BUILD_ID>/` when you set `_SBOM_GCS_URI`:
     ```bash
     # Tip: add `--machine-type=e2-highcpu-8` below if your new GCP project has a 10-vCPU Cloud Build quota.
     gcloud builds submit \
       --project="${PROJECT_ID}" \
       --config=cloudbuild.yaml \
       --gcs-source-staging-dir="gs://${CB_STAGE_BUCKET}/source" \
       --service-account="projects/${PROJECT_ID}/serviceAccounts/${BUILDER_SA}" \
       --substitutions="_IMAGE_REPO=${IMAGE_REPO},_SBOM_GCS_URI=gs://${CB_STAGE_BUCKET}/sbom/v0.1.3" \
       .
     ```
     SBOM scope: `syft` inventories the `ubuntu:24.04` packages and Go modules in the final image. Components compiled from source in the builder stages (the upstream CRIU snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, the `CuInterpose` Rust crates from `Cargo.lock`, and static C helpers) are listed in [`THIRD_PARTY_NOTICES.md`](../THIRD_PARTY_NOTICES.md) and in `/legal/CRIU/` inside the image.
   - **Option 2 - Local Docker BuildKit (`linux/amd64` workstation with Docker `>= 24`):**
     ```bash
     gcloud auth configure-docker "${REGION}-docker.pkg.dev"
     make docker-build IMAGE_REPO="${IMAGE_REPO}"
     docker push "${IMAGE_REPO}:v0.1.3"
     ```
   - **Build network access:** The [`Dockerfile`](../Dockerfile) needs internet access during the build to pull digest-pinned builder images (`golang:1.27.3`, `ubuntu:24.04`, `gcc:15.2.0-bookworm`, `rust:1.95.0-slim-bookworm`, and `nvcr.io/nvidia/cuda-dl-base`, which supplies CUDA headers and driver link stubs at compile time only), Ubuntu, Go, and Cargo packages, and the SHA-256-pinned archive `https://github.com/checkpoint-restore/criu/archive/f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b.tar.gz` (upstream CRIU development snapshot after `v4.2.1`). If your Cloud Build private pool has no internet access, mirror these inputs or use Option 2 on a workstation with internet access.

3. **Retrieve the immutable `@sha256:...` image digest and (for Cloud Build) verify SLSA provenance:**
   ```bash
   export HIBERNAUT_DIGEST="$(gcloud artifacts docker images describe \
     "${IMAGE_REPO}:v0.1.3" \
     --format='value(image_summary.digest)')"
   echo "HIBERNAUT_DIGEST=${HIBERNAUT_DIGEST}"

   # Inspect Cloud Build SLSA provenance attestation (when built via Option 1;
   # the attestation records the gs://${CB_STAGE_BUCKET}/source/*.tgz staging archive URI):
   gcloud artifacts docker images describe \
     "${IMAGE_REPO}@${HIBERNAUT_DIGEST}" \
     --show-provenance
   ```

---

## 3. Install & Safely Upgrade GKE Hibernaut with Helm

> [!WARNING]
> **Single Shared Install Per Cluster:** Always check `helm status gke-hibernaut -n hibernaut-system` and `kubectl get mutatingwebhookconfigurations,crd | grep hibernaut` (webhook name: `z-hibernaut-webhook`, CRD: `hibernauts.hibernaut.gke.io`) before installing. Never install multiple releases on the same cluster and never run `kubectl apply -f deploy/manifests/install.yaml` on top of a Helm-managed cluster. On shared clusters with non-Hibernaut GPU pools, scope `agent.nodeSelector` per [`docs/shared-cluster.md`](./shared-cluster.md).

Create `my-values.yaml` holding your cluster-specific settings so future upgrades never depend on `--reuse-values`, apply the `Hibernaut` CRD, and install into `hibernaut-system`:

```yaml
# my-values.yaml
image:
  repository: "us-central1-docker.pkg.dev/<YOUR_GCP_PROJECT_ID>/gke-hibernaut/gke-hibernaut"
  tag: "v0.1.3"
  digest: "sha256:<YOUR_BUILT_IMAGE_DIGEST>"
gcs:
  bucket: "<YOUR_GCS_SNAPSHOT_BUCKET>"
workloadIdentity:
  workloadIdentityPool: "<YOUR_GCP_PROJECT_ID>.svc.id.goog"
agent:
  nodeSelector:
    hibernaut-enabled: "true"
# Optional: restrict ComputeClass zones to match GKE --autoprovisioning-locations:
# computeClasses:
#   zones: ["us-central1-a", "us-central1-c"]
```

```bash
kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
helm upgrade --install gke-hibernaut ./deploy/charts/gke-hibernaut \
  --namespace hibernaut-system \
  --create-namespace \
  -f my-values.yaml
```

`agent.nodeSelector` limits the privileged `hibernaut-agent` DaemonSet to Hibernaut GPU nodes, and the chart adds the same `hibernaut-enabled: "true"` label to the node pools that the turnkey ComputeClasses create. Choose a label key without the `gke.io`, `kubernetes.io`, `k8s.io`, or `cloud.google.com` substrings, because GKE rejects those in ComputeClass `nodeLabels`. Workload Pods still opt in with the `hibernaut.gke.io/enabled: "true"` label. Workload namespaces that enforce Pod Security Admission `baseline` on Kubernetes 1.34 or later also need `pod-security.kubernetes.io/enforce-version: "v1.33"`; Section 4 sets it, and [`hack/setup-tester-namespace.sh`](../hack/setup-tester-namespace.sh) sets it for team namespaces.

### 3.1 Why Immutable `image.digest` Pinning Is Required

By default (`image.allowTagOnly: false`), Helm requires both `image.repository` and an immutable `image.digest` (`sha256:<64-hex>`) and renders `<image.repository>:<image.tag>@<image.digest>` across `hibernaut-controller`, `hibernaut-agent`, and webhook-injected `hibernaut-*-init` containers. Always pin `image.repository`, `image.tag`, and `image.digest` in `my-values.yaml` so controller, agent, and workload initContainers run identical immutable binaries (pass `--set image.allowTagOnly=true` strictly for local unpublished developer iteration builds).

### 3.2 Verify Control-Plane Readiness (`/readyz` Initial Token Latch)

Check that both replicas of `hibernaut-controller` become `Ready` and that the turnkey `ComputeClass` and `ValidatingAdmissionPolicy` objects exist:

```bash
kubectl -n hibernaut-system rollout status deploy/hibernaut-controller
kubectl get computeclasses
kubectl get validatingadmissionpolicies | grep hibernaut
```

> **Why `/readyz` Returns `503` on Misconfigured IAM:** On initial startup, `hibernaut-controller` holds `/readyz` unready (`HTTP 503`) until its **first** Workload Identity (or metadata) GCS token mint succeeds. Once latched ready, transient STS refresh blips emit rate-limited Warning `Event`s without dropping webhook endpoints out of service. If `hibernaut-controller` pods remain `0/1 Ready`, inspect `kubectl -n hibernaut-system logs deploy/hibernaut-controller` for Workload Identity pool or IAM binding errors (see [`docs/troubleshooting-and-uninstall.md`](./troubleshooting-and-uninstall.md)).

### 3.3 Safe Helm Upgrade Recipe (`Apply CRD First` & `Avoid --reuse-values`)

Use the same values file for every upgrade. [Upgrade GKE Hibernaut](./upgrading.md) has the full procedure, version-specific notes, and rollback steps. The essentials are:

- **Apply the CRD first.** Helm does not upgrade CRDs in the chart's `crds/` directory, so run `kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml` before every `helm upgrade`. If you skip this step, `hibernaut-controller` emits `Warning StaleHibernautCRDSchema`.
- **Upgrade from `my-values.yaml`, not with `--reuse-values`.** Set `image.repository`, `image.tag` (`v0.1.3`), and `image.digest` in `my-values.yaml`, then run `helm upgrade gke-hibernaut ./deploy/charts/gke-hibernaut -n hibernaut-system -f my-values.yaml`. `--reuse-values` keeps the previous image tag and digest, so the old controller and agent keep running. If you manage values on the command line, use `--reset-then-reuse-values` (Helm 3.14 or later) with `--set image.repository="${IMAGE_REPO}" --set image.tag="v0.1.3" --set image.digest="${HIBERNAUT_DIGEST}"`.
- **Verify the running image digests** after every upgrade:

  ```bash
  kubectl get pods -n hibernaut-system -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.containerStatuses[0].imageID}{"\n"}{end}'
  ```

An upgrade that changes `CuInterpose` lets running GPU Pods keep training, and each of them cold-restarts once at its next preemption. See [CuInterpose version skew](./upgrading.md#cuinterpose-version-skew).

---

## 4. Launch & Preempt a Spot GPU Workload

Create a workload namespace (`ml-spot`) with Pod Security Admission `baseline` pinned to `v1.33`, then apply one of the runnable examples (see [`examples/README.md`](../examples/README.md) for the complete catalog including Kueue `Pod`/`PodGroup`, MultiKueue, and multi-GPU PyTorch FSDP):
- **Default Runnable Quickstart Manifest:** **[`examples/workloads/pytorch-spot-1gpu-job.yaml`](../examples/workloads/pytorch-spot-1gpu-job.yaml)** - a `1x NVIDIA L4` Spot `Job` with `limits.memory: 28Gi`, runnable on new GCP projects with a Spot quota of 1 L4 GPU.
- **Multi-GPU FSDP / DDP Alternatives:** **[`examples/spot-pytorch-fsdp-job.yaml`](../examples/spot-pytorch-fsdp-job.yaml)** or **[`examples/workloads/pytorch-spot-job.yaml`](../examples/workloads/pytorch-spot-job.yaml)**.

```bash
export WORKLOAD_NS="ml-spot"
kubectl create namespace "${WORKLOAD_NS}" --dry-run=client -o yaml | kubectl apply -f -
kubectl label namespace "${WORKLOAD_NS}" \
  pod-security.kubernetes.io/enforce=baseline \
  pod-security.kubernetes.io/enforce-version=v1.33 \
  --overwrite

# Optional (shared multi-team clusters): provision a quota-scoped namespace + RBAC binding:
# bash ./hack/setup-tester-namespace.sh --principal alice --iam-member alice@example.com --max-gpus 16

# Default runnable 1-GPU Spot Job (fits g2-standard-12, g2-standard-16, and g2-standard-8):
kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/pytorch-spot-1gpu-job.yaml

# Optional 2-GPU PyTorch FSDP Spot Job alternative (when >= 2 Spot L4 GPUs are available):
# kubectl apply -n "${WORKLOAD_NS}" -f ./examples/spot-pytorch-fsdp-job.yaml
kubectl get hibernauts -n "${WORKLOAD_NS}" -w
```

Wait until the `Job` Pod is `Running` and `kubectl logs -n "${WORKLOAD_NS}" job/pytorch-spot-1gpu` (or `job/spot-pytorch-fsdp-2gpu` for the 2-GPU FSDP alternative) prints steady training steps (`[Step 005/120] ...`).

### 4.1 Simulated Preemption Capture (`trigger-preemption` on `Hibernaut` CR)

To test a checkpoint and warm restore without terminating the Spot VM, set the annotation `hibernaut.gke.io/trigger-preemption=true` on the `Hibernaut` resource, not on the Pod. The value must be the literal string `"true"`, not a timestamp:

```bash
HB_NAME="$(kubectl get hibernauts -n "${WORKLOAD_NS}" -o jsonpath='{.items[0].metadata.name}')"
kubectl annotate hibernaut -n "${WORKLOAD_NS}" "${HB_NAME}" \
  hibernaut.gke.io/trigger-preemption=true --overwrite
```

- **Why the `Hibernaut` resource and not the Pod?** The `hibernaut-pod-annotation-guard` admission policy stops users from setting `hibernaut.gke.io/*` annotations on Pods, and `hibernaut-spec-guard` lets only `hibernaut-controller-sa` change `Hibernaut.spec`. Namespace editors can annotate the `Hibernaut` resource's metadata. The agent on the Pod's node sees the annotation, checkpoints the Pod in place without cordoning the node, and removes the annotation when the capture completes.
- **Capture budget:** Simulated evictions (`trigger-preemption=true`, `kubectl delete pod`, or Kueue preemption) use `min(300 s, terminationGracePeriodSeconds - 10 s)` instead of the 120 s Spot VM shutdown clock.

### 4.2 GCE Spot VM Maintenance Preemption (`simulate-maintenance-event`)

To test against the real 120 s Spot VM shutdown clock, simulate a maintenance event on the node. On ComputeClass nodes (120 s shutdown grace, 5 s for critical Pods), the capture budget is `min(110 s, 115 s - 8 s) = 107 s` minus the preemption detection lag:

```bash
export JOB_NAME="pytorch-spot-1gpu" # or "spot-pytorch-fsdp-2gpu" for the 2-GPU FSDP alternative
POD_NAME="$(kubectl get pods -n "${WORKLOAD_NS}" -l "job-name=${JOB_NAME}" -o jsonpath='{.items[0].metadata.name}')"
NODE_NAME="$(kubectl get pod -n "${WORKLOAD_NS}" "${POD_NAME}" -o jsonpath='{.spec.nodeName}')"
ZONE="$(kubectl get node "${NODE_NAME}" -o jsonpath='{.metadata.labels.topology\.kubernetes\.io/zone}')"

gcloud compute instances simulate-maintenance-event "${NODE_NAME}" \
  --project="${PROJECT_ID}" \
  --zone="${ZONE}"
```

`hibernaut-agent` detects `preempted=TRUE` (or `PreparingForShutdown` or `DisruptionTarget`) within 500 ms, asks the controller to cordon the node, holds kubelet's `SIGTERM` behind the `/prestop` hook, and streams GPU memory and process RAM to `gs://${SNAPSHOT_BUCKET}/hibernaut/`. It then detaches the Pod from its Job, so that the preemption does not count as a Job failure, and a replacement Pod warm-restores on a healthy Spot GPU node.

<a id="43-expected-pass-signals--cleanup"></a>

### 4.3 Expected Pass Signals

Check the `Hibernaut` resource, its events, and the training log:

```bash
export JOB_NAME="${JOB_NAME:-pytorch-spot-1gpu}"
kubectl get hibernaut -n "${WORKLOAD_NS}" "${HB_NAME}" -o wide
kubectl describe hibernaut -n "${WORKLOAD_NS}" "${HB_NAME}"
kubectl logs -n "${WORKLOAD_NS}" -l "job-name=${JOB_NAME}" --tail=50
```

A successful warm restore shows the following:

1. The `Hibernaut` resource records these events, in order:
   1. `PreemptionDetected`
   2. `SnapshotSaved`
   3. `RestoreStarted`
   4. `RestoreSucceeded`
2. The status reports `PHASE: Resumed` (or `Completed` after all steps finish; `Running` is the phase before the first preemption), a `coldRestartCount` of 0 or unset, and a populated `lastSnapshotID`.
3. Training continues from the step after the checkpoint, the log shows no `VRAM checksum mismatch` error, and the replacement Pod reports `restartCount: 0`.

If the events differ, see [Troubleshooting and uninstall](./troubleshooting-and-uninstall.md).

### 4.4 Clean up

1. Delete the example Job. With `--wait=true`, the command returns after Hibernaut deletes the Job's snapshots from the bucket (the `hibernaut.gke.io/gcs-cleanup` finalizer). ComputeClass GPU nodes scale down to 0 after about 10 minutes of idle time.

   ```bash
   kubectl delete -n "${WORKLOAD_NS}" -f ./examples/workloads/pytorch-spot-1gpu-job.yaml --wait=true
   ```

2. To remove Hibernaut and keep the cluster, follow the [ordered uninstall runbook](./troubleshooting-and-uninstall.md#3-ordered-clean-uninstall-runbook).

3. To delete everything that this guide created, delete the cluster, the snapshot bucket, the Artifact Registry repository, and the node service account:

   ```bash
   gcloud container clusters delete "${CLUSTER_NAME}" \
     --project="${PROJECT_ID}" \
     --region="${REGION}" \
     --quiet
   gcloud storage rm --recursive "gs://${SNAPSHOT_BUCKET}"
   gcloud artifacts repositories delete "${AR_REPO}" \
     --project="${PROJECT_ID}" \
     --location="${REGION}" \
     --quiet
   gcloud iam service-accounts delete "${NODE_SA}" \
     --project="${PROJECT_ID}" \
     --quiet
   ```

   If you created the Cloud Build service account and the Capacity Advisor role, delete them too. Other builds in the project can share the Cloud Build staging bucket (`gs://${CB_STAGE_BUCKET}`), so this guide does not delete it.

   ```bash
   gcloud iam service-accounts delete "${BUILDER_SA}" \
     --project="${PROJECT_ID}" \
     --quiet
   gcloud iam roles delete hibernautCapacityAdvisor \
     --project="${PROJECT_ID}" \
     --quiet
   ```

### What's next

- [Preemption scenarios](./preemption.md): Spot VMs with or without ComputeClasses, Kueue priority preemption, and PriorityClass preemption.
- [Workload integration guide](./workloads.md): JobSet, PyTorchJob, Kueue Pods and PodGroups, custom controllers, StatefulSets, and Indexed sweeps.
- [Run Hibernaut with MultiKueue](./multikueue.md): continue workloads across regional clusters.
- [Checkpoint storage](./storage.md): Zonal Rapid Storage, snapshot retention, and S3-compatible storage.
- [Upgrade GKE Hibernaut](./upgrading.md): upgrade and roll back safely.

---

## 5. Kueue (`v1beta2`), MultiKueue & Plain `PriorityClass` Preemption Setup (Optional)

### 5.1 Single-Cluster Kueue & Shared-Cluster Namespace Onboarding (`--with-kueue`)

Hibernaut works with Kueue `0.19.10+` or `0.20+` (`v1beta2` API). When Kueue preempts a lower-priority workload, Hibernaut checkpoints it in place without cordoning the node, and the `Hibernaut` resource stays `Suspended` until Kueue admits the workload again. Before you start, add the `pod` and `kubeflow.org/pytorchjob` integrations to Kueue if you use those workload types, and set `waitForPodsReady.timeout` to at least `30m` so that Kueue does not evict large workloads while they restore.

On a shared cluster with a `ClusterQueue`, you can create a team namespace and a `LocalQueue` (`lq-hibernaut`) in one step:

```bash
bash ./hack/setup-tester-namespace.sh --principal alice --iam-member alice@example.com --with-kueue
```

For complete walkthroughs, see [Kueue priority preemption](./preemption.md#kueue-priority-preemption) and, for clusters without Kueue, [PriorityClass preemption (Experimental)](./preemption.md#priorityclass-preemption-experimental).

### 5.2 MultiKueue Cross-Region Setup (`kueue.x-k8s.io/v1beta2`)

MultiKueue dispatches workloads from a manager cluster to regional worker clusters. With Hibernaut installed on every worker, a workload that is evicted after a regional Spot stockout continues from its last checkpoint on another worker. A working setup needs:

- **Buckets:** one shared `gcs.bucket` for workload state on every worker, a regional `gcs.localBucket` on each worker for snapshot data, and every peer regional bucket listed in `gcs.allowedBuckets` with read access.
- **A shared HMAC Secret:** the same `hibernaut-manifest-hmac` Secret on every worker, referenced by `gcs.manifestHmacSecretRef.name`.
- **Matching configuration:** identical `ResourceFlavor` objects and ComputeClasses, manager `integrations.frameworks` limited to CRDs that every worker has installed, and aligned GKE node versions across workers.
- **Stockout handling:** Hibernaut evicts a stocked-out workload after `controller.defaultCrossClusterStockoutEvictAfter` (`10m` by default) and holds that worker's `LocalQueue` with geometric backoff (`45s` at first, up to `controller.multiKueueStockoutHold.maxHoldDuration`, `15m` by default).

[Run Hibernaut with MultiKueue](./multikueue.md) has the complete setup, including manager configuration, verification, and cleanup.

---

## 6. Accelerating Cold-Node Image Pulls with GKE Secondary Boot Disks (Optional)

On cold Spot GPU scale-up, pulling multi-gigabyte training images and the `gke-hibernaut` image over the network can add `15-45 s` before container sandboxes start. You can pre-bake both your training container images and your **digest-pinned** `gke-hibernaut` image onto a GCE disk image and attach it to Hibernaut's turnkey `ComputeClass` objects as a GKE Secondary Boot Disk (`CONTAINER_IMAGE_CACHE`).

### Step 1: Enable GKE Image Streaming on the Cluster

```bash
gcloud container clusters update "${CLUSTER_NAME}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --enable-image-streaming
```

### Step 2: Build the Pre-Cached GCE Disk Image (Pinning `@sha256:...`)

Pass `${IMAGE_REPO}@${HIBERNAUT_DIGEST}` to [`gke-disk-image-builder`](https://cloud.google.com/kubernetes-engine/docs/how-to/data-container-image-preloading) so mutable tag updates never desynchronize the secondary boot disk cache from Helm's digest-pinned `DaemonSet` and `initContainer` specs:

```bash
export CACHE_IMAGE_NAME="hibernaut-gpu-image-cache-v1"
export ZONE="${REGION}-a"

gcloud builds submit --project="${PROJECT_ID}" \
  --config=- --no-source <<EOF
steps:
- name: "us-central1-docker.pkg.dev/gke-image-builder/gke-disk-image-builder/builder:latest"
  args:
  - "--project-id=${PROJECT_ID}"
  - "--zone=${ZONE}"
  - "--disk-size-gb=100"
  - "--image-name=${CACHE_IMAGE_NAME}"
  - "--image-family=hibernaut-gpu-cache"
  - "--container-image=${IMAGE_REPO}@${HIBERNAUT_DIGEST}"
  - "--container-image=<YOUR_TRAINING_IMAGE>@sha256:<YOUR_TRAINING_IMAGE_DIGEST>"
EOF
```

### Step 3: Attach `secondaryBootDisks` in Helm Values

```yaml
# values-secondary-boot-disk.yaml
computeClasses:
  secondaryBootDisks:
    - diskImageName: hibernaut-gpu-image-cache-v1
      project: "<YOUR_GCP_PROJECT_ID>"
      mode: CONTAINER_IMAGE_CACHE

  # Optional per-ComputeClass override:
  classOverrides:
    hibernaut-spot-h200:
      secondaryBootDisks:
        - diskImageName: hibernaut-h200-image-cache-v1
          project: "<YOUR_GCP_PROJECT_ID>"
          mode: CONTAINER_IMAGE_CACHE
```

Apply with `-f my-values.yaml -f values-secondary-boot-disk.yaml`:

```bash
kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
helm upgrade gke-hibernaut ./deploy/charts/gke-hibernaut \
  --namespace hibernaut-system \
  -f my-values.yaml \
  -f values-secondary-boot-disk.yaml
```

---

## 7. Multi-Process Launchers (`mp.spawn` & Single-Node `Ray`), CUDA Graphs (`NCCL_NVLS_ENABLE=0`), `Supported` Workloads & Experimental Profiles

Hibernaut supports the following workload types. Each one needs the `hibernaut.gke.io/enabled: "true"` Pod label. The [Workload integration guide](./workloads.md) lists the full contract and test procedure for each type.

| Workload type | Status | Example |
| :--- | :--- | :--- |
| `batch/v1` Job, one Pod at a time | Supported | [`pytorch-spot-1gpu-job.yaml`](../examples/workloads/pytorch-spot-1gpu-job.yaml) |
| JobSet, single node | Supported | [`jobset-spot.yaml`](../examples/workloads/jobset-spot.yaml) |
| Kubeflow PyTorchJob, single Pod with 1 to 8 GPUs | Supported | [`pytorchjob-spot.yaml`](../examples/workloads/pytorchjob-spot.yaml) |
| Kueue Pod and PodGroup | Supported | [`kueue-pod-job.yaml`](../examples/kueue-pod-job.yaml) |
| Custom controller or standalone Pod (`hibernaut.gke.io/workload-key`) | Supported | [`workload-key-pod.yaml`](../examples/workloads/workload-key-pod.yaml) |
| StatefulSet (`hibernaut.gke.io/allow-statefulset: "true"`) | Experimental | [`statefulset-spot.yaml`](../examples/workloads/statefulset-spot.yaml) |
| Indexed Job or JobSet sweep (`hibernaut.gke.io/independent-tasks: "true"`) | Experimental | [`indexed-sweep-job.yaml`](../examples/workloads/indexed-sweep-job.yaml) |

These notes apply to all workload types:

- **Multi-process launchers:** `torchrun`, `torch.multiprocessing.spawn` (`mp.spawn`), and single-node Ray need no extra configuration. Hibernaut discovers up to 64 GPU processes per Pod. Do not set `LOCAL_WORLD_SIZE` or `NPROC_PER_NODE` below the number of GPU processes.
- **CUDA Graphs:** When you combine CUDA Graphs with NCCL on multi-GPU H100, H200, or B200 nodes, set `NCCL_NVLS_ENABLE: "0"` in the container environment.
- **Read-only root filesystems:** GPU Pods with `securityContext.readOnlyRootFilesystem: true` are supported.
- **DWS Flex-Start (Experimental):** To use the Flex-Start ComputeClasses, set `computeClasses.flexStartClasses=true` or `computeClasses.flexStartFallback=true`.

For Ray settings after a cross-node restore, see [Multi-process launchers and CUDA Graphs](./workloads.md#multi-process-launchers-and-cuda-graphs).

---

## 8. Key Helm Values & Runtime Environment Tuning Summary

Most installations change only the values in the following table. [`docs/configuration.md`](./configuration.md) documents every Helm value, the validated `extraEnv` runtime settings, and the workload Pod labels and annotations. The [FAQ](./known-issues.md#6-frequently-asked-questions-faq) answers common tuning questions.

| Helm value | Default | When to change it |
| :--- | :--- | :--- |
| `storage.provider`, `gcs.protocol` | `"gcs"`, `"auto"` | Set `storage.provider: "s3"` for S3-compatible storage ([Section 9](#9-alternative-setup-generic-kubernetes--s3--minio)). Keep `gcs.protocol: "auto"` so that Zonal Rapid Storage buckets switch to the XML API automatically. |
| `controller.maxFallbackSnapshots`, `controller.maxSnapshotAge` | `1`, `""` (no age limit) | Set `maxFallbackSnapshots: 0` to delete the restored snapshot after the workload is verified `Resumed`. Set `maxSnapshotAge`, for example `"4h"`, so that Hibernaut does not restore older snapshots; the workload follows its fallback policy instead. |
| `gcs.uploadConcurrency`, `gcs.downloadConcurrency` | `0` (autotuned) | Usually leave at `0`. Autotuning uses 64 upload workers on 10 to 32 Gbps NICs, 96 at 32 Gbps or faster or on hosts with at least 256 GiB of RAM, and 352 to 384 on hosts with at least 1 TiB. Download workers start at 64 and rise to 96 at 32 Gbps, 128 with at least 256 GiB of RAM, and 224 to 256 with at least 1 TiB. |
| `agent.ephemeralStaging.mountPath` | `/ephemeral-staging` | Point it at node-local NVMe or another ephemeral disk when process RAM plus GPU memory exceeds the `tmpfs` staging headroom. |
| `agent.restoreTimeoutSeconds`, `agent.restoreTimeoutStrict` | `300`, `false` | The restore budget grows from `300` up to `1800` seconds with snapshot size. Set `restoreTimeoutStrict: true` to enforce exactly `restoreTimeoutSeconds`. |

---

## 9. Alternative Setup: Generic Kubernetes + S3 / MinIO

Hibernaut can store checkpoints in S3-compatible object storage (`storage.provider: "s3"`) instead of Cloud Storage. In `v0.1.3`, S3 mode is verified end to end with in-cluster MinIO on GKE GPU nodes, plus AWS Signature Version 4 unit tests that cover the HTTP 501 fallback for conditional deletes. It is not yet benchmarked on AWS S3 or on non-GKE Kubernetes distributions. On GKE, prefer Cloud Storage, because S3 mode turns off the GCE metadata server preemption check.

### Before you begin

- **GPU driver layout:** `hibernaut-agent` mounts the host NVIDIA driver (R570 or later; R580 or later on GKE) from `agent.nvidiaDriverHostPath` (default `/home/kubernetes/bin/nvidia`), expecting `lib64/libcuda.so.1` and `bin/nvidia-smi`, and workload containers must see the same driver at `/usr/local/nvidia`. Warm restore checks that the container's `libcuda.so.1` is the same file, by device and inode, as the host driver. Override `agent.nvidiaDriverHostPath` if your nodes install that driver layout elsewhere (for example `/opt/nvidia`). Driver layouts that place `libcuda.so.1` outside `lib64/libcuda.so.1` (such as NVIDIA GPU Operator under `/run/nvidia/driver/usr/lib/x86_64-linux-gnu`) are not supported in `v0.1.3` (see [Known limitations](./known-issues.md#33-known-limitations-v013)).
- **Nodes:** Linux nodes with `containerd` and `cgroup v2`. GPU nodes must carry the `nvidia.com/gpu.present=true` label (NVIDIA GPU Operator or Node Feature Discovery) or the `cloud.google.com/gke-accelerator` label (GKE).
- **Kubelet shutdown grace:** Set `shutdownGracePeriodSeconds: 120` and `shutdownGracePeriodCriticalPodsSeconds: 5` on GPU nodes. With a shorter grace period, Hibernaut limits the capture budget to the non-critical grace period minus 2 seconds and emits `KubeletShutdownGraceTooShort`.
- **Storage and registry:** An S3 bucket, an access key with permission to read, write, list, and delete objects in it, and a container registry that your nodes can pull from.

### What changes in S3 mode

- Hibernaut makes no Google Cloud API, Workload Identity, or GCE metadata server (`169.254.169.254`) calls. Workload Identity enforcement and the Spot Capacity Advisor are off.
- The chart skips the GKE ComputeClasses and their `cloud.google.com` RBAC rule unless you set `computeClasses.forceRender: true`, so schedule GPU workloads with your own node selectors.
- Preemption detection relies on kubelet graceful node shutdown, the `DisruptionTarget` Pod condition, and, on non-GKE clusters, the `karpenter.sh/disrupted` taint. The 500 ms GCE metadata check is off, even on GKE nodes.
- Only `hibernaut-controller` and `hibernaut-agent` mount the S3 credentials Secret. Workload Pods never receive it.
- These `gcs.*` values still apply: `prefix`, `namespaceIsolation`, `requireSignedManifests`, `manifestHmacSecretRef.*`, `allowedBuckets` (used as the S3 bucket allowlist), `chunkSizeMiB`, `httpTransports`, `tcpBufferMiB`, `uploadConcurrency`, `downloadConcurrency`, `maxCompressedInflightMiB`, and `liveChunkTailing`. Only `gcs.bucket`, `gcs.localBucket`, and `gcs.protocol` are specific to Cloud Storage.

### 9.1 Create the S3 Credentials Secret & Install with Helm

1. **Build and push the runtime image** to your registry with Option 2 in [Section 2](#2-build-the-runtime-image-in-your-gcp-project), using your own registry path:

   ```bash
   export IMAGE_REPO="<YOUR_IMAGE_REPO>"
   make docker-build IMAGE_REPO="${IMAGE_REPO}"
   docker push "${IMAGE_REPO}:v0.1.3"
   ```

   `docker push` prints the image digest (`sha256:...`). You need it in step 3.

2. **Create the `hibernaut-system` namespace and the Secret that holds the S3 credentials:**

   ```bash
   kubectl create namespace hibernaut-system --dry-run=client -o yaml | kubectl apply -f -
   kubectl -n hibernaut-system create secret generic hibernaut-s3-creds \
     --from-literal=AWS_ACCESS_KEY_ID="<YOUR_ACCESS_KEY_ID>" \
     --from-literal=AWS_SECRET_ACCESS_KEY="<YOUR_SECRET_ACCESS_KEY>"
   ```

3. **Edit [`examples/s3-minio-values.yaml`](../examples/s3-minio-values.yaml):** set `image.repository`, `image.digest`, `storage.s3.bucket`, and `storage.s3.region`. For AWS S3, set `storage.s3.endpoint: ""`, `forcePathStyle: false`, and `allowInsecureHTTP: false`. For in-cluster MinIO, set `endpoint: "http://minio.minio.svc:9000"`, `forcePathStyle: true`, and `allowInsecureHTTP: true`. Then apply the CRD and install:

   ```bash
   kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
   helm upgrade --install gke-hibernaut ./deploy/charts/gke-hibernaut \
     --namespace hibernaut-system \
     -f examples/s3-minio-values.yaml
   ```

### 9.2 Verify it worked

1. Wait for the controller and the agent to roll out:

   ```bash
   kubectl -n hibernaut-system rollout status deploy/hibernaut-controller
   kubectl -n hibernaut-system rollout status ds/hibernaut-agent
   ```

2. Create a workload namespace with Pod Security Admission `baseline` pinned to `v1.33`:

   ```bash
   export WORKLOAD_NS="ml-spot"
   kubectl create namespace "${WORKLOAD_NS}" --dry-run=client -o yaml | kubectl apply -f -
   kubectl label namespace "${WORKLOAD_NS}" \
     pod-security.kubernetes.io/enforce=baseline \
     pod-security.kubernetes.io/enforce-version=v1.33 \
     --overwrite
   ```

3. Run the cloud-neutral 1-GPU example (it requests `nvidia.com/gpu: "1"` with no GKE ComputeClass or cloud-specific selectors):

   ```bash
   kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/pytorch-generic-gpu-job.yaml
   kubectl get hibernauts -n "${WORKLOAD_NS}" -w
   ```

   If your GPU nodes need a custom node selector or tolerations, copy [`examples/workloads/pytorch-generic-gpu-job.yaml`](../examples/workloads/pytorch-generic-gpu-job.yaml) and add them before you apply it.

4. When `kubectl logs -n "${WORKLOAD_NS}" job/pytorch-generic-gpu` shows training steps, trigger a checkpoint:

   ```bash
   HB_NAME="$(kubectl get hibernauts -n "${WORKLOAD_NS}" -o jsonpath='{.items[0].metadata.name}')"
   kubectl annotate hibernaut -n "${WORKLOAD_NS}" "${HB_NAME}" \
     hibernaut.gke.io/trigger-preemption=true --overwrite
   ```

5. Check the result as described in [Section 4.3](#43-expected-pass-signals): the `SnapshotSaved` and `RestoreSucceeded` events, the `Resumed` phase, and training steps that continue after the checkpoint. The snapshot objects are stored under the `hibernaut/` prefix in your bucket.

### 9.3 Clean up

Delete the example Job:

```bash
kubectl delete -n "${WORKLOAD_NS}" -f ./examples/workloads/pytorch-generic-gpu-job.yaml --wait=true
```

To remove Hibernaut, follow the [ordered uninstall runbook](./troubleshooting-and-uninstall.md#3-ordered-clean-uninstall-runbook), which also covers S3 object cleanup.
