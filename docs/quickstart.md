# Quickstart Guide (`v0.1.0`)

> [!IMPORTANT]
> **Experimental Preview & Trust-Domain Isolation (`v0.1.0`, `v1alpha1` API):** GKE Hibernaut is a private Experimental preview shared with selected customers for evaluation and non-production-critical workloads (not an officially supported Google product and not intended for production use). Checkpoints capture full container process RAM, GPU VRAM, environment variables, KSA tokens in memory, and writable rootfs state into Google Cloud Storage (GCS). Because `hibernaut-agent` holds bucket-wide `roles/storage.objectAdmin` and the cluster's `manifest-hmac-key`, **separate or hostile trust domains MUST use separate GKE clusters, separate GCS buckets, and separate HMAC Secrets** (`agent.nodeSelector` + node taints within one cluster isolate cooperative teams, not hostile tenants), and GPU node pools / NAP defaults must use a dedicated minimal node Service Account with `GKE_METADATA` enabled (see [`docs/security-model.md`](./security-model.md)).

This guide walks through building the self-contained **GKE Hibernaut** (`v0.1.0`) runtime image in your Google Cloud project (via Google Cloud Build with SLSA provenance and SBOMs, or via local Docker BuildKit), installing with Helm, launching a Spot GPU workload, and verifying both simulated and GCE Spot VM preemption warm restores.

---

## Prerequisites

| Requirement | Minimum / Expected Configuration | Notes |
| :--- | :--- | :--- |
| **GKE Cluster & Node Version** | **GKE Standard `>= 1.36.0-gke.3204000`** (for `ComputeClass` `kubeletConfig`) or **`>= 1.35.0-gke.1171000`** (with [`deploy/cluster/system-config.yaml`](../deploy/cluster/system-config.yaml)) | Configures `120 s` total kubelet shutdown grace / `5 s` critical-pod grace (`115 s` non-critical grace, yielding an effective **`min(110 s, 115 s - 8 s) = 107 s` minus detection lag** GCE Spot capture budget). Without declarative grace fields, nodes default to GKE's `30 s / 15 s` window (`nonCrit <= 30 s` adapts capture budget to `nonCrit - 2 s` and emits `KubeletShutdownGraceTooShort` + `hibernaut_kubelet_grace_insufficient=1`). |
| **Linux `cgroup v2` Unified Hierarchy** | **Linux `cgroup v2` unified hierarchy** (`GKE COS cgroupv2` / `UBUNTU_CONTAINERD`, default on modern GKE `1.34+`) | Required for zero-execution-window `cgroup.freeze` capture barriers, dynamic evacuation/restore `memory.max` elevation, and CRIU process restoration. Legacy `cgroup v1` nodes are not supported. |
| **GPU Drivers & OS** | `UBUNTU_CONTAINERD` (or `COS_CONTAINERD` on `H200`/`B200`) with **GKE-managed NVIDIA drivers (`R580+`)** | Expects `/home/kubernetes/bin/nvidia` host layout. Operator-managed NVIDIA drivers (`gpu-operator`) and CPU-only nodes (`nvidia.com/gpu == 0`) are not supported in `v0.1.0`. |
| **Minimal Node Service Account & `GKE_METADATA`** | Dedicated minimal node IAM Service Account (`--workload-metadata=GKE_METADATA`) | **Never** run GPU node pools or NAP defaults with the GCE `default` Service Account. Grant only GKE node baseline roles plus `roles/artifactregistry.reader` on your Artifact Registry repository. |
| **Workload Namespace Pod Security (`baseline`)** | Namespace Pod Security Admission `baseline` with **`pod-security.kubernetes.io/enforce-version: "v1.33"`** on Kubernetes `1.34+` / GKE `1.35+` (`1.36+` / `1.37+`) | On Kubernetes `1.34+`, `KEP-4940` blocks `httpGet.host` and `tcpSocket.host` on probes and lifecycle hooks under `baseline:latest` because `kubelet` originates probes from the **node host network namespace** (preventing node-originated blind SSRF and `NetworkPolicy` egress bypass). Pinning `enforce-version: "v1.33"` allows Hibernaut's `127.0.0.1:18443` `preStop` hook across that namespace (use a `ValidatingAdmissionPolicy` if you want to block non-Hibernaut probe `host` fields; see [`docs/security-model.md` Section 4.1](./security-model.md#41-why-prestophttpget-12700118443--psa-enforce-version-v133-are-used-and-kep-4940-ssrf-risk)). [`hack/setup-tester-namespace.sh`](../hack/setup-tester-namespace.sh) (`--email <user@domain>` required) pins `enforce-version: "v1.33"` automatically. |
| **Workload Identity Federation** | Enabled (`--workload-pool=<PROJECT_ID>.svc.id.goog`) | Required by default (`workloadIdentity.requireWorkloadIdentity: true`). Pass `--set workloadIdentity.workloadIdentityPool=<FLEET_HOST_PROJECT>.svc.id.goog` when using a cross-project Fleet pool, or `--set workloadIdentity.requireWorkloadIdentity=false` on VM-SA-only dev clusters. |
| **Regional GCS Snapshot Bucket** | Co-located in the **same region** as GPU nodes (`--uniform-bucket-level-access`) | Grant `roles/storage.objectAdmin` to `hibernaut-controller-sa` and `hibernaut-agent-sa`, and attach [`deploy/gcs-lifecycle.json`](../deploy/gcs-lifecycle.json) (30-day safety-net TTL). |
| **Custom Compute Classes** | `cloud.google.com/v1` `ComputeClass` CRD enabled (standard on GKE `1.30+`) | Turnkey homogeneous `hibernaut-spot-*` classes are rendered by Helm (or [`deploy/manifests/computeclasses.yaml`](../deploy/manifests/computeclasses.yaml)). |
| **Client CLI Tools** | `helm` (**`v3.14+` recommended**), `kubectl`, `gcloud` (plus `docker` **`>= 24`** BuildKit & GNU `make` if building locally via Path A2) | Optional ecosystem CRDs if testing those integrations: [Kueue](https://kueue.sigs.k8s.io/) **`0.19.10+ / 0.20+` (`v1beta2` API; set `waitForPodsReady.timeout >= 30m` for large `8-GPU` shapes and enable `kubeflow.org/pytorchjob` in `kueue-manager-config`)** / MultiKueue, [JobSet](https://jobset.sigs.k8s.io/) (`v1alpha2`), or Kubeflow `PyTorchJob` (`kubeflow.org/v1`). |

> [!IMPORTANT]
> **Never Mix GPU Architectures Inside One `ComputeClass` & Align `ComputeClass` Zones with NAP:**
> NVIDIA `cuda-checkpoint` requires **identical GPU architecture and GPU count** across Spot hops (`L4 -> L4`, `A100-40GB -> A100-40GB`, `H100 -> H100`, `B200 -> B200`). Never combine different GPU families inside a single `ComputeClass` priority list if you expect warm checkpoint restore; cross-family fallback (for example `L4 -> A100`) intentionally trips `GatePreflight` / `GateInspect` (`gpu-model` mismatch) and forces a clean step-0 `ColdRestart` rather than a warm restore.
> - **Bottom-Up Shape Priority Order (`1g -> 2g -> 4g -> 8g`):** Turnkey multi-shape Hibernaut `ComputeClass`es (`hibernaut-spot-l4`, `hibernaut-spot-rtx-pro-6000`, `hibernaut-spot-a100`, `hibernaut-spot-a100-80gb`, `hibernaut-spot-h100`) order priorities **bottom-up (`1g -> 2g -> 4g -> 8g`)** so sub-node `1-GPU`, `2-GPU`, and `4-GPU` workloads provision the smallest fitting VM shape first rather than over-provisioning `8-GPU` hosts, while `8-GPU` workloads automatically skip smaller shapes by resource request and match `8g`.
> - **Zone Allowlist Alignment (`computeClasses.zones` + GKE `--autoprovisioning-locations`):** When restricting `computeClasses.zones` (for example `computeClasses.zones: ["us-central1-a", "us-central1-c"]`), update GKE Node Auto-Provisioning (`gcloud container clusters update "${CLUSTER_NAME}" --region="${REGION}" --autoprovisioning-locations=us-central1-a,us-central1-c`) so NAP and `ComputeClass` zone rules target the exact same zone allowlist.
> - **`a2-ultragpu` (`hibernaut-spot-a100-80gb`) `NVSwitch` Topology Rule:** On GCE `A2 Ultra`, `a2-ultragpu-1g` (`non-NVSwitch`) and `a2-ultragpu-2g/4g/8g` (`NVSwitch`) have distinct `NVSwitch` fabric topology. Warm restore requires matching both GPU count and `NVSwitch` topology across hops (`1g -> 1g`, `2g -> 2g`, `4g -> 4g`, `8g -> 8g`), so `1-GPU` jobs on `hibernaut-spot-a100-80gb` should also pin `node.kubernetes.io/instance-type: a2-ultragpu-1g`.

---

## 1. Create the Regional GCS Snapshot Bucket & Workload Identity IAM

### 1.1 Create the Regional Bucket & Attach 30-Day Lifecycle Policy

Create a regional GCS bucket in the **exact same region** as your GKE GPU nodes for maximum streaming bandwidth (and zero cross-region egress charges), then attach the 30-day safety-net TTL rule ([`deploy/gcs-lifecycle.json`](../deploy/gcs-lifecycle.json)):

```bash
export PROJECT_ID="<YOUR_GCP_PROJECT_ID>"
export REGION="us-central1"
export SNAPSHOT_BUCKET="<YOUR_GCS_SNAPSHOT_BUCKET>"

gcloud storage buckets create "gs://${SNAPSHOT_BUCKET}" \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --uniform-bucket-level-access

gcloud storage buckets update "gs://${SNAPSHOT_BUCKET}" \
  --lifecycle-file=./deploy/gcs-lifecycle.json
```

### 1.2 Grant Workload Identity & Spot Capacity Advisor IAM

Grant `roles/storage.objectAdmin` on the snapshot bucket directly to the Kubernetes ServiceAccounts (`hibernaut-controller-sa` and `hibernaut-agent-sa`) via Workload Identity principal bindings (or bind a GCP Service Account via `--set workloadIdentity.gcpServiceAccount=...`):

```bash
export PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')"

for KSA in hibernaut-controller-sa hibernaut-agent-sa; do
  gcloud storage buckets add-iam-policy-binding "gs://${SNAPSHOT_BUCKET}" \
    --member="principal://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/subject/ns/hibernaut-system/sa/${KSA}" \
    --role="roles/storage.objectAdmin"
done

# Grant compute.advice.capacity so GCE Spot Capacity Advisor can score zones by obtainability:
gcloud iam roles create hibernautCapacityAdvisor \
  --project="${PROJECT_ID}" \
  --title="Hibernaut Spot Capacity Advisor" \
  --permissions="compute.advice.capacity" 2>/dev/null || true

gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="principal://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/subject/ns/hibernaut-system/sa/hibernaut-controller-sa" \
  --role="projects/${PROJECT_ID}/roles/hibernautCapacityAdvisor"
```

---

## 2. Build the Runtime Image in Your GCP Project

### 2.1 Enable Required Google Cloud APIs & Create Artifact Registry

Enable IAM, Artifact Registry, Cloud Build, and Container Analysis (`containeranalysis.googleapis.com` stores SLSA build provenance attestations for `--show-provenance`), create a regional Artifact Registry Docker repository, and grant `roles/artifactregistry.reader` to your dedicated minimal GKE node VM Service Account:

```bash
export AR_REPO="gke-hibernaut"
export IMAGE_REPO="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/gke-hibernaut"
export NODE_SA="<YOUR_MINIMAL_NODE_SERVICE_ACCOUNT_EMAIL>"

gcloud services enable \
  iam.googleapis.com \
  artifactregistry.googleapis.com \
  cloudbuild.googleapis.com \
  containeranalysis.googleapis.com \
  --project="${PROJECT_ID}"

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

### 2.2 Create a Dedicated Least-Privilege Cloud Build Service Account (Recommended for Cloud Build)

Rather than granting build roles to the default Compute Engine service account, create a dedicated `hibernaut-builder-sa` IAM Service Account with the exact permissions required by Cloud Build (`roles/logging.logWriter`, `roles/artifactregistry.writer`, `roles/storage.objectViewer` on the Cloud Build staging bucket, and optional `roles/storage.objectCreator` on the Cloud Build staging bucket so `_SBOM_GCS_URI` never touches the runtime snapshot bucket). Note that the caller running `gcloud builds submit --service-account=...` also needs `cloudbuild.builds.create` (for example `roles/cloudbuild.builds.editor`) on the project and `roles/iam.serviceAccountUser` (`iam.serviceAccounts.actAs`) on `hibernaut-builder-sa`:

```bash
export BUILDER_SA_NAME="hibernaut-builder-sa"
export BUILDER_SA="${BUILDER_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
export CB_STAGE_BUCKET="${PROJECT_ID}_cloudbuild"

gcloud iam service-accounts create "${BUILDER_SA_NAME}" \
  --project="${PROJECT_ID}" \
  --display-name="GKE Hibernaut Cloud Build Service Account"

# 1. Cloud Logging write access for build logs:
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${BUILDER_SA}" \
  --role="roles/logging.logWriter"

# 2. Push access to your regional Artifact Registry repository:
gcloud artifacts repositories add-iam-policy-binding "${AR_REPO}" \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --member="serviceAccount:${BUILDER_SA}" \
  --role="roles/artifactregistry.writer"

# 3. Source tarball read access & optional SBOM write access on the Cloud Build staging bucket:
gcloud storage buckets create "gs://${CB_STAGE_BUCKET}" \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --uniform-bucket-level-access 2>/dev/null || true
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

### 2.3 Build & Push `gke-hibernaut:v0.1.0` (Cloud Build or Local Docker BuildKit)

1. **Clone the GitHub repository (or extract the Customer PoC source archive):**
   ```bash
   git clone https://github.com/gke-labs/hibernaut.git
   cd hibernaut
   # Or if starting from the offline Customer PoC archive:
   # tar -xzf gke-hibernaut-v0.1.0-poc.tar.gz && cd gke-hibernaut-v0.1.0
   ```
   *(Note: Both git checkouts and the `.git`-free Customer PoC archive stamp `VERSION` and `SOURCE_COMMIT` automatically via `cloudbuild.yaml` and `Makefile`.)*

2. **Build and push via Google Cloud Build (Path A1, recommended) OR local Docker BuildKit (Path A2):**
   - **Path A1 - Google Cloud Build (`cloudbuild.yaml`):** Runs on `E2_HIGHCPU_32` (`timeout: 2400s`), automatically stamps `VERSION` (`0.1.0`) and `SOURCE_COMMIT`, emits **verified Google Cloud Build SLSA provenance** (`options.requestedVerifyOption: VERIFIED`), and generates **SPDX (`gke-hibernaut-0.1.0.spdx.json`) and CycloneDX (`gke-hibernaut-0.1.0.cdx.json`) SBOMs** via `syft` (uploaded under `<_SBOM_GCS_URI>/<BUILD_ID>/` when `_SBOM_GCS_URI` is set):
     ```bash
     gcloud builds submit \
       --project="${PROJECT_ID}" \
       --config=cloudbuild.yaml \
       --gcs-source-staging-dir="gs://${CB_STAGE_BUCKET}/source" \
       --service-account="projects/${PROJECT_ID}/serviceAccounts/${BUILDER_SA}" \
       --substitutions="_IMAGE_REPO=${IMAGE_REPO},_SBOM_GCS_URI=gs://${CB_STAGE_BUCKET}/sbom/v0.1.0" \
       .
     ```
     *(Note on SBOM Scope: `syft` inventories the final `runtime` image's `ubuntu:24.04` `.deb` packages and compiled Go module metadata. Source-built C and Rust components compiled in multi-stage builder containers [upstream CRIU snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, `CuInterpose` `Cargo.lock` Rust crates, and static C helpers] are inventoried in [`THIRD_PARTY_NOTICES.md`](../THIRD_PARTY_NOTICES.md) and `/legal/CRIU/` inside the image.)*
   - **Path A2 - Local Docker BuildKit (`linux/amd64` workstation with Docker `>= 24`):**
     ```bash
     gcloud auth configure-docker "${REGION}-docker.pkg.dev"
     make docker-build IMAGE_REPO="${IMAGE_REPO}"
     docker push "${IMAGE_REPO}:v0.1.0"
     ```
   - **Upstream Artifacts & Build Network Requirements:** [`Dockerfile`](../Dockerfile) requires internet egress during build to pull digest-pinned multi-stage builders (`golang:1.27.3`, `ubuntu:24.04`, `gcc:15.2.0-bookworm`, `rust:1.95.0-slim-bookworm`, and `nvcr.io/nvidia/cuda-dl-base` used exclusively at compile time for CUDA C headers `cuda.h` and driver link stubs), Ubuntu/Go/Cargo dependencies, and the SHA-256-pinned archive `https://github.com/checkpoint-restore/criu/archive/f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b.tar.gz` (**upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, post-`v4.2.1`, `v4.2.1-dev`**). If your Cloud Build environment uses a private Worker Pool without public internet NAT, mirror those upstream builder digests or use Path A2 on a workstation with internet access.

3. **Retrieve the immutable `@sha256:...` image digest and (for Cloud Build) verify SLSA provenance:**
   ```bash
   export HIBERNAUT_DIGEST="$(gcloud artifacts docker images describe \
     "${IMAGE_REPO}:v0.1.0" \
     --format='value(image_summary.digest)')"
   echo "HIBERNAUT_DIGEST=${HIBERNAUT_DIGEST}"

   # Inspect Cloud Build SLSA provenance attestation (when built via Path A1;
   # the attestation records the gs://${CB_STAGE_BUCKET}/source/*.tgz staging archive URI):
   gcloud artifacts docker images describe \
     "${IMAGE_REPO}@${HIBERNAUT_DIGEST}" \
     --show-provenance
   ```

---

## 3. Install & Safely Upgrade GKE Hibernaut with Helm

> [!WARNING]
> **Single Shared Install Per Cluster:** Always check `helm status gke-hibernaut -n hibernaut-system` and `kubectl get mutatingwebhookconfigurations,crd | grep hibernaut` (webhook name: `hibernaut-webhook`, CRD: `hibernauts.hibernaut.gke.io`) before installing. Never install multiple releases on the same cluster and never run `kubectl apply -f deploy/manifests/install.yaml` on top of a Helm-managed cluster. On shared clusters with non-Hibernaut GPU pools, scope `agent.nodeSelector` per [`docs/shared-cluster.md`](./shared-cluster.md).

Create `my-values.yaml` holding your cluster-specific settings so future upgrades never depend on `--reuse-values`, apply the `Hibernaut` CRD, and install into `hibernaut-system`:

```yaml
# my-values.yaml
image:
  repository: "us-central1-docker.pkg.dev/<YOUR_GCP_PROJECT_ID>/gke-hibernaut/gke-hibernaut"
  tag: "v0.1.0"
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

*(Note: Setting `agent.nodeSelector` scopes the privileged `hibernaut-agent` DaemonSet to dedicated Hibernaut GPU nodes and automatically propagates `hibernaut-enabled: "true"` into all Helm-rendered `ComputeClass` `spec.nodePoolConfig.nodeLabels`. Use a non-reserved node label key such as `hibernaut-enabled=true` because GKE Warden `custom-compute-class-limitation` forbids `gke.io`, `kubernetes.io`, `k8s.io`, and `cloud.google.com` substrings in `ComputeClass` `nodeLabels`; workload Pod opt-in still uses `hibernaut.gke.io/enabled: "true"`. In addition, on Kubernetes `1.34+` / GKE `1.35+` [`1.36+` / `1.37+`], any workload namespace enforcing `pod-security.kubernetes.io/enforce: baseline` **must** also set `pod-security.kubernetes.io/enforce-version: "v1.33"` [`kubectl label namespace <WORKLOAD_NS> pod-security.kubernetes.io/enforce=baseline pod-security.kubernetes.io/enforce-version=v1.33 --overwrite`, or provision namespaces with [`hack/setup-tester-namespace.sh`](../hack/setup-tester-namespace.sh) passing `--email <user@domain>`].)*

### 3.1 Understanding `image.digest` Pinning & Two-Commit Provenance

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

> [!WARNING]
> **Always Apply `crds/hibernauts.yaml` Before `helm upgrade`, and Do NOT Use `--reuse-values`:**
> 1. Helm 3 does not upgrade CRDs in `crds/`. Skipping `kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml` before `helm upgrade` leaves `kube-apiserver` with an older schema that drops newly added `Hibernaut.status` fields (`hibernaut-controller` detects this on `/status` read-back and emits **`Warning StaleHibernautCRDSchema`**).
> 2. Passing `--reuse-values` preserves the previous release's `image.tag` and `image.digest`, **silently keeping old `hibernaut-controller` and `hibernaut-agent` pods running**! If upgrading from `v0.1.0-rc.16` or earlier with custom `extraEnv`, move any newly reserved keys (`HIBERNAUT_CAPTURE_SPILLOVER_DIR`, `GOMEMLIMIT`, `GCS_CONCURRENCY`, `HIBERNAUT_REQUIRE_MANIFEST_HMAC`, `HIBERNAUT_CHUNK_SHA256`, `HIBERNAUT_USE_LOCAL_BUCKET`, `HIBERNAUT_ENABLE_POD_SLICE_CGROUP_STAGE`, `CRIU_LIBS_DIR`, `CUDA_CHECKPOINT_JOB_FILE`) to first-class Helm values (`agent.ephemeralStaging.mountPath`, `agent.goMemLimitMiB`, `gcs.uploadConcurrency` / `gcs.downloadConcurrency`).

1. **Apply the updated CRD before running `helm upgrade`:**
   ```bash
   kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
   ```
2. **Upgrade using `-f my-values.yaml` (Primary Recommended) or `--reset-then-reuse-values` (Secondary Alternative, Helm `>= 3.14`):**
   - **Primary Recommended (`-f my-values.yaml`):** Update `image.repository`, `image.tag` (`v0.1.0`), and `image.digest` in `my-values.yaml`, then run:
     ```bash
     helm upgrade gke-hibernaut ./deploy/charts/gke-hibernaut -n hibernaut-system -f my-values.yaml
     ```
   - **Secondary Inline-Values Alternative (`--reset-then-reuse-values`, Requires Helm `>= 3.14`):**
     ```bash
     helm upgrade gke-hibernaut ./deploy/charts/gke-hibernaut -n hibernaut-system \
       --reset-then-reuse-values \
       --set image.repository="${IMAGE_REPO}" \
       --set image.tag="v0.1.0" \
       --set image.digest="${HIBERNAUT_DIGEST}"
     ```
3. **Verify Running Pod `imageID` Digests After Every Upgrade:**
   ```bash
   kubectl get pods -n hibernaut-system -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.containerStatuses[0].imageID}{"\n"}{end}'
   ```
4. **In-Place Upgrades That Change `CuInterpose` (`CuInterposeVersionSkew`):**
   - Whenever an in-place Hibernaut upgrade changes `CuInterpose` (`libcuinterpose.so` / `libcuinterpose_core.so`), non-`CuInterpose` `/dev/shm` `tmpfs` checkpoints warm-restore directly, while already-running GPU pods continue training uninterrupted across `helm upgrade` and emit a **`CuInterposeVersionSkew` `Warning` `Event`**.
   - On their next preemption, those already-running GPU pods recover automatically via a fast (`< 0.5s` `4 KiB` `manifest.yaml` preflight) **one-time `ColdRestartFallback`** with **`0` wasted snapshot chunk downloads**, resuming from their latest application-level checkpoint and warm-restoring normally on all subsequent preemptions.

---

## 4. Launch & Preempt a Spot GPU Workload

Provision an isolated evaluation namespace (`tester-alice` in this example) or label your workload namespace for PSA `baseline` `v1.33`, then apply the example PyTorch DDP Spot `Job` ([`examples/workloads/pytorch-spot-job.yaml`](../examples/workloads/pytorch-spot-job.yaml), which runs `120` training steps over ~4 minutes at `2 s/step` on `hibernaut-spot-l4`):

```bash
bash ./hack/setup-tester-namespace.sh --ldap alice --email alice@example.com
export WORKLOAD_NS="tester-alice"

kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/pytorch-spot-job.yaml
kubectl get hibernauts -n "${WORKLOAD_NS}" -w
```

Wait until the `Job` Pod is `Running` and `kubectl logs -n "${WORKLOAD_NS}" job/pytorch-ddp-2gpu-spot` prints steady training steps (`[Step 005/120] ...`).

### 4.1 Simulated Preemption Capture (`trigger-preemption` on `Hibernaut` CR)

To test live GPU + CPU checkpoint and warm restore **without** terminating the underlying GCE Spot VM, set `hibernaut.gke.io/trigger-preemption=true` (literal `"true"`, **not** a timestamp) on the **`Hibernaut` CR** (not the `Pod`):

```bash
HB_NAME="$(kubectl get hibernauts -n "${WORKLOAD_NS}" -o jsonpath='{.items[0].metadata.name}')"
kubectl annotate hibernaut -n "${WORKLOAD_NS}" "${HB_NAME}" \
  hibernaut.gke.io/trigger-preemption=true --overwrite
```

- **Why annotate `Hibernaut` with literal `true` (instead of `Pod` or `Hibernaut.spec`)?** `ValidatingAdmissionPolicy` `hibernaut-pod-annotation-guard` blocks non-system users from setting internal `hibernaut.gke.io/*` annotations directly on `Pod` objects, and `hibernaut-spec-guard` locks `Hibernaut.spec` immutable to `hibernaut-controller-sa`. Annotating `metadata.annotations` on the `Hibernaut` CR in your namespace is permitted for namespace editors; node-local `hibernaut-agent` watches the `Hibernaut` CR for the Pod on its node, drives an in-place checkpoint without cordoning the node, and clears the annotation after capture completes.
- **Capture & Restore Budget Note:** Simulated eviction (`trigger-preemption=true`, `kubectl delete pod`, or Kueue preemption) uses **`min(300 s, terminationGracePeriodSeconds - 10 s)`** rather than the `120 s` GCE Spot VM hardware clock.

### 4.2 GCE Spot VM Maintenance Preemption (`simulate-maintenance-event`)

To test against the GCE Spot `120 s` host shutdown clock (effective capture budget **`min(110 s, 115 s - 8 s) = 107 s` minus GCE preemption detection lag** on `120 s / 5 s` `ComputeClass` nodes):

```bash
POD_NAME="$(kubectl get pods -n "${WORKLOAD_NS}" -l job-name=pytorch-ddp-2gpu-spot -o jsonpath='{.items[0].metadata.name}')"
NODE_NAME="$(kubectl get pod -n "${WORKLOAD_NS}" "${POD_NAME}" -o jsonpath='{.spec.nodeName}')"
ZONE="$(kubectl get node "${NODE_NAME}" -o jsonpath='{.metadata.labels.topology\.kubernetes\.io/zone}')"

gcloud compute instances simulate-maintenance-event "${NODE_NAME}" \
  --project="${PROJECT_ID}" \
  --zone="${ZONE}"
```

`hibernaut-agent` detects `preempted=TRUE` (or `PreparingForShutdown` / `DisruptionTarget`) within `500 ms`, cordons the node via `/internal/agent-action`, blocks kubelet's `SIGTERM` behind `/prestop`, streams GPU VRAM + process RAM to `gs://${SNAPSHOT_BUCKET}/hibernaut/`, and disowns the Pod so a replacement Pod warm-restores on a healthy Spot GPU node.

### 4.3 Expected Pass Signals & Cleanup

Verify that the workload warm-restored cleanly with zero lost steps and zero cold restarts:

```bash
kubectl get hibernaut -n "${WORKLOAD_NS}" "${HB_NAME}" -o wide
kubectl describe hibernaut -n "${WORKLOAD_NS}" "${HB_NAME}"
kubectl logs -n "${WORKLOAD_NS}" -l job-name=pytorch-ddp-2gpu-spot --tail=50
```

Expected pass indicators:
1. **`Hibernaut` Events** show the full progression: `PreemptionDetected` -> `SnapshotSaved` -> `RestoreStarted` -> `RestoreSucceeded`.
2. **`Hibernaut` Status** reports `PHASE: Resumed` after warm checkpoint restore (or `Completed` once all steps finish; `Running` is the initial pre-preemption phase), `coldRestartCount: 0` (or unset), and `lastSnapshotID` populated.
3. **Training Logs & Container Status** show step numbers continuing monotonically from the exact post-checkpoint step with `0` VRAM/parameter checksum errors and `restartCount: 0` on the replacement Pod.

Clean up when finished so GCS snapshots are garbage-collected and `ComputeClass` GPU nodes scale back down to `0` after the ~10 minute GKE cluster autoscaler idle window:

```bash
kubectl delete -n "${WORKLOAD_NS}" -f ./examples/workloads/pytorch-spot-job.yaml
```

---

## 5. Kueue (`v1beta2`), MultiKueue & Plain `PriorityClass` Preemption Setup (Optional)

### 5.1 Single-Cluster Kueue (`S2`) & Shared-Cluster Namespace Onboarding (`--with-kueue`)
- **Enable `kubeflow.org/pytorchjob` & Set `waitForPodsReady.timeout >= 30m` in `kueue-manager-config`:**
  1. Ensure `kubeflow.org/pytorchjob` is listed under `integrations.frameworks` in `ConfigMap/kueue-manager-config` (`kueue-system`) alongside `batch/job` and `jobset.x-k8s.io/jobset` (restart `deploy/kueue-controller-manager -n kueue-system` after editing).
  2. When `waitForPodsReady` is enabled in `kueue-manager-config`, set **`waitForPodsReady.timeout: 30m` (or `>= 30m`)** for large `8-GPU` shapes so cold Spot GPU VM provisioning plus Hibernaut's auto-scaled warm-restore budget (`max(300s, min(1800s, 90s + tmpfsGiB / 3.5 + spilledMiB / 100))`, capped at `30m` unless `HIBERNAUT_DOWNLOAD_MIN_MBPS` adds its uncapped floor) never triggers premature `PodsReadyTimeout` eviction mid-restore.
- **Provision `LocalQueue` via `hack/setup-tester-namespace.sh --with-kueue`:** On clusters with a `ClusterQueue`, pass `--with-kueue` (along with required `--email <user@domain>`) when provisioning a namespace (`bash ./hack/setup-tester-namespace.sh --ldap alice --email alice@example.com --with-kueue`) so `LocalQueue` (`lq-hibernaut`) is created in `tester-alice` automatically.
- **Kueue `WorkloadPriorityClass` (`Supported` `S2`, GA Target) vs. Plain `kube-scheduler` `PriorityClass` (`Experimental / Preview`):**
  - **Kueue `WorkloadPriorityClass` (`withinClusterQueue: LowerPriority`):** GA-target **`Supported`** preemption path (`S2`). Preempted jobs checkpoint in-place without cordoning the GPU node and transition to `PHASE: Suspended` until Kueue re-admits quota.
  - **Plain `kube-scheduler` `PriorityClass` (`scheduling.k8s.io/v1`):** **`Experimental / Preview`** in `v0.1.0`. When `kube-scheduler` evicts a lower-priority Hibernaut GPU Pod (`DisruptionTarget` / API preemption without host VM shutdown), `hibernaut-agent` checkpoints the Pod in-place without cordoning the healthy GPU node so the higher-priority Pod starts immediately and the replacement lower-priority Pod warm-restores once capacity frees up.

### 5.2 MultiKueue Cross-Region Setup (`S3`, `kueue.x-k8s.io/v1beta2`)

When running Hibernaut (`Job`, `JobSet`, or single-Pod `PyTorchJob`) across multiple worker clusters managed by Kueue `MultiKueue` (`S3`):

1. **Bucket Topology (`gcs.bucket`, `gcs.localBucket` & `gcs.allowedBuckets`):** Point `gcs.bucket` on every worker cluster to a **shared** bucket accessible (`roles/storage.objectAdmin`) by all MultiKueue worker clusters (used for small `workloads/<logicalKey>/state.json` `WorkloadState` pointers), set `gcs.localBucket` on each worker cluster to a **regional** bucket (`roles/storage.objectAdmin`) co-located in that worker cluster's region for peak local checkpoint/restore bandwidth, and list all peer regional buckets in `gcs.allowedBuckets` (`--set 'gcs.allowedBuckets={bucket-usc1,bucket-use1}'`) with read access (`roles/storage.objectViewer`) so cross-cluster restores may read snapshots committed in peer regions (each cluster's orphan sweep and blocking `Hibernaut` GC enforce deletions strictly on its own `{effectiveBucket, localBucket}` while treating peer `gcs.allowedBuckets` as read-only reference sources; `403`/`404` on peer best-effort cleanup emits `Warning GCSCleanupPeerBucketSkipped` without blocking finalizer removal). Leaving `gcs.bucket` unset while using `hibernaut.gke.io/cross-cluster: "true"` emits a `CrossClusterBucketUnset` Warning `Event`.
2. **Shared Manifest HMAC Key & Live Zero-Restart Rotation:** Manifest HMAC signing (`gcs.requireSignedManifests=true`) and namespace path isolation (`gcs.namespaceIsolation=true`) are enabled by default. Across MultiKueue worker clusters, create a shared HMAC Secret in `hibernaut-system` on each worker cluster before installing (updates to `hibernaut-manifest-hmac` or custom `gcs.manifestHmacSecretRef` reload dynamically with **zero controller/agent restarts**):

   ```bash
   HMAC_KEY="$(openssl rand -hex 32)"
   kubectl create namespace hibernaut-system --dry-run=client -o yaml | kubectl apply -f -
   kubectl -n hibernaut-system create secret generic hibernaut-manifest-hmac \
     --from-literal=manifest-hmac-key="${HMAC_KEY}"
   ```

   Then set `gcs.manifestHmacSecretRef.name: "hibernaut-manifest-hmac"` in `my-values.yaml`.
3. **Manager Cluster Kueue `v1beta2` Reference Configuration:** On **Kueue `0.19.10+ / 0.20+` (`v1beta2` API)**, configure worker kubeconfig sources under `MultiKueueCluster.spec.clusterSource.kubeConfig` and attach `MultiKueue` admission checks via `ClusterQueue.spec.admissionChecksStrategy.admissionChecks`:

   ```yaml
   apiVersion: kueue.x-k8s.io/v1beta2
   kind: MultiKueueCluster
   metadata:
     name: worker-usc1
   spec:
     clusterSource:
       kubeConfig:
         locationType: Secret
         location: worker-usc1-kubeconfig
   ---
   apiVersion: kueue.x-k8s.io/v1beta2
   kind: MultiKueueConfig
   metadata:
     name: hibernaut-multikueue-cfg
   spec:
     clusters:
     - worker-usc1
     - worker-use1
   ---
   apiVersion: kueue.x-k8s.io/v1beta2
   kind: AdmissionCheck
   metadata:
     name: hibernaut-multikueue
   spec:
     controllerName: kueue.x-k8s.io/multikueue
     parameters:
       apiGroup: kueue.x-k8s.io
       kind: MultiKueueConfig
       name: hibernaut-multikueue-cfg
   ---
   apiVersion: kueue.x-k8s.io/v1beta2
   kind: ClusterQueue
   metadata:
     name: cq-hibernaut-multikueue
   spec:
     namespaceSelector: {}
     admissionChecksStrategy:
       admissionChecks:
       - name: hibernaut-multikueue
     resourceGroups:
     - coveredResources: ["cpu", "memory", "nvidia.com/gpu"]
       flavors:
       - name: hibernaut-spot-l4-rf
         resources:
         - name: "cpu"
           nominalQuota: 128
         - name: "memory"
           nominalQuota: 512Gi
         - name: "nvidia.com/gpu"
           nominalQuota: 16
   ```

   > **Worker Kubeconfig Credential Lifetime:** Build each worker kubeconfig `Secret` from a long-lived credential (for example a `kubernetes.io/service-account-token` `Secret` for the worker cluster's MultiKueue `ServiceAccount`, bound to minimal MultiKueue RBAC rather than `cluster-admin`), or rotate it well before expiry. `kubectl create token` issues short-lived tokens (`1h` by default); once expired, `MultiKueueCluster` turns `Active=False` (`ClientConnectionFailed`) and MultiKueue stops dispatching to that worker.

4. **Stockout Eviction Timeout & `HoldAndDrain` Preservation (`S3`):** `controller.defaultCrossClusterStockoutEvictAfter: "10m"` applies **only** to `MultiKueue` (`kueue.x-k8s.io/multikueue-origin`) or `hibernaut.gke.io/cross-cluster: "true"` Kueue workloads (setting `hibernaut.gke.io/stockout-evict-after` on a plain non-Kueue `Job` is ignored with `Warning StockoutAnnotationIgnored`). When opt-in `--set controller.multiKueueStockoutHold.enabled=true` (`false` by default, `holdDuration: "45s"`) is enabled, `hibernaut-controller` preserves any operator-configured `LocalQueue` `stopPolicy: HoldAndDrain` without downgrading it to `Hold`.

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

## 7. Multi-Process Launchers (`mp.spawn`), CUDA Graphs (`NCCL_NVLS_ENABLE=0`), `Supported` Workloads & Preview Profiles

- **Non-`torchrun` Multi-Process Launchers (`torch.multiprocessing.spawn` / `mp.spawn`):** `torchrun` exports `LOCAL_WORLD_SIZE` automatically so `CuInterpose` scales per-rank host bounce buffers to `(4096 MiB / peer_count).clamp(256 MiB, 2048 MiB)` (`512 MiB` per rank on `8` GPUs = `4 GiB` total). Because `torch.multiprocessing.spawn` does **not** set `LOCAL_WORLD_SIZE`, always set `LOCAL_WORLD_SIZE: "<num_gpus>"` (or `CUINTERPOSE_SIDECAR_WINDOW_MIB: "512"` on `8-GPU` pods) in the container `env` when using `mp.spawn` or custom multi-rank launchers.
- **CUDA Graphs on Multi-GPU `H100` / `H200` / `B200` (`NCCL_NVLS_ENABLE=0`):** Private `CUDAGraph` allocations (including `>= 2 MiB` pre-graph carrier demotions) warm-restore cleanly, whereas CUDA Graphs combined with P2P, IPC, or NVLS multicast buffers (`cuMulticastCreate` / `cuMulticastBindMem`) fail closed during inspection to `ColdRestart`. When using CUDA Graphs alongside NCCL on multi-GPU `H100`, `H200`, or `B200` nodes, set `NCCL_NVLS_ENABLE: "0"` in the workload container `env`.
- **Single-Node `JobSet`, Single-Pod Kubeflow `PyTorchJob` & `readOnlyRootFilesystem: true` (`S1` - `Supported`):**
  - **`JobSet` (`jobset.x-k8s.io/v1alpha2`):** Apply [`examples/workloads/jobset-spot.yaml`](../examples/workloads/jobset-spot.yaml) (`kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/jobset-spot.yaml`). Single-node `replicatedJobs` (`replicas: 1`, `parallelism: 1`, `completions: 1`) create a deterministic `Hibernaut` CR (`<jobset>-<replicatedJob>-0`).
  - **Kubeflow `PyTorchJob` (`kubeflow.org/v1`, Single-Pod `1..8` GPUs Only):** Apply [`examples/workloads/pytorchjob-spot.yaml`](../examples/workloads/pytorchjob-spot.yaml) (`kubectl apply -n "${WORKLOAD_NS}" -f ./examples/workloads/pytorchjob-spot.yaml`). Single-Pod `Master` (`replicas: 1`, zero `Worker` replicas, `1..8` GPUs) creates `<pytorchjob>-master-0`; `hibernaut-controller` attaches its `PyTorchJob` informer lazily within `60 s` even when the Kubeflow Training Operator CRD is installed after Hibernaut. Multi-Pod `PyTorchJob`s are bypassed fail-open (`MultiNodeUnsupported`).
  - **`readOnlyRootFilesystem: true` GPU Pods:** GPU pods with `securityContext.readOnlyRootFilesystem: true` are **Supported** (`mountinfo`-verified root `EROFS` handling with isolated per-container `hibernaut-tmp*` and `hibernaut-criu-work*` `emptyDir` mounts).
- **Independent `Indexed` `Job` and `JobSet` Sweeps (`hibernaut.gke.io/independent-tasks: "true"`):** Multi-pod workloads (`parallelism > 1` or `replicas > 1`) default to fail-open bypass (`Warning MultiNodeUnsupported`) so multi-node gang jobs never suffer partial single-rank restores. When running **independent single-node `Indexed` (`completionMode: Indexed`) `Job` or `JobSet` arrays / hyperparameter sweeps** with `parallelism > 1` (no cross-pod `MASTER_ADDR` / gang collective state), set `hibernaut.gke.io/independent-tasks: "true"` on the `Job` or `JobSet` metadata or Pod template annotations so each task index gets its own independent `Hibernaut` CR and isolated failure handling (`NonIndexed` multi-pod `Job`s and multi-Pod `PyTorchJob`s bypass fail-open).
- **Opted-In `apps/v1` `StatefulSet`, Plain `PriorityClass` Preemption & DWS Flex-Start (`Experimental / Preview`):** Single-node independent `StatefulSet` pods (`0..replicas-1`) are available as **Experimental / Preview** when explicitly opted in via `hibernaut.gke.io/allow-statefulset: "true"` (`podManagementPolicy: Parallel` recommended; emits `StatefulSetPVCWarning` if RWO PVCs are attached), alongside plain `kube-scheduler` `PriorityClass` preemption and opt-in DWS Flex-Start `ComputeClass`es (`--set computeClasses.flexStartClasses=true` or `--set computeClasses.flexStartFallback=true`).

---

## 8. Key Helm Values & Runtime Environment Tuning Summary

See **[`docs/configuration.md`](./configuration.md)** for all **`96` leaf Helm values** in [`deploy/charts/gke-hibernaut/values.yaml`](../deploy/charts/gke-hibernaut/values.yaml), validated `controller.extraEnv` / `agent.extraEnv` runtime knobs, workload-Pod `SNAPSHOT_RESTORE_*` vs `CUINTERPOSE_*` environment variables, and Customer PoC FAQ links ([`docs/known-issues.md` Section 7](./known-issues.md#7-customer-poc-frequently-asked-questions-faq)).

| Helm Value / Environment Variable | Default | Component | Behavior & When to Tune |
| :--- | :--- | :--- | :--- |
| **`gcs.chunkSizeMiB`** (`GCS_CHUNK_SIZE_MIB`) | `64` (`64 MiB`) | `hibernaut-agent` | Target uncompressed chunk size for `pages-*.img` and `carriers/*.bin` GCS objects. Setting `0` enables physical NIC link-speed autotuning (`32 MiB` on `<= 50 Gbps` NICs, `64 MiB` above `50 Gbps`). |
| **`gcs.uploadConcurrency`** & **`gcs.downloadConcurrency`** | `0` (autotuned) | `hibernaut-agent` | Parallel GCS chunk upload/download workers on `hibernaut-agent`. Autotunes by NIC link speed, vCPU count, and host RAM (`64`-worker upload / `96`-worker download floor on `>= 10 Gbps` VMs; `352`-`384` upload / `224`-`256` download across `32` HTTP/1.1 shards on `>= 1 TiB` GPU hosts). |
| **`CUINTERPOSE_CARRIER_THROTTLE_TIMEOUT_SECS`** | `90` (`90s`; `0` disables) | Workload container (`libcuinterpose_core.so`) | Maximum seconds `libcuinterpose_core.so` waits under live node `MemAvailable` / pod-cgroup `tmpfs` carrier staging backpressure before aborting capture cleanly rather than risking host OOM. |
| **`CUINTERPOSE_UPLOADER_RESERVE_MIB`** | Auto-propagated (`1024 MiB` fallback) | Workload container (`libcuinterpose_core.so`) | Host RAM reserve (in `MiB`) set aside for `gcsstore` upload/compression buffers when `libcuinterpose_core.so` sizes `CuInterpose` `tmpfs` carrier staging headroom (propagated automatically from `hibernaut-agent`). |
| **`agent.ephemeralStaging.mountPath`** (`HIBERNAUT_EPHEMERAL_STAGING_DIR`) | `/ephemeral-staging` | `hibernaut-agent` | Node-local NVMe / ephemeral disk directory used for capture and restore spillover when combined process RAM + GPU VRAM exceeds `/checkpoints` `tmpfs` headroom. |
| **`agent.restoreTimeoutSeconds`**, **`agent.restoreTimeoutStrict`**, **`HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS`** & **`HIBERNAUT_DOWNLOAD_MIN_MBPS`** | `300` (`300s`), `false`, `100` (`100 MiB/s`), unset | `hibernaut-agent` | End-to-end warm-restore budget (`max(base, min(1800 s, 90 s + tmpfsGiB / 3.5 + spilledMiB / HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS))`, or strict `restoreTimeoutSeconds` when `restoreTimeoutStrict: true`). |
| **`SNAPSHOT_RESTORE_WAIT_TIMEOUT_SECONDS`**, **`SNAPSHOT_RESTORE_QUEUE_TIMEOUT_SECONDS`**, **`SNAPSHOT_MAX_RESTORE_TIMEOUT_SECONDS`** | `900` (`15m`), `1800` (`30m`), `1800` (`30m`) | `snapshot-restore-proxy` (in-Pod PID 1) | Controls how long `/snapshot-control/snapshot-restore-proxy` waits for initial restore control (`900s`) and extends its deadline on live `.restore-heartbeat` updates up to `max(3600s, queueTimeout + 2*maxRestoreTimeout)` (`90m` at defaults, capped at `4h`). |
| **`HIBERNAUT_INCOMPATIBLE_ACCEL_PENDING_TIMEOUT`** & **`HIBERNAUT_ORPHAN_SWEEP_TIMEOUT`** | `3m` & `30s` | `hibernaut-controller` | Bounds how long an incompatible-accelerator warm-restore Pod stays `Pending` before falling back (`3m`) and bounds each periodic `sweepOrphanSnapshots` GCS pass (`30s`). |
