# GKE Hibernaut

**Zero-code, state-preserving GPU checkpoint and warm restore for preemptible AI training and batch GPU workloads on Google Kubernetes Engine (GKE).**

> **Disclaimer:** This is not an officially supported Google product. GKE Hibernaut (`v0.1.1`, `hibernaut.gke.io/v1alpha1`) is an experimental open-source project intended for evaluation and non-production-critical workloads; it is not intended for production-critical use and is provided "AS IS" without warranties or SLAs under the Apache 2.0 License. Send bug reports and evaluation questions to Adam Galczynski (`adamgalczynski@google.com`), attaching sanitized [`hack/collect-debug.sh`](./hack/collect-debug.sh) bundles only (never raw snapshots, memory dumps, or credentials). Report suspected security vulnerabilities exclusively via <https://g.co/vulnz> (see [`SECURITY.md`](./SECURITY.md)).

---

## Overview

**GKE Hibernaut** checkpoints single-node preemptible GPU workloads (Kubernetes `batch/v1` `Job`, `JobSet`, single-Pod Kubeflow `PyTorchJob`, single-cluster `Kueue`, multi-cluster `MultiKueue`, and experimental opted-in `apps/v1` `StatefulSet`) before GCE Spot VM termination, Kueue priority preemption, or experimental DWS Flex-Start eviction. It streams live GPU VRAM and host process state directly into Google Cloud Storage (GCS) and warm-restores workloads onto replacement GPU capacity in the same zone, another zone, or another region with **zero application code changes** and **zero framework-level checkpoint loops**.

Hibernaut preserves in-memory optimizer state, CUDA contexts and device buffers, Python/C++ heap state, and open file offsets across VM preemptions, zonal Spot stockouts, and Kueue shared-pool evictions. GKE Hibernaut is a complementary GPU-training sibling to GKE Labs [`pod-migration`](https://github.com/gke-labs/pod-migration), sharing the pod-level evacuation and replacement model (using `CuInterpose` + `CRIU` rather than gVisor) with potential long-term convergence.

### Key Capabilities

- **Zero Application Code Changes:** Opt in any supported single-node GPU workload by adding a single Pod template label (`hibernaut.gke.io/enabled: "true"`).
- **High-Throughput Streaming Engine (`CuInterpose` + `PE_DIRECT_PROC_VM`):**
  - Combines NVIDIA `cuda-checkpoint` and `CuInterpose` virtual-memory remapping with a metadata-only CRIU `page-server` (`PE_DIRECT_PROC_VM`), concurrent `process_vm_readv` workers, zero-chunk elision, adaptive `zstd` compression, and sharded HTTP/1.1 GCS streaming (`32` shards on `>= 1 TiB` RAM hosts; `16` shards below `1 TiB`).
  - **Negligible Steady-State Training Overhead:** `CuInterpose` intercepts only virtual-memory and graph control-path calls (`cuMem*`, `cudaMalloc*`, `cuGraph*`), showing no detectable throughput overhead in compute-bound `500`-step single-GPU training loops (`-0.05%` on `NVIDIA L4` and `-0.05%` to `-0.20%` on `NVIDIA RTX PRO 6000`, within thermal noise, bit-identical loss).
  - **Parallel Multi-GPU `DtoH` Evacuation & Zero-Config Multi-Process Discovery:** `4`-thread parallel `write_parallel` sidecar carrier staging (`256 MiB` stripes with `2 MiB` `MADV_POPULATE_WRITE` `tmpfs` pre-faulting and automatic `pwrite64` fallback) accelerates pure GPU `DtoH` by `1.36x - 2.64x` across all `9` GKE multi-GPU SKUs vs `v0.1.0`. Meanwhile, `cuinterpose-coordinator` automatically discovers up to `64` active local GPU processes across `torchrun`, `mp.spawn`, and single-node `Ray` without manual `LOCAL_WORLD_SIZE` configuration.
- **Verified Across All 9 GKE Standard Multi-GPU Spot Machine Families:**
  - All `9/9` GKE Standard multi-GPU Spot machine families (`8x L4`, `8x RTX PRO 6000`, `8x A100-40GB`, `16x A100-40GB`, experimental `8x A100-80GB`, `8x H100`, `8x H100 Mega`, `8x H200`, and `8x B200` `1.20 TiB`) complete `VRAM-Max` checkpoint capture within the `~107 s` GCE Spot preemption budget (`28.38 s` to `96.60 s` under live `gcloud compute instances simulate-maintenance-event`).
  - If an eviction-time capture fails (for example if staging `tmpfs` fills or regional GCS bandwidth drops below budget on multi-TiB heaps), the training process exits cleanly and the replacement Pod resumes from the prior committed snapshot (`N-1`), or cold-restarts per `fallback-policy` if none exists.
- **Safe `ColdRestart` Fallback & Compatibility Gates:** Pre-restore hardware, CUDA driver, kernel, and image compatibility checks (`GatePreflight` `< 0.5 s` `4 KiB` header check + `GateInspect`) ensure mismatches cleanly `exec` the original entrypoint from step 0 (`fallbackPolicy: ColdRestart`, `0` wasted chunk downloads) without crash loops.
- **Kueue (`v1beta2`), MultiKueue & Priority Preemption Integration:**
  - Checkpoints workloads cleanly in-place without cordoning healthy GPU nodes during Kueue `WorkloadPriorityClass` preemptions, experimental plain `kube-scheduler` `PriorityClass` preemptions, and experimental DWS Flex-Start evictions.
  - Persists HMAC-signed cross-cluster `WorkloadState` in GCS (`hibernaut/workloads/<namespace>__<key>/state.json`) with a `10m` default MultiKueue stockout failover timeout (`controller.defaultCrossClusterStockoutEvictAfter: "10m"`) and MultiKueue-only `LocalQueue` cooldown (`controller.multiKueueStockoutHold.enabled: true`, `45s` default, configurable up to `5m` for `3+`-worker fleets, never touching single-cluster Kueue queues).
- **Commit-Gated Storage Garbage Collection:** Rolling `N-1` GCS deletion after `N` commits, `Hibernaut` finalizer cleanup (`hibernaut.gke.io/gcs-cleanup`), fail-closed orphan sweeps, [`deploy/gcs-lifecycle.json`](./deploy/gcs-lifecycle.json) 30-day safety-net TTL rule, and sub-millisecond asynchronous node `tmpfs` unlinking prevent storage or host RAM leaks.

### Deployment Scope & Security Summary

> [!IMPORTANT]
> - **Tested Platform Baseline:** GKE Standard `1.37.1` (`UBUNTU_CONTAINERD` Linux `6.8` and `COS_CONTAINERD` Linux `6.18`, GKE-managed NVIDIA `R580+` drivers); GKE Standard `1.35`-`1.36` is architecturally compatible via Kubernetes feature gates. GKE Autopilot and CPU-only workloads (`nvidia.com/gpu == 0`) are not supported.
> - **Single-Trust-Domain Isolation:** Because the privileged node-local `hibernaut-agent` `DaemonSet` (`CAP_SYS_ADMIN` / `CRIU`, `hostPID: true`, read-only `/host/proc`) holds bucket-wide Cloud Storage `roles/storage.objectAdmin` permissions and the cluster's `manifest-hmac-key`, **compromising one GPU node compromises all snapshots in that cluster and bucket**. Deploy separate or mutually untrusted trust domains in **separate GKE clusters, separate GCS buckets, and separate HMAC Secrets** (`agent.nodeSelector` and [`hack/setup-tester-namespace.sh`](./hack/setup-tester-namespace.sh) isolate cooperative teams and protect non-Hibernaut neighbor GPU pools within one trust domain, not hostile tenants). Always configure GPU node pools and Node Auto-Provisioning (NAP) defaults with a dedicated minimal node IAM Service Account and `--workload-metadata=GKE_METADATA` (see [`SECURITY.md`](./SECURITY.md) and [`docs/security-model.md`](./docs/security-model.md)).
> - **Kubernetes `1.34+` Pod Security (`enforce-version: v1.33`):** Workload namespaces enforcing Pod Security Admission `baseline` must pin `pod-security.kubernetes.io/enforce-version: "v1.33"` so kubelet permits Hibernaut's loopback `127.0.0.1:18443/prestop` hook. Because Kubernetes `1.34` (`KEP-4940`) restricted probe/hook `host` fields (`kubelet` originates `httpGet`/`tcpSocket` probes from the node host network namespace), `enforce-version: "v1.33"` permits node-originated blind SSRF and `NetworkPolicy` egress bypass via probe `host` fields unless paired with an admission policy (see [`docs/security-model.md`](./docs/security-model.md)).
> - **Data Sensitivity & CMEK:** Checkpoints serialize full container process RAM, GPU VRAM, environment variables, in-memory Kubernetes ServiceAccount tokens, and writable container overlay files to GCS (with optional `/ephemeral-staging` boot-disk spillover). Configure Customer-Managed Encryption Keys (CMEK) on both your GCS bucket and GKE node boot disks when evaluating proprietary models or sensitive data (see [`docs/security-model.md` Section 5](./docs/security-model.md#5-data-handling-secrets-in-ramvram-spillover-cmek-retention--cost-drivers)).

---

## Documentation Map

| Guide | Purpose |
| :--- | :--- |
| **[Quickstart (`docs/quickstart.md`)](./docs/quickstart.md)** | End-to-end onboarding: GCP APIs, GKE Standard + Workload Identity setup, building the runtime image in your project (Cloud Build with SLSA provenance + SBOMs or local BuildKit), Kueue `v1beta2` / MultiKueue setup, and preemption verification |
| **[Configuration Reference (`docs/configuration.md`)](./docs/configuration.md)** | Complete reference for all `96` leaf Helm values in `values.yaml`, container image/registry settings, validated `controller.extraEnv` / `agent.extraEnv` runtime knobs, and workload-Pod `SNAPSHOT_RESTORE_*` vs `CUINTERPOSE_*` environment variables |
| **[Shared-Cluster Guide (`docs/shared-cluster.md`)](./docs/shared-cluster.md)** | Single-install rule (`hibernaut-system`), neighbor-safe `agent.nodeSelector` scoping (`ComputeClass` `nodeLabels` propagation), cooperative vs separate-cluster trust boundaries, and per-team namespace/quota isolation (`hack/setup-tester-namespace.sh`) |
| **[Support Matrix, Sizing & FAQ (`docs/known-issues.md`)](./docs/known-issues.md)** | Hardware/workload/storage support matrix, 9-SKU GCE Spot state-sizing envelopes (`~107 s` budget), `< 512 MiB` `/dev/shm` and `NCCL_NVLS_ENABLE=0` CUDA Graph guidance, known limitations, roadmap, and FAQ |
| **[Troubleshooting & Uninstall (`docs/troubleshooting-and-uninstall.md`)](./docs/troubleshooting-and-uninstall.md)** | Symptom / Cause / Fix diagnostic table (`StaleHibernautCRDSchema`, `CuInterposeVersionSkew`, Kueue `PodsReadyTimeout`, bypass reasons), safe Helm upgrades, `hack/collect-debug.sh` bundle collection, and ordered clean uninstall runbook |
| **[Security & Data Handling (`docs/security-model.md`)](./docs/security-model.md)** | Trust-domain blast radius, `hibernaut-agent` `10` `hostPath` mounts and host/cgroup mutations, capture/restore confinement, Docker build checks vs live GKE verification, CMEK + retention + cost drivers, `KEP-4940` SSRF residual, and break-glass steps |
| **[Architecture (`docs/architecture.md`)](./docs/architecture.md)** | Sibling lineage with GKE Labs `pod-migration`, control-plane vs node-agent split, admission modes, `PE_DIRECT_PROC_VM` + `CuInterpose` streaming pipeline, and `LiveTail` pre-staging |
| **[Benchmarks (`docs/benchmarks.md`)](./docs/benchmarks.md)** | `v0.1.1` 9-SKU checkpoint/restore and real GCE Spot preemption benchmarks, sub-phase breakdowns, `500`-step `CuInterpose` steady-state overhead A/B results, and multi-day organic GCE Spot soak validation |
| **[Security Policy (`SECURITY.md`)](./SECURITY.md)** & **[Third-Party Notices (`THIRD_PARTY_NOTICES.md`)](./THIRD_PARTY_NOTICES.md)** | Security vulnerability reporting (`https://g.co/vulnz` only), bug contact, and complete open-source license attributions (including upstream CRIU snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, post-`v4.2.1`) |

---

## Quickstart (`v0.1.1`)

Before installing on any GKE cluster, verify that Hibernaut is not already installed (`helm status gke-hibernaut -n hibernaut-system` and `kubectl get mutatingwebhookconfigurations,crd | grep hibernaut`). Never run `kubectl apply -f deploy/manifests/install.yaml` on top of a Helm-managed cluster. See **[`docs/quickstart.md`](./docs/quickstart.md)** for Enterprise Landing Zone notes, Spot Capacity Advisor IAM, Kueue/MultiKueue guardrails, and full preemption walkthroughs.

1. **Clone the repository (or extract the offline evaluation archive), enable required GCP APIs, bootstrap your GKE Standard cluster (so `${PROJECT_ID}.svc.id.goog` exists before binding Workload Identity IAM), create the regional GCS snapshot bucket, and configure Artifact Registry:**
   ```bash
   git clone https://github.com/gke-labs/hibernaut.git
   cd hibernaut
   # Or if onboarding from an offline source archive:
   # tar -xzf gke-hibernaut-v0.1.1-poc.tar.gz && cd gke-hibernaut-v0.1.1

   export PROJECT_ID="<YOUR_GCP_PROJECT_ID>"
   export REGION="us-central1"
   export CLUSTER_NAME="hibernaut-eval"
   export SNAPSHOT_BUCKET="<YOUR_REGIONAL_GCS_SNAPSHOT_BUCKET>"
   export NODE_SA_NAME="hibernaut-node-sa"
   export NODE_SA="${NODE_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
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

   gcloud iam service-accounts describe "${NODE_SA}" --project="${PROJECT_ID}" >/dev/null 2>&1 || \
     gcloud iam service-accounts create "${NODE_SA_NAME}" --project="${PROJECT_ID}"
   for NODE_ROLE in roles/logging.logWriter roles/monitoring.metricWriter roles/monitoring.viewer roles/stackdriver.resourceMetadata.writer roles/autoscaling.metricsWriter; do
     gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
       --project="${PROJECT_ID}" --member="serviceAccount:${NODE_SA}" --role="${NODE_ROLE}" --condition=None
   done

   # Skip `clusters create` if using an existing GKE Standard >= 1.36 cluster with `--workload-pool="${PROJECT_ID}.svc.id.goog"`.
   # Turnkey Hibernaut ComputeClasses use GKE `nodePoolAutoCreation` natively without `--enable-autoprovisioning`
   # (if you also enable cluster-level NAP via `--enable-autoprovisioning`, include `--max-accelerator=type=nvidia-l4,count=8`
   # or your target GPU SKU/count plus `--autoprovisioning-service-account="${NODE_SA}"`, otherwise NAP caps GPUs at 0):
   gcloud container clusters create "${CLUSTER_NAME}" \
     --project="${PROJECT_ID}" --region="${REGION}" --release-channel=rapid \
     --machine-type=e2-standard-4 --num-nodes=1 --service-account="${NODE_SA}" \
     --workload-pool="${PROJECT_ID}.svc.id.goog" --workload-metadata=GKE_METADATA \
     --enable-gvnic \
     --autoprovisioning-service-account="${NODE_SA}" --autoprovisioning-locations="${REGION}-a,${REGION}-b,${REGION}-c"
   gcloud container clusters get-credentials "${CLUSTER_NAME}" --project="${PROJECT_ID}" --region="${REGION}"

   gcloud storage buckets create "gs://${SNAPSHOT_BUCKET}" \
     --project="${PROJECT_ID}" --location="${REGION}" --uniform-bucket-level-access
   gcloud storage buckets update "gs://${SNAPSHOT_BUCKET}" --lifecycle-file=./deploy/gcs-lifecycle.json

   for KSA in hibernaut-controller-sa hibernaut-agent-sa; do
     gcloud storage buckets add-iam-policy-binding "gs://${SNAPSHOT_BUCKET}" \
       --member="principal://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/subject/ns/hibernaut-system/sa/${KSA}" \
       --role="roles/storage.objectAdmin"
   done

   gcloud artifacts repositories create "${AR_REPO}" \
     --project="${PROJECT_ID}" --repository-format=docker --location="${REGION}" \
     --description="GKE Hibernaut runtime repository"
   gcloud artifacts repositories add-iam-policy-binding "${AR_REPO}" \
     --project="${PROJECT_ID}" --location="${REGION}" \
     --member="serviceAccount:${NODE_SA}" --role="roles/artifactregistry.reader"
   ```

2. **Create a dedicated least-privilege Cloud Build Service Account and build `gke-hibernaut:v0.1.1` (Cloud Build or local Docker BuildKit):**
   - **Option 1 - Google Cloud Build (`cloudbuild.yaml`, recommended):** Defaults to `E2_HIGHCPU_32` (`timeout: 2400s`; pass `--machine-type=e2-highcpu-8` on brand-new GCP projects with a default `10`-vCPU Cloud Build quota), reads `SOURCE_COMMIT` automatically, emits **verified SLSA build provenance** (`options.requestedVerifyOption: VERIFIED`), and generates **SPDX and CycloneDX SBOMs** via `syft` (optional `_SBOM_GCS_URI` uploads `gke-hibernaut-v<VERSION>.spdx.json` and `gke-hibernaut-v<VERSION>.cdx.json` under `<_SBOM_GCS_URI>/<BUILD_ID>/`). The submitting caller needs `cloudbuild.builds.create` and `roles/iam.serviceAccountUser` (`iam.serviceAccounts.actAs`) on `BUILDER_SA` (plus `storage.buckets.get` on any custom `--gcs-log-dir` bucket):
     ```bash
     export BUILDER_SA="hibernaut-builder-sa@${PROJECT_ID}.iam.gserviceaccount.com"
     export CB_STAGE_BUCKET="${PROJECT_ID}_cloudbuild"

     gcloud iam service-accounts describe "${BUILDER_SA}" --project="${PROJECT_ID}" >/dev/null 2>&1 || \
       gcloud iam service-accounts create hibernaut-builder-sa --project="${PROJECT_ID}"
     gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
       --project="${PROJECT_ID}" --member="serviceAccount:${BUILDER_SA}" --role="roles/logging.logWriter" --condition=None
     gcloud artifacts repositories add-iam-policy-binding "${AR_REPO}" \
       --project="${PROJECT_ID}" --location="${REGION}" \
       --member="serviceAccount:${BUILDER_SA}" --role="roles/artifactregistry.writer"
     gcloud storage buckets describe "gs://${CB_STAGE_BUCKET}" >/dev/null 2>&1 || \
       gcloud storage buckets create "gs://${CB_STAGE_BUCKET}" \
         --project="${PROJECT_ID}" --location="${REGION}" --uniform-bucket-level-access
     gcloud storage buckets add-iam-policy-binding "gs://${CB_STAGE_BUCKET}" \
       --member="serviceAccount:${BUILDER_SA}" --role="roles/storage.objectViewer"
     gcloud storage buckets add-iam-policy-binding "gs://${CB_STAGE_BUCKET}" \
       --member="serviceAccount:${BUILDER_SA}" --role="roles/storage.objectCreator"

     # Add `--machine-type=e2-highcpu-8` on fresh GCP projects with a 10-vCPU Cloud Build quota:
     gcloud builds submit \
       --project="${PROJECT_ID}" \
       --config=cloudbuild.yaml \
       --gcs-source-staging-dir="gs://${CB_STAGE_BUCKET}/source" \
       --service-account="projects/${PROJECT_ID}/serviceAccounts/${BUILDER_SA}" \
       --substitutions="_IMAGE_REPO=${IMAGE_REPO},_SBOM_GCS_URI=gs://${CB_STAGE_BUCKET}/sbom/v0.1.1" \
       .
     ```
     *(SBOM Scope Note: `syft` scans the final `runtime` image's `ubuntu:24.04` `.deb` packages and compiled Go module metadata; source-built C and Rust components compiled in multi-stage builders - upstream CRIU snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, `CuInterpose` `Cargo.lock` Rust crates, and static C helpers - are documented in [`THIRD_PARTY_NOTICES.md`](./THIRD_PARTY_NOTICES.md) and `/legal/CRIU/`.)*
   - **Option 2 - Local Docker BuildKit (`linux/amd64`):**
     ```bash
     gcloud auth configure-docker "${REGION}-docker.pkg.dev"
     make docker-build IMAGE_REPO="${IMAGE_REPO}"
     docker push "${IMAGE_REPO}:v0.1.1"
     ```
   - **External Build Inputs:** Building from source requires internet egress to fetch digest-pinned builder/base images (`golang`, `ubuntu:24.04`, `gcc`, `rust`, and `nvcr.io/nvidia/cuda-dl-base` used strictly at compile time for CUDA C headers and driver link stubs), Go/Cargo/Ubuntu packages, and the SHA-256-verified GitHub archive for upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b` (post-`v4.2.1`, `v4.2.1-dev`). During unprivileged `docker build`, [`Dockerfile`](./Dockerfile) and [`hack/test-criu-confinement.sh`](./hack/test-criu-confinement.sh) verify ELF loader confinement, FD validation, `NETWORK_LOCK_SKIP` enforcement, `PATH` `tar`/`gzip` non-execution up to `setns`, and `nsrestore --extract-criu-tmpfs-fd` `setuid`/`setgid` stripping (see [`docs/security-model.md`](./docs/security-model.md) for post-`setns` live GKE kernel verification).

3. **Retrieve the immutable `@sha256:...` digest, verify SLSA provenance, and install into `hibernaut-system`:**
   ```bash
   export HIBERNAUT_DIGEST="$(gcloud artifacts docker images describe \
     "${IMAGE_REPO}:v0.1.1" \
     --format='value(image_summary.digest)')"

   # Optional (when built via Cloud Build): verify SLSA build provenance:
   gcloud artifacts docker images describe \
     "${IMAGE_REPO}@${HIBERNAUT_DIGEST}" --show-provenance

   cat <<EOF > my-values.yaml
   image:
     repository: "${IMAGE_REPO}"
     tag: "v0.1.1"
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

### Safe Helm Upgrade Recipe

- **Always apply `crds/hibernauts.yaml` BEFORE `helm upgrade`:** Helm 3 does not upgrade CRDs in `crds/` automatically. If `helm upgrade` runs against an older CRD schema, `kube-apiserver` drops newly added status fields and `hibernaut-controller` emits **`Warning StaleHibernautCRDSchema`** with the required `kubectl apply` command.
- **One-time `CuInterposeVersionSkew` cold restart when upgrades change `CuInterpose`:** Upgrading across releases that modify `libcuinterpose.so` / `libcuinterpose_core.so` (for example `v0.1.0 -> v0.1.1`, rolling back `v0.1.1 -> v0.1.0`, or running mixed digests across MultiKueue worker clusters) allows already-running GPU Pods to keep training uninterrupted across `helm upgrade`, emits `Warning CuInterposeVersionSkew`, and triggers a fast (`< 0.5 s` `4 KiB` preflight, `0` chunk downloads) one-time `ColdRestartFallback` on their next preemption before warm-restoring on all subsequent hops. Upgrade all MultiKueue worker clusters together before cross-cluster failover.
- **Do NOT use `--reuse-values`:** `--reuse-values` pins the previous release's `image.tag` and `image.digest`, silently keeping old containers running, and Helm requires both `image.repository` and `image.digest` (`sha256:<64-hex>`) by default (`image.allowTagOnly: false`). Update `image.repository`, `image.tag`, and `image.digest` in `my-values.yaml` (or pass all three `--set` flags with `--reset-then-reuse-values`) and run:
  ```bash
  kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
  helm upgrade gke-hibernaut ./deploy/charts/gke-hibernaut -n hibernaut-system -f my-values.yaml
  kubectl get pods -n hibernaut-system -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.containerStatuses[0].imageID}{"\n"}{end}'
  ```

---

## Enabling Hibernaut on a Workload (Labels vs Annotations)

- **Required Pod Label:** `hibernaut.gke.io/enabled: "true"` **must** be placed under `template.metadata.labels` so the `MutatingWebhookConfiguration` `objectSelector` routes the Pod to Hibernaut.
- **Optional Workload Annotations:** `hibernaut.gke.io/fallback-policy`, `hibernaut.gke.io/stockout-evict-after` (single-cluster Kueue or MultiKueue workloads; `LocalQueue` `stopPolicy=Hold` fires strictly on MultiKueue / `cross-cluster` workloads, and plain non-Kueue `Job`s emit `Warning StockoutAnnotationIgnored`), `hibernaut.gke.io/independent-tasks` (`Indexed` `Job` and `JobSet` sweeps only), `hibernaut.gke.io/allow-statefulset`, `hibernaut.gke.io/workload-key`, and `hibernaut.gke.io/cross-cluster` (see [`docs/configuration.md` Section 5](./docs/configuration.md#5-workload-pod-labels--annotations-reference)).

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: pytorch-ddp-spot
spec:
  podReplacementPolicy: Failed
  backoffLimit: 6
  activeDeadlineSeconds: 3600
  ttlSecondsAfterFinished: 600
  template:
    metadata:
      labels:
        hibernaut.gke.io/enabled: "true"
      annotations:
        # Optional: "ColdRestart" (default) or "Fail"
        hibernaut.gke.io/fallback-policy: "ColdRestart"
        # Optional annotations when applicable:
        # hibernaut.gke.io/cross-cluster: "true"          # MultiKueue / cross-cluster Kueue workloads only
        # hibernaut.gke.io/stockout-evict-after: "10m"    # Kueue workloads only (MultiKueue Hold fires only on MultiKueue / cross-cluster)
        # hibernaut.gke.io/independent-tasks: "true"      # Independent single-node Indexed Job / JobSet arrays/sweeps with parallelism > 1
        # hibernaut.gke.io/allow-statefulset: "true"      # Experimental StatefulSet opt-in
        # hibernaut.gke.io/workload-key: "custom-logical-key"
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

## 9-SKU Benchmark Summary (`v0.1.1`)

- **Verification Scope:** All `18` profiles (`54/54` multi-hop warm-restore cycles across all `9/9` GKE Standard multi-GPU Spot machine types, `0` GPU/CPU bit errors, `0` NVIDIA Xid errors) plus **`9/9` real GCE Spot `simulate-maintenance-event --with-extended-notifications=False` checkpoint saves (`<= 107 s`)** were executed on `v0.1.1`, accelerating pure GPU `DtoH` by **`1.36x - 2.64x`** vs `v0.1.0` (see [`docs/benchmarks.md` Section 2](./docs/benchmarks.md#2-9-sku-checkpoint--restore-benchmarks-v011)).
- **Restore Latency Definition:** `Post-Start Restore` (`Hibernaut.status.lastRestoreDuration`) measures remaining GCS chunk download after the replacement container starts plus `Local Exec` (`Prepare + Mount + CRIU + CUDA + CuInterpose`), excluding `LiveTail` chunks already pre-staged while the container was initializing (`57.8 GiB` to `284.7 GiB` on 2-node pools; `0.0 GiB` on 1-node pools). Full `VRAM+RAM-Max` (`79% MemTotal`) stress profiles, non-prestaged `Cold Est` numbers, and sub-phase breakdowns are in [`docs/benchmarks.md`](./docs/benchmarks.md).

| Machine Type (`GPUs`, Pool) | `VRAM-Max` (`GiB`) | Real GCE Spot Save (`<= 107 s`) | Warm Cycle Save (`GPU DtoH`) | Post-Start Restore (`Local Exec`) | GCE Spot Safe Operating Envelope (`~107 s` Budget) |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `g2-standard-96` (`8x L4`, `1-node`) | `169.31` | **`28.38 s`** | `29.03 s` (`9.93 s`) | `36.05 s` (`10.81 s`) | Full VRAM + `~150+ GiB` RAM (`297.3 GiB` `VRAM+RAM-Max` = `47.40 s`) |
| `g4-standard-384` (`8x RTX PRO 6000`, `2-node`) | `665.00` | **`62.31 s`** | `61.22 s` (`5.92 s`) | `71.74 s` (`9.73 s`) | Full VRAM + `~475+ GiB` RAM (`1,119.0 GiB` `VRAM+RAM-Max` = `98.10 s`) |
| `a2-highgpu-8g` (`8x A100 40GB`, `2-node`) | `292.27` | **`63.02 s`** | `60.10 s` (`16.16 s`) | `68.85 s` (`17.54 s`) | Full VRAM + `~250 GiB` RAM (`528.3 GiB` `VRAM+RAM-Max` = `106.17 s`) |
| `a2-megagpu-16g` (`16x A100 40GB`, `2n` / `1n`) | `582.36` | **`96.60 s`** | `89.98 s` (`34.90 s`) | `144.96 s` (`43.61 s`) | Full VRAM + `<= 150 GiB` RAM on Spot (`1,054.4 GiB` eviction-only) |
| `a2-ultragpu-8g` (`8x A100 80GB`, `1-node`) | `558.31` | **`93.47 s`** | `80.79 s` (`37.10 s`) | `117.65 s` (`22.24 s`) | `Experimental`: Full VRAM + `<= 200 GiB` RAM on Spot (`1,056.3 GiB` eviction-only) |
| `a3-highgpu-8g` (`8x H100 80GB`, `2-node`) | `564.74` | **`47.81 s`** | `47.01 s` (`15.78 s`) | `61.32 s` (`17.32 s`) | Full VRAM + `<= 650 GiB` RAM (`~1.2 TiB`); `1.42 TiB` GCS-upload-bound (`N-1` rollback) |
| `a3-megagpu-8g` (`8x H100 Mega 80GB`, `2-node`) | `562.74` | **`44.05 s`** | `46.30 s` (`15.72 s`) | `71.12 s` (`16.60 s`) | Full VRAM + `<= 650 GiB` RAM (`~1.2 TiB`); `1.42 TiB` GCS-upload-bound (`N-1` rollback) |
| `a3-ultragpu-8g` (`8x H200 141GB`, `2-node`) | `969.73` | **`66.33 s`** | `67.19 s` (`21.15 s`) | `91.35 s` (`21.86 s`) | Full VRAM + `<= 450 GiB` RAM on Spot (`2.24 TiB` eviction-only) |
| `a4-highgpu-8g` (`8x B200 180GB`, `1-node`) | `1,232.58` | **`84.80 s`** | `85.83 s` (`26.82 s`) | `94.37 s` (`28.15 s`) | Full VRAM + `<= 250 GiB` RAM on Spot (`3.01 TiB` eviction-only) |

See [`docs/benchmarks.md`](./docs/benchmarks.md) for full `VRAM+RAM-Max` and sub-phase breakdowns plus multi-day organic GCE Spot soak results, including the `48.02 h` `v0.1.0` `Gemma 2` (`2B`/`9B`/`27B` `FSDP`/`DDP`) soak and the `48.11 h` `v0.1.1` high-churn multi-GPU `FSDP` `Gemma 2` organic Spot soak across `52` Spot GPUs / `7` machine types / `6` accelerator families (`19/19` organic Spot preemptions saved cleanly, `16/16` homogeneous warm restores including `8` consecutive `8x A100` NVLink hops and trans-Pacific `MultiKueue` failover, `0` unexpected homogeneous cold restarts, `0` tensor corruptions, and `0` daemon memory/FD leaks).

---

## Supported Configuration & Hardware Matrix (`v0.1.1`)

- **Supported Workload Orchestration Modes:**
  - **Direct Kubernetes Workloads (`Supported`):** Single-node GPU `batch/v1` `Job` ([`examples/workloads/pytorch-spot-1gpu-job.yaml`](./examples/workloads/pytorch-spot-1gpu-job.yaml), [`examples/workloads/pytorch-spot-job.yaml`](./examples/workloads/pytorch-spot-job.yaml)), `JobSet` ([`examples/workloads/jobset-spot.yaml`](./examples/workloads/jobset-spot.yaml)), and single-Pod Kubeflow v1 `PyTorchJob` ([`examples/workloads/pytorchjob-spot.yaml`](./examples/workloads/pytorchjob-spot.yaml), `1..8` GPUs on 1 VM; `Job` and `JobSet` support `1..8` GPUs plus `16` GPUs on `a2-megagpu-16g`). Includes `Distroless` (`glibc >= 2.35`) GPU containers, `Alpine` (`musl`, non-`CuInterpose`) containers, `securityContext.readOnlyRootFilesystem: true` GPU Pods, Pod-local `emptyDir` mounts (`medium: Memory`, nested under PVCs, directory `subPath`, and `/var/run -> /run` symlinks), and SysV IPC objects + IPC-namespace sysctls (active `mq_open` POSIX message queue descriptors/messages are unsupported by upstream Linux / CRIU). **Kubeflow Trainer v2 `TrainJob` (`trainer.kubeflow.org/v1alpha1`) is `Planned (v0.1.2+)`**.
  - **Single-Cluster Kueue (`v1beta2` - `Supported`):** Single-cluster Kueue `Job`, `JobSet`, and single-Pod `PyTorchJob` workloads ([`examples/workloads/kueue-priority-preemption.yaml`](./examples/workloads/kueue-priority-preemption.yaml); enable `kubeflow.org/pytorchjob` in `kueue-manager-config` and set **`waitForPodsReady.timeout >= 30m`**) under both GCE Spot VM preemption and Kueue in-place `WorkloadPriorityClass` preemption (single-cluster `LocalQueue`s are never held by `multiKueueStockoutHold`).
  - **Multi-Cluster Kueue (`MultiKueue` - `Supported`):** Cross-cluster MultiKueue continuation (`Job`, `JobSet`, single-Pod `PyTorchJob`) using `controller.defaultCrossClusterStockoutEvictAfter: "10m"`, MultiKueue-only `controller.multiKueueStockoutHold.enabled: true` (`45s` default `LocalQueue` hold, configurable up to `5m`), shared `gcs.bucket`, regional `gcs.localBucket`, peer `gcs.allowedBuckets`, and shared `hibernaut-manifest-hmac` (align GKE node pool patch versions across MultiKueue worker clusters for cross-region warm restore).

| GKE Machine Family & Accelerator | Turnkey `ComputeClass` | Status | Verified `v0.1.1` GCE Spot Envelope & Notes |
| :--- | :--- | :---: | :--- |
| **`G2`: `NVIDIA L4`** (`g2-standard-*`, `1..8` GPUs) | `hibernaut-spot-l4` | `Supported` | `1g`, `4g`, `8g` verified on Spot (`8g`: `28.38 s` Real Spot `VRAM-Max` save, `47.40 s` `297 GiB` `VRAM+RAM-Max`; keep steady-state RAM `<= 24 GiB` if `1g` lands on `g2-standard-8`) |
| **`G4`: `NVIDIA RTX PRO 6000 Blackwell`** (`g4-standard-*`, `1..8` GPUs) | `hibernaut-spot-rtx-pro-6000` | `Supported` | `1g`, `2g`, `4g`, `8g` verified on Spot (`8g`: `62.31 s` Real Spot `665 GiB` `VRAM-Max` save, `98.10 s` `1,119 GiB` `VRAM+RAM-Max`) |
| **`A2 High`: `NVIDIA A100-40GB`** (`a2-highgpu-*`, `1..8` GPUs) | `hibernaut-spot-a100` | `Supported` | `1g`, `2g`, `8g` verified on Spot (`8g`: `63.02 s` Real Spot `292 GiB` `VRAM-Max` save, `106.17 s` `528 GiB` `VRAM+RAM-Max`) |
| **`A2 Mega`: `16x NVIDIA A100-40GB`** (`a2-megagpu-16g`, `16` GPUs) | `hibernaut-spot-a100-mega` | `Supported` | `16g` verified on Spot (`96.60 s` Real Spot `582 GiB` `VRAM-Max` save; keep host RAM `<= 150 GiB` on Spot; `1,054 GiB` eviction-only) |
| **`A2 Ultra`: `NVIDIA A100-80GB`** (`a2-ultragpu-*`, `1..8` GPUs) | `hibernaut-spot-a100-80gb` | `Experimental` | `1g` & `8g` (`NVSwitch`) verified on Spot with `agent.pauseNvmlCollectors=auto` (`93.47 s` Real Spot `558 GiB` `VRAM-Max` save, `0` Xids; keep host RAM `<= 200 GiB` on Spot; pin `a2-ultragpu-1g` for `1g` jobs) |
| **`A3 High`: `NVIDIA H100-80GB`** (`a3-highgpu-*`, `1..8` GPUs) | `hibernaut-spot-h100` | `Supported` | `1g` & `8g` verified on Spot (`8g`: `47.81 s` Real Spot `565 GiB` `VRAM-Max` save; keep host RAM `<= 650 GiB` / `~1.2 TiB` total on Spot; `1.42 TiB` upload-bound) |
| **`A3 Mega`: `8x NVIDIA H100-80GB Mega`** (`a3-megagpu-8g`, `8` GPUs) | `hibernaut-spot-h100-mega` | `Supported` | `8g` verified on Spot (`44.05 s` Real Spot `563 GiB` `VRAM-Max` save; keep host RAM `<= 650 GiB` / `~1.2 TiB` total on Spot; `1.42 TiB` upload-bound with verified `N-1` rollback) |
| **`A3 Ultra`: `8x NVIDIA H200-141GB`** (`a3-ultragpu-8g`, `8` GPUs) | `hibernaut-spot-h200` | `Supported` | `8g` verified on Spot (`66.33 s` Real Spot `970 GiB` `VRAM-Max` save; keep host RAM `<= 450 GiB` on Spot; `2.24 TiB` eviction-only) |
| **`A4 High`: `8x NVIDIA B200-180GB`** (`a4-highgpu-8g`, `8` GPUs) | `hibernaut-spot-b200` | `Supported` | `8g` verified on Spot (`84.80 s` Real Spot `1.20 TiB` `VRAM-Max` save; keep host RAM `<= 250 GiB` on Spot; `3.01 TiB` eviction-only) |
| **`N1`: `NVIDIA Tesla T4`** (`n1-standard-*`, `SM 7.5`) | N/A | `Not Supported` | `cuda-checkpoint` requires datacenter `SM >= 8.0`; `T4` triggers clean `IncompatibleAcceleratorFallback` (`ColdRestart`) |

- **Storage Support:**
  - **Live-Verified:** **Cloud Filestore CSI (`ReadWriteMany`, recommended: `~2-4 s` replacement `Pending`)**, **GCE Persistent Disk CSI (`ReadWriteOnce`, including single-file `subPath`; `48 s - 314 s` attach-detach `Pending` on Spot preemption, emitting `RWOPVCAttachDelayWarning`)** with confined pre-commit `syncfs(2)` durability, **read-only Cloud Storage FUSE CSI (`gcsfuse.csi.storage.gke.io`)** + native `gke-gcsfuse-sidecar` `initContainer` compatibility, and Pod-local writable `emptyDir`s.
  - **Planned (`v0.1.2+`):** **Google Cloud Managed Lustre (`lustre`)** and **writable `GCSFuse` open-write FD workloads** (Linux `syncfs(2)` only flushes local page cache on FUSE).
- **Experimental Capabilities:** Opted-in `apps/v1` `StatefulSet` (`hibernaut.gke.io/allow-statefulset: "true"`), plain `kube-scheduler` `PriorityClass` preemption, `hibernaut-spot-a100-80gb` (`a2-ultragpu-*`), DWS Flex-Start (`hibernaut-flex-start-*`), multi-hop `N >= 2` restores, independent single-node `Indexed` `Job` and `JobSet` task sweeps (`hibernaut.gke.io/independent-tasks: "true"`), opt-in `workers_async` page-server mode, and Intel AMX-capable CPU hosts (gated to `bf16` fallback via seccomp).
- **Not Supported in `v0.1.1` (Bypassed Fail-Open via `hibernaut.gke.io/bypassed: "true"`):** GKE Autopilot, CPU-only workloads, multi-pod distributed gang jobs (multi-node `RayJob`/`RayCluster`, multi-pod `LeaderWorkerSet`, multi-Pod `PyTorchJob`, `replicas > 1`, `NonIndexed` `independent-tasks` jobs), Slinky Slurm Operator (`NodeSet`) / `slurmd` Pods (`v0.2` roadmap), `workload.PodRequiresSecurityBypass` / reserved-mount Pods (`privileged`, `hostNetwork`/`hostPID`/`hostIPC`, `shareProcessNamespace`, `hostPath`, `/etc` / `/etc/ld.so.*` / `/var` / user `/tmp` mounts, elevated capabilities, `procMount: Unmasked`, `seccompProfile: Unconfined` or custom `Localhost`, active `ephemeralContainers`, `hostPort` `18443`/`2113`), operator-managed NVIDIA `gpu-operator` drivers, and bare/unverified Pods.
- **Operational Guardrails:**
  - **Capture & Restore Timeouts:** On Hibernaut `ComputeClass` or [`deploy/cluster/system-config.yaml`](./deploy/cluster/system-config.yaml) nodes (`120 s` kubelet shutdown grace, `5 s` critical-pod grace = `115 s` non-critical grace), the effective GCE Spot capture budget is `min(110 s, 115 s - 8 s) = 107 s` minus preemption detection lag (unconfigured `30 s / 15 s` manual pools adapt to `nonCrit - 2 s` and emit `KubeletShutdownGraceTooShort`). API/Kueue evictions use `min(300 s, terminationGracePeriodSeconds - 10 s)`, and warm-restore timeouts auto-scale from `300 s` up to `1800 s` with `>= 900 s` `startupProbe` extension.
  - Keep `/dev/shm` dense and **`< 512 MiB`** on Spot workloads (CRIU compresses `/dev/shm` via single-threaded `gzip` at `~8-21 MB/s`; use `emptyDir: {medium: Memory}` if overriding `/dev/shm`).
  - Set **`NCCL_NVLS_ENABLE=0`** when combining CUDA Graphs (`torch.cuda.CUDAGraph`) with multi-GPU NCCL on `H100`, `H200`, or `B200` shapes.
  - Set **`restartPolicy: Never`** whenever specifying `podReplacementPolicy: Failed` on `batch/v1` `Job`s.
  - Never set `LOCAL_WORLD_SIZE` or `NPROC_PER_NODE` below active GPU process count (`CuInterpose` discovers up to `64` active GPU peers automatically across `torchrun`, `mp.spawn`, and single-node `Ray`).
  - Align GKE node pool patch versions across MultiKueue worker clusters, raise `controller.multiKueueStockoutHold.holdDuration` up to `"5m"` on `3+`-worker fleets, and list verified GPU zones as separate single-zone `spec.priorities[]` entries in custom multi-zone `ComputeClass`es.
  - See **[`docs/known-issues.md` Section 6 (FAQ)](./docs/known-issues.md#6-frequently-asked-questions-faq)** for detailed answers.

---

## Repository Layout

| Path | Purpose |
| :--- | :--- |
| [`VERSION`](./VERSION) | Canonical Semantic Version (`0.1.1`) synchronized across Helm, Go binaries, and container builds |
| [`cmd/hibernaut-controller/`](./cmd/hibernaut-controller) | Kubernetes control plane: mutating webhook, `Hibernaut` CRD reconciler, HA leader election, Kueue/MultiKueue stockout advisor, and Spot Capacity Advisor |
| [`cmd/hibernaut-agent/`](./cmd/hibernaut-agent) | Node-local DaemonSet agent orchestrating GCE Spot maintenance polling, `preStop` checkpointing, warm restores, NVML collector pause guard, and `tmpfs` staging |
| [`pkg/`](./pkg) | Shared Go packages: [`gcsstore`](./pkg/gcsstore) (streaming GCS upload, LiveTail, CRIU page-server), [`workload`](./pkg/workload), [`internalauth`](./pkg/internalauth), [`events`](./pkg/events), [`metrics`](./pkg/metrics), [`buildinfo`](./pkg/buildinfo) |
| [`deploy/charts/gke-hibernaut/`](./deploy/charts/gke-hibernaut) | Official Helm chart (CRD, RBAC, ValidatingAdmissionPolicies, Controller, Webhook, Agent DaemonSet, Spot & optional DWS Flex-Start GPU `ComputeClass`es, optional GMP `PodMonitoring`) |
| [`deploy/manifests/`](./deploy/manifests) | Deterministically rendered reference manifests (`install.yaml`, `computeclasses.yaml`) |
| [`deploy/gcs-lifecycle.json`](./deploy/gcs-lifecycle.json) | Recommended 30-day GCS object lifecycle safety-net rule (`hibernaut/` prefix) |
| [`examples/`](./examples) | Ready-to-run `ComputeClass` Spot GPU manifests: `1-GPU` & `2-GPU` `Job`s, `JobSet`, Kubeflow `PyTorchJob`, Kueue `v1beta2` priority preemption, multi-GPU DDP benchmarks (`8x L4`, `8x H100`, `16x A100`), non-cooperative consistency stress job, and soak manifests |
| [`docs/`](./docs) | [Quickstart](./docs/quickstart.md), [Configuration Reference](./docs/configuration.md), [Shared Cluster](./docs/shared-cluster.md), [Support Matrix & FAQ](./docs/known-issues.md), [Troubleshooting & Uninstall](./docs/troubleshooting-and-uninstall.md), [Security & Data Handling](./docs/security-model.md), [Architecture](./docs/architecture.md), and [Benchmarks](./docs/benchmarks.md) |
| [`hack/`](./hack) | Operator, bundle, and verification scripts (`setup-tester-namespace.sh`, `collect-debug.sh`, `build-customer-bundle.sh`, `test-criu-confinement.sh`, `render-manifests.sh`, `set-version.sh`, `pin-image-digest.sh`, `verify-compliance.sh`) |
| [`test/live/`](./test/live) | Parameterized live smoke-test runner (`single_digest_gates.py`) and reference smoke-test drivers (`drivers/`) |
| [`third_party/`](./third_party) | Vendored upstream runtime substrate ([`ai-dynamo-snapshot`](./third_party/ai-dynamo-snapshot), Apache-2.0) and patch ([`criu/criu-gke-hibernaut.patch`](./third_party/criu/criu-gke-hibernaut.patch)) against upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b` (post-`v4.2.1`, `v4.2.1-dev`) |

---

## Building & Testing Locally

```bash
# Run Go race tests, go vet, cuinterpose-test (when cargo is installed), Helm lint, manifest drift, and compliance checks
GOTOOLCHAIN=auto make check

# Build static Linux binaries into ./bin/ (stamped with VERSION and GIT_COMMIT / SOURCE_COMMIT)
GOTOOLCHAIN=auto make build
./bin/hibernaut-controller --version

# Build the self-contained container image from source
make docker-build IMAGE_REPO="us-central1-docker.pkg.dev/${PROJECT_ID}/gke-hibernaut/gke-hibernaut"
```

---

## License, Google Cloud Usage & Security Reporting

- **Open-Source License & Third-Party Notices:** Licensed under the [Apache License, Version 2.0](./LICENSE). See [`NOTICE`](./NOTICE) and [`THIRD_PARTY_NOTICES.md`](./THIRD_PARTY_NOTICES.md) for complete attributions covering NVIDIA `ai-dynamo-snapshot` (`Apache-2.0`), Go modules (`102` modules including `MPL-2.0` source disclosure for `github.com/cyphar/filepath-securejoin`), Rust crates (`70` crates), upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b` (post-`v4.2.1`, `v4.2.1-dev`, `GPL-2.0-only` separate-process execution + `snapshot_inet_remap.so` plugin + bundled `/legal/CRIU/` source/patch/build instructions), Ubuntu `24.04` runtime shared libraries/utilities, and NVIDIA CUDA Toolkit compile-time header/stub EULA pass-through notices.
- **Google Cloud Usage & Billing:** GKE Hibernaut itself is open-source software licensed under the Apache License, Version 2.0 (not a Google Cloud service offering). Your underlying use of Google Cloud services (such as Google Kubernetes Engine, Compute Engine, Cloud Storage, Artifact Registry, and Cloud Build) remains governed by your [Google Cloud Terms of Service](https://cloud.google.com/terms) and [Google Cloud Service Specific Terms](https://cloud.google.com/terms/service-terms) and incurs standard Google Cloud resource charges in your project.
- **Security Vulnerability Reward Program (OSS VRP):** Report suspected security vulnerabilities exclusively via <https://g.co/vulnz> (see [`SECURITY.md`](./SECURITY.md)). Eligible open-source security vulnerabilities in Google-owned GitHub repositories are covered under Google's [Open Source Software Vulnerability Reward Program](https://bughunters.google.com/open-source-security) (see [OSS VRP Rules](https://bughunters.google.com/about/rules/google-friends/4839783495565312/google-open-source-software-vulnerability-reward-program-rules)).
