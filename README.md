# GKE Hibernaut

**Zero-code, state-preserving GPU checkpoint/restore for preemptible AI training and batch GPU workloads on Google Kubernetes Engine (GKE).**

> **Disclaimer: This repository is a private evaluation prototype shared with selected customers for non-production-critical workloads. It is not an officially supported Google product and is not intended for production use. Send prototype bug reports and evaluation questions to Adam Galczynski (`adamgalczynski@google.com`, attaching sanitized [`hack/collect-debug.sh`](./hack/collect-debug.sh) bundles only, never raw snapshots, memory dumps, or credentials); use <https://g.co/vulnz> exclusively for security vulnerabilities.**

> **EXPERIMENTAL / EVALUATION PREVIEW (`v0.1.1`, `v1alpha1` API)**:
> - **Tested Platform Baseline**: `GKE Standard 1.37.1, UBUNTU_CONTAINERD Linux 6.8 and COS_CONTAINERD Linux 6.18, NVIDIA R580+ drivers; GKE 1.35-1.36 architecturally compatible via Kubernetes feature gates, live-gated on 1.37.1`.
> - **Trust-Domain Blast Radius & Cooperative Evaluation Scope**: GKE Hibernaut (`v0.1.1`, `hibernaut.gke.io/v1alpha1`) is scoped for **single-trust-domain GPU clusters and cooperative engineering teams** ([`hack/setup-tester-namespace.sh`](./hack/setup-tester-namespace.sh) provides per-team namespace isolation, RBAC omitting `pods/ephemeralcontainers` while keeping `Hibernaut` annotation patching fenced by `ValidatingAdmissionPolicy` `hibernaut-spec-guard`, Pod Security Admission `baseline` at `v1.33`, optional `--with-kueue` `LocalQueue` onboarding, GCS prefix/HMAC, and `ResourceQuota` isolation; `--email <user@domain>` is required). Note why Kubernetes `1.34` (`KEP-4940`) restricted probe/hook `host` fields: `kubelet` originates `httpGet` and `tcpSocket` probes from the **node host network namespace**, so pinning `pod-security.kubernetes.io/enforce-version: v1.33` permits node-originated blind SSRF and `NetworkPolicy` egress bypass for Pods in that namespace unless restricted by an admission policy. Because `hibernaut-agent` runs privileged (`CAP_SYS_ADMIN` / `CRIU`, `hostPID: true`, read-only `/host/proc`) and holds bucket-wide GCS `roles/storage.objectAdmin` plus the cluster-wide `manifest-hmac-key`, **compromising one GPU node compromises all snapshots in that cluster/bucket**: **separate or hostile trust domains MUST use separate GKE clusters, separate GCS buckets, and separate HMAC Secrets** (`agent.nodeSelector` + node taints within one cluster isolate cooperative teams and protect neighbor GPU pools, not hostile tenants), and GPU node pools / NAP defaults must use a dedicated minimal node Service Account with `GKE_METADATA` enabled (unprivileged `memfd` + `LD_AUDIT` preload delivery eliminating `/tmp/snapshot-cuda` follows in `v0.2.0`; see [`SECURITY.md`](./SECURITY.md) and [`docs/security-model.md`](./docs/security-model.md)). CPU-only workloads are not supported yet (`agent.gpuNodesOnly: true`).
> - **Data Sensitivity & CMEK**: Checkpoints serialize full process RAM, GPU VRAM, environment variables, in-memory KSA tokens, and writable container overlay files to GCS (with optional `/ephemeral-staging` boot-disk spillover). See the CMEK, retention, and cost guide in [`docs/security-model.md` Section 5](./docs/security-model.md#5-data-handling-secrets-in-ramvram-spillover-cmek-retention--cost-drivers).
> - **Customer PoC Entry Points**: Start with the **[Quickstart Guide](./docs/quickstart.md)**, **[Configuration Reference](./docs/configuration.md)**, **[Security & Data Handling](./docs/security-model.md)**, and **[Known Issues, Support Matrix & Customer PoC FAQ](./docs/known-issues.md)**.

## Documentation Map

| Guide | Audience & Purpose |
| :--- | :--- |
| **[Quickstart (`docs/quickstart.md`)](./docs/quickstart.md)** | End-to-end Customer PoC onboarding (building the self-contained runtime image in your GCP project via Cloud Build with SLSA provenance + SBOMs or local Docker BuildKit), GCS + Workload Identity IAM, Kueue `v1beta2` / MultiKueue setup, and preemption verification |
| **[Configuration Reference (`docs/configuration.md`)](./docs/configuration.md)** | Complete reference for all **`96` leaf Helm values** in `values.yaml`, Customer PoC Image & Registry Override Table, validated `controller.extraEnv` / `agent.extraEnv` runtime knobs, and workload-Pod `SNAPSHOT_RESTORE_*` vs `CUINTERPOSE_*` env vars |
| **[Shared-Cluster Guide (`docs/shared-cluster.md`)](./docs/shared-cluster.md)** | Single-install rule (`hibernaut-system`), neighbor-safe `agent.nodeSelector` scoping (`ComputeClass` `nodeLabels` propagation), cooperative vs separate-cluster trust boundaries, and per-team PSA `baseline` + namespace/quota isolation (`hack/setup-tester-namespace.sh`) |
| **[Known Issues, Matrix & PoC FAQ (`docs/known-issues.md`)](./docs/known-issues.md)** | Two-column Hardware Support & Benchmark Provenance Matrix, `< 512 MiB` `/dev/shm` and 9-SKU Spot budget sizing, `NCCL_NVLS_ENABLE=0` CUDA Graph guidance, and **Customer PoC FAQ** (`Distroless`/`Alpine`, `Ray`, `LWS`, `Kubeflow v2`, `torch.compile`/`CUDAGraph`, `RWO` vs `RWX`, `Autopilot`, uninstall) |
| **[Troubleshooting & Uninstall (`docs/troubleshooting-and-uninstall.md`)](./docs/troubleshooting-and-uninstall.md)** | Symptom / Cause / Fix diagnostic table (`StaleHibernautCRDSchema`, `CuInterposeVersionSkew`, Kueue `PodsReadyTimeout`, bypass reasons), safe Helm upgrade steps, `hack/collect-debug.sh` bundle collection, and ordered clean uninstall runbook |
| **[Security & Data Handling (`docs/security-model.md`)](./docs/security-model.md)** | Trust-domain blast radius, exact `hibernaut-agent` `10` `hostPath` mounts, host filesystem & crash-safe cgroup mutations, `v0.1.1` capture/restore confinement, Docker build-check vs live GKE gate scope, CMEK + retention + cost drivers, `KEP-4940` SSRF residual, and break-glass steps |
| **[Architecture (`docs/architecture.md`)](./docs/architecture.md)** | Sibling lineage with GKE Labs `pod-migration`, control-plane vs node-agent split, admission modes, `PE_DIRECT_PROC_VM` + `CuInterpose` streaming pipeline, and `LiveTail` pre-staging |
| **[Benchmarks (`docs/benchmarks.md`)](./docs/benchmarks.md)** | Historical progression, local restore vs non-prestaged download + local restore latency breakdown, 9-SKU simulated-eviction baseline, `500`-step `CuInterpose` steady-state A/B measurements, and multi-SKU Spot maintenance runs |
| **[Security Policy (`SECURITY.md`)](./SECURITY.md)** & **[Third-Party Notices (`THIRD_PARTY_NOTICES.md`)](./THIRD_PARTY_NOTICES.md)** | Security vulnerability reporting (`https://g.co/vulnz` only), prototype bug contact, and complete open-source license attributions (including upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, post-`v4.2.1`, `v4.2.1-dev`) |

---

## Overview

**GKE Hibernaut** hibernates single-node preemptible GPU workloads (`S1` Direct K8s `batch/v1` `Job`, `JobSet`, and single-Pod Kubeflow `PyTorchJob`, `S2` Single-Cluster Kueue, `S3` Multi-Cluster Kueue `MultiKueue`, and experimental opted-in `apps/v1` `StatefulSet`) before GCE Spot VM termination, Kueue priority preemption, or experimental DWS Flex-Start eviction, streams their live GPU VRAM and host process tree directly into Google Cloud Storage (GCS), and wakes them seamlessly onto replacement GPU capacity in the same zone, another zone, or another region with **zero application code changes** and **zero framework-level checkpoint loops**.

Hibernaut preserves in-memory optimizer momentum, CUDA context and device buffers, Python/C++ heap state, and open file offsets across VM preemptions, zonal Spot stockouts, Kueue shared-pool evictions, and experimental DWS Flex-Start evictions. **GKE Hibernaut is a complementary GPU-training sibling to GKE Labs `pod-migration` (`https://github.com/gke-labs/pod-migration`), sharing the pod-level evacuation and replacement model (using `CuInterpose` + `CRIU` rather than gVisor) with potential long-term convergence.**

### Key Capabilities

- **Zero Application Code Changes**: Opt in any supported single-node GPU training workload by adding a single Pod label (`hibernaut.gke.io/enabled: "true"`).
- **High-Throughput Streaming Engine (`CuInterpose` + `PE_DIRECT_PROC_VM`)**: Combines NVIDIA `cuda-checkpoint` + `CuInterpose` (preserving NVLink P2P performance with **no detectable steady-state throughput overhead in compute-bound single-GPU training loops (`500` steps)**: `-0.0544%` throughput delta on `NVIDIA L4` [`v0.1.0-rc.14`] and `-0.0475%` throughput delta on `NVIDIA RTX PRO 6000` [`v0.1.0-rc.16`; `-0.0983%` in `v0.1.1`, within single-run thermal noise], `4`-thread parallel `write_parallel` `DtoH` carrier staging in `256 MiB` stripes with `2 MiB` `MADV_POPULATE_WRITE` `tmpfs` sub-chunk pre-faulting and `pwrite64` fallback [`1.36x - 2.64x` faster pure GPU `DtoH` across all `9` GKE multi-GPU SKUs vs `v0.1.0`, including `2.41x - 2.64x` on `~563-565 GiB` `8x H100`, cutting `VRAM-Max` local capture from `~44 s` to `~21 s` while end-to-end save `~44-47 s` stays GCS-upload-bound; if an eviction-time capture fails, for example because staging `tmpfs` is full, the training process exits after returning a structured error and the replacement Pod resumes from the previous `N-1` committed snapshot, or cold-restarts per `fallback-policy` if none exists], and zero-config coordinator-driven peer discovery up to `64` local GPU processes across `torchrun`, `mp.spawn`, and single-node `Ray`) with a metadata-only CRIU `page-server` (`PE_DIRECT_PROC_VM`, built from upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, post-`v4.2.1`, `v4.2.1-dev`), concurrent `process_vm_readv` workers, and live sidecar GCS chunk tailing across auto-scaled HTTP/1.1 connection shards (`32` shards on `>= 1 TiB` RAM hosts; `16` shards below `1 TiB`).
  - **9/9-SKU GCE Spot VM `simulate-maintenance-event` verification & `8x H100` (`1.42 TiB` / `1,455 GiB`) upload-bound guidance**: Verified across **all `9/9` GKE Standard multi-GPU Spot machine families** on `v0.1.1` under real `gcloud compute instances simulate-maintenance-event` (`28.38 s` on `8x L4`, `62.31 s` on `8x RTX PRO 6000`, `63.02 s` on `8x A100-40GB`, `96.60 s` on `16x A100-40GB`, `93.47 s` on `8x A100-80GB`, `47.81 s` on `8x H100`, `44.05 s` on `8x H100 Mega`, `66.33 s` on `8x H200`, and `84.80 s` on `8x B200` `1.20 TiB` [`1,232.6 GiB`]). Full **`1.42 TiB` (`1,454.8 GiB` `VRAM+RAM-Max`) on `8x H100`** requires `>= 13.7 GiB/s` sustained regional GCS upload bandwidth: individual Spot runs commit inside `98-104 s <= 107 s` (`100.83 s` on `a3-highgpu-8g`, `101.77-103.42 s` on `a3-megagpu-8g`), whereas lower-bandwidth GCS cells extend total save to `112-121 s` (`112.14-112.95 s` mean in `v0.1.1`), cleanly aborting at `spotCaptureTimeoutSeconds=110` and rolling back to `N-1` (`3/3` real Spot `N-1` rollbacks verified with `0` corrupt manifests or bit errors). **Keep `8x H100` host RAM `<= 650 GiB` (`~1.2 TiB` total) for reliable GCE Spot preemption margin**, and treat `> 650 GiB` host RAM (`1.42 TiB`) as best-effort on Spot (or Kueue / API eviction-backed with `terminationGracePeriodSeconds >= 330`).
  - **Effective Capture & Restore Budgets + `< 512 MiB` Dense `/dev/shm` Guideline**: On Hibernaut `ComputeClass` or [`deploy/cluster/system-config.yaml`](./deploy/cluster/system-config.yaml) nodes (`120 s` kubelet total shutdown grace, `5 s` critical-pod grace = `115 s` non-critical grace), the effective **GCE Spot capture budget** is `min(110 s, 115 s - 8 s) = 107 s` **minus GCE preemption detection lag** (when non-critical kubelet grace `<= 30 s`, such as unconfigured default `30 s / 15 s` kubelet pools, budget adapts to `nonCrit - 2 s` [`<= 28 s`] and emits `KubeletShutdownGraceTooShort` + `hibernaut_kubelet_grace_insufficient=1`). Because CRIU `tmpfs` capture compresses `/dev/shm` via single-threaded `gzip` (`~8-21 MB/s`) inside GCE's `120 s` Spot preemption window, **keep `/dev/shm` dense and `< 512 MiB`** on Spot workloads. Kubernetes API Pod evictions and Kueue priority preemptions use `min(300 s, terminationGracePeriodSeconds - 10 s)`. Warm-restore timeouts auto-scale from `300 s` (`agent.restoreTimeoutSeconds: 300`) as `max(base, min(1800 s, 90 s + tmpfsGiB / 3.5 + spilledMiB / 100))` (`HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS` default `100 MiB/s`; `agent.restoreTimeoutStrict: true` disables scaling) with `>= 900 s` warm-restore `startupProbe` synthesis/extension.
- **Safe `ColdRestart` Fallback & Compatibility Gates**: Pre-restore hardware, CUDA driver, and container image compatibility verification (`GatePreflight` + `GateInspect`) ensures mismatches cleanly exec the original entrypoint from step 0 (`fallbackPolicy: ColdRestart`) with zero crash loops.
- **Kueue (`v1beta2`), MultiKueue, Plain `PriorityClass` & Experimental DWS Flex-Start Integration**:
  - Intercepts **Kueue priority preemptions** (`WorkloadPriorityClass` `Evicted` condition, GA-target `Supported` in `S2`), **plain `kube-scheduler` `PriorityClass` preemptions** (`Experimental / Preview`), and experimental **DWS Flex-Start** evictions to checkpoint workloads cleanly in-place without cordoning healthy GPU nodes, then warm-restores them when replacement capacity or quota arrives.
  - Persists HMAC-signed cross-cluster `WorkloadState` in GCS (`hibernaut/workloads/<namespace>__<key>/state.json`, alongside namespace-isolated snapshot chunks under `hibernaut/ns/<namespace>/`) and applies a `10m` default stockout eviction timeout (`controller.defaultCrossClusterStockoutEvictAfter: "10m"`, or explicit `hibernaut.gke.io/stockout-evict-after` on any `S2`/`S3` Kueue workload). Turnkey `LocalQueue` cooldown (`controller.multiKueueStockoutHold.enabled: true` by default, `holdDuration: "45s"` clamped `[5s, 5m]`; increase up to `"5m"` on `3+`-worker MultiKueue fleets) **fires strictly on MultiKueue (`kueue.x-k8s.io/multikueue-origin`) and `hibernaut.gke.io/cross-cluster: "true"` workloads** (never touching single-cluster `S2` Kueue queues), grants `update` (no `patch`; read-only `get/list/watch` when `enabled=false`) on `kueue.x-k8s.io/localqueues`, prevents `6s` same-cluster re-admission ping-pong across regions, and preserves any operator `Hold` or `HoldAndDrain` `stopPolicy` set prior to stockout (use separate `LocalQueue`s per GPU flavor and align GKE node pool patch versions across MultiKueue workers).
- **Commit-Gated Storage Garbage Collection**: Rolling $N-1$ GCS deletion, `Hibernaut` finalizer cleanup (`hibernaut.gke.io/gcs-cleanup`), per-bucket fail-closed orphan sweep, [`deploy/gcs-lifecycle.json`](./deploy/gcs-lifecycle.json) 30-day safety-net TTL rule, and sub-millisecond asynchronous node `tmpfs` unlinking prevent storage or host RAM leaks.

---

## Customer PoC Quickstart (`v0.1.1`)

Before installing on any GKE cluster, verify that Hibernaut is not already installed (`helm status gke-hibernaut -n hibernaut-system` and `kubectl get mutatingwebhookconfigurations,crd | grep hibernaut`; webhook: `hibernaut-webhook`, CRD: `hibernauts.hibernaut.gke.io`). Never run `kubectl apply -f deploy/manifests/install.yaml` on top of a Helm-managed cluster. See **[`docs/quickstart.md`](./docs/quickstart.md)** for full Enterprise Landing Zone notes, Spot Capacity Advisor IAM, Kueue/MultiKueue guardrails, and `1-GPU` / `2-GPU` preemption walkthroughs.

1. **Clone the repository (or extract the Customer PoC archive), enable required GCP APIs, bootstrap your GKE Standard cluster (so `${PROJECT_ID}.svc.id.goog` exists before binding Workload Identity IAM), create the regional GCS snapshot bucket, and configure Artifact Registry:**
   ```bash
   git clone https://github.com/gke-labs/hibernaut.git
   cd hibernaut
   # Or if onboarding from the offline archive:
   # tar -xzf gke-hibernaut-v0.1.1-poc.tar.gz && cd gke-hibernaut-v0.1.1

   export PROJECT_ID="<YOUR_GCP_PROJECT_ID>"
   export REGION="us-central1"
   export CLUSTER_NAME="hibernaut-poc"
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
   # (if you also enable cluster-level NAP via `--enable-autoprovisioning`, you MUST include `--max-accelerator=type=nvidia-l4,count=8`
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
   - **Using Google Cloud Build (`cloudbuild.yaml`, recommended):** Defaults to `E2_HIGHCPU_32` (`timeout: 2400s`; pass `--machine-type=e2-highcpu-8` on brand-new GCP projects with a default `10`-vCPU regional Cloud Build quota), reads `SOURCE_COMMIT` automatically, emits **verified SLSA build provenance** (`options.requestedVerifyOption: VERIFIED`), and generates **SPDX and CycloneDX SBOMs** via `syft` (optional `_SBOM_GCS_URI` uploads `gke-hibernaut-v<VERSION>.spdx.json` and `gke-hibernaut-v<VERSION>.cdx.json` under `<_SBOM_GCS_URI>/<BUILD_ID>/`; the submitting caller requires `cloudbuild.builds.create` and `roles/iam.serviceAccountUser` [`iam.serviceAccounts.actAs`] on `BUILDER_SA`, and if passing `--gcs-log-dir` instead of the default `CLOUD_LOGGING_ONLY` mode, `BUILDER_SA` also needs `storage.buckets.get` [for example `roles/storage.legacyBucketReader`] on that log bucket):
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
     *(Note on SBOM Scope: `syft` scans the final `runtime` image's `ubuntu:24.04` `.deb` packages and compiled Go module metadata; source-built C and Rust components compiled in builder stages [upstream CRIU snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, `CuInterpose` `Cargo.lock` Rust crates, and static C helpers] are documented in [`THIRD_PARTY_NOTICES.md`](./THIRD_PARTY_NOTICES.md) and `/legal/CRIU/`.)*
   - **Alternative - Using Local Docker BuildKit (`linux/amd64`):**
     ```bash
     gcloud auth configure-docker "${REGION}-docker.pkg.dev"
     make docker-build IMAGE_REPO="${IMAGE_REPO}"
     docker push "${IMAGE_REPO}:v0.1.1"
     ```
   - **External Upstream Build Inputs Fetched by `Dockerfile`:** Building from source requires internet egress to fetch digest-pinned upstream builder/base images (`golang`, `ubuntu:24.04`, `gcc`, `rust`, and `nvcr.io/nvidia/cuda-dl-base` used strictly at compile time for CUDA C headers/driver stubs), Go/Cargo/Ubuntu packages, and the SHA-256-verified GitHub archive for **upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b` (post-`v4.2.1`, `v4.2.1-dev`)** from `checkpoint-restore/criu`. During unprivileged `docker build`, [`Dockerfile`](./Dockerfile) and [`hack/test-criu-confinement.sh`](./hack/test-criu-confinement.sh) verify ELF static/loader `PT_INTERP` + `DT_RUNPATH` confinement, `HIBERNAUT_TMPFS_HELPER_FD` numeric/regular-file checks, `cr_plugin_init` / `LD_PRELOAD` ordering, `NETWORK_LOCK_SKIP` enforcement, `PATH` `tar`/`gzip` non-execution up to `setns`, and static `nsrestore --extract-criu-tmpfs-fd` `setuid`/`setgid` stripping (while post-`setns` mount-root confinement inside `StagingMntNS` and kernel `exec` `CapEff` tripwire non-execution are proved by live GKE single-digest gates).

3. **Retrieve the immutable `@sha256:...` digest, verify SLSA provenance, and install into `hibernaut-system`:**
   ```bash
   export HIBERNAUT_DIGEST="$(gcloud artifacts docker images describe \
     "${IMAGE_REPO}:v0.1.1" \
     --format='value(image_summary.digest)')"

   # Optional (when built via Cloud Build): verify SLSA build provenance
   # (the attestation records the gs://${CB_STAGE_BUCKET}/source/*.tgz source archive URI):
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

### Safe Helm Upgrade Recipe (`Apply CRD First`, `Pass image.repository & image.digest` & `Avoid --reuse-values`)

- **Always apply `crds/hibernauts.yaml` BEFORE `helm upgrade`:** Helm 3 does not upgrade CRDs in `crds/` automatically. If `helm upgrade` runs against an older CRD schema, `kube-apiserver` drops newly added status fields and `hibernaut-controller` emits a throttled **`Warning StaleHibernautCRDSchema`** `Event` instructing you to apply the CRD.
- **One-Time `CuInterposeVersionSkew` Cold Restart When Upgrades Change `CuInterpose`:** Upgrading across releases or release-candidate digests that update `libcuinterpose.so` / `libcuinterpose_core.so` (for example `v0.1.0 -> v0.1.1`, `v0.1.1-rc.1 -> v0.1.1-rc.2 -> v0.1.1-rc.3`, rolling back `v0.1.1 -> v0.1.0`, or running mixed versions across MultiKueue worker clusters) causes GPU pods already running at upgrade time to emit `Warning CuInterposeVersionSkew` and perform a fast (`< 0.5s` `4 KiB` preflight, `0` chunk downloads) one-time `ColdRestartFallback` on their next preemption before warm-restoring on all subsequent hops (upgrade all MultiKueue worker clusters together before cross-cluster failover).
- **Do NOT use `--reuse-values` when upgrading across Hibernaut versions:** `--reuse-values` pins the previous release's `image.tag` and `image.digest`, silently keeping old containers running, and Helm requires both `image.repository` and `image.digest` (`sha256:<64-hex>`) by default (`image.allowTagOnly: false`). If upgrading from `v0.1.0-rc.16` or earlier with custom `extraEnv`, move any newly reserved keys (`HIBERNAUT_CAPTURE_SPILLOVER_DIR`, `GOMEMLIMIT`, `GCS_CONCURRENCY`, `HIBERNAUT_REQUIRE_MANIFEST_HMAC`, `HIBERNAUT_CHUNK_SHA256`, `HIBERNAUT_USE_LOCAL_BUCKET`, `HIBERNAUT_ENABLE_POD_SLICE_CGROUP_STAGE`, `CRIU_LIBS_DIR`, `CUDA_CHECKPOINT_JOB_FILE`) to first-class Helm values (`agent.ephemeralStaging.mountPath`, `agent.goMemLimitMiB`, `gcs.uploadConcurrency`/`gcs.downloadConcurrency`). Update `image.repository`, `image.tag`, and `image.digest` in `my-values.yaml` (or pass all three `--set image.repository=... --set image.tag=v0.1.1 --set image.digest=sha256:...` with `--reset-then-reuse-values`) and run:
  ```bash
  kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
  helm upgrade gke-hibernaut ./deploy/charts/gke-hibernaut -n hibernaut-system -f my-values.yaml
  kubectl get pods -n hibernaut-system -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.containerStatuses[0].imageID}{"\n"}{end}'
  ```

---

## 9-SKU Benchmark Summary (`v0.1.1` Agent-Rooted Multi-Hop & Real GCE Spot Verification)

> **Methodology, Budget Qualification & Restore Latency Definition**:
> - **Provenance**: All 18 profiles (`54/54` warm-restore cycles across all `9/9` GKE Standard multi-GPU Spot machine types, `0` GPU/CPU bit errors, `0` Xid errors, `0` `/tmp/snapshot-binaries` container mounts) plus **`9/9` Real GCE Spot `simulate-maintenance-event` (`--with-extended-notifications=False`) checks** were executed live on the **`v0.1.1` agent-rooted runtime**, accelerating pure GPU `CuInterpose` `DtoH` by **`1.36x - 2.64x`** across every SKU vs `v0.1.0` (earlier `v0.1.0-alpha.9` and `v0.1.0-rc.1` baselines are preserved in [`docs/benchmarks.md`](./docs/benchmarks.md)).
> - **What `Post-Start Restore` (`lastRestoreDuration`) Measures vs. `Local Exec` & Non-Prestaged Download**: `Hibernaut.status.lastRestoreDuration` (and `hibernaut_restore_duration_seconds`, shown as `Post-Start Restore` below) measures **post-container-start restore latency** inside `restorePodOnce` (remaining GCS download after the replacement container starts + `Local Exec` [`Prepare + Mount + CRIU + CUDA + CuInterpose`]), **excluding** `LiveTail` / pre-staged GCS chunks already downloaded while the replacement Pod/container was initializing (`57.8 GiB` to `284.7 GiB` on 2-node pools; `0.0 GiB` on 1-node pools where `Post-Start Restore` equals the **full non-prestaged GCS download + local restore** time). Full sub-phase and historical multi-release tables are in [`docs/benchmarks.md` Section 15.9](./docs/benchmarks.md#159-v011-agent-rooted-9-sku-benchmark--real-gce-spot-verification).
> - **`VRAM-Max` (`9/9` SKUs within `107 s` under both Warm Cycles & Real GCE Spot Preemption)**: Mean `v0.1.1` warm save spans **`29.03 s` to `89.98 s`** (`3/3 <= 107 s` on every SKU) and Real GCE Spot `simulate-maintenance-event` save spans **`28.38 s` to `96.60 s`** across all 9 Spot GPU machine types.
> - **`VRAM+RAM-Max` at `~79% MemTotal` (`3/9` SKUs `3/3 <= 107 s`; `8x H100` `1.42 TiB` [`1,454.8 GiB`] upload-bound / best-effort on Spot)**: `g2-standard-96` (`47.40 s`), `g4-standard-384` (`98.10 s`, improved from `109.57 s` in `v0.1.0`), and `a2-highgpu-8g` (`106.17 s` even in a `5.2 GiB/s` regional GCS cell) fit `3/3 <= 107 s`. On `a3-highgpu-8g` and `a3-megagpu-8g` (`8x H100`, `1,454.8 GiB`), `VRAM-Max` (`~563-565 GiB`) saves in `44.05 - 47.81 s` (`> 59 s` Spot margin), whereas full `1,454.8 GiB` (`1.42 TiB` `VRAM+RAM-Max`) is GCS-upload-bound at `>= 13.7 GiB/s` (`98-104 s` in peak GCS cells, or `112.14-112.95 s` mean under regional GCS variance, rolling back `3/3` times cleanly to `N-1` under real GCE Spot `simulate-maintenance-event` with `0` bit errors): **keep `8x H100` host RAM `<= 650 GiB` (`~1.2 TiB` total) for reliable GCE Spot margin**, and treat `> 650 GiB` host RAM (`1.42 TiB`) as best-effort on Spot (or Kueue / API eviction-backed).
> - **Eviction-Only Multi-TiB Saves (`> 107 s`)**: Combined `79% MemTotal` footprints above `~107 s` (`142.87 s` to `204.23 s` on `a2-megagpu-16g`, `a2-ultragpu-8g`, `a3-ultragpu-8g`, and `a4-highgpu-8g`) require elevated `terminationGracePeriodSeconds` (for example `>= 330`) and **apply ONLY to Kubernetes API / Kueue evictions, never to real `120 s` GCE Spot VM preemption**.

| Machine Type (`GPUs`) | `VRAM-Max` (`GiB`) | `v0.1.1` `VRAM-Max` Save (`DtoH` \| `Real Spot`) / Post-Start Restore (`Local Exec` \| `Cold Est`) | `VRAM+RAM-Max` (`GiB`) | `v0.1.1` `VRAM+RAM-Max` Save (`DtoH`) / Post-Start Restore (`Local Exec` \| `Cold Est`) | `~107 s` GCE Spot Budget Fit |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `g2-standard-96` (`8x L4`, 1-node) | `169.31` | `29.03 s` (`9.93 s` \| `28.38 s`) / `36.05 s` (`10.81 s` \| `36.05 s`) | `297.31` | `47.40 s` (`10.18 s`) / `67.39 s` (`21.22 s` \| `67.39 s`) | Both profiles `3/3 <= 107 s` |
| `g4-standard-384` (`8x RTX PRO 6000`, 2-node) | `665.00` | `61.22 s` (`5.92 s` \| `62.31 s`) / `71.74 s` (`9.73 s` \| `82.38 s`) | `1,119.00` | `98.10 s` (`5.95 s`) / `89.91 s` (`21.93 s` \| `100.88 s`) | Both profiles `3/3 <= 107 s` |
| `a2-highgpu-8g` (`8x A100 40GB`, 2-node) | `292.27` | `60.10 s` (`16.16 s` \| `63.02 s`) / `68.85 s` (`17.54 s` \| `79.01 s`) | `528.27` | `106.17 s` (`15.60 s`) / `131.35 s` (`35.75 s` \| `149.98 s`) | Both profiles `3/3 <= 107 s` |
| `a2-megagpu-16g` (`16x A100 40GB`) | `582.36` | `89.98 s` (`34.90 s` \| `96.60 s`) / `144.96 s` (`43.61 s` \| `164.16 s`) | `1,054.37` | `147.05 s` (`36.30 s`) / `249.80 s` (`64.78 s` \| `249.80 s`) | `VRAM-Max` `<= 107 s`; `VRAM+RAM-Max` eviction-only |
| `a2-ultragpu-8g` (`8x A100 80GB`, 1-node) | `558.31` | `80.79 s` (`37.10 s` \| `93.47 s`) / `117.65 s` (`22.24 s` \| `117.65 s`) | `1,056.32` | `142.87 s` (`35.10 s`) / `223.40 s` (`63.83 s` \| `223.40 s`) | `VRAM-Max` `<= 107 s` (`Preview`); `VRAM+RAM-Max` eviction-only |
| `a3-highgpu-8g` (`8x H100 80GB`, 2-node) | `564.74` | `47.01 s` (`15.78 s` \| `47.81 s`) / `61.32 s` (`17.32 s` \| `70.02 s`) | `1,454.76` | `112.14 s` (`15.72 s`) / `185.51 s` (`73.20 s` \| `207.15 s`) | `VRAM-Max` & `<= 650 GiB` RAM `<= 107 s`; `1.42 TiB` upload-bound (`N-1` rollback) |
| `a3-megagpu-8g` (`8x H100 Mega 80GB`, 2-node) | `562.74` | `46.30 s` (`15.72 s` \| `44.05 s`) / `71.12 s` (`16.60 s` \| `78.24 s`) | `1,454.76` | `112.95 s` (`15.29 s`) / `183.00 s` (`71.12 s` \| `196.67 s`) | `VRAM-Max` & `<= 650 GiB` RAM `<= 107 s`; `1.42 TiB` upload-bound (`N-1` rollback) |
| `a3-ultragpu-8g` (`8x H200 141GB`, 2-node) | `969.73` | `67.19 s` (`21.15 s` \| `66.33 s`) / `91.35 s` (`21.86 s` \| `99.65 s`) | `2,295.75` | `149.09 s` (`21.20 s`) / `227.07 s` (`101.29 s` \| `242.20 s`) | `VRAM-Max` `<= 107 s`; `VRAM+RAM-Max` eviction-only |
| `a4-highgpu-8g` (`8x B200 180GB`, 1-node) | `1,232.58` | `85.83 s` (`26.82 s` \| `84.80 s`) / `94.37 s` (`28.15 s` \| `94.37 s`) | `3,084.61` | `204.23 s` (`26.86 s`) / `299.17 s` (`139.28 s` \| `299.17 s`) | `VRAM-Max` `<= 107 s`; `VRAM+RAM-Max` eviction-only |

See [`docs/benchmarks.md`](./docs/benchmarks.md) and [`docs/known-issues.md`](./docs/known-issues.md) for sub-phase breakdowns, 1-node vs 2-node pool disclosures, the **`26.75h` `v0.1.0-rc.8` organic GCE Spot soak (`5/5` = `100%` warm-restores across homogeneous `g2`/`L4` migrations; `3/8` cross-GPU-family `ColdRestartFallback` onto `A100` prior to `ComputeClass` pinning)**, the **`48.02 h` `v0.1.0` `Gemma 2` (`2B` / `9B` / `27B` `FSDP` / `DDP`) organic GCE Spot soak (`6` `8-GPU` `S1`/`S2`/`S3` workloads submitted, `5` active, `0` false triggers, `1` organic `8-GPU` preemption + `49.41 s` save / `64.78 s` cross-zone warm restore on `g4-standard-384`, `0` corruptions)**, and the **`14.1 h+` `v0.1.1` high-churn multi-GPU `FSDP` `Gemma 2` organic Spot soak (`8/8` `4-GPU` & `8-GPU` `FSDP` workloads across `6` GPU SKUs with static VRAM `1.6x - 5.2x` single-GPU capacity, `4` real organic GCE Spot preemptions observed including `2`-hop `mp.spawn` `4x L4` `PyTorchJob`, `8x A100-40GB` `145.65 GiB` `FSDP` `81.67 s` save / `21.71 s` local restore, and `< 6s` cross-Pacific MultiKueue kernel/driver ABI preflight `ColdRestartFallback`, `0` unexpected homogeneous cold restarts)**.

---

## Supported Configuration & Two-Column Hardware Provenance Matrix (`v0.1.1`)

- **Tested Platform Baseline**: `GKE Standard 1.37.1, UBUNTU_CONTAINERD Linux 6.8 and COS_CONTAINERD Linux 6.18, NVIDIA R580+ drivers; GKE 1.35-1.36 architecturally compatible via Kubernetes feature gates, live-gated on 1.37.1`.
- **Workload Orchestration Tiers (`S1`, `S2`, `S3`)**:
  - **`S1` (Direct K8s Workloads - `Supported`)**: Single-node GPU `batch/v1` `Job` ([`examples/workloads/pytorch-spot-1gpu-job.yaml`](./examples/workloads/pytorch-spot-1gpu-job.yaml), [`examples/workloads/pytorch-spot-job.yaml`](./examples/workloads/pytorch-spot-job.yaml)), `JobSet` ([`examples/workloads/jobset-spot.yaml`](./examples/workloads/jobset-spot.yaml)), and single-Pod Kubeflow v1 `PyTorchJob` ([`examples/workloads/pytorchjob-spot.yaml`](./examples/workloads/pytorchjob-spot.yaml), `1..8` GPUs on 1 VM; `1..8` GPUs and `16` GPUs [`a2-megagpu-16g` on `batch/v1` `Job`/`JobSet`] live-verified on the `v0.1.1` agent-rooted runtime), including `Distroless` (`glibc >= 2.35`) GPU images, `Alpine` (`musl`, non-`CuInterpose`) images, `securityContext.readOnlyRootFilesystem: true` GPU pods, Pod-local `emptyDir` mounts (`medium: Memory`, nested under PVCs, directory `subPath`, and `/var/run/*` `-> /run/*` symlinks), and SysV IPC objects + `fs/mqueue/*` IPC-namespace sysctls (active `mq_open` POSIX message queue descriptors/messages are unsupported by upstream Linux / CRIU). **Kubeflow Trainer v2 `TrainJob` (`trainer.kubeflow.org/v1alpha1`) is `Planned / Not Yet Supported (v0.1.2+)`**.
  - **`S2` (Single-Cluster Kueue `v1beta2` - `Supported`)**: Single-cluster Kueue `Job`, `JobSet`, and single-Pod `PyTorchJob` workloads ([`examples/workloads/kueue-priority-preemption.yaml`](./examples/workloads/kueue-priority-preemption.yaml); enable `kubeflow.org/pytorchjob` in `kueue-manager-config` and set **`waitForPodsReady.timeout >= 30m`**) under both GCE Spot VM preemption and Kueue in-place `WorkloadPriorityClass` preemption (`LocalQueue`s are never held by `multiKueueStockoutHold` in `S2`).
  - **`S3` (Multi-Cluster Kueue `MultiKueue` - `Supported`)**: Cross-cluster MultiKueue continuation (`Job`, `JobSet`, single-Pod `PyTorchJob`) using `controller.defaultCrossClusterStockoutEvictAfter: "10m"`, default MultiKueue-only `controller.multiKueueStockoutHold.enabled: true` (`45s` `LocalQueue` hold, configurable up to `5m`), shared `gcs.bucket`, regional `gcs.localBucket`, peer `gcs.allowedBuckets`, and shared `hibernaut-manifest-hmac` (align GKE node pool patch versions across MultiKueue worker clusters for cross-region warm restore; live-verified by deterministic multi-hop and `10m` stockout failover gates `Gate 2B`, `Gate 2D`, and `Gate 3 C-1`, alongside the `48.02 h` `v0.1.0` and `14.1 h+` `v0.1.1` multi-tier `Gemma 2` organic Spot soaks).
- **Two-Column Hardware Support & Datacenter (`SM >= 8.0`) Benchmark Provenance Matrix**:
  - *Column A* records the **`v0.1.0-rc.1` simulated-eviction (`kubectl delete pod`) pre-agent-rooted 9-SKU baseline** (`54/54` multi-hop cycles, `0` bit errors) plus the `2026-11-04` pre-tag `simulate-maintenance-event` single runs.
  - *Column B* records **agent-rooted single-digest verification (`v0.1.0-rc.15` - `v0.1.1`)** across **all `9/9` GKE Standard multi-GPU Spot machine families** (`54/54` `v0.1.1` warm cycles across `18/18` profiles + `9/9` Real GCE Spot `simulate-maintenance-event --with-extended-notifications=False` checkpoint saves `<= 107 s`, `0` bit errors, `0` Xid errors).

| GKE Machine Family & Accelerator | Turnkey `ComputeClass` | Column A: `v0.1.0-rc.1` Pre-Agent-Rooted Simulated-Eviction Baseline & Pre-Tag Spot Runs | Column B: Agent-Rooted `v0.1.1` Multi-Hop & Real GCE Spot VM Verification (`simulate-maintenance-event` / `reset`) |
| :--- | :--- | :--- | :--- |
| **`G2`: `NVIDIA L4`** (`g2-standard-*`, `1..8` GPUs) | `hibernaut-spot-l4` | `8x L4` (`g2-standard-96`) `6/6` simulated-eviction cycles (`0` bit errors, `27.36 s` `VRAM-Max` save); `alpha.3` `162.49 GiB` in `30.03 s` save / `35.98 s` restore | **`1g`, `4g` & `8g` (`g2-standard-96`) live-verified on GCE Spot VMs** (`v0.1.1` `8g`: `169.3 GiB` `VRAM-Max` `29.03 s` save [`9.93 s` `DtoH`, `1.58x` speedup] / `36.05 s` restore, `297.3 GiB` `VRAM+RAM-Max` `47.40 s` / `67.39 s`, Real Spot save `28.38 s`; `4g` `mp.spawn` `PyTorchJob` `2` organic Spot preemptions `43.23 s`/`35.14 s` saves, `10.45 s`/`9.92 s` local restores; `16`-vCPU Pod limit check `27.57 s` save) |
| **`G4`: `NVIDIA RTX PRO 6000 Blackwell`** (`g4-standard-*`, `1..8` GPUs) | `hibernaut-spot-rtx-pro-6000` | `8x RTX PRO 6000` (`g4-standard-384`) `6/6` simulated-eviction cycles (`0` bit errors); `2026-11-04` `simulate-maintenance-event` `670.15 GiB` in `59.38 s` | **`1g`, `2g`, `4g` & `8g` (`g4-standard-384`) live-verified on GCE Spot VMs** (`v0.1.1` `8g`: `665.0 GiB` `VRAM-Max` `61.22 s` save [`5.92 s` `DtoH`, `2.43x` speedup] / `71.74 s` restore, `1,119.0 GiB` `VRAM+RAM-Max` `98.10 s` [`3/3 <= 107 s`] / `89.91 s`, Real Spot `62.31 s` save / `45.48 s` restore; `v0.1.0` `48.02 h` soak organic preemption `49.41 s` save / `64.78 s` cross-zone restore) |
| **`A2 High`: `NVIDIA A100-40GB`** (`a2-highgpu-*`, `1..8` GPUs) | `hibernaut-spot-a100` | `8x A100-40GB` (`a2-highgpu-8g`) `6/6` simulated-eviction cycles (`0` bit errors, `42.22 s` `VRAM-Max` save) | **`1g`, `2g` & `8g` (`a2-highgpu-8g`) live-verified on GCE Spot VMs** (`v0.1.1` `8g`: `292.3 GiB` `VRAM-Max` `60.10 s` save [`16.16 s` `DtoH`, `1.96x` speedup] / `68.85 s` restore, `528.3 GiB` `VRAM+RAM-Max` `106.17 s` [`3/3 <= 107 s`] / `131.35 s`, Real Spot `63.02 s` save / `58.59 s` restore, plus `v0.1.1` organic Spot preemption on `8x A100` `Gemma 2 9B` `FSDP` `81.67 s` save / `21.71 s` local restore) |
| **`A2 Mega`: `16x NVIDIA A100-40GB`** (`a2-megagpu-16g`, `16` GPUs) | `hibernaut-spot-a100-mega` | `16x A100-40GB` (`a2-megagpu-16g`) `6/6` simulated-eviction cycles (`0` bit errors, `602.62 GiB` in `83.58 s` save) | **`16g` (`a2-megagpu-16g`) live-verified on GCE Spot VMs** (`v0.1.1`: `582.4 GiB` `VRAM-Max` `89.98 s` save [`34.90 s` `DtoH`, `1.36x` speedup] / `144.96 s` restore, Real Spot `96.60 s` save [`+10.4 s` margin] / `142.86 s` restore; `1,054.4 GiB` `VRAM+RAM-Max` `147.05 s` eviction-only, `0` bit errors) |
| **`A2 Ultra`: `NVIDIA A100-80GB`** (`a2-ultragpu-*`, `1..8` GPUs, `Experimental / Preview`) | `hibernaut-spot-a100-80gb` | `8x A100-80GB` (`a2-ultragpu-8g` `NVSwitch`) `6/6` simulated-eviction cycles (`0` bit errors, `0` Xids, `568.23 GiB` in `73.73 s` save) + `40` NVML pause cycles | **`1g` & `8g` (`a2-ultragpu-8g` `NVSwitch`) live-verified on GCE Spot VMs** (`v0.1.1` `8g`: `558.3 GiB` `VRAM-Max` `80.79 s` save [`37.10 s` `DtoH`, `1.69x` speedup] / `117.65 s` restore, Real Spot `93.47 s` save [`+13.5 s` margin] / `110.19 s` restore with `agent.pauseNvmlCollectors=auto`, `0` Xids, `0` bit errors; `1,056.3 GiB` `VRAM+RAM-Max` `142.87 s` eviction-only) |
| **`A3 High`: `NVIDIA H100-80GB`** (`a3-highgpu-*`, `1..8` GPUs) | `hibernaut-spot-h100` | `8x H100` (`a3-highgpu-8g`) `6/6` simulated-eviction cycles (`0` bit errors); `2026-11-04` `simulate-maintenance-event` `1,448.48 GiB` in `100.83 s` (upload-bound; `<= 650 GiB` RAM recommended on Spot) | **`1g` & `8g` (`a3-highgpu-8g`) live-verified on GCE Spot VMs** (`v0.1.1` `8g`: `564.7 GiB` `VRAM-Max` `47.01 s` save [`15.78 s` `DtoH`, `2.64x` speedup] / `61.32 s` restore, Real Spot `47.81 s` save [`+59.2 s` margin] / `72.12 s` restore; `1,454.8 GiB` [`1.42 TiB`] `VRAM+RAM-Max` `112.14 s` upload-bound [`<= 650 GiB` RAM recommended on Spot]) |
| **`A3 Mega`: `8x NVIDIA H100-80GB Mega`** (`a3-megagpu-8g`, `8` GPUs) | `hibernaut-spot-h100-mega` | `8x H100 Mega` `6/6` simulated-eviction cycles (`0` bit errors, `41.55 s` `VRAM-Max` save); `alpha.3` `630.67 GiB` in `62.64 s` save / `60.54 s` restore | **`8g` (`a3-megagpu-8g`) live-verified on GCE Spot VMs** (`v0.1.1`: `562.7 GiB` `VRAM-Max` `46.30 s` save [`15.72 s` `DtoH`, `2.41x` speedup] / `71.12 s` restore, Real Spot `44.05 s` save [`+62.9 s` margin] / `79.67 s` restore; `1,454.8 GiB` [`1.42 TiB`] `VRAM+RAM-Max` `112.95 s` upload-bound with `3/3` clean Real Spot `N-1` rollbacks verified [`<= 650 GiB` RAM recommended]) |
| **`A3 Ultra`: `8x NVIDIA H200-141GB`** (`a3-ultragpu-8g`, `8` GPUs) | `hibernaut-spot-h200` | `8x H200` `6/6` simulated-eviction cycles (`0` bit errors, `980.07 GiB` in `63.38 s` save); `alpha.2` Spot `1.075 TiB` in `70.62 s` | **`8g` (`a3-ultragpu-8g`) live-verified on GCE Spot VMs** (`v0.1.1`: `969.7 GiB` `VRAM-Max` `67.19 s` save [`21.15 s` `DtoH`, `1.44x` speedup] / `91.35 s` restore, Real Spot `66.33 s` save [`+40.7 s` margin] / `87.81 s` cross-VM restore; `2,295.8 GiB` [`2.24 TiB`] `VRAM+RAM-Max` `149.09 s` eviction-only) |
| **`A4 High`: `8x NVIDIA B200-180GB`** (`a4-highgpu-8g`, `8` GPUs) | `hibernaut-spot-b200` | `8x B200` `6/6` simulated-eviction cycles (`0` bit errors, `1,241.22 GiB` `VRAM-Max` in `83.21 s` save; up to `3.01 TiB` eviction state) | **`8g` (`a4-highgpu-8g`) live-verified on GCE Spot VMs** (`v0.1.1`: `1,232.6 GiB` [`1.20 TiB`] `VRAM-Max` `85.83 s` save [`26.82 s` `DtoH`, `1.47x` speedup] / `94.37 s` restore, Real Spot `84.80 s` save [`+22.2 s` margin] committed `<= 107 s`; `3,084.6 GiB` [`3.01 TiB`] `VRAM+RAM-Max` `204.23 s` eviction-only) |
| **`N1`: `NVIDIA Tesla T4`** (`n1-standard-*`, Test-Only Cold-Restart Fallback Target) | N/A (Not a Supported Production GPU SKU) | Not supported for warm checkpoint/restore (`cuda-checkpoint` requires datacenter `SM >= 8.0`; `T4` is `Turing` `SM 7.5`) | **Used only as a test smoke node verifying `IncompatibleAcceleratorFallback`** (`ColdRestart`, `Job.status.failed == 0`, `0` `UnrecognizedAccelerator` warnings) |

- **Storage & Orchestration Evidence Tiers**:
  1. **Live-Verified CSI & Dataset Mounts**: **Cloud Filestore CSI (`ReadWriteMany`, recommended: `~2-4 s` replacement `Pending` latency)** and **GCE Persistent Disk CSI (`ReadWriteOnce`, including single-file `subPath` mounts; functional with `48 s - 314 s` Kubernetes attach-detach `Pending` latency on Spot VM preemption and automatic `RWOPVCAttachDelayWarning` Event)** are verified across both `simulate-maintenance-event` and immediate ungraceful `gcloud compute instances reset` with confined `O_PATH` `openat2` pre-commit `syncfs(2)` durability, alongside **read-only Cloud Storage FUSE CSI (`gcsfuse.csi.storage.gke.io`) dataset shard streaming** + native `gke-gcsfuse-sidecar` `initContainer` compatibility and Pod-local writable `emptyDir` (`rootfs-diff.tar`, including `medium: Memory`, nested PVC `emptyDir`s, directory `subPath` mounts, and `/var/run -> /run` symlinked `emptyDir`s).
  2. **Planned / Not Yet Supported (`v0.1.2+`)**: **Kubeflow Trainer v2 `TrainJob` (`trainer.kubeflow.org/v1alpha1`)**, **Google Cloud Managed Lustre (`lustre`)**, and **writable `GCSFuse` open-write FD workloads** (writable FUSE mounts require application `fsync`/`close` for remote object durability because Linux kernel `syncfs(2)` only flushes local page cache on FUSE).
- **Experimental / Preview Capabilities**:
  - Opted-in `apps/v1` `StatefulSet` (`hibernaut.gke.io/allow-statefulset: "true"`), plain `kube-scheduler` `PriorityClass` preemption, `hibernaut-spot-a100-80gb` (`a2-ultragpu-*`), DWS Flex-Start (`hibernaut-flex-start-*`), `Hop 2+` (`N >= 2`), independent single-node **`Indexed` `Job` and `JobSet`** task sweeps (`hibernaut.gke.io/independent-tasks: "true"`), opt-in `workers_async` page-server mode, and Intel AMX-capable CPU hosts (gated to `bf16` fallback via seccomp).
- **Not Supported in `v0.1.1` (Bypassed Fail-Open via `hibernaut.gke.io/bypassed: "true"` & `hibernaut_webhook_bypassed_total{reason}`)**:
  - **GKE Autopilot** (requires GKE Standard), **CPU-only workloads** (`nvidia.com/gpu == 0`), **multi-pod distributed gang jobs** (multi-node `RayJob`/`RayCluster`, multi-pod `LeaderWorkerSet`, multi-Pod `PyTorchJob`, `replicas > 1`, `NonIndexed` `independent-tasks` jobs), **Slinky Slurm Operator (`NodeSet`) & `slurmd` Pods** (`v0.2` roadmap), **`workload.PodRequiresSecurityBypass` / reserved-mount pods** (`privileged`, `hostNetwork`/`hostPID`/`hostIPC`, `shareProcessNamespace`, `hostPath`, `/etc` / `/etc/ld.so.*` / `/var` / user `/tmp` mounts, dangerous capabilities, `procMount: Unmasked`, `seccompProfile: Unconfined` or custom non-Hibernaut `seccompProfile: Localhost`, active `ephemeralContainers`, `hostPort` `18443`/`2113`), operator-managed NVIDIA `gpu-operator` drivers, and bare/unverified Pods.
- **Customer PoC Operational Guardrails**:
  - **`< 512 MiB` Dense `/dev/shm` Sizing**: Keep `/dev/shm` dense and `< 512 MiB` on Spot workloads (CRIU `tmpfs` capture compresses `/dev/shm` via single-threaded `gzip` at `~8-21 MB/s` within the `~107 s` GCE Spot capture budget).
  - **`CUDAGraph` + Multi-GPU P2P / IPC / NVLS Multicast (`NCCL_NVLS_ENABLE=0`)**: Private `CUDAGraph` allocations (including `>= 2 MiB` pre-graph carrier demotions) warm-restore cleanly, whereas CUDA Graphs combined with cross-GPU P2P, IPC, or NVLS multicast buffers (`cuMulticastCreate` / `cuMulticastBindMem`) fail closed to `ColdRestart`. Set **`NCCL_NVLS_ENABLE=0`** when using CUDA Graphs on multi-GPU `H100`/`H200`/`B200` shapes.
  - **Multi-Process Launchers (`torchrun`, `mp.spawn` & Single-Node `Ray` - Zero-Config Peer Discovery & Safety Floor up to `64` Ranks)**: `CuInterpose` automatically discovers the exact count of active carrier-bearing GPU processes (`active_peers`) on every checkpoint and restore pass (ignoring non-CUDA helper processes such as `raylet`, `gcs_server`, and CPU data-loader workers), so `torchrun`, `torch.multiprocessing.spawn` (`mp.spawn`), single-node `Ray` (`ray.init(num_gpus=N)` including fractional-GPU actors up to `64` processes), and custom multi-process launchers work out-of-the-box without setting `LOCAL_WORLD_SIZE` (never set `LOCAL_WORLD_SIZE` or `NPROC_PER_NODE` below active GPU process count; if set lower, `CuInterpose` logs a warning and clamps up to `active_peers`, while `CUINTERPOSE_SIDECAR_WINDOW_MIB` overrides bounce window size and `CUINTERPOSE_SIDECAR_WRITE_STRIPE_MIB` is clamped to `16..256 MiB`).
  - **`batch/v1` `podReplacementPolicy: Failed`**: Always set **`restartPolicy: Never`** (required by Kubernetes `batch/v1` API validation whenever `podReplacementPolicy: Failed` is specified).
  - **MultiKueue Node Patch Alignment, `3+` Worker `holdDuration` & Single-Zone `ComputeClass` Priorities**: Align GKE node pool patch versions (Linux kernel + NVIDIA driver ABI) across MultiKueue worker clusters so cross-region failovers warm-restore instead of triggering `< 6s` preflight `ColdRestartFallback`, raise `controller.multiKueueStockoutHold.holdDuration` up to `"5m"` on `3+`-worker fleets, and list verified GPU zones as separate single-zone `spec.priorities[]` entries in custom multi-zone `ComputeClass`es.
  - See **[`docs/known-issues.md` Section 7 (Customer PoC FAQ)](./docs/known-issues.md#7-customer-poc-frequently-asked-questions-faq)** for detailed answers.

---

## Enabling Hibernaut on a Workload (Labels vs Annotations)

- **Required Pod Label**: `hibernaut.gke.io/enabled: "true"` **must** be placed under `template.metadata.labels` so the Kubernetes `MutatingWebhookConfiguration` `objectSelector` routes the Pod to Hibernaut.
- **Optional Workload Settings (Recommended as Pod Annotations)**: `hibernaut.gke.io/fallback-policy`, `hibernaut.gke.io/stockout-evict-after` (**Kueue `S2`/`S3` workloads**; `LocalQueue` `stopPolicy=Hold` fires strictly on MultiKueue / `cross-cluster` workloads, and plain non-Kueue `Job`s emit `Warning StockoutAnnotationIgnored`), `hibernaut.gke.io/independent-tasks` (`Indexed` `Job` and `JobSet` sweeps only), `hibernaut.gke.io/allow-statefulset`, `hibernaut.gke.io/workload-key`, and `hibernaut.gke.io/cross-cluster` (see [`docs/configuration.md` Section 5](./docs/configuration.md#5-workload-pod-labels--annotations-reference)).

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
        # hibernaut.gke.io/stockout-evict-after: "10m"    # Kueue workloads only (MultiKueue Hold fires only on MultiKueue / cross-cluster; Warning StockoutAnnotationIgnored on plain Jobs)
        # hibernaut.gke.io/independent-tasks: "true"      # Independent single-node Indexed Job / JobSet arrays/sweeps with parallelism > 1
        # hibernaut.gke.io/allow-statefulset: "true"      # Experimental / Preview StatefulSet opt-in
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

## Repository Layout

| Path | Purpose |
| :--- | :--- |
| [`VERSION`](./VERSION) | Canonical Semantic Version (`0.1.1`) synchronized across Helm, Go binaries, and container builds |
| [`cmd/hibernaut-controller/`](./cmd/hibernaut-controller) | Kubernetes control plane: mutating webhook, `Hibernaut` CRD reconciler, HA leader election, Kueue/MultiKueue stockout advisor, and Spot Capacity Advisor |
| [`cmd/hibernaut-agent/`](./cmd/hibernaut-agent) | Node-local DaemonSet agent orchestrating GCE Spot maintenance polling, `preStop` checkpointing, warm restores, NVML collector pause guard, and `tmpfs` staging |
| [`pkg/`](./pkg) | Shared Hibernaut Go packages: [`gcsstore`](./pkg/gcsstore) (streaming GCS upload, LiveTail, CRIU page-server), [`workload`](./pkg/workload), [`internalauth`](./pkg/internalauth), [`events`](./pkg/events), [`metrics`](./pkg/metrics), [`buildinfo`](./pkg/buildinfo) |
| [`deploy/charts/gke-hibernaut/`](./deploy/charts/gke-hibernaut) | Official Helm chart (CRD, RBAC, ValidatingAdmissionPolicies, Controller, Webhook, Agent DaemonSet, Spot & optional DWS Flex-Start GPU `ComputeClass`es, optional GMP `PodMonitoring`) |
| [`deploy/manifests/`](./deploy/manifests) | Deterministically rendered reference manifests (`install.yaml`, `computeclasses.yaml`) |
| [`deploy/gcs-lifecycle.json`](./deploy/gcs-lifecycle.json) | Recommended 30-day GCS object lifecycle safety-net rule (`hibernaut/` prefix) |
| [`examples/`](./examples) | Ready-to-run `ComputeClass` Spot GPU manifests: `1-GPU` & `2-GPU` `Job`s (`pytorch-spot-1gpu-job.yaml`, `pytorch-spot-job.yaml`), `JobSet` (`jobset-spot.yaml`), Kubeflow `PyTorchJob` (`pytorchjob-spot.yaml`), Kueue `v1beta2` priority preemption (`kueue-priority-preemption.yaml`), multi-GPU DDP benchmarks (`8x L4`, `8x H100`, `16x A100`), non-cooperative consistency stress job, and soak manifests |
| [`docs/`](./docs) | [Quickstart](./docs/quickstart.md), [Configuration Reference](./docs/configuration.md), [Shared Cluster](./docs/shared-cluster.md), [Known Issues & PoC FAQ](./docs/known-issues.md), [Troubleshooting & Uninstall](./docs/troubleshooting-and-uninstall.md), [Security & Data Handling](./docs/security-model.md), [Architecture](./docs/architecture.md), and [Benchmarks](./docs/benchmarks.md) |
| [`hack/`](./hack) | Operator, customer-bundle, and CI scripts (`setup-tester-namespace.sh`, `collect-debug.sh`, `collect_debug_test.py`, `chart_template_test.py`, `build-customer-bundle.sh`, `test-criu-confinement.sh`, `upstream-ai-dynamo-manifest.json`, `render-manifests.sh`, `set-version.sh`, `pin-image-digest.sh`, `verify-compliance.sh`) |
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

## License, Terms of Service & Security Reporting

- **Open-Source License & Third-Party Notices:** Licensed under the [Apache License, Version 2.0](./LICENSE). See [`NOTICE`](./NOTICE) and [`THIRD_PARTY_NOTICES.md`](./THIRD_PARTY_NOTICES.md) for complete attributions covering NVIDIA `ai-dynamo-snapshot` (`Apache-2.0`), Go modules (`102` modules including `MPL-2.0` source disclosure for `github.com/cyphar/filepath-securejoin`), Rust crates (`70` crates), upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b` (post-`v4.2.1`, `v4.2.1-dev`, `GPL-2.0-only` separate-process execution + `snapshot_inet_remap.so` plugin + bundled `/legal/CRIU/` source/patch/build instructions), Ubuntu `24.04` runtime shared libraries/utilities, and NVIDIA CUDA Toolkit compile-time header/stub EULA pass-through notices.
- **Google Cloud Terms of Service:** Running GKE Hibernaut on Google Cloud services (including Google Kubernetes Engine, Compute Engine, Cloud Storage, Artifact Registry, and Cloud Build) is subject to the [Google Cloud Terms of Service](https://cloud.google.com/terms) and [Google Cloud Service Specific Terms](https://cloud.google.com/terms/service-terms) and incurs standard Google Cloud resource charges in your project.
- **Security Vulnerability Reward Program (OSS VRP):** Report suspected security vulnerabilities exclusively via <https://g.co/vulnz> (see [`SECURITY.md`](./SECURITY.md)). Eligible open-source security vulnerabilities in Google-owned GitHub repositories are covered under Google's [Open Source Software Vulnerability Reward Program](https://bughunters.google.com/open-source-security) (see [OSS VRP Rules](https://bughunters.google.com/about/rules/google-friends/4839783495565312/google-open-source-software-vulnerability-reward-program-rules)).
