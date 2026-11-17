# GKE Hibernaut

**Zero-code, state-preserving GPU checkpoint/restore for preemptible AI training and batch GPU workloads on Google Kubernetes Engine (GKE).**

> **Disclaimer: This repository is a private evaluation prototype shared with selected customers for non-production-critical workloads. It is not an officially supported Google product and is not intended for production use. Send prototype bug reports and evaluation questions to Adam Galczynski (`adamgalczynski@google.com`, attaching sanitized [`hack/collect-debug.sh`](./hack/collect-debug.sh) bundles only, never raw snapshots, memory dumps, or credentials); use <https://g.co/vulnz> exclusively for security vulnerabilities.**

> **EXPERIMENTAL / EVALUATION PREVIEW (`v0.1.0`, `v1alpha1` API)**:
> - **Tested Platform Baseline**: `GKE Standard 1.37.1, UBUNTU_CONTAINERD Linux 6.8 and COS_CONTAINERD Linux 6.18, NVIDIA R580+ drivers; GKE 1.35-1.36 architecturally compatible via Kubernetes feature gates, live-gated on 1.37.1`.
> - **Trust-Domain Blast Radius & Cooperative Evaluation Scope**: GKE Hibernaut (`v0.1.0`, `hibernaut.gke.io/v1alpha1`) is scoped for **single-trust-domain GPU clusters and cooperative engineering teams** ([`hack/setup-tester-namespace.sh`](./hack/setup-tester-namespace.sh) provides per-team namespace isolation, RBAC omitting `pods/ephemeralcontainers` while keeping `Hibernaut` annotation patching fenced by `ValidatingAdmissionPolicy` `hibernaut-spec-guard`, Pod Security Admission `baseline` at `v1.33`, optional `--with-kueue` `LocalQueue` onboarding, GCS prefix/HMAC, and `ResourceQuota` isolation; `--email <user@domain>` is required). Note why Kubernetes `1.34` (`KEP-4940`) restricted probe/hook `host` fields: `kubelet` originates `httpGet` and `tcpSocket` probes from the **node host network namespace**, so pinning `pod-security.kubernetes.io/enforce-version: v1.33` permits node-originated blind SSRF and `NetworkPolicy` egress bypass for Pods in that namespace unless restricted by an admission policy. Because `hibernaut-agent` runs privileged (`CAP_SYS_ADMIN` / `CRIU`, `hostPID: true`, read-only `/host/proc`) and holds bucket-wide GCS `roles/storage.objectAdmin` plus the cluster-wide `manifest-hmac-key`, **compromising one GPU node compromises all snapshots in that cluster/bucket**: **separate or hostile trust domains MUST use separate GKE clusters, separate GCS buckets, and separate HMAC Secrets** (`agent.nodeSelector` + node taints within one cluster isolate cooperative teams and protect neighbor GPU pools, not hostile tenants), and GPU node pools / NAP defaults must use a dedicated minimal node Service Account with `GKE_METADATA` enabled (unprivileged `memfd` + `LD_AUDIT` preload delivery eliminating `/tmp/snapshot-cuda` follows in `v0.2.0`; see [`SECURITY.md`](./SECURITY.md) and [`docs/security-model.md`](./docs/security-model.md)). CPU-only workloads are not supported yet (`agent.gpuNodesOnly: true`).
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
| **[Security & Data Handling (`docs/security-model.md`)](./docs/security-model.md)** | Trust-domain blast radius, exact `hibernaut-agent` `10` `hostPath` mounts, host filesystem & crash-safe cgroup mutations, `v0.1.0` capture/restore confinement, Docker build-check vs live GKE gate scope, CMEK + retention + cost drivers, `KEP-4940` SSRF residual, and break-glass steps |
| **[Architecture (`docs/architecture.md`)](./docs/architecture.md)** | Sibling lineage with GKE Labs `pod-migration`, control-plane vs node-agent split, admission modes, `PE_DIRECT_PROC_VM` + `CuInterpose` streaming pipeline, and `LiveTail` pre-staging |
| **[Benchmarks (`docs/benchmarks.md`)](./docs/benchmarks.md)** | Historical progression, local restore vs non-prestaged download + local restore latency breakdown, 9-SKU simulated-eviction baseline, `500`-step `CuInterpose` steady-state A/B measurements, and multi-SKU Spot maintenance runs |
| **[Security Policy (`SECURITY.md`)](./SECURITY.md)** & **[Third-Party Notices (`THIRD_PARTY_NOTICES.md`)](./THIRD_PARTY_NOTICES.md)** | Security vulnerability reporting (`https://g.co/vulnz` only), prototype bug contact, and complete open-source license attributions (including upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, post-`v4.2.1`, `v4.2.1-dev`) |

---

## Overview

**GKE Hibernaut** hibernates single-node preemptible GPU workloads (`S1` Direct K8s `batch/v1` `Job`, `JobSet`, and single-Pod Kubeflow `PyTorchJob`, `S2` Single-Cluster Kueue, `S3` Multi-Cluster Kueue `MultiKueue`, and experimental opted-in `apps/v1` `StatefulSet`) before GCE Spot VM termination, Kueue priority preemption, or experimental DWS Flex-Start eviction, streams their live GPU VRAM and host process tree directly into Google Cloud Storage (GCS), and wakes them seamlessly onto replacement GPU capacity in the same zone, another zone, or another region with **zero application code changes** and **zero framework-level checkpoint loops**.

Hibernaut preserves in-memory optimizer momentum, CUDA context and device buffers, Python/C++ heap state, and open file offsets across VM preemptions, zonal Spot stockouts, Kueue shared-pool evictions, and experimental DWS Flex-Start evictions. **GKE Hibernaut is a complementary GPU-training sibling to GKE Labs `pod-migration` (`https://github.com/gke-labs/pod-migration`), sharing the pod-level evacuation and replacement model (using `CuInterpose` + `CRIU` rather than gVisor) with potential long-term convergence.**

### Key Capabilities

- **Zero Application Code Changes**: Opt in any supported single-node GPU training workload by adding a single Pod label (`hibernaut.gke.io/enabled: "true"`).
- **High-Throughput Streaming Engine (`CuInterpose` + `PE_DIRECT_PROC_VM`)**: Combines NVIDIA `cuda-checkpoint` + `CuInterpose` (preserving NVLink P2P performance with **no detectable steady-state throughput overhead in compute-bound single-GPU training loops (`500` steps)**: `-0.0544%` throughput delta on `NVIDIA L4` [`v0.1.0-rc.14`] and `-0.0475%` throughput delta on `NVIDIA RTX PRO 6000` [`v0.1.0-rc.16`; `-0.1957%` in the `v0.1.0-rc.17` single-digest gate run, within single-run thermal noise]) with a metadata-only CRIU `page-server` (`PE_DIRECT_PROC_VM`, built from upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, post-`v4.2.1`, `v4.2.1-dev`), concurrent `process_vm_readv` workers, and live sidecar GCS chunk tailing across auto-scaled HTTP/1.1 connection shards (`32` shards on `>= 1 TiB` RAM hosts; `16` shards below `1 TiB`).
  - **GCE Spot VM `simulate-maintenance-event` single runs (`2026-11-04`, pre-tag build `04f2d3e0`)**: Checkpointed **`544.49 GiB` VRAM + `903.99 GiB` host RAM (`1,448.48 GiB` total) on `a3-highgpu-8g` (`8x H100`) in `100.83 s`** and **`670.15 GiB` on `g4-standard-384` (`8x RTX PRO 6000 Blackwell`) in `59.38 s`**.
  - **Effective Capture & Restore Budgets + `< 512 MiB` Dense `/dev/shm` Guideline**: On Hibernaut `ComputeClass` or [`deploy/cluster/system-config.yaml`](./deploy/cluster/system-config.yaml) nodes (`120 s` kubelet total shutdown grace, `5 s` critical-pod grace = `115 s` non-critical grace), the effective **GCE Spot capture budget** is `min(110 s, 115 s - 8 s) = 107 s` **minus GCE preemption detection lag** (when non-critical kubelet grace `<= 30 s`, such as unconfigured default `30 s / 15 s` kubelet pools, budget adapts to `nonCrit - 2 s` [`<= 28 s`] and emits `KubeletShutdownGraceTooShort` + `hibernaut_kubelet_grace_insufficient=1`). Because CRIU `tmpfs` capture compresses `/dev/shm` via single-threaded `gzip` (`~8-21 MB/s`) inside GCE's `120 s` Spot preemption window, **keep `/dev/shm` dense and `< 512 MiB`** on Spot workloads. Kubernetes API Pod evictions and Kueue priority preemptions use `min(300 s, terminationGracePeriodSeconds - 10 s)`. Warm-restore timeouts auto-scale from `300 s` (`agent.restoreTimeoutSeconds: 300`) as `max(base, min(1800 s, 90 s + tmpfsGiB / 3.5 + spilledMiB / 100))` (`HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS` default `100 MiB/s`; `agent.restoreTimeoutStrict: true` disables scaling) with `>= 900 s` warm-restore `startupProbe` synthesis/extension.
- **Safe `ColdRestart` Fallback & Compatibility Gates**: Pre-restore hardware, CUDA driver, and container image compatibility verification (`GatePreflight` + `GateInspect`) ensures mismatches cleanly exec the original entrypoint from step 0 (`fallbackPolicy: ColdRestart`) with zero crash loops.
- **Kueue (`v1beta2`), MultiKueue, Plain `PriorityClass` & Experimental DWS Flex-Start Integration**:
  - Intercepts **Kueue priority preemptions** (`WorkloadPriorityClass` `Evicted` condition, GA-target `Supported` in `S2`), **plain `kube-scheduler` `PriorityClass` preemptions** (`Experimental / Preview`), and experimental **DWS Flex-Start** evictions to checkpoint workloads cleanly in-place without cordoning healthy GPU nodes, then warm-restores them when replacement capacity or quota arrives.
  - Persists HMAC-signed cross-cluster `WorkloadState` in GCS and applies a `10m` default stockout eviction timeout (`controller.defaultCrossClusterStockoutEvictAfter: "10m"`, with opt-in `LocalQueue` cooldown `controller.multiKueueStockoutHold.enabled: false` / `holdDuration: "45s"` gating `localqueues` write RBAC and preserving any operator-set `HoldAndDrain` `stopPolicy`) strictly to **MultiKueue** (`kueue.x-k8s.io/multikueue-origin`) and `hibernaut.gke.io/cross-cluster: "true"` Kueue workloads for cross-region continuation when local Spot GPU capacity is exhausted.
- **Commit-Gated Storage Garbage Collection**: Rolling $N-1$ GCS deletion, `Hibernaut` finalizer cleanup (`hibernaut.gke.io/gcs-cleanup`), per-bucket fail-closed orphan sweep, [`deploy/gcs-lifecycle.json`](./deploy/gcs-lifecycle.json) 30-day safety-net TTL rule, and sub-millisecond asynchronous node `tmpfs` unlinking prevent storage or host RAM leaks.

---

## Customer PoC Quickstart (`v0.1.0`)

Before installing on any GKE cluster, verify that Hibernaut is not already installed (`helm status gke-hibernaut -n hibernaut-system` and `kubectl get mutatingwebhookconfigurations,crd | grep hibernaut`; webhook: `hibernaut-webhook`, CRD: `hibernauts.hibernaut.gke.io`). Never run `kubectl apply -f deploy/manifests/install.yaml` on top of a Helm-managed cluster. See **[`docs/quickstart.md`](./docs/quickstart.md)** for full Spot Capacity Advisor IAM, Kueue/MultiKueue setup, and preemption walkthroughs.

1. **Clone the repository (or extract the Customer PoC archive), enable required GCP APIs, create the regional GCS snapshot bucket + Workload Identity IAM, and configure Artifact Registry:**
   ```bash
   git clone https://github.com/gke-labs/hibernaut.git
   cd hibernaut
   # Or if onboarding from the offline archive:
   # tar -xzf gke-hibernaut-v0.1.0-poc.tar.gz && cd gke-hibernaut-v0.1.0

   export PROJECT_ID="<YOUR_GCP_PROJECT_ID>"
   export REGION="us-central1"
   export SNAPSHOT_BUCKET="<YOUR_REGIONAL_GCS_SNAPSHOT_BUCKET>"
   export NODE_SA="<YOUR_MINIMAL_GKE_NODE_SA_EMAIL>"
   export AR_REPO="gke-hibernaut"
   export IMAGE_REPO="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/gke-hibernaut"
   export PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')"

   gcloud services enable \
     iam.googleapis.com \
     artifactregistry.googleapis.com \
     cloudbuild.googleapis.com \
     containeranalysis.googleapis.com \
     --project="${PROJECT_ID}"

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

2. **Create a dedicated least-privilege Cloud Build Service Account and build `gke-hibernaut:v0.1.0` (Cloud Build or local Docker BuildKit):**
   - **Using Google Cloud Build (`cloudbuild.yaml`, recommended):** Runs on `E2_HIGHCPU_32` (`timeout: 2400s`), reads `SOURCE_COMMIT` automatically, emits **verified SLSA build provenance** (`options.requestedVerifyOption: VERIFIED`), and generates **SPDX and CycloneDX SBOMs** via `syft` (optional `_SBOM_GCS_URI` uploads `gke-hibernaut-<VERSION>.spdx.json` and `gke-hibernaut-<VERSION>.cdx.json` under `<_SBOM_GCS_URI>/<BUILD_ID>/`; the submitting caller requires `cloudbuild.builds.create` and `roles/iam.serviceAccountUser` [`iam.serviceAccounts.actAs`] on `BUILDER_SA`):
     ```bash
     export BUILDER_SA="hibernaut-builder-sa@${PROJECT_ID}.iam.gserviceaccount.com"
     export CB_STAGE_BUCKET="${PROJECT_ID}_cloudbuild"

     gcloud iam service-accounts create hibernaut-builder-sa --project="${PROJECT_ID}"
     gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
       --member="serviceAccount:${BUILDER_SA}" --role="roles/logging.logWriter"
     gcloud artifacts repositories add-iam-policy-binding "${AR_REPO}" \
       --project="${PROJECT_ID}" --location="${REGION}" \
       --member="serviceAccount:${BUILDER_SA}" --role="roles/artifactregistry.writer"
     gcloud storage buckets create "gs://${CB_STAGE_BUCKET}" \
       --project="${PROJECT_ID}" --location="${REGION}" --uniform-bucket-level-access 2>/dev/null || true
     gcloud storage buckets add-iam-policy-binding "gs://${CB_STAGE_BUCKET}" \
       --member="serviceAccount:${BUILDER_SA}" --role="roles/storage.objectViewer"
     gcloud storage buckets add-iam-policy-binding "gs://${CB_STAGE_BUCKET}" \
       --member="serviceAccount:${BUILDER_SA}" --role="roles/storage.objectCreator"

     gcloud builds submit \
       --project="${PROJECT_ID}" \
       --config=cloudbuild.yaml \
       --gcs-source-staging-dir="gs://${CB_STAGE_BUCKET}/source" \
       --service-account="projects/${PROJECT_ID}/serviceAccounts/${BUILDER_SA}" \
       --substitutions="_IMAGE_REPO=${IMAGE_REPO},_SBOM_GCS_URI=gs://${CB_STAGE_BUCKET}/sbom/v0.1.0" \
       .
     ```
     *(Note on SBOM Scope: `syft` scans the final `runtime` image's `ubuntu:24.04` `.deb` packages and compiled Go module metadata; source-built C and Rust components compiled in builder stages [upstream CRIU snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, `CuInterpose` `Cargo.lock` Rust crates, and static C helpers] are documented in [`THIRD_PARTY_NOTICES.md`](./THIRD_PARTY_NOTICES.md) and `/legal/CRIU/`.)*
   - **Alternative - Using Local Docker BuildKit (`linux/amd64`):**
     ```bash
     gcloud auth configure-docker "${REGION}-docker.pkg.dev"
     make docker-build IMAGE_REPO="${IMAGE_REPO}"
     docker push "${IMAGE_REPO}:v0.1.0"
     ```
   - **External Upstream Build Inputs Fetched by `Dockerfile`:** Building from source requires internet egress to fetch digest-pinned upstream builder/base images (`golang`, `ubuntu:24.04`, `gcc`, `rust`, and `nvcr.io/nvidia/cuda-dl-base` used strictly at compile time for CUDA C headers/driver stubs), Go/Cargo/Ubuntu packages, and the SHA-256-verified GitHub archive for **upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b` (post-`v4.2.1`, `v4.2.1-dev`)** from `checkpoint-restore/criu`. During unprivileged `docker build`, [`Dockerfile`](./Dockerfile) and [`hack/test-criu-confinement.sh`](./hack/test-criu-confinement.sh) verify ELF static/loader `PT_INTERP` + `DT_RUNPATH` confinement, `HIBERNAUT_TMPFS_HELPER_FD` numeric/regular-file checks, `cr_plugin_init` / `LD_PRELOAD` ordering, `NETWORK_LOCK_SKIP` enforcement, `PATH` `tar`/`gzip` non-execution up to `setns`, and static `nsrestore --extract-criu-tmpfs-fd` `setuid`/`setgid` stripping (while post-`setns` mount-root confinement inside `StagingMntNS` and kernel `exec` `CapEff` tripwire non-execution are proved by live GKE single-digest gates).

3. **Retrieve the immutable `@sha256:...` digest, verify SLSA provenance, and install into `hibernaut-system`:**
   ```bash
   export HIBERNAUT_DIGEST="$(gcloud artifacts docker images describe \
     "${IMAGE_REPO}:v0.1.0" \
     --format='value(image_summary.digest)')"

   # Optional (when built via Cloud Build): verify SLSA build provenance
   # (the attestation records the gs://${CB_STAGE_BUCKET}/source/*.tgz source archive URI):
   gcloud artifacts docker images describe \
     "${IMAGE_REPO}@${HIBERNAUT_DIGEST}" --show-provenance

   cat <<EOF > my-values.yaml
   image:
     repository: "${IMAGE_REPO}"
     tag: "v0.1.0"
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
- **Do NOT use `--reuse-values` when upgrading across Hibernaut versions:** `--reuse-values` pins the previous release's `image.tag` and `image.digest`, silently keeping old containers running, and Helm requires both `image.repository` and `image.digest` (`sha256:<64-hex>`) by default (`image.allowTagOnly: false`). If upgrading from `v0.1.0-rc.16` or earlier with custom `extraEnv`, move any newly reserved keys (`HIBERNAUT_CAPTURE_SPILLOVER_DIR`, `GOMEMLIMIT`, `GCS_CONCURRENCY`, `HIBERNAUT_REQUIRE_MANIFEST_HMAC`, `HIBERNAUT_CHUNK_SHA256`, `HIBERNAUT_USE_LOCAL_BUCKET`, `HIBERNAUT_ENABLE_POD_SLICE_CGROUP_STAGE`, `CRIU_LIBS_DIR`, `CUDA_CHECKPOINT_JOB_FILE`) to first-class Helm values (`agent.ephemeralStaging.mountPath`, `agent.goMemLimitMiB`, `gcs.uploadConcurrency`/`gcs.downloadConcurrency`). Update `image.repository`, `image.tag`, and `image.digest` in `my-values.yaml` (or pass all three `--set image.repository=... --set image.tag=v0.1.0 --set image.digest=sha256:...` with `--reset-then-reuse-values`) and run:
  ```bash
  kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
  helm upgrade gke-hibernaut ./deploy/charts/gke-hibernaut -n hibernaut-system -f my-values.yaml
  kubectl get pods -n hibernaut-system -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.containerStatuses[0].imageID}{"\n"}{end}'
  ```

---

## 9-SKU Benchmark Summary (`v0.1.0-alpha.9` & `v0.1.0-rc.1` Simulated Pod Eviction Baseline)

> **Methodology, Budget Qualification & Restore Latency Definition**:
> - **Provenance**: All 18 rows (`54/54` multi-hop restore cycles, `0` GPU/CPU bit errors) below were collected on `v0.1.0-alpha.9` and re-verified across all 9 SKUs (`54/54` cycles, `0` bit errors) on **`v0.1.0-rc.1` (pre-agent-rooted baseline)** using **simulated Pod eviction (`kubectl delete pod`)** with elevated grace/timeout settings, evaluated against the `~107 s` GCE Spot capture budget (see the Two-Column Matrix below for latest agent-rooted `simulate-maintenance-event` / `reset` verification on GCE Spot VMs).
> - **What `Post-Start Restore` (`lastRestoreDuration`) Measures vs. `Local Exec` & Non-Prestaged Download**: `Hibernaut.status.lastRestoreDuration` (and `hibernaut_restore_duration_seconds`, shown as `Post-Start Restore` below) measures **post-container-start restore latency** inside `restorePodOnce` (remaining GCS download after the replacement container starts + `Local Exec` [`Prepare + Mount + CRIU + CUDA + CuInterpose`]), **excluding** `LiveTail` / pre-staged GCS chunks already downloaded while the replacement Pod/container was initializing (`26.2 GiB` to `391.7 GiB` on 2-node pools; `0.0 GiB` on 1-node `A2` pools where `Post-Start Restore` equals the **full non-prestaged GCS download + local restore** time). On 2-node pools, a **cold non-prestaged download + local restore** adds `~4 s` (`g2`) to `~28 s` (`a4`) without `LiveTail` overlap; full sub-phase tables are in [`docs/benchmarks.md` Section 15.3](./docs/benchmarks.md#153-detailed-sub-phase-breakdown-tables-table-15a-checkpoint--table-15b-restore).
> - **`VRAM-Max` (`9/9` SKUs within `107 s`)**: Mean save spans **`31.51 s` to `85.83 s`** in `alpha.9` (`27.36 s` to `83.58 s` in `v0.1.0-rc.1`) across all 9 Spot GPU machine types.
> - **`VRAM+RAM-Max` at `~79% MemTotal` (`5/9` SKUs `<= 103.33 s`)**: Fits `<= 103.33 s` on `g2-standard-96`, `g4-standard-384`, `a2-highgpu-8g`, `a3-highgpu-8g`, and `a3-megagpu-8g` (`a3-highgpu-8g` at `103.33 s` / `101.37 s` and `a3-megagpu-8g` at `100.33 s` / `102.88 s` leave only **`4-7 s` margin before GCE preemption detection lag**).
> - **Eviction-Only Multi-TiB Saves (`> 107 s` / `> 170 s`)**: Combined `79% MemTotal` footprints above `~107 s` (`130.29 s` to `205.28 s` on `a2-megagpu-16g`, `a2-ultragpu-8g`, `a3-ultragpu-8g`, and `a4-highgpu-8g`) require elevated `terminationGracePeriodSeconds` (for example `>= 330`) and **apply ONLY to Kubernetes API / Kueue evictions, never to real `120 s` GCE Spot VM preemption**.

| Machine Type (`GPUs`) | `VRAM-Max` (`GiB`) | `VRAM-Max` Save / Post-Start Restore (`Local Exec` \| `Est. Non-Prestaged`) | `VRAM+RAM-Max` (`GiB`) | `VRAM+RAM-Max` Save / Post-Start Restore (`Local Exec` \| `Est. Non-Prestaged`) | `~107 s` GCE Spot Budget Fit |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `g2-standard-96` (`8x L4`) | `178.08` | `31.51 s` / `46.15 s` (`10.44 s` \| `~52.3 s`) | `296.12` | `47.86 s` / `68.11 s` (`20.23 s` \| `~76.2 s`) | Both profiles within `107 s` |
| `g4-standard-384` (`8x RTX PRO 6000`) | `673.38` | `34.76 s` / `43.67 s` (`8.51 s` \| `~47.4 s`) | `1,135.65` | `62.09 s` / `79.10 s` (`19.76 s` \| `~85.8 s`) | Both profiles within `107 s` |
| `a2-highgpu-8g` (`8x A100 40GB`, 1-node) | `300.14` | `42.86 s` / `64.26 s` (`16.57 s` \| `66.61 s` exact) | `525.04` | `72.78 s` / `116.17 s` (`33.07 s` \| `118.54 s` exact) | Both profiles within `107 s` |
| `a2-megagpu-16g` (`16x A100 40GB`, 1-node) | `603.38` | `85.83 s` / `151.17 s` (`43.46 s` \| `154.03 s` exact) | `1,050.00` | `138.46 s` / `248.68 s` (`61.31 s` \| `250.95 s` exact) | `VRAM-Max` within `107 s`; `VRAM+RAM-Max` eviction-only |
| `a2-ultragpu-8g` (`8x A100 80GB`, 1-node) | `569.20` | `75.70 s` / `124.60 s` (`23.76 s` \| `126.64 s` exact) | `1,052.68` | `138.67 s` / `256.73 s` (`58.21 s` \| `259.05 s` exact) | `VRAM-Max` within `107 s` (`Preview`); `VRAM+RAM-Max` eviction-only |
| `a3-highgpu-8g` (`8x H100 80GB`) | `576.39` | `41.43 s` / `45.06 s` (`16.16 s` \| `~49.2 s`) | `1,454.29` | `103.33 s` / `139.48 s` (`67.56 s` \| `~147.9 s`) | `VRAM-Max` ample; `VRAM+RAM-Max` tight (`~4 s` margin) |
| `a3-megagpu-8g` (`8x H100 Mega 80GB`) | `572.40` | `40.36 s` / `44.37 s` (`15.87 s` \| `~48.2 s`) | `1,453.90` | `100.33 s` / `135.25 s` (`65.50 s` \| `~144.6 s`) | `VRAM-Max` ample; `VRAM+RAM-Max` tight (`~7 s` margin) |
| `a3-ultragpu-8g` (`8x H200 141GB`) | `980.16` | `62.25 s` / `67.56 s` (`21.27 s` \| `~73.4 s`) | `2,292.53` | `148.76 s` / `207.54 s` (`100.44 s` \| `~221.8 s`) | `VRAM-Max` within `107 s`; `VRAM+RAM-Max` eviction-only |
| `a4-highgpu-8g` (`8x B200 180GB`) | `1,241.88` | `83.80 s` / `104.78 s` (`28.36 s` \| `~115.4 s`) | `3,082.55` | `205.28 s` / `306.08 s` (`139.34 s` \| `~330.1 s`) | `VRAM-Max` within `107 s`; `VRAM+RAM-Max` eviction-only |

See [`docs/benchmarks.md`](./docs/benchmarks.md) and [`docs/known-issues.md`](./docs/known-issues.md) for sub-phase breakdowns, 1-node vs 2-node pool disclosures, the `v0.1.0-rc.1` 9-SKU baseline figures, and the **`26.75h` `v0.1.0-rc.8` organic GCE Spot soak KPI (`5/8` = `62.5%` raw organic Spot preemptions warm-restored; `5/5` = `100%` across homogeneous `g2`/`L4` migrations, while `3/8` hit intentional cross-GPU-family `ColdRestartFallback` onto `A100` before `ComputeClass` pinning, with `100%` workload completion and `0` corruptions; a fresh `24-48 h` organic GCE Spot soak is scheduled on the frozen `v0.1.0` digest)**.

---

## Supported Configuration & Two-Column Hardware Provenance Matrix (`v0.1.0`)

- **Tested Platform Baseline**: `GKE Standard 1.37.1, UBUNTU_CONTAINERD Linux 6.8 and COS_CONTAINERD Linux 6.18, NVIDIA R580+ drivers; GKE 1.35-1.36 architecturally compatible via Kubernetes feature gates, live-gated on 1.37.1`.
- **Workload Orchestration Tiers (`S1`, `S2`, `S3`)**:
  - **`S1` (Direct K8s Workloads - `Supported`)**: Single-node GPU `batch/v1` `Job` ([`examples/workloads/pytorch-spot-job.yaml`](./examples/workloads/pytorch-spot-job.yaml)), `JobSet` ([`examples/workloads/jobset-spot.yaml`](./examples/workloads/jobset-spot.yaml)), and single-Pod Kubeflow v1 `PyTorchJob` ([`examples/workloads/pytorchjob-spot.yaml`](./examples/workloads/pytorchjob-spot.yaml), `1..8` GPUs on 1 VM; `1..8` GPUs live-verified on `rc.15`-`rc.17` agent-rooted runtime and `16` GPUs verified in the `v0.1.0-rc.1` baseline on `batch/v1` `Job`/`JobSet`), including `Distroless` (`glibc >= 2.35`) GPU images, `Alpine` (`musl`, non-`CuInterpose`) images, `securityContext.readOnlyRootFilesystem: true` GPU pods, Pod-local `emptyDir` mounts (`medium: Memory`, nested under PVCs, directory `subPath`, and `/var/run/*` `-> /run/*` symlinks), and SysV IPC objects + `fs/mqueue/*` IPC-namespace sysctls (active `mq_open` POSIX message queue descriptors/messages are unsupported by upstream Linux / CRIU). **Kubeflow Trainer v2 `TrainJob` (`trainer.kubeflow.org/v1alpha1`) is `Planned / Not Yet Supported (v0.1.1)`**.
  - **`S2` (Single-Cluster Kueue `v1beta2` - `Supported`)**: Single-cluster Kueue `Job`, `JobSet`, and single-Pod `PyTorchJob` workloads ([`examples/workloads/kueue-priority-preemption.yaml`](./examples/workloads/kueue-priority-preemption.yaml); enable `kubeflow.org/pytorchjob` in `kueue-manager-config` and set **`waitForPodsReady.timeout >= 30m`**) under both GCE Spot VM preemption and Kueue in-place `WorkloadPriorityClass` preemption.
  - **`S3` (Multi-Cluster Kueue `MultiKueue` - `Supported`)**: Cross-cluster MultiKueue continuation (`Job`, `JobSet`, single-Pod `PyTorchJob`) using `controller.defaultCrossClusterStockoutEvictAfter: "10m"`, shared `gcs.bucket`, regional `gcs.localBucket`, peer `gcs.allowedBuckets`, and shared `hibernaut-manifest-hmac` (`24-48 h` organic GCE Spot soak scheduled on the frozen `v0.1.0` digest).
- **Two-Column Hardware Support & 8-GPU `> T4` Benchmark Provenance Matrix**:
  - *Column A* records the **`v0.1.0-rc.1` simulated-eviction (`kubectl delete pod`) pre-agent-rooted 9-SKU baseline** (`54/54` multi-hop cycles, `0` bit errors) plus the `2026-11-04` pre-tag `simulate-maintenance-event` single runs.
  - *Column B* records **agent-rooted single-digest verification (`v0.1.0-rc.15` - `v0.1.0-rc.17`)** triggered via `gcloud compute instances simulate-maintenance-event` or abrupt `gcloud compute instances reset` on GCE Spot VMs (with explicit Tier B sweep caveats noted per row: `1` hop on a warm pool at `~4.9 GiB/GPU`, and 1-node maintenance reboot into a new `boot_id` on `8x L4`; for the 5 full-size 8/16-GPU shapes not yet re-run at full 8/16-GPU scale on the agent-rooted runtime due to Spot stockout/quota [`a2-highgpu-8g`, `a2-megagpu-16g`, `a2-ultragpu-8g`, `a3-highgpu-8g`, `a4-highgpu-8g`], run a half-day 1-hop `v0.1.0` validation check on that shape [Spot or on-demand] when onboarding a PoC workload targeting it).

| GKE Machine Family & Accelerator | Turnkey `ComputeClass` | Column A: `v0.1.0-rc.1` Pre-Agent-Rooted Simulated-Eviction Baseline & Pre-Tag Spot Runs | Column B: Agent-Rooted Single-Digest Spot VM Verification (`simulate-maintenance-event` / `reset`) |
| :--- | :--- | :--- | :--- |
| **`G2`: `NVIDIA L4`** (`g2-standard-*`, `1..8` GPUs) | `hibernaut-spot-l4` | `8x L4` (`g2-standard-96`) `6/6` simulated-eviction cycles (`0` bit errors, `27.36 s` `VRAM-Max` save); `alpha.3` `162.49 GiB` in `30.03 s` save / `35.98 s` restore | **`1g` (`g2-standard-8`) & `8g` (`g2-standard-96`) live-verified on GCE Spot VMs** (`1g`: CSI + abrupt `instances reset` + `medium: Memory` / nested PVC / `subPath` / `/var/run/scratch` `emptyDir`s + `subPath` PVC; `8g` Tier B: `torchrun` DDP `73.04 GiB` / `~4.9 GiB/GPU`, `1` hop on 1-node warm pool rebooting into new `boot_id`, `23.96 s` save / `13.31 s` restore, `0` bit errors) |
| **`G4`: `NVIDIA RTX PRO 6000 Blackwell`** (`g4-standard-*`, `1..8` GPUs) | `hibernaut-spot-rtx-pro-6000` | `8x RTX PRO 6000` (`g4-standard-384`) `6/6` simulated-eviction cycles (`0` bit errors); `2026-11-04` `simulate-maintenance-event` `670.15 GiB` in `59.38 s` | **`1g`, `2g` & `8g` (`g4-standard-384`) live-verified on GCE Spot VMs** (`8g`: `187.18 GiB` 2-hop cross-VM DDP in `9.89-15.83 s` save / `6.81-7.20 s` restore; `< 1 GiB` tight-memcg `8-GPU` DDP `0` OOMKills; `MultiKueue` `10m` cross-region failover; `-0.0475%` `500`-step `CuInterpose` A/B) |
| **`A2 High`: `NVIDIA A100-40GB`** (`a2-highgpu-*`, `1..8` GPUs) | `hibernaut-spot-a100` | `8x A100-40GB` (`a2-highgpu-8g`) `6/6` simulated-eviction cycles (`0` bit errors, `42.22 s` `VRAM-Max` save) | **`1g` & `2g` (`a2-highgpu-1g/2g`) live-verified on GCE Spot VMs** (`55/55` GPU tests, sparse `/dev/shm`, numeric/NVML driver skew, Ubuntu `6.8` + COS `6.18` `CapEff` exec tripwire, `Distroless`, `2-GPU` `JobSet`/`PyTorchJob`); `8g` Spot stocked out during Tier B sweep |
| **`A2 Mega`: `16x NVIDIA A100-40GB`** (`a2-megagpu-16g`, `16` GPUs) | `hibernaut-spot-a100-mega` | `16x A100-40GB` (`a2-megagpu-16g`) `6/6` simulated-eviction cycles (`0` bit errors, `602.62 GiB` in `83.58 s` save) | Turnkey `ComputeClass` shipped; `16`-GPU shape validated in `v0.1.0-rc.1` baseline (pending Spot capacity window on agent-rooted runtime if targeted by PoC) |
| **`A2 Ultra`: `NVIDIA A100-80GB`** (`a2-ultragpu-*`, `1..8` GPUs, `Experimental / Preview`) | `hibernaut-spot-a100-80gb` | `8x A100-80GB` (`a2-ultragpu-8g` `NVSwitch`) `6/6` simulated-eviction cycles (`0` bit errors, `0` Xids, `568.23 GiB` in `73.73 s` save) + `40` NVML pause cycles | **`1g` (`a2-ultragpu-1g`) live-verified on GCE Spot VMs** (`18.93 s` save / `23.99 s` restore, `0` Xids via `agent.pauseNvmlCollectors=auto`); `2g/4g/8g` (`NVSwitch`) pending regional quota on agent-rooted runtime |
| **`A3 High`: `NVIDIA H100-80GB`** (`a3-highgpu-*`, `1..8` GPUs) | `hibernaut-spot-h100` | `8x H100` (`a3-highgpu-8g`) `6/6` simulated-eviction cycles (`0` bit errors); `2026-11-04` `simulate-maintenance-event` `1,448.48 GiB` in `100.83 s` | **`1g` (`a3-highgpu-1g`) live-verified on GCE Spot VMs** (`9.09 s` save / `8.06 s` restore, `20.16 s` total gap, `0` bit errors); `8g` Spot stocked out during Tier B sweep (`8x H100 Mega` verified below) |
| **`A3 Mega`: `8x NVIDIA H100-80GB Mega`** (`a3-megagpu-8g`, `8` GPUs) | `hibernaut-spot-h100-mega` | `8x H100 Mega` `6/6` simulated-eviction cycles (`0` bit errors, `41.55 s` `VRAM-Max` save); `alpha.3` `630.67 GiB` in `62.64 s` save / `60.54 s` restore | **`8g` (`a3-megagpu-8g`) live-verified on GCE Spot VMs** (Tier B: `1` hop on warm 2-node pool, `torchrun` `8-GPU` NCCL DDP `85.77 GiB` / `~4.9 GiB/GPU` in `17.20 s` save / `14.84 s` cross-VM restore, `0` bit errors) |
| **`A3 Ultra`: `8x NVIDIA H200-141GB`** (`a3-ultragpu-8g`, `8` GPUs) | `hibernaut-spot-h200` | `8x H200` `6/6` simulated-eviction cycles (`0` bit errors, `980.07 GiB` in `63.38 s` save); `alpha.2` Spot `1.075 TiB` in `70.62 s` | **`8g` (`a3-ultragpu-8g`) live-verified on GCE Spot VMs** (Tier B: `1` hop on warm 2-node pool, `torchrun` `8-GPU` NCCL DDP `81.15 GiB` / `~4.9 GiB/GPU` in `14.10 s` save / `26.80 s` cross-VM restore, `0` bit errors) |
| **`A4 High`: `8x NVIDIA B200-180GB`** (`a4-highgpu-8g`, `8` GPUs) | `hibernaut-spot-b200` | `8x B200` `6/6` simulated-eviction cycles (`0` bit errors, `1,241.22 GiB` `VRAM-Max` in `83.21 s` save; up to `3.01 TiB` eviction state) | Turnkey `ComputeClass` shipped; GCE Spot stocked out during Tier B sweep (pending Spot `B200` capacity window on agent-rooted runtime) |
| **`N1`: `NVIDIA Tesla T4`** (`n1-standard-*`, Cold-Restart Fallback Only) | N/A (Fallback Target Only) | Not supported by NVIDIA `cuda-checkpoint` (`Turing` `SM 7.5`) | **Live-verified as heterogeneous `ColdRestartFallback` target** (`IncompatibleAcceleratorFallback`, `Job.status.failed == 0`, `0` `UnrecognizedAccelerator` warnings) |

- **Storage & Orchestration Evidence Tiers**:
  1. **Live-Verified CSI & Dataset Mounts**: **Cloud Filestore CSI (`ReadWriteMany`, recommended: `~2-4 s` replacement `Pending` latency)** and **GCE Persistent Disk CSI (`ReadWriteOnce`, including single-file `subPath` mounts; functional with `48 s - 314 s` Kubernetes attach-detach `Pending` latency on Spot VM preemption and automatic `RWOPVCAttachDelayWarning` Event)** are verified across both `simulate-maintenance-event` and immediate ungraceful `gcloud compute instances reset` with confined `O_PATH` `openat2` pre-commit `syncfs(2)` durability, alongside **read-only Cloud Storage FUSE CSI (`gcsfuse.csi.storage.gke.io`) dataset shard streaming** + native `gke-gcsfuse-sidecar` `initContainer` compatibility and Pod-local writable `emptyDir` (`rootfs-diff.tar`, including `medium: Memory`, nested PVC `emptyDir`s, directory `subPath` mounts, and `/var/run -> /run` symlinked `emptyDir`s).
  2. **Planned / Not Yet Supported (`v0.1.1+`)**: **Kubeflow Trainer v2 `TrainJob` (`trainer.kubeflow.org/v1alpha1`)**, **Google Cloud Managed Lustre (`lustre`)**, and **writable `GCSFuse` open-write FD workloads** (writable FUSE mounts require application `fsync`/`close` for remote object durability because Linux kernel `syncfs(2)` only flushes local page cache on FUSE).
- **Experimental / Preview Capabilities**:
  - Opted-in `apps/v1` `StatefulSet` (`hibernaut.gke.io/allow-statefulset: "true"`), plain `kube-scheduler` `PriorityClass` preemption, `hibernaut-spot-a100-80gb` (`a2-ultragpu-*`), DWS Flex-Start (`hibernaut-flex-start-*`), `Hop 2+` (`N >= 2`), independent single-node **`Indexed` `Job` and `JobSet`** task sweeps (`hibernaut.gke.io/independent-tasks: "true"`), opt-in `workers_async` page-server mode, and Intel AMX-capable CPU hosts (gated to `bf16` fallback via seccomp).
- **Not Supported in `v0.1.0` (Bypassed Fail-Open via `hibernaut.gke.io/bypassed: "true"` & `hibernaut_webhook_bypassed_total{reason}`)**:
  - **GKE Autopilot** (requires GKE Standard), **CPU-only workloads** (`nvidia.com/gpu == 0`), **multi-pod distributed gang jobs** (multi-node `RayJob`/`RayCluster`, multi-pod `LeaderWorkerSet`, multi-Pod `PyTorchJob`, `replicas > 1`, `NonIndexed` `independent-tasks` jobs), **Slinky Slurm Operator (`NodeSet`) & `slurmd` Pods** (`v0.2` roadmap), **`workload.PodRequiresSecurityBypass` / reserved-mount pods** (`privileged`, `hostNetwork`/`hostPID`/`hostIPC`, `shareProcessNamespace`, `hostPath`, `/etc` / `/etc/ld.so.*` / `/var` / user `/tmp` mounts, dangerous capabilities, `procMount: Unmasked`, `seccompProfile: Unconfined` or custom non-Hibernaut `seccompProfile: Localhost`, active `ephemeralContainers`, `hostPort` `18443`/`2113`), operator-managed NVIDIA `gpu-operator` drivers, and bare/unverified Pods.
- **Customer PoC Operational Guardrails**:
  - **`< 512 MiB` Dense `/dev/shm` Sizing**: Keep `/dev/shm` dense and `< 512 MiB` on Spot workloads (CRIU `tmpfs` capture compresses `/dev/shm` via single-threaded `gzip` at `~8-21 MB/s` within the `~107 s` GCE Spot capture budget).
  - **`CUDAGraph` + Multi-GPU P2P / IPC / NVLS Multicast (`NCCL_NVLS_ENABLE=0`)**: Private `CUDAGraph` allocations (including `>= 2 MiB` pre-graph carrier demotions) warm-restore cleanly, whereas CUDA Graphs combined with cross-GPU P2P, IPC, or NVLS multicast buffers (`cuMulticastCreate` / `cuMulticastBindMem`) fail closed to `ColdRestart`. Set **`NCCL_NVLS_ENABLE=0`** when using CUDA Graphs on multi-GPU `H100`/`H200`/`B200` shapes.
  - **`mp.spawn` Launchers**: Set `LOCAL_WORLD_SIZE: "<num_gpus>"` (or `CUINTERPOSE_SIDECAR_WINDOW_MIB: "512"` on `8-GPU` pods) when using `torch.multiprocessing.spawn` (`torchrun` sets `LOCAL_WORLD_SIZE` automatically).
  - **`batch/v1` `podReplacementPolicy: Failed`**: Always set **`restartPolicy: Never`** (required by Kubernetes `batch/v1` API validation whenever `podReplacementPolicy: Failed` is specified).
  - See **[`docs/known-issues.md` Section 7 (Customer PoC FAQ)](./docs/known-issues.md#7-customer-poc-frequently-asked-questions-faq)** for detailed answers.

---

## Enabling Hibernaut on a Workload (Labels vs Annotations)

- **Required Pod Label**: `hibernaut.gke.io/enabled: "true"` **must** be placed under `template.metadata.labels` so the Kubernetes `MutatingWebhookConfiguration` `objectSelector` routes the Pod to Hibernaut.
- **Optional Workload Settings (Recommended as Pod Annotations)**: `hibernaut.gke.io/fallback-policy`, `hibernaut.gke.io/stockout-evict-after` (**MultiKueue / `cross-cluster` Kueue workloads only**; ignored with `Warning StockoutAnnotationIgnored` on plain `Job`s), `hibernaut.gke.io/independent-tasks` (`Indexed` `Job` and `JobSet` sweeps only), `hibernaut.gke.io/allow-statefulset`, `hibernaut.gke.io/workload-key`, and `hibernaut.gke.io/cross-cluster` (see [`docs/configuration.md` Section 5](./docs/configuration.md#5-workload-pod-labels--annotations-reference)).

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
        # hibernaut.gke.io/stockout-evict-after: "10m"    # MultiKueue / cross-cluster Kueue workloads only (Warning StockoutAnnotationIgnored on plain Jobs)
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
| [`VERSION`](./VERSION) | Canonical Semantic Version (`0.1.0`) synchronized across Helm, Go binaries, and container builds |
| [`cmd/hibernaut-controller/`](./cmd/hibernaut-controller) | Kubernetes control plane: mutating webhook, `Hibernaut` CRD reconciler, HA leader election, Kueue/MultiKueue stockout advisor, and Spot Capacity Advisor |
| [`cmd/hibernaut-agent/`](./cmd/hibernaut-agent) | Node-local DaemonSet agent orchestrating GCE Spot maintenance polling, `preStop` checkpointing, warm restores, NVML collector pause guard, and `tmpfs` staging |
| [`pkg/`](./pkg) | Shared Hibernaut Go packages: [`gcsstore`](./pkg/gcsstore) (streaming GCS upload, LiveTail, CRIU page-server), [`workload`](./pkg/workload), [`internalauth`](./pkg/internalauth), [`events`](./pkg/events), [`metrics`](./pkg/metrics), [`buildinfo`](./pkg/buildinfo) |
| [`deploy/charts/gke-hibernaut/`](./deploy/charts/gke-hibernaut) | Official Helm chart (CRD, RBAC, ValidatingAdmissionPolicies, Controller, Webhook, Agent DaemonSet, Spot & optional DWS Flex-Start GPU `ComputeClass`es, optional GMP `PodMonitoring`) |
| [`deploy/manifests/`](./deploy/manifests) | Deterministically rendered reference manifests (`install.yaml`, `computeclasses.yaml`) |
| [`deploy/gcs-lifecycle.json`](./deploy/gcs-lifecycle.json) | Recommended 30-day GCS object lifecycle safety-net rule (`hibernaut/` prefix) |
| [`examples/`](./examples) | Ready-to-run `ComputeClass` Spot GPU manifests: `Job` (`pytorch-spot-job.yaml`), `JobSet` (`jobset-spot.yaml`), Kubeflow `PyTorchJob` (`pytorchjob-spot.yaml`), Kueue `v1beta2` priority preemption (`kueue-priority-preemption.yaml`), multi-GPU DDP benchmarks (`8x L4`, `8x H100`, `16x A100`), non-cooperative consistency stress job, and soak manifests |
| [`docs/`](./docs) | [Quickstart](./docs/quickstart.md), [Configuration Reference](./docs/configuration.md), [Shared Cluster](./docs/shared-cluster.md), [Known Issues & PoC FAQ](./docs/known-issues.md), [Troubleshooting & Uninstall](./docs/troubleshooting-and-uninstall.md), [Security & Data Handling](./docs/security-model.md), [Architecture](./docs/architecture.md), and [Benchmarks](./docs/benchmarks.md) |
| [`hack/`](./hack) | Operator, customer-bundle, and CI scripts (`setup-tester-namespace.sh`, `collect-debug.sh`, `collect_debug_test.py`, `build-customer-bundle.sh`, `test-criu-confinement.sh`, `upstream-ai-dynamo-manifest.json`, `render-manifests.sh`, `set-version.sh`, `pin-image-digest.sh`, `verify-compliance.sh`) |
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
