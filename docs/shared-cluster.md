# Shared-Cluster Administration & Multi-Tenant Isolation Guide

This guide explains how to install and operate **GKE Hibernaut** (`v0.1.1`) safely on a shared GKE cluster where cooperative engineering teams or non-Hibernaut GPU workloads coexist.

> [!IMPORTANT]
> **Cluster/Bucket Blast Radius & Cooperative vs. Hostile Trust Boundaries (`v0.1.1`):**
> `v0.1.1` (`hibernaut.gke.io/v1alpha1`) is scoped for **single-trust-domain clusters and cooperative engineering teams**. [`hack/setup-tester-namespace.sh`](../hack/setup-tester-namespace.sh) (`--email <user@domain>` required) enforces per-team namespace isolation, RBAC (omitting `pods/ephemeralcontainers` while keeping `patch` on `hibernauts` fenced by `ValidatingAdmissionPolicy` `hibernaut-spec-guard`), Pod Security Admission (`baseline` at `v1.33`; note the `KEP-4940` kubelet host-netns blind SSRF residual below), optional `--with-kueue` `LocalQueue` onboarding, GCS prefix/HMAC, and `ResourceQuota` isolation across cooperative teams. However, because `hibernaut-agent` holds bucket-wide GCS `roles/storage.objectAdmin` and the cluster-wide `manifest-hmac-key`, **compromising one GPU node compromises all snapshots in that cluster/bucket**:
> - **Hostile or compliance-separated trust domains MUST use separate GKE clusters, separate GCS buckets, and separate HMAC Secrets** (`agent.nodeSelector` + node taints within one cluster isolate cooperative teams and protect neighbor non-Hibernaut GPU pools, **not** hostile tenants).
> - **GPU node pools and NAP defaults MUST use a dedicated minimal node Service Account with `GKE_METADATA` enabled** (`--workload-metadata=GKE_METADATA`, never the GCE `default` Service Account; see [`docs/security-model.md`](./security-model.md)).

---

## 1. The Single-Install Rule (`One Release Per Cluster`)

`gke-hibernaut` is a **cluster-scoped control-plane and node-level runtime installation**, not a per-namespace library. A single Helm release in `hibernaut-system` owns:
- Cluster-scoped `CustomResourceDefinition` (`hibernauts.hibernaut.gke.io`, [`deploy/charts/gke-hibernaut/crds/hibernauts.yaml`](../deploy/charts/gke-hibernaut/crds/hibernauts.yaml)).
- Cluster-scoped `MutatingWebhookConfiguration` (`hibernaut-webhook`, intercepting Pods labeled `hibernaut.gke.io/enabled: "true"` across all non-system namespaces).
- Cluster-scoped `ValidatingAdmissionPolicy` + `ValidatingAdmissionPolicyBinding` objects:
  - `hibernaut-agent-node-scope-status` / `hibernaut-agent-node-scope-status-binding`
  - `hibernaut-pod-annotation-guard` / `hibernaut-pod-annotation-guard-binding`
  - `hibernaut-spec-guard` / `hibernaut-spec-guard-binding`
- Cluster-scoped `ClusterRole` + `ClusterRoleBinding` objects (`hibernaut-controller-role` / `hibernaut-controller-binding` and `hibernaut-agent-role` / `hibernaut-agent-binding`).
- Cluster-scoped turnkey `ComputeClass` resources (`app.kubernetes.io/part-of=gke-hibernaut`: `hibernaut-spot-l4`, `hibernaut-spot-rtx-pro-6000`, `hibernaut-spot-a100`, `hibernaut-spot-a100-mega`, `hibernaut-spot-a100-80gb`, `hibernaut-spot-h100`, `hibernaut-spot-h100-mega`, `hibernaut-spot-h200`, `hibernaut-spot-b200`).
- Node-level `hibernaut-agent` `DaemonSet` running with `hostNetwork: true` and binding `127.0.0.1:18443` (`/prestop`) and `127.0.0.1:2113` (`/metrics`) on target GPU nodes (failing fast with `EADDRINUSE` if a duplicate agent is deployed on the same node).

### Mandatory Pre-Install Check
Before installing or upgrading on any cluster, **always** verify no existing release or raw-manifest install is already present:

```bash
helm status gke-hibernaut -n hibernaut-system
kubectl get crd,mutatingwebhookconfigurations,validatingadmissionpolicies | grep hibernaut
```

> [!WARNING]
> **Never Mix Helm and Raw Manifests:** Never run `kubectl apply -f deploy/manifests/install.yaml` on a cluster managed by Helm (and never install a second Helm release in another namespace). Doing so creates competing mutating webhooks with mismatched TLS CA bundles and HMAC secrets, causing `401 Unauthorized` `/prestop` rejections and webhook failures.

---

## 2. Neighbor-Safe Node Scoping Recipe (`agent.nodeSelector`)

On a shared cluster that also runs **non-Hibernaut GPU node pools** (for example production serving pools or neighbor benchmarks that must not run privileged `hibernaut-agent` pods), scope `hibernaut-agent` to dedicated Hibernaut GPU node pools via `agent.nodeSelector`.

### 2.1 Install Helm with `my-values.yaml` (`agent.nodeSelector`)

Store your shared-cluster configuration in `my-values.yaml` so subsequent Helm upgrades never need `--reuse-values`:

```yaml
# my-values.yaml
image:
  repository: "us-central1-docker.pkg.dev/<YOUR_GCP_PROJECT_ID>/gke-hibernaut/gke-hibernaut"
  tag: "v0.1.1"
  digest: "sha256:<YOUR_BUILT_IMAGE_DIGEST>"
gcs:
  bucket: "<YOUR_GCS_SNAPSHOT_BUCKET>"
workloadIdentity:
  workloadIdentityPool: "<YOUR_GCP_PROJECT_ID>.svc.id.goog"
agent:
  nodeSelector:
    hibernaut-enabled: "true"
# Optional: align ComputeClass zone allowlist with GKE --autoprovisioning-locations:
# computeClasses:
#   zones: ["us-west2-b", "us-west2-c"]
```

```bash
kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
helm upgrade --install gke-hibernaut ./deploy/charts/gke-hibernaut \
  --namespace hibernaut-system \
  --create-namespace \
  -f my-values.yaml
```

> [!NOTE]
> **Why `hibernaut-enabled=true` (and Not `*.gke.io/*`) for Node Labels:** GKE Warden (`custom-compute-class-limitation`) prohibits `gke.io`, `kubernetes.io`, `k8s.io`, and `cloud.google.com` substrings inside `ComputeClass` `spec.nodePoolConfig.nodeLabels` (Helm fails fast at render time if a reserved substring is passed when `computeClasses.enabled=true`). Use `hibernaut-enabled=true` for **Node** scoping (`agent.nodeSelector` / `ComputeClass`), while keeping `hibernaut.gke.io/enabled: "true"` for **Pod** opt-in labels.

### 2.2 How End-to-End Node Scoping Works Automatically

Setting `agent.nodeSelector` (`hibernaut-enabled: "true"`) aligns all three layers without manual Pod spec boilerplate:
1. **`hibernaut-agent` DaemonSet Scoping:** `hibernaut-agent` schedules **only** onto GPU nodes carrying both `cloud.google.com/gke-accelerator` (`agent.gpuNodesOnly: true`) and `hibernaut-enabled: "true"`. Neighbor GPU nodes never receive `hibernaut-agent`, `/checkpoints` `tmpfs` mounts, `/var/lib/kubelet/seccomp/profiles/hibernaut-*.json` files, or `/etc/systemd/logind.conf.d/99-zz-hibernaut.conf` (`InhibitDelayMaxSec=150s`).
2. **Automatic `ComputeClass` Node Pool Labeling, Bottom-Up `1g -> 2g -> 4g -> 8g` Priority Order & Zone Alignment:** Helm automatically propagates non-reserved keys in `agent.nodeSelector` into `spec.nodePoolConfig.nodeLabels` on all chart-rendered `ComputeClass` objects (`hibernaut-spot-*` and optional `hibernaut-flex-start-*`). Multi-shape `ComputeClass`es order priorities **bottom-up (`1g -> 2g -> 4g -> 8g`)** so sub-node `1-GPU`, `2-GPU`, and `4-GPU` workloads provision the smallest fitting VM shape rather than over-provisioning `8-GPU` hosts, while `8-GPU` pods match `8g` automatically. When setting `computeClasses.zones`, align GKE `--autoprovisioning-locations` to the exact same **verified GPU-capable** zones (never include a zone lacking the target `gpu.type`), and when authoring custom multi-zone `ComputeClass` objects, list verified GPU zones as separate single-zone `spec.priorities[]` entries so an `OutOfResources` event in one zone immediately falls through to sibling zones instead of placing a combined multi-zone priority entry into `ProvisioningConstrained` cooldown. Any node auto-provisioned by a Hibernaut `ComputeClass` comes up pre-labeled with `hibernaut-enabled: "true"`.
3. **Automatic Mutating Webhook Pod Steering:** When an opted-in Pod (`hibernaut.gke.io/enabled: "true"`) is admitted, `hibernaut-controller` automatically injects `RequiredDuringSchedulingIgnoredDuringExecution` `nodeAffinity` matching `agent.nodeSelector`, preventing opted-in Pods from landing on non-agent GPU nodes.

### 2.3 Provisioning Manual Node Pools (Without `ComputeClass` Auto-Creation)
If you manage GKE Spot GPU node pools manually via `gcloud` or Terraform instead of `ComputeClass` node-pool auto-creation, pass both the matching `--node-labels`, a dedicated minimal node Service Account (`--service-account`), and [`deploy/cluster/system-config.yaml`](../deploy/cluster/system-config.yaml) (`120 s` kubelet shutdown grace / `5 s` critical-pod grace):

```bash
gcloud container node-pools create hibernaut-spot-l4-pool \
  --cluster="${CLUSTER_NAME}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --service-account="${MINIMAL_NODE_SA}" \
  --workload-metadata=GKE_METADATA \
  --image-type=UBUNTU_CONTAINERD \
  --machine-type=g2-standard-96 \
  --accelerator=type=nvidia-l4,count=8,gpu-driver-version=default \
  --spot \
  --enable-gvnic \
  --enable-autoscaling --min-nodes=0 --max-nodes=4 \
  --node-labels=hibernaut-enabled=true \
  --system-config-from-file=./deploy/cluster/system-config.yaml
```

### 2.4 What Happens If `agent.nodeSelector` Is Left Empty (`{}`)?
- Helm `NOTES.txt` prints an explicit shared-cluster advisory: `agent.gpuNodesOnly: true` scopes the agent to GPU nodes on dedicated clusters, whereas shared multi-team clusters with non-Hibernaut GPU pools **MUST** set `agent.nodeSelector` (`--set agent.nodeSelector.hibernaut-enabled=true`).
- `hibernaut-agent` schedules onto **every** node carrying `cloud.google.com/gke-accelerator` (`agent.gpuNodesOnly: true` default), writes `/var/lib/kubelet/seccomp/profiles/{hibernaut-runtime-default.json,hibernaut-criu.json,criu-seccomp.json,block-iouring.json}`, bind-mounts `/var/lib/hibernaut/bin` (`exec,nosuid,nodev`), and writes `/etc/systemd/logind.conf.d/99-zz-hibernaut.conf` (`InhibitDelayMaxSec=150s`).
- Existing neighbor workloads are **not** disrupted or restarted because `agent.autoPatchKubelet` defaults to `false` (kubelet config on pre-existing nodes is never rewritten or restarted), and unlabeled Pods bypass the webhook cleanly. However, `agent.nodeSelector` is mandatory on any multi-team cluster with non-Hibernaut GPU pools.

### 2.5 Safe Helm Upgrade Recipe (`Avoid --reuse-values`)
1. **Apply the updated CRD before running `helm upgrade`** (Helm 3 does not upgrade `crds/`; skipping this causes `kube-apiserver` to prune new status fields and triggers `Warning StaleHibernautCRDSchema` Events on `hibernaut-controller`):
   ```bash
   kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
   ```
2. **Upgrade with `-f my-values.yaml` (Primary Recommended) or `--reset-then-reuse-values` (Secondary Alternative, Helm `>= 3.14`):**
   - **Never rely on `--reuse-values` across version upgrades:** `--reuse-values` preserves the old `image.tag` and `image.digest` from the previous release and silently keeps old controller/agent pods running!
   - **Primary Recommended Command (`-f my-values.yaml`):** Update `image.repository`, `image.tag` (`v0.1.1`), and `image.digest` in `my-values.yaml`, then run:
     ```bash
     helm upgrade gke-hibernaut ./deploy/charts/gke-hibernaut -n hibernaut-system -f my-values.yaml
     ```
   - **Secondary Inline-Values Alternative (`--reset-then-reuse-values`, Requires Helm `>= 3.14`):**
     ```bash
     helm upgrade gke-hibernaut ./deploy/charts/gke-hibernaut -n hibernaut-system \
       --reset-then-reuse-values \
       --set image.repository="us-central1-docker.pkg.dev/<YOUR_GCP_PROJECT_ID>/gke-hibernaut/gke-hibernaut" \
       --set image.tag=v0.1.1 \
       --set image.digest="sha256:<YOUR_BUILT_IMAGE_DIGEST>"
     ```
3. **Verify Post-Upgrade Pod `imageID` Digests:**
   ```bash
   kubectl get pods -n hibernaut-system -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.containerStatuses[0].imageID}{"\n"}{end}'
   ```
4. **In-Place Upgrades Changing `CuInterpose` (`CuInterposeVersionSkew`):**
   - Any in-place upgrade across releases or release-candidate digests that changes `CuInterpose` (`libcuinterpose.so` / `libcuinterpose_core.so`, such as `v0.1.0 -> v0.1.1`, `v0.1.1-rc.1 -> v0.1.1-rc.2 -> v0.1.1-rc.3`, or rolling back `v0.1.1 -> v0.1.0`) emits a **`CuInterposeVersionSkew` `Warning` `Event`** on already-running GPU pods and recovers via a fast (`< 0.5s` `4 KiB` `manifest.yaml` preflight) **one-time `ColdRestartFallback`** on their next preemption (with **`0` wasted snapshot chunk downloads**), resuming from their latest application-level checkpoint. Upgrade all MultiKueue worker clusters together before cross-cluster failover.

---

## 3. Provisioning Isolated Team Namespaces & Kueue Shared-Cluster Setup (`hack/setup-tester-namespace.sh`)

To onboard evaluators onto a shared evaluation cluster without granting `cluster-admin` or cross-namespace access, run [`hack/setup-tester-namespace.sh`](../hack/setup-tester-namespace.sh) once per evaluator (`--email <user@domain>` [or `--user-principal <user@domain>`] is required on every invocation and never defaults silently; pass `--with-kueue` [optional `--cluster-queue <name>`, default `cq-hibernaut`, and `--local-queue <name>`, default `lq-hibernaut`] to grant Kueue `workloads` delete/list/watch RBAC and create `LocalQueue` `lq-hibernaut` in the namespace):

```bash
# Preview generated Namespace, Role, RoleBinding, ResourceQuota, and optional LocalQueue YAML first:
bash ./hack/setup-tester-namespace.sh --ldap alice --email alice@example.com --max-gpus 16 --max-pods 16 --with-kueue --dry-run

# Apply to the active cluster (--email is always required; --budget-owner sets optional budget attribution):
bash ./hack/setup-tester-namespace.sh --ldap alice --email alice@example.com --max-gpus 16 --max-pods 16 --with-kueue
```

> **Shared-Cluster Kueue (`v1beta2`) & Plain `PriorityClass` Configuration Notes:**
> - **Enable `kubeflow.org/pytorchjob` in `kueue-manager-config`:** Ensure `kubeflow.org/pytorchjob` is enabled under `integrations.frameworks` in `ConfigMap/kueue-manager-config` (`kueue-system`, followed by `kubectl rollout restart deploy/kueue-controller-manager -n kueue-system`) so Kueue admits single-Pod `PyTorchJob`s alongside `Job` and `JobSet`.
> - **Set Kueue `waitForPodsReady.timeout >= 30m` for Large `8-GPU` Shapes:** When `waitForPodsReady` is enabled in `kueue-manager-config`, configure `waitForPodsReady.timeout >= 30m` so cold Spot VM provisioning plus Hibernaut's up to `30m` (`1800 s`) auto-scaled warm-restore budget never causes premature `PodsReadyTimeout` eviction.
> - **Scheduler Preemption Support:** Kueue `WorkloadPriorityClass` preemption (`withinClusterQueue: LowerPriority`) is the GA-target **`Supported`** preemption path (`S2`), while plain `kube-scheduler` `PriorityClass` (`scheduling.k8s.io/v1`) preemption is supported as **`Experimental / Preview`**.

What `hack/setup-tester-namespace.sh` enforces:
1. **Per-Team Namespace (`tester-<id>`) with Pod Security Admission `baseline` (`v1.33`) & `KEP-4940` Blind SSRF Residual:** Labeled with `hibernaut.gke.io/tester: <id>`, `hibernaut.gke.io/budget-owner: <owner>`, and Kubernetes Pod Security Admission `pod-security.kubernetes.io/enforce: baseline` + `pod-security.kubernetes.io/enforce-version: v1.33` (with `warn: restricted` and `audit: restricted`). Pinning `enforce-version: v1.33` enforces every `baseline` container/host isolation check (`privileged`, `hostNetwork`/`hostPID`/`hostIPC`, `hostPath`, `hostPorts`, capabilities, `procMount`, `seccompProfile`, and `sysctls`) while remaining compatible with Hibernaut's webhook-injected `emptyDir` volumes, non-root `initContainer`s, and node-local `lifecycle.preStop.httpGet.host: "127.0.0.1"` hook. **Why `KEP-4940` Matters (`enforce-version: v1.33` Residual):** Kubernetes `1.34` (`KEP-4940`) restricted `httpGet.host` and `tcpSocket.host` on probes and lifecycle hooks because **`kubelet` originates `httpGet`/`tcpSocket` probes from the node host network namespace**. Consequently, pinning `enforce-version: v1.33` permits Pods in that namespace to trigger node-originated blind SSRF requests and bypass Pod `NetworkPolicy` egress rules via probe/hook `host` fields unless restricted by a `ValidatingAdmissionPolicy` (see [`docs/security-model.md` Section 4.1](./security-model.md#41-why-prestophttpget-12700118443--psa-enforce-version-v133-are-used-and-kep-4940-ssrf-risk)).
2. **Least-Privilege Namespace `Role` + `RoleBinding` (Omitting `pods/ephemeralcontainers` & Fenced by `hibernaut-spec-guard`):** Grants workload management (`pods`, `pods/log`, `events`, `jobs`, `jobsets`, `pytorchjobs`, `statefulsets`) plus `get`, `list`, `watch`, `delete`, `patch`, and `update` on `hibernauts.hibernaut.gke.io` **strictly inside `tester-<id>`** (allowing `kubectl annotate hibernaut <name> hibernaut.gke.io/trigger-preemption=true` testing and cleanup, while `ValidatingAdmissionPolicy` `hibernaut-spec-guard` and root `required: ["spec"]` + CRD CEL validation rules block any non-controller creation of `Hibernaut` CRs or mutation/removal of `Hibernaut.spec`, and RBAC grants zero access to `hibernaut-system`, `Secrets`, `Nodes`, or other namespaces). **Do not grant `pods/ephemeralcontainers` (`kubectl debug`) to untrusted user roles** as defense in depth alongside pod-slice sibling/ephemeral leaf cgroup freeze.
3. **Hard GPU & Pod `ResourceQuota` (`--max-gpus 16` Default):** Caps `requests.nvidia.com/gpu`, `limits.nvidia.com/gpu`, and `pods` inside `tester-<id>` so a runaway test cannot starve shared Spot quota. `--max-gpus` defaults to `16` so one active 8-GPU job can pre-stage its overlapping `pending:<snapID>` replacement Pod in parallel without hitting `ResourceQuota`; `16`-GPU (`a2-megagpu-16g`) or multi-job workloads require `--max-gpus 32`.

---

## 4. Shared GCS Bucket & Admission Isolation Guarantees

Even when cooperative namespaces on a cluster share a single regional `gcs.bucket`:
- **Namespace-Isolated GCS Object Paths & `WorkloadState` Ownership (`gcs.namespaceIsolation: true`, Default ON):** Snapshot chunks and manifests are stored under `hibernaut/ns/<namespace>/<4hex>-snap-...`, while cross-cluster `WorkloadState` pointers are stored at `hibernaut/workloads/<sanitized-logicalKey>/state.json`, where `hibernaut-controller` enforces `<namespace>/...` key prefix ownership, `ws.Namespace == cr.Namespace` hydration/write matching, and `hibernaut-spec-guard` + CRD CEL immutability on `Hibernaut.spec`. Cross-namespace `hibernaut.gke.io/workload-key` overrides containing `/` or namespace prefixes are rejected at admission. **`gcs.namespaceIsolation: true` (default) MUST remain enabled on shared clusters.**
- **Namespace-Bound HMAC-SHA256 Manifests & Live Zero-Restart `Secret` Rotation (`gcs.requireSignedManifests: true`, Default ON):** Every `SnapshotIndex` (`gcs-index.json`) cryptographic signature binds the originating `namespace` into the canonical HMAC payload, preventing cross-namespace snapshot replay, and `hibernaut-manifest-hmac` / custom `gcs.manifestHmacSecretRef` `Secret` rotations reload dynamically with zero controller/agent restarts.
- **`ValidatingAdmissionPolicy` Fencing:**
  - `hibernaut-pod-annotation-guard` (`hibernaut-pod-annotation-guard-binding`) prevents namespace users from spoofing internal `hibernaut.gke.io/restore-from`, `hibernaut.gke.io/migration`, or `hibernaut.gke.io/injected` metadata on `Pod` objects.
  - `hibernaut-agent-node-scope-status` (`hibernaut-agent-node-scope-status-binding`) restricts `hibernaut-agent-sa` `hibernauts/status` updates strictly to `Hibernaut` CRs whose `status.currentNode` or `status.targetNode` matches the caller's bound `authentication.kubernetes.io/node-name`.
  - `hibernaut-spec-guard` (`hibernaut-spec-guard-binding`) blocks non-controller principals from creating `Hibernaut` CRs or modifying/removing `Hibernaut.spec`.
- **Fail-Open Bypass of `PodRequiresSecurityBypass`, Slurm & Unsupported Multi-Pod Workloads:**
  - Pods matching `workload.PodRequiresSecurityBypass`, Slinky `NodeSet` / `slurmd` workers (`Warning SlurmUnsupported`), multi-Pod `PyTorchJob`s, and `NonIndexed` multi-pod `Job`s with `independent-tasks: "true"` are bypassed fail-open at admission (`hibernaut.gke.io/bypassed: "true"`, `hibernaut_webhook_bypassed_total{reason}`) with zero `Hibernaut` CR creation, while GPU pods with `readOnlyRootFilesystem: true` are **supported** and same-namespace parent references enforce `blockOwnerDeletion: true` + `SpecFingerprint` anti-hijack verification (see [`docs/security-model.md`](./security-model.md)).
