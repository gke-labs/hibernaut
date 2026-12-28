# Shared-Cluster Administration & Multi-Tenant Isolation Guide

This guide explains how to install and operate Hibernaut on a shared GKE cluster, where several cooperative teams, or non-Hibernaut GPU workloads, use the same cluster.

One Hibernaut installation is one trust domain. Cooperative teams can share a cluster with the per-team isolation described here, but mutually untrusted tenants need separate clusters, snapshot buckets, and HMAC Secrets. For the reasoning, see [`security-model.md`](./security-model.md#1-blast-radius-trust-domains--node-iam-requirements).

---

## 1. The Single-Install Rule (`One Release Per Cluster`)

`gke-hibernaut` is a **cluster-scoped control-plane and node-level runtime installation**, not a per-namespace library. A single Helm release in `hibernaut-system` owns:
- Cluster-scoped `CustomResourceDefinition` (`hibernauts.hibernaut.gke.io`, [`deploy/charts/gke-hibernaut/crds/hibernauts.yaml`](../deploy/charts/gke-hibernaut/crds/hibernauts.yaml)).
- Cluster-scoped `MutatingWebhookConfiguration` (`z-hibernaut-webhook`, ordered after `kueue-mutating-webhook-configuration`). It intercepts Pods labeled `hibernaut.gke.io/enabled: "true"` in every namespace, because it has no namespace selector; unlabeled Pods never reach it.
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
  tag: "v0.3.0"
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
1. **`hibernaut-agent` & `hibernaut-agent-cpu` DaemonSet Scoping:** `hibernaut-agent` schedules **only** onto GPU nodes carrying both a GPU node label (`cloud.google.com/gke-accelerator`, or `nvidia.com/gpu.present: "true"` on non-GKE clusters; `agent.gpuNodesOnly: true`) and `agent.nodeSelector` (for example `hibernaut-enabled: "true"`). For x86_64 CPU-only pools (`n2d`/`n4`/`c4d`/`n2`/`c4` Supported; `c3d`/`c3`/`e2`/`n4d`/`c2d`/`t2d` Experimental), `hibernaut-agent-cpu` AND-composes `merge(agent.nodeSelector, {"hibernaut-enabled": "true"})` and excludes GPU and TPU nodes (`cloud.google.com/gke-accelerator: DoesNotExist`, `nvidia.com/gpu.present: NotIn ["true"]`, `cloud.google.com/gke-tpu-accelerator: DoesNotExist`), so `kube-system` and unlabeled or team-only CPU pools without `hibernaut-enabled=true` never receive privileged agent Pods, and enabling a CPU pool triggers zero GPU DaemonSet rollout. Neighbor GPU and unlabeled CPU nodes never receive `/checkpoints` `tmpfs` mounts, `/var/lib/kubelet/seccomp/profiles/hibernaut-*.json` files, or `/etc/systemd/logind.conf.d/99-zz-hibernaut.conf` (`InhibitDelayMaxSec=150s`).
2. **Automatic `ComputeClass` Node Pool Labeling, Bottom-Up `1g -> 2g -> 4g -> 8g` Priority Order & Zone Alignment:**
   - Helm automatically propagates non-reserved keys in `agent.nodeSelector` into `spec.nodePoolConfig.nodeLabels` on all chart-rendered `ComputeClass` objects (`hibernaut-spot-*` and optional `hibernaut-flex-start-*`), so any node auto-provisioned by a Hibernaut `ComputeClass` comes up pre-labeled with `hibernaut-enabled: "true"`.
   - Multi-shape `ComputeClass`es order priorities **bottom-up (`1g -> 2g -> 4g -> 8g`)** so sub-node `1-GPU`, `2-GPU`, and `4-GPU` workloads provision the smallest fitting VM shape rather than over-provisioning `8-GPU` hosts, while `8-GPU` pods match `8g` automatically.
   - When setting `computeClasses.zones`, align GKE `--autoprovisioning-locations` to the exact same **verified GPU-capable** zones (never include a zone lacking the target `gpu.type`), and in custom multi-zone `ComputeClass` objects list verified GPU zones as separate single-zone `spec.priorities[]` entries so an `OutOfResources` event in one zone immediately falls through to sibling zones instead of placing a combined multi-zone priority entry into `ProvisioningConstrained` cooldown.
3. **Automatic Mutating Webhook Pod Steering:** When an opted-in Pod (`hibernaut.gke.io/enabled: "true"`) is admitted, `hibernaut-controller` automatically injects `RequiredDuringSchedulingIgnoredDuringExecution` `nodeAffinity` matching `agent.nodeSelector`, preventing opted-in Pods from landing on non-agent GPU nodes.

### 2.3 Provisioning Manual Node Pools (Without `ComputeClass` Auto-Creation)

If you manage Spot GPU node pools yourself with `gcloud` or Terraform instead of ComputeClasses, pass the label that matches `agent.nodeSelector` (`--node-labels`), the dedicated minimal node service account (`--service-account`), and [`deploy/cluster/system-config.yaml`](../deploy/cluster/system-config.yaml), which sets a 120 s kubelet shutdown grace with 5 s for critical Pods. Without that file, the capture budget drops to 13 s. Start the pool at zero nodes; on a regional cluster, `--num-nodes` otherwise defaults to 3 nodes per zone:

```bash
gcloud container node-pools create hibernaut-spot-l4-pool \
  --cluster="${CLUSTER_NAME}" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --service-account="${NODE_SA}" \
  --workload-metadata=GKE_METADATA \
  --image-type=UBUNTU_CONTAINERD \
  --machine-type=g2-standard-96 \
  --accelerator=type=nvidia-l4,count=8,gpu-driver-version=default \
  --spot \
  --enable-gvnic \
  --num-nodes=0 \
  --enable-autoscaling --min-nodes=0 --max-nodes=4 \
  --node-labels=hibernaut-enabled=true \
  --system-config-from-file=./deploy/cluster/system-config.yaml
```

For a 1-GPU walkthrough with a runnable Job, verification, and cleanup, see [Spot VM preemption on manual node pools](./preemption.md#spot-vm-preemption-on-manual-node-pools).

### 2.4 What Happens If `agent.nodeSelector` Is Left Empty (`{}`)?
- Helm `NOTES.txt` prints an explicit shared-cluster advisory: `agent.gpuNodesOnly: true` scopes the agent to GPU nodes on dedicated clusters, whereas shared multi-team clusters with non-Hibernaut GPU pools **MUST** set `agent.nodeSelector` (`--set agent.nodeSelector.hibernaut-enabled=true`).
- `hibernaut-agent` schedules onto **every** GPU node carrying `cloud.google.com/gke-accelerator` or `nvidia.com/gpu.present: "true"` (`agent.gpuNodesOnly: true` default), writes `/var/lib/kubelet/seccomp/profiles/{hibernaut-runtime-default.json,hibernaut-criu.json,criu-seccomp.json,block-iouring.json}`, bind-mounts `/var/lib/hibernaut/bin` (`exec,nosuid,nodev`), and writes `/etc/systemd/logind.conf.d/99-zz-hibernaut.conf` (`InhibitDelayMaxSec=150s`).
- Existing neighbor workloads are **not** disrupted or restarted because `agent.autoPatchKubelet` defaults to `false` (kubelet config on pre-existing nodes is never rewritten or restarted), and unlabeled Pods bypass the webhook cleanly. However, `agent.nodeSelector` is mandatory on any multi-team cluster with non-Hibernaut GPU pools.

### 2.5 Safe Helm Upgrade Recipe (`Avoid --reuse-values`)

Follow [Upgrade Hibernaut](./upgrading.md) for every upgrade. In short:

- Apply the new CRD before `helm upgrade`.
- Upgrade with `-f my-values.yaml`, never with `--reuse-values`, which keeps the old image running.
- Verify the image digest of every Hibernaut Pod afterward, and upgrade between restore waves.

---

## 3. Provisioning Isolated Team Namespaces & Kueue Shared-Cluster Setup (`hack/setup-tester-namespace.sh`)

To onboard evaluators onto a shared evaluation cluster without granting `cluster-admin` or cross-namespace access, run [`hack/setup-tester-namespace.sh`](../hack/setup-tester-namespace.sh) once per evaluator (`--principal <id>` sets the short namespace suffix `tester-<id>`, and `--iam-member <user@domain>` is required on every invocation and never defaults silently; pass `--with-kueue` with optional `--cluster-queue <name>`, default `cq-hibernaut`, and `--local-queue <name>`, default `lq-hibernaut` to grant Kueue `workloads` delete/list/watch RBAC and create `LocalQueue` `lq-hibernaut` in the namespace):

```bash
# Inspect generated Namespace, Role, RoleBinding, ResourceQuota, and optional LocalQueue YAML first:
bash ./hack/setup-tester-namespace.sh --principal alice --iam-member alice@example.com --max-gpus 16 --max-pods 16 --with-kueue --dry-run

# Apply to the active cluster (--iam-member is always required; --budget-owner sets optional budget attribution):
bash ./hack/setup-tester-namespace.sh --principal alice --iam-member alice@example.com --max-gpus 16 --max-pods 16 --with-kueue
```

> **Shared-Cluster Kueue (`v1beta2`) & Plain `PriorityClass` Configuration Notes:**
> - **Enable `"pod"` & `kubeflow.org/pytorchjob` in `kueue-manager-config`:** Ensure `"pod"` (for Kueue `Pod` / `PodGroup` workloads) and `kubeflow.org/pytorchjob` are enabled under `integrations.frameworks` in `ConfigMap/kueue-manager-config` (`kueue-system`, followed by `kubectl rollout restart deploy/kueue-controller-manager -n kueue-system`) so Kueue admits Kueue `Pod`s and single-Pod `PyTorchJob`s alongside `Job` and `JobSet`.
> - **Set Kueue `waitForPodsReady.timeout >= 30m` for Large `8-GPU` Shapes:** When `waitForPodsReady` is enabled in `kueue-manager-config`, configure `waitForPodsReady.timeout >= 30m` so cold Spot VM provisioning plus Hibernaut's up to `30m` (`1800 s`) auto-scaled warm-restore budget never causes premature `PodsReadyTimeout` eviction.
> - **Scheduler Preemption Support:** Both Kueue `WorkloadPriorityClass` preemption (`withinClusterQueue: LowerPriority`) and plain `kube-scheduler` `PriorityClass` (`scheduling.k8s.io/v1`) preemption (graduated in `v0.2.1`) are **`Supported`**.

What `hack/setup-tester-namespace.sh` enforces:
1. **Per-Team Namespace (`tester-<id>`) with Pod Security Admission `baseline` (`v1.33`) & `KEP-4940` Blind SSRF Residual:**
   - Labels the namespace with `hibernaut.gke.io/tester: <id>`, `hibernaut.gke.io/budget-owner: <owner>`, and Kubernetes Pod Security Admission `pod-security.kubernetes.io/enforce: baseline` + `pod-security.kubernetes.io/enforce-version: v1.33` (with `warn: restricted` and `audit: restricted`). Pinning `enforce-version: v1.33` enforces every `baseline` container/host isolation check (`privileged`, `hostNetwork`/`hostPID`/`hostIPC`, `hostPath`, `hostPorts`, capabilities, `procMount`, `seccompProfile`, and `sysctls`) while remaining compatible with Hibernaut's webhook-injected `emptyDir` volumes, non-root `initContainer`s, and node-local `lifecycle.preStop.httpGet.host: "127.0.0.1"` hook.
   - **Why `KEP-4940` Matters (`enforce-version: v1.33` Residual):** Kubernetes `1.34` (`KEP-4940`) restricted `httpGet.host` and `tcpSocket.host` on probes and lifecycle hooks because **`kubelet` originates `httpGet`/`tcpSocket` probes from the node host network namespace**. Consequently, pinning `enforce-version: v1.33` permits Pods in that namespace to trigger node-originated blind SSRF requests and bypass Pod `NetworkPolicy` egress rules via probe/hook `host` fields unless restricted by a `ValidatingAdmissionPolicy` (see [`docs/security-model.md` Section 4.1](./security-model.md#41-why-prestophttpget-12700118443--psa-enforce-version-v133-are-used-and-kep-4940-ssrf-risk)).
2. **Least-Privilege Namespace `Role` + `RoleBinding` (Omitting `pods/ephemeralcontainers` & Fenced by `hibernaut-spec-guard`):** Grants workload management (`pods`, `pods/log`, `events`, `jobs`, `jobsets`, `pytorchjobs`, `statefulsets`) plus `get`, `list`, `watch`, `delete`, `patch`, and `update` on `hibernauts.hibernaut.gke.io` **strictly inside `tester-<id>`** (allowing `kubectl annotate hibernaut <name> hibernaut.gke.io/trigger-preemption=true` and `hibernaut.gke.io/purge-on-delete=true` testing and cleanup, while `ValidatingAdmissionPolicy` `hibernaut-spec-guard`'s two CEL rules plus root `required: ["spec"]` and CRD CEL validation rules block any non-controller creation of `Hibernaut` CRs, mutation/removal of `Hibernaut.spec`, or modification of controller-owned `hibernaut.gke.io/*` / `kueue.x-k8s.io/*` annotations and labels on `Hibernaut` CRs - protecting controller-locked GC/retention annotations `authorized-gc`, `recorded-gc-snapshots`, `expired-snapshot-id`, `owner-uid`, and mirrored retention overrides alongside `Hibernaut.status` - and RBAC grants zero access to `hibernaut-system`, `Secrets`, `Nodes`, or other namespaces). **Do not grant `pods/ephemeralcontainers` (`kubectl debug`) to untrusted user roles** as defense in depth alongside pod-slice sibling/ephemeral leaf cgroup freeze.
3. **Hard GPU & Pod `ResourceQuota` (`--max-gpus 16` Default):** Caps `requests.nvidia.com/gpu`, `limits.nvidia.com/gpu`, and `pods` inside `tester-<id>` so a runaway test cannot starve shared Spot quota. `--max-gpus` defaults to `16` so one active 8-GPU job can pre-stage its overlapping `pending:<snapID>` replacement Pod in parallel without hitting `ResourceQuota`; `16`-GPU (`a2-megagpu-16g`) or multi-job workloads require `--max-gpus 32`.

### Verify the namespace

Confirm that the script created the namespace with its Pod Security labels, RBAC, quota, and optional `LocalQueue`:

```bash
kubectl get namespace tester-alice --show-labels
kubectl get role,rolebinding,resourcequota -n tester-alice
kubectl get localqueues -n tester-alice 2>/dev/null || true
```

### Clean up a team namespace

Delete the team's workloads with `--wait=true` first, so that Hibernaut removes their snapshots (see [Step 1 of the uninstall runbook](./troubleshooting-and-uninstall.md#3-ordered-clean-uninstall-runbook)). Then delete the namespace:

```bash
kubectl delete namespace tester-alice
```

---

## 4. Shared GCS Bucket & Admission Isolation Guarantees

Even when cooperative namespaces on a cluster share a single regional `gcs.bucket`:
- **Namespace-Isolated GCS Object Paths & `WorkloadState` Ownership (`gcs.namespaceIsolation: true`, Default ON):** Snapshot chunks and manifests are stored under `hibernaut/ns/<namespace>/<4hex>-snap-...`, while cross-cluster `WorkloadState` pointers are stored at `hibernaut/workloads/<sanitized-logicalKey>/state.json`, where `hibernaut-controller` enforces `<namespace>/...` key prefix ownership, `ws.Namespace == cr.Namespace` hydration/write matching, and `hibernaut-spec-guard` + CRD CEL immutability on `Hibernaut.spec`. Cross-namespace `hibernaut.gke.io/workload-key` overrides containing `/` or namespace prefixes are rejected at admission. **`gcs.namespaceIsolation: true` (default) MUST remain enabled on shared clusters.**
- **Namespace-Bound HMAC-SHA256 Manifests & Live Zero-Restart `Secret` Rotation (`gcs.requireSignedManifests: true`, Default ON):** Every `SnapshotIndex` (`gcs-index.json`) cryptographic signature binds the originating `namespace` into the canonical HMAC payload, preventing cross-namespace snapshot replay, and `hibernaut-manifest-hmac` / custom `gcs.manifestHmacSecretRef` `Secret` rotations reload dynamically with zero controller/agent restarts.
- **`ValidatingAdmissionPolicy` Fencing:**
  - `hibernaut-pod-annotation-guard` (`hibernaut-pod-annotation-guard-binding`) prevents namespace users from spoofing internal `hibernaut.gke.io/restore-from`, `hibernaut.gke.io/migration`, or `hibernaut.gke.io/injected` metadata on `Pod` objects.
  - `hibernaut-agent-node-scope-status` (`hibernaut-agent-node-scope-status-binding`) restricts `hibernaut-agent-sa` `hibernauts/status` updates strictly to `Hibernaut` CRs whose `status.currentNode` or `status.targetNode` matches the caller's bound `authentication.kubernetes.io/node-name`.
  - `hibernaut-spec-guard` (`hibernaut-spec-guard-binding`) blocks non-controller principals from creating `Hibernaut` CRs, modifying/removing `Hibernaut.spec`, or adding/modifying/deleting controller-owned `hibernaut.gke.io/*` annotations (except `hibernaut.gke.io/trigger-preemption` and `hibernaut.gke.io/purge-on-delete`), `kueue.x-k8s.io/*` annotations, or `hibernaut.gke.io/*` / `kueue.x-k8s.io/*` labels on `Hibernaut` CRs (protecting controller-locked GC/retention metadata such as `authorized-gc`, `recorded-gc-snapshots`, `expired-snapshot-id`, `owner-uid`, and mirrored retention overrides alongside `Hibernaut.status`).
- **Fail-Open Bypass of Unsafe, Slurm & Unsupported Multi-Pod Workloads:**
  - Pods with unsafe security settings, Slinky `NodeSet` / `slurmd` workers (`Warning SlurmUnsupported`), multi-Pod `PyTorchJob`s (unless opted into multi-node via `multiNode.enabled=true` and `hibernaut.gke.io/multi-node: "true"`), and `NonIndexed` multi-pod `Job`s with `independent-tasks: "true"` are bypassed fail-open at admission (`hibernaut.gke.io/bypassed: "true"`, `hibernaut_webhook_bypassed_total{reason}`) with zero `Hibernaut` CR creation, while GPU pods with `readOnlyRootFilesystem: true` are **supported** and same-namespace parent references enforce `blockOwnerDeletion: true` + `SpecFingerprint` anti-hijack verification (see [`docs/security-model.md`](./security-model.md)).
