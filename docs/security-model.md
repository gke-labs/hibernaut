# Security & Data-Handling Architecture Guide (`v0.2.2`)

This guide describes the trust boundaries, privileges, host changes, confinement controls, and data handling of Hibernaut (`hibernaut.gke.io/v1alpha1`) for security and platform engineering teams.

> [!IMPORTANT]
> **One installation is one trust domain.** `hibernaut-agent` runs as a privileged DaemonSet on GPU nodes. It can read and write every snapshot in the bucket (with `roles/storage.objectUser` and `roles/storage.bucketViewer`, or with the static S3 credentials from `storage.s3.credentialsSecretRef` in S3 mode) and holds the cluster's manifest HMAC key. Compromising one GPU node therefore compromises all snapshots of that cluster and bucket.
> - Deploy mutually untrusted tenants in separate GKE clusters, with separate snapshot buckets and separate HMAC Secrets.
> - Within one trust domain, dedicated GPU node pools (`agent.nodeSelector` plus taints) and per-team namespaces from [`hack/setup-tester-namespace.sh`](../hack/setup-tester-namespace.sh) isolate cooperative teams and keep `hibernaut-agent` off neighbor GPU pools. They do not isolate hostile tenants.
> - Use a dedicated minimal node service account with `GKE_METADATA`, never the Compute Engine default service account.

---

## 1. Blast Radius, Trust Domains & Node IAM Requirements

### 1.1 Cluster & Bucket Blast Radius
1. **Why Node Compromise Equals Cluster-Snapshot Compromise:**
   - Every `hibernaut-agent` Pod authenticates via Workload Identity Federation as `hibernaut-agent-sa` under the `W / O / A` bucket-set model: `roles/storage.objectUser` and `roles/storage.bucketViewer` across writable buckets `W` (`gcs.bucket`, `gcs.localBucket`, `gcs.bucketsByZone` values, and `gcs.bucketsByQueue` values), and `roles/storage.objectViewer` on retired owned buckets `O \ W` (`gcs.retiredBuckets`, where `hibernaut-controller-sa` keeps `roles/storage.objectUser` and `roles/storage.bucketViewer` to drain objects) and read-only peer buckets `A \ O` (`gcs.allowedBuckets` excluding `O`). See [Required Cloud Storage IAM by bucket set](./storage.md#required-cloud-storage-iam-by-bucket-set-w--o--a).
   - With `storage.provider: "s3"`, `hibernaut-controller` and `hibernaut-agent` instead authenticate with the static `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` (and optional `AWS_SESSION_TOKEN`) keys from the Kubernetes `Secret` named by `storage.s3.credentialsSecretRef` in `hibernaut-system` (injected as `secretKeyRef` environment variables only into those two components and never into workload Pods), so the same node-compromise blast radius covers the S3 snapshot bucket. Scope that key to the single snapshot bucket (object read, write, delete, and list), restrict read access to `Secrets` in `hibernaut-system`, and rotate it like any long-lived credential.
   - Every `hibernaut-agent` Pod also holds the cluster's `manifest-hmac-key` (`hibernaut-manifest-hmac` or `hibernaut-internal-auth`) to sign captured `gcs-index.json` manifests and verify manifests during pre-stage/restore.
   - Consequently, root/kernel compromise of one GPU node running `hibernaut-agent` allows reading, overwriting, or forging GCS snapshots for other workloads in that same cluster and bucket (even though Kubernetes CEL `ValidatingAdmissionPolicy` `hibernaut-agent-node-scope-status` blocks the compromised node's KSA from patching `hibernauts/status` for CRs on other nodes and grants zero Kubernetes RBAC write access to `Pods`, `Nodes`, `Jobs`, or `Secrets`).
2. **Mandatory Deployment Boundary Across Trust Domains:**
   - **Hostile or compliance-separated tenants:** Deploy **one GKE cluster + one regional GCS bucket + one independent HMAC Secret set per trust domain**. Never share `gcs.bucket`, `gcs.localBucket`, `gcs.bucketsByZone`, `gcs.bucketsByQueue`, `gcs.retiredBuckets`, `gcs.allowedBuckets`, or `hibernaut-manifest-hmac` across untrusted boundaries.
   - **Cooperative teams in one organization:** Share one `hibernaut-system` release, set `agent.nodeSelector` (`hibernaut-enabled: "true"`) so non-Hibernaut GPU node pools never run `hibernaut-agent`, keep `gcs.namespaceIsolation: true` and `gcs.requireSignedManifests: true` enabled, and onboard each team into a separate namespace via [`hack/setup-tester-namespace.sh`](../hack/setup-tester-namespace.sh) (`--iam-member <user@domain>` required, enforcing PSA `baseline` at `v1.33`, omitting `pods/ephemeralcontainers`, and scoping `Role` + `ResourceQuota` per namespace).

### 1.2 Narrowing Cloud Storage IAM with IAM Conditions & Optional Custom Role

While a dedicated snapshot bucket per trust domain is strongly recommended, operators who share a bucket with non-Hibernaut prefixes or want tighter object permissions can narrow the Workload Identity IAM bindings for `hibernaut-controller-sa` and `hibernaut-agent-sa`:

1. **Prefix-scoped IAM Conditions (`gs://<bucket>/<prefix>/*`):** Bind `roles/storage.objectUser` (or the custom role below) with an IAM Condition restricting object access to Hibernaut's `gcs.prefix` (default `hibernaut`):
   ```bash
   export PREFIX="hibernaut"
   for KSA in hibernaut-controller-sa hibernaut-agent-sa; do
     gcloud storage buckets add-iam-policy-binding "gs://${SNAPSHOT_BUCKET}" \
       --member="principal://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/subject/ns/hibernaut-system/sa/${KSA}" \
       --role="roles/storage.objectUser" \
       --condition="expression=resource.name.startsWith(\"projects/_/buckets/${SNAPSHOT_BUCKET}/objects/${PREFIX}/\"),title=hibernaut-prefix-only,description=Scope Hibernaut object access to ${PREFIX}/"
   done
   ```
   Keep `storage.objects.list` allowed on the bucket for `hibernaut-controller-sa` when using prefix-scoped conditions so periodic orphan sweeps and completion GC can list `hibernaut/ns/` and `hibernaut/workloads/` (for example by pairing the prefix condition with a minimal list permission or an optional custom role). On hierarchical namespace (HNS) or Zonal Rapid buckets, `roles/storage.objectUser` already includes `storage.folders.{create,delete,get,list,rename}` without `roles/storage.objectAdmin`, and prefix-scoped IAM Conditions should also allow `projects/_/buckets/${SNAPSHOT_BUCKET}/folders/${PREFIX}/`.
2. **Optional custom IAM role (instead of `roles/storage.objectUser`):** The default `roles/storage.objectUser` + `roles/storage.bucketViewer` pairing already drops `roles/storage.objectAdmin`'s four object IAM-policy and retention permissions (`storage.objects.getIamPolicy`, `storage.objects.setIamPolicy`, `storage.objects.setRetention`, `storage.objects.overrideUnlockedRetention`). If you want an even narrower binding (or want to avoid the `BETA`-stage `roles/storage.bucketViewer`), create a project-level custom role granting only the object permissions Hibernaut uses (`storage.objects.create`, `storage.objects.delete`, `storage.objects.get`, `storage.objects.list`, and `storage.objects.update` for atomic conditional overwrites; add `storage.folders.{create,delete,get,list,rename}` for HNS/Rapid buckets if needed; `storage.buckets.get` is optional, including for Zonal Rapid Storage detection):
   ```bash
   gcloud iam roles create hibernautSnapshotObjectOperator \
     --project="${PROJECT_ID}" \
     --title="Hibernaut Snapshot Object Operator" \
     --description="Minimal Cloud Storage object permissions for Hibernaut" \
     --permissions="storage.objects.create,storage.objects.delete,storage.objects.get,storage.objects.list,storage.objects.update" \
     --stage=GA
   ```
   Bind `projects/${PROJECT_ID}/roles/hibernautSnapshotObjectOperator` on `gs://${SNAPSHOT_BUCKET}` (optionally with the prefix IAM Condition above) instead of `roles/storage.objectUser`. For read-only peer buckets in `gcs.allowedBuckets` (MultiKueue), bind `roles/storage.objectViewer` scoped to the same prefix condition.

### 1.3 Mandatory Dedicated Minimal Node Service Account & `GKE_METADATA`
Never run Hibernaut GPU node pools (or GKE Node Auto-Provisioning defaults) with the Compute Engine `default` service account (`<PROJECT_NUMBER>-compute@developer.gserviceaccount.com`), which often carries legacy project-wide `roles/editor` permissions:
1. Create a dedicated minimal node IAM service account with only the GKE baseline node roles (`roles/logging.logWriter`, `roles/monitoring.metricWriter`, `roles/monitoring.viewer`, `roles/stackdriver.resourceMetadata.writer`, and `roles/autoscaling.metricsWriter`) plus `roles/artifactregistry.reader` on the container image repository. [Quickstart section 1.2](./quickstart.md) shows the commands.
2. Enable GKE Workload Identity Federation (`--workload-pool="${PROJECT_ID}.svc.id.goog"`) so node pools automatically enforce `--workload-metadata=GKE_METADATA`, preventing workload Pods from querying raw VM instance credentials on `169.254.169.254` and ensuring `hibernaut-controller` and `hibernaut-agent` authenticate via keyless STS token exchange (`workloadIdentity.requireWorkloadIdentity: true`).
3. Pass `--autoprovisioning-service-account="${NODE_SA}"` for GKE node auto-provisioning, which ComputeClass node pools use, and `--service-account="${NODE_SA}"` on manual node pools.

---

## 2. Exact Component Privileges, `hostPath` Mounts & Host Mutations

### 2.1 Component Privilege Separation

| Component | Runtime Identity & Linux Capabilities | Kubernetes RBAC Scope | Primary Responsibility |
| :--- | :--- | :--- | :--- |
| **`hibernaut-controller`** (`Deployment`, `2` HA replicas in `hibernaut-system`) | Non-root (`65532:65532`), `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, `RuntimeDefault` seccomp; preferred anti-affinity off Spot and GPU nodes. | Reads/writes `Hibernaut` CRs (sole principal allowed by `hibernaut-spec-guard` to create CRs or mutate `Hibernaut.spec`); watches `Pods`, `Nodes`, `Jobs`, `JobSets`, `PyTorchJobs`, `StatefulSets`, `Deployments`, `ReplicaSets`, Kueue `Workloads`; reads `LocalQueues` (`get`/`list`/`watch` plus `update` [never `patch`] strictly for MultiKueue / `cross-cluster` stockout cooldowns when `controller.multiKueueStockoutHold.enabled=true`; read-only `get`/`list`/`watch` when `false`, emitting `Warning StockoutHoldReleaseFailed` on `403` if downgraded mid-hold); Secret access restricted by `resourceNames` in `hibernaut-system`. | Pod admission mutation (`/mutate-pods`), live owner-chain + `SpecFingerprint` verification, fail-open unsupported-pod bypass, `TokenReview`-verified `/internal/agent-action` proxy, stale-CRD `/status` schema detection (`StaleHibernautCRDSchema`), Capacity Advisor scoring, and GCS `N-1` / finalizer / orphan GC. |
| **`hibernaut-agent`** (`DaemonSet` on GPU nodes matching `agent.nodeSelector`) | `privileged: true`, `readOnlyRootFilesystem: true`, `hostPID: true`, `hostNetwork: true` (listeners bound to `127.0.0.1:18443` and `127.0.0.1:2113` unless `metrics.bindAllInterfaces` or `metrics.podMonitoring.enabled` is set), `priorityClassName: system-node-critical`. Required by Linux CRIU (`ptrace`, `process_vm_readv`, namespace FDs), `cgroup v2` freeze/memcg, and NVIDIA `cuda-checkpoint`. | **Zero Kubernetes write permissions** on `Nodes`, `Pods`, `Jobs`, `Deployments`, `ReplicaSets`, or `Secrets` (`hibernaut-agent-role`). Reads `Pods`/`Nodes`/`Hibernauts`/`Deployments`/`ReplicaSets`/Kueue `Workloads` (`Events` `create` only) and updates `hibernauts/status` (`get`/`update`, no `patch`) **only** for CRs fenced to its bound node via CEL `ValidatingAdmissionPolicy`. | `500 ms` GCE preemption detection (enabled under `storage.provider: "gcs"`; disabled under `storage.provider: "s3"`), authenticated `/prestop` handler, non-cooperative CUDA + CRIU checkpoint/restore on unprivileged GPU Pods, sharded object-store streaming, and local `/checkpoints` + `/ephemeral-staging` management. |
| **`hibernaut-agent-cpu`** (`DaemonSet` on labeled `amd64`/`linux` non-GPU/non-TPU nodes matching `merge(agent.nodeSelector, {"hibernaut-enabled": "true"})`) | Same single image/digest and `hibernaut-agent-sa` identity as `hibernaut-agent` (`HIBERNAUT_NODE_CLASS=cpu`, `privileged: true`, `readOnlyRootFilesystem: true`, `hostPID: true`, `hostNetwork: true`, `system-node-critical`), with **zero `/usr/local/nvidia` hostPath mount** (`9` `hostPath` volumes instead of `10`). Schedules `0` Pods until an `amd64`/`linux` non-GPU/non-TPU pool is explicitly labeled `hibernaut-enabled=true`. | Shares `hibernaut-agent-sa` and `hibernaut-agent-role` (same zero-write Pod/Node/Job/Secret posture, node-fenced CEL `hibernauts/status` VAP, `TokenReview` `/internal/agent-action`, and `hibernaut-critical-pods-quota`). | GCE Spot preemption detection (120 s notice on GKE 1.35 or later, or the 30 s default), authenticated `/prestop` handler, and CPU-only CRIU checkpoint/restore for opted-in 0-GPU x86_64 Pods. |
| **`Injected hibernaut-*-init` Containers** (`cuinterpose-init`, `control-init`, `restore-init`) | Non-root (`65532:65532`), `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`. Zero `hostPath` volumes on workload Pods. | None (writes only into Pod-private `emptyDir` volumes `/snapshot-control` and `/tmp/snapshot-cuda`). | Stages pure CUDA-only `libcuinterpose*.so`, `cuinterpose-launch`, or `snapshot-restore-proxy` into Pod-private `emptyDir`s before main container start. |

> **Node-label trust boundary for `hibernaut-enabled`:** `hibernaut-enabled` is intentionally not under the `node-restriction.kubernetes.io/` prefix because GKE Warden forbids `node-restriction.kubernetes.io/` keys in `ComputeClass` `spec.nodePoolConfig.nodeLabels`. This places `hibernaut-enabled` in the same node-label trust boundary as `nvidia.com/gpu.present` on GPU nodes: a compromised kubelet (under Kubernetes `NodeRestriction`) or any principal permitted to label `Node` objects can add `hibernaut-enabled=true` to an `amd64`/`linux` node and schedule `hibernaut-agent-cpu` there. This is consistent with Hibernaut's one-cluster-one-trust-domain model in [Section 1.1](#11-cluster--bucket-blast-radius).

> **Why Default Installs Grant `update` on `kueue.x-k8s.io/localqueues` (and How Single-Cluster Installs Opt Out):** By default (`controller.multiKueueStockoutHold.enabled: true`), `ClusterRole/hibernaut-controller-role` includes cluster-wide `update` alongside `get`/`list`/`watch` (never `patch`) on `kueue.x-k8s.io/localqueues` so MultiKueue worker clusters work turnkey without a manual RBAC re-upgrade when regional Spot capacity stocks out. At runtime, `hibernaut-controller` writes `LocalQueue` `stopPolicy: Hold` **only** when a Kueue workload carries `kueue.x-k8s.io/multikueue-origin` or `hibernaut.gke.io/cross-cluster: "true"` (never modifying single-cluster Kueue `LocalQueue`s unless a user explicitly sets cross-cluster metadata). On strictly single-cluster deployments that never use MultiKueue and prefer minimal RBAC, pass `--set controller.multiKueueStockoutHold.enabled=false` to restrict `localqueues` RBAC to read-only `get`/`list`/`watch`.

### 2.2 Exact `hibernaut-agent` `hostPath` Volume Inventory (`10` Volumes: `6` `ro`, `4` `rw`)

`hibernaut-agent` mounts a container-private `/run` (`emptyDir: Memory`), `/var/criu-work` (`emptyDir`), `/tmp` (`emptyDir`), `/dev/shm` (`emptyDir: Memory`), `/ephemeral-staging` (`emptyDir` when `agent.ephemeralStaging.enabled=true`), optional projected KSA token `wi-ksa-token` (`ro`), and the exact **10 `hostPath` volumes** below (never mounting host `/var/run` with `Bidirectional` propagation). The companion `hibernaut-agent-cpu` DaemonSet omits volume #2 (`nvidia-install-dir-host` / `/usr/local/nvidia`) completely, mounting only the remaining **9 `hostPath` volumes**:

| # | Volume Name | Host Path | Container Mount Path | Mode (`v0.2.2`) | `mountPropagation` | Purpose |
| :-: | :--- | :--- | :--- | :---: | :---: | :--- |
| 1 | `checkpoints` | `/var/lib/hibernaut/checkpoints` (`DirectoryOrCreate`) | `/checkpoints` | **`rw`** | `HostToContainer` | Node-local `0700` `huge=always` `tmpfs` staging for CRIU metadata, `CuInterpose` carriers, and `LiveTail`/restore chunks. |
| 2 | `nvidia-install-dir-host` | `/home/kubernetes/bin/nvidia` *(default; configurable via `agent.nvidiaDriverHostPath`)* | `/usr/local/nvidia` | **`ro`** | `HostToContainer` | Host NVIDIA driver libraries (`libcuda.so.1`, `R570+` / `R580+` on GKE) and `cuda-checkpoint` utility verified by `(st_dev, st_ino)`. |
| 3 | `host-proc` | `/proc` | `/host/proc` | **`ro`** | `None` | Host PID resolution, `/proc/<pid>/stat` `starttime` verification, and container namespace FDs. Mounted `readOnly: true` in Helm; agent startup inspects `/proc/self/mountinfo` and logs an explicit `WARNING` if `/host/proc` is mounted read-write. |
| 4 | `containerd-sock` | `/run/containerd` | `/run/containerd` | **`rw`** | `None` | Access to `/run/containerd/containerd.sock` for CRI container ID, rootfs, and task inspection. |
| 5 | `hibernaut-run` | `/run/hibernaut` (`DirectoryOrCreate`) | `/run/hibernaut` | **`rw`** | `None` | Crash-safe persistence of `paused-nvml-collectors.json` `(pid, starttime)` state, frozen pod-slice markers, and elevated `memory.max` / `memory.high` cgroup markers across agent restarts. |
| 6 | `runtime-storage` | `/var/lib/containerd` | `/var/lib/containerd` | **`ro`** | `None` | Read-only inspection of containerd OverlayFS snapshotter `upperdir` paths during checkpoint capture. |
| 7 | `kubelet-pods` | `/var/lib/kubelet/pods` | `/var/lib/kubelet/pods` | **`ro`** | `None` | Read-only resolution of Pod-local `emptyDir` and externalized CSI volume paths on the node. |
| 8 | `kubelet-pod-resources` | `/var/lib/kubelet/pod-resources` | `/var/lib/kubelet/pod-resources` | **`ro`** | `None` | Read-only `kubelet.sock` `PodResources` gRPC lookup mapping container GPUs (`nvidia0`..`nvidiaN`) to physical GPU UUIDs. |
| 9 | `securityfs` | `/sys/kernel/security` | `/sys/kernel/security` | **`ro`** | `None` | Read-only AppArmor LSM profile inspection required for CRIU checkpoint/restore on `UBUNTU_CONTAINERD`. |
| 10 | `host-cgroup` | `/sys/fs/cgroup` | `/sys/fs/cgroup` | **`rw`** | `None` | Unified Linux `cgroup v2` hierarchy control (`cgroup.freeze`, `cgroup.events`, `cgroup.kill`, proactive `memory.reclaim` clean page-cache reclaim, and crash-safe disk-marker-backed temporary `memory.max` / `memory.high` elevation during capture evacuation and warm restore). |

### 2.3 Exact Host Filesystem & Cgroup Mutations
With `agent.autoPatchKubelet: false` (default; `/home/kubernetes/kubelet-config.yaml` is **never** modified and `kubelet` is **never** restarted), `hibernaut-agent` performs only the following **3** host filesystem mutations plus bounded `cgroup v2` control writes on GPU nodes where it runs (`hibernaut-agent-cpu` performs the same mutations on labeled CPU-only nodes):
1. **`4` Kubelet Seccomp Profiles (`/var/lib/kubelet/seccomp/profiles/`):** Writes `hibernaut-runtime-default.json` (merged containerd `RuntimeDefault` filter plus `ENOSYS`/`EPERM` blocks on `io_uring_setup` and Intel AMX `arch_prctl(0x1023)` so process state stays CRIU-checkpointable), `hibernaut-criu.json`, `criu-seccomp.json`, and `block-iouring.json` atomically (`0644`).
2. **Rolling-Upgrade Binary Staging Mount (`/var/lib/hibernaut/bin`):** Creates `/var/lib/hibernaut/bin` and bind-remounts it with **`exec,nosuid,nodev`** for rolling-upgrade compatibility (`snapshot-restore-proxy` and `snapshot-cuda` artifacts; newly admitted Pods stage binaries via non-root `initContainer`s into Pod-private `emptyDir`s and never mount `/var/lib/hibernaut/bin`).
3. **Host `systemd-logind` Shutdown Inhibitor Drop-In (`/etc/systemd/logind.conf.d/99-zz-hibernaut.conf`):** Writes `[Login]\nInhibitDelayMaxSec=150s\n` (`0644`) and reloads `systemd-logind` so `GracefulNodeShutdown` (`120 s` kubelet total shutdown grace / `5 s` critical-pod grace) is never truncated by systemd's default `5 s` inhibitor cap.
4. **Host `cgroup v2` Control & Crash-Safe Memory Accounting Writes (`/sys/fs/cgroup`):** Writes `cgroup.freeze` / `cgroup.kill` on managed container/pod-slice scopes, writes `memory.reclaim` (`swappiness=0`) to proactively reclaim clean `active_file` page cache before capture headroom checks, and temporarily elevates Pod-slice and container `memory.max` / `memory.high` when `agent.relaxMemcgOnEvacuate: true` after persisting an atomic disk marker (reconciled on `hibernaut-agent` startup and unwound after cancelling active restores on `SIGTERM` shutdown, with restore-side `neededBytes` bounded from committed `SnapshotIndex` / `manifest.yaml` bytes plus bounce headroom).

---

## 3. `v0.2.2` Capture & Restore Confinement Architecture

### 3.1 Exact Capture & Restore Confinement Controls
1. **Post-Dump Cgroup Re-Freeze, FD-Pinned `openat2` Capture & Confined `O_PATH` `syncfs`:**
   - Immediately after `criu dump` returns (including Hop-2+ `snapshot-restore-proxy` PID 1 and multi-cgroup Pods where `SeizeBarrierThawOptions` thaws cgroups mid-dump before `compel_infect`), `hibernaut-agent` explicitly attempts best-effort re-freeze of `HostCgroupPath` and all `AgentFreezeCgroupPaths` (logging a warning if any cgroup write fails) and holds them frozen while it archives the container layer and the Pod-local `emptyDir` volumes.
   - The agent opens the container `upperDir` once via `openat2` (`RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS`), passes `/proc/self/fd/3` to `tar -cf`, filters out `BindMountDests`, `/var/criu-work`, and `/tmp/cuinterpose-*.sock`, and appends any `Keep` entries in-process in Go `archive/tar`: it opens each entry with `openat2` (`O_PATH | O_NOFOLLOW`), checks with `fstat` that it is a regular file or directory (`S_IFREG || S_IFDIR`), and then reopens `/proc/self/fd/<pfd>` with `O_RDONLY | O_NONBLOCK`, always with `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS | RESOLVE_NO_XDEV`.
   - Pre-commit `syncfs(2)` resolves externalized writable CSI mounts inside the container root via `openat2` (`O_PATH | O_NOFOLLOW | O_CLOEXEC`, `RESOLVE_IN_ROOT | RESOLVE_NO_MAGICLINKS`), verifies `S_IFDIR || S_IFREG` (never blocking on FIFOs or opening device nodes) and `statx(STATX_MNT_ID) != rootfsMntID` before reopening `/proc/self/fd/<pfd>` (`O_RDONLY | O_NONBLOCK | O_CLOEXEC`), and skips `HostPath` mounts using canonical `mountinfo` mount sources.
2. **Agent-Rooted `criu restore`, Non-Dumpable `cuinterpose-coordinator` & Zero Container `/` Dynamic Linker Execution:**
   - Static `/usr/local/libexec/criu-agent-nsenter` enters placeholder `uts`, `ipc`, `net`, and `pid` namespaces while keeping static `CGO_ENABLED=0` `/snapshot-binaries/nsrestore` (`--host-cgroup-fd >= 3` verified `S_IFDIR`) inside a private recursive one-way (downstream-only) mount-propagation clone of `hibernaut-agent`'s read-only `/` (with a fresh target-`pidns` `/proc` mounted via `fsopen`/`fsmount` + `move_mount`).
   - `nsrestore` launches patched `criu` (built from upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, post-`v4.2.1`, `v4.2.1-dev`) via static `/snapshot-binaries/criu-pinned-exec` (`ld-linux-x86-64.so.2 --inhibit-cache --inhibit-rpath ""`). Dynamic linking, sealed `memfd` `criu.conf` parsing, `lsm_check_opts()`, `cr_plugin_init(CR_PLUGIN_STAGE__RESTORE)` (`dlopen` of `/snapshot-binaries/criu-plugins/snapshot_inet_remap.so`), and `inherit_fd_move_to_fdstore()` all complete inside `hibernaut-agent`'s read-only `/` before `cr_restore_tasks()` verifies `opts.network_lock_method == NETWORK_LOCK_SKIP` fail-closed and `setns`es into the pre-prepared `StagingMntNS` (`HIBERNAUT_RESTORE_MNTNS_FD`).
   - When spawning static `musl` `cuinterpose-coordinator`, `criu-agent-nsenter` retains a guard capability not held by default container root alongside `CAP_DAC_OVERRIDE` across `execve`, and `cuinterpose-coordinator` drops that guard capability immediately after `prctl(PR_SET_DUMPABLE, 0)` succeeds (`CapEff == 0x2` [`CAP_DAC_OVERRIDE`] and `Dumpable == 0`), closing any `execve` dumpable window. **Zero dynamic linker (`ld-linux` / `dlopen`) or shell invocations ever execute inside workload container `/`.**
3. **Host-Authoritative `(st_dev, st_ino)` `EmptyDirDests` Extraction, `nsrestore --extract-criu-tmpfs-fd` via `fexecve`, Mode/Xattr Stripping & Removal of `/snapshot-binaries/tar`:**
   - `/snapshot-binaries/tar` is removed from `/snapshot-binaries`, and `/var/criu-work` is unconditionally hard-blocked in `builtinContainerMounts`.
   - Writable container overlay and Pod-local `emptyDir` archives (`rootfs-diff.tar`) extract in-process in pure Go using `archive/tar` + `openat2` (`RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS | RESOLVE_NO_XDEV` inside verified mounts, `RESOLVE_IN_ROOT | RESOLVE_NO_MAGICLINKS | RESOLVE_NO_XDEV` for container-rootfs parent symlinks such as `/var/run -> /run`, and `O_NOFOLLOW` on mount entries and crossed non-rootfs mounts), discovering writable Pod-local `emptyDir` directory mounts from replacement-Pod kubelet ground truth (disk-backed `emptyDir`, `emptyDir: {medium: Memory}`, nested `emptyDir`s under RWO/RWX/NFS/FUSE/RO PVCs, `emptyDir` directory `subPath` mounts, and image-layer `/var/run -> /run` symlinks, intersected with `manifest.Overlay.EmptyDirDests`), pinning each verified mountpoint by kernel `(st_dev, st_ino)` + `STATX_MNT_ID`, and classifying paths by longest-covering mount (refusing `ext4`/`xfs` CSI PVCs, non-`emptyDir` `tmpfs` mounts, `hostPath` mounts, and archive-created or non-rootfs symlink traversal).
   - CRIU `tmpfs` mount archives (`/dev/shm` and in-container `tmpfs` mounts) restore by invoking static `nsrestore --extract-criu-tmpfs-fd` via **`fexecve`** on a pre-opened regular-file agent-rootfs descriptor, and CRIU's `cr_system` helper fails closed inside `StagingMntNS` with zero shell or external `tar` binary execution. Warm restore strips **`setuid`, `setgid`, and `security.capability` xattrs** on runtime-created files in **both** container rootfs `upperdir` and `/dev/shm`, and fails closed if `/dev/shm` contains device nodes or hardlinks to symlinks, or if `/tmp` is a symlink.
4. **Agent-Side `cgyard`, Mode `0700` `O_NOFOLLOW` `mnt_roots`, Zero `/tmp/snapshot-binaries` Mounts & `/tmp/snapshot-cuda` Surface:**
   - CRIU's temporary cgroup yard (`.criu.cgyard.*`) is created and managed on the **agent side** rather than inside container-writable `/var/criu-work` or `/tmp`, and CRIU's temporary mount-tree staging root (`mnt_roots`) uses mode **`0700`** with **`O_NOFOLLOW`** traversal.
   - `hibernaut-agent` never mounts `/tmp/snapshot-binaries`, `/tmp/checkpoint`, or `/tmp/pagebroker` into workload containers (`0` host bind mounts on non-`CuInterpose` restores). When `manifest.CuInterpose != nil`, `mount_snapshot_cuda` mounts only read-only `/tmp/snapshot-cuda` (`MS_BIND | MS_RDONLY | MS_NOSUID | MS_NODEV`) with `lock_tmp = 0` (`0` `EXDEV` on cross-`/tmp` `rename()`/`link()`, with conditional `StagingMntNS` `/tmp` self-bind only for legacy checkpoints carrying `ExtMnt["/tmp"]`).
5. **Host-Rootfs `cuda-checkpoint-helper`, Synchronous Release IPC & Fail-Closed Pre-Unquiesce Cgroup Kill:**
   - The CUDA restore steps run entirely inside `hibernaut-agent`'s read-only `/` (`/usr/local/bin/cuda-checkpoint-helper` against the `(st_dev, st_ino)`-verified `/usr/local/nvidia/lib64/libcuda.so.1`) over a structured JSON IPC pipe.
   - On success, `hibernaut-agent` detaches `ptrace` and sends an explicit IPC acknowledgment that `nsrestore` waits for before `SIGCONT` resumes the stopped tasks. On any CUDA restore error, a negative release message, or an unexpected pipe EOF, `hibernaut-agent` kills the leaf container cgroup **before** it releases the quiesced processes.
6. **Permanent `MS_RDONLY` `/proc/sys` & Pod-Slice Cgroup Freeze During `/proc` Alignment:**
   - `/proc/sys` remains `MS_RDONLY` at all times. Only CRIU's container-namespaced sysctl allowlist (`kernel/ns_last_pid`, `kernel/shm*`, `kernel/msg*`, `kernel/sem*`, `kernel/hostname`, `kernel/domainname`, and `fs/mqueue/{queues_max,msg_max,msgsize_max,msg_default,msgsize_default}`, verified against the upstream CRIU `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b` source tree during `Dockerfile` build) is temporarily file-bind-mounted `rw` while tasks are stopped/frozen (`LeaveStopped=true`) and detached via `MNT_DETACH | UMOUNT_NOFOLLOW` before unfreeze, failing closed via leaf-container `cgroup.kill`.
   - Before it detaches or re-attaches `/proc`, the agent freezes the target workload leaf cgroup and all sibling and ephemeral container leaf cgroups under the Pod `.slice` (`cgroup.freeze = 1` with a `cgroup.events` `frozen 1` barrier and host-side crash recovery), and it verifies the `/proc` submounts and baseline OCI `/proc` masks before thaw.

### 3.2 What Unprivileged Docker Build Checks Prove vs. Live GKE Confinement Gates
Build-time checks run without `CAP_SYS_ADMIN` or `CAP_CHECKPOINT_RESTORE`, so they cannot prove kernel-level confinement on their own. Hibernaut therefore pairs build-stage verification with live kernel verification on GKE:
- **Unprivileged Docker Build-Stage Verification (`Dockerfile` + [`hack/test-criu-confinement.sh`](../hack/test-criu-confinement.sh)):**
  - **ELF & Dynamic Loader Confinement:** Verifies static `nsrestore`, `cuinterpose-coordinator`, `criu-pinned-exec`, and `criu-agent-nsenter` carry no `PT_INTERP` header, verifies `criu` and `cuda-checkpoint-helper` request the bundled `/tmp/snapshot-binaries/libc/ld-linux-x86-64.so.2` `PT_INTERP`, verifies `criu`, `cuda-checkpoint-helper`, and `snapshot_inet_remap.so` carry `DT_RUNPATH` (zero `DT_RPATH`) pointing to `/tmp/snapshot-binaries/{libc,lib}`, verifies `libcuinterpose.so` exports strictly the pure CUDA-only symbol surface (`frontend_surface_test.go`), and verifies the CRIU sysctl allowlist against CRIU source (`hack/verify-criu-sysctls.py`).
  - **Pre-`setns` CRIU & `nsrestore` Behavioral Checks (`test-criu-confinement.sh`):** Using a build-only `LD_PRELOAD` test shim (`libcriu_test_build_shim.so`, never copied into the runtime image) so CRIU reaches `cr_restore_tasks()` inside unprivileged `docker build`, verifies `HIBERNAUT_TMPFS_HELPER_FD` numeric parse and `S_ISREG` regular-file enforcement (rejecting `notanumber`, directory FDs, and pipe FDs), `LD_PRELOAD` / `cr_plugin_init` plugin initialization ordering ahead of `HIBERNAUT_RESTORE_MNTNS_FD`, `NETWORK_LOCK_SKIP` enforcement in `inventory.img`, `PATH` `tar`/`gzip` non-execution up to the `setns` boundary, and static `nsrestore --extract-criu-tmpfs-fd` extraction with `setuid`/`setgid` stripping.
- **Live GKE Single-Digest Kernel Verification (`CAP_SYS_ADMIN` / `UBUNTU_CONTAINERD` `6.8` & `COS_CONTAINERD` `6.18`):**
  - Proves **post-`setns` mount-root confinement inside `StagingMntNS`** across real multi-hop GPU container restores (`0` `/tmp/snapshot-binaries` mounts, `(st_dev, st_ino)` mount provenance, `0700` `O_NOFOLLOW` `mnt_roots`, and `/var/run/scratch` vs CSI PVC confinement) and proves **kernel `exec` `CapEff` tripwire non-execution** (confirming zero host-privileged container binary execution across both Ubuntu `6.8` and COS `6.18` kernels).

### 3.3 Two-Layer Workload Bypass & Refusal
Opted-in workload Pods matching any unsafe criterion are **bypassed fail-open at admission** (`hibernaut-controller` stamps `hibernaut.gke.io/bypassed: "true"`, strips internal `hibernaut.gke.io/*` state annotations, emits a Warning `Event` + `hibernaut_webhook_bypassed_total{reason}`, and creates zero `Hibernaut` CRs) and **refused fail-closed at runtime** by `hibernaut-agent`:
- `securityContext.privileged: true` on any container, initContainer, or ephemeralContainer (`Warning PrivilegedUnsupported`).
- `hostNetwork: true`, `hostPID: true`, or `hostIPC: true` on the workload Pod (`Warning HostNamespaceUnsupported`).
- `spec.shareProcessNamespace: true` or any `volumes[].hostPath`.
- Unsafe `volumeMounts` at `/`, `/etc`, `/etc/ld.so.*`, `/var`, `/var/criu-work`, `/snapshot-control`, `/spot-bin`, or user-defined `/tmp` / `/tmp/*` mounts, or reserved Hibernaut volume names (`hibernaut-tmp*`, `hibernaut-criu-work*`, `snapshot-control`, `snapshot-cuda`, `hibernaut-cuinterpose`, `spot-bin`), while allowing harmless sibling mounts (`/etc/localtime`, `/etc/ssl/certs`, `/etc/pki`, `/etc/hosts`, `/etc/resolv.conf`) and supporting `readOnlyRootFilesystem: true` GPU Pods via isolated per-container `hibernaut-tmp*` and `hibernaut-criu-work*` `emptyDir`s.
- Elevated Linux capabilities (`SYS_ADMIN`, `SYS_PTRACE`, `SYS_RAWIO`, `DAC_READ_SEARCH`, `ALL`), `procMount: Unmasked`, `seccompProfile.type: Unconfined` or custom non-Hibernaut `seccompProfile.type: Localhost`, active `spec.ephemeralContainers`, or reserved `hostPort`s `18443` / `2113`. On a Pass-2 (`IfNeeded`) reinvocation bypass, unwinding restores pod-level `seccompProfile.type: RuntimeDefault` even if the Pod originally omitted `seccompProfile` (explicit `Unconfined` Pods are already bypassed before Pass 1).
- Slinky Slurm `NodeSet` / `slurmd` Pods (`Warning SlurmUnsupported`), multi-pod gang jobs, multi-Pod `PyTorchJob`s, multi-worker `LeaderWorkerSet` gangs (`LWS_GROUP_SIZE > 1` or the `leaderworkerset.sigs.k8s.io/size > 1` annotation, with label compatibility fallback), or `NonIndexed` `independent-tasks` jobs (`Warning MultiNodeUnsupported`), and bare Pods without `hibernaut.gke.io/workload-key` or `kueue.x-k8s.io/pod-group-name`, unsupported built-in controllers (`DaemonSet`, standalone `ReplicaSet`, and `Deployment` with `replicas > 1` or `maxSurge > 0`), `StatefulSet` without `allow-statefulset` (excluding native single-worker `LeaderWorkerSet` with `size: 1`), or Pods that fail the live owner check (`blockOwnerDeletion: true`, owner UID, and Pod template fingerprint) (`Warning UnsupportedWorkload`).
- `spec.runtimeClassName` outside unset, `""`, exact `"runc"`, or an explicit entry in `controller.allowedRuntimeClasses` (including `"nvidia"`, `"gvisor"`, and `"kata"` by default), or a live containerd `Runtime.Name` other than `io.containerd.runc.v2` on the agent (`Warning RuntimeClassUnsupported`; agent fails closed on inspection errors for custom `allowedRuntimeClasses`).
- RDMA-attached Pods (`Warning RDMAUnsupported`), KubeRay `RayCluster` and `RayJob` Pods (`Warning RayUnsupported`), Cloud TPU Pods (`Warning TPUUnsupported`), 0-GPU Pods without a labeled CPU pool or eligible CPU-only ComputeClass (`Warning CPUOnlyUnsupported`), Pods with `--nnodes > 1` (`Warning MultiNodeUnsupported`), and a second active Pod on an already-bound workload key (`Warning WorkloadKeyCollision`).

---

## 4. Control-Plane Authentication, Admission Fencing & K8s `1.34+` PSA

### 4.1 Why `preStop.httpGet` (`127.0.0.1:18443`) & PSA `enforce-version: v1.33` Are Used (and `KEP-4940` SSRF Risk)
1. **Why `preStop.httpGet` Instead of `preStop.exec`:**
   - A `lifecycle.preStop.exec` hook executes `runc exec` **inside** the workload container's PID namespace, mount namespace, and leaf `cgroup v2` right as preemption fires. That spawned helper process holds open stdio pipes to `containerd`/`kubelet`, runs outside `CuInterpose`, and races `cgroup.freeze = 1`, `cuda-checkpoint`, and `criu dump`, breaking clean process-tree serialization and causing post-restore deadlocks or orphan `exec` tasks.
   - By contrast, `kubelet` executes `lifecycle.preStop.httpGet` (`http://127.0.0.1:18443/prestop`) **directly from the host network stack**, spawning **zero processes inside the workload container's PID namespace or cgroup** while holding `SIGTERM` until `hibernaut-agent` finishes streaming the checkpoint to GCS.
2. **Why `KEP-4940` Restricted Probe/Hook `host` Fields & Why `enforce-version: v1.33` Carries a Blind SSRF Residual:**
   - Kubernetes `1.34` (`KEP-4940`) prohibited setting `httpGet.host` and `tcpSocket.host` (including `127.0.0.1`) on `livenessProbe`, `readinessProbe`, `startupProbe`, and `lifecycle` hooks under Pod Security Admission `baseline` `v1.34+` (`baseline:latest`) **because `kubelet` originates `httpGet` and `tcpSocket` probes from the node host network namespace**. Allowing arbitrary `host` values lets a Pod instruct `kubelet` to make node-originated blind HTTP/TCP requests (blind SSRF against node-local `127.0.0.1` listeners, link-local services, or VPC endpoints) while bypassing Pod `NetworkPolicy` egress enforcement.
   - Setting `pod-security.kubernetes.io/enforce: baseline` paired with `pod-security.kubernetes.io/enforce-version: v1.33` (and `warn: restricted`, `audit: restricted`, configured automatically by [`hack/setup-tester-namespace.sh`](../hack/setup-tester-namespace.sh)) allows Hibernaut's injected `httpGet.host: "127.0.0.1"` `preStop` hook while enforcing every `baseline` host/container isolation control (`privileged`, `hostNetwork`/`hostPID`/`hostIPC`, `hostPath`, `hostPorts`, Linux capabilities, `procMount`, `seccompProfile`, and `sysctls`).
   - **Namespace-Wide Residual & Optional Admission Mitigation:** Because PSA `enforce-version: v1.33` applies to the entire namespace, Pods in that namespace can set `httpGet.host` or `tcpSocket.host` on probes/hooks, permitting node-originated blind SSRF and `NetworkPolicy` egress bypass unless restricted by an admission policy (such as a `ValidatingAdmissionPolicy` denying non-empty `httpGet.host` / `tcpSocket.host` on probes and user lifecycle hooks except `127.0.0.1:18443/prestop` on Hibernaut-injected Pods).

### 4.2 `/prestop` `HMAC-v1`, `TokenReview` Proxy & CEL `ValidatingAdmissionPolicy` Fencing
- **Authenticated `/prestop` + Live Deletion Quorum Check:** `hibernaut-controller` mints a per-Pod `X-Hibernaut-Prestop-Token` (`hmac-v1` over `(namespace, migrationName, prestopNonce)`). `hibernaut-agent` verifies the HMAC in constant time and never trusts the token alone as proof of deletion: if informer cache shows `DeletionTimestamp == nil` without host shutdown, it performs a `2 s` live `Pods(ns).Get` against `kube-apiserver` (`PrestopLiveGetFailed` on failure).
- **Node-Scoped Controller Proxy (`POST /internal/agent-action`):** Node cordon/uncordon, two-phase Pod disown/delete, and Pod restore metadata updates traverse TLS 1.2+ to `hibernaut-controller`, which verifies the caller's KSA token via `TokenReview` (`authentication.kubernetes.io/node-name`) against live `Node.Name` / `Pod.spec.nodeName`.
- **Three Chart-Managed CEL `ValidatingAdmissionPolicy` Guards & CRD `spec` Immutability:**
  1. `hibernaut-agent-node-scope-status` restricts `hibernaut-agent-sa` `hibernauts/status` updates strictly to CRs whose `status.currentNode` or `status.targetNode` matches the agent's bound node.
  2. `hibernaut-pod-annotation-guard` blocks non-system principals from spoofing or mutating internal `hibernaut.gke.io/*` or `nvidia.com/*` snapshot metadata on `Pod` objects.
  3. `hibernaut-spec-guard` (paired with root `required: ["spec"]` and `x-kubernetes-validations` CEL rules on `crds/hibernauts.yaml`) enforces two CEL rules: first, **only** `system:serviceaccount:<release-ns>:hibernaut-controller-sa` may `CREATE` a `Hibernaut` CR or mutate `object.spec` (`has(oldObject.spec) && has(object.spec) && object.spec == oldObject.spec` required for all other callers); second, **only** `hibernaut-controller-sa` may add, modify, or delete controller-owned `hibernaut.gke.io/*` annotations (except user-triggerable `hibernaut.gke.io/trigger-preemption` and `hibernaut.gke.io/purge-on-delete`), `kueue.x-k8s.io/*` annotations, or `hibernaut.gke.io/*` / `kueue.x-k8s.io/*` labels on `Hibernaut` CRs. GC and retention metadata span `Hibernaut.status` (`status.{abandonedSnapshots,gcFirstFailedAt,hydratedStateUID,lastSnapshotCreatedAt,previousSnapshotCreatedAt}`) plus controller-locked `Hibernaut.metadata.annotations` (`hibernaut.gke.io/authorized-gc`, `hibernaut.gke.io/recorded-gc-snapshots`, `hibernaut.gke.io/expired-snapshot-id`, `hibernaut.gke.io/owner-uid`, and mirrored retention overrides `hibernaut.gke.io/max-fallback-snapshots`, `hibernaut.gke.io/max-snapshot-age`, and `hibernaut.gke.io/orphan-grace-period`). Custom controllers that trigger manual checkpoints via `hibernaut.gke.io/trigger-preemption: "true"` can bind the minimal namespaced `Role` in [`examples/manual-trigger-rbac.yaml`](../examples/manual-trigger-rbac.yaml) (zero cluster-wide rights and zero `hibernauts/status` or Pod-annotation write access; see [`preemption.md`](./preemption.md#manual-checkpoint-trigger-for-custom-controllers)).

### 4.3 Admission Webhook `failurePolicy: Fail` Coupling & Recovery

`MutatingWebhookConfiguration/z-hibernaut-webhook` intentionally sets `failurePolicy: Fail` (`timeoutSeconds: 29`, `sideEffects: NoneOnDryRun`, `reinvocationPolicy: IfNeeded`) so an opted-in Pod cannot silently bypass checkpoint injection or `Hibernaut` CR creation during a transient control-plane disruption.

- **Blast-radius scoping:** The webhook uses `objectSelector: {matchLabels: {"hibernaut.gke.io/enabled": "true"}}` on namespaced `Pod` `CREATE` requests only. Unlabeled Pods and `kube-system` / `hibernaut-system` Pods never invoke the webhook and continue creating normally even if all controller replicas are unavailable.
- **Control-plane coupling:** If every `hibernaut-controller` replica is unreachable or scaled to zero while `z-hibernaut-webhook` exists, `kube-apiserver` rejects new `Pod` creations carrying `hibernaut.gke.io/enabled: "true"` (running Pods are unaffected). By default, the chart mitigates disruptions with `controller.replicas: 2`, `PodDisruptionBudget` (`minAvailable: 1`), `RollingUpdate` (`maxSurge: 0`, `maxUnavailable: 1`), and preferred anti-affinity off Spot and GPU nodes.
- **Break-glass and uninstall recovery:** Always delete `z-hibernaut-webhook` (`kubectl delete mutatingwebhookconfiguration z-hibernaut-webhook`) before scaling `hibernaut-controller` to zero, or follow [Section 6 (Emergency Break-Glass Procedures)](#6-emergency-break-glass-procedures) and the [ordered uninstall runbook](./troubleshooting-and-uninstall.md#3-ordered-clean-uninstall-runbook).

---

## 5. Data Handling, Secrets in RAM/VRAM, Spillover, CMEK, Retention & Cost Drivers

### 5.1 What Data Is Captured in Checkpoints
Every Hibernaut checkpoint serializes the complete live user-space and GPU state of the container:
- **Process RAM (`pages-*.img`):** Full heap/stack/anonymous memory, Python/C++ objects, training data batches, model weights/gradients, **process environment variables (`/proc/<pid>/environ`)**, **in-memory API keys/credentials**, and **projected Kubernetes `ServiceAccount` bearer tokens** cached in memory.
- **GPU VRAM (`carriers/*.bin` & CUDA state):** Full GPU device memory allocations, KV/activation tensors, and optimizer state.
- **Process & Container Overlay State (`core-*.img`, `rootfs-diff.tar`):** Open file descriptors/offsets, socket state, writable container OverlayFS `upperdir` files, Pod-local `emptyDir` contents, and `/dev/shm` segments.

> [!CAUTION]
> **Treat GCS Checkpoint Buckets and Node Ephemeral Disks as Live Process Memory:**
> Never pass long-lived static credentials or unencrypted customer PII into opted-in Pods. Prefer short-lived Workload Identity tokens that expire automatically, keep dataset files on externalized read-only volumes or separate buckets, and apply CMEK encryption below when evaluating proprietary weights or sensitive data.

### 5.2 Node Staging (`tmpfs`), `cgroup v2` First-Touch `shmem` Accounting & `/ephemeral-staging` Boot-Disk Spillover
1. **Primary RAM Staging (`/checkpoints` `tmpfs`), `cgroup v2` First-Touch `shmem` Charging & Unbounded Agent Working-Set Tradeoff:** By default, capture carriers and restore downloads stage in `/checkpoints` (`0700` `tmpfs` sized up to `agent.tmpfsSizePercent: 85` of host RAM, backed by `huge=always` `2 MiB` PMD hugepages) and are unlinked asynchronously (`0.14 ms` rename + background unlink) immediately after upload/restore. Note that under Linux `cgroup v2` first-touch page accounting, **both `/checkpoints` `tmpfs` pages and any pages written by `hibernaut-agent` or `nsrestore` into workload `/dev/shm` and `emptyDir: {medium: Memory}` `tmpfs` volumes during capture/restore extraction are charged to `hibernaut-agent`'s cgroup (`hibernaut-system`)**. As a result, `hibernaut-agent`'s reported cgroup working set tracks active checkpoint payloads rather than only the Go binary's heap (for example, a `64 GiB` payload produced a `54.0 GiB` agent working set under `cgroup v2` `tmpfs` accounting). This is an intentional tradeoff: setting `agent.resources.limits.memory` below payload size would OOM-kill `hibernaut-agent` during capture or restore (including when extracting workload `tmpfs` data), so the chart leaves `agent.resources.limits.memory` unset and relies on `agent.tmpfsSizePercent`, `agent.minHostAvailableMiB` (default `4096`), `agent.nodeMemoryBudgetMiB`, and `GOMEMLIMIT` (`agent.goMemLimitMiB`) to protect host RAM. Never configure `agent.resources.limits.memory`, exempt `hibernaut-system` from cluster-wide `LimitRange` default memory limits, and configure explicit `sizeLimit` bounds on workload `/dev/shm` and `emptyDir: {medium: Memory}` volumes on shared nodes.
2. **Node Ephemeral-Storage Spillover (`/ephemeral-staging`):** When `agent.ephemeralStaging.enabled: true` (default) and combined process RAM + GPU VRAM exceeds available `/checkpoints` `tmpfs` headroom (`agent.minHostAvailableMiB: 4096`), carrier or restore chunks spill onto `/ephemeral-staging` (`HIBERNAUT_EPHEMERAL_STAGING_DIR` / `HIBERNAUT_CAPTURE_SPILLOVER_DIR`).
   - On `A2 Ultra`, `A3`, and `A4` shapes with `computeClasses.bundledLocalSSD: true`, kubelet ephemeral storage is backed by ephemeral NVMe Local SSDs (cryptographically wiped on VM termination).
   - On `G2`, `G4`, and `A2 Standard/Mega` shapes (where `computeClasses.optionalLocalSSD: false` by default), `/ephemeral-staging` resides on the **node boot disk (`500 GiB`: `pd-balanced` on `G2` / `A2`, `hyperdisk-balanced` on `G4`)** until the directory is unlinked post-capture/post-restore or the Spot VM is deleted. (To disable disk spillover completely so captures/restores fail closed to RAM-only `tmpfs`, set `--set agent.ephemeralStaging.enabled=false`.)

### 5.3 Customer-Managed Encryption Keys (CMEK) for GCS & Node Boot Disks
Google Cloud encrypts GCS buckets and Persistent Disks/Local SSDs at rest by default (GMEK). Environments requiring Customer-Managed Encryption Keys (Cloud KMS) should protect **both** persistence surfaces:

1. **GCS Snapshot Bucket CMEK (`defaultKmsKeyName`):**
   ```bash
   PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format='value(projectNumber)')"
   KMS_KEY="projects/${PROJECT_ID}/locations/${REGION}/keyRings/<RING>/cryptoKeys/<KEY>"

   # Grant the project's Cloud Storage service agent permission to encrypt/decrypt:
   gcloud kms keys add-iam-policy-binding "<KEY>" \
     --project="${PROJECT_ID}" --location="${REGION}" --keyring="<RING>" \
     --member="serviceAccount:service-${PROJECT_NUMBER}@gs-project-accounts.iam.gserviceaccount.com" \
     --role="roles/cloudkms.cryptoKeyEncrypterDecrypter"

   # Enforce default CMEK encryption on the regional snapshot bucket:
   gcloud storage buckets update "gs://${SNAPSHOT_BUCKET}" --default-encryption-key="${KMS_KEY}"
   ```
2. **GKE GPU Node Boot Disk CMEK (`bootDiskKmsKey`, Protecting `/ephemeral-staging` Spillover):**
   ```bash
   # Grant the Compute Engine service agent permission to use the regional KMS key:
   gcloud kms keys add-iam-policy-binding "<KEY>" \
     --project="${PROJECT_ID}" --location="${REGION}" --keyring="<RING>" \
     --member="serviceAccount:service-${PROJECT_NUMBER}@compute-system.iam.gserviceaccount.com" \
     --role="roles/cloudkms.cryptoKeyEncrypterDecrypter"

   # Pass --boot-disk-kms-key on manual GPU node pools (and configure bootDiskKmsKey in NAP defaults):
   gcloud container node-pools create hibernaut-spot-l4-pool \
     --cluster="${CLUSTER_NAME}" --region="${REGION}" \
     --boot-disk-kms-key="${KMS_KEY}" ...
   ```
3. **Integrity & Authenticity Verification:** All GCS chunks are verified end-to-end with wire `CRC32C` + uncompressed `SHA-256`, and `gcs-index.json` / `state.json` manifests are signed with namespace-bound `HMAC-SHA256` (`gcs.requireSignedManifests: true`, supporting live zero-restart dual-key rotation via `gcs.manifestHmacSecretRef`).

### 5.4 Exact Artifact Retention Windows

| Lifecycle Path | Default Retention Window | Governing Setting / File | Behavior |
| :--- | :---: | :--- | :--- |
| **Normal Workload Completion GC** | **Immediate (`0 s`)** | Automatic (`hibernaut.gke.io/gcs-cleanup` finalizer) | Deletes `WorkloadState` (`state.json`) in owned buckets first, then deletes `lastSnapshotID` and `previousSnapshotID` chunks immediately upon `Job`/`JobSet`/`PyTorchJob`/`KindPod` (`PodSucceeded`) completion or explicit deletion. |
| **Post-Resume Fallback Retention (`maxFallbackSnapshots`)** | **`1` snapshot** (`0` or `1`) | `controller.maxFallbackSnapshots: 1` / `hibernaut.gke.io/max-fallback-snapshots` | `1` retains `lastSnapshotID` (`N`) while the warm-restored Pod runs as `N-1` rollback protection; `0` prunes `N` immediately once the `Resumed` Pod is verified `Running` + `Ready` on a healthy node. |
| **Maximum Snapshot Staleness Age (`maxSnapshotAge`)** | **Unlimited (`""`)** | `controller.maxSnapshotAge` / `hibernaut.gke.io/max-snapshot-age` | Optional Go duration of at least `1m` (a workload can set `"0"` or `"off"` to turn it off). Hibernaut expires older snapshots at admission, in the controller, and during agent restore and rollback (`Warning SnapshotExpired`), deletes them from owned buckets, and applies `fallback-policy`. |
| **Suspended / Evicted Kueue Pod and PodGroup Retention** | **`24h` (`86400 s`)** | `controller.suspendedPodRetentionSeconds: 86400` / `hibernaut.gke.io/orphan-grace-period` | Protects the `Hibernaut` resources and snapshots of Kueue-evicted, preempted, or cold-restarting standalone Pods and PodGroups while they wait for quota or a replacement Pod (or until a matching unfinished Kueue `Workload` finishes), then deletes the snapshots when the window ends. Without an explicit `orphan-grace-period`, the window is capped by a shorter `maxSnapshotAge` (unless `fallback-policy` is `Fail`). |
| **Rolling `N-1` Snapshot GC** | **Immediate after `N` commits** | Automatic (`hibernaut-agent` + controller) | Preserves `previousSnapshotID` (`N-1`) during capture `N`, then deletes `N-1` as soon as snapshot `N` is verified as committed. |
| **Transient Owned-Bucket Finalizer Retry Cap** | **`1h`** (`2s -> 5m` exp. backoff) | `HIBERNAUT_GC_MAX_RETRY_AGE` (`controller.extraEnv`) | Retains `hibernaut.gke.io/gcs-cleanup` during transient GCS `429`/`5xx` errors up to `1h`, then emits `Warning GCSCleanupIncomplete` with exact `gs://` paths and releases the finalizer. |
| **Unreferenced / Interrupted Orphan Sweep** | **`30m` (`1800 s`)** | `controller.orphanSweepGraceSeconds: 1800` | Decoupled leader-only resumable orphan sweeper (wave-computed cycle deadline by default, overridable via `HIBERNAUT_ORPHAN_SWEEP_TIMEOUT`) scans `WorkloadState` references fail-closed across `A` and deletes unreferenced/partial snapshots older than `30m` strictly inside owned buckets `O` (`gcs.bucket`, `gcs.localBucket`, `gcs.bucketsByZone`, `gcs.bucketsByQueue`, and `gcs.retiredBuckets`). Peer buckets in `A \ O` receive zero delete calls. |
| **Failed / Abandoned Warm-Restore Post-Mortem TTL** | **`24h`** | `controller.failedSnapshotTTLHours: 24` | Retains snapshots after a failed/crashed warm restore or `IncompatibleAcceleratorFallback` for `24h` post-mortem inspection before orphan sweep reclaims them (set lower, e.g. `1`, to minimize storage). |
| **Suspended / Cross-Cluster `WorkloadState` TTL** | **`7d` (`168h`)** | Built-in `WorkloadState` max age | Protects snapshots referenced by Kueue `Suspended` or MultiKueue cross-cluster `state.json` pointers for up to `7 days`. |
| **Bucket-Level GCS Lifecycle Safety Net** | **`30d`** | [`deploy/gcs-lifecycle.json`](../deploy/gcs-lifecycle.json) | Recommended GCS bucket rule (`Delete` at `age: 30` on `matchesPrefix: ["hibernaut/"]`) reclaiming any objects left after abrupt cluster deletion. |

### 5.5 Operational Cost Drivers
1. **`500 GiB` Node Boot Disks in Turnkey `ComputeClass`es:** Turnkey `ComputeClass` templates (`hibernaut-spot-*` and `hibernaut-flex-start-*`) request `bootDiskSize: 500` (`500 GiB`) per provisioned GPU VM using SKU-appropriate disk types (`pd-balanced` on `L4` / `A100-40GB` / `A100-80GB`, `pd-ssd` on `H100`, and `hyperdisk-balanced` on `RTX PRO 6000` / `H100 Mega` / `H200` / `B200`) to accommodate large CUDA/PyTorch images and `/ephemeral-staging` spillover. Boot disks exist only while Spot GPU nodes are scaled up (`0` cost when autoscaled to `0` nodes).
2. **GCS Standard Storage & Class A/B Operations:** Checkpoints write `zstd`-compressed `64 MiB` chunks (`~16` Class A `PUT` ops per GiB saved, `~16` Class B `GET` ops per GiB restored, plus periodic prefix `LIST` calls during orphan sweeps). Completion GC and `N-1` GC delete superseded snapshots immediately; under `controller.maxFallbackSnapshots: 1` (default), `1` committed snapshot per running `Resumed` Pod is retained as `N-1` rollback protection until completion or next capture, whereas `maxFallbackSnapshots: 0` prunes restored snapshots immediately once the `Resumed` Pod is `Running` + `Ready`, leaving only active `Suspended`/`Migrating` + `24h` failed-TTL snapshots (keep dataset caches outside `gs://<bucket>/hibernaut/` to avoid inflating `LIST` costs).
3. **MultiKueue Cross-Region Network Egress:** Same-region captures and restores (`gcs.bucket` or `gcs.localBucket` co-located with the GKE cluster region) incur **zero cross-region GCS egress**. Cross-region MultiKueue continuation incurs standard GCP inter-region egress once per cross-region failover when the destination cluster downloads the committed checkpoint from the source region's bucket.

### 5.6 S3-Compatible Storage Credentials & SSRF Protections

With `storage.provider: "s3"`, the following controls apply:

- **Credentials:** `hibernaut-controller` and `hibernaut-agent` read static credentials (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and an optional `AWS_SESSION_TOKEN`) from the Kubernetes Secret named in `storage.s3.credentialsSecretRef`, through `secretKeyRef`. Workload Pods never receive them. Scope the key to the snapshot bucket (object read, write, delete, and list), restrict read access to Secrets in `hibernaut-system`, and rotate the key like any long-lived credential.
- **No Google Cloud calls:** Hibernaut makes no Google Cloud API, Workload Identity, or GCE metadata server calls, and the chart skips ComputeClasses and `cloud.google.com` RBAC.
- **Transport:** Requests use AWS Signature Version 4 over HTTPS. A plain `http://` endpoint requires `storage.s3.allowInsecureHTTP: true`; use it only for an S3 service inside the cluster.
- **SSRF protection:** Hibernaut rejects endpoints with link-local or cloud metadata addresses (`169.254.0.0/16`, `fe80::/10`, `metadata.google.internal`), loopback, unspecified, or multicast addresses, and endpoints with embedded credentials, query parameters, or fragments. It repeats the address checks when it dials and follows redirects, which protects against DNS rebinding.
- **Bucket allowlist and integrity:** Restores read only from `storage.s3.bucket` and buckets listed in `gcs.allowedBuckets` (applied as the S3 allowlist). Snapshot manifests carry the same namespace-bound HMAC signatures as in Cloud Storage mode, and writes use conditional requests (`If-None-Match` and `If-Match`).
- **Diagnostics:** `hack/collect-debug.sh` redacts AWS credentials and Signature Version 4 `Authorization` headers.

---

## 6. Emergency Break-Glass Procedures

If a control-plane defect in Hibernaut interferes with Pod creation on a cluster, take these steps in order:

1. **Remove the admission webhook first.** Running workloads are not affected. New opted-in Pods are then admitted without mutation and run without checkpoint protection:

   ```bash
   kubectl delete mutatingwebhookconfiguration z-hibernaut-webhook
   ```

   The webhook's `objectSelector` matches only Pods labeled `hibernaut.gke.io/enabled: "true"`, so other Pods never pass through it.

2. **Pause node-local captures, if needed.** Give `hibernaut-agent`, and `hibernaut-agent-cpu` if you labeled CPU-only pools, a node selector that no node matches. The DaemonSet then removes its Pods from all nodes, without deleting the CRD or any snapshots:

   ```bash
   kubectl -n hibernaut-system patch daemonset hibernaut-agent --type=merge \
     -p '{"spec":{"template":{"spec":{"nodeSelector":{"hibernaut-break-glass":"paused"}}}}}'
   # If hibernaut-agent-cpu is deployed:
   kubectl -n hibernaut-system patch daemonset hibernaut-agent-cpu --type=merge \
     -p '{"spec":{"template":{"spec":{"nodeSelector":{"hibernaut-break-glass":"paused"}}}}}'
   ```

> [!WARNING]
> Do not scale `hibernaut-controller` to zero while the `z-hibernaut-webhook` configuration exists. The webhook uses `failurePolicy: Fail`, so the API server then rejects every new opted-in Pod.

3. **Restore service after the fix:** Remove the break-glass node selector and run `helm upgrade` with your values file, which recreates the webhook:

   ```bash
   kubectl -n hibernaut-system patch daemonset hibernaut-agent --type=json \
     -p '[{"op":"remove","path":"/spec/template/spec/nodeSelector/hibernaut-break-glass"}]'
   # If hibernaut-agent-cpu is deployed:
   kubectl -n hibernaut-system patch daemonset hibernaut-agent-cpu --type=json \
     -p '[{"op":"remove","path":"/spec/template/spec/nodeSelector/hibernaut-break-glass"}]'
   helm upgrade gke-hibernaut ./deploy/charts/gke-hibernaut -n hibernaut-system -f my-values.yaml
   ```

4. **Remove Hibernaut completely, if needed,** including host seccomp profiles: follow the [ordered uninstall runbook](./troubleshooting-and-uninstall.md#3-ordered-clean-uninstall-runbook).

For vulnerability reporting instructions, see [`SECURITY.md`](../SECURITY.md).

---

## 7. Vulnerability Applicability Notes

- **`CVE-2026-95837` (`GCP-2026-061`) - Not Applicable:** `CVE-2026-95837` (CVSS 7.8 High, fixed in upstream `containerd` `2.2.7` and `2.3.4`) affects the containerd CRI `CreateContainer` path. Hibernaut is not affected: warm restore executes inside the placeholder container's namespaces via static `criu-agent-nsenter`, `nsrestore`, and `criu swrk` (bypassing CRI `CreateContainer`), and `go.mod` (as well as `third_party/ai-dynamo-snapshot/agent/go.mod`) uses `github.com/containerd/containerd/v2 v2.4.2`. Keep GKE host nodes on current patched release channels for the node-level `containerd` daemon.
