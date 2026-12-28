# Multi-node gang checkpoint and restore (Experimental)

Starting in `v0.3.0`, Hibernaut supports opt-in coordinated checkpoint and warm restore for multi-node GPU and x86_64 CPU-only workloads communicating over TCP/IP (gVNIC), including NCCL (Socket transport), Gloo, OpenMPI, JAX/XLA (1 GPU per process), and double opt-in KubeRay. Multi-node mode is **Experimental** and **disabled by default**: when `multiNode.enabled` is omitted or `false`, the Helm-rendered manifests are byte-identical to `v0.2.2` (modulo the version string), and `hibernaut.gke.io/enabled: "true"` alone stays 100% single-node.

> [!IMPORTANT]
> Hibernaut is experimental open-source software and is not an officially supported Google product. Build the runtime image from source and install Hibernaut on GKE Standard following the [quickstart](./quickstart.md) before enabling multi-node mode. Run the commands in this guide from the root of your local clone of the repository.

---

## 1. Explicit opt-in and upgrade flow

Multi-node coordination requires both a cluster-level Helm opt-in and a per-workload annotation (plus a second Helm flag for KubeRay):

1. **Cluster opt-in (two-step when upgrading):** First upgrade all controller and agent Pods to `v0.3.0` with `multiNode.enabled` unset (see [Upgrade Hibernaut](./upgrading.md#from-v022-to-v030)). Then add `multiNode.enabled: true` to `my-values.yaml` (and `multiNode.ray.enabled: true` only if you run KubeRay) and run `helm upgrade`:

   ```yaml
   # Append to my-values.yaml (after building and pinning your v0.3.0 image digest)
   multiNode:
     enabled: true
     vipCIDR: "198.18.0.0/24"
     conntrackPrimer: "auto"
     restoreMssFix: "criu"
     restoreBarrierTimeout: "15m"
     # Optional double opt-in for KubeRay RayCluster and RayJob:
     # ray:
     #   enabled: true
   ```

   ```bash
   kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml
   helm upgrade gke-hibernaut ./deploy/charts/gke-hibernaut \
     --namespace hibernaut-system \
     -f my-values.yaml
   ```

2. **Workload opt-in:** Keep the Pod template label `hibernaut.gke.io/enabled: "true"` (the webhook object selector) and add the annotation `hibernaut.gke.io/multi-node: "true"` on the workload and its opted-in Pod templates. Set `terminationGracePeriodSeconds: 300` (the minimum enforced for gang Pods).
   - **Single-node isolation:** A Pod carrying `hibernaut.gke.io/enabled: "true"` *without* `hibernaut.gke.io/multi-node: "true"` stays strictly on the single-node path (multi-node Pods without `multi-node: "true"` remain bypassed fail-open with `MultiNodeUnsupported`). The one exception is a 0-worker KubeRay `RayCluster`/`RayJob` head when both `multiNode.enabled=true` and `multiNode.ray.enabled=true`, which enrolls on the non-gang single-Pod `127.0.0.2` path (see [section 4.2](#42-zero-worker-kuberay-non-gang-127002-loopback-path)).
   - **No conflict with sweeps:** Never set both `hibernaut.gke.io/multi-node: "true"` and `hibernaut.gke.io/independent-tasks: "true"` on the same workload; Hibernaut declines the Pod fail-open with `Warning GangConfigConflict`.
   - **Kueue `waitForPodsReady`:** When running multi-node gangs under Kueue, set `waitForPodsReady.timeout` above the 30-minute gang assembly timeout (for example `45m`).

3. **Test a 2-node gang:** Apply one of the [runnable examples](#10-runnable-examples) and trigger a [simulated preemption](./preemption.md#simulated-preemption-for-testing) on one member's `Hibernaut` resource:

   ```bash
   kubectl apply -n "${WORKLOAD_NS}" -f ./examples/multi-node/indexed-job.yaml
   kubectl get hibernauts,pods -n "${WORKLOAD_NS}" -w
   ```

---

## 2. Architecture

Hibernaut coordinates a multi-node gang without modifying application code, adding a sidecar container, or changing the `Hibernaut` CRD schema:

- **Stable per-gang IPv4 VIPs (`hvn0`):** Each gang member `i` (`0 <= i < N`) receives a deterministic Pod-local IPv4 virtual IP `network + 1 + i` from `multiNode.vipCIDR` (for example `198.18.0.1` for index `0` under the default `198.18.0.0/24`) on a dummy interface `hvn0` inside the Pod's network namespace. The VIPs are local to each gang and never routed on the VPC, so multiple gangs reuse the same `vipCIDR` concurrently.
- **Stateless 1:1 `nftables` translation:** `hibernaut-agent` programs stateless `nftables` `raw` (`notrack`) rules in each gang Pod's network namespace that rewrite peer VIPs to and from current Pod IPv4 addresses. When a Pod moves to a new node or cluster, its TCP sockets keep their original VIP endpoints, sequence numbers, and `TCP_MAXSEG` (Hibernaut's CRIU `soccr` patch always attempts `TCP_MAXSEG` on qualifying non-`TCP_SYN_SENT` sockets with `mss_clamp >= 88`, capped at `32767`, regardless of `multiNode.restoreMssFix`), while the agent updates the peer-IP mapping before resuming traffic.
- **Hostname mapping and init hook:** At admission, `z-hibernaut-webhook` injects `hostAliases` mapping each member's short, subdomain-qualified, and FQDN hostnames (including a self-alias) to its VIP (`PyTorchJob` maps per-Pod Service hostnames via `PodServiceHostnames`: `<pod>`, `<pod>.<ns>`, `<pod>.<ns>.svc`, and `<pod>.<ns>.svc.cluster.local`; KubeRay `RayCluster`/`RayJob` maps only the head Service at index `0`), injects `hibernaut-gang-init`, sets `HIBERNAUT_GANG_VIP`, `HIBERNAUT_GANG_INDEX`, and `HIBERNAUT_GANG_SIZE`, and pins socket-interface environment variables (see [section 8](#8-explicit-fail-open-boundaries-and-scale-limits)).
- **Collective-aligned NCCL gate:** On GPU gang Pods, `libhibernaut_nccl_gate.so` (compiled with zero NVIDIA headers, loaded alongside `CuInterpose`) reads a read-only command file at `/hibernaut-gang/cmd` while `hibernaut-agent` inspects per-process gate state via `process_vm_readv`. Before freezing, the controller aligns all ranks at a consistent collective boundary and drains in-flight streams and TCP sockets, avoiding mid-collective deadlocks. Thread CPU/NUMA affinity sets are preserved across restore.
- **Sharded controller state and single-generation invariant:** Gang state lives in 8 ConfigMap shards (`hibernaut-gang-state-0` through `hibernaut-gang-state-7`) in `hibernaut-system`, with async batched fan-out and a single-generation invariant so every member in a restored gang resumes from the exact same cut generation. Each shard enforces a `700 KiB` admission watermark (`Warning GangStateCapacityExceeded`), an `896 KiB` detail-stripping watermark, and a `980 KiB` hard growth ceiling. Projected Pod annotations plus `hostAliases` are capped at `240 KiB`.
- **Two coordinated cut modes:**
  - **Survivor-hold (`M1`):** When a single member or a minority of members are disrupted (and the workload and disruption reason permit it), all ranks pause at the aligned cut, only the disrupted member(s) dump to Cloud Storage and terminate, and healthy survivors stay frozen in place (zero survivor dumps, restarts, or PID drift) while the replacement Pod binds, restores, and rejoins. If the replacement misses `bindTimeout` or `holdTimeout`, or another disruption crosses the hold threshold during quiescing (or any second distinct member is disrupted during cutting or hold), Hibernaut escalates cleanly to full-gang (`M2`).
  - **Full-gang (`M2`):** All `N` members align, checkpoint to Cloud Storage at the same generation, and terminate (or suspend under Kueue). When replacement Pods arrive (on the same cluster or across MultiKueue), all `N` members stage and warm-restore together before opening traffic.
- **Decoupled clocks and staged restore:** Restore separates (1) replacement-Pod assembly (`30m` timeout, warning at `10m` with `GangAssemblyStalled`, expiring with `GangAssemblyTimedOut`), (2) per-member download and staging (each agent reports `MemberStaged`, and `WaitForRestoreGo` waits for `restoreGo` before invoking CRIU restore (`nsrestore`)), and (3) the coordinated restore barrier (`multiNode.restoreBarrierTimeout`, default `15m`, range `10s` to `2h`). The staged-restore (`MemberStaged -> restoreGo`) barrier includes a `60 s` ordered-controller escape valve (releasing `restoreGo` in `Suspended` when at least one member has no Pod object yet and every existing member Pod has been staged for at least `60 s`) for controllers that create later Pods only after earlier ones are Ready (such as `LeaderWorkerSet` with `startupPolicy: LeaderReady`). Separately, standalone (non-Kueue) gangs suspended by escalation or a full-gang (`M2`) cut (plus warm-restore replacements arriving during `Escalating` or full-gang `Cutting`) receive the `hibernaut.gke.io/gang-restore` scheduling gate; Kueue-managed gangs normally skip the gate on both leader and standby controller replicas (including when the Kueue `Workload` lookup is ambiguous or unavailable and the root carries Kueue queue or workload-name metadata), with only the narrow edge case on the leader replica where a synced Kueue `Workload` cache contains zero matching `Workload` CRs (see [section 4](#4-supported-multi-node-workloads)). The gate lifts in two waves with no `60 s` timeout: previously preempted indexes bind first, then remaining members once every preempted index is scheduled onto a node. As a result, a standalone (or otherwise gated) `LeaderWorkerSet` gang using `startupPolicy: LeaderReady` or exclusive placement (`placementPolicy.type: ExclusiveTopology` or the `leaderworkerset.sigs.k8s.io/exclusive-topology` annotation) stays `Suspended` when a worker is the preempted member: the leader waits for that worker to be scheduled, while LWS waits for the leader before creating the worker. `GangAssemblyStalled` (`10m`) and `GangAssemblyTimedOut` (`30m`) are emitted, but the gate is not lifted. Use the default `startupPolicy: LeaderCreated` without exclusive placement. Resume retries are capped at `3`, and cuts are rate-limited to `6` per hour per gang.
- **Gated RBAC:** Enabling `multiNode.enabled=true` grants `hibernaut-controller` read-only `get`/`list`/`watch` on `trainer.kubeflow.org/trainjobs` and `leaderworkerset.x-k8s.io/leaderworkersets`, `get`/`update` on `hibernaut-gang-state-0..7` (plus namespace-scoped `configmaps` `list`/`watch`), and updates the `ValidatingAdmissionPolicy` allowlist for gang metadata. Enabling `multiNode.ray.enabled=true` additionally grants `ray.io` `rayclusters` and `rayjobs` `get`/`list`/`watch` on the controller and `get` on the agent. None of these rules are rendered when the flags are `false` or omitted.

---

## 3. Supported CNIs and networking

| Networking configuration | Status | Behavior and notes |
| :--- | :--- | :--- |
| GKE Dataplane V2 (Cilium eBPF) | Supported in multi-node (Experimental) | Primary verified CNI. Keep `multiNode.conntrackPrimer: "auto"` so the agent primes Cilium conntrack entries for restored VIP-translated TCP flows right after opening traffic (an initial bare-SYN pass, plus reactive priming if a flow stalls). |
| Legacy GKE `netd` (without Calico NetworkPolicy) | Supported in multi-node (Experimental) | `multiNode.conntrackPrimer: "auto"` detects non-Cilium nodes and auto-disables (`0` primer activations). Verified on COS `6.18.60+` / GKE `1.37.3-gke.1094000` (where `nf_conntrack_tcp_loose=1` and `nf_conntrack_tcp_be_liberal=1` by default) with `addonsConfig.networkPolicyConfig.disabled=true` for both CPU (`M1`/`M2`) and GPU MultiKueue failover. Legacy `netd` with Calico NetworkPolicy enabled is **not** verified. |
| Dual-stack IPv4/IPv6 (`IPV4_IPV6`, including IPv6-primary) | Supported in multi-node (Experimental) | Gang peer traffic uses IPv4 VIPs on `hvn0` translated to each Pod's IPv4 address, while external `AF_INET6` (and IPv4-mapped `::ffff:`) Pod IP remapping works normally. Direct IPv4 TCP SYNs to ephemeral peer Pod IPs are rejected/dropped immediately at connect time by `nftables` and counted in `direct_syn` (emitting `Warning GangDirectPeerConnect` when counters are harvested on ruleset replacement), whereas direct IPv6 peer TCP sockets are detected at cut time and decline the cut fail-open with `Warning GangDirectPeerConnect`. |
| IPv6-only clusters or nodes | Not supported (fail-open) | Declined fail-open during multi-node preflight (gang mode degrades cleanly with a warning and does not disrupt single-node operation). |

Other networking notes:

- **MSS restoration:** Keep `multiNode.restoreMssFix: "criu"` (default) to restore the negotiated `TCP_MAXSEG` (for example `1408` on gVNIC MTU `1460` with TCP timestamps) via CRIU `soccr`. `"route"` and `"both"` are also accepted, and `"route"` behaves like `"both"` (both add the temporary VIP route-MTU fallback without disabling the CRIU patch) because the CRIU `soccr` patch always attempts `TCP_MAXSEG` on qualifying non-`TCP_SYN_SENT` sockets (`mss_clamp >= 88`, capped at `32767`). If a restored socket falls below expected MSS, Hibernaut emits `Warning GangLowRestoredMSS`.
- **External TCP sockets:** Only intra-gang VIP-to-VIP TCP sockets are preserved across nodes. External TCP connections (such as Cloud Storage, gRPC, or databases) behave as in single-node mode and are restored disconnected (`ENOTCONN`/`EPIPE`/`ECONNRESET`), so clients must reconnect.
- **No direct peer-IP sockets:** Always connect to peers using their Kubernetes DNS hostname (resolved to a VIP via `hostAliases`) or `HIBERNAUT_GANG_VIP`. For IPv4, direct TCP SYNs to ephemeral peer Pod IPs are rejected/dropped immediately at connect time by `nftables` and counted in `direct_syn`, emitting `Warning GangDirectPeerConnect` when counters are harvested on ruleset replacement (without declining a cut). For IPv6, direct peer TCP sockets are detected at cut time and decline the cut fail-open with `Warning GangDirectPeerConnect`.
- **Service meshes:** Istio/Envoy sidecars are not supported; set `sidecar.istio.io/inject: "false"` on opted-in Pods.

---

## 4. Supported multi-node workloads

All multi-node workloads below are **Experimental (opt-in)** and require `multiNode.enabled: true`, `hibernaut.gke.io/enabled: "true"`, and `hibernaut.gke.io/multi-node: "true"` (except 0-worker KubeRay, noted below).

| Workload type | API group / version | Key requirements | Survivor-hold (`M1`) | Verified operator | Example |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `IndexedJob` (GPU and CPU) | `batch/v1` | `completionMode: Indexed`, `completions == parallelism >= 2`; headless Service `subdomain` recommended for FQDN `hostAliases` | Yes | Built-in | [`indexed-job.yaml`](../examples/multi-node/indexed-job.yaml) |
| `JobSet` | `jobset.x-k8s.io/v1alpha2` | `completions == parallelism > 0` on each opted-in `replicatedJob` (required); `enableDNSHostnames: true` recommended (`false` emits a warning and writes short-name `hostAliases` only); non-opted-in initializers reached strictly via `dependsOn` (`status: Complete`) are excluded | Yes | `v0.13.0` | [`jobset-ddp.yaml`](../examples/multi-node/jobset-ddp.yaml) |
| `PyTorchJob` | `kubeflow.org/v1` | `Master` (`0` or `1`) plus `Worker` replicas (total `>= 2`); no `spec.elasticPolicy` | Yes | `v1.9.4` | [`pytorchjob.yaml`](../examples/multi-node/pytorchjob.yaml) |
| `TrainJob` (Kubeflow Trainer v2) | `trainer.kubeflow.org/v1alpha1` | `numNodes >= 2`; opt in the trainer `replicatedJob` via `runtimePatches`; non-opted-in `dependsOn: Complete` initializers excluded | Yes | `v2.4.0` | [`trainjob.yaml`](../examples/multi-node/trainjob.yaml) |
| `LeaderWorkerSet` | `leaderworkerset.x-k8s.io/v1` | `size >= 2`; each replica group forms its own gang (`Shared` or `UniquePerReplica` subdomain); member CRs named `sts-<pod>` | `restartPolicy: None` workers only (see below) | `v1.1.0` | [`lws.yaml`](../examples/multi-node/lws.yaml) |
| `KubeRay` (`RayCluster`, `RayJob`) | `ray.io/v1` | Double opt-in: `multiNode.ray.enabled: true`; standalone `RayJob` requires explicit `spec.submissionMode: HTTPMode` (`K8sJobMode` or omitted is Kueue-managed only; no `spec.clusterSelector`); fixed replicas; `containers[0]` named `ray-head` / `ray-worker` | No (always `M2`) | `v1.6.2` (Ray `2.52.0`) | [`kuberay-cluster.yaml`](../examples/multi-node/kuberay-cluster.yaml) |
| 0-worker `KubeRay` (`RayCluster`, `RayJob`) | `ray.io/v1` | Double opt-in: `multiNode.ray.enabled: true`; `enabled: "true"` on head template (`multi-node: "true"` optional); same `RayJob` `submissionMode` and `clusterSelector` rules; non-gang `127.0.0.2` path | N/A (single Pod) | `v1.6.2` (Ray `2.52.0`) | [`kuberay-zero-worker.yaml`](../examples/multi-node/kuberay-zero-worker.yaml) |

**`LeaderWorkerSet` restart policy, startup/placement, and `independent-tasks` behavior:**

- **Default (`RecreateGroupOnPodRestart`, or any policy other than `None`):** Always runs full-gang (`M2`), because LWS recreates the entire group when any member restarts.
- **`restartPolicy: None`:** Enables survivor-hold (`M1`) when a worker Pod (`index >= 1`) is disrupted. Disrupting the leader Pod (`index == 0`) still forces full-gang (`M2`).
- **Standalone `startupPolicy` and exclusive placement:** Use the default `startupPolicy: LeaderCreated` without exclusive placement for standalone (non-Kueue) `LeaderWorkerSet` gangs. In a gated full-gang (`M2`) restore when a worker is the preempted member, a `LeaderWorkerSet` gang using `startupPolicy: LeaderReady` or exclusive placement (`placementPolicy.type: ExclusiveTopology` or the `leaderworkerset.sigs.k8s.io/exclusive-topology` annotation) stays `Suspended`: the `hibernaut.gke.io/gang-restore` gate holds the leader until that worker is scheduled, while LWS waits for the leader before creating the worker. `GangAssemblyStalled` (`10m`) and `GangAssemblyTimedOut` (`30m`) are emitted, but the gate is not lifted. Kueue-managed gangs normally skip the `hibernaut.gke.io/gang-restore` gate on both leader and standby controller replicas (including multi-group `replicas >= 2` `LeaderWorkerSet` and ambiguous or unavailable Kueue `Workload` lookups when the root carries Kueue queue or workload-name metadata); the only exception is the narrow edge case on the leader replica when the synced Kueue `Workload` cache holds zero matching `Workload` CRs.
- **`independent-tasks`:** Setting both `hibernaut.gke.io/multi-node: "true"` and `hibernaut.gke.io/independent-tasks: "true"` on an LWS (or any gang workload) is declined fail-open with `Warning GangConfigConflict`. Setting `independent-tasks: "true"` alone without `multi-node: "true"` on a multi-worker LWS (`size >= 2`) does not enable per-Pod checkpointing; the Pod stays bypassed fail-open with `Warning MultiNodeUnsupported`. For independent single-Pod LWS replicas, use `size: 1` (see [`workloads.md`](./workloads.md#leaderworkerset-size-1-experimental)).

**Kueue compatibility:** Verified with Kueue `v0.19.10` and `v0.20.11` (`kueue.x-k8s.io/v1beta2` served and stored, `v1beta1` unserved), including Topology Aware Scheduling, FairSharing, `WorkloadPriorityClass` preemption, `WorkloadRequestUseMergePatch` (`true` and `false`), and MultiKueue.

### 4.1 Opt-in multi-node KubeRay (`multiNode.ray.enabled=true`)

When both `multiNode.enabled: true` and `multiNode.ray.enabled: true` are set, Hibernaut protects fixed-size `RayCluster` and `RayJob` workloads (standalone `RayJob` requires explicit `spec.submissionMode: HTTPMode`, because omitting it defaults to `K8sJobMode` and is declined fail-open with `Warning GangConfigConflict`; `K8sJobMode` or omitted is supported only for Kueue-managed `RayJob`), including multi-GPU-per-node training (verified on 2 nodes x 2 A100 GPUs, `world_size=4`) and cross-cluster `KubeRay` + `MultiKueue` failover:

- **Whole-cluster `M2` with deferred resume:** Head and worker Pods always checkpoint and restore together as one full-gang (`M2`) cut with deferred resume so the Ray GCS and raylets keep matching `NodeID`s, VIP-bound sockets, and heartbeat state. CRIU also enables an opt-in Ray-only orphan-epoll skip during dump (`HIBERNAUT_SKIP_ORPHAN_EPOLL`).
- **Silent GPU workers and NCCL groups:** GPU workers that never invoke NCCL (for example pure actor or inference workers) are allowed alongside NCCL training workers. At most **one** NCCL collective group is supported per gang.
- **Required spec shape:** Label `hibernaut.gke.io/enabled: "true"` on the head and every worker group Pod template, name `containers[0]` `ray-head` (head) and `ray-worker` (workers), keep `replicas > 0` (with `minReplicas == maxReplicas` recommended; later `replicas` edits are declined), omit `rayStartParams.node-ip-address` (Hibernaut binds each Pod's VIP), and leave `rayStartParams.dashboard-host` as `"0.0.0.0"` or omitted.
- **Unsupported KubeRay features (declined fail-open):** `RayService`, standalone `RayJob` with `K8sJobMode` or omitted `spec.submissionMode`, `RayJob` `SidecarMode` or `InteractiveMode`, non-empty `RayJob` `spec.clusterSelector` (all emitting `Warning GangConfigConflict`, for both multi-node and 0-worker), `enableInTreeAutoscaling: true`, `gcsFaultToleranceOptions`, `ray.io/ft-enabled: "true"`, `ray.io/overwrite-container-cmd: "true"`, `RAY_REDIS_ADDRESS` (external Redis), and worker groups with `suspend: true`, non-empty `scaleStrategy.workersToDelete`, or `numOfHosts > 1`. When `multiNode.ray.enabled` is `false`, all KubeRay Pods (including `RayService`) remain bypassed with `Warning RayUnsupported`; when `multiNode.ray.enabled` is `true`, non-opted-in multi-worker `RayCluster`, `RayJob`, and `RayService` Pods still emit `Warning RayUnsupported`, while opted-in multi-node or 0-worker `RayService` Pods emit `Warning GangConfigConflict`.
- **Plasma `GhostLimit` sizing (multi-node and 0-worker):** Set `rayStartParams.object-store-memory` explicitly (as a positive base-10 integer byte count), especially on high-RAM GPU nodes where Ray's default Plasma allocation can exceed 4 GiB. Hibernaut derives the per-Pod CRIU `GhostLimit` from `object-store-memory + 64 MiB` (falling back to the `/dev/shm` `emptyDir` `sizeLimit`, then `containers[0]` memory limit) and clamps it to `[512 MiB, 4294967295]` (the 4 GiB `uint32` ceiling, `4 GiB - 1` byte). Exceeding the `4294967295` upper ceiling emits `Warning GangRayGhostLimitCapped` (raising a smaller value to the `512 MiB` floor does not), and a pre-freeze check refuses capture with `Warning GhostFileTooLarge` if any open deleted file's `st_size` exceeds the limit.

### 4.2 Zero-worker KubeRay (non-gang `127.0.0.2` loopback path)

A head-only `RayCluster` or `RayJob` (empty `workerGroupSpecs`, or all worker groups having `replicas: 0` with no positive `minReplicas` or `maxReplicas`) uses a lightweight **non-gang** single-Pod path when `multiNode.enabled: true` and `multiNode.ray.enabled: true`:

- **Enrollment:** Only `hibernaut.gke.io/enabled: "true"` is required on the head Pod template (`hibernaut.gke.io/multi-node: "true"` is not required). It creates zero entries in `hibernaut-gang-state-0..7` and shares the same `containers[0]: ray-head` and unsupported-feature checks as above.
- **Why `127.0.0.2`:** Ray's `resolve_ip_for_localhost` rewrites `127.0.0.1`, `::1`, and `localhost` to the Pod's ephemeral IP, which breaks after cross-node restore. Hibernaut instead binds `--node-ip-address=127.0.0.2`, sets `--dashboard-host=0.0.0.0`, and rewrites `RAY_ADDRESS=127.0.0.2:6379` (including duplicate head entries and late edits).
- **Required `127.0.0.2` loopback caveats:**
  1. **64 MiB Plasma ghost-limit headroom and 4 GiB `uint32` ceiling:** Hibernaut adds `64 MiB` of headroom above `rayStartParams.object-store-memory` for Plasma metadata/backing-file sizing, then clamps `GhostLimit` to `[512 MiB, 4294967295]` (`uint32` max, ~4 GiB). Keep `object-store-memory` at or below roughly `4 GiB - 64 MiB` (for example `1073741824` for 1 GiB) and size a memory-backed `/dev/shm` `emptyDir` accordingly; larger values emit `Warning GangRayGhostLimitCapped`, and unlinked files exceeding the limit refuse capture with `Warning GhostFileTooLarge`.
  2. **`NO_PROXY`:** If the Pod sets `HTTP_PROXY` or `HTTPS_PROXY`, include `127.0.0.2` in both `NO_PROXY` and `no_proxy` (for example `127.0.0.1,127.0.0.2,localhost`) so local Ray calls bypass the proxy.
  3. **TLS SANs:** If you enable Ray TLS, include `IP:127.0.0.2` in your certificate Subject Alternative Names (SANs).
  4. **Ray Client `:10001` is local-only vs. `:8265` Jobs API external:** Because `--node-ip-address=127.0.0.2` binds Ray's internal endpoints to loopback, Ray Client (`ray://...:10001`) is reachable only from inside the head Pod. Submit and inspect jobs externally through the Ray Dashboard and Jobs API on port `:8265` (bound to `0.0.0.0`), or via `RayJob` (standalone 0-worker `RayJob` also requires explicit `spec.submissionMode: HTTPMode` and no `spec.clusterSelector`; omitted defaults to `K8sJobMode` and is declined fail-open with `Warning GangConfigConflict`, while `K8sJobMode` or omitted is supported only for Kueue-managed `RayJob`).
  5. **`VLLM_HOST_IP=127.0.0.2`:** When running vLLM on a 0-worker GPU Ray head, set `VLLM_HOST_IP=127.0.0.2` so vLLM's local worker endpoints match Ray's loopback node IP instead of the ephemeral Pod IP.

---

## 5. Multi-node JAX/XLA on CUDA

Hibernaut supports multi-node JAX/XLA on CUDA when each process drives **1 GPU with serialized collective launches** (verified with `nvcr.io/nvidia/jax:25.08-py3`, JAX `0.6.2`, stock `XLA_FLAGS=""`, `jax.jit` + `NamedSharding(Mesh, P("dp"))`; see [`examples/multi-node/jax-multinode-gpu.yaml`](../examples/multi-node/jax-multinode-gpu.yaml)):

- **Transparent `dlsym` NCCL gate interception:** Because XLA loads NCCL dynamically with `RTLD_LOCAL`, `libhibernaut_nccl_gate.so` chains `dlsym` with `CuInterpose`'s `libcuinterpose.so` frontend to intercept `nccl*` lookups transparently without changing JAX or XLA.
- **Required heartbeat timeout (`> 100 s`, for example `1800 s`):** JAX's default coordination-service heartbeat timeout is `100 s` (`10 s * 10` missing heartbeats), which can expire across capture, node scheduling, and restore. Explicitly configure a timeout greater than `100 s` (for example `1800 s`):
  - On JAX releases that expose `heartbeat_timeout_seconds` on `jax.distributed.initialize`, pass `heartbeat_timeout_seconds=1800` (along with `coordinator_bind_address="0.0.0.0:<port>"` and `local_device_ids=[0]`).
  - On JAX `0.6.2` (which does not yet expose `heartbeat_timeout_seconds`), call `jax._src.distributed.global_state.initialize(...)` with `service_heartbeat_interval_seconds=180`, `service_max_missing_heartbeats=10`, `client_heartbeat_interval_seconds=180`, and `client_max_missing_heartbeats=10` (`180 * 10 = 1800 s`).
  - On `process_id == 0`, resolve the coordinator address to `HIBERNAUT_GANG_VIP` (rather than `gethostname()`) so kubelet's `/etc/hosts` self-line (written above `hostAliases`) cannot bind the ephemeral Pod IP.
- **XLA CUDA-Graph host-RAM sizing:** By default, JAX/XLA enables GPU command buffers (CUDA Graphs via `cuGraphInstantiate*`). Whenever a CUDA Graph is instantiated, `CuInterpose` demotes sidecar VRAM carriers to native CUDA checkpointing (`cuCheckpointProcess*`), which stages allocated VRAM in host RAM. On a `g2-standard-4` (16 GiB RAM, 24 GiB L4), JAX's default 75% preallocation (`18 GiB`) exceeds host RAM and fails capture (`CUDA_ERROR_OPERATING_SYSTEM`), falling back to `ColdRestart`. Choose one of:
  1. Set `XLA_PYTHON_CLIENT_PREALLOCATE=false` (recommended when actual VRAM fits comfortably in host RAM).
  2. Size node host RAM and Pod `resources.limits.memory` above `XLA_PYTHON_CLIENT_MEM_FRACTION * GPU_VRAM + host_RSS` (for example `g2-standard-8` or `g2-standard-12` for a single L4; `g2-standard-12` passed with both `PREALLOCATE=true` and `false`).
  3. Disable XLA command buffers (`XLA_FLAGS=--xla_gpu_enable_command_buffer=`) if you want `CuInterpose` sidecar carriers to stream VRAM without full host-RAM staging.
- **Multi-GPU-per-process concurrent launches (`Warning GangNCCLUnalignable`):** Running multiple GPUs inside one JAX process (for example 1-process-2-GPU `jax.pmap` + `psum`) issues concurrent NCCL launches from multiple threads in the same process (or if a process resolves multiple distinct NCCL providers). Hibernaut detects this in steady state, emits `Warning GangNCCLUnalignable` on both the Pod and the root workload before any preemption, and declines gang cuts fail-open before freezing (`0` `SnapshotSaved`, `0` Cloud Storage objects written). To run JAX on multi-GPU nodes, launch one process per GPU (1 GPU per process).
- **Unintercepted GPU activity guard:** If a non-Ray GPU gang Pod stays busy on the GPU for `120 s` with zero intercepted NCCL calls, Hibernaut emits a reversible `Warning GangNCCLNotIntercepted` and marks the gang unprotected until the first intercepted NCCL call clears it (`GangNCCLIntercepted`).
- **Multi-node CPU JAX note:** In JAX `0.6.2`, `make_cpu_client()` invokes `make_gloo_tcp_collectives` without forwarding `GLOO_SOCKET_IFNAME`, which can resolve `gethostname()` to the ephemeral Pod IP (for IPv4, `nftables` rejects/drops direct peer TCP SYNs immediately at connect time and counts them in `direct_syn`, emitting `Warning GangDirectPeerConnect` when counters are harvested on ruleset replacement; for IPv6, direct peer TCP sockets are detected at cut time and decline the cut fail-open with `Warning GangDirectPeerConnect`). Register a CPU backend factory passing `interface=os.environ["GLOO_SOCKET_IFNAME"]` (`hvn0`) and use `HIBERNAUT_GANG_VIP` on `process_id == 0`.

---

## 6. Preemption and survivor-hold policy

### 6.1 Disruptions that always force immediate full-gang (`M2`)

Regardless of `multiNode.holdPolicy` or a per-workload `hibernaut.gke.io/gang-mode: "survivor-hold"` annotation, Hibernaut immediately runs full-gang (`M2`) on:

- Plain `kube-scheduler` `PriorityClass` preemption (`PreemptionByScheduler`)
- Kueue priority preemption and Kueue `Workload` eviction
- Root workload suspension (`spec.suspend: true`) or root deletion
- Kubernetes Eviction API requests
- DWS Flex-Start `maxRunDuration` expiry and `FlexStartPlannedHandoff`
- KubeRay `RayCluster` and `RayJob` gangs
- `LeaderWorkerSet` with any `restartPolicy` other than `None`, and any disruption of the LWS leader Pod (`index == 0`) even when `restartPolicy: None`
- Unknown disruption reasons or transient root-state read errors (fail-safe)

### 6.2 Class defaults (`multiNode.holdPolicy`)

For eligible disruptions (Spot VM preemption for `spot*`; non-Spot `TERMINATE_ON_HOST_MAINTENANCE` and non-Spot node shutdown for `nonSpot*`, while Flex-Start `maxRunDuration` is classified non-Spot and forces immediate `M2` as listed above), Hibernaut applies separate Spot vs. non-Spot and GPU vs. CPU defaults. All four classes default to `auto`:

| Policy class | `mode` | `bindTimeout` | `holdTimeout` | `maxHoldNodes` |
| :--- | :---: | :---: | :---: | :---: |
| `multiNode.holdPolicy.spotGPU` | `"auto"` | `"480s"` | `"900s"` | `8` |
| `multiNode.holdPolicy.nonSpotGPU` | `"auto"` | `"480s"` | `"900s"` | `8` |
| `multiNode.holdPolicy.spotCPU` | `"auto"` | `"180s"` | `"300s"` | `16` |
| `multiNode.holdPolicy.nonSpotCPU` | `"auto"` | `"180s"` | `"300s"` | `16` |

- **How `auto` chooses:** When `size <= maxHoldNodes` and at least one member survives, `auto` selects survivor-hold (`M1`) if `disrupted == 1` or `disrupted * 2 < size` (so a 2-node gang losing 1 node holds, and a 4-node gang losing 2 nodes runs `M2`). Otherwise it selects `full-gang` (`M2`).
- **Validation ranges:** `mode` is `"auto"`, `"survivor-hold"`, or `"full-gang"`; `bindTimeout` and `holdTimeout` accept Go durations (`h`/`m`/`s`) in `10s` to `30m` with `bindTimeout <= holdTimeout`; `maxHoldNodes` is `0` to `254` (applies to `auto` and class-level `survivor-hold`).
- **Optional idle-budget cap (`multiNode.holdPolicy.idleBudgetGPUHours`):** Defaults to `0` (disabled). When `> 0` and the workload does not set `hibernaut.gke.io/gang-hold-timeout`, Hibernaut computes `cap = (idleBudgetGPUHours * 3600) / survivingUnits` (surviving GPUs for GPU gangs, surviving Pods for CPU gangs), with `minSnap` equal to `180 s` (GPU) or `60 s` (CPU). If `cap < minSnap`, it snaps to `full-gang` unless the workload explicitly sets `gang-mode: "survivor-hold"` (which reduces `holdTimeout` to `max(10s, floor(cap))` when lower); when `minSnap <= cap < holdTimeout`, it reduces `holdTimeout` to `max(10s, floor(cap))`. Both `idleBudgetGPUHours` and `hibernaut.gke.io/gang-hold-timeout` clamp `bindTimeout = min(bindTimeout, holdTimeout)`.

### 6.3 Per-workload annotations

| Annotation | Values | Effect |
| :--- | :--- | :--- |
| `hibernaut.gke.io/gang-mode` | `"auto"`, `"survivor-hold"`, `"full-gang"` | Overrides the class `mode`. An explicit `"survivor-hold"` also overrides `maxHoldNodes`, except on the forced-`M2` paths in [section 6.1](#61-disruptions-that-always-force-immediate-full-gang-m2). |
| `hibernaut.gke.io/gang-hold-timeout` | Go duration, `10s` to `30m` | Overrides the class `holdTimeout` (bypasses `idleBudgetGPUHours` and clamps `bindTimeout = min(bindTimeout, holdTimeout)`) for this gang. |
| `hibernaut.gke.io/gang-restore-barrier-timeout` | Go duration, `10s` to `2h` | Overrides `multiNode.restoreBarrierTimeout` (default `15m`) for this gang. |

### 6.4 When to override `mode: "full-gang"`

Keep the default `mode: "auto"` on fixed/reserved pools, pools with warm spare capacity, and standard GKE Cluster Autoscaler pools (where the default `600 s` scale-down delay keeps freed nodes billed during short holds). In the `v0.3.0` survivor-hold model, switching to `full-gang` when freed nodes cannot be reused (`u = 0`, fixed-capacity loss) regressed node-time efficiency by `-23.2%` to `-34.5%` (`spotGPU`), `-47.6%` (`nonSpotGPU`), `-67.8%` to `-108.4%` (`spotCPU`), and `-120.2%` (`nonSpotCPU`).

Override a class (or workload) to `mode: "full-gang"` **strictly** for **zero-spare (`p_warm = 0%`), `u = 1` busy multi-tenant Kueue pools** (where queued jobs immediately backfill released survivor nodes; measured `16.77 s` GPU / `7.59 s` CPU) or **instant-deallocation fast-checkpoint pools**. Here `k` is the correlated second-preemption hazard multiplier, `u` is the cluster utilization/reuse fraction, and `p_warm` is the warm-spare availability fraction. At `p_warm = 0%` and `u = 1`, `full-gang` improved modeled opportunity/cost loss on `spotCPU` (`+19.47%` / `+25.59%` at `k = 10`), `nonSpotCPU` (`+22.00%` / `+23.32%`), and `nonSpotGPU` (`+44.06%` / `+46.77%`), and `spotGPU` cost loss (`+45.35%` at `k = 10`; opportunity loss `+7.57%` in the baseline scenario, with confidence intervals crossing `0` under scarcity resampling).

> [!WARNING]
> **Do not combine 1D `u` and `p_warm` thresholds jointly.** For `spotCPU`, the one-dimensional bounds each hold the other parameter at its extreme: at `p_warm = 0%`, a `>= 10%` opportunity-loss gain requires `u >= 0.80` (`k = 10`) or `u >= 0.89` (`k = 1`); at `u = 1` (`k = 10`), break-even is `p_warm = 32.7%` (opportunity loss) or `40.9%` (cost loss). Because both effects erode the same margin simultaneously, combining them at `(u = 0.89, p_warm = 30%)` **regresses** opportunity loss by `-7.66%` (`k = 1`) and `-3.23%` (`k = 10`). Only switch to `full-gang` when your pool genuinely has `p_warm = 0%` and sustained `u = 1` backfill (or instant node deallocation).

---

## 7. Hardware tuning and dataplane tradeoffs

- **H100 multi-flow NCCL socket tuning (`-19.5%` step time, `n = 1` golden run):** On `2x a3-megagpu-8g` (16x H100 80GB) over TCP/gVNIC, stock 2-flow NCCL Socket shows higher step-time jitter (`sd` `112.8` to `319.6 ms`). Setting 16 socket flows per channel on the workload container cut the uninterrupted golden step time (`n = 1` golden run) from `894.80 ms` (mean `p50`) to `720.20 ms` (`-19.5%`; `-21.49%` vs. pooled `917.35 ms`) and lowered pre-cut `sd` to `48.8` to `54.5 ms` (`200` VIP sockets/Pod vs. `72` stock, `rwnd_limited=0.0%` post-restore):

  ```yaml
  env:
  - name: NCCL_SOCKET_NTHREADS
    value: "4"
  - name: NCCL_NSOCKS_PERTHREAD
    value: "4"
  ```

  Hibernaut also pins `NCCL_NVLS_ENABLE=0` on GPU gang Pods automatically (on the same `2x a3-megagpu-8g` TCP test, `NVLS=0` was `20.8%` faster than the `1129.50 ms` `NVLS=1` reference golden).
- **Static VIP opt-in overhead vs. incremental `M2` restore on wire-bound 50+ Gbps DDP:** Separate the *one-time static cost of enrolling in the VIP dataplane* from the *incremental cost of an `M2` warm restore*. On an 8-node `g4-standard-48` (RTX PRO 6000) wire-bound 134M FP32 DDP `JobSet` (`n = 4`, 671 MB AllReduce, `2.33` to `2.51 ms` compute per step):
  - **Incremental `M2` restore overhead (post-restore vs. pre-cut):** `+1.12%` median (`-0.43%` mean, `+0.37%` pooled, 95% CI `[-2.39%, +2.87%]`). Warm restore itself adds negligible step-time overhead.
  - **Static VIP opt-in overhead (opted-in vs. unprotected golden):** `+13.32%` pre-cut (`295.43 ms` vs. `260.70 ms` mean) and `+13.82%` pooled post-restore vs. pooled golden (`259.45 ms`, 95% CI `[+10.69%, +16.49%]`, median `+11.31%`), with 671 MB AllReduce moving from `227.7-236.9 ms` to `269.7-295.1 ms` pre-cut (`262.1-269.5 ms` post-restore). This is hypothesized (not yet isolated by ablation) to come from stateless IPv4 `nftables` `raw` rewrites (8 field rewrites across 4 hook traversals per RTT) plus `hvn0`/MSS-1408 interaction.
  - **More compute-balanced workloads:** On the same 8 nodes, FSDP bf16 (`n = 1`) measured `+3.54%` pre-cut and `+1.47%` post-restore vs. golden (`-2.01%` vs. pre-cut). Benchmark your own workload if it is heavily wire-bound on 50+ Gbps TCP/gVNIC; see [benchmarks](./benchmarks.md#v030-verification-results) for full tables and caveats.

---

## 8. Explicit fail-open boundaries and scale limits

When a workload crosses a boundary below, Hibernaut fails open (admitting the Pod unchanged with `hibernaut.gke.io/bypassed: "true"` or declining the cut before freezing) rather than risking a corrupted or hung restore:

- **RDMA, GPUDirect, TCPX, TCPXO, DRA, and multi-network (`Warning RDMAUnsupported`):** Deferred in `v0.3.0`. Multi-node gang Pods are declined fail-open at admission if they request `rdma/*`, `nvidia.com/rdma*`, `mellanox.com/*`, `devices.gke.io/*rdma*`, or `networking.gke.io.networks/*` (RDMA-named suffixes only), mount `/dev/infiniband`, declare **any** DRA `spec.resourceClaims` or container `resources.claims` (including non-RDMA GPU DRA claims; single-node `RDMAUnsupported` checks DRA `roce` / RDMA-token matches only, and single-node 0-GPU Pods with any other DRA claim are bypassed with `CPUOnlyUnsupported`), declare **any** multi-network configuration (`> 1` interface within or across `networking.gke.io/interfaces`, `networking.gke.io/networks`, or `k8s.v1.cni.cncf.io/networks`), include `tcpxo-daemon` or `rxdm` sidecars, or set `NCCL_FASTRAK_*`, `NCCL_GPUDIRECTTCPX*`, non-`Socket` `NCCL_NET`, non-`none` `NCCL_NET_PLUGIN`, or `NCCL_IB_DISABLE=0`, backed by runtime FD, netdev, `/proc/<pid>/maps`, and `AF_UNIX` checks. Standard multi-node Pods without those overrides automatically receive TCP/socket pinning:
  - **All gang Pods:** `NCCL_SOCKET_IFNAME==hvn0`, `NCCL_SOCKET_FAMILY=AF_INET`, `GLOO_SOCKET_IFNAME=hvn0`, `OMPI_MCA_btl_tcp_if_include=hvn0`, `OMPI_MCA_oob_tcp_if_include=hvn0`, `PRTE_MCA_oob_tcp_if_include=hvn0`.
  - **GPU gang Pods (additionally):** `NCCL_NET=Socket`, `NCCL_NET_PLUGIN=none`, `NCCL_IB_DISABLE=1`, `NCCL_NVLS_ENABLE=0`, `NCCL_RAS_ENABLE=0`.
- **Slurm (`Warning SlurmUnsupported`):** Slinky Slurm `NodeSet` and `slurmd` Pods (including clusters running the Slurm Operator GKE Add-On) are bypassed fail-open.
- **`Deployment` with `replicas > 1`:** Only single-replica `Deployment` (`replicas <= 1`, `Recreate` or `maxSurge: 0`) is supported. `Deployment` with `replicas > 1` (or `maxSurge > 0`) is bypassed with `Warning UnsupportedWorkload`.
- **Multi-GPU-per-process JAX (and multi-provider NCCL):** Emits steady-state `Warning GangNCCLUnalignable` and declines cuts fail-open; use 1 GPU per process (see [section 5](#5-multi-node-jaxxla-on-cuda)).
- **Gang scale ceiling (`N <= 254`) and `multiNode.vipCIDR` sizing:** `multiNode.vipCIDR` accepts any IPv4 prefix from `/8` to `/30` (default `"198.18.0.0/24"`) that does not overlap `0.0.0.0/8`, `127.0.0.0/8`, `169.254.0.0/16`, `224.0.0.0/4`, `240.0.0.0/4`, or the cluster's IPv4 Pod/Service/Node CIDRs. Larger prefixes such as `/20` or `/16` are accepted for forward-compatible sizing (and must match across all MultiKueue peer workers), while `v0.3.0` caps each gang at `min(usableIPv4, 254)` members (including the KubeRay head Pod). Live CPU scale is verified through `N = 64` and synthetic controller scale through `N = 254` (see [benchmarks](./benchmarks.md#v030-verification-results)).
- **Early `pthread_atfork` / `_dl_load_lock` residual in `libhibernaut_nccl_gate.so`:** Three narrow `fork()` limits remain: (1) a foreign thread inside `dl_iterate_phdr` at `fork()` can still pass glibc's loader lock to the child (same as without the gate); (2) `fork()` can deadlock in the parent if a `pthread_atfork` handler registered *before* the gate calls the dynamic loader (`_dl_load_lock`) while another thread is inside `dlopen`/`dlclose` whose constructor or destructor makes a gated call; and (3) a direct or `dlsym`-resolved gated `nccl*` call from such an early fork handler returns `ncclSystemError` (`2`).
- **Other single-node boundaries still apply:** `containers[0]`-only checkpointing, GKE Standard only (no Autopilot), no Cloud TPU (`TPUUnsupported`), `x86_64` only, and `spec.runtimeClassName` allowlisting (`io.containerd.runc.v2`). See [`known-issues.md`](./known-issues.md#33-known-limitations).

### 8.1 Key gang events and metrics

Alongside the events noted in the sections above (`GangConfigConflict`, `GangDirectPeerConnect`, `GangLowRestoredMSS`, `GangNCCLUnalignable`, `GangNCCLNotIntercepted`, `GangNCCLIntercepted`, `GangAssemblyStalled`, `GangAssemblyTimedOut`, `GangStateCapacityExceeded`, `GangRayGhostLimitCapped`, and `GangOpeningFenceExpired` in [`multikueue.md`](./multikueue.md#cross-cluster-multi-node-failover-experimental)), Hibernaut emits the following key `Warning` events and controller metric:

| Event or metric | Kind | Meaning |
| :--- | :--- | :--- |
| `GangOptInDeclined` | `Warning` event | Opted-in multi-node Pod (`IndexedJob`, `JobSet`, `PyTorchJob`, `TrainJob`, `LeaderWorkerSet`, or KubeRay) failed gang eligibility or spec-shape checks (for example `completions != parallelism`, missing owner/label, unmapped slot, reserved `hibernaut-gang` volume, exceeded projected Pod metadata budget, or an existing live bypassed Pod in the `RayCluster`). |
| `GangCutRolledBack` | `Warning` event | An in-progress gang cut rolled back on a member (includes the rollback reason and observed collective counter `ranks`, `min`, `max`, and `flags`). |
| `GangDegraded` | `Warning` event | Multi-node preflight, agent/dataplane setup, admission, or cross-cluster `GangState` manifest read/update hit a degraded condition (for example an IPv6-only node or manifest conflict/error), or the gang hit the `6` cuts/hour rate limit: a 7th cut request within 1 hour is declined, emits `GangDegraded`, and blocks further gang cuts for the next hour (preemptions during that hour are not checkpointed). |
| `GangFormingStalled` | `Warning` event | A gang remained in `Forming` past the `10m` forming timeout while waiting for all members to report ready. |
| `GangHydrationSkipped` | `Warning` event | Cross-cluster `GangState` hydration was skipped (for example `vipCIDR`, gang size, member count, or spec fingerprint mismatch, an expired unclaimed manifest, or a stale/incomplete manifest). Under `ColdRestart` (or under `Fail` when the member `Hibernaut` resource has no recorded snapshot), the gang starts cold; under `Fail`, if the member still has a recorded snapshot refused by gang admission, admission halts with HTTP `403` and `FallbackFailHalted` (see [section 9](#9-multi-bucket-gc-pinning-multikueue-and-disabling-multi-node)). |
| `GangMidstreamBlocked` | `Warning` event | A restored VIP TCP socket remained stalled after reactive bare-SYN conntrack priming. |
| `GangRaySlotNameSquatted` | `Warning` event | A foreign Pod occupied a canonical KubeRay slot Pod name, so Hibernaut assigned a suffixed Pod name. |
| `GangResumeSkewHigh` | `Warning` event | Deferred-resume `Open` fan-out skew exceeded the `10 s` warning threshold (KubeRay). |
| `hibernaut_gang_cuts_total{reason,mode}` | Counter (`:2112/metrics`) | Total multi-node gang cuts initiated or upgraded to full-gang on `hibernaut-controller`, labeled by verified `reason` and cut `mode`. |

---

## 9. Multi-bucket GC pinning, MultiKueue, and disabling multi-node

- **Multi-bucket gang GC pinning:** When `multiNode.enabled=true`, gang manifests live at `gs://<bucket>/<prefix>/gangs/<safeKey>/state.json` (HMAC-SHA256 signed). All controller deletion paths check local non-`Forming` gang records and scan every bucket in `A` (`O` union `gcs.allowedBuckets`) fail-closed before deleting a snapshot, including snapshots routed via `gcs.bucketsByZone`, `gcs.bucketsByQueue`, or draining in `gcs.retiredBuckets` (preventing premature `RetiredBucketDrained`). Expired tombstones (`24 h` retention) are pruned strictly in owned buckets `O` (`0` mutations on `A \ O`), and agents never delete committed gang snapshots. See [`configuration.md`](./configuration.md#22-checkpoint-object-store-provider--s3--gcs-settings-storage--gcs).
- **Cross-cluster MultiKueue failover:** Multi-node gangs (including KubeRay) fail over across MultiKueue workers with CAS-based claim leases (`30m` TTL, `10m` renewal) and an irrevocable `opening` fence before resuming traffic. Set `hibernaut.gke.io/fallback-policy: "Fail"` when you require strict mutual exclusion across partitioned clusters, and keep `multiNode.vipCIDR` identical across peers. See [Run Hibernaut with MultiKueue](./multikueue.md#cross-cluster-multi-node-failover-experimental).
- **Aborted cuts and `GangHydrationSkipped` under `Fail` vs. `ColdRestart`:** When gang admission clears a member's recorded snapshot (for example during `Aborting`, `Forming`, `Running`, or an `M1` survivor replacement, or after `GangHydrationSkipped`), aborts an active cut on a cold replacement, or sees an exhausted or locally incompatible gang snapshot, `hibernaut.gke.io/fallback-policy: "ColdRestart"` (default) admits the replacement Pod cold from step 0. Under `fallback-policy: "Fail"`, Hibernaut marks the member `Hibernaut` resource `Failed`, preserves `lastSnapshotID` and `previousSnapshotID` without queuing snapshot deletions or newly marking the snapshot slot exhausted, emits `Warning FallbackFailHalted`, and rejects Pod admission with HTTP `403` (for standalone `LeaderWorkerSet`, `RayCluster`, and `RayJob` workloads, where Hibernaut holds read-only RBAC, stop or delete the workload manually). On `GangHydrationSkipped`, a fresh first launch, `specFingerprint` change, or recreated MultiKueue workload whose member `Hibernaut` resource has no recorded snapshot still starts cold cleanly under `Fail`. For a non-Kueue cross-cluster gang halted under `Fail`, deleting and recreating the workload alone does not recover because `WorkloadState` still names the snapshot; set `hibernaut.gke.io/fallback-policy: "ColdRestart"` or assign a new `hibernaut.gke.io/workload-key`.
- **Drain before disabling `multiNode.enabled` (or rolling back):** When `multiNode.enabled` is `false`, Hibernaut skips gang GC pin scans for zero single-node overhead. **Always drain, complete, or delete all active and suspended multi-node (and opted-in KubeRay) workloads with `--wait=true` before setting `multiNode.enabled: false` or rolling back to `v0.2.2`**, and confirm all 8 `hibernaut-gang-state-0..7` ConfigMaps hold no active gangs; otherwise garbage collection may delete their `Hibernaut` resources and checkpoints.

---

## 10. Runnable examples

All manifests under `examples/multi-node/` are namespace-agnostic, pin public container images by immutable `@sha256:` digest, and set `terminationGracePeriodSeconds: 300`:

- [`examples/multi-node/indexed-job.yaml`](../examples/multi-node/indexed-job.yaml): 2-node `batch/v1` Indexed Job (PyTorch NCCL DDP, with CPU-only notes).
- [`examples/multi-node/jobset-ddp.yaml`](../examples/multi-node/jobset-ddp.yaml): 2-node `JobSet` (PyTorch NCCL DDP).
- [`examples/multi-node/pytorchjob.yaml`](../examples/multi-node/pytorchjob.yaml): 2-node Kubeflow `PyTorchJob` (1 `Master` + 1 `Worker`).
- [`examples/multi-node/trainjob.yaml`](../examples/multi-node/trainjob.yaml): 2-node Kubeflow Trainer v2 `TrainJob` (`numNodes: 2` with `runtimePatches`).
- [`examples/multi-node/lws.yaml`](../examples/multi-node/lws.yaml): 2-node `LeaderWorkerSet` (`size: 2`, `RecreateGroupOnPodRestart` with `None` option).
- [`examples/multi-node/kuberay-cluster.yaml`](../examples/multi-node/kuberay-cluster.yaml): 2-node GPU KubeRay `RayCluster` (1 head + 1 worker, `multiNode.ray.enabled: true`).
- [`examples/multi-node/kuberay-zero-worker.yaml`](../examples/multi-node/kuberay-zero-worker.yaml): 0-worker KubeRay `RayCluster` (non-gang `127.0.0.2` loopback path, `multiNode.ray.enabled: true`).
- [`examples/multi-node/jax-multinode-gpu.yaml`](../examples/multi-node/jax-multinode-gpu.yaml): 2-node JAX/XLA on CUDA (1 GPU per process, `1800 s` heartbeat timeout).
