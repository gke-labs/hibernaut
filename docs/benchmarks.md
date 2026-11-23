# GKE Hibernaut: Benchmarks, Engineering History & Performance Reference (`v0.1.1`)

> **Naming & Sibling Lineage Note:** Originally prototyped under the working name *State-Preserving AI Training on GKE Spot VMs*, all components in `v0.1.0+` are standardized on **GKE Hibernaut** (`hibernaut.gke.io`). **GKE Hibernaut is a complementary GPU-training sibling to GKE Labs `pod-migration` (`https://github.com/gke-labs/pod-migration`), sharing the pod-level evacuation and replacement model (using `CuInterpose` + `CRIU` rather than gVisor) with potential long-term convergence.**

**Date:** October - November 2026  
**Benchmark Regions:** `europe-west1`, `europe-west2`, `europe-west4`, `europe-north1`, `asia-southeast1`, `us-central1`, `us-east1`, `us-east5`, and `us-east7` across all 9 GKE Standard GPU machine families (`G2` `8x L4`, `G4` `8x RTX PRO 6000 Blackwell`, `A2 High` `8x A100 40GB`, `A2 Mega` `16x A100 40GB`, `A2 Ultra` `8x A100 80GB`, `A3 High` `8x H100`, `A3 Mega` `8x H100 Mega`, `A3 Ultra` `8x H200`, `A4 High` `8x B200`).

---

## 1. Executive Summary & Evolution Timeline

This document chronicles the end-to-end research, engineering implementation, live GKE hardware benchmarks across all 9 GKE GPU SKUs, and low-level Linux kernel / CRIU / CUDA findings behind **GKE Hibernaut** (`v0.1.1`, built with upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, post-`v4.2.1`, `v4.2.1-dev`). *(Note: Historical `v0.0.6` Slurm / K8s Bridge prototype experiments in Sections 10.2 and 12 are preserved as engineering records; in `v0.1.1`, Slurm integration is deferred to `v0.2.0` and bypassed fail-open via `Warning SlurmUnsupported`.)* Key measured milestones include:

- **`v0.1.1` Parallel `4`-Thread `write_parallel` Sidecar Save (`MADV_POPULATE_WRITE`), Complete `9/9`-SKU Agent-Rooted Verification & Zero-Config Multi-Process Peer Discovery (`Section 15.9`):** Reusing pre-spawned `cuinterpose-io0..3` worker threads (`256 MiB` stripes [`16..256 MiB`], `2 MiB` `MADV_POPULATE_WRITE`-prefaulted `ftruncate` + `mmap(MAP_SHARED)` `tmpfs` fast path bypassing Linux `shmem_file_write_iter` `inode_lock` contention, with full worker join and automatic `pwrite64` fallback) accelerated pure GPU `CuInterpose` `DtoH` by **`1.36x - 2.64x` across all `9/9` GKE Standard multi-GPU Spot machine families** vs `v0.1.0` (`54/54` warm cycles across `18/18` profiles + **`9/9` Real GCE Spot `simulate-maintenance-event --with-extended-notifications=False` checkpoint saves `<= 107 s`** [`28.38 s` on `8x L4` to `96.60 s` on `16x A100` and `84.80 s` on `8x B200` `1,232.6 GiB`], `0` VRAM/CPU bit errors, `0` Xids, `0` `/tmp/snapshot-binaries` container mounts). On `8x H100` (`a3-highgpu-8g` / `a3-megagpu-8g`), `VRAM-Max` (`562.7-564.7 GiB`) `DtoH` dropped `41.68 s -> 15.78 s` (**`2.64x`**) and `37.96 s -> 15.72 s` (**`2.41x`**), cutting local capture to `21.26-21.45 s` (`44.05-47.81 s` Real Spot total save, `> 59 s` Spot margin); capping an `8x L4` Pod to `limits.cpu: 16` (`2` vCPUs/GPU) added only `+2.80 s` `DtoH` (`9.93 s -> 12.73 s`, `27.57 s` save). Because full `1.42 TiB` (`1,454.8 GiB` `VRAM+RAM-Max`) on `8x H100` remains GCS-upload-bound at `>= 13.7 GiB/s` (`98-104 s` in peak GCS cells, or `112.14-112.95 s` mean in `13.7-14.0 GiB/s` cells, where `3/3` consecutive Real GCE Spot preemptions cleanly aborted at `spotCaptureTimeoutSeconds=110` and rolled back to `N-1` with `0` bit errors), **keep `8x H100` host RAM `<= 650 GiB` (`~1.2 TiB` total) for reliable GCE Spot margin** and treat `> 650 GiB` host RAM (`1.42 TiB`) as best-effort on Spot (or Kueue / API eviction-backed). Meanwhile, `cuinterpose-coordinator` `active_peers` (`1..64` ranks, `max(explicit_env, active_peers)`) + `cuInit`-gated lazy `libcuinterpose_core.so` loading enabled zero-config elastic bounce sizing across `mp.spawn` and multi-hop single-node `Ray` (`4 -> 8 -> 4` GPU actors).
- **Single-Digest 500-Step `CuInterpose` Steady-State A/B Benchmarks & Agent-Rooted Multi-SKU GCE Spot Runs (`Sections 15.7 - 15.8`):** Showed **no detectable steady-state throughput overhead in compute-bound single-GPU training loops (`500` steps)**:
  - **`g2-standard-8` (`1x NVIDIA L4`, `v0.1.0-rc.14`):** **`37.6877 steps/s` (`26.5319 ms` mean step) without Hibernaut vs `37.6672 steps/s` (`26.5463 ms` mean step) with `libcuinterpose.so` preloaded (`-0.0544%` throughput delta / `+0.0543%` mean step latency delta, bit-identical `final_loss = 0.414062`)**.
  - **`g4-standard-48` (`1x NVIDIA RTX PRO 6000`, `v0.1.0-rc.16` & `v0.1.0-rc.17`):** **`212.6198 steps/s` (`4.7028 ms`) without Hibernaut vs `212.5189 steps/s` (`4.7050 ms`) with `libcuinterpose.so` preloaded (`-0.0475%` throughput delta in `v0.1.0-rc.16`; `-0.1957%` throughput delta in the `v0.1.0-rc.17` single-digest gate run, both within single-run thermal noise with bit-identical `final_loss = 0.414062`)**.
  - **Agent-Rooted GCE Spot `simulate-maintenance-event` Runs (`v0.1.0-rc.14` - `v0.1.1`):** `8-GPU` `g4-standard-384` (`8x RTX PRO 6000`) `187.18 GiB` 2-hop cross-VM saves in **`9.89 s - 15.83 s`** and restores in **`6.81 s - 7.20 s`** (plus `< 1 GiB` tight-memcg `8-GPU` DDP with `0` OOMKills); `a3-ultragpu-8g` (`8x H200`, `1` hop on warm 2-node pool at `~4.9 GiB/GPU`, `81.15 GiB`) in **`14.10 s` save / `26.80 s` cross-VM restore**; `a3-megagpu-8g` (`8x H100 Mega`, `565.7 GiB` `VRAM-Max` in `~20 s` local / `~42-46 s` total save; Tier B `85.77 GiB` in **`17.20 s` save / `14.84 s` cross-VM restore**); `g2-standard-96` (`8x L4`, `1` hop on 1-node maintenance reboot into new `boot_id` at `~4.9 GiB/GPU`, `73.04 GiB`) in **`23.96 s` save / `13.31 s` restore**; `a3-highgpu-1g` (`H100-80GB`) in **`5.38-9.09 s` save / `5.14-8.06 s` restore**; and `a2-ultragpu-1g` (`A100-80GB`) in **`18.18-18.93 s` save / `13.15-23.99 s` restore** (`0` Xids, `0` bit errors).
- **`26.75h` `v0.1.0-rc.8`, `48.02 h` `v0.1.0` & `14.1 h+` `v0.1.1` High-Churn Organic GCE Spot Soak KPIs (`Section 15.6`):** **`5/8` (`62.5%`) raw organic Spot preemptions warm-restored in `v0.1.0-rc.8` (`5/5` = `100%` warm-restore rate across all same-architecture `g2`/`L4` migrations; `3/8` hit intentional heterogeneous cross-GPU-family `ColdRestartFallback` onto `A100` before homogeneous `ComputeClass` pinning)**, followed by a **`48.02 h` `v0.1.0` `Gemma 2` (`2B`/`9B`/`27B` `FSDP`/`DDP`) organic GCE Spot soak (`6` `8-GPU` `S1`/`S2`/`S3` workloads submitted, `5` active, `0` false triggers, `1` organic `8-GPU` preemption + `49.41 s` save / `64.78 s` cross-zone warm restore on `g4-standard-384`, `0` corruptions)** and a **`14.1 h+` `v0.1.1` high-churn multi-GPU `FSDP` `Gemma 2` organic Spot soak (`8/8` `4-GPU` & `8-GPU` `FSDP` workloads across `6` SKUs with static VRAM `1.6x - 5.2x` single-GPU capacity, `4` real organic GCE Spot preemptions observed including `2`-hop `mp.spawn` `4x L4` `PyTorchJob`, `8x A100-40GB` `145.65 GiB` `FSDP` `81.67 s` save / `21.71 s` local restore, and `< 6s` cross-Pacific MultiKueue kernel/driver ABI preflight `ColdRestartFallback`, `0` unexpected homogeneous cold restarts)**.
- **GCE `simulate-maintenance-event` Multi-TiB / High-VRAM Single Runs (`2026-11-04`, pre-tag build `04f2d3e0`):** Evacuated **`1,448.48 GiB` (`1.415 TiB`: `544.49 GiB` H100 GPU VRAM + `903.99 GiB` host RAM) on `a3-highgpu-8g` in `100.83 seconds`** (upload-bound at `>= 13.7 GiB/s`; `<= 650 GiB` host RAM recommended for comfortable Spot margin) and **`670.15 GiB` on `g4-standard-384` (`8x RTX PRO 6000 Blackwell`) in `59.38 seconds`** inside the GCE Spot shutdown window (`min(110 s, 115 s - 8 s) = 107 s` effective capture budget minus GCE preemption detection lag on `120 s / 5 s` `ComputeClass` nodes).
- **Historical Spot & Speed-Hardened Runs (`v0.1.0-alpha.2` / `v0.1.0-alpha.3`):** Evacuated **`1.075 TiB` (`999.9 GiB` H200 GPU VRAM + `75.0 GiB` CPU RAM) on `a3-ultragpu-8g` in `70.62 seconds` (`15,654.4 MiB/s` / `125.2 Gbps`)** and **`630.67 GiB` on `8x H100` (`a3-megagpu-8g`) in `62.64 s` with `60.54 s` warm restore** (`99.99%` `2 MiB` PMD hugepage backing on `/checkpoints` `tmpfs`), while cutting GCS wire bytes by **`54.66%`** on CPU-RAM-heavy + `/dev/shm` DataLoader GPU workloads (`279.15 GiB -> 126.58 GiB`; note that the historical `alpha.2`/`alpha.3` `24 GiB /dev/shm` rows used multi-threaded `pigz` prior to `pigz`'s removal from the runtime image, whereas `v0.1.0-rc.9+` compresses `/dev/shm` via single-threaded `gzip` at `~8-21 MB/s`, so active Spot workloads should keep `/dev/shm` dense and **`< 512 MiB`**).
- **9-SKU x 2-Profile `v0.1.0-alpha.9` & `v0.1.0-rc.1` Pre-Agent-Rooted Baselines (`Section 15`, simulated Pod eviction `kubectl delete pod`):** Completed **`18/18` workloads and `54/54` multi-hop checkpoint/restore cycles (`0` bit errors)** in each campaign across `8x L4` through `8x B200` (`3,083.26 GiB` / `3.01 TiB` single-pod state), with all `9/9` `VRAM-Max` workloads (`31.51 s` to `85.83 s` in `alpha.9`; `27.36 s` to `83.58 s` in `v0.1.0-rc.1`) fitting within the `~107 s` GCE Spot budget.

```mermaid
flowchart LR
    P0["May 2026: Paused Exploration<br/>- Kubelet SIGTERM race at T=0s<br/>- gVisor 1-GPU limit<br/>- 133s-265s single-stream upload"]
    P1["Phase 1: Deep Research (Oct 2026)<br/>- Root-caused May 2026 failure<br/>- Selected native runc + CRIU + cuda-checkpoint<br/>- Designed Kubernetes Events & Prometheus metrics"]
    P2["Phase 2: Prototype v1 (1x L4)<br/>- system-node-critical agent<br/>- Blocking preStop hook<br/>- GCE preemption: 6.47s dump / 3.12s restore"]
    P3["Phase 3: Prototype v2 (2x & 8x L4)<br/>- Zero-NFS parallel HTTP/1.1 GCS engine<br/>- Direct CRIU page-server to GCS<br/>- 162.3 GiB in 85.52s (1,944 MiB/s)"]
    P4["Phase 4: Prototype v3 (A3 8x H100 Max VRAM)<br/>- Atomic PTRACE CuInterpose (NVLink P2P)<br/>- Direct Go process_vm_readv engine<br/>- 619.2 GiB (576 GiB VRAM) in 94.83s (6.7 GB/s)"]
    P5["Phase 5: Commit-Gated GC & Multi-Hop Rollback<br/>- N-1 deleted only after N verified in GCS<br/>- Auto rollback to N-1 on failed checkpoint<br/>- Nested PID-ns CRIU fixes for N>=2 hops"]
    P6["Phase 6: 3-Cluster Capstone E2E (v0.0.6)<br/>- MultiKueue + CCC across 2 regions<br/>- 11 live Spot migrations<br/>- Pod-slice cgroup/v2 reconstruction"]
    P7["Phase 7: Hardened Multi-SKU Engine (v0.1.0-alpha.2)<br/>- 1.075 TiB (8x H200) in 70.62s (125.2 Gbps)<br/>- Zero-elision + zstd (-53.9% RAM/shm wire)<br/>- HMAC-SHA256 manifests + ephemeral spillover"]
    P8["Phase 8: Agent-Rooted & PoC Release (v0.1.0)<br/>- Agent-rooted CRIU f3c21d70 + fexecve tmpfs<br/>- -0.0544% L4 / -0.0475% Blackwell 500-step A/B<br/>- 8x Blackwell 187.2 GiB in 9.89s save / 6.81s restore"]
    P9["Phase 9: Parallel Sidecar & 9-SKU v0.1.1<br/>- 1.36x-2.64x faster GPU DtoH across all 9 SKUs<br/>- 9/9 Real GCE Spot saves <=107s + auto mp.spawn/Ray<br/>- Multi-GPU FSDP high-churn organic Spot soak"]

    P0 --> P1 --> P2 --> P3 --> P4 --> P5 --> P6 --> P7 --> P8 --> P9
```

### Headline Milestones Achieved

| Milestone | Hardware & Workload | Total State (`VRAM` + `RAM`) | Total Evacuation Time (`Throughput`) | Local Restore Time | Key Breakthrough |
| :--- | :--- | :--- | :---: | :---: | :--- |
| **May 2026 Baseline** *(gVisor Pod Snapshots)* | `g2-standard-96` (`8x L4`) / `a3-megagpu-8g` (`8x 1-GPU pods`) | `195 GiB` - `600 GiB` | `171s - 265s` (`~0.45 - 1.1 GB/s`) | `79s - 133s` | Failed on real Spot preemption (`gps-agent` killed at `T=0s`); single-GPU per gVisor pod limit. |
| **Prototype v1** *(Native `runc` + CRIU + `cuda-checkpoint`)* | `g2-standard-12` (`1x L4`, GCE `simulate-maintenance-event`) | `0.86 GiB` VRAM | **`6.47s`** | **`3.12s`** | Survived `gcloud compute instances simulate-maintenance-event` via `system-node-critical` + blocking `preStop` hook. |
| **Prototype v2** *(Multi-GPU DDP + Parallel GCS)* | `g2-standard-24` (`2x L4`, `torchrun --nproc_per_node=2`) | `2.13 GiB` VRAM (`5.16 GiB` image) | **`17.70s`** (`6.00s` dump + `11.70s` GCS) | **`4.50s`** | Preserved `c10d` `TCPStore` & NCCL rings across nodes with zero shared PVC/NFS. |
| **Prototype v2.5** *(8-GPU `page-server` Streaming)* | `g2-standard-96` (`8x L4`, `torchrun --nproc_per_node=8`) | `127.5 GiB` VRAM + `31.0 GiB` RAM (`162.26 GiB`) | **`85.52s`** (`1,943.7 MiB/s`, `668ms` tail) | **`26.78s`** (`9.36s` CUDA) | Eliminated `42.5M` kernel `tmpfs` page allocations during dump; cut `cuda_restore` from `55.6s` to `9.36s`. |
| **Prototype v3** *(Max-VRAM `A3` + `CuInterpose` + `direct` `process_vm_readv`)* | `a3-megagpu-8g` (`8x H100 80GB`, `torchrun --nproc_per_node=8`, NVLink P2P enabled) | **`576.00 GiB` VRAM + `23.37 GiB` RAM (`619.22 GiB` / `20,330` chunks)** | **`94.83s` (`1m34.826s`, `6,700.1 MiB/s` = `56.2 Gbps`, `474ms` tail)** | **`73.47s`** (`49.12s` CRIU + `24.15s` CUDA) | **2.90x faster** than single-socket CRIU (`275.45s`), evacuating **90% of `8x H100` HBM3** inside the `120s` Spot window. |
| **Prototype v3.1** *(Commit-Gated GC & Multi-Hop Safe Rollback)* | `g2-standard-96` (`8x L4`, multi-hop `N=1 -> 2 -> 3` preemptions) | `19.28 GiB` per hop (`1,137` objects) | **`9.70s`** (`2,036.8 MiB/s`) + **`1.00s`** GC of $N-1$ | **`12.50s - 13.10s`** | Preserves Snapshot $N-1$ until Snapshot $N$ is verified in GCS; auto-purges partial failed uploads and rolls back to $N-1$. |
| **GKE Hibernaut `v0.0.6`** *(Full-Stack 3-Cluster Capstone E2E)* | `MultiKueue 0.19.4` + `CCC` + historical Slurm prototype across `us-central1` & `us-east1` (`g2-standard-8` Spot L4) | `2.0 - 4.1 GiB` per job (`11` live preemptions across `8` GPU jobs) | **`3.76s - 11.80s`** (`540 - 791 MiB/s` incl. WAN) | **`4.52s - 7.89s`** (`1.99s` local CRIU+CUDA) | Live cross-region (`us-east1 -> us-central1`) MultiKueue continuation, `3x` multi-hop, and pod-slice `cgroup/v2` reconstruction. |
| **GKE Hibernaut `v0.1.0-alpha.2`** *(Hardened Multi-SKU & RAM-Heavy Engine)* | `a3-ultragpu-8g` (`8x H200`), `g4-standard-384` (`8x Blackwell`), `a3-megagpu-8g` (`8x H100`), `g2-standard-96` (`8x L4`) | **`1,074.9 GiB` (`1.075 TiB` H200)** & **`287.6 GiB` (`176 GiB` RAM + `24 GiB` `/dev/shm`\* + `84.6 GiB` VRAM)** | **`70.62s` (`15,654.4 MiB/s` = `125.2 Gbps`, `49.4s` Spot margin)** on `1.075 TiB` H200 | **`108.94s`** (`1.075 TiB` H200, `131.1 Gbps` dl); **`84.53s`** (`287.6 GiB` RAM+shm) | **1.46x faster** `1.075 TiB` H200 dump (`-32.48s`), **1.47x faster** cross-region Blackwell restore (`102.71s`), **`53.88%` GCS wire savings**, `HMAC-SHA256` manifests & ephemeral spillover. |
| **GKE Hibernaut `v0.1.0-alpha.3`** *(Speed & Reliability Hardening)* | `a3-megagpu-8g` (`8x H100`), `g4-standard-384` (`8x Blackwell`), `g2-standard-96` (`8x L4` & `283.6 GiB` RAM+`/dev/shm`\*+VRAM) | **`630.67 GiB` (`8x H100`)**, **`663.94 GiB` (`8x Blackwell`)**, **`162.49 GiB` (`8x L4`)**, **`283.57 GiB` (`RAM+shm`\*)** | **`62.64s` (`8x H100`)**, **`62.40s`** (`8x Blackwell`), **`30.03s` (`8x L4`)**, **`65.33s` (`283.6 GiB` RAM+shm\*)** | **`60.54s` (`8x H100`, `-10.8%`)**, **`35.98s` (`8x L4`, `-9.5%`)**, **`115.39s` (`283.6 GiB` RAM+shm, `-4.7%`)** | Atomic CUDA quiesce (`80` threads in `149ms`), dynamic `memory.max` elevation (`48 -> 354.3 GiB`), `huge=always` (`99.99%` `2 MiB` PMD hugepages), 4-thread `LoadAllocations` (`9.31s` on `571.7 GiB` H100), `79ms` batched VMM remap. |

*\*Historical `/dev/shm` Compression Note: The `v0.1.0-alpha.2` and `v0.1.0-alpha.3` `24 GiB /dev/shm` rows above were captured using multi-threaded `pigz` prior to `pigz`'s removal from the runtime image. On `v0.1.0-rc.9+` (`v0.1.1`), CRIU `tmpfs` capture compresses `/dev/shm` via single-threaded `gzip` (`~8-21 MB/s`) within GCE's `120 s` Spot preemption window (`~107 s` effective capture budget on Hibernaut `ComputeClass` / `system-config.yaml` nodes; `<= 28 s` on unconfigured default `30 s` kubelet pools), so **active Spot workloads should keep `/dev/shm` dense and `< 512 MiB`**.*

---

## 2. Phase 1: Deep Research & Root-Cause Analysis of the May 2026 Blocker

### 2.1 Why the May 20, 2026 Test Failed on Real GCE Spot Preemption
In May 2026, testing Spot preemption via a mock metadata server succeeded, but triggering a real GCE Spot preemption (`TERMINATE_ON_HOST_MAINTENANCE`) caused immediate workload failure before any snapshot could be captured. Tracing GKE's `GracefulNodeShutdown` state machine revealed two simultaneous races at `T=0s`:

1. **Race 1 (`gps-agent` Terminated in Phase 1):** When `systemd-logind` notifies Kubelet of node shutdown, Kubelet enters Phase 1 (`T = 0s .. 90s`) and sends `StopContainer` (`SIGTERM`) to all non-critical pods on the node. Because `pod-snapshot-agent` (`gps-agent`) lacked `priorityClassName: system-node-critical`, Kubelet killed the snapshot agent at `07:30:39`, one second before the controller created the `PodSnapshotManualTrigger` (`07:30:40`).
2. **Race 2 (Workload `SIGTERM` Tears Down CUDA Contexts):** Simultaneously at `T=0s`, Kubelet sent `SIGTERM` to the PyTorch training container. Once Python/PyTorch receives `SIGTERM`, it begins destroying CUDA contexts and child processes, rendering an in-memory checkpoint impossible.

### 2.2 Ecosystem Developments (May - October 2026)
Our ecosystem investigation highlighted several complementary developments:
- **GKE Pod Snapshot Sandbox Checkpointing:** gVisor-based Pod Snapshots (`containerd-shim-runsc-v1`) provide fast sandbox checkpointing for inference serving, with single-GPU sandbox scope and a `60.0s` checkpoint deadline.
- **GKE Labs `pod-migration` (`https://github.com/gke-labs/pod-migration`):** Provides `PodMigration` CRDs and `SchedulingGate` orchestration integrated with the Kubernetes Eviction API (`CREATE v1/Pod/eviction`). GKE Hibernaut is a complementary GPU-training sibling to `pod-migration`, sharing the pod-level evacuation and replacement model (using `CuInterpose` + `CRIU` rather than gVisor) with potential long-term convergence.
- **NVIDIA Open-Source `ai-dynamo/snapshot` (September 2026):** Demonstrated Kubernetes snapshot controller/agent orchestration on **native `containerd`/`runc`** using Linux **CRIU** and NVIDIA's driver utility **`cuda-checkpoint`** (R550+ / CUDA 12.4+), plus **`CuInterpose`** (`libcuinterpose.so`) for `cuMem` VMM and NVLink P2P mappings.
- **120s Guaranteed GCE Spot Preemption Notice (GA Sept 30, 2026):** GCE guaranteed the 120s preemption window in GA on supported Spot VM shapes.

### 2.3 Strategic Architectural Decision
Rather than requiring sandbox virtualization or modifying node-level Kubelet binaries, we built a **native `runc` + CRIU + `cuda-checkpoint` Spot Checkpoint/Restore Engine** (`hibernaut-controller` + `hibernaut-agent`) by adapting `ai-dynamo/snapshot` for GKE Spot GPU node pools, paired with **GCE Spot Capacity Advisor** and **Kueue / MultiKueue** orchestration.

---

## 3. Phase 2: Prototype v1 - Single-GPU Spot Preemption & Five GKE Compatibility Fixes

We provisioned a GKE Standard cluster in `us-central1-a` (selected via `gcloud alpha compute advice capacity` with a **`0.89` obtainability score** for Spot L4 GPUs) and built the core preemption-to-restore pipeline in [`cmd/hibernaut-controller/main.go`](../cmd/hibernaut-controller/main.go) and [`cmd/hibernaut-agent/main.go`](../cmd/hibernaut-agent/main.go).

### 3.1 How the Preemption Shield Works Without Modifying Kubelet
To prevent Kubelet from sending `SIGTERM` to the PyTorch container during `GracefulNodeShutdown` Phase 1:
1. **Mutating Webhook** injects `180 s` default pod termination grace paired with `120 s` kubelet total shutdown grace / `5 s` critical-pod grace = `115 s` non-critical grace on `ComputeClass` or [`deploy/cluster/system-config.yaml`](../deploy/cluster/system-config.yaml) nodes (giving an effective GCE Spot capture budget of **`min(110 s, 115 s - 8 s) = 107 s` minus GCE preemption detection lag**, vs **`min(300 s, terminationGracePeriodSeconds - 10 s)`** for Kubernetes API / Kueue evictions) and a **blocking `lifecycle.preStop.httpGet` hook (`http://127.0.0.1:18443/prestop`)** into every opted-in pod.
2. **`hibernaut-agent` DaemonSet** runs on every GPU node with `priorityClassName: system-node-critical` and `hostNetwork: true`, listening on `127.0.0.1:18443/prestop` while concurrently polling the GCE Metadata Server (`/preempted`, `/maintenance-event`, `/upcoming-maintenance`, `/preemption-notice`) every `500ms`.
3. When GCE Spot preemption fires, Kubelet invokes the container's `preStop` HTTP hook *before* sending `SIGTERM`. `hibernaut-agent` holds the HTTP request open while it freezes and checkpoints GPU VRAM + CPU RAM, streams the snapshot to GCS, updates the `Hibernaut` CR, and only then returns `HTTP 200 OK`.

### 3.2 Five Key GKE `UBUNTU_CONTAINERD` Findings & Fixes
Adapting `ai-dynamo/snapshot` to run on GKE `UBUNTU_CONTAINERD` (Ubuntu 24.04.5 LTS, kernel `6.8`, containerd `2.2`, NVIDIA driver `R580+`) uncovered five critical GKE-specific requirements:

1. **Unlocking `system-node-critical` Outside `kube-system` on GKE:** GKE's `PriorityClass` admission plugin rejects `system-node-critical` pods outside `kube-system` unless the namespace contains a `ResourceQuota` with a `scopeSelector` for `PriorityClass: In [system-node-critical]` (`hibernaut-critical-pods`).
2. **GKE Host NVIDIA Driver Mount (`/home/kubernetes/bin/nvidia`):** GKE installs host NVIDIA driver libraries (`libcuda.so.1`, `nvidia-smi`) under `/home/kubernetes/bin/nvidia` rather than standard `/usr/lib/x86_64-linux-gnu`. Mounting `hostPath: /home/kubernetes/bin/nvidia` at `/usr/local/nvidia` prevented `cuda-checkpoint-helper` from falling back to the container's CUDA forward-compatibility stub.
3. **Kubelet `PodResources` Device ID Resolution (`nvidia0` -> `GPU-<uuid>`):** GKE's built-in `nvidia-gpu-device-plugin` reports device minor names (`nvidia0`, `nvidia1`). [`resolvePodResourceDeviceID`](../third_party/ai-dynamo-snapshot/agent/pkg/cuda/cuda.go) translates `nvidia<N>` to its physical `GPU-<uuid>` via `/host/proc/driver/nvidia/gpus/*/information`.
4. **AppArmor `securityfs` Mount & Stale `/run/criu.kdat` Hygiene:** Mounting `hostPath: /sys/kernel/security` read-only into `hibernaut-agent` and isolating `/run/criu.kdat` inside a container-private `/run` `emptyDir` allowed CRIU to checkpoint and restore AppArmor labels cleanly.
5. **Container-OS-Agnostic Restore Bundle via `patchelf` (`PT_INTERP` + `DT_RUNPATH`) & Agent-Rooted Execution:** Patching `/snapshot-binaries/criu` and plugins with `patchelf --set-interpreter /tmp/snapshot-binaries/libc/ld-linux-x86-64.so.2 --set-rpath /tmp/snapshot-binaries/libc:/tmp/snapshot-binaries/lib` and running `criu restore` from `hibernaut-agent`'s own read-only `/` (`criu-agent-nsenter` + static `nsrestore`) made restore completely independent of the workload container's OS, shell, and `glibc` version.

---

## 4. Phase 3: Prototype v2 - Multi-GPU DDP (`2x` & `8x L4`), Zero-NFS Parallel GCS, and Direct `page-server` Streaming

### 4.1 Multi-GPU `torchrun` DDP Support (`NCCL` + `c10d` `TCPStore`)
Extending from 1 GPU to 2-GPU and 8-GPU `torchrun --standalone --nproc_per_node=8` (`DistributedDataParallel` with `nccl`) solved four multi-process / multi-GPU challenges:
1. **Deterministic GPU Ordinal-to-UUID Mapping:** [`orderDRAUUIDsByRuntime`](../third_party/ai-dynamo-snapshot/agent/pkg/cuda/cuda.go) maps rank $0..7$ GPUs deterministically from source node UUIDs to target node UUIDs.
2. **Parallel 8-GPU `cuda-checkpoint` & `cuda-restore`:** Parallelizing `RestoreAndUnlockProcessTree` across all 8 rank PIDs on `8x L4` (`127.5 GiB` VRAM) reduced `cuda_restore` from **`55.56s` down to `8.85s - 9.36s` (a 6.0x speedup)**.
3. **Preserving Established Loopback TCP Sockets (`c10d` & `NCCL`):** Enabled `TcpEstablished: true` and `NetworkLock: SKIP` with `snapshot_inet_remap.so` so established TCP connections rewrite the old Pod IP to the new Pod IP transparently upon restore.
4. **Automatic `CuInterpose` Injection:** `hibernaut-controller` automatically injects `CuInterpose` whenever `nvidia.com/gpu >= 1` so NVLink and PCIe P2P mappings remain remappable across physical GPUs.

### 4.2 Eliminating `tmpfs` Kernel Lock Contention & Building the Direct `page-server` GCS Streamer
Scaling the 8-GPU `g2-standard-96` (`8x L4`, `32 Gbps` NIC) workload up to **`127.5 GiB` VRAM + `31.0 GiB` CPU RAM (`162.26 GiB` image across `5,852` chunks)** compared five storage and streaming architectures in [`gcsstore.go`](../pkg/gcsstore/gcsstore.go) and [`pageserver.go`](../pkg/gcsstore/pageserver.go):

| Architecture Tested on `g2-standard-96` (`8x L4`) | Workload Size | `cuda_checkpoint` | `criu_dump` (+ Stream) | Post-Dump GCS Tail | **Total Evacuation Time** | Key Technical Finding |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| **1. `pd-ssd` Disk Staging** | `106.24 GiB` (`95.5G` VRAM) | `9.34s` | `119.69s` | `31.08s` | **`160.11s`** | Bottlenecked by GCE `pd-ssd` write throughput cap (`~0.89 GiB/s`). |
| **2. `tmpfs` Sequential (`criu_dump -> gcs_upload`)** | `162.25 GiB` (`127.5G` VRAM) | `11.57s` | `96.69s` | `39.52s` | **`148.06s`** | CRIU writes almost all pages into a single `pages-1.img` file, leaving a `39.52s` post-dump upload tail. |
| **3. `tmpfs` Sub-File Pipelined + `FALLOC_FL_PUNCH_HOLE`** | `162.25 GiB` (`127.5G` VRAM) | `11.71s` | `135.58s` | `1.15s` | **`148.93s`** | **Kernel `mm/shmem.c` finding:** `shmem_fallocate` (`PUNCH_HOLE`) acquires exclusive `down_write(&inode->i_rwsem)` and `i_pages` XArray locks 5,158 times, stalling CRIU's `shmem_file_write_iter` by `+38.9s`. |
| **4. `tmpfs` Sub-File Pipelined Lockless `pread64`** | `162.25 GiB` (`127.5G` VRAM) | `11.72s` | `105.05s` | `1.09s` | **`118.92s`** | Lockless RCU `pread64` (`shmem_file_read_iter`) eliminated inode write-lock contention and cut post-dump tail by **97.2%** (`39.52s -> 1.09s`). |
| **5. Direct CRIU `page-server` to GCS Ring Buffer** | `162.26 GiB` (`127.5G` VRAM) | **`11.53s`** | **`73.06s`** | **`0.668s`** | **`85.52s`** | **Breakthrough (`-33.4s` faster than `tmpfs`):** Streaming pages from CRIU into reusable buffers (`pageserver.go`) bypassed **42.5 million** kernel `tmpfs` page allocations (`1,943.7 MiB/s`, `0 GiB` `tmpfs` used). |

### 4.3 Fast Userspace-Buffered GCS Download & Async `tmpfs` Cleanup
- **128x-1024x Reduction in `pwrite64` Syscalls ([`gcsstore.go`](../pkg/gcsstore/gcsstore.go)):** Buffering HTTP chunks in userspace before executing `f.WriteAt` cut download time on `g2-standard-96` (`162.25 GiB`) by **45.2 seconds** to **`97.07s` (`1,707.6 MiB/s`)**.
- **Async Non-Blocking `tmpfs` Unlink ([`cleanupLocalSnapshotAsync`](../cmd/hibernaut-agent/main.go)):** Atomic `os.Rename` to `.cleanup-*` followed by a background `os.RemoveAll` inside a `defer` reduced post-restore cleanup latency from **`12.9s` to `0.14ms` (`140 us`)** and eliminated `tmpfs` leaks on failed restores.

---

## 5. Phase 4: Prototype v3 - `a3-megagpu-8g` (`8x H100 80GB`), Atomic `CuInterpose`, and Breaking the CRIU Bottleneck at Max VRAM (`576 GiB` VRAM)

### 5.1 Discovering `a3-megagpu-8g` Capacity via GCE Spot Capacity Advisor API
Querying the GCE Spot Capacity Advisor API (`POST .../regions/us-central1/advice/capacity`) revealed when `a3-highgpu-8g` had an obtainability score of `0.1` (stocked out) across zones while **`a3-megagpu-8g` (`8x NVIDIA H100 80GB` = `640 GiB` HBM3, `208 vCPUs`, `1,872 GiB` DDR5 RAM, `200 Gbps` primary gVNIC)** had a **`0.9` obtainability score and `0.9` uptime score**, provisioning in under 90 seconds.

### 5.2 Solving the `CuInterpose` (`NCCL_CUMEM_ENABLE=1` NVLink P2P) Restore Race
On `a3-megagpu-8g`, all 8 H100 GPUs communicate over `900 GB/s` NVLink/NVSwitch using CUDA Virtual Memory Management (`cuMemCreate`, `cuMemMap`, `cuMemExportToShareableHandle` POSIX FDs). Setting CRIU `LeaveStopped = true` and seizing application threads via `PTRACE_SEIZE` across `RestoreAndUnlockProcessTree` and `RestoreCuInterpose` (before releasing `ptrace` and writing `/snapshot-control/restore-complete`) guarantees zero un-remapped instructions execute on peer memory.

### 5.3 Max-VRAM (`576.00 GiB` VRAM / `619.22 GiB` Image) Shootout on `a3-megagpu-8g`: Baseline vs `threads` vs `direct` (`PE_DIRECT_PROC_VM`)

Allocating **`72.00 GiB` per GPU (`576.00 GiB` total tensor VRAM across 8 H100 GPUs, `90%` of physical HBM3)** plus **`23.37 GiB` of CPU RAM** produces a **`619.22 GiB` (`634,080.5 MiB`) checkpoint image across `20,330` chunks**. Standard single-socket CRIU `page-server` took **`275.45s`** (`criu_dump: 244.48s` over a single TCP loopback socket at `~2.53 GiB/s`).

With **`PE_DIRECT_PROC_VM` (`direct`, Default)**, patched CRIU (upstream development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, post-`v4.2.1`, `v4.2.1-dev`) sends only a **32-byte control descriptor (`flags = PE_DIRECT_PROC_VM | PE_PRESENT`)** containing `(real_pid, vaddr, nr_pages)` for each VMA run, and **32 parallel Go `directReadWorker` goroutines** call `unix.ProcessVMReadv` directly from the stopped PyTorch rank processes' address space into GCS upload buffers (`zero TCP loopback copy`, `zero pipe splice`):

| Metric | Baseline (Single-Socket CRIU Parasite Pipe) | Solution 1 (`threads`: 8 C `pthread` Workers + 8 TCP Sockets) | **Solution 2 (`direct`: Metadata-Only CRIU + 32 Go `process_vm_readv` Workers)** |
| :--- | :---: | :---: | :---: |
| **Allocated GPU VRAM (`8x H100 80GB`)** | `576.00 GiB` (`72 GiB/GPU`, `90%` HBM3) | `576.00 GiB` (`72 GiB/GPU`, `90%` HBM3) | **`576.00 GiB` (`72 GiB/GPU`, `90%` HBM3)** |
| **Allocated CPU RAM (`8 Ranks`)** | `23.37 GiB` | `23.37 GiB` | **`23.37 GiB`** |
| **Total Snapshot Size (`Chunks`)** | `619.22 GiB` / `634,080.5 MiB` (`20,330` chunks) | `619.22 GiB` / `634,080.4 MiB` (`20,330` chunks) | **`619.22 GiB` / `634,080.5 MiB` (`20,330` chunks)** |
| **Phase 1: 8-GPU `cuda_checkpoint` (PCIe Gen5)** | `28.74s` (`20.04 GiB/s`) | `31.08s` (`18.53 GiB/s`) | **`28.28s` (`20.37 GiB/s`)** |
| **Phase 2: `criu_dump` + Parallel GCS Stream** | `244.48s` (`2.53 GiB/s`) | `74.28s` (`8.34 GiB/s`, **3.29x faster**) | **`65.11s` (`9.51 GiB/s`, 3.75x faster!)** |
| **Phase 3: Post-Dump GCS Tail (`Finish`)** | `607ms` (`19,712 / 20,330` streamed) | `3.89s` (`19,200 / 20,330` streamed) | **`474ms` (`19,712 / 20,330` streamed)** |
| **Total Preemption Evacuation Time** | **`275.45s` (`4m35.449s`)** | **`110.25s` (`1m50.251s`)** | **`94.83s` (`1m34.826s`)** |
| **Effective End-to-End GCS Upload Throughput** | `2,350.1 MiB/s` (`19.7 Gbps`) | `5,760.9 MiB/s` (`48.3 Gbps`) | **`6,700.1 MiB/s` (`6.54 GiB/s` / `56.2 Gbps`)** |
| **Speedup vs Baseline** | `1.00x` | `2.50x` (`-165.20s` saved) | **`2.90x` (`-180.62s` saved!)** |
| **Fits in `120s` GCE Spot Preemption Window?** | **No (`155.5s` over)** | **Yes (`9.75s` margin)** | **Yes (`25.17s` margin inside `120s`)** |
| **Local 8-GPU Restore (`criu` + `cuda` + `CuInterpose`)** | Verified via Solution 1 & 2 | **`68.60s`** (`48.63s` CRIU + `19.77s` CUDA) | **`73.47s`** (`49.12s` CRIU + `24.15s` CUDA), `exit_code=0` |

---

## 6. Phase 5: Commit-Gated Garbage Collection, Safe Rollback to $N-1$, and Multi-Hop CRIU Checkpoints

### 6.1 Commit-Gated $N-1$ Deletion & Automatic Rollback Architecture

```mermaid
sequenceDiagram
    participant PodN as Preempted Pod (Attempt N)
    participant Agent as hibernaut-agent
    participant GCS as GCS Bucket (hibernaut/)
    participant CR as Hibernaut CR
    participant Ctrl as hibernaut-controller
    participant PodNext as Replacement Pod (Attempt N+1)

    Note over CR,GCS: State before Preemption: lastSnapshotID = Snap(N-1)
    PodN->>Agent: Preemption Signal (MDS / preStop)
    Agent->>CR: Set previousSnapshotID = Snap(N-1), inProgressSnapshotID = Snap(N)
    Agent->>GCS: Stream Snap(N) chunks + write gcs-index.json last
    alt Snap(N) Succeeds & VerifySnapshotCommitted Passes
        Agent->>GCS: VerifySnapshotCommitted(Snap(N)) -> OK (gcs-index.json + manifest.yaml valid)
        Agent->>CR: Commit lastSnapshotID = Snap(N), inProgressSnapshotID = ""
        Agent->>GCS: DeleteSnapshot(Snap(N-1)) via 64 parallel workers
        Agent->>CR: Clear previousSnapshotID = "", increment gcDeletedSnapshots & gcReclaimedBytes
        Ctrl->>PodNext: Inject restore-from = Snap(N)
    else Snap(N) Fails or Node Dies Before Commit
        Agent->>GCS: DeleteSnapshot(Snap(N)) (purges partial uncommitted chunks)
        Agent->>CR: Roll back lastSnapshotID = Snap(N-1), clear inProgressSnapshotID = ""
        Ctrl->>GCS: VerifySnapshotCommitted(lastSnapshotID) on Pod admission
        Ctrl->>PodNext: Inject restore-from = Snap(N-1) (Safe Rollback!)
    end
```

### 6.2 CRIU Fixes for Multi-Hop (`N >= 2`) Checkpoints on Already-Restored Pods
Checkpointing a pod that was itself restored by `snapshot-restore-proxy` (`N >= 2`, where `snapshot-restore-proxy` is PID `1` of the outer container PID namespace and `torchrun` runs in a nested child PID namespace) required two patches in [`third_party/criu/criu-gke-hibernaut.patch`](../third_party/criu/criu-gke-hibernaut.patch):
1. **`PARASITE_CMD_GET_PROC_FD` (`criu/pie/parasite.c`):** Falls back to `sys_open("/proc", O_RDONLY, 0)` when `sys_mount` inside an unprivileged AppArmor-confined container returns `-EACCES` or `-EPERM`.
2. **`PARASITE_CMD_DUMP_CGROUP` (`criu/pie/parasite.c`):** Falls back to `sys_openat(proc, "self/cgroup", O_RDONLY, 0)` when nested-PID-namespace `self/task/<inner_tid>/cgroup` lookup returns `-ENOENT`.

---

## 7. Reliability, Fallback Policies & Edge-Case Recovery

1. **Configurable `FallbackPolicy` (`ColdRestart` vs. `Fail`) & Bounded Restore Retries:** On unrecoverable snapshot/compat failure, `ColdRestart` cleanly execs step 0 (`restartCount == 0`), while `Fail` suspends the parent workload (`FallbackFailHalted`) and preserves failed snapshots for `controller.failedSnapshotTTLHours` (`24h` default).
2. **GPU Model & Driver Compatibility Pre-Restore Check (`GatePreflight` + `GateInspect`):** Verifies CPU ISA, GPU count, GPU model, `NVSwitch` topology, `R580+` driver version, `CuInterpose` identity, and container image digest in `< 0.5 s` (`4 KiB` `manifest.yaml` header) before downloading bulk chunks.
3. **CSI Persistent & Dataset Mounts:** Externalizes shared CSI/network mounts (`PD RWO`, `Filestore RWX`, read-only `GCSFuse CSI`), runs confined `O_PATH` `openat2` pre-commit `syncfs(2)`, and captures Pod-local `emptyDir`s into `rootfs-diff.tar`.

---

## 8. Multi-Pool Natural Preemption Soak Tests (`36+` Hours Historical Prototype Campaign)

### 8.1 Phase 1: 12-Hour Parallel Soak Test (`g2-standard-96` + `a3-megagpu-8g`, `565.68 GiB` High-Entropy VRAM)
Both workloads (`122.65 GiB` across `8x L4`, and `443.03 GiB` across `8x H100`) ran continuously for **`12.22 hours` (`22,000` steps each = `44,000` total multi-GPU DDP steps)** with `all_8_gpus_in_sync = true` and `vram_checksum_errors = 0`.

### 8.2 Phase 2: 24-Hour 6-Workload Multi-Pool Parallel Natural Preemption Soak Test (`28` GPUs, `896.66 GiB` High-Entropy VRAM)
Deployed **6 concurrent multi-GPU DDP workloads (`~70%` high-entropy VRAM)** across **4 Spot GPU node pools** (`us-central1-a`, `us-central1-b`, `us-central1-c`) with `PreemptionNoticeDuration: 120s` for **24 hours**:

| Workload | Machine Type & GPUs | Allocated High-Entropy VRAM (`~70%`) | Cumulative Steps (`2.0s/step`) | Cumulative Net Compute Time | Natural Spot Preemptions | Live CRIU + CUDA Restores | Snapshot Duration Range | Restore Duration Range | Multi-GPU Sync & Checksum Errors | Wall-Clock Accounting Match |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`spot-fleet-g2-8gpu`** | `g2-standard-96` (`8x L4 24GB`) | `122.65 GiB` (`69.58%`) + `28.70 GiB` RSS | `35,522` | **`19.73h`** | **`9`** (`8` full + `1` mid-restore) | **`9`** (`100%`) | `49.26s - 50.25s` (`159.9 GiB` at `4.61 - 4.71 GiB/s`) | `2m11.46s - 2m33.67s` | **`0` / `0`** | **`99.99%`** |
| **`spot-fleet-a2-2gpu-a`** | `a2-highgpu-2g` (`2x A100 40GB`) | `55.16 GiB` (`69.84%`) + `7.08 GiB` RSS | `42,495` | **`23.61h`** | `0` | `0` | N/A | N/A | **`0` / `0`** | **`100.00%`** |
| **`spot-fleet-a2-2gpu-b`** | `a2-highgpu-2g` (`2x A100 40GB`) | `55.16 GiB` (`69.84%`) + `7.08 GiB` RSS | `42,570` | **`23.65h`** | `0` | `0` | N/A | N/A | **`0` / `0`** | **`100.00%`** |
| **`spot-fleet-a2-4gpu-a`** | `a2-highgpu-4g` (`4x A100 40GB`) | `110.33 GiB` (`69.84%`) + `14.16 GiB` RSS | `41,212` | **`22.90h`** | **`1`** | **`2`** | `50.78s` (`135.1 GiB` at `3.79 GiB/s`) | `1m48.03s - 1m54.31s` | **`0` / `0`** | **`100.00%`** |
| **`spot-fleet-a2-4gpu-b`** | `a2-highgpu-4g` (`4x A100 40GB`) | `110.33 GiB` (`69.84%`) + `14.16 GiB` RSS | `42,340` | **`23.52h`** | **`1`** | `0` (`ColdRestart` verified) | N/A | N/A | **`0` / `0`** | **`100.00%`** |
| **`spot-fleet-a3-mega-8gpu`** | `a3-megagpu-8g` (`8x H100 80GB`) | `443.03 GiB` (`69.94%`) + `29.61 GiB` RSS | `42,975` | **`23.88h`** | `0` | `0` | N/A | N/A | **`0` / `0`** | **`100.00%`** |

---

## 9. Historical Prototype Benchmark Reference Table

| Machine Shape & GPU Count | Workload & Mode | Active State (`VRAM` + `CPU RAM`) | Total Snapshot Size (`Chunks`) | Phase 1: `cuda_checkpoint` | Phase 2: `criu_dump` (+ Stream) | Phase 3: Post-Dump GCS Tail | **Total Evacuation Time (`Throughput`)** | **Parallel GCS Download (`Throughput`)** | **Local Restore (`criu` + `cuda`)** | Fits in `120s` Spot Window? |
| :--- | :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`g2-standard-12` (`1x L4 24GB`)** | 1-GPU PyTorch (`simulate-maintenance-event`) | `0.86 GiB` VRAM | `~2.1 GiB` | `0.77s` | `5.61s` | N/A | **`6.47s`** | N/A | **`3.12s`** | **Yes (`113.5s` margin)** |
| **`g2-standard-24` (`2x L4 24GB`)** | 2-GPU `torchrun` DDP (Sequential GCS) | `2.13 GiB` VRAM | `5.16 GiB` (`308` chunks) | `2.12s` | `3.78s` | `11.70s` | **`17.70s`** (`440.8 MiB/s`) | `22.98s` (`224.4 MiB/s`) | **`4.50s`** | **Yes (`102.3s` margin)** |
| **`a2-highgpu-4g` (`4x A100 40GB`)** | **4-GPU DDP (Natural GCE Spot Preemption, `direct` `page-server` + `CuInterpose`)** | **`110.33 GiB` VRAM + `14.16 GiB` RAM** | **`135.14 GiB` (`4,464` chunks)** | **`13.38s`** | **`35.69s`** | **`1.47s`** | **`50.78s` (`3,790.2 MiB/s`)** | **`69.92s - 76.28s`** | **`38.07s`** | **Yes (`69.2s` margin)** |
| **`g2-standard-96` (`8x L4 24GB`)** | **8-GPU DDP (8x Natural GCE Spot Preemptions, `direct` `page-server` + `CuInterpose`)** | **`122.65 GiB` VRAM + `28.70 GiB` RAM** | **`159.93 GiB` (`5,536` chunks)** | **`13.45s - 14.08s`** | **`34.67s - 35.42s`** | **`0.46s - 0.78s`** | **`49.26s - 50.25s` (`4,610 - 4,710 MiB/s`)** | **`97.86s - 115.65s`** | **`33.42s - 38.02s`** | **Yes (`69.8s - 70.7s` margin)** |
| **`a3-megagpu-8g` (`8x H100 80GB`)** | **8-GPU DDP (`CuInterpose` + `direct`, Default)** | **`576.00 GiB` VRAM + `23.37 GiB` RAM** | **`619.22 GiB` (`20,330` chunks)** | **`28.28s`** | **`65.11s`** | **`0.474s`** | **`94.83s` (`6,700.1 MiB/s`)** | **`298.22s`** | **`73.47s`** | **Yes (`25.2s` margin)** |

---

## 10. Ecosystem Orchestration, Turnkey Packaging & Fleet Telemetry

- **Single Production Engine Consolidation:** Every GPU workload runs CRIU `page-server` + `direct` `PE_DIRECT_PROC_VM` + automatic pure CUDA-only `CuInterpose` injection whenever `nvidia.com/gpu >= 1`.
- **Workload Orchestration:** Unified owner resolution across `batch/v1` `Job`, `jobset.x-k8s.io` `JobSet`, single-Pod Kubeflow `PyTorchJob` (`1..8` GPUs), `Indexed` `Job` and `JobSet` `independent-tasks` sweeps, Kueue `v1beta2` in-place priority preemption (`Suspended` phase without cordoning the GPU node), and MultiKueue cross-region continuation (`workloads/<logicalKey>/state.json`).
- **Obtainability & Packaging:** Turnkey `ComputeClass` templates across all 9 GKE GPU machine families, GCE Spot Capacity Advisor zone scoring, keyless GKE Workload Identity Federation on `hostNetwork` pods, standard Kubernetes `Events`, and Prometheus `/metrics`.

---

## 11. Product Standardization on GKE Hibernaut

Live GPU VRAM + host process checkpoint/restore applies broadly to time-tolerant batch and AI GPU workloads (pre-training, fine-tuning, RL rollouts, batch inference, scientific simulations, and Kueue priority-preemptible workloads on shared pools). **GKE Hibernaut** (`hibernaut.gke.io/v1alpha1`, CRD `Hibernaut`, shortNames `hb`, `hib`) serves as a complementary GPU-training sibling to GKE Labs `pod-migration` (`https://github.com/gke-labs/pod-migration`).

---

## 12. Historical `v0.0.6` 3-Cluster MultiKueue Capstone Prototype (`us-central1` + `us-east1`)

During the `v0.0.6` architecture validation across a 3-cluster, 2-region (`us-central1` + `us-east1`), 5-zone topology (1 MultiKueue manager cluster communicating over `<MANAGER_ILB_IP>:6817` + 2 regional worker clusters; note that Slurm `NodeSet` / `slurmd` integration is deferred to `v0.2.0` and bypassed fail-open in `v0.1.0`):

| Prototype Job | Cluster & Zone Migration Path | Snapshot Size (`Chunks`) | Evacuation Time (`Throughput`) | GCS Parallel Download (`Throughput`) | Total Restore Time | Uninterrupted Step Continuation & Verification |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| **`Job 24`** | **Cross-Region (`worker-2` -> `worker-1`)**: `us-east1-d` -> MultiKueue Evict & Re-Dispatch -> `us-central1-a` | `4,075.0 MiB` (`257` chunks) | **`~6.2s`** (`>650 MiB/s`) | **`2.956s`** (`1,378.3 MiB/s`) | **`6.681s`** | **`step 452` (`us-east1-d`) -> `step 453` (`us-central1-a`) -> `step 1404+`**, `vram_anchor_err=0.0`, `COLDRESTARTS=0`, `NodeAddr=<NEW_POD_IP>` |
| **`Job 17`** | **3x Multi-Hop Natural Preemptions (`worker-1`)**: `us-central1-a` | `4,075.9 - 4,077.0 MiB` (`256` chunks) | **`5.587s - 6.733s`** (`764 - 791 MiB/s`) | **`3.415s - 3.497s`** (`1,166 - 1,194 MiB/s`) | **`7.364s - 7.701s`** | **Hop 1: `1862 -> 1863`; Hop 2: `2606 -> 2607`; Hop 3: `2826 -> 2827 -> 2855`**, `migration_count=3`, `vram_anchor_err=0.0`, GC reclaimed `8.55 GB` |
| **`Job 25`** | `worker-2`: `us-east1-d` -> `5m` Stockout Eviction -> MultiKueue Re-Dispatch -> Cold CCC VM (`us-east1-c`) | `4,074.0 MiB` (`257` chunks) | **`6.371s`** (`691.9 MiB/s`) | **`4.088s`** (`996.5 MiB/s`) | **`7.890s`** | **`step 145 -> step 146 -> step 584`**, `vram_anchor_err=0.0`, `COLDRESTARTS=0` across full MultiKueue stockout eviction + cold Spot VM provisioning |
| **`Job 13`** | **2x Unattended Overnight Natural Preemptions (`worker-1`)**: `us-central1-a` | `4,075.1 MiB` (`256` chunks) | **`5.681s`** (`~717 MiB/s`) | **`3.443s`** (`1,183.3 MiB/s`) | **`7.361s`** | **Hop 1: `10127 -> 10128`; Hop 2: `10277 -> 10278 -> 15000+`**, `vram_anchor_err=0.0` across 8h45m unattended soak |
| **`Job 27`** | `worker-2`: `us-east1-c` (`simulate-maintenance-event`) | `2,025.4 MiB` (`193` chunks) | **`3.756s`** (`~540 MiB/s` WAN) | **`2.411s`** (`839.9 MiB/s` WAN) | **`4.515s`** | **`step 75 -> step 76 -> step 132`** (`11.54s` total wall-clock pause), `vram_anchor_err=0.0` |

---

## 13. `v0.1.0-alpha.2` CPU-RAM / `/dev/shm` Optimizations & Multi-SKU Spot GPU Benchmarks

### 13.1 Benchmark 1: CPU-RAM-Heavy + `/dev/shm` DataLoader + Ephemeral Spillover (`g4-standard-384`)

Executed on GKE Standard (`us-central1`, `8x NVIDIA RTX PRO 6000 Blackwell 96GB`, `384` vCPUs, `1,440 GiB` host RAM) using an unmodified 8-rank `torchrun` workload combining CPU private `mmap` heap, shared `/dev/shm` DataLoader tensors, and GPU VRAM:

| Sub-Run & Scenario | Workload Footprint (`CPU Heap` + `/dev/shm` + `VRAM`) | Logical vs. GCS Wire Size (`Savings`) | Chunk Encoding Breakdown (`zero` / `zst` / `raw`) | Evacuation Time (`Local` + `Tail`) | Cross-Node Restore Time (`Download` / `CRIU` / `CUDA`) | Integrity Verification |
| :--- | :--- | :--- | :--- | :---: | :---: | :--- |
| **Sub-Run 1A**<br/>Cross-Zone (`us-central1-d -> us-central1-b`) | **`176.0 GiB` CPU heap** (`214.0 GiB` RSS) + **`24.0 GiB` `/dev/shm`**\* + **`84.55 GiB` VRAM** | **`287.63 GiB` -> `132.67 GiB`**<br/>(**`-154.96 GiB` / `53.88%` wire savings!**) | **`915` `zero`** (`55.30 GiB -> 0 B`)<br/>**`1,707` `zst`** (`105.05 GiB -> 5.39 GiB`, **`19.49x`**)<br/>**`2,040` `raw`** (`127.27 GiB`) | **`118.32s`** (`114.38s` local + `3.90s` tail) | **`84.53s`** (`3,501` `LiveTail` chunks = `216.9 GiB` pre-staged, `6.33s` delta dl, `39.62s` CRIU, `37.94s` CUDA) | `vram_chkErr=0`, `cpu_chkErr=0`, `shm_chkErr=0`, `HMAC` verified |
| **Sub-Run 1B**<br/>`/checkpoints` `tmpfs` Capped to `8 GiB` (Spillover) | **`16.0 GiB` CPU heap** + **`4.0 GiB` `/dev/shm`**\* + **`32.68 GiB` VRAM** | **`62.26 GiB` -> `30.06 GiB`**<br/>(**`-32.20 GiB` / `51.72%` wire savings!**) | **`246` `zero`** + **`397` `zst`** + **`414` `raw`** (`1,057` chunks) | **`34.36s`** (`32.28s` local + `2.08s` tail) | **`70.79s`** (automatic spillover to `/ephemeral-staging`, `28.06s` disk dl at `1,780.0 MiB/s`, `9.99s` CRIU, `32.01s` CUDA) | `spillover_used=true` (`49,939.7 MiB` staged), `0` checksum errors |

*\*Historical `pigz` Footnote: Sub-Runs 1A (`24.0 GiB /dev/shm`) and 1B (`4.0 GiB /dev/shm`) in `v0.1.0-alpha.2` (and Section 14) were captured with multi-threaded `pigz` prior to `pigz`'s removal from the runtime image. On `v0.1.0-rc.9+` (`v0.1.0-rc.16`), CRIU `tmpfs` capture compresses `/dev/shm` via single-threaded `gzip` (`~8-21 MB/s`), so keep `/dev/shm` dense and **`< 512 MiB`** on Spot workloads.*

### 13.2 Benchmark 2: Multi-SKU VRAM-Heavy Spot Shapes (`v0.1.0-alpha.2`)

| GPU Shape & Total State (`VRAM` + `RSS`) | Topology Setting | **`v0.1.0-alpha.2` Evac Time (`Throughput`, `Spot Margin`)** | **`v0.1.0-alpha.2` Restore Time (`Download` / `CRIU` / `CUDA`)** | Wire Savings & Notes |
| :--- | :--- | :---: | :---: | :--- |
| **`a3-ultragpu-8g`** (`8x H200 141GB`)<br/>**`1,074.9 GiB` (`1.075 TiB`)** (`999.9 GiB` VRAM + `75.0 GiB` RSS) | `europe-west4` Regional | **`70.62s`** (`69.78s` local, `801ms` tail, **`15,654.4 MiB/s` = `125.2 Gbps`**) | **`108.94s`** (`66.97s` dl at **`16,386.4 MiB/s` = `131.1 Gbps`**, `5.36s` CRIU, `39.11s` CUDA) | `44` `zero` + `439` `zst` saved **`17.9 GiB`** wire |
| **`a3-ultragpu-8g`** (`8x H200 141GB`)<br/>**`1,074.9 GiB` (`1.075 TiB`)** | `europe-west4` MultiKueue + `EU` Bucket | **`82.74s`** (`82.07s` local, `620ms` tail, **`13,368.1 MiB/s` = `106.9 Gbps`**) | **`115.54s`** (`73.03s` dl at **`14,997.5 MiB/s` = `120.0 Gbps`**, `5.36s` CRIU, `39.16s` CUDA) | Survived live `4m` Spot stockout eviction + GCS `WorkloadState` hydration |
| **`g4-standard-384`** (`8x Blackwell 96GB`)<br/>**`663.5 GiB`** (`631.6 GiB` VRAM + `31.9 GiB` RSS) | **Cross-Region `us-central1 -> us-east5`** MultiKueue + `US` Bucket | **`~85s`** | **`102.71s`** (`66.42s` dl at **`10,176.5 MiB/s` = `81.4 Gbps`**, `4.54s` CRIU, `36.30s` CUDA) | Cross-region restore; `50` `zero` + `320` `zst` saved **`15.4 GiB`** |
| **`g2-standard-96`** (`8x L4 24GB`)<br/>**`162.5 GiB`** (`141.1 GiB` VRAM + `21.4 GiB` RSS) | `us-east1` Regional (`3x` Consecutive Hops) | **`34.60s - 36.42s`** (`407ms - 660ms` tail) | **`37.09s - 42.83s`** (`27.24s` dl at `6,013.3 MiB/s`, `2.10s - 3.29s` CRIU, `11.23s - 11.81s` CUDA) | `3x` consecutive hops (`0` bit errors, rolling `N-1` GC verified) |

---

## 14. `v0.1.0-alpha.3` Multi-SKU Speed & `2 MiB` PMD Hugepage Benchmarks

| GPU Shape & Workload | Active State (`VRAM` + `CPU RSS` + `/dev/shm`) | **`v0.1.0-alpha.3` Evac Time & Sub-Phases (`CuInterpose` / `CUDA` / `CRIU` / `Tail`)** | **`v0.1.0-alpha.3` Restore Time & Sub-Phases (`Download` / `CRIU` / `CUDA` / `LoadAlloc`)** | `2 MiB` PMD Hugepages & Integrity |
| :--- | :--- | :--- | :--- | :--- |
| **`a3-megagpu-8g`** (`8x H100 80GB`, `us-east5`) | **`630.67 GiB`** (`571.70 GiB` VRAM + `58.97 GiB` RSS) | **`62.64s`** (`60.71s` local + `1.85s` tail at `10,289.4 MiB/s`; `prepare=35.39s`, `cuda=2.34s`, `criu=22.53s`) | **`60.54s`** (`41.41s` dl at **`14,091.5 MiB/s` = `112.7 Gbps`** with `893` `LiveTail` chunks, `4.31s` CRIU, `14.45s` CUDA: `load_alloc=9.31s`, `unicast=79ms`) | **`626.75 / 626.80 GiB` (`99.99%`) in `2 MiB` hugepages**; `chkErr=0` |
| **`g4-standard-384`** (`8x Blackwell 96GB`, `us-central1`) | **`663.94 GiB`** (`632.01 GiB` VRAM + `31.93 GiB` RSS) | **`62.40s`** (`61.01s` local + `1.34s` tail at `10,869.2 MiB/s`; `prepare=14.26s`, `cuda=14.42s`, `criu=31.83s`) | **`123.11s`** (`72.98s` dl at `8,328.2 MiB/s` with `1,055` `LiveTail` chunks, `2.66s` CRIU, `47.03s` CUDA) | `4,904` blocks (`621.2 GiB`) `chkErr=0` |
| **`g2-standard-96`** (`8x L4 24GB`, `us-east1`) | **`162.49 GiB`** (`141.06 GiB` VRAM + `21.43 GiB` RSS) | **`30.03s`** (`28.84s` local + `1.07s` tail at `5,505.8 MiB/s`; `prepare=10.79s`, `cuda=1.91s`, `criu=15.52s`) | **`35.98s`** (`30.06s` dl at `5,451.0 MiB/s`, `2.08s` CRIU, `8.11s` CUDA: `load_alloc=4.25s`, `unicast=13ms`) | `1,008` blocks (`133.7 GiB`) `chkErr=0` |
| **`g2-standard-96` RAM+shm** (`8x L4 24GB`, `us-east1`) | **`283.57 GiB`** (`176.0 GiB` CPU heap + `24.0 GiB` `/dev/shm`\* + `72.0 GiB` VRAM) | **`65.33s`** (`62.33s` local + `2.96s` tail; **`279.15 GiB -> 126.58 GiB` = `54.66%` wire reduction**) | **`115.39s`** (`21.59s` net dl at `7,151.2 MiB/s` with `1,118` `LiveTail` chunks, `86.50s` CRIU `--auto-dedup`, `6.81s` CUDA) | **`221.13 / 221.18 GiB` (`99.98%`) in `2 MiB` hugepages**; `0` checksum errors |

---

## 15. `v0.1.0-alpha.9` & `v0.1.0-rc.1` 9-SKU x 2-Profile Multi-Hop Benchmark Baseline

### 15.1 Provenance & Mandatory Methodology Disclosures

1. **Two `2026-11-04` GCE `simulate-maintenance-event` Single Runs (`Build 04f2d3e0`):**
   - Tested against `gcloud compute instances simulate-maintenance-event` host preemptions on GCE Spot VMs:
     - **`a3-highgpu-8g` (`8x H100 80GB`):** `544.49 GiB` GPU VRAM + `903.99 GiB` host RAM = **`1,448.48 GiB` (`1.415 TiB`)** saved in **`100.83 s`**.
     - **`g4-standard-384` (`8x RTX PRO 6000 Blackwell 96GB`):** **`670.15 GiB`** saved in **`59.38 s`**.
2. **9-SKU x 2-Profile `v0.1.0-alpha.9` & `v0.1.0-rc.1` Pre-Agent-Rooted Simulated-Eviction Baselines:**
   - Executed across all 9 GKE GPU machine families (`18` workloads: `VRAM-Max` at `~86%` physical VRAM + minimal host RAM, and `VRAM+RAM-Max` at `~86%` physical VRAM + `79%` host `MemTotal`; `3` consecutive checkpoint/restore hops per workload = **`54/54` cycles completed, `0` bit errors** across rolling SHA-256 / L2 norm checks on every tensor and host-RAM buffer).
3. **Preemption Trigger & Capture Budget Evaluation (`Simulated Pod Eviction` vs `~107 s` GCE Spot Budget):**
   - Every cycle in the 9-SKU `v0.1.0-alpha.9` and `v0.1.0-rc.1` matrices was triggered via **simulated Pod eviction (`kubectl delete pod`)**, **not** `gcloud compute instances simulate-maintenance-event`.
   - On Hibernaut `ComputeClass` or [`deploy/cluster/system-config.yaml`](../deploy/cluster/system-config.yaml) nodes (`120 s` kubelet total shutdown grace, `5 s` critical-pod grace = `115 s` non-critical grace), the GCE Spot capture budget is **`min(110 s, 115 s - 8 s) = 107 s` minus GCE preemption detection lag**.
   - **Spot Budget Fit Summary:**
     - **`VRAM-Max` (`9/9` SKUs fit):** Mean total save times span **`31.51 s` to `85.83 s`** (`27.36 s` to `83.58 s` in `v0.1.0-rc.1`), leaving `~21-75 s` of headroom inside `107 s` before detection lag across every SKU from `8x L4` (`178.08 GiB`) up to `8x B200` (`1,241.88 GiB`).
     - **`VRAM+RAM-Max` (`79% MemTotal` Stress Test - `3/9` SKUs comfortably `<= 107 s`, `8x H100` `1.42 TiB` [`1,454.8 GiB`] upload-bound / best-effort on Spot, `4/9` Multi-TiB Host-RAM Shapes Eviction-Only):** `g2-standard-96` (`47.86 s` in `alpha.9`; `47.40 s` in `v0.1.1`), `g4-standard-384` (`62.09 s` in `alpha.9`; `98.10 s` [`3/3 <= 107 s`] in `v0.1.1`), and `a2-highgpu-8g` (`72.78 s` in `alpha.9`; `106.17 s` [`3/3 <= 107 s`] in `v0.1.1`) fit inside `107 s`; `a3-megagpu-8g` (`100.33 s` in `alpha.9`; `112.95 s` in `v0.1.1`) and `a3-highgpu-8g` (`103.33 s` in `alpha.9`; `112.14 s` in `v0.1.1`) at `1.42 TiB` (`1,454.8 GiB`) are GCS-upload-bound at `>= 13.7 GiB/s` (`98-104 s` when regional GCS bandwidth holds, or `112.1-113.0 s` mean under regional GCS variance, cleanly rolling back to `N-1` - **keep `8x H100` host RAM `<= 650 GiB` [`~1.2 TiB` total] for reliable GCE Spot margin**); and the 4 extreme multi-TiB host-RAM stress profiles (`a2-megagpu-16g` `138.46-147.05 s`, `a2-ultragpu-8g` `138.67-142.87 s`, `a3-ultragpu-8g` `148.76-149.09 s` on `2.24 TiB`, `a4-highgpu-8g` `204.23-205.28 s` on `3.01 TiB`) ran with elevated `terminationGracePeriodSeconds` and apply **only to Kubernetes API / Kueue evictions, never `120 s` GCE Spot VM shutdowns**.
4. **1-Node A100 Pool Topology & `a2-ultragpu-8g` NVML Collector Disclosure:**
   - Due to regional quota limits during the 9-SKU campaign, the three A100 clusters (`a2-highgpu-8g`, `a2-megagpu-16g`, `a2-ultragpu-8g`) ran with **1 GPU node** rather than 2 warm nodes (`LiveTail = 0.0 GiB`, adding `9.13-16.05 s` inter-pod handoff vs `0.00-0.70 s` on 2-node pools).
   - `v0.1.0-rc.1` re-verified all `6/6` `a2-ultragpu-8g` `NVSwitch` cycles (`VRAM-Max` and `VRAM+RAM-Max`) with automated `agent.pauseNvmlCollectors=auto`, recording `0` Xids and `0` bit errors (`hibernaut-spot-a100-80gb` is `Experimental / Preview`, see [`docs/known-issues.md`](./known-issues.md)).

---

### 15.2 Head-to-Head Summary Across All 9 GKE GPU SKUs (`v0.1.0-alpha.9`, Simulated Eviction `kubectl delete pod`)

> **Restore Latency Semantics (`lastRestoreDuration` vs. `Local Exec` vs. `Non-Prestaged Download + Local Restore`):**
> `Hibernaut.status.lastRestoreDuration` (and `hibernaut_restore_duration_seconds`, shown as **`Mean Restore`** below and **`Post-Start Restore`** in Table 15B) measures **post-container-start restore latency** inside `restorePodOnce` (`Remaining GCS Download` + `Prepare + Mount` + `CRIU Restore` + `CUDA + CuInterpose Reload`), **excluding** `LiveTail` / pre-staged GCS chunks already downloaded while the replacement Pod/container was initializing (`26.2 GiB` to `391.7 GiB` on 2-node pools). On 1-node `A2` pools (`LiveTail = 0.0 GiB`), `Post-Start Restore` directly measures full non-prestaged GCS download + local restore; on 2-node pools, cold non-prestaged download + local restore adds `~3.7 s` (`g4`) to `~24.0 s` (`a4`) onto `Mean Restore` (reported explicitly in Table 15B).

| GPU SKU (`Machine Type`, Region) | Profile | Active State (`VRAM + Host RAM`) | Stored Snapshot (`GiB`) | Mean Save (`[min-max]`) | Upload Throughput (`MiB/s`) | Fits `~107 s` GCE Spot Budget? | Mean Restore (`[min-max]`) | Corrected Step Gap (`[min-max]`) | Bit Errors |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- | :---: | :---: | :---: |
| **`8x L4 24GB`**<br/>(`g2-standard-96`, `us-east1`) | `VRAM-Max` | `155.1 + 25.4 GiB` | `178.08` | **`31.51s`** `[29.10-35.87]` | `6,022.9` | **Yes (`~75.5s` margin)** | **`46.15s`** `[43.17-48.92]` | **`78.10s`** `[72.80-82.69]` | `0 / 3` |
| | `VRAM+RAM-Max` | `155.1 + 143.4 GiB` | `296.12` | **`47.86s`** `[47.24-48.62]` | `6,613.3` | **Yes (`~59.1s` margin)** | **`68.11s`** `[66.06-70.64]` | **`116.23s`** `[113.48-119.51]`* | `0 / 3` |
| **`8x RTX PRO 6000 96GB`**<br/>(`g4-standard-384`, `europe-north1`) | `VRAM-Max` | `647.8 + 28.1 GiB` | `673.38` | **`34.76s`** `[33.65-36.02]` | `20,166.4` | **Yes (`~72.2s` margin)** | **`43.67s`** `[41.61-44.91]` | **`79.08s`** `[75.91-80.75]` | `0 / 3` |
| | `VRAM+RAM-Max` | `648.1 + 490.1 GiB` | `1,135.65` | **`62.09s`** `[58.02-68.61]` | `20,213.7` | **Yes (`~44.9s` margin)** | **`79.10s`** `[78.79-79.56]` | **`141.61s`** `[137.61-148.71]` | `0 / 3` |
| **`8x A100 40GB`**<br/>(`a2-highgpu-8g`, `europe-west4`, 1-node) | `VRAM-Max` | `277.1 + 25.3 GiB` | `300.14` | **`42.86s`** `[42.33-43.39]` | `7,333.2` | **Yes (`~64.1s` margin)** | **`64.26s`** `[63.36-65.56]` | **`116.72s`** `[115.38-118.24]` | `0 / 3` |
| | `VRAM+RAM-Max` | `277.7 + 249.3 GiB` | `525.04` | **`72.78s`** `[72.37-73.50]` | `7,754.0` | **Yes (`~34.2s` margin)** | **`116.17s`** `[115.96-116.29]` | **`198.08s`** `[197.67-198.52]` | `0 / 3` |
| **`16x A100 40GB`**<br/>(`a2-megagpu-16g`, `asia-southeast1`, 1-node) | `VRAM-Max` | `554.6 + 51.1 GiB` | `603.38` | **`85.83s`** `[85.15-86.44]` | `7,282.1` | **Yes (`~21.2s` margin)** | **`151.17s`** `[147.82-154.51]` | **`251.81s`** `[247.80-255.81]` | `0 / 3` |
| | `VRAM+RAM-Max` | `554.4 + 499.1 GiB` | `1,050.00` | **`138.46s`** `[136.68-140.13]` | `8,118.6` | **No (Kueue / API eviction only)** | **`248.68s`** `[246.30-251.03]` | **`401.38s`** `[398.66-405.45]` | `0 / 3` |
| **`8x A100 80GB`**<br/>(`a2-ultragpu-8g`, `us-central1`, 1-node) | `VRAM-Max` | `545.1 + 25.2 GiB` | `569.20` | **`75.70s`** `[74.84-76.76]` | `7,771.2` | **Yes (`~31.3s` margin)** | **`124.60s`** `[123.51-125.91]` | **`212.86s`** `[211.00-215.52]` | `0 / 3` |
| | `VRAM+RAM-Max` | `545.1 + 509.3 GiB` | `1,052.68` | **`138.67s`** `[138.30-139.25]` | `8,197.0` | **No (Kueue / API eviction only)** | **`256.73s`** `[246.88-274.22]` | **`411.46s`** `[401.69-429.54]` | `0 / 3` |
| **`8x H100 80GB`**<br/>(`a3-highgpu-8g`, `europe-west2`) | `VRAM-Max` | `549.2 + 27.0 GiB` | `576.39` | **`41.43s`** `[40.82-42.65]` | `14,485.5` | **Yes (`~65.6s` margin)** | **`45.06s`** `[44.14-46.23]` | **`86.49s`** `[85.04-88.88]`* | `0 / 3` |
| | `VRAM+RAM-Max` | `547.4 + 909.0 GiB` | `1,454.29` | **`103.33s`** `[102.66-104.35]` | `15,476.9` | **Upload-bound / best-effort (`<= 650 GiB` RAM recommended; `N-1` rollback)** | **`139.48s`** `[136.43-141.78]` | **`243.19s`** `[239.70-244.97]`* | `0 / 3` |
| **`8x H100 Mega 80GB`**<br/>(`a3-megagpu-8g`, `europe-west1`) | `VRAM-Max` | `547.8 + 27.2 GiB` | `572.40` | **`40.36s`** `[39.50-41.74]` | `14,727.6` | **Yes (`~66.6s` margin)** | **`44.37s`** `[42.45-46.51]` | **`84.96s`** `[82.06-88.86]` | `0 / 3` |
| | `VRAM+RAM-Max` | `548.0 + 907.2 GiB` | `1,453.90` | **`100.33s`** `[99.48-100.89]` | `15,893.0` | **Upload-bound / best-effort (`<= 650 GiB` RAM recommended; `N-1` rollback)** | **`135.25s`** `[132.39-137.97]` | **`236.23s`** `[232.61-239.31]`* | `0 / 3` |
| **`8x H200 141GB`**<br/>(`a3-ultragpu-8g`, `europe-west1`) | `VRAM-Max` | `954.2 + 27.2 GiB` | `980.16` | **`62.25s`** `[62.06-62.58]` | `16,255.4` | **Yes (`~44.8s` margin)** | **`67.56s`** `[67.07-68.18]` | **`129.94s`** `[129.47-130.82]`* | `0 / 3` |
| | `VRAM+RAM-Max` | `953.9 + 1,341.2 GiB` | `2,292.53` | **`148.76s`** `[147.88-149.49]` | `16,890.8` | **No (Kueue / API eviction only)** | **`207.54s`** `[206.79-208.66]` | **`356.78s`** `[355.35-358.66]` | `0 / 3` |
| **`8x B200 180GB`**<br/>(`a4-highgpu-8g`, `us-east7`) | `VRAM-Max` | `1,215.2 + 28.8 GiB` | `1,241.88` | **`83.80s`** `[81.07-86.44]` | `15,279.8` | **Yes (`~23.2s` margin)** | **`104.78s`** `[100.53-107.47]` | **`189.28s`** `[182.35-194.61]`* | `0 / 3` |
| | `VRAM+RAM-Max` | `1,216.8 + 1,868.8 GiB` | `3,082.55` | **`205.28s`** `[201.96-207.30]` | `16,177.8` | **No (Kueue / API eviction only)** | **`306.08s`** `[304.04-309.26]` | **`511.79s`** `[506.43-516.97]` | `0 / 3` |

*\*Corrected Step Gap: All step-pause gap figures above use verified `Save + Handoff + Restore` wall-clock timestamps for every cycle.*

---

### 15.3 Detailed Sub-Phase Breakdown Tables (`Table 15A: Checkpoint` & `Table 15B: Restore`)

#### Table 15A: Checkpoint (Save) Sub-Phases (`3-Cycle Mean`)

| Machine Type (`Profile`) | Stored (`GiB`) | Thread Quiesce | GPU `DtoH` + `cuda-ckpt` | CRIU + `process_vm_readv` | Local Dump Total (`% Streamed Live`) | Post-Dump GCS Tail | **Total Save** |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `g2-standard-96` (`VRAM-Max`) | `178.08` | `160.0ms` | `10.82s` | `5.50s` | `16.62s` (`82.5%`) | `13.72s` | **`31.51s`** |
| `g2-standard-96` (`VRAM+RAM-Max`) | `296.12` | `157.7ms` | `10.64s` | `29.19s` | `40.12s` (`88.5%`) | `5.78s` | **`47.86s`** |
| `g4-standard-384` (`VRAM-Max`) | `673.38` | `74.7ms` | `11.57s` | `1.84s` | `13.59s` (`94.2%`) | `20.64s` | **`34.76s`** |
| `g4-standard-384` (`VRAM+RAM-Max`) | `1,135.65` | `69.3ms` | `9.60s` | `24.23s` | `34.00s` (`96.5%`) | `23.57s` | **`62.09s`** |
| `a2-highgpu-8g` (`VRAM-Max`) | `300.14` | `155.7ms` | `19.14s` | `6.13s` | `25.57s` (`88.4%`) | `16.40s` | **`42.86s`** |
| `a2-highgpu-8g` (`VRAM+RAM-Max`) | `525.04` | `156.3ms` | `19.22s` | `41.46s` | `60.98s` (`93.1%`) | `8.42s` | **`72.78s`** |
| `a2-megagpu-16g` (`VRAM-Max`) | `603.38` | `402.7ms` | `49.24s` | `18.42s` | `68.41s` (`88.2%`) | `16.50s` | **`85.83s`** |
| `a2-megagpu-16g` (`VRAM+RAM-Max`) | `1,050.00` | `180.3ms` | `49.10s` | `68.58s` | `118.13s` (`92.8%`) | `14.35s` | **`138.46s`** |
| `a2-ultragpu-8g` (`VRAM-Max`) | `569.20` | `165.7ms` | `38.78s` | `15.13s` | `54.19s` (`93.6%`) | `20.88s` | **`75.70s`** |
| `a2-ultragpu-8g` (`VRAM+RAM-Max`) | `1,052.68` | `155.0ms` | `38.10s` | `65.14s` | `103.49s` (`96.4%`) | `28.10s` | **`138.67s`** |
| `a3-highgpu-8g` (`VRAM-Max`) | `576.39` | `90.7ms` | `22.20s` | `3.33s` | `25.79s` (`93.3%`) | `15.03s` | **`41.43s`** |
| `a3-highgpu-8g` (`VRAM+RAM-Max`) | `1,454.29` | `86.7ms` | `21.76s` | `60.07s` | `82.08s` (`97.2%`) | `14.20s` | **`103.33s`** |
| `a3-megagpu-8g` (`VRAM-Max`) | `572.40` | `74.3ms` | `21.54s` | `2.73s` | `24.49s` (`93.3%`) | `15.39s` | **`40.36s`** |
| `a3-megagpu-8g` (`VRAM+RAM-Max`) | `1,453.90` | `77.7ms` | `21.90s` | `57.48s` | `79.60s` (`97.2%`) | `14.14s` | **`100.33s`** |
| `a3-ultragpu-8g` (`VRAM-Max`) | `980.16` | `70.0ms` | `32.25s` | `2.78s` | `35.23s` (`96.0%`) | `26.57s` | **`62.25s`** |
| `a3-ultragpu-8g` (`VRAM+RAM-Max`) | `2,292.53` | `70.0ms` | `33.46s` | `81.42s` | `115.10s` (`98.2%`) | `23.95s` | **`148.76s`** |
| `a4-highgpu-8g` (`VRAM-Max`) | `1,241.88` | `69.7ms` | `43.66s` | `2.86s` | `46.72s` (`96.8%`) | `36.57s` | **`83.80s`** |
| `a4-highgpu-8g` (`VRAM+RAM-Max`) | `3,082.55` | `69.5ms` | `43.43s` | `118.52s` | `162.71s` (`98.7%`) | `32.49s` | **`205.28s`** |

#### Table 15B: Warm Restore Sub-Phases, Non-Prestaged Cold Equivalent & Corrected Step-Pause Gap (`3-Cycle Mean`)

| Machine Type (`Profile`) | `LiveTail` Reused (`Chunks`) | Remaining GCS Download | Prepare + Mount | CRIU Restore (`LeaveStopped`) | CUDA + `CuInterpose` Reload | **Local Exec Total** | **Post-Start Restore (`lastRestoreDuration`)** | **Est. Non-Prestaged Download + Local Restore** | **Corrected Step Gap (`[min-max]`)** |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `g2-standard-96` (`VRAM-Max`) | `26.2 GiB` (`418`) | `35.50s` | `160.3ms` | `2.22s` | `8.04s` | **`10.44s`** | **`46.15s`** | **`~52.3s`** | **`78.10s`** `[72.80-82.69]` |
| `g2-standard-96` (`VRAM+RAM-Max`) | `43.3 GiB` (`692`) | `47.67s` | `171.0ms` | `11.02s` | `9.11s` | **`20.23s`** | **`68.11s`** | **`~76.2s`** | **`116.23s`** `[113.48-119.51]`* |
| `g4-standard-384` (`VRAM-Max`) | `65.4 GiB` (`1,046`) | `35.01s` | `116.7ms` | `0.99s` | `7.40s` | **`8.51s`** | **`43.67s`** | **`~47.4s`** | **`79.08s`** `[75.91-80.75]` |
| `g4-standard-384` (`VRAM+RAM-Max`) | `116.0 GiB` (`1,855`) | `59.17s` | `122.0ms` | `12.20s` | `7.43s` | **`19.76s`** | **`79.10s`** | **`~85.8s`** | **`141.61s`** `[137.61-148.71]` |
| `a2-highgpu-8g` (`VRAM-Max`, 1-node) | `0.0 GiB` (`0`) | `50.04s` | `337.3ms` | `2.43s` | `13.96s` | **`16.57s`** | **`64.26s`** | **`66.61s`** (`0` `LiveTail`, `9.60s` handoff) | **`116.72s`** `[115.38-118.24]` |
| `a2-highgpu-8g` (`VRAM+RAM-Max`, 1-node) | `0.0 GiB` (`0`) | `85.47s` | `376.0ms` | `18.86s` | `13.98s` | **`33.07s`** | **`116.17s`** | **`118.54s`** (`0` `LiveTail`, `9.13s` handoff) | **`198.08s`** `[197.67-198.52]` |
| `a2-megagpu-16g` (`VRAM-Max`, 1-node) | `0.0 GiB` (`0`) | `110.57s` | `774.3ms` | `2.88s` | `40.32s` | **`43.46s`** | **`151.17s`** | **`154.03s`** (`0` `LiveTail`, `14.81s` handoff) | **`251.81s`** `[247.80-255.81]` |
| `a2-megagpu-16g` (`VRAM+RAM-Max`, 1-node) | `0.0 GiB` (`0`) | `189.64s` | `642.3ms` | `20.28s` | `40.98s` | **`61.31s`** | **`248.68s`** | **`250.95s`** (`0` `LiveTail`, `14.25s` handoff) | **`401.38s`** `[398.66-405.45]` |
| `a2-ultragpu-8g` (`VRAM-Max`, 1-node) | `0.0 GiB` (`0`) | `102.88s` | `452.7ms` | `2.64s` | `20.71s` | **`23.76s`** | **`124.60s`** | **`126.64s`** (`0` `LiveTail`, `12.55s` handoff) | **`212.86s`** `[211.00-215.52]` |
| `a2-ultragpu-8g` (`VRAM+RAM-Max`, 1-node) | `0.0 GiB` (`0`) | `200.84s` | `~110ms` | `39.16s` | `19.05s` | **`58.21s`** | **`256.73s`** | **`259.05s`** (`0` `LiveTail`, `16.05s` handoff) | **`411.46s`** `[401.69-429.54]` |
| `a3-highgpu-8g` (`VRAM-Max`) | `75.3 GiB` (`1,205`) | `28.70s` | `168.3ms` | `2.24s` | `13.77s` | **`16.16s`** | **`45.06s`** | **`~49.2s`** | **`86.49s`** `[85.04-88.88]`* |
| `a3-highgpu-8g` (`VRAM+RAM-Max`) | `155.8 GiB` (`2,493`) | `71.73s` | `166.7ms` | `53.38s` | `14.04s` | **`67.56s`** | **`139.48s`** | **`~147.9s`** | **`243.19s`** `[239.70-244.97]`* |
| `a3-megagpu-8g` (`VRAM-Max`) | `70.6 GiB` (`1,129`) | `28.32s` | `172.3ms` | `2.02s` | `13.73s` | **`15.87s`** | **`44.37s`** | **`~48.2s`** | **`84.96s`** `[82.06-88.86]` |
| `a3-megagpu-8g` (`VRAM+RAM-Max`) | `175.7 GiB` (`2,810`) | `69.60s` | `156.0ms` | `51.69s` | `13.69s` | **`65.50s`** | **`135.25s`** | **`~144.6s`** | **`236.23s`** `[232.61-239.31]`* |
| `a3-ultragpu-8g` (`VRAM-Max`) | `113.3 GiB` (`1,812`) | `46.11s` | `169.7ms` | `2.19s` | `18.95s` | **`21.27s`** | **`67.56s`** | **`~73.4s`** | **`129.94s`** `[129.47-130.82]`* |
| `a3-ultragpu-8g` (`VRAM+RAM-Max`) | `271.3 GiB` (`4,340`) | `106.92s` | `167.0ms` | `80.72s` | `19.61s` | **`100.44s`** | **`207.54s`** | **`~221.8s`** | **`356.78s`** `[355.35-358.66]` |
| `a4-highgpu-8g` (`VRAM-Max`) | `1,241.88` | `76.28s` | `165.0ms` | `2.34s` | `25.88s` | **`28.36s`** | **`104.78s`** | **`~115.4s`** | **`189.28s`** `[182.35-194.61]`* |
| `a4-highgpu-8g` (`VRAM+RAM-Max`) | `391.7 GiB` (`6,266`) | `166.57s` | `164.0ms` | `112.08s` | `27.14s` | **`139.34s`** | **`306.08s`** | **`~330.1s`** | **`511.79s`** `[506.43-516.97]` |

---

### 15.5 `v0.1.0-rc.1` Pre-Agent-Rooted 9-SKU Simulated-Eviction Baseline Summary

The `v0.1.0-rc.1` pre-agent-rooted 9-SKU campaign (`18` workloads, `54/54` multi-hop `kubectl delete pod` simulated-eviction cycles, `0` VRAM/CPU checksum errors) recorded the following per-SKU means:

| Machine Type (`GPUs`) | `VRAM-Max` Stored (`GiB`) & Save / Restore Mean | `VRAM+RAM-Max` Stored (`GiB`) & Save / Restore Mean | Checksum Errors |
| :--- | :---: | :---: | :---: |
| `g2-standard-96` (`8x L4`) | `178.83 GiB` (`27.36 s` / `40.29 s`) | `296.08 GiB` (`42.83 s` / `66.76 s`) | `0 / 6` |
| `g4-standard-384` (`8x RTX PRO 6000`) | `673.13 GiB` (`47.01 s` / `42.74 s`) | `1,135.47 GiB` (`73.38 s` / `77.46 s`) | `0 / 6` |
| `a2-highgpu-8g` (`8x A100 40GB`) | `300.56 GiB` (`42.22 s` / `83.36 s`) | `524.15 GiB` (`70.52 s` / `129.00 s`) | `0 / 6` |
| `a2-megagpu-16g` (`16x A100 40GB`) | `602.62 GiB` (`83.58 s` / `125.10 s`) | `1,048.12 GiB` (`135.98 s` / `233.36 s`, *eviction-only*) | `0 / 6` |
| `a2-ultragpu-8g` (`8x A100 80GB`, *Preview*) | `568.23 GiB` (`73.73 s` / `122.25 s`) | `1,052.77 GiB` (`130.29 s` / `251.77 s`, *eviction-only*) | `0 / 6` (`0` Xids) |
| `a3-highgpu-8g` (`8x H100 80GB`) | `573.86 GiB` (`40.44 s` / `43.34 s`) | `1,452.80 GiB` (`101.37 s` / `133.79 s`, *tight*) | `0 / 6` |
| `a3-megagpu-8g` (`8x H100 Mega 80GB`) | `572.21 GiB` (`41.55 s` / `45.25 s`) | `1,456.05 GiB` (`102.88 s` / `137.61 s`, *tight*) | `0 / 6` |
| `a3-ultragpu-8g` (`8x H200 141GB`) | `980.07 GiB` (`63.38 s` / `67.68 s`) | `2,292.78 GiB` (`148.88 s` / `208.54 s`, *eviction-only*) | `0 / 6` |
| `a4-highgpu-8g` (`8x B200 180GB`) | `1,241.22 GiB` (`83.21 s` / `96.60 s`) | `3,083.26 GiB` (`201.87 s` / `321.89 s`, *eviction-only*) | `0 / 6` |

---

### 15.6 `26.75h` `v0.1.0-rc.8`, `48.02 h` `v0.1.0` & `14.1 h+` `v0.1.1` Organic Spot Soak KPIs & Streaming / `tar` Scope Precision

1. **Organic GCE Spot Soak KPIs (`26.75h` `v0.1.0-rc.8`, `48.02 h` `v0.1.0` & `14.1 h+` `v0.1.1` High-Churn `Gemma 2`):**
   - Across the `26.75h` organic GCE Spot soak on `v0.1.0-rc.8`, **`5/8` (`62.5%`) raw organic Spot preemptions warm-restored**:
     - **Same-Architecture Migrations (`5/5` = `100%` Warm Restore):** Every preemption that rescheduled onto homogeneous `g2` (`NVIDIA L4`) capacity warm-restored cleanly from GCS with zero lost steps.
     - **Heterogeneous Cross-GPU-Family Migrations (`3/8` Intentional `ColdRestartFallback`):** Prior to pinning workloads to single-architecture `ComputeClass`es, `3/8` preemptions rescheduled from `L4` onto `NVIDIA A100` capacity, where `GatePreflight` / `GateInspect` (`gpu-model` mismatch) intentionally triggered step-0 `ColdRestartFallback`. All workloads achieved **`100%` completion with `0` tensor/data corruptions**.
   - On the frozen **`v0.1.0` (`sha256:28277c97...`)** release digest, a **`48.02 h` multi-tier `Gemma 2` (`2B` / `9B` / `27B` `FSDP` / `DDP`) organic GCE Spot soak** submitted `6` `8-GPU` workloads across `S1` (`Job` on `a3-megagpu-8g`, `JobSet` on `g4-standard-384`, `PyTorchJob` on `a2-ultragpu-8g`), `S2` (`Single-Cluster Kueue` on `a3-megagpu-8g`), and `S3` (`MultiKueue` on `g2-standard-96` and `a3-ultragpu-8g`): `5` workloads ran active `8-GPU` hosts (`a2-ultragpu-8g` Spot was stocked out; MultiKueue workloads failed over cleanly across initial regional stockouts at step `0`/`80` and ran `46+ h`), recording **`0` false triggers, flat `12.9-15.1 MiB` agent RSS, and `1` real organic `8-GPU` GCE Spot preemption + cross-zone warm restore on `g4-standard-384` (`774.9 GiB` compressed state saved in `49.408 s`, restored in `64.780 s` [`11.036 s` local `CRIU`+`CuInterpose`] across `us-east1-d -> us-east1-b` at step `434` with `0` `NaN`/`Inf` errors)**.
   - On the **`v0.1.1` (`sha256:a8e67d31...`)** agent-rooted runtime, a **`14.1 h+` high-churn strictly multi-GPU `FSDP` `Gemma 2` (`2B` / `9B` / `27B` `FULL_SHARD` & `SHARD_GRAD_OP`) organic GCE Spot soak** (`8/8` active workloads across `52` Spot GPUs spanning `a3-megagpu-8g`, `a3-highgpu-8g`, `a3-ultragpu-8g` [`COS`], `g4-standard-384`, `g4-standard-192` [`4x RTX PRO 6000`], `a2-highgpu-8g` [`8x A100-40GB`], and `g2-standard-48` [`4x L4`], with static sharded VRAM `1.6x - 5.2x` single-GPU capacity so no workload could fit on 1 GPU, placed into `85%-98.8%` saturated hot-zone priorities) observed **`4` real organic GCE hypervisor Spot preemptions (`0` synthetic triggers, `0` unexpected homogeneous cold restarts, `0` `NaN`/checksum errors, `12.9-15.0 MiB` agent `VmRSS`)**:
     - **2-Hop Organic Preemption on `4x L4` Kubeflow `PyTorchJob` + `mp.spawn` (`LOCAL_WORLD_SIZE` unset, `42.93 GiB` sharded VRAM):** Saved in **`43.226 s`** (`7.87 s` `DtoH`, `peers=4` auto-discovered) -> warm-restored in **`10.448 s`** local (`29.70 s` GCS download) at step `61 -> 62`, then organically preempted a second time and saved in **`35.143 s`** (`7.48 s` `DtoH`) -> cross-zone warm-restored (`asia-southeast1-a -> asia-southeast1-b`) in **`9.923 s`** local (`25.76 s` GCS download) at step `1,420 -> 1,421` (`all_same_step=True`, `NaN=0`).
     - **Organic Preemption on `8x A100-40GB` (`a2-highgpu-8g`, `Gemma 2 9B` `FSDP`, `145.65 GiB` sharded VRAM):** Saved in **`81.669 s`** (`15.961 s` `DtoH`, `peers=8`, `+25.3 s` Spot margin) and warm-restored in **`21.712 s`** local (`60.23 s` GCS download) at step `6,832 -> 6,833` (`all_same_step=True`, `NaN=0`).
     - **Cross-Pacific `MultiKueue` Organic Preemption Across Staggered GKE `RAPID` Patch Waves (`4x L4` `us-west4-c -> asia-southeast1-b`):** Saved cleanly in **`43.813 s`** (`7.68 s` `DtoH`), failed over across stocked-out regions to `asia-southeast1-b`, where `GatePreflight` detected staggered GKE `RAPID` node patch versions (`kernel 6.8.0-1062-gke / driver 580.65.06` vs `kernel 6.8.0-1066-gke / driver 580.178.04`) in **`5.635 s`** (`0` wasted chunk downloads across the Pacific) and cleanly executed `fallbackPolicy=ColdRestart`.
2. **`g2-standard-4` (`768 MiB` `1x L4`) Functional Gate Context:**
   - Across single-digest functional gates on `g2-standard-4` (`1x NVIDIA L4`, `768 MiB` VRAM, `LOCAL_WORLD_SIZE=8` `512 MiB` peer-capped bounce window), `v0.1.0-rc.13` saved in `5.847 s` / `5.562 s` and restored in `2.233 s` / `2.014 s`, and `v0.1.0-rc.14` (`fexecve` `nsrestore --extract-criu-tmpfs-fd`) saved in `6.524 s` (`5.695 s` cross-node restore under `simulate-maintenance-event`) and `5.769 s` (`2.496 s` warm-node restore), confirming zero restore-latency regression from agent-rooted `criu restore`.
3. **Where `tar` Is Used vs. Zero-`tar` Bulk Streaming & `tar`-Free Restore:**
   - **Zero `tar` on Bulk RAM & GPU VRAM:** Host process RAM (`pages-*.img` via `PE_DIRECT_PROC_VM` `process_vm_readv` page-server) and GPU VRAM (`carriers/*.bin` via `CuInterpose` sidecar carrier streaming) stream directly to and from sharded GCS chunks with **zero `tar` involvement**.
   - **`tar`-Free Restore & Confined Capture-Only Agent `tar` Scope:** `/snapshot-binaries/tar` is absent. On **restore**, writable container overlay / verified `EmptyDirDests` diffs (`rootfs-diff.tar`) extract in pure Go via `archive/tar` + `openat2`, and CRIU `tmpfs` mount archives (`/dev/shm` and in-container `tmpfs`) extract via static `nsrestore --extract-criu-tmpfs-fd` invoked via `fexecve` (`0` `tar` invocations on restore). Standard Ubuntu `/bin/tar` inside `hibernaut-agent`'s own OS image is used strictly during **capture** at arm's length against an `openat2`-pinned `upperDir` FD (`/proc/self/fd/3`), with `Keep` entries appended in-process in Go.

---

### 15.7 `500`-Step Steady-State `CuInterpose` A/B Throughput Benchmarks (`L4` & `RTX PRO 6000`)

#### 1. `g2-standard-8` (`1x NVIDIA L4`, `v0.1.0-rc.14`)
Both arms ran sequentially on the **exact same warm `g2-standard-8` (`1x NVIDIA L4`) node** using a deterministic `8`-layer `4096 x 4096` `Linear + GELU` MLP (`batch=128`, `bfloat16`, `AdamW(lr=1e-4)`, `torch.manual_seed(20261114)`, `25` warmup steps + `500` `torch.cuda.synchronize()`-bounded timed steps):

| Configuration | `LD_PRELOAD` (`libcuinterpose.so`) | Timed Steps (`+ Warmup`) | Wall Time (`s`) | Throughput (`steps/s`) | Mean Step (`ms`) | `p50` Step (`ms`) | `p99` Step (`ms`) | Final Loss |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Baseline (`hibernaut.gke.io/enabled` unset)** | `false` | `500` (`+25`) | `13.2669 s` | **`37.6877`** | `26.5319 ms` | `26.5232 ms` | `26.8578 ms` | `0.414062` |
| **Hibernaut (`hibernaut.gke.io/enabled: "true"`)** | `true` | `500` (`+25`) | `13.2741 s` | **`37.6672`** | `26.5463 ms` | `26.5257 ms` | `26.9566 ms` | `0.414062` |
| **Measured Delta (`Hibernaut vs. Baseline`)** | - | - | `+0.0072 s` | **`-0.0544%`** | **`+0.0543%` (`+0.0144 ms`)** | `+0.0094%` | `+0.3679%` | `0.000000` |

#### 2. `g4-standard-48` (`1x NVIDIA RTX PRO 6000 Blackwell`, `v0.1.0-rc.16` & `v0.1.0-rc.17`)
Using the identical `8`-layer `4096 x 4096` `bfloat16` MLP + `AdamW` workload (`25` warmup + `500` timed steps) on the same warm `g4-standard-48` node:
- **Baseline (`LD_PRELOAD` unset, `v0.1.0-rc.16`):** **`212.6198 steps/s`** (`4.7028 ms` mean step, `p50 = 4.7015 ms`, `p99 = 4.7237 ms`), `final_loss = 0.414062`
- **Hibernaut (`libcuinterpose.so` preloaded, `v0.1.0-rc.16`):** **`212.5189 steps/s`** (`4.7050 ms` mean step, `p50 = 4.7057 ms`, `p99 = 4.7320 ms`), `final_loss = 0.414062`
- **Measured Delta:** **`-0.0475%` throughput delta** (`+0.0468%` / `+0.0022 ms` mean step) in `v0.1.0-rc.16`, and **`-0.1957%` throughput delta** in the `v0.1.0-rc.17` single-digest gate run (`final_loss = 0.414062` in both runs, well within single-run GPU clock/thermal noise).

Because `libcuinterpose.so` intercepts only virtual-memory allocation/mapping/graph-capture control-path calls (`cuMem*`, `cudaMalloc*`, `cuGraph*`) via a lock-free `SYS_futex` read gate and never interposes steady-state kernel launches (`cuLaunchKernel`) or tensor math, compute-bound training loops exhibit no detectable steady-state throughput overhead.

---

### 15.8 Agent-Rooted Single-Digest GCE Spot VM Verification Summary (`v0.1.0-rc.14` & `v0.1.0-rc.15`)

> **Methodology & Tier B Sweep Caveats:** All runs below were executed on the agent-rooted single-digest runtime (`v0.1.0-rc.14` / `v0.1.0-rc.15`) and triggered via `gcloud compute instances simulate-maintenance-event` on GCE Spot VMs. Note the scope of the `rc.15` Tier B 8-GPU datacenter smoke sweep (`a3-ultragpu-8g`, `a3-megagpu-8g`, and `g2-standard-96` rows below): each Tier B leg executed **`1` hop on a pre-warmed node pool at `~4.9 GiB/GPU`**, and on `g2-standard-96` (`8x L4`) the 1-node Spot pool completed an in-place GCE maintenance reboot into a new kernel `boot_id` rather than a 2-node cross-VM hop (full `VRAM-Max` multi-hop figures are in Section 15.2 / 15.5 above).

| Verification Run | Machine Type & GPU SKU | Workload State | GCE Spot `simulate-maintenance-event` Save | Post-Start Warm Restore | Provenance & Integrity Notes |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **`rc.15` Tier B (`H200`)** | `a3-ultragpu-8g` (`8x NVIDIA H200-141GB`, warm 2-node Spot pool) | `81.15 GiB` (`~4.9 GiB/GPU` `torchrun` `8-GPU` NCCL DDP) | **`14.099 s`** (`1` hop) | **`26.795 s`** (cross-VM) | `0` bit errors, `8/8` ranks on 1 `mntns`, `0` `/tmp/snapshot-binaries` |
| **`rc.15` Tier B (`H100 Mega`)** | `a3-megagpu-8g` (`8x NVIDIA H100-80GB Mega`, warm 2-node Spot pool) | `85.77 GiB` (`~4.9 GiB/GPU` `torchrun` `8-GPU` NCCL DDP) | **`17.203 s`** (`1` hop) | **`14.836 s`** (cross-VM) | `0` bit errors, `8/8` ranks on 1 `mntns`, `0` `/tmp/snapshot-binaries` |
| **`rc.15` Gate 3B (`RTX PRO 6000`)** | `g4-standard-384` (`8x RTX PRO 6000`, 2-hop cross-VM Spot) | `187.18 GiB` (`torchrun` `8-GPU` NCCL DDP, 2 hops) | `Hop 1`: **`10.698 s`** (`17.59 GiB/s`)<br/>`Hop 2`: **`9.886 s`** (`19.05 GiB/s`) | `Hop 1`: **`6.930 s`**<br/>`Hop 2`: **`7.196 s`** | `3` distinct VM `boot_id`s, `max_rel_err = 0.0`, `0` warnings |
| **`rc.15` Tier A `T4` (Tight Memcg)** | `g4-standard-384` (`8x RTX PRO 6000`, `32Gi` tight memcg) | `185.42 GiB` (`565.64 MiB` cgroup headroom, `8-GPU` DDP) | **`10.042 s`** (`18.57 GiB/s`) | **`0` memcg OOMKills** | Peer-clamped bounce window + restore `memory.max` elevation |
| **`rc.15` Tier B (`8x L4`)** | `g2-standard-96` (`8x NVIDIA L4`, 1-node warm Spot pool) | `73.04 GiB` (`~4.9 GiB/GPU` `torchrun` `8-GPU` NCCL DDP) | **`23.955 s`** (`1` hop) | **`13.307 s`** (1-node maintenance reboot into new `boot_id`) | `0` bit errors, `Job` `1/1 Succeeded` |
| **`rc.15` Gate 5 (`A100-80GB` & `H100-80GB`)** | `a2-ultragpu-1g` (`A100-80GB`) & `a3-highgpu-1g` (`H100-80GB`) | `8.0 GiB` VRAM + `4.0 GiB` RAM + `64 MiB` `/dev/shm` | `A100-80GB`: **`18.928 s`**<br/>`H100-80GB`: **`9.091 s`** | `A100-80GB`: **`23.987 s`**<br/>`H100-80GB`: **`8.056 s`** | `COS 6.18`, `pauseNvmlCollectors=auto` on `A100-80GB`, `0` Xids, `0` bit errors |
| **`rc.14` Gate 3C (`MultiKueue`)** | `g4-standard-384` (`europe-west2 -> europe-north1` `MultiKueue`) | `13.13 GiB` (`222` chunks) | **`3.348 s`** (`europe-west2`) | **`4.144 s`** (`europe-north1`, `3.55 GiB/s` cross-region) | Unmodified `10m` stockout failover + `0` leftover GCS objects |

---

### 15.9 `v0.1.1` Agent-Rooted 9-SKU Benchmark & Real GCE Spot Verification

On `GKE Hibernaut v0.1.1` (parallel `4`-thread `write_parallel` / `read_parallel` `CuInterpose` sidecar with `256 MiB` stripes, `2 MiB` `MADV_POPULATE_WRITE` `tmpfs` pre-faulting, and `512 - 2,048 MiB`/rank elastic bounce windows), all **9 GKE Standard multi-GPU Spot machine types** completed `3/3` warm checkpoint/restore cycles on both `VRAM-Max` and `VRAM+RAM-Max` (`54/54` warm cycles), **`9/9` Real GCE Spot (`gcloud compute instances simulate-maintenance-event --with-extended-notifications=False`) checkpoint captures**, and controlled bounce-window / CPU-limit / `1.42 TiB` `N-1` rollback checks (`71/71` total verified restore cycles with `0` VRAM bit errors, `0` CPU bit errors, `0` NVIDIA Xid errors, and `0` `/tmp/snapshot-binaries` container mounts).

#### Table 15C: `v0.1.1` vs `v0.1.0` Head-to-Head Across All 9 Multi-GPU SKUs (`18` Profiles, `54` Warm Cycles)

| # | SKU (`GPUs`, Pool) | Profile | Stored (`GiB`) | `v0.1.0` Save (`DtoH`) / Restore | `v0.1.1` Save (`DtoH`, `<=107s`) / Post-Start Restore (`Local Exec` \| `Cold Est`) | `DtoH` Speedup (`v0.1.1` vs `v0.1.0`) | Upload (`MiB/s`) |
| :- | :--- | :--- | :---: | :--- | :--- | :-: | :---: |
| 1 | `g2-standard-96` (`8x L4`, `1n`) | `VRAM-Max` | `169.3` | `27.38 s` (`15.72 s`) / `35.95 s` | **`29.03 s`** (`9.93 s`, `3/3`, `+78.0 s`) / **`36.05 s`** (`10.81 s` \| `36.05 s`) | **`1.58x`** | `6,292` |
| 2 | `g2-standard-96` (`8x L4`, `1n`) | `VRAM+RAM-Max` | `297.3` | `48.90 s` (`16.05 s`) / `64.20 s` | **`47.40 s`** (`10.18 s`, `3/3`, `+59.6 s`) / **`67.39 s`** (`21.22 s` \| `67.39 s`) | **`1.58x`** | `6,737` |
| 3 | `g4-standard-384` (`8x RTX PRO 6000`, `2n`) | `VRAM-Max` | `665.0` | `67.77 s` (`14.41 s`) / `45.87 s` | **`61.22 s`** (`5.92 s`, `3/3`, `+45.8 s`) / **`71.74 s`** (`9.73 s` \| `82.38 s`) | **`2.43x`** | `11,221` |
| 4 | `g4-standard-384` (`8x RTX PRO 6000`, `2n`) | `VRAM+RAM-Max` | `1,119.0` | `109.57 s` (`14.67 s`) / `80.95 s` | **`98.10 s`** (`5.95 s`, `3/3`, `+8.9 s`) / **`89.91 s`** (`21.93 s` \| `100.88 s`) | **`2.46x`** | `12,123` |
| 5 | `a2-highgpu-8g` (`8x A100 40GB`, `2n`) | `VRAM-Max` | `292.3` | `46.29 s` (`31.70 s`) / `73.48 s` | **`60.10 s`** (`16.16 s`, `3/3`, `+46.9 s`) / **`68.85 s`** (`17.54 s` \| `79.01 s`) | **`1.96x`** | `5,229` |
| 6 | `a2-highgpu-8g` (`8x A100 40GB`, `2n`) | `VRAM+RAM-Max` | `528.3` | `80.54 s` (`31.15 s`) / `121.92 s` | **`106.17 s`** (`15.60 s`, `3/3`, `+0.8 s`) / **`131.35 s`** (`35.75 s` \| `149.98 s`) | **`2.00x`** | `5,274` |
| 7 | `a2-megagpu-16g` (`16x A100 40GB`, `2n`) | `VRAM-Max` | `582.4` | `81.72 s` (`47.60 s`) / `143.57 s` | **`89.98 s`** (`34.90 s`, `3/3`, `+17.0 s`) / **`144.96 s`** (`43.61 s` \| `164.16 s`) | **`1.36x`** | `6,734` |
| 8 | `a2-megagpu-16g` (`16x A100 40GB`, `1n`) | `VRAM+RAM-Max` | `1,054.4` | `141.00 s` (`50.07 s`) / `222.68 s` | **`147.05 s`** (`36.30 s`, eviction-only) / **`249.80 s`** (`64.78 s` \| `249.80 s`) | **`1.38x`** | `7,693` |
| 9 | `a2-ultragpu-8g` (`8x A100 80GB`, `1n`) | `VRAM-Max` | `558.3` | `75.84 s` (`62.64 s`) / `119.17 s` | **`80.79 s`** (`37.10 s`, `3/3`, `+26.2 s`) / **`117.65 s`** (`22.24 s` \| `117.65 s`) | **`1.69x`** | `7,152` |
| 10 | `a2-ultragpu-8g` (`8x A100 80GB`, `1n`) | `VRAM+RAM-Max` | `1,056.3` | `137.76 s` (`64.47 s`) / `243.58 s` | **`142.87 s`** (`35.10 s`, eviction-only) / **`223.40 s`** (`63.83 s` \| `223.40 s`) | **`1.84x`** | `7,967` |
| 11 | `a3-highgpu-8g` (`8x H100 80GB`, `2n`) | `VRAM-Max` | `564.7` | `48.71 s` (`41.68 s`) / `57.81 s` | **`47.01 s`** (`15.78 s`, `3/3`, `+60.0 s`) / **`61.32 s`** (`17.32 s` \| `70.02 s`) | **`2.64x`** | `12,623` |
| 12 | `a3-highgpu-8g` (`8x H100 80GB`, `2n`) | `VRAM+RAM-Max` | `1,454.8` | `117.68 s` (`39.21 s`) / `181.69 s` | **`112.14 s`** (`15.72 s`, upload-bound) / **`185.51 s`** (`73.20 s` \| `207.15 s`) | **`2.49x`** | `14,289` |
| 13 | `a3-megagpu-8g` (`8x H100 Mega 80GB`, `2n`) | `VRAM-Max` | `562.7` | `49.75 s` (`37.96 s`) / `58.69 s` | **`46.30 s`** (`15.72 s`, `3/3`, `+60.7 s`) / **`71.12 s`** (`16.60 s` \| `78.24 s`) | **`2.41x`** | `12,714` |
| 14 | `a3-megagpu-8g` (`8x H100 Mega 80GB`, `2n`) | `VRAM+RAM-Max` | `1,454.8` | `130.63 s` (`25.80 s`) / `179.73 s` | **`112.95 s`** (`15.29 s`, upload-bound) / **`183.00 s`** (`71.12 s` \| `196.67 s`) | **`1.69x`** | `14,026` |
| 15 | `a3-ultragpu-8g` (`8x H200 141GB`, `2n`) | `VRAM-Max` | `969.7` | `62.81 s` (`30.49 s`) / `67.70 s` | **`67.19 s`** (`21.15 s`, `3/3`, `+39.8 s`) / **`91.35 s`** (`21.86 s` \| `99.65 s`) | **`1.44x`** | `14,904` |
| 16 | `a3-ultragpu-8g` (`8x H200 141GB`, `2n`) | `VRAM+RAM-Max` | `2,295.8` | `146.75 s` (`31.92 s`) / `214.84 s` | **`149.09 s`** (`21.20 s`, eviction-only) / **`227.07 s`** (`101.29 s` \| `242.20 s`) | **`1.51x`** | `16,799` |
| 17 | `a4-highgpu-8g` (`8x B200 180GB`, `1n`) | `VRAM-Max` | `1,232.6` | `80.16 s` (`39.32 s`) / `90.23 s` | **`85.83 s`** (`26.82 s`, `3/3`, `+21.2 s`) / **`94.37 s`** (`28.15 s` \| `94.37 s`) | **`1.47x`** | `14,802` |
| 18 | `a4-highgpu-8g` (`8x B200 180GB`, `1n`) | `VRAM+RAM-Max` | `3,084.6` | `196.57 s` (`39.80 s`) / `295.06 s` | **`204.23 s`** (`26.86 s`, eviction-only) / **`299.17 s`** (`139.28 s` \| `299.17 s`) | **`1.48x`** | `16,286` |

*(Note: Pure local GPU `DtoH` accelerated by `1.36x - 2.64x` across all `18/18` profiles; small differences in end-to-end `save_total_s` across regions reflect regional GCS cell throughput, such as `a2-highgpu-8g` running in `asia-southeast1` at `5.2 GiB/s` GCS vs `us-central1` in `v0.1.0`.)*

#### Table 15D: `v0.1.1` 9-SKU Real GCE Spot Preemption (`simulate-maintenance-event`) & Controlled Micro-Benchmarks

| Verification Check | Machine Type & Zone (`Pool`) | Footprint (`GiB`) | Save (`Local` / `DtoH`) | `107s` Spot Margin | Replacement Restore (`Cold Est`) | Continuity & Verification Outcome |
| :--- | :--- | :---: | :--- | :-: | :--- | :--- |
| **Real Spot `8x L4`** | `g2-standard-96` (`asia-southeast1-c`, `1n`) | `169.3` (`VRAM-Max`) | **`28.38 s`** (`18.94 s`) | **`+78.62 s`** | *MIG post-save stockout* (`36.05 s` in `3/3` warm cycles) | Real Spot checkpoint committed `<= 107 s`, `0` errs |
| **Real Spot `8x RTX PRO 6000`** | `g4-standard-384` (`europe-north1-b`, `2n`) | `665.0` (`VRAM-Max`) | **`62.31 s`** (`12.76 s` / `8.29 s`) | **`+44.69 s`** | **`45.48 s`** (`51.44 s`) | Step `13 -> 14`, `0` VRAM/CPU/Xid/mount errs |
| **Real Spot `8x A100-40GB`** | `a2-highgpu-8g` (`asia-southeast1-a`, `2n`) | `292.3` (`VRAM-Max`) | **`63.02 s`** (`25.26 s` / `15.80 s`) | **`+43.98 s`** | **`58.59 s`** (`67.39 s`) | Step `14 -> 15`, `0` VRAM/CPU/Xid/mount errs |
| **Real Spot `16x A100-40GB`** | `a2-megagpu-16g` (`us-central1-f`, `1n`) | `582.3` (`VRAM-Max`) | **`96.60 s`** (`85.71 s` / `38.26 s`) | **`+10.40 s`** | **`142.86 s`** (`142.86 s`) | Step `29 -> 30`, `16` peers, `0` VRAM/CPU/Xid/mount errs |
| **Real Spot `8x A100-80GB`** | `a2-ultragpu-8g` (`us-central1-a`, `1n`) | `558.3` (`VRAM-Max`) | **`93.47 s`** (`71.16 s` / `47.20 s`) | **`+13.53 s`** | **`110.19 s`** (`110.19 s`) | Step `16 -> 17`, `pauseNvmlCollectors=auto` active, `0` Xids |
| **Real Spot `8x H100`** | `a3-highgpu-8g` (`europe-west2-c`, `2n`) | `564.7` (`VRAM-Max`) | **`47.81 s`** (`19.43 s` / `14.02 s`) | **`+59.19 s`** | **`72.12 s`** (`84.59 s`) | Step `11 -> 12`, `0` VRAM/CPU/Xid/mount errs |
| **Real Spot `8x H100 Mega`** | `a3-megagpu-8g` (`asia-southeast1-b`, `2n`) | `562.7` (`VRAM-Max`) | **`44.05 s`** (`20.58 s` / `15.56 s`) | **`+62.95 s`** | **`79.67 s`** (`87.01 s`) | Step `19 -> 20`, `0` VRAM/CPU/Xid/mount errs |
| **Real Spot `8x H200`** | `a3-ultragpu-8g` (`europe-west1-b`, `2n`) | `969.7` (`VRAM-Max`) | **`66.33 s`** (`25.65 s` / `20.43 s`) | **`+40.67 s`** | **`87.81 s`** (`95.92 s`) | Step `10 -> 11`, `0` VRAM/CPU/Xid/mount errs |
| **Real Spot `8x B200`** | `a4-highgpu-8g` (`europe-west1-b`, `1n`) | `1,232.5` (`VRAM-Max`) | **`84.80 s`** (`31.99 s`) | **`+22.20 s`** | *MIG post-save stockout* (`94.37 s` in `3/3` warm cycles) | Real Spot `1.20 TiB` checkpoint committed `<= 107 s`, `0` errs |
| **`3x` Real Spot `1.42 TiB` `N-1` Rollback** | `a3-megagpu-8g` (`asia-southeast1-b`, `2n`, `3` runs) | `1,454.7` (`VRAM+RAM-Max`) | `110 s` cap enforced (`114.66 s` seed) | `-7.7 s` vs `107 s` | **`178.42 - 182.58 s`** | `3/3` clean `N-1` rollbacks to prior snapshot (`0` corrupt manifests, `0` bit errs) |
| **Bounce Window A/B (`512` vs `2048 MiB`/rank)** | `a3-megagpu-8g` (`asia-southeast1-b`, `2n`, `2+2` cycles) | `562.7` (`VRAM-Max`) | `512 MiB`: **`44.55 s`** (`16.28 s` `DtoH`)<br/>`2048 MiB`: **`46.16 s`** (`15.81 s` `DtoH`) | `+60.8 - 62.5 s` | `77.40 s` / `76.10 s` | `512 MiB`/rank (`4 GiB` agg) already saturates `97%` of `2,048 MiB`/rank `DtoH` speed |
| **CPU-Limited Pod (`limits.cpu: 16` vs `96` vCPUs)** | `g2-standard-96` (`asia-southeast1-c`, `1n`, `2+3` cycles) | `169.3` (`VRAM-Max`) | `16` vCPU: **`27.57 s`** (`12.73 s` `DtoH`)<br/>`96` vCPU: **`29.04 s`** (`9.93 s` `DtoH`) | `+78.0 - 79.4 s` | `38.65 s` / `36.05 s` | `2` vCPUs/GPU adds only `+2.80 s` `DtoH` (`0` errors) |
