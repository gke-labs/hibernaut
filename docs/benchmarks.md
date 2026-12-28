# Performance and benchmark reference

This page reports measured checkpoint and restore times for Hibernaut on GKE Standard Spot GPU machine types, and explains how they were measured. Use it with the [sizing guide](./known-issues.md#2-9-sku-state-sizing-guide-against-the-107-s-gce-spot-preemption-budget) to check whether your workload state fits the GCE Spot preemption budget.

**Test platform:** GKE Standard 1.37 (Ubuntu and Container-Optimized OS containerd node images), GKE-managed NVIDIA R580 or later drivers, and CRIU built from upstream development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b` (after v4.2.1).

> [!NOTE]
> Sections 1 to 6 report the `v0.1.2` 9-SKU benchmark and 48 h Spot soak, measured in November 2026. The [`v0.2.0` verification results](#v020-verification-results) were measured in December 2026 on the final `v0.2.0` runtime code. The [`v0.2.1` verification results](#v021-verification-results) and the `v0.2.1` 36.10 h soak in [section 4](#4-multi-day-organic-gce-spot-soak-validation) reflect point-in-time test runs completed on 2026-12-14 on the final `v0.2.1` runtime code (with the `a2-ultragpu-8g` Flex-Start check and 8-family CPU-only envelope measured immediately prior to the final release-candidate freeze). The [`v0.2.2` verification results](#v022-verification-results) and the `v0.2.2` 48.04 h soak, 7-day extended multi-zone run, and CPU-only organic Spot follow-on run in [section 4](#4-multi-day-organic-gce-spot-soak-validation) reflect point-in-time test runs executed from 2026-12-16 to 2026-12-23 on the single frozen `v0.2.2` release-candidate image digest (with pre-freeze checks on `2026-12-15` and `2026-12-16` covering the `n4d`/`c2d`/`t2d` smoke checks, 6-case SDK compatibility gate, dual-stack IPv6 check, and 5/5 `gcs.bucketsByQueue` tier-precedence check, as noted below). The [`v0.3.0` verification results](#v030-verification-results) reflect point-in-time test runs executed from 2026-12-24 to 2026-12-27 on **pre-freeze** `v0.3.0` builds (frozen-digest release-candidate soak and single-node 8-GPU re-measurements are not yet included). Measurements reflect point-in-time test runs on the listed configurations; actual save and restore times vary by workload memory layout, region, bucket bandwidth, and cluster conditions.

## v0.3.0 verification results

All `v0.3.0` results below were measured on **pre-freeze** `v0.3.0` builds on GKE `1.37.3-gke.1094000` (Container-Optimized OS, Linux `6.18.60+`, gVNIC MTU `1460`, regional Cloud Storage, `conntrackPrimer: "auto"`, `restoreMssFix: "criu"`).

### Multi-node GPU step-time parity and cross-cluster MultiKueue (pre-freeze, v0.3.0)

Measured on `2026-12-26` (Dataplane V2, NVIDIA driver `580.196.07`, PyTorch `2.8.0+cu128`, NCCL `2.27.3`, `NCCL_NVLS_ENABLE=0`). Every run restored with bit-exact outputs and `0` cold restarts:

| Workload & shape | Zone / path (runs) | Save / restore | Incremental `M2` vs. pre-cut | Post-restore vs. golden | Notes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| H100 Mega 2x8 DDP, 671M FP32, stock 2-flow (`2x a3-megagpu-8g`, 16 GPUs) | `us-central1-b` (`n = 5`, 3/5 swapped nodes, 110 steps) | 15 to 19 s / 22 to 42 s | Median `-13.12%`; pooled `-10.11%` (95% CI `[-12.44%, -8.03%]`) | Pooled `-1.41%` (`904.45` vs. `917.35 ms`, CI `[-3.06%, +0.68%]`); median `-4.13%` | `0/5` slow bimodal (vs. `6/8` prior); `72` VIP sockets/Pod; mean `p50` `916.85` vs. `894.80 ms` (`+2.46%`) |
| H100 Mega 2x8 DDP, 671M FP32, 16-flow (`NCCL_SOCKET_NTHREADS=4`, `NCCL_NSOCKS_PERTHREAD=4`) | `us-central1-b` (`n = 1` golden, `n = 2` `M2`, 110 steps) | 15 to 18 s / 26 to 32 s | Median `-11.25%` | Median `-10.54%` vs. 16-flow golden (`720.20 ms`) | Golden `-19.5%` (`-19.51%`) vs. stock `894.80 ms`; `200` VIP sockets/Pod; `rwnd_limited=0.0%` |
| 8n RTX PRO 6000 DDP, 134M FP32 (`8x g4-standard-48`, `JobSet`) | `europe-west4-b` (`n = 4`, same 8 nodes, 70 steps) | 6 to 7 s / 11 to 12 s | Median `+1.12%`, mean `-0.43%`, pooled `+0.37%` (95% CI `[-2.39%, +2.87%]`) | Pooled `+13.82%` vs. `259.45 ms` (CI `[+10.69%, +16.49%]`); median `+11.31%` | All 4 `< +2.4%` vs. pre-cut; static VIP opt-in overhead `+13.32%` pre-cut (see note 2) |
| 8n RTX PRO 6000 FSDP bf16 (`8x g4-standard-48`, `JobSet`) | `europe-west4-b` (`n = 1`, same 8 nodes, 70 steps) | 6 s / 12 s | `-2.01%` (`219.10 -> 214.70 ms`) | `+1.47%` vs. `211.60 ms` (95% CI `[-2.39%, +8.31%]`) | Pre-cut `+3.54%` vs. golden |
| 4n A100 DDP, 134M FP32, MultiKueue (`4x a2-highgpu-1g`) | `us-central1-c -> europe-west4-b` (`n = 3`, 70 steps) | 14 to 17 s / 21 to 25 s | Unadjusted cross-region median `-1.69%` | Mean `+2.70%` (`709.53` vs. `690.85 ms`), median `+5.32%`, pooled `+4.35%` (CI `[+2.48%, +6.74%]`) | `3/3` bit-exact, `0` overlaps (`0/18`, `0/21`, `0/22`); see note 3 |

Notes and caveats:

1. **H100 Mega 2x8 NUMA affinity and multi-flow tuning:** `a3-highgpu-8g` was unavailable due to Spot capacity unavailability, so tests ran on `a3-megagpu-8g`. Across all 14 restored Pods, NUMA thread-affinity sets restored completely (`18/18` stock 2-flow, `42/42` 16-flow, `0` skipped). Stock 2-flow recorded `0/5` slow bimodal restores (`> +15%` vs. pre-cut) on hardware-equivalent `a3-megagpu-8g` compared to `6/8` prior on `a3-highgpu-8g` (`+46%` to `+75%`; two-sided Fisher exact `p = 0.021`; Clopper-Pearson 95% upper bound `45.1%` one-sided / `52.2%` two-sided; no matched no-affinity ablation was run). Stock pooled pre-cut was `1006.2 ms` (`+9.7%` vs. `917.35 ms`) amid 2-flow jitter (`sd` `112.8 to 319.6 ms`). Adding 16-flow socket tuning lowered golden step time to `720.20 ms` (`-19.51%` vs. mean `894.80 ms`; `-21.49%` vs. pooled `917.35 ms`) and reduced pre-cut `sd` to `48.8 to 54.5 ms`. An `NCCL_NVLS_ENABLE=1` reference golden measured `1129.50 ms` (`NVLS=0` was `20.8%` faster).
2. **8n RTX PRO 6000 static VIP opt-in overhead (disclosed separately from `M2` restore):** While incremental `M2` restore added only `+1.12%` median (`+0.37%` pooled) over pre-cut, enrolling this wire-bound DDP workload in the VIP dataplane raised pre-cut mean step time from `260.70 ms` (unprotected golden) to `295.43 ms` (`+13.32%`). Per-step compute stayed unchanged (`2.33 to 2.51 ms`), while the 671 MB AllReduce rose from `227.7 to 236.9 ms` to `269.7 to 295.1 ms` pre-cut (`262.1 to 269.5 ms` post-restore). This is hypothesized (not yet verified by ablation) to stem from stateless IPv4 `nftables` `raw` rewrites (8 field rewrites across 4 hook traversals per RTT) and `hvn0`/MSS-1408 interaction on 50+ Gbps gVNIC.
3. **4n A100 cross-cluster MultiKueue variance:** Target-region golden (`690.85 ms`, pooled `690.65 ms`) was `-9.99%` faster than source-region golden (`767.50 ms`). Individual restored runs measured `-5.58%`, `+5.32%`, and `+8.37%` vs. target golden (pooled `720.70 ms`), and a same-cluster target `M2` control measured `+0.60%` vs. pre-cut and `+3.52%` vs. target golden (95% CI `[+2.05%, +5.43%]`). All values fall within the `11.56%` fresh-run variance observed on the same 4 VMs (`688.0 to 767.5 ms`): there is no evidence of large restore overhead, though the result is inconclusive at a strict 5% upper bound.

### Survivor-hold (`M1`) and escalation checks (pre-freeze, v0.3.0)

Measured on `2026-12-26` (all non-escalated `M1` runs had `0` survivor dumps, `0` survivor restarts, and `0` PID drift; see [`multi-node.md`](./multi-node.md#6-preemption-and-survivor-hold-policy) for the modeled `holdPolicy` defaults and `full-gang` override criteria):

| Scenario | Shape | Hold / escalation timing | Outcome |
| :--- | :--- | :--- | :--- |
| GPU `M1` (warm spare, `N = 2`) | `g2-standard-4` | `10.49 s` hold (`20.89 s` total) | `60/60` steps bit-exact |
| GPU `M1` (warm spare, `N = 4`) | `g2-standard-4` | `8.79 s` hold (`19.08 s` total) | `60/60` steps bit-exact |
| CPU `M1` (warm spare, `N = 4`) | `n2d-standard-4` | `2.95 s` hold (`5.24 s` total) | Bit-exact, `0` cold restarts |
| GPU `M1` (cold-autoscaled, `N = 2`) | `g2-standard-4` | `819 s` hold | `90/90` steps complete |
| GPU `M1 -> M2` (2nd preemption, `N = 4`) | `g2-standard-4` | 2nd preemption at `+12.02 s`; `Suspended` in `13.22 s` | `44/44` steps bit-exact |

Measured Kueue backfill latency after immediate `full-gang` release (`H = 0`) was `16.77 s` (GPU) and `7.59 s` (CPU).

### JAX/XLA on CUDA and `CuInterpose` GPU suite (pre-freeze, v0.3.0)

- **2-node JAX/XLA GPU warm restore (`2026-12-27`, `2x g2-standard-8`, 2x L4, `us-central1-c`):** `nvcr.io/nvidia/jax:25.08-py3` (JAX `0.6.2`), stock `XLA_FLAGS=""`, `XLA_PYTHON_CLIENT_PREALLOCATE=false`, heartbeat `180 s * 10 = 1800 s`, 1 GPU per process, 65-step `jax.jit` + `NamedSharding(Mesh, P("dp"))`: **`9 s`** `M2` cut and **`2.35 s`** warm restore, `11` VIP sockets on rank 0 (`7` peer at `mss=1408`, `4` self-VIP loopback at `mss=32755`), `0` `nft` drop/violation counters, `0` cold restarts, and bit-exact match vs. the 65-step uninterrupted golden (`params_sha`, `opt_sha`, `loss_acc_u32`, `rng_hex`, and step chain).
- **Negative multi-GPU-per-process JAX guard (`2026-12-27`, `2x a2-highgpu-2g`, 4x A100, `europe-west4-b`):** 1-process-2-GPU `jax.pmap` + `psum` emitted steady-state `Warning GangNCCLUnalignable` on both Pod and Job before any cut and declined the cut fail-open before freezing (`0` `SnapshotSaved`, `0` Cloud Storage objects written).
- **Single-node GPU and 2-node CPU JAX (`2026-12-26`):** Single-node cross-node JAX/XLA on `g2-standard-12` (48 GiB RAM, `us-central1-a`) passed bit-exact for both `XLA_PYTHON_CLIENT_PREALLOCATE=true` (18 GiB VRAM) and `false` (on `g2-standard-4` with 16 GiB RAM, XLA CUDA-Graph carrier demotion exceeded host RAM with `CUDA_ERROR_OPERATING_SYSTEM` and fell back to `ColdRestart`). 2-node CPU `jax.distributed` (`2x n2d-standard-4`, `us-central1-c`, `1800 s` heartbeat, 120 steps) passed bit-exact (`0` cold restarts).
- **`CuInterpose` GPU test suite (`2026-12-27`, `1x a3-megagpu-8g`, driver `580.178.04`):** `72/72` passed (`0` skips, `100.24 s`) with the updated `libcuinterpose.so` `dlsym` chaining.

### Parallel `/dev/shm` compression (`hibernaut-gzip` A/B, pre-freeze, v0.3.0)

Measured on `2026-12-27` across `2x c2d-standard-8` Spot nodes in `us-central1-c` (cross-node warm restore, 512 MiB mixed deterministic `/dev/shm` payload, bit-exact SHA-256 on both arms):

| Mode | `HIBERNAUT_FAST_TMPFS_GZIP` | CRIU dump | Local capture | Total committed capture | CRIU restore (total) |
| :--- | :---: | ---: | ---: | ---: | ---: |
| Baseline GNU `gzip` | `false` | `7.75 s` (`7.7464 s`) | `8.055 s` | `9.71 s` (`9.705 s`) | `522.90 ms` (`572.37 ms`) |
| Default `hibernaut-gzip` | `true` (default) | **`0.50 s`** (`0.5040 s`) | **`0.809 s`** | **`2.00 s`** (`2.001 s`) | **`377.80 ms`** (`434.15 ms`) |
| Speedup | - | **`15.37x`** | **`9.96x`** | **`4.85x`** | **`1.38x`** (CRIU phase) |

### Multi-node CPU scale ladder and synthetic controller scale (pre-freeze, v0.3.0)

**Live CPU scale ladder** (`2026-12-26`, `n2d-standard-4` Spot, `us-central1-c`, all bit-exact, `0` cold restarts, `mss=1408`, `0` `nft` violations; shard admission soft limit is `700 KiB` / `716,800 B`):

| Gang size (`N`) | Backend | Cut (align) | Restore | VIP sockets (rank 0) | Shard size |
| :---: | :--- | ---: | ---: | ---: | ---: |
| `16` | Gloo | `15 s` (`1,495 ms`) | `12 s` | `45` | `7,170 B` |
| `16` | OpenMPI | `6 s` (`1,000 ms`) | `12 s` | `34` | `7,120 B` |
| `32` | Gloo | `12 s` (`2,631 ms`) | `19 s` | `93` | `13,762 B` |
| `32` | OpenMPI | `9 s` (`2,661 ms`) | `19 s` | `67` | `13,664 B` |
| `64` | Gloo | `19 s` (`5,687 ms`) | `29 s` | `189` | `27,011 B` |
| `64` | OpenMPI | `12 s` (`3,966 ms`) | `29 s` | `132` | `26,817 B` |

**Synthetic in-process gang scale** (`TestGangScaleGate`, non-race, `0` live API list calls and `0` Pod patches at every size):

| Gang size (`N`) | Barrier p50 / p99 | Webhook p99 | Max shard size |
| :---: | ---: | ---: | ---: |
| `64` | `173 ms` / `216 ms` | `41 ms` | `40.6 KiB` |
| `128` | `278 ms` / `299 ms` | `50 ms` | `71.7 KiB` |
| `254` | `451 ms` / **`500 ms`** | `90 ms` | `133.4 KiB` |

**Large-cluster controller scale** (`TestControllerScaleGateLargeCluster`, non-race, same 50k Workload / 50k Job / 100k Pod / 10k `Hibernaut` / 500 node fixture as `v0.2.2`): reconcile p50 `492.1 ms`, p99 `624.2 ms`; webhook p99 `505 us` (opted-in) and `51 us` (unopted); RSS `946.5 MiB`; `0` live API list calls.

### 10-case SDK compatibility matrix (pre-freeze, v0.3.0)

Measured on `2026-12-27` (`test/live/sdk_compat_gate.py`, `us-central1-c`, `2x c2d-standard-8` Spot, cross-node): **10 of 10** passed with `0` cold restarts (`bigquery`, `grpc`, `otel`, and `wandb` use in-cluster mock servers; `postgres` uses in-cluster `postgres:16-alpine`):

| Case | Total case time | Post-restore verification |
| :--- | ---: | :--- |
| `gcs` | `38.86 s` | `fresh_client=false` |
| `hf_streaming` | `47.68 s` | `rows=5`, `fresh_client=false` |
| `grpc` | `27.69 s` | `unary=1`, `stream=3`, `reconnected=False` |
| `otel` | `30.71 s` | `requests=2`, `fresh_client=false` |
| `wandb` | `35.96 s` | Offline + sync: `sync_rc=0`, `graphql=5`, `file_stream=2`, `uploads=7`, `files=6` |
| `token_refresh` | `79.72 s` | `expired_status=401`, `elapsed_wall_s=65.0`, `t2_seq=2`, `distinct=True` |
| `bigquery` | `35.25 s` | `rows=2`, `inserts=2`, `queries=2`, `fresh_client=false`, `pre_conn_id=1`, `post_conn_id=2` |
| `postgres` | `27.62 s` | `rows=2`, `fresh_client=true` (PostgreSQL 16) |
| `sqlite` | `27.91 s` | `rows=2`, `mode=wal`, `integrity=ok`, `fresh_client=false` |
| `ipython_kernel` | `35.47 s` | `kernel_pid=10`, `counter=2`, `fresh_client=true` |

### KubeRay, legacy `netd`, dual-stack, and Kueue `v0.20.x` checks (pre-freeze, v0.3.0)

- **KubeRay (`v1.6.2`, Ray `2.52.0`, `2026-12-26`):** 0-worker `127.0.0.2` loopback head (1 GiB Plasma + 640 MiB ghost file passed; 5 GiB capped and refused with `GhostFileTooLarge`), 2-node L4 `RayCluster` DDP + actor (90 steps, `88` VIP sockets), `RayJob` `HTTPMode` (`110` VIP sockets), Kueue `RayJob` `K8sJobMode` (`102` VIP sockets), 2-node x 2 A100 (`a2-highgpu-2g`, `world_size=4`, `139` VIP sockets), and KubeRay + MultiKueue (`us-central1-c -> europe-west4-b`, `18 s` drain, `116` VIP sockets, `0/202` overlaps) all passed with `0` cold restarts.
- **Legacy `netd` (without Calico NetworkPolicy, `conntrackPrimer: "auto"`):** `12/12` CPU cuts in `us-west4` (`2n`/`4n` Gloo and `2n` OpenMPI, `M1` + `M2`, bit-exact, `mss=1408`, `0` primer activations) and 2-node L4 GPU MultiKueue (`us-east1-c -> us-west4-a`, `19 s` drain, `25 s` restore, `0/38` overlaps, `0` primer activations, bit-exact).
- **Dual-stack `IPV4_IPV6` (Dataplane V2):** `M1` + `M2` warm restores with external IPv6 remapping passed, and direct IPv6 peer TCP sockets declined fail-open with `Warning GangDirectPeerConnect`.
- **Kueue `v0.20.11` (`v1beta2` only, `v1beta1` unserved):** Passed with `0` `v1beta1` errors across TAS, FairSharing, `WorkloadPriorityClass` preemption, `waitForPodsReady.timeout=45m`, `WorkloadRequestUseMergePatch` (`true` and `false`), and MultiKueue (`AdmissionCheck` `Active=True`).

## v0.2.2 verification results

### 8-GPU single-digest non-regression check (v0.2.2)

Five 8-GPU machine types were re-measured on the single frozen `v0.2.2` release-candidate image digest on GKE `v1.37.3-gke.1094000` against regional Cloud Storage Standard buckets (`trigger-preemption`, `live_chunk_tailing: false`). All **19 of 19** cycles (14 VRAM-Max including 2 re-check runs, plus 5 VRAM+RAM-Max) restored warm with bit-exact GPU and host checksums, 0 cold restarts, 0 NVIDIA Xids, 0 OOM kills, and 0 memory cgroup rejections. Relative to `v0.2.1`, **0 lines changed** in the upload/page-server/compression/LiveTail/XML/S3 paths, `CuInterpose` Rust source, or the CRIU patch.

| Machine type (profile) | Zone (cycles, placement) | Profile size | `v0.2.2` save (DtoH) / restore | Upload mean | Save delta vs. baseline |
| :--- | :--- | ---: | :--- | ---: | :--- |
| a3-ultragpu-8g (8x H200, VRAM-Max) | europe-west1-b (2, same-node) | 965.9 GiB | 64.91 s (20.20 s) / 70.21 s | 15,368 MiB/s (15.01 GiB/s) | -0.82% vs. `v0.2.1` (65.44 s) |
| a3-ultragpu-8g (8x H200, VRAM+RAM-Max, eviction only) | europe-west1-b (1, same-node) | 2,289.9 GiB | 152.05 s (18.41 s) / 227.07 s | 16,388.9 MiB/s (16.00 GiB/s) | +1.75% vs. `v0.2.1` (149.44 s) |
| a3-megagpu-8g (8x H100 Mega, VRAM-Max, primary) | us-east5-a (2, same-node) | 559.8 GiB | 52.68 s (13.94 s) / 57.99 s | 11,044 MiB/s (10.79 GiB/s) | +15.21% vs. `v0.2.1` (45.73 s; see note 2) |
| a3-megagpu-8g (8x H100 Mega, VRAM-Max, re-check) | europe-west1-b (2, same-node) | 559.8 GiB | 44.75 s (13.95 s) / 58.62 s | 12,998 MiB/s (12.69 GiB/s) | -2.13% vs. `v0.2.1` (45.73 s) |
| a3-megagpu-8g (8x H100 Mega, VRAM+RAM-Max, eviction only) | us-east5-a (1, same-node) | 1,451.9 GiB | 120.95 s (12.83 s) / 202.97 s | 13,080.4 MiB/s (12.77 GiB/s) | +6.47% vs. `v0.1.2` `europe-west4-c` (113.60 s; see note 2) |
| a3-highgpu-8g (8x H100, VRAM-Max) | us-east7-b (2, same-node) | 561.8 GiB | 47.15 s (14.42 s) / 57.68 s | 12,362 MiB/s (12.07 GiB/s) | +10.41% vs. `v0.2.1` `europe-west4-c` (42.70 s; see note 3) |
| a3-highgpu-8g (8x H100, VRAM+RAM-Max, eviction only) | us-east7-b (1, same-node) | 1,451.9 GiB | 113.93 s (13.19 s) / 178.02 s | 13,931.0 MiB/s (13.60 GiB/s) | -4.38% vs. `v0.1.2` `us-east7-b` (119.15 s) |
| g4-standard-384 (8x RTX PRO 6000, VRAM-Max) | europe-north1-c (2, cross-node) | 663.2 GiB | 61.65 s (5.32 s) / 54.76 s | 11,114 MiB/s (10.85 GiB/s) | +4.37% vs. `v0.2.1` `europe-west2-c` (59.07 s; see note 4) |
| g4-standard-384 (8x RTX PRO 6000, VRAM+RAM-Max) | europe-north1-c (1, cross-node) | 1,117.3 GiB | 100.90 s (9.92 s) / 99.24 s | 11,884.6 MiB/s (11.61 GiB/s) | +4.83% vs. `v0.1.2` `europe-west4-b` (96.25 s; fits 107 s; see note 4) |
| g2-standard-96 (8x L4, VRAM-Max, primary) | europe-west4-b (2, cross-node) | 168.1 GiB | 27.53 s (8.77 s) / 40.54 s | 6,546 MiB/s (6.39 GiB/s) | +11.53% vs. `v0.2.1` `asia-southeast1-b` (24.68 s; see note 5) |
| g2-standard-96 (8x L4, VRAM-Max, re-check) | asia-southeast1-b (2, same-node) | 168.1 GiB | 26.52 s (10.35 s) / 37.80 s | 6,652 MiB/s (6.50 GiB/s) | +7.42% vs. `v0.2.1` (24.68 s; see note 5) |
| g2-standard-96 (8x L4, VRAM+RAM-Max) | europe-west4-b (1, cross-node) | 296.1 GiB | 44.03 s (8.38 s) / 65.92 s | 7,243.0 MiB/s (7.07 GiB/s) | -3.89% vs. `v0.1.2` (45.81 s; fits 107 s) |

Notes and watch notes (all deltas > 2% and > 5% vs. baseline reported from exact cycle means):

1. **`a3-ultragpu-8g` (same-zone `europe-west1-b`):** VRAM-Max saved in 63.465 s and 66.347 s (mean 64.906 s, -0.82%; DtoH `save_allocations` 20.198 s, +2.09%, total DtoH 21.259 s; restore +1.28%; upload +0.70%). VRAM+RAM-Max saved in 152.049 s (+1.75%, DtoH -5.92%, restore 227.066 s, +5.06% vs. `v0.2.1` 216.129 s).
2. **`a3-megagpu-8g` (+15.21% primary, -2.13% re-check; +6.47% VRAM+RAM-Max cross-region):** The primary `us-east5-a` run (49.651 s / 55.714 s, mean 52.683 s) hit transient regional Cloud Storage upload jitter (11,685.8 to 10,403.1 MiB/s, an 11% intra-run swing; compare `v0.2.0` `us-east5-a` 51.01 s), while local dump (20.504 s vs. 20.697 s) and DtoH (13.944 s, -3.11%) were faster and restore was +0.34%. A re-check in `europe-west1-b` (43.871 s / 45.637 s, mean 44.754 s) measured -2.13% save, -3.08% DtoH, +1.43% restore, and +1.41% upload. VRAM+RAM-Max (eviction only, cross-region) saved in 120.946 s (+6.47%) in `us-east5-a` (1 cycle, same-node, 1,451.9 GiB, 13,080.4 MiB/s), starting at `14:21:29Z`, ~6.5 min after the jittery VRAM-Max primary started at `14:14:58Z` (38 s after it finished at `14:20:51Z`), versus the `v0.1.2` `europe-west4-c` 3-cycle mean of 113.60 s (1,454.8 GiB, 14,012 MiB/s; node count not recorded for that re-run).
3. **`a3-highgpu-8g` (+10.41% cross-region):** Measured in `us-east7-b` (46.790 s / 47.507 s, mean 47.148 s) against `v0.2.1` in `europe-west4-c` (42.70 s, upload 12,362 vs. 13,789.15 MiB/s, -10.35%). DtoH (-4.48%), local dump (20.915 s vs. 21.463 s, -2.55%), and restore (-2.53%) were all faster, and save was faster than both `v0.1.2` same-zone `us-east7-b` (48.05 s, -1.88%) and `v0.2.0` `asia-southeast1-b` (47.53 s, -0.80%). A same-zone `europe-west4-c` re-check could not run due to Spot stockout. VRAM+RAM-Max (113.927 s) compares to `v0.1.2` `us-east7-b` (119.15 s, -4.38%) and `europe-west4-c` (112.47 s).
4. **`g4-standard-384` (+4.37% VRAM-Max and +4.83% VRAM+RAM-Max watch notes, cross-region):** VRAM-Max was measured cross-node across 2 nodes in `europe-north1-c` (62.107 s / 61.194 s, mean 61.651 s) versus `v0.2.1` in `europe-west2-c` (59.07 s); it was -1.45% faster than `v0.2.0` same-zone `europe-north1-c` (62.56 s). DtoH `save_allocations` was 5.323 s (+15.87%; cycles 6.067 s and 4.579 s vs. `v0.2.1` 4.594 s; total DtoH 6.17 s) and restore was 54.764 s (+19.61% vs. 45.787 s). The `v0.2.2` run produced 591 and 607 non-streamed chunks (cycles 1 and 2) vs. 279 and 279 in `v0.2.1` (663.2 vs. 657.3 GiB logical; 648.68 vs. 648.70 GiB stored). VRAM+RAM-Max saved in 100.90 s (+4.83%, fits 107 s) in `europe-north1-c` (1 cycle, cross-node, 1,117.3 GiB, 11,884.6 MiB/s, 591 non-streamed chunks) versus `v0.1.2` in `europe-west4-b` (2-node, 1,119.0 GiB, 96.25 s; cross-region; no raw `v0.1.2` `g4` JSON is archived for chunk count).
5. **`g2-standard-96` (+11.53% primary cross-region, +7.42% same-zone re-check):** The primary cross-node `europe-west4-b` run (26.930 s / 28.126 s, mean 27.528 s; DtoH 8.774 s, -9.96%, total 9.613 s; full-download restore 40.543 s, +1.52% vs. `v0.2.1` full-download cycle 2 at 39.935 s) was faster than `v0.1.2` `europe-west4-a` (27.75 s). The same-zone `asia-southeast1-b` re-check (26.173 s / 26.857 s, mean 26.515 s; DtoH 10.349 s, +6.20%, total 11.289 s; restore 37.799 s, -5.35% vs. `v0.2.1` cycle 2) had a faster post-dump tail (4.087 s vs. 4.633 s, -11.79%) and a longer local dump (21.834 s vs. 19.632 s, +2.202 s) because `v0.2.1` used a lighter flat harness (247 and 247 non-streamed chunks in cycles 1 and 2, 165.2 GiB) whereas `v0.2.2` used the uniform 8-rank `torchrun` NCCL DDP harness (559 and 575 non-streamed chunks in cycles 1 and 2, 168.1 GiB, +2.9 GiB). It was faster than both `v0.2.0` (27.06 s) and `v0.1.2` (27.75 s).
6. **Capacity-blocked and unmeasured shapes:** `a4-highgpu-8g` (8x B200) re-measurement and the 120 s host-RAM check were skipped due to capacity unavailability across **0 of 8** provisioning attempts (0 GPU-hours): 0/3 pre-freeze (`us-south1-b` Spot, `us-south1-b` Flex-Start, `us-central1-b` Flex-Start), 0/3 release-candidate (`us-south1-b` Spot, `us-central1-b` Spot, `us-south1-b` Flex-Start), and 0/2 follow-on retries (`us-central1-b` Flex-Start on 2026-12-18 and 2026-12-20, both `TIMEOUT_OUT_OF_RESOURCES`). `a4-highgpu-8g` stays Supported based on `v0.2.1` and 0 lines changed in upload and `CuInterpose` Rust paths. Optional `a2-highgpu-8g` and `a2-megagpu-16g` were not re-measured in `v0.2.2`.
7. **Node images and drivers:** `a3-ultragpu-8g` ran on Container-Optimized OS (Linux `6.18.60+`, GKE-managed driver setting `latest`); `a3-megagpu-8g`, `a3-highgpu-8g`, `g4-standard-384`, and `g2-standard-96` ran on Ubuntu 24.04.5 LTS (Linux `6.8.0-1069-gke`, GKE-managed driver setting `default`).
8. **8-GPU L4 `CuInterpose` steady-state A/B:** On `g2-standard-96` (`europe-west4-b`, same warm node, Linux `6.8.0-1069-gke`, `world_size=8`, 8-layer dim 4096, `batch_per_rank=128`, 500 timed steps + 25 warmup; warmup baseline `8.4163 steps/s`), baseline measured **`8.3954 steps/s`** (59.5566 s, mean 119.108 ms, p50 119.0985 ms, p99 120.5767 ms) versus `CuInterpose` **`8.3985 steps/s`** (59.5347 s, mean 119.0651 ms, p50 119.0623 ms, p99 119.8933 ms), a **`+0.0369%`** delta with bit-exact `final_loss = 0.4831543` (`0x1.eec0000000000p-2`).
9. **2-Pod DWS Flex-Start check (`g2-standard-24`, `us-central1-a`, `maxRunDuration: 900 s`):** Passed 10 of 10 assertions with 0 cold restarts and a non-preempting planned-handoff cordon (`preempting: false`): Pod A (16 GiB VRAM + 24 GiB host RAM, 41,529.5 MiB snapshot) saved in 18.963 s and restored in 35.8 s, while sibling Pod B (1 GiB VRAM + 0.25 GiB host RAM, 2,908.5 MiB snapshot) stayed running across 9 samples while the node was cordoned (106.0 s between triggers) and then saved in 3.197 s and restored in 3.841 s.

### Sub-node co-packing (8x 1-GPU Pods, v0.2.2)

With default settings (zero extra environment variables; auto-selected 384 shared upload workers and 20,480 MiB max in-flight compressed buffer), 8 opted-in 1-GPU Pods (24 GiB VRAM + 2 GiB CPU RAM each, 219.28 GiB aggregate) were checkpointed simultaneously on one `g4-standard-384` node in `europe-north1-c` via `simulate-maintenance-event`. All **8 of 8** committed within 30 s in **21.05 s to 21.68 s** (mean **21.31 s**, **+3.07%** watch note vs. `v0.2.1` 20.68 s; faster than `v0.2.0` 21.41 s; sum effective upload 11,005.6 MiB/s / 10.75 GiB/s, -1.25% vs. `v0.2.1` 11,144.8 MiB/s), with 0 OOM kills, 0 memory cgroup rejections, 0 Xids, and 0 cold restarts. All 8 warm-restored cross-node with bit-exact checksums in **10.34 s to 12.12 s** (mean 11.41 s; local restore 3.937 s to 4.696 s, download 3.460 s to 6.107 s, 222 to 286 LiveTail chunks reused per Pod; `v0.2.1`'s 5.58 s post-start figure overlapped download during container startup, whereas here the benchmark image was already cached on the target node).

### Controller scale (v0.2.2)

Running the same in-process non-race controller scale benchmark (`go test -count=1 -v ./cmd/hibernaut-controller -run TestControllerScaleGateLargeCluster`, 50,000 Kueue Workloads, 50,000 Jobs [10,000 opted in], 100,000 Pods [10,000 cached, 100 disowned, 90,000 excluded], 10,000 `Hibernaut` resources, and 500 nodes) on the frozen `v0.2.2` controller code measured:

- **Reconcile latency:** p50 **404.4 ms**, p99 **461.8 ms** (vs. `v0.2.1` p99 520.1 ms).
- **Webhook latency:** opted-in p99 **0.48 ms** (480 us, p50 181 us; vs. `v0.2.1` 0.34 ms); unopted p99 **47 us**.
- **Memory and API traffic:** **839.9 MiB** RSS (heap alloc 359.2 MiB, heap in-use 477.0 MiB; vs. `v0.2.1` 850.1 MiB) and **0** live API list calls.

### A2 Ultra (a2-ultragpu-8g and a2-ultragpu-1g) 12 h Flex-Start NVML-pause run (v0.2.2)

On the frozen `v0.2.2` release-candidate digest in `us-central1-c` (Ubuntu 24.04.5 LTS, Linux `6.8.0-1069-gke`, NVIDIA driver `580.178.04`, `agent.pauseNvmlCollectors: "auto"`):

- **`a2-ultragpu-8g` 12.0 h soak** (`2026-12-16T15:25:13Z` to `2026-12-17T03:25:13Z`, DWS Flex-Start with `maxRunDuration: 45000 s`; did not run `maxRunDuration` expiry; 552 GiB VRAM [69.0 GiB/GPU], 575.13 to 575.16 GiB snapshot): completed **11 of 11** `KueuePreemption` cycles (save **80.3 s to 83.825 s**, same-node restore **109.492 s to 142.5 s**) plus **1 of 1** unscheduled `TerminateOnHostMaintenance` event at `2026-12-17T00:49:14Z` (under Flex-Start's 15 s non-critical grace / 13 s capture budget, the agent streamed 49.81 GiB in 13.1 s, resumed `dcgm-exporter`, rolled back cleanly to the prior snapshot at step 5,684, cross-node warm-restored in **124.059 s**, and auto-GC'd the partial snapshot). Totals: 12 preemptions, **0** cold restarts, **0** Xids (0 Xid 119/62), 24 `NVMLCollectorsResumed` events, max step 7,205, 0 checksum errors across 135 samples (132 valid `pid > 1`), agent RSS min 170.92 / peak 4,863.96 / final 577.34 MiB, and FDs min 13 / peak 1,069 / final 365.
- **`a2-ultragpu-1g` check** (DWS Flex-Start, driver `580.178.04`, 64.52 GiB used VRAM, 67.203 GiB / 68,815.4 MiB snapshot): saved in **63.613 s** (1,110.6 MiB/s) and restored in **69.759 s** with `dcgm-exporter` paused and resumed twice (13.008 s and 7.048 s), bit-exact, **0** cold restarts, and **0** Xids.
- **Status:** `a2-ultragpu-*` graduated to **Supported** in `v0.2.2` (`1g` and `8g` directly verified; keep `agent.pauseNvmlCollectors: "auto"` and the `1g` vs. `2g`/`4g`/`8g` NVSwitch topology rule in [known issues section 3.1](./known-issues.md#31-hibernaut-spot-a100-80gb-a2-ultragpu---agentpausenvmlcollectorsauto)).

### Additional x86_64 CPU-only family smoke checks (pre-freeze, v0.2.2)

Measured on a **pre-freeze** `v0.2.2` build in `us-west4` (GKE `1.37.3-gke.1094000`, Linux `6.18.60+`, 256 MiB incompressible payload, 278.8 MiB snapshot across 27 chunks, same-node, 1 cycle each). All 3 families passed with bit-exact checksums, 0 cold restarts, and 0 OOM kills, and enter `v0.2.2` as **Experimental**:

| Family | Machine type | Zone | CPU model | Boot disk | Save | Restore |
| :--- | :--- | :--- | :--- | :--- | ---: | ---: |
| `c2d` | `c2d-standard-4` | `us-west4-b` | AMD EPYC 7B13 | `pd-balanced` | 1.379 s | 985 ms |
| `t2d` | `t2d-standard-4` | `us-west4-b` | AMD EPYC 7B13 | `pd-balanced` | 2.588 s | 1.109 s |
| `n4d` | `n4d-standard-4` | `us-west4-c` | AMD EPYC 9B45 | `hyperdisk-balanced` | 1.878 s | 904 ms |

### SDK compatibility, dual-stack IPv6, and per-queue routing checks (pre-freeze, v0.2.2)

The checks below ran on **pre-freeze** `v0.2.2` builds on `2026-12-15` and `2026-12-16`:

- **6-case SDK compatibility gate** (`test/live/sdk_compat_gate.py`, `us-west4`, 2x `n2d-standard-8` Spot, cross-node): **6 of 6** passed with 0 cold restarts:

  | Case | Restore | Total case time | Post-restore verification |
  | :--- | ---: | ---: | :--- |
  | `gcs` | 1.612 s | 46.65 s | `fresh_client=false` |
  | `hf_streaming` | 1.887 s | 53.58 s | `rows=5`, `fresh_client=false` |
  | `grpc` | 1.055 s | 29.64 s | `unary=1`, `stream=3`, `reconnected=False` |
  | `otel` | 1.045 s | 29.75 s | `requests=2`, `fresh_client=false` |
  | `wandb` | 1.695 s | 38.7 s | Offline + sync: `sync_rc=0`, `graphql=4`, `file_stream=2`, `uploads=7` |
  | `token_refresh` | 1.078 s | 81.45 s | `expired_status=401`, `elapsed_wall_s=65.0`, `t2_seq=2`, `distinct=True` |

- **Dual-stack IPv6 and environment-drift checks** (`asia-east1-b`, `IPV4_IPV6` `EXTERNAL`, Dataplane V2): **10 of 10** cross-node L4 Spot `torchrun` + NCCL hops passed with 0 cold restarts (hop 1: 164.6 s including initial image pull; hops 2 to 10: 38.8 s to 42.5 s end-to-end; `mapping_count=2` covering IPv4 and IPv6; Cloud Storage PUT/GET over `AF_INET6` returned HTTP 200 with `sha_match=True` on hops 1, 5, and 10). Resolver drift emitted `Warning DNSResolverChanged` (`count=1`), and the writable-FUSE scan emitted 0 warnings on read-only Cloud Storage FUSE and a deduplicated `Warning WritableFUSEMount` (`count=1`) across 2 captures for a child PID holding an `O_WRONLY` descriptor.
- **Per-queue `gcs.bucketsByQueue` tier-precedence check** (`us-west4`, `2026-12-15`, Experimental, opt-in): **5 of 5** routing tiers passed (`namespace/queue`, bare `queue` with `use-local-bucket: "false"`, `gcs.bucketsByZone`, `gcs.localBucket`, and primary `gcs.bucket`), along with Helm rejection of `gcs.bucketsByQueue` overlapping `gcs.allowedBuckets`, `gcs.retiredBuckets` drain (warm-restoring from the retired queue bucket and routing the next snapshot to `gcs.localBucket`), and 2 of 2 peer-bucket sentinel objects untouched (0 peer deletes, 0 orphan-sweep errors).

## v0.2.1 verification results

### 8-GPU single-digest non-regression check

All 6 re-measured 8-GPU machine types ran on the single frozen `v0.2.1` release-candidate image digest against regional Cloud Storage Standard buckets (LiveTail off on the `a3-*` / `a4-*` benchmark harness; `g2-standard-96` and `g4-standard-384` cross-node across 2-node pools). All 13 cycles (12 VRAM-Max plus 1 VRAM+RAM-Max) restored warm with bit-exact GPU and host checksums, 0 cold restarts, 0 NVIDIA Xids, 0 OOM kills, and 0 memory cgroup rejections. Every SKU saved faster than its `v0.2.0` measurement (note that `v0.2.1` `g2-standard-96` and `g4-standard-384` used a lighter harness with fewer non-streamed chunks and smaller logical sizes than `v0.2.0` and `v0.2.2`; see note 1).

| Machine type (GPUs) | Zone (cycles) | Profile size | `v0.2.1` save (DtoH) / restore | Upload mean | `v0.2.0` save (DtoH) / restore |
| :--- | :--- | ---: | :--- | ---: | :--- |
| a4-highgpu-8g (8x B200) | us-south1-b (2) | 1,234.4 GiB | 85.39 s (25.64 s) / 102.21 s | 14,897 MiB/s (14.55 GiB/s) | 90.26 s (26.66 s) / 98.02 s |
| a3-ultragpu-8g (8x H200) | europe-west1-b (2) | 968.5 GiB | 65.44 s (19.78 s) / 69.32 s | 15,261 MiB/s (14.90 GiB/s) | 68.31 s (20.73 s) / 89.03 s |
| a3-ultragpu-8g (8x H200, VRAM+RAM-Max) | europe-west1-b (1) | 2,292.5 GiB | 149.44 s (19.56 s) / 216.13 s | 16,753.7 MiB/s (16.36 GiB/s) | 157.18 s (21.14 s) / 268.37 s |
| a3-megagpu-8g (8x H100 Mega) | us-east5-a (2) | 561.5 GiB | 45.73 s (14.39 s) / 57.79 s | 12,818 MiB/s (12.52 GiB/s) | 51.01 s (14.70 s) / 58.53 s |
| a3-highgpu-8g (8x H100) | europe-west4-c (2) | 563.5 GiB | 42.70 s (15.10 s) / 59.18 s | 13,789 MiB/s (13.47 GiB/s) | 47.53 s (14.99 s) / 38.26 s |
| g4-standard-384 (8x RTX PRO 6000) | europe-west2-c (2) | 657.3 GiB | 59.07 s (4.59 s) / 45.79 s | 11,679 MiB/s (11.41 GiB/s) | 60.55 s to 62.56 s (5.87 s to 6.34 s) / 54.43 s to 55.05 s |
| g2-standard-96 (8x L4) | asia-southeast1-b (2) | 165.2 GiB | 24.68 s (9.75 s) / 25.78 s | 6,984 MiB/s (6.82 GiB/s) | 27.06 s (9.78 s) / 37.07 s |

Notes:

1. Save deltas versus `v0.2.0` (from exact cycle means): `a4-highgpu-8g` -5.40% (DtoH -3.84%), `a3-ultragpu-8g` VRAM-Max -4.20% (DtoH -4.55%, restore -22.14%), `a3-ultragpu-8g` VRAM+RAM-Max -4.93% (DtoH -7.46%, restore -19.47%, eviction only, upload 16.36 GiB/s inside the 14.0 to 16.8 GiB/s class), `a3-megagpu-8g` -10.35% (DtoH -2.10%), `a3-highgpu-8g` -10.15% (DtoH +0.75%), `g4-standard-384` -2.45% vs. `us-east5-a` / -5.58% vs. `europe-north1-c` (lighter `v0.2.1` harness: 279/279 non-streamed chunks and 657.3 GiB logical vs. `v0.2.0` 479/495 and 664.7 GiB, and `v0.2.2` 591/607 and 663.2 GiB), `g2-standard-96` -8.80% (lighter `v0.2.1` harness: 247/247 non-streamed chunks and 165.2 GiB logical vs. `v0.2.0` 447/463 and 169.1 GiB, and `v0.2.2` 559/575 and 168.1 GiB). For `g4-standard-384` and `g2-standard-96`, the parenthesized DtoH value reports GPU `save_allocations` (total DtoH including overhead was 5.05 s and 10.09 s).
2. On `a3-highgpu-8g`, both `v0.2.1` cycles performed full downloads (57.99 s same-node, 60.37 s cross-node), whereas one `v0.2.0` cycle restored from a pre-staged peer (18.94 s). On `g2-standard-96`, both cycles restored cross-node: cycle 1 was pre-staged during container wait (11.62 s post-start) and cycle 2 included the full download (39.94 s).
3. `a3-ultragpu-8g` and `a4-highgpu-8g` ran on Container-Optimized OS (Linux `6.18.60+`, NVIDIA driver `580.196.07`); `a3-highgpu-8g`, `a3-megagpu-8g`, `g4-standard-384`, and `g2-standard-96` ran on Ubuntu 24.04.5 LTS (Linux `6.8.0-1069-gke`, NVIDIA driver `580.178.04`).
4. CuInterpose steady-state overhead on `g2-standard-12` (1x L4, `us-east1-c`, same warm node, 500 timed steps + 25 warmup): **+0.4189%** (`37.3632` baseline vs. `37.5197` steps/s with `libcuinterpose.so` preloaded), with an identical final loss (`0.414062`).
5. On `g2-standard-24` DWS Flex-Start (`us-central1`, `maxRunDuration: 900 s`), a 2-Pod co-packed check verified `shutdown-details/?recursive=true` (HTTP 200 JSON, 0 HTTP 301 or parse errors), Flex-Start grace `Info` logging (0 Spot warning events), and a non-preempting planned-handoff cordon (`preempting: false`): Pod A saved 70,465 MiB in 31.06 s and restored in 72.12 s, while sibling Pod B continued uninterrupted for 106.01 s until its own planned handoff (2,113 MiB saved in 2.93 s, restored in 2.85 s; both bit-exact, 0 cold restarts).

### Sub-node co-packing (8x 1-GPU Pods, v0.2.1)

With default settings (zero extra environment variables; auto-selected 384 shared upload workers and 20,480 MiB max in-flight compressed buffer), 8 opted-in 1-GPU Pods (219.25 GiB aggregate) were checkpointed simultaneously on one `g4-standard-384` node in `europe-north1-c` via a real maintenance preemption. All 8 of 8 committed in **20.38 s to 20.84 s** (mean **20.68 s**, sum effective upload 11,144.8 MiB/s, versus `v0.2.0` mean 21.41 s), with 0 agent OOM kills, 0 memory cgroup rejections, and 0 Xids, and all 8 warm-restored cross-node with bit-exact checksums in **5.05 s to 6.13 s** (mean 5.58 s post-start; download 11.19 s to 14.65 s).

### Controller scale (v0.2.1)

Running the same in-process non-race controller scale benchmark (`go test -count=1 -v ./cmd/hibernaut-controller -run TestControllerScaleGateLargeCluster`, fake Kubernetes API and Cloud Storage endpoints, 50,000 Kueue Workloads, 50,000 Jobs [10,000 opted in], 100,000 Pods [10,000 cached, 100 disowned, 90,000 excluded], 10,000 `Hibernaut` resources, and 500 nodes) on `v0.2.1` measured:

- **Reconcile latency:** p50 **435.1 ms**, p99 **520.1 ms** (vs. `v0.2.0` p99 441.7 ms).
- **Webhook latency:** opted-in p99 **0.34 ms** (341 us, p50 178 us; vs. `v0.2.0` 0.34 ms); unopted p99 **24 us**.
- **Memory and API traffic:** **850.1 MiB** RSS (heap alloc 359.1 MiB, heap in-use 471.0 MiB; vs. `v0.2.0` 859 MiB) and **0** live API list calls.

For multi-bucket orphan-sweep scaling on `v0.2.1`, a synthetic 100,000-object, 13-bucket, 220-`WorkloadState` benchmark recorded a reconcile p99 of 3.76 ms (635.1 MiB RSS, 0 peer deletes), and live 14-bucket checks (4 owned, 10 peer) completed 17/17 passes in `us-east1` (reconcile mean 18.31 ms) and 4/4 in `asia-southeast1` (reconcile mean 154.31 ms) with 0 errors and 50 MiB leader RSS.

### A2 Ultra (a2-ultragpu-8g) Flex-Start VRAM-Max check

On `a2-ultragpu-8g` (8x NVIDIA A100-SXM4-80GB, `us-central1-c`, DWS Flex-Start with `maxRunDuration: 3600 s`, driver `580.65.06`, 100 Gbps NIC ceiling `11,920.9 MiB/s`, `agent.pauseNvmlCollectors: "auto"` pausing `dcgm-exporter`), `v0.2.1` passed **4 of 4** Kueue-preemption VRAM-Max cycles at **555.9 GiB** VRAM (69.49 GiB/GPU; 564.8 to 570.0 GiB (578,405 to 583,725 MiB) total snapshot):

- **Save:** **75.2 s to 82.0 s** (75.20 s, 77.37 s, 79.74 s, 81.98 s; mean 78.57 s), post-dump tail 2.38 s to 4.20 s.
- **Upload:** **7,269.5 to 7,760.0 MiB/s** (61.0% to 65.1% of the 100 Gbps wire ceiling).
- **Restore:** **104.4 s to 108.9 s** (104.38 s to 108.87 s; cycle 2 used 1 bounded retry after `nsrestore` exit 137 with 0 Xids and succeeded with `coldRestartCount: 0`).
- **Integrity & status:** **0** Xid 119/62 errors, **0** integrity failures, **0** cold restarts. `a2-ultragpu-8g` remained **Experimental** in `v0.2.1` because a 12 h soak was not run (graduated to **Supported** in `v0.2.2`; see the [12 h run above](#a2-ultra-a2-ultragpu-8g-and-a2-ultragpu-1g-12-h-flex-start-nvml-pause-run-v022)).

### x86_64 CPU-only envelope and NIC-egress lookup

All 8 x86_64 CPU families were benchmarked across **211 of 211** cycles (**75 of 75** cells) with 0 cold restarts, 0 OOM kills, and 0 checksum failures (full-buffer parallel BLAKE2b-256 verification; Linux `6.18.60+`; regional Cloud Storage buckets). Compressible payloads achieved a 2.99x ratio under adaptive `zstd` (`SpeedFastest`); incompressible payloads achieved 1.00x (bypassing `zstd`). Kueue preemption cells ran 3 cycles each (`terminationGracePeriodSeconds: 300`, observed 290 s capture budget); real 120 s Spot preemption cells ran 1 cycle each (`simulate-maintenance-event`, observed 106.97 s to 106.98 s capture budget, 85% margin bar 90.9 s, all 7 confirmed in Cloud Audit logs).

Values below are **median save times** in seconds (`compressible / incompressible`); status labels in this historical table reflect `v0.2.1` (see [section 4](#4-multi-day-organic-gce-spot-soak-validation) for `v0.2.2` graduations of `c4d`, `n2`, and `c4`):

| Family (status) | Machine type (CPU, NIC, zone) | 16 GiB (comp / incomp) | 64 GiB (comp / incomp) | 128 GiB (comp / incomp) | 256 GiB (comp / incomp) | 384 GiB stretch (comp / incomp) | 256 GiB incomp eff. rate | 64 GiB real 120 s Spot incomp (save / restore) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | ---: | :--- |
| `n2d` (**Supported**) | `n2d-highmem-48` (AMD Milan, 32 Gbps, `us-east5-a`) | 5.70 s / 6.78 s | 21.67 s / 24.47 s | 43.72 s / 46.73 s | 70.11 s / 83.56 s | Not tested | 3.06 GiB/s | 19.30 s / 43.03 s |
| `n4` (**Supported**) | `n4-highmem-64` (Intel Emerald Rapids, 45 Gbps, `us-east1-b`) | 4.67 s / 5.38 s | 14.57 s / 17.38 s | 28.58 s / 33.61 s | 53.67 s / 63.66 s | 80.19 s / 94.09 s | 4.02 GiB/s | 15.38 s / 44.07 s |
| `c4d` (Experimental) | `c4d-highmem-64` (AMD Turin, 45 Gbps, `us-west4-a`) | 2.95 s / 4.44 s | 9.81 s / 15.48 s | 20.27 s / 29.97 s | 37.53 s / 58.85 s | 55.58 s / 87.16 s | 4.35 GiB/s | 15.26 s / 18.72 s |
| `c3d` (Experimental) | `c3d-highmem-60` (AMD Genoa, 40 Gbps, `us-east5-a`) | 4.88 s / 6.48 s | 17.21 s / 20.19 s | 35.19 s / 39.87 s | 59.77 s / 71.70 s | Not tested | 3.57 GiB/s | 16.15 s / 34.27 s |
| `c4` (Experimental) | `c4-highmem-48` (Intel Emerald Rapids, 34 Gbps, `us-east1-b`) | 4.15 s / 5.49 s | 13.87 s / 20.23 s | 27.86 s / 39.52 s | 52.42 s / 78.37 s | Not tested | 3.27 GiB/s | 18.63 s / 30.67 s |
| `n2` (Experimental) | `n2-highmem-64` (Intel Ice Lake, 32 Gbps, `us-west4-a`) | 4.42 s / 5.64 s | 16.07 s / 20.49 s | 32.09 s / 40.79 s | 58.52 s / 80.41 s | 85.26 s / 117.85 s | 3.18 GiB/s | 19.28 s / 42.94 s |
| `c3` (Experimental) | `c3-highmem-44` (Intel Sapphire Rapids, 32 Gbps, `us-west4-a`) | 4.70 s / 5.92 s | 17.03 s / 21.63 s | 34.85 s / 42.34 s | 63.03 s / 83.26 s | Not tested | 3.08 GiB/s | 20.08 s / 36.69 s |
| `e2` (Experimental) | `e2-highmem-16` (Intel Broadwell, default gVNIC, `us-east1-b`) | 20.07 s / 13.96 s | 76.62 s / 53.27 s | Exceeds 128 GiB VM (96 GiB: 113.65 s / 79.46 s) | Exceeds 128 GiB VM | Exceeds 128 GiB VM | 1.21 GiB/s (at 96 GiB) | Not tested |

Notes:

1. **256 GiB Spot 120 s fit:** All 7 non-`e2` families fit 256 GiB incompressible within the 90.9 s (85%) margin bar of the 107 s Spot budget (58.85 s on `c4d` to 83.56 s on `n2d`). At **384 GiB**, `c4d` fit the 85% Spot bar (55.58 s comp / 87.16 s incomp), `n4` fit the raw 107 s Spot budget (80.19 s comp / 94.09 s incomp), and `n2` fit Kueue/API eviction only for incompressible state (85.26 s comp / 117.85 s incomp).
2. **`e2` ceiling and CPU-bound compression:** `e2-highmem-16` is the largest `e2-highmem` shape (16 vCPU, 128 GiB host RAM, 123.23 GiB allocatable), so 18/18 cycles tested 16, 64, and 96 GiB (max-fit). Because `e2` is `zstd` CPU-bound on compressible data, 96 GiB compressible took 113.65 s median save (exceeding the 107 s Spot budget; Kueue only), while 96 GiB incompressible took 79.46 s (fits the 85% Spot bar).
3. **Cross-family restore refusal (`c3d` -> `n2d`):** Forced cross-family restore from `c3d` (AMD Genoa) to `n2d` (AMD Milan) in `us-east5` was refused in **517 ms** during preflight before any chunk download on missing `avx512_*` / `gfni` / `xsaves` CPU features. The target node was added to `status.incompatibleRestoreNodes` with 0 `restoreAttempts` charged and no `SIGILL`; the replacement Pod stayed `Pending` in `Migrating` phase because, in `v0.2.1`, the 3-minute automatic `IncompatibleAcceleratorFallback` cold-restart timer applied only to GPU `status.incompatibleAccelerators` (`v0.2.2` added 3-minute CPU-only fallback parity with `IncompatibleRestoreNodeUnschedulable`).
4. **AMX and `io_uring` syscall guards (`n4` and `c4`):** Verified both at startup and after restore across cycles: `arch_prctl(0x1023, 18)` returned `EINVAL` (errno 22) and `io_uring_setup` returned `ENOSYS` (errno 38).
5. **Median restore times (256 GiB comp / incomp):** `c4d` 72.31 s / 67.41 s, `c4` 129.90 s / 131.75 s, `c3d` 143.06 s / 136.94 s, `n2` 154.28 s / 146.49 s, `c3` 161.60 s / 157.48 s, `n2d` 186.53 s / 180.71 s, `n4` 182.48 s / 188.46 s; `e2` at 96 GiB: 126.84 s / 126.75 s. On `n2d` 256 GiB incompressible cycle 1, mid-capture re-admission triggered pre-staging 0.94 s after the source container exited while host `MemAvailable` was 0.75 GB shy of the `tmpfs` reserve, spilling cleanly to `pd-balanced` (454.2 s restore, bit-exact, 0 cold restarts); cycles 2 and 3 stayed in `tmpfs` (179.8 s and 180.7 s).

## v0.2.0 verification results

### 8-GPU regression check

Each cycle checkpointed a VRAM-Max profile and warm-restored it, as described in [section 1.2](#12-methodology-and-definitions). All 19 cycles, including the Zonal Rapid Storage and VRAM+RAM-Max legs in notes 3 and 4, restored warm with bit-exact GPU and host checksums. Sizes are logical checkpoint sizes, the same measure as the `v0.1.2` tables.

| Machine type (GPUs) | Zone (cycles) | VRAM-Max size | `v0.2.0` save (DtoH) / restore | `v0.1.2` save (DtoH) / restore |
| :--- | :--- | ---: | :--- | :--- |
| a4-highgpu-8g (8x B200) | us-west2-c (2) | 1,234.3 GiB | 90.26 s (26.66 s) / 98.02 s | 89.01 s (26.91 s) / 105.58 s |
| a3-ultragpu-8g (8x H200) | us-east7-c (2) | 968.5 GiB | 68.31 s (20.73 s) / 89.03 s | 66.59 s (20.99 s) / 69.85 s |
| a3-megagpu-8g (8x H100 Mega) | us-east5-a (2) | 561.5 GiB | 51.01 s (14.70 s) / 58.53 s | 50.68 s (15.59 s) / 57.16 s |
| a3-highgpu-8g (8x H100) | asia-southeast1-b (2) | 563.5 GiB | 47.53 s (14.99 s) / 38.26 s | 48.05 s (15.09 s) / 58.22 s |
| g4-standard-384 (8x RTX PRO 6000) | us-east5-a (2) | 664.7 GiB | 60.55 s (5.87 s) / 55.05 s | 56.33 s (5.98 s) / 49.48 s |
| g4-standard-384 (8x RTX PRO 6000) | europe-north1-c (2) | 664.7 GiB | 62.56 s (6.34 s) / 54.43 s | 56.33 s (5.98 s) / 49.48 s |
| g2-standard-96 (8x L4) | us-east7-b (2) | 169.1 GiB | 27.06 s (9.78 s) / 37.07 s | 27.75 s (10.47 s) / 33.68 s |

Notes:

1. Save times ranged from 2.5% faster to 11.1% slower than `v0.1.2`, and local GPU copy (DtoH) times from 6.6% faster to 5.9% slower. These runs used different regions than `v0.1.2`; the save differences came from the Cloud Storage upload phase after the local dump. Treat restore differences as indicative only (see [section 2.2](#22-release-comparison)).
2. On a3-highgpu-8g, one cycle restored on a peer node that had already downloaded the snapshot (18.94 s), and the other restored on the source node (57.58 s).
3. Zonal Rapid Storage legs in us-east5-a: a3-megagpu-8g saved in 49.10 s and restored in 57.55 s; g4-standard-384 saved in 60.05 s and restored in 57.10 s.
4. a3-ultragpu-8g VRAM+RAM-Max (2,292.5 GiB, eviction only, 1 cycle) saved in 157.18 s (21.14 s DtoH) and restored in 268.37 s (`v0.1.2`: 150.68 s / 215.61 s).
5. CuInterpose steady-state overhead on g2-standard-12 (1x L4): +0.0003% (37.6572 versus 37.6573 steps/s), with an identical final loss.

### Sub-node co-packing (8x 1-GPU Pods on one node)

With default settings, 8 opted-in 1-GPU Pods (about 27.5 GiB of state each, 219.9 GiB in total) were checkpointed simultaneously on one g4-standard-384 node in europe-north1-c. All 8 checkpoints committed in 21.0 s to 21.6 s (mean 21.41 s), well under the 107 s Spot capture budget, with 0 agent OOM kills or memory cgroup rejections, and all 8 Pods warm-restored on another node with bit-exact checksums in 13.9 s to 18.3 s. In the 36 h soak, co-packed 1-GPU Pods completed 78 of 78 warm restores (see [section 4](#4-multi-day-organic-gce-spot-soak-validation)).

### Controller scale

An in-process benchmark of the `v0.2.0` controller, using fake Kubernetes API and Cloud Storage endpoints, held 50,000 Kueue Workloads, 50,000 Jobs (10,000 opted in), 100,000 Pods, 10,000 `Hibernaut` resources, and 500 nodes. It measured a reconcile p99 of 441.7 ms, an opted-in webhook p99 of 0.34 ms, 859 MiB of controller RSS, and 0 live API list calls. For live controller memory over 36 h, see [section 4](#4-multi-day-organic-gce-spot-soak-validation).

### Experimental CPU-only workloads (x86_64) (v0.2.0)

The following single-cycle results ran in us-west4 on Spot pools with the 120 s preemption notice (about 107 s capture budget). Every restore was bit-exact.

| Family | Machine type | Workload RAM | Save | Restore |
| :--- | :--- | ---: | ---: | ---: |
| n4 | n4-standard-32 | 64 GiB | 23.43 s | 41.21 s |
| n2d | n2d-standard-8 | 4 GiB | 3.93 s | 2.87 s |
| n2 | n2-standard-8 | 4 GiB | 6.15 s | 6.89 s |
| c4d | c4d-standard-8 | 4 GiB | 2.74 s | 1.76 s |
| e2 | e2-standard-8 | 4 GiB | 4.85 s | 4.38 s |

On a default 30 s Spot pool (13 s capture budget), a real Spot preemption of a 4 GiB workload on n2-highmem-8 saved in 5.65 s and restored in 4.0 s. A 32 GiB workload exceeded the budget, aborted cleanly after 13.07 s without committing a partial snapshot, and cold-restarted.

---

## 1. Summary and methodology

### 1.1 Key results (v0.1.2)

- **Real Spot preemptions:** All 8 machine types measured in `v0.1.2` committed a VRAM-Max checkpoint under a real GCE Spot preemption within the 107 s budget, from 26.86 s on 8x L4 to 94.97 s on 16x A100 40GB. On 8x B200, a 1.2 TiB checkpoint committed in 87.57 s.
- **Integrity:** Across 58 benchmark cycles (48 multi-hop warm cycles, 8 real Spot preemptions, and 2 LiveTail cycles), Hibernaut recorded 0 checksum errors and 0 NVIDIA Xid errors. 56 cycles committed; 2 cycles at the largest 3.01 TiB envelope rolled back cleanly to the previous snapshot. 13 additional Zonal Rapid Storage cycles also had 0 errors.
- **Zonal Rapid Storage:** On most machine types, saves and restores on a Zonal Rapid bucket were within a few seconds of a regional Standard bucket in the same zone. See [section 2.4](#24-regional-standard-and-zonal-rapid-storage).
- **Training overhead:** With CuInterpose loaded, compute-bound training throughput changed by -0.05% on 1x L4 and by -0.05% to -0.20% on 1x RTX PRO 6000, within run-to-run noise. See [section 3](#3-steady-state-training-throughput-overhead-cuinterpose-ab).
- **Operational resilience:** A forced controller leader failover and a rolling `hibernaut-agent` upgrade both completed without disrupting a running workload or a later warm restore. See [section 2.5](#25-operational-fault-checks).
- **48 h organic soak:** 48.22 h across 8 sharded multi-GPU FSDP workloads on 5 GPU SKUs (278,280 training steps, 20 organic GCE Spot preemptions, 19 warm restores including 4 cross-continent MultiKueue warm failovers, 0 SnapshotSuperseded events, 0 NaN or checksum errors, and flat daemon memory and FDs across 238 samples). See [section 4](#4-multi-day-organic-gce-spot-soak-validation).

### 1.2 Methodology and definitions

The `v0.1.2` results use the following method:

- **Profiles:** VRAM-Max fills 81% to 85% of physical GPU memory, with 25 GiB to 51 GiB of host process memory. VRAM+RAM-Max adds host-memory tensors until GPU plus host state reaches about 79% of the host's total memory.
- **Non-overlapping cycles:** Each cycle captures, commits, and then restores. LiveTail is off (`hibernaut.gke.io/live-chunk-tailing: "false"`), so the restore time includes the full download plus the local restore. In `v0.1.1`, restores on 2-node pools overlapped with the capture through LiveTail, so restore times are not directly comparable across releases.
- **Capture trigger:** Warm cycles use a simulated eviction, which runs under the API eviction budget `min(300 s, terminationGracePeriodSeconds - 10 s)`. The real Spot column uses `gcloud compute instances simulate-maintenance-event`, which runs under the 107 s Spot budget.
- **Placement:** Tests ran in regions with high regional Cloud Storage bandwidth: europe-west4, europe-west1, us-east7, and us-central1. On 2-node pools, the workload restores on the peer node; a2-megagpu-16g and a4-highgpu-8g restore on the same node.
- **Integrity checks:** Every restore verifies GPU and host tensor checksums, cross-GPU parameter norms, and NVIDIA Xid counters.
- **Kubelet grace:** All benchmark nodes reported 115 s of non-critical shutdown grace, with no `KubeletShutdownGraceTooShort` warnings.

These definitions apply to all results on this page:

- **Spot capture budget:** On Hibernaut ComputeClass nodes, or manual node pools created with [`deploy/cluster/system-config.yaml`](../deploy/cluster/system-config.yaml), the kubelet shutdown grace is 120 s with 5 s reserved for critical Pods. The effective capture budget is `min(110 s, 115 s - 8 s) = 107 s`, minus the GCE preemption detection lag (metadata polling every 500 ms). CRIU compresses `/dev/shm` with single-threaded `gzip` (about 8 to 21 MB/s), so keep `/dev/shm` dense and below 512 MiB on Spot workloads.
- **Save:** Time from preemption detection to the committed snapshot, including the GPU device-to-host copy (DtoH), the CRIU dump, the remaining upload, and the signed manifest commit.
- **Restore (`lastRestoreDuration`):** `Hibernaut.status.lastRestoreDuration`, also exported as `hibernaut_restore_duration_seconds`. It measures restore time after the replacement container starts: any remaining download, plus local execution (prepare and mount, CRIU restore, CUDA restore, and CuInterpose reload).
- **Local Exec and Cold Est:** The `v0.1.1` baseline tables also report Local Exec, the local part of the restore, and Cold Est, the estimated restore time without LiveTail pre-staging.
- **Streaming:** Host process memory and GPU memory stream directly to and from sharded Cloud Storage chunks. Archive tools are used only during capture, for the writable container layer.

---

## 2. Checkpoint and restore results (v0.1.2)

### 2.1 Results by machine type

The following table lists `v0.1.2` mean save and restore times for each machine type. Means include committed cycles only:

| Machine type (GPUs) | Zone (nodes) | VRAM-Max stored | VRAM-Max save (DtoH) / restore | Real Spot save (107 s margin) / restore | VRAM+RAM-Max stored | VRAM+RAM-Max save / restore |
| :--- | :--- | ---: | :--- | :--- | ---: | :--- |
| g2-standard-96 (8x L4) | europe-west4-a (2) | 169.3 GiB | 27.75 s (10.47 s) / 33.68 s | 26.86 s (+80.1 s) / 38.96 s | 297.3 GiB | 45.81 s / 64.87 s |
| g4-standard-384 (8x RTX PRO 6000) | europe-west4-b (2) | 665.0 GiB | 56.33 s (5.98 s) / 49.48 s | 67.80 s (+39.2 s) / 50.00 s | 1,119.0 GiB | 96.25 s / 90.31 s |
| a2-highgpu-8g (8x A100 40GB) | europe-west4-a (2) | 292.3 GiB | 46.60 s (18.08 s) / 60.85 s | 44.41 s (+62.6 s) / 63.54 s | 528.3 GiB | 76.33 s / 116.24 s |
| a2-megagpu-16g (16x A100 40GB) | us-central1-f (2, same-node restore) | 582.4 GiB | 91.97 s (35.31 s) / 152.45 s | 94.97 s (+12.0 s) / 143.37 s (europe-west4-a, 1 node) | 1,054.4 GiB | 155.21 s / 255.08 s (eviction only) |
| a2-ultragpu-8g (8x A100 80GB, Experimental) | v0.1.1 baseline (Spot unavailable in v0.1.2) | 558.3 GiB (v0.1.1) | v0.1.1 baseline: 80.79 s (37.10 s) / 117.65 s | v0.1.1 baseline: 93.47 s (+13.5 s) / 110.19 s | 1,056.3 GiB (v0.1.1) | v0.1.1 baseline: 142.87 s / 223.40 s (eviction only) |
| a3-highgpu-8g (8x H100) | us-east7-b (2) | 564.7 GiB | 48.05 s (15.09 s) / 58.22 s | 51.90 s (+55.1 s) / 61.58 s | 1,454.8 GiB | 112.47 s / 177.50 s (europe-west4-c; eviction only) |
| a3-megagpu-8g (8x H100 Mega) | europe-west1-c (2) | 562.7 GiB | 50.68 s (15.59 s) / 57.16 s | 47.51 s (+59.5 s) / 61.41 s | 1,454.8 GiB | 113.60 s / 179.03 s (europe-west4-c; eviction only) |
| a3-ultragpu-8g (8x H200) | europe-west1-b (2) | 969.7 GiB | 66.59 s (20.99 s) / 69.85 s | 66.29 s (+40.7 s) / 71.26 s | 2,293.8 GiB | 150.68 s / 215.61 s (eviction only) |
| a4-highgpu-8g (8x B200) | us-east7-b (1) | 1,232.6 GiB | 89.01 s (26.91 s) / 105.58 s | 87.57 s (+19.4 s) / 95.79 s | 3,084.6 GiB | 203.45 s / 301.03 s (eviction only; 1 of 3 cycles committed) |

Notes:

1. "Eviction only" means that the profile exceeds the 107 s Spot budget. It applies only to API and Kueue evictions with `terminationGracePeriodSeconds` of at least 330 (360 on a4-highgpu-8g).
2. 1.42 TiB VRAM+RAM-Max in europe-west4-c: a3-highgpu-8g committed 3 of 3 cycles (mean 112.47 s save / 177.50 s restore, mean upload 14,021 MiB/s; 1 of 3 within 107 s at 106.43 s; an earlier us-east7-b run measured 119.15 s save and 181.64 s restore at 13,281 MiB/s). a3-megagpu-8g committed 3 of 3 cycles, none within 107 s (best 108.88 s, mean 113.60 s / 179.03 s, mean upload 14,012 MiB/s; an earlier europe-west1-c run measured 113.03 s save and 181.31 s restore, with 2 of 3 cycles committed and 1 rolled back to the previous snapshot).
3. a4-highgpu-8g VRAM+RAM-Max (3.01 TiB, 3,084.6 GiB): cycle 1 committed (203.45 s save, 301.03 s restore). Cycles 2 and 3 failed during the CUDA checkpoint step and rolled back cleanly to the cycle 1 snapshot, with 0 checksum errors. Treat this profile as best effort, even for API evictions.
4. Mean upload throughput, VRAM-Max / VRAM+RAM-Max, in MiB/s: g2-standard-96 6,511 / 6,978; g4-standard-384 12,274 / 12,286; a2-highgpu-8g 6,813 / 7,439; a2-megagpu-16g 6,585 / 7,260; a3-highgpu-8g 12,277 / 14,021; a3-megagpu-8g 11,555 / 14,012; a3-ultragpu-8g 15,022 / 16,682; a4-highgpu-8g 14,265 / 16,340.

### 2.2 Release comparison

The following table compares mean save and restore times across releases. Regions and restore methodology differ between releases (see [section 1.2](#12-methodology-and-definitions)), so compare save times, and treat restore differences as indicative only:

| Machine type | Profile | Stored | v0.1.0 save / restore | v0.1.1 save / restore | v0.1.2 save / restore |
| :--- | :--- | ---: | :--- | :--- | :--- |
| g2-standard-96 | VRAM-Max | 169.3 GiB | 27.38 s / 35.95 s | 29.03 s / 36.05 s | 27.75 s / 33.68 s |
| g2-standard-96 | VRAM+RAM-Max | 297.3 GiB | 48.90 s / 64.20 s | 47.40 s / 67.39 s | 45.81 s / 64.87 s |
| g4-standard-384 | VRAM-Max | 665.0 GiB | 67.77 s / 45.87 s | 61.22 s / 71.74 s | 56.33 s / 49.48 s |
| g4-standard-384 | VRAM+RAM-Max | 1,119.0 GiB | 109.57 s / 80.95 s | 98.10 s / 89.91 s | 96.25 s / 90.31 s |
| a2-highgpu-8g | VRAM-Max | 292.3 GiB | 46.29 s / 73.48 s | 60.10 s / 68.85 s | 46.60 s / 60.85 s |
| a2-highgpu-8g | VRAM+RAM-Max | 528.3 GiB | 80.54 s / 121.92 s | 106.17 s / 131.35 s | 76.33 s / 116.24 s |
| a2-megagpu-16g | VRAM-Max | 582.4 GiB | 81.72 s / 143.57 s | 89.98 s / 144.96 s | 91.97 s / 152.45 s |
| a2-megagpu-16g | VRAM+RAM-Max | 1,054.4 GiB | 141.00 s / 222.68 s | 147.05 s / 249.80 s | 155.21 s / 255.08 s |
| a2-ultragpu-8g | VRAM-Max | 558.3 GiB | 75.84 s / 119.17 s | 80.79 s / 117.65 s | Not measured (Spot unavailable; see v0.1.1) |
| a2-ultragpu-8g | VRAM+RAM-Max | 1,056.3 GiB | 137.76 s / 243.58 s | 142.87 s / 223.40 s | Not measured (Spot unavailable; see v0.1.1) |
| a3-highgpu-8g | VRAM-Max | 564.7 GiB | 48.71 s / 57.81 s | 47.01 s / 61.32 s | 48.05 s / 58.22 s |
| a3-highgpu-8g | VRAM+RAM-Max | 1,454.8 GiB | 117.68 s / 181.69 s | 112.14 s / 185.51 s | 112.47 s / 177.50 s |
| a3-megagpu-8g | VRAM-Max | 562.7 GiB | 49.75 s / 58.69 s | 46.30 s / 71.12 s | 50.68 s / 57.16 s |
| a3-megagpu-8g | VRAM+RAM-Max | 1,454.8 GiB | 130.63 s / 179.73 s | 112.95 s / 183.00 s | 113.60 s / 179.03 s |
| a3-ultragpu-8g | VRAM-Max | 969.7 GiB | 62.81 s / 67.70 s | 67.19 s / 91.35 s | 66.59 s / 69.85 s |
| a3-ultragpu-8g | VRAM+RAM-Max | 2,293.8 GiB | 146.75 s / 214.84 s | 149.09 s / 227.07 s | 150.68 s / 215.61 s |
| a4-highgpu-8g | VRAM-Max | 1,232.6 GiB | 80.16 s / 90.23 s | 85.83 s / 94.37 s | 89.01 s / 105.58 s |
| a4-highgpu-8g | VRAM+RAM-Max | 3,084.6 GiB | 196.57 s / 295.06 s | 204.23 s / 299.17 s | 203.45 s / 301.03 s |

### 2.3 LiveTail with a warm spare node

With LiveTail on, a replacement node with spare capacity downloads chunks while the source node is still uploading. The following table compares both modes on a3-megagpu-8g in europe-west1-c with a 562.7 GiB snapshot:

| Mode | Save | Upload | `lastRestoreDuration` | Measured save-to-restore | Chunks pre-staged |
| :--- | :--- | :--- | :--- | :--- | :--- |
| LiveTail off (non-overlapping) | 50.68 s | 11,555 MiB/s | 57.16 s | 58.87 s | 0 GiB |
| LiveTail on, warm spare node | 50.74 s | 11,681 MiB/s | 55.06 s | 53.94 s | 80.0 GiB |

With a warm spare node, LiveTail pre-staged 80.0 GiB and shortened the measured save-to-restore interval by about 5 s.

### 2.4 Regional Standard and Zonal Rapid Storage

The following table compares the same profile on a regional Standard bucket and on a Zonal Rapid bucket in the same zone. Hibernaut used `gcs.protocol: "auto"`, which switched to the XML API for the zonal bucket automatically:

| Machine type | Profile (stored) | Zone | Regional: save / upload / restore | Zonal Rapid: save / upload / restore | Difference (save / restore) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| g2-standard-96 | VRAM-Max (169.3 GiB) | europe-west4-a | 27.75 s / 6,511 MiB/s / 33.68 s | 29.05 s / 6,094 MiB/s / 36.47 s | +1.30 s / +2.79 s |
| a2-highgpu-8g | VRAM-Max (292.3 GiB) | europe-west4-a | 46.60 s / 6,813 MiB/s / 60.85 s | 49.42 s / 6,163 MiB/s / 61.09 s | +2.82 s / +0.24 s |
| a2-megagpu-16g | VRAM-Max (582.3 GiB) | us-central1-f | 91.97 s / 6,585 MiB/s / 152.45 s | 123.29 s / 4,883 MiB/s / 142.63 s (1 of 2 cycles committed) | +31.32 s / -9.82 s |
| a3-megagpu-8g | VRAM-Max (562.7 GiB) | europe-west1-c | 50.68 s / 11,555 MiB/s / 57.16 s | 50.52 s / 11,568 MiB/s / 57.74 s | -0.16 s / +0.58 s |
| a3-megagpu-8g | VRAM plus host memory (790.8 GiB) | europe-west1-c | 63.71 s / 13,213 MiB/s / 89.27 s | 67.86 s / 12,383 MiB/s / 88.51 s | +4.15 s / -0.76 s |
| a3-megagpu-8g | VRAM plus host memory (790.8 GiB), real Spot | europe-west1-c | Not measured | 65.75 s / 12,348 MiB/s / 90.31 s | Not applicable |
| a3-ultragpu-8g | VRAM plus host memory (750.7 GiB) | europe-west1-b | 52.17 s / 14,881 MiB/s / 56.57 s | 51.91 s / 14,946 MiB/s / 54.75 s | -0.26 s / -1.82 s |

Excluding a2-megagpu-16g, Zonal Rapid saves were within -0.26 s to +4.15 s, and restores within -1.82 s to +2.79 s, of regional Standard. On a2-megagpu-16g in us-central1-f, uploads to the zonal bucket were 26% slower (4,883 vs 6,585 MiB/s), and one of two cycles rolled back to the previous snapshot. With the default `maxFallbackSnapshots: 1`, a workload of this size keeps a 582 GiB fallback snapshot while the next one uploads, which approaches the default 1 TiB `rapid_zonal_bytes` quota; see [Size the Zonal Rapid quota](./storage.md#size-the-zonal-rapid-quota).

Zonal Rapid bucket creation failed in europe-west4-b (g4-standard-384) and us-east7-b (a4-highgpu-8g) because the test project had insufficient Rapid quota there, so those machine types have no comparison. All comparison cycles had 0 checksum and 0 Xid errors.

#### Single-run transport comparison (a2-highgpu-2g)

The following single-run measurements compare Zonal Rapid, regional Standard, and S3-compatible storage (in-cluster MinIO) cross-node on a2-highgpu-2g (2x A100 40GB, asia-southeast1-a), with LiveTail on:

| Backend and protocol | Logical / stored size | Chunks (streamed during dump) | Upload throughput | Save (upload tail) | Cross-node warm restore | Notes |
| :--- | :---: | :---: | :---: | :--- | :--- | :--- |
| Zonal Rapid (`gcs.protocol: "auto"`, XML API) | 14.00 GB / 12.97 GB | 292 (222) | 1,825.9 MiB/s | 7.598 s (3.864 s) | 10.479 s (1.56 s CuInterpose load) | Only `roles/storage.objectAdmin` needed (no `storage.buckets.get`); automatic XML switch verified; 0 bit errors. |
| Regional Standard (`gcs.protocol: "auto"`, JSON API) | 14.00 GB / 12.97 GB | 292 (222) | 1,925.8 MiB/s | 7.193 s (2.222 s) | 12.804 s (1.55 s CuInterpose load) | Baseline on the same node pool; 0 bit errors. |
| S3-compatible, in-cluster MinIO (`storage.provider: "s3"`, AWS SigV4) | 9.70 GB / 8.68 GB | 219 (160) | 141.9 MiB/s upload; 624.9 MiB/s pre-staged download | 65.29 s (62.27 s) | 2.822 s after container start (1.21 s CuInterpose load) | Static Kubernetes Secret; 0 Cloud Storage or metadata server calls; endpoint SSRF checks fail closed; 0 bit errors. |

A single MinIO Pod's CPU and ephemeral disk limit the MinIO upload throughput, so do not read the S3 row as an S3 performance result. LiveTail pre-staged the S3 download ahead of the container restore, which explains the short post-start restore.

### 2.5 Operational fault checks

The following checks ran on g2-standard-96 in europe-west4-a before the soak:

| Check | Result |
| :--- | :--- |
| Forced `hibernaut-controller` leader failover | A new leader took over in 16.83 s. A warm restore across the failover saved in 27.77 s and restored in 35.76 s, with 0 errors. |
| `hibernaut-agent` DaemonSet rolling upgrade under a running workload | The rollout finished in 24.9 s without disrupting training (steps 6 to 23 continued, 0 container restarts). The next preemption saved in 27.94 s and restored in 37.64 s, with 0 errors. |

### 2.6 Daemon memory and file descriptors

`v0.1.2` samples daemon memory by process name (`hibernaut-agent` and `hibernaut-controller`). Earlier `v0.1.0` and `v0.1.1` reports quoted 12.6 MiB to 15 MiB of agent RSS. Those samples read host PID 1 (`systemd`) through `hostPID: true` and are withdrawn. The following measurements replace them:

- **Idle agent:** 67 MiB to 144 MiB RSS, with 12 to 46 open file descriptors.
- **Agent during and after large captures:** RSS grows with the transfer buffer pool and stays within the auto-scaled `agent.nodeMemoryBudgetMiB` and `agent.goMemLimitMiB` limits. During multi-TiB benchmark captures, high-water marks reached about 41 GiB to 54 GiB on hosts with at least 1 TiB of memory, and about 11 GiB on g2-standard-96 (377 GiB).
- **Controller:** about 57 MiB to 419 MiB RSS, with a high-water mark of up to 590 MiB.
- **48 h organic soak:** Across 238 15-minute samples on 7 active GPU nodes, `hibernaut-agent` stayed at 68.9 MiB to 3,899.3 MiB RSS (including post-restore spikes that reclaimed cleanly) and 12 to 402 open FDs, and `hibernaut-controller` stayed at 48.9 MiB to 335.9 MiB RSS and 9 to 138 open FDs, with 0 memory or FD leaks.

To size node allocatable memory, plan for these values in addition to your workload. Do not set a memory limit on `hibernaut-agent`; see [`configuration.md`](./configuration.md).

---

## 3. Steady-State Training Throughput Overhead (`CuInterpose` A/B)

Both arms in each A/B test ran sequentially on the **exact same warm GPU node** using a deterministic `8`-layer `4096 x 4096` `Linear + GELU` MLP (`batch=128`, `bfloat16`, `AdamW(lr=1e-4)`, `torch.manual_seed(20261114)`, `25` warmup steps + `500` `torch.cuda.synchronize()`-bounded timed steps):

### 3.1 `g2-standard-8` (`1x NVIDIA L4`)

| Configuration | `LD_PRELOAD` (`libcuinterpose.so`) | Timed Steps (`+ Warmup`) | Wall Time (`s`) | Throughput (`steps/s`) | Mean Step (`ms`) | `p50` Step (`ms`) | `p99` Step (`ms`) | Final Loss |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Baseline (`hibernaut.gke.io/enabled` unset)** | `false` | `500` (`+25`) | `13.2669 s` | **`37.6877`** | `26.5319 ms` | `26.5232 ms` | `26.8578 ms` | `0.414062` |
| **Hibernaut (`hibernaut.gke.io/enabled: "true"`)** | `true` | `500` (`+25`) | `13.2741 s` | **`37.6672`** | `26.5463 ms` | `26.5257 ms` | `26.9566 ms` | `0.414062` |
| **Measured Delta (`Hibernaut vs. Baseline`)** | - | - | `+0.0072 s` | **`-0.0544%`** | **`+0.0543%` (`+0.0144 ms`)** | `+0.0094%` | `+0.3679%` | `0.000000` |

### 3.2 `g4-standard-48` (`1x NVIDIA RTX PRO 6000 Blackwell`)

- **Baseline (`LD_PRELOAD` unset):** **`212.6198 steps/s`** (`4.7028 ms` mean step, `p50 = 4.7015 ms`, `p99 = 4.7237 ms`), `final_loss = 0.414062`
- **Hibernaut (`libcuinterpose.so` preloaded):** **`212.5189 steps/s`** (`4.7050 ms` mean step, `p50 = 4.7057 ms`, `p99 = 4.7320 ms`), `final_loss = 0.414062`
- **Measured Delta:** **`-0.0475%` throughput delta** (`+0.0022 ms` mean step; `-0.0983%` to `-0.1957%` across repeated single-node validation runs, `final_loss = 0.414062`, well within single-run GPU clock and thermal variance).

Because `libcuinterpose.so` intercepts only virtual-memory allocation, mapping, and CUDA Graph capture control-path calls (`cuMem*`, `cudaMalloc*`, `cuGraph*`) via a lock-free `SYS_futex` read gate and never interposes steady-state kernel launches (`cuLaunchKernel`) or tensor compute, compute-bound training loops exhibit no detectable steady-state throughput overhead.

---

## 4. Multi-Day Organic GCE Spot Soak Validation

Organic soaks and extended runs execute real workloads on Spot capacity for 36 hours to 7 days and count every preemption that GCE triggers on its own separately from controlled and simulated preemptions:

1. **48.04 h high-coverage organic soak (`v0.2.2`):** Ran from `2026-12-16T15:43:42Z` to `2026-12-18T15:47:03Z` (48.04 h is the final-poll elapsed time computed at poll start ~`15:46Z`, with the poll header stamped `15:47:03Z`; 0 code edits; reconciled 48 h window ending `2026-12-18T15:43:42Z`, driver finished `15:43:52Z`) across 8 active GKE `1.37.3-gke.1094000` worker clusters (within a 12-worker fleet on the frozen release-candidate digest) plus a MultiKueue manager (`1.36.6-gke.1146000`), with **36 of 36** workloads Ready at exit:
   - **Totals:** **175 of 175** warm restores (**100.0%**; 175 `PreemptionDetected`, 175 `SnapshotSaved`, and 175 `RestoreSucceeded` Events on `Hibernaut` CRs, plus 175 matching parent-workload Events: 26 `Deployment`, 131 `Job`, and 18 `JobSet`; 2 pre-T0 bootstrap captures excluded), plus **4 of 4** planned Deployment `maxSurge: 0` template rollouts (clean fresh starts). **0** cold restarts, **0** `SnapshotSuperseded`, **0** OOM kills, **0** checksum or NaN corruptions, **0** restarts across all 16 controllers and agents, **38** CPU startup taint removals, **0** standby `hibernaut_last_snapshot_age_seconds` issues, and **0** Hibernaut RBAC 403s in Cloud Audit logs.
   - **By trigger:** **17** organic GCE Spot workload captures (from **18** unique GCE preemption events; 1 hit an idle/recreated `c4d` node): **15** `g4-standard-384` (14 same-cluster warm restores in `us-east7`, restore duration 10.556 s to 11.111 s, plus **1** organic cross-continent MultiKueue failover from `us-east7-b` to `europe-north1-b`, restore duration **16.924 s**, 0 overlapping running intervals), **1** `c4d-standard` (`us-east1-b`, from 2 GCE events; 5/5 cumulative), and **1** `c3d-standard` (`us-east1-d`; 2/5 cumulative). **51** DWS Flex-Start `maxRunDuration` captures (51/51 warm-restored, `g2-standard-12`, `us-central1`). **107** controlled captures (107/107 warm-restored: 3 multi-zone `g2-standard-96` FSDP JobSet in `us-east1`, 64 co-packed 8x 1-GPU across 8 waves on `g2-standard-96` in `asia-southeast1`, 26 Deployment `1 -> 0 -> 1` hibernate cycles, 8 plain `PriorityClass` preemptions in `europe-north1`, and 6 `gcs.bucketsByQueue` captures in `europe-north1`).
   - **Multi-zone `gcs.bucketsByZone` lane (caveat 1):** The 8-GPU sharded FSDP `g2-standard-96` JobSet in `us-east1` (2 Zonal Rapid buckets configured) completed 3/3 warm restores (0 cold restarts), but initial placement fell back to `us-east1-c` (regional `localBucket`) because `us-east1-b` and `us-east1-d` lacked `g2-standard-96` Spot capacity at launch. Multi-zone `gcs.bucketsByZone` durability was exercised separately by the 7-day extended multi-zone run below.
   - **Kueue PodGroup / TAS / multi-zone lane (caveat 2):** On `asia-southeast1` (`g2-standard-4`), 0 organic Spot preemptions hit the pool during the 48 h window; all 3 of 3 `Hibernaut` resources stayed Ready.
   - **MultiKueue cross-region failover lane (caveat 3):** The 8-GPU sharded FSDP `g4-standard-384` JobSet across `us-east7`, `europe-north1`, and `us-east5` recorded 1 organic cross-continent failover (`us-east7-b` -> `europe-north1-b`, 16.924 s restore, 0 overlaps) versus a target of 2 or more in-window (2 cumulative across `v0.2.1` and `v0.2.2`; 1 in `v0.2.2` alone).
   - **HA failover and mid-restore agent rollout milestones:** At T+12 h, a forced controller leader failover in `asia-southeast1` completed in **19.105 s** takeover (20.787 s to 2/2 Ready, 0 stale deletes, 9/9 snapshots intact, 13/13 CRs). At T+18 h, a mid-restore agent `SIGTERM` rollout check in `europe-west1-b` (`n2d-highmem-16`, 44 GiB, save 18.681 s) kept the Pod in place on round 1 pre-CRIU (`restoreInterruptions=1`, `restoreAttempts=0`), recreated the Pod on round 2 post-CRIU (`restoreInterruptions=2`, `restoreAttempts=0`), and restored bit-exact on the third successor agent in **28.38 s** (`restoreInterruptions` reset to 0, 0 cold restarts).
   - **Sweep, memory, FDs, webhook latency, and `pprof`:** The orphan sweeper completed **53,020** full passes with **5** transient fail-closed HTTP timeout skips (3 in `us-east7`, 1 in `us-east5`, 1 in `europe-west2`: 2 reading `WorkloadState`, 2 listing a peer bucket, and 1 listing an owned bucket). At T+48 h, leader controller RSS was **87.38 to 132.23 MiB** (FDs 21 to 38, reconcile p99 max **0.4337 s**) and standby RSS was **48.88 to 60.58 MiB** (FDs 9 to 10). Seven transient FD bursts occurred right after large GC delete batches (6 in `asia-southeast1` after 8x 1-GPU waves, 1 in `us-east1` after a 126 GiB delete batch; peak 111 to 121 FDs, all settling to 33 to 36 FDs with 0 `CLOSE_WAIT`). Low-N webhook p99 watch notes (all 0 errors): `europe-north1` standby 2.185 s (20/21 <= 0.5 s, mean 0.192 s, 1 call in 1.0 to 2.5 s), `asia-southeast1` standby 1.465 s (68/69 <= 0.5 s, mean 0.096 s, 1 call in 1.0 to 2.5 s during a Deployment `templateHash` rollout), and `asia-southeast1` leader 1.96 s (105/108 <= 0.5 s, mean 0.108 s, 3 calls in 1.0 to 2.5 s); the other 6 standbys were <= 0.4925 s and the other 7 leaders were <= 0.4975 s. Loopback agent `pprof` (`127.0.0.1:18443` HTTP 200; `:2113` HTTP 404) stayed flat or declined from T0 to T+48 h: `us-east1` T0 300.52 MB / 305 goroutines / 143 FDs (89.78% `bufio`), T+6 h 288.38 MB / 301 goroutines (92.64%), T+24 h 1,671.61 MB / 308 goroutines / 143 FDs (sampled immediately after a 126 GiB restore; settled to 293.57 MiB RSS / 127 FDs by T+26 h), T+48 h 284.25 MB / 301 goroutines / 142 FDs / 307.02 MiB RSS (92.54%); `asia-southeast1` T0 289.07 MB / 306 goroutines / 144 FDs (88.02%), T+6 h 290.78 MB / 302 goroutines (92.05%), T+24 h 286.79 MB / 111 goroutines (91.94%), T+48 h 275.79 MB / 80 goroutines / 142 FDs / 275.97 MiB RSS (90.34%).

2. **7-day extended multi-zone `gcs.bucketsByZone` run (`v0.2.2`):** Ran from `2026-12-16T13:29:04Z` to `2026-12-23T13:31:51Z` (**168.05 h** / 168.0466 h, 0 code edits; last hop `13:13:36Z`, torn down `13:42:45Z`) on the frozen `v0.2.2` digest across 2 clusters sharing `gcs.bucket` (`us-west4` [`us-west4-a`, `us-west4-b`] and `us-south1` [`us-south1-a`]) plus the MultiKueue manager, using 3 `n2d-standard-8` Spot nodes, dedicated per-zone Cloud Storage buckets, and 64 MiB SHA-256-verified payloads per workload (`fallback-policy: Fail`):
   - **Hops and integrity:** **455 of 455** hops passed: **152** intra-cluster (76 `us-west4-a -> us-west4-b`, 76 `us-west4-b -> us-west4-a`; min 46.8 s, median 48.4 s, mean 48.73 s, max 56.2 s) and **303** MultiKueue (76 `us-south1-a -> us-west4-a`, 76 `us-west4-a -> us-south1-a`, 76 `us-south1-a -> us-west4-b`, 75 `us-west4-b -> us-south1-a`; min 68.2 s, median 70.9 s, mean 71.75 s, max 88.2 s), split as **250/250** pre-repin (84 intra-cluster + 166 MultiKueue) and **205/205** post-repin (68 intra-cluster + 137 MultiKueue). **0** failed hops, **0** Hibernaut cold restarts (see the 2026-12-20 incident bullet below for the manual step-0 recreation of both workloads), **0** peer deletes (303/303 source snapshots preserved after MultiKueue restore), **0** peer sweeps, **0** writable-set violations, **3 of 3** sentinels intact, **0** restarts across all 4 controllers and 3 CPU agents, and **0** RBAC 403s (final post-reset heartbeats, covering ~74.5 h since the 2026-12-20 reset: intra-cluster step 267,900, MultiKueue step 264,900).
   - **Orphan sweep:** **20,173** full orphan-sweep cycles (70,599 owned bucket-passes): `us-west4` completed 10,080 full cycles (4 owned buckets = 40,320 bucket-passes, 10,088 `ref_scan` runs across 15 allowed buckets, and **8** transient fail-closed peer-bucket Cloud Storage timeout skips); `us-south1` completed 10,093 full cycles (3 owned buckets = 30,279 bucket-passes, 10,093 `ref_scan` runs, **0** errors).
   - **2026-12-20 floating-tag incident (harness repin):** At `2026-12-20T07:30:41Z` (`PreemptionDetected` `07:30:07Z`), after 250/250 clean hops, an organic `us-south1-a` Spot preemption captured cleanly, and the replacement Pod pulled a drifted floating `python:3.11-slim` image (`sha256:d53230baf...` vs. `sha256:70328419...`), which the image-digest guard refused as designed. Because the test used `fallback-policy: Fail`, a short `hibernaut.gke.io/stockout-evict-after: "15s"`, and peer `us-west4` quota `0`, the MultiKueue workload bounced across MultiKueue eviction cycles for ~3.4 h (0 Hibernaut cold restarts, 3/3 sentinels intact). Cadence is measured only in the 2 retained Kubernetes event slices: 16 `StockoutSuspended` events from `07:30:27Z` to `07:49:02Z` (mean gap 74.3 s) and 15 in `10:36:33Z` to `10:54:48Z` (sampled gap 72 s), with `07:50Z` to `10:36Z` unretained; the driver log recorded 113 `intra=True mk=False` polls (`07:48:51Z` to `10:55:11Z`), 9 pod-change records (`07:54:45Z` to `10:54:43Z`), and 7 `Hop #251 skipped` entries (`08:35:08Z` to `10:37:52Z`). The driver stopped on `SIGTERM` at `10:55:54Z`; the stale `c044` snapshot and `WorkloadState` were cleared, and **both** test workloads were deleted and re-created from step 0 on the pinned image digest (MultiKueue Hop #249 step 318,498 -> Hop #251 step 68; intra-cluster Hop #250 step 323,576 -> Hop #253 step 2,693, though the intra-cluster workload stayed `Running` throughout prior to repin) with 0 code or Helm changes. The driver restarted at `2026-12-20T11:00:06Z`, and 205/205 clean hops followed. See [Tune stockout behavior](./multikueue.md#tune-stockout-behavior) for the resulting `@sha256:...` and `>= 5m` guidance.

3. **Extended CPU-only organic Spot follow-on run (`v0.2.2`):** Ran from `2026-12-18T21:43:13Z` to `2026-12-23T13:32Z` on the frozen `v0.2.2` digest (0 GPUs, 0 code or Helm edits, 0 RBAC 403s, 145.4 MiB snapshots; test image repinned to a fixed digest at `2026-12-19T13:39:15Z`):
   - **Deployment `replicas = 1`:** **2 of 2** organic Spot warm restores (**3/3** cumulative with `v0.2.1`, 0 cold restarts) on `n2-standard-4` (Intel Ice Lake): `europe-west2-b` (1.227 s save / 1.238 s restore, pre-pin) and `europe-west2-a` (1.327 s save / 1.311 s restore, post-pin). Combined with 26/26 controlled `1 -> 0 -> 1` cycles and 4/4 `maxSurge: 0` rollouts in the 48.04 h soak, single-replica `Deployment` hibernate graduated to **Supported**.
   - **CPU `n2` (`n2-standard-4`):** **4 of 4** organic Spot warm restores (**5/5** cumulative with `v0.2.1`, 0 cold restarts) across 3 regions (`europe-north1-a` 2x, `asia-southeast1-a` 1x, `europe-west2-a` 1x; save 1.344 s to 1.57 s, restore 1.077 s to 2.536 s). The 2 Deployment organic restores on `n2-standard-4` above were tracked in a separate lane and are not double-counted.
   - **CPU `c4` (`c4-standard-4`):** **8 of 8** organic Spot warm restores across 2 regions (`us-central1-a` 4x: save 1.465 s to 2.195 s, restore 0.823 s to 1.369 s; `us-east1-c` 4x: save 1.098 s to 2.107 s, restore 1.106 s to 1.327 s; overall save 1.098 s to 2.195 s, restore 0.823 s to 1.369 s), 8/8 GCE preemptions matched, 0 cold restarts.
   - **CPU `c3d` (`c3d-standard-4`):** **0** post-pin organic Spot preemptions occurred (3 more needed for the 5/5 bar; 4/4 Ready through step 172,380, 0 cold restarts, 0 corruptions; remains **2/5** cumulative), plus **1** explained pre-pin `ColdRestartFallback` in `us-east1` (preempted `2026-12-19T11:00:14Z`, `ColdRestartFallback` `2026-12-19T11:04:41Z`; saved 145.4 MiB in 1.519 s; floating `python:3.11-slim` drifted from `sha256:9d7e0f964ba1...` to `sha256:179b34bd0da8...` and was refused after 2 attempts as designed; 0 unexplained cold restarts).
   - **Cumulative x86_64 CPU-only status in `v0.2.2`** (graduation bar: envelope benchmark pass plus >= 5 organic GCE Spot workload warm restores with 0 unexplained cold restarts):

     | CPU family | Envelope / smoke | `v0.2.1` organic | `v0.2.2` organic | Cumulative organic | Cold restarts (unexplained) | `v0.2.2` status |
     | :--- | :---: | :---: | :---: | :---: | :---: | :--- |
     | `n2d` | 25/25 (`v0.2.1`) | 9/9 | - | 9/9 | 0 (0) | **Supported** (since `v0.2.1`) |
     | `n4` | 31/31 (`v0.2.1`) | 7/7 | - | 7/7 | 0 (0) | **Supported** (since `v0.2.1`) |
     | `c4d` | 31/31 (`v0.2.1`) | 4/4 | 1/1 (48 h soak) | 5/5 | 0 (0) | **Supported** (graduated `v0.2.2`) |
     | `n2` | 31/31 (`v0.2.1`) | 1/1 | 4/4 (follow-on) | 5/5 | 0 (0) | **Supported** (graduated `v0.2.2`) |
     | `c4` | 25/25 (`v0.2.1`) | 0/0 | 8/8 (follow-on) | 8/8 | 0 (0) | **Supported** (graduated `v0.2.2`) |
     | `c3d` | 25/25 (`v0.2.1`) | 1/1 | 1/1 (48 h soak); 0 post-pin occurred (3 more needed) | 2 warm (2/5 bar) | 1 explained pre-pin (0) | Experimental (< 5 organic) |
     | `c3` | 25/25 (`v0.2.1`) | Not soaked | Not soaked | 0 (0/5 bar) | 0 (0) | Experimental (benchmarked only) |
     | `e2` | 18/18 (`v0.2.1`) | Not soaked | Not soaked | 0 (0/5 bar) | 0 (0) | Experimental (128 GiB VM ceiling) |
     | `n4d` | 1/1 smoke (pre-freeze) | - | Not soaked | 0 (0/5 bar) | 0 (0) | Experimental (new in `v0.2.2`) |
     | `c2d` | 1/1 smoke (pre-freeze) | - | Not soaked | 0 (0/5 bar) | 0 (0) | Experimental (new in `v0.2.2`) |
     | `t2d` | 1/1 smoke (pre-freeze) | - | Not soaked | 0 (0/5 bar) | 0 (0) | Experimental (new in `v0.2.2`) |

4. **36.10 h high-coverage organic soak (`v0.2.1`):** 7 concurrent workload scenarios ran from `2026-12-13T08:25:03Z` to `2026-12-14T20:30:59Z` (0 code edits) across 8 active GKE `1.37.3-gke.1094000` worker clusters (within a 12-worker fleet rolled out to the frozen release-candidate digest) plus a MultiKueue manager (`1.36.6-gke.1146000`):
   - **Totals:** **164 captures** in window: **160 of 160** rescheduled workloads warm-restored (**100.0%**), **4** stayed cleanly `Suspended` awaiting `us-central1` L4 Spot capacity, **0** cold restarts (0 explained, 0 unexplained), **0** anomaly events (0 `SnapshotSuperseded`, 0 `SnapshotFailed`, 0 `RestoreFailed`), and **0** NaN or checksum corruptions (plus 1 planned Deployment template rollout producing a clean fresh start with old snapshot cleanup to 0 objects in 15 s).
   - **By trigger:** **32** organic GCE Spot workload captures (from **34** unique GCE `compute.instances.preempted` events; 2 hit idle nodes: 1 recreated `n2d` VM and 1 idle `us-central1-a` L4 VM), **38** DWS Flex-Start `maxRunDuration` captures (38/38 warm-restored, `g2-standard-4`, `maxRunDuration: 3600 s`, `nodeRecycling: 600 s`, `us-central1`, 35.689 h net), and **94** controlled captures (94/94 warm-restored: 3 multi-zone migration nudges, 64 co-packed 8x 1-GPU captures across 8 waves [14.27 s to 19.08 s save, 0 OOM kills, `asia-southeast1`], 6 CPU bait-zone moves [3 `n2` + 3 `c3d`], **15** Deployment hibernate `1 -> 0 -> 1` cycles [13.69 s to 17.04 s save, 3.16 s to 5.10 s restore, plus 1/1 organic Spot warm restore and 1 rollout, `europe-west2`], and **6** plain kube-scheduler `PriorityClass` preemptions [Kueue disabled, 2.41 s to 2.57 s save, 3.82 s to 4.23 s restore, `europe-north1`]). Combined with the 6/6 standalone Kueue-disabled `PriorityClass` check (3x 1-GPU `g4-standard-48` and 3x 8-GPU `g4-standard-384`), plain `PriorityClass` graduated to **Supported**.
   - **MultiKueue cross-region failover (caveat 1):** The 8-GPU sharded FSDP `g4-standard-384` JobSet (7.516B params across `us-east5`, `us-west4`, and `us-south1`, 36.115 h net) completed **1** organic cross-region warm failover (`us-east5` -> `us-west4-b`, 483,103.6 MiB saved in 46.76 s at 10,383.9 MiB/s, downloaded in 67.06 s at 7,202.4 MiB/s, restored in 70.65 s, 0 overlapping running intervals, 0 peer deletes). The target was 2 or more organic failovers; only 1 organic Spot preemption hit this lane over 36.10 h, and no synthetic failover was fabricated.
   - **Multi-zone `gcs.bucketsByZone` lane (caveat 2):** The 8-GPU sharded FSDP `g2-standard-96` JobSet (1.745B params, `us-east1`, 35.974 h net) completed 3/3 warm restores (26.05 s to 34.63 s save, 33.57 s to 35.21 s restore) with 0 peer deletes. It remained on `us-east1-c` (regional `localBucket` fallback) because neither Zonal Rapid bait zone (`us-east1-b`, `us-east1-d`) had `g2-standard-96` Spot capacity during the T+4 h and T+6 h migration attempts. Zone-local Rapid writes, cross-zone restores, writable override locking, and `RetiredBucketDrained` were verified in the dedicated multi-zone routing check in `asia-southeast1`.
   - **Kueue PodGroup / TAS / native LWS lane (caveat 3):** On `us-central1` (`g2-standard-4`), 4 workloads (PodGroup, TAS `Never`, TAS `OnFailure`, and native `LeaderWorkerSet` `size: 1`) recorded 8 organic Spot captures (4 warm-restored: 2 TAS `Never` + 2 PodGroup; 4 cleanly `Suspended` awaiting refill: 1 each, including the 1 organic Spot capture of native `LeaderWorkerSet` `size: 1`; 0 cold restarts). L4 Spot capacity across the lane's allowed zones (`us-central1-a`, `-b`, `-c`) remained constrained for most of hours 4 to 36.
   - **HA failover, sweep, memory, and RBAC:** A forced controller leader failover at hour 12 (`us-east1`) completed in **22.9 s** with 0 stale deletes (2,852 snapshot objects preserved). The decoupled orphan sweeper completed **37,916** full passes (34,944 on current leaders + 2,972 pre-failover) with **4** transient 20 s peer-bucket timeouts (3 in `europe-west2`, 1 in `us-west4`); all 4 failed closed with **0** deletions (0 cross-bucket deletes). Loopback agent `pprof` profiles (`127.0.0.1:18443` HTTP 200; `:2113/debug/pprof/` HTTP 404) captured at T0, T+6 h, T+24 h, and T+36 h were flat (`> 91%` pooled HTTP `bufio` buffers from T+6 h onward: `us-east1` 268.01 / 281.60 / 282.44 / 280.79 MB and 306 / 300 / 303 / 300 goroutines; `asia-southeast1` 303.12 / 283.18 / 289.46 / 282.02 MB and 305 / 302 / 303 / 302 goroutines). At T+36 h, leader controller RSS was **84.14 to 136.92 MiB** (hours 12 to 36 max **140.09 MiB** in `us-west4`; standby 55.1 to 60.1 MiB), open FDs stayed **<= 39** (standby 9 to 10), reconcile p99 was 0.025 s to 0.283 s, with **0** controller or agent restarts, **64** CPU startup taint removals (0 `CreateContainerError`), and **0** Hibernaut service account Kubernetes API RBAC 403s in Cloud Audit logs.
   - **CPU-only per-family soak & graduation (18 workloads across `us-central1`, `us-west4`, `europe-west2`; graduation bar: benchmark pass plus >= 5 organic GCE Spot workload warm restores at 100%):**

     | CPU family | Benchmark cycles | Organic GCE Spot events | Organic workload warm restores | Controlled bait moves | Cold restarts | `v0.2.1` status |
     | :--- | :---: | :---: | :---: | :---: | :---: | :--- |
     | `n2d` | 25/25 | 10 (incl. 1 idle VM) | 9/9 | 0 | 0 | **Supported** |
     | `n4` | 31/31 | 7 | 7/7 | 0 | 0 | **Supported** |
     | `c4d` | 31/31 | 4 | 4/4 | 0 | 0 | Experimental (1 shy of 5-event bar) |
     | `n2` | 31/31 | 1 | 1/1 | 3 | 0 | Experimental (< 5 organic) |
     | `c3d` | 25/25 | 1 | 1/1 | 3 | 0 | Experimental (< 5 organic) |
     | `c4` | 25/25 | 0 | 0/0 | 0 | 0 | Experimental (0 organic events) |
     | `c3` | 25/25 | Not soaked | Not soaked | 0 | 0 | Experimental (benchmarked only) |
     | `e2` | 18/18 | Not soaked | Not soaked | 0 | 0 | Experimental (128 GiB VM ceiling; benchmarked only) |

5. **36.13 h multi-workload Spot soak (`v0.2.0`):** 7 concurrent workload scenarios ran on 9 GKE 1.37 clusters in 9 regions plus a MultiKueue manager: 8-GPU FSDP training as a JobSet (g4-standard-384, Zonal Rapid Storage) and as a PyTorchJob with `mp.spawn` (a3-megagpu-8g); eight 1-GPU Indexed Job and JobSet Pods co-packed on g2-standard-96 and g2-standard-48 nodes; Kueue Topology Aware Scheduling with `restartPolicy: Never` and `OnFailure`, a Kueue PodGroup, and a CUDA workload that exits right after each restore (g4-standard-384 and a2-highgpu-2g); MultiKueue cross-region failover (g2-standard-96 and g4-standard-192); and Experimental CPU-only workloads (n4, n2d, and e2).
   - The soak recorded 118 real preemptions: 43 organic GCE Spot preemptions across 15 Spot VMs, 8 Kueue evictions of sibling Pods that followed organic Spot preemptions, 62 controlled Kueue priority, manual-trigger, and MultiKueue preemptions, 4 GCE `simulate-maintenance-event` preemptions, and 1 GKE node-upgrade eviction.
   - 114 preemptions warm-restored with 0 checksum or NaN errors and 0 `SnapshotSuperseded` events, including 78 of 78 on the co-packed 1-GPU Pods, 29 of 29 on the Topology Aware Scheduling, PodGroup, and exit-after-restore workloads, and 2 of 2 cross-region MultiKueue warm failovers (158.5 GiB across the US in 53.33 s and 135.0 GiB within Europe in 30.48 s, with 0 overlapping running Pods). A 616.4 GiB cross-zone restore from Zonal Rapid Storage took 39.98 s.
   - The other 4 preemptions cold-restarted as designed: in 3, the replacement node ran a different kernel or NVIDIA driver version after a GKE auto-upgrade, so the compatibility check refused the warm restore; in 1, the Zonal Rapid bucket reached its `rapid_zonal_bytes` quota, so Hibernaut stopped the upload and removed the partial snapshot in 576 ms. One more cold restart followed a `SIGBUS` in one rank of an 8-GPU workload, 6.8 h after its last warm restore, while GKE reinstalled the NVIDIA driver on that node during a control-plane upgrade. The timing points to the driver reinstall, but the cause was not conclusively proven; because that test cluster ran with `maxFallbackSnapshots: 0`, no previous snapshot was left to restore.
   - A forced controller leader failover completed in 18.13 s without disrupting a running 8x H100 workload. From hour 12 to hour 36, the highest controller RSS at each check stayed between 99.6 MiB and 120.7 MiB, with at most 28 open FDs, 0 controller or agent restarts, and 0 Kubernetes API authorization failures for Hibernaut service accounts.
6. **48.22 h high-churn organic Spot soak (`v0.1.2`):** 8 sharded multi-GPU FSDP Gemma 2 workloads (2B, 9B, and 27B) ran across 5 GPU SKUs (a3-megagpu-8g, a3-highgpu-8g, g4-standard-384, g4-standard-192, g2-standard-48, and a2-highgpu-8g) on GKE 1.37 Spot clusters. 7 workloads ran through T=48 h (278,280 training steps); 1 Kueue PodGroup workload (4x RTX PRO 6000) was parked at Hour 19 after isolating a webhook-ordering `kueue.x-k8s.io/role-hash` mismatch that is fixed in `v0.1.2` via the default `z-hibernaut-webhook` name (live-verified on Kueue `v0.19.10`).
   - GCE triggered 20 organic Spot preemptions, with 19 warm restores, 0 `SnapshotSuperseded` events, 0 NaN or checksum errors after restore, and flat daemon RSS and FDs across 238 15-minute samples.
   - On 8x RTX PRO 6000 (g4-standard-384, Gemma 2 27B JobSet using GCS Zonal Rapid Storage XML with `roles/storage.objectAdmin` only), 10 organic preemptions completed 10 of 10 warm restores (peak 16,865 MiB/s, 53.97 s to 58.62 s restores), including 2 mid-restore organic preemptions with 0 cold restarts and clean N-1 rollback when a 651.8 GiB fallback snapshot plus new upload hit the default 1 TiB `rapid_zonal_bytes` quota.
   - On 8x H100 (a3-highgpu-8g, Gemma 2 27B single-cluster Kueue Job), 2 of 2 organic preemptions warm-restored (612.7 GiB to 620.8 GiB, peak 12,487 MiB/s), including recovery after a 2.2 h regional Spot stockout.
   - On 4x L4 (g2-standard-48, Gemma 2 2B), a custom CRD workload (`hibernaut.gke.io/workload-key` with `max-fallback-snapshots: "0"`) warm-restored in 10.34 s and kept 0 leftover GCS objects for 44 h; a MultiKueue workload completed a 3-cluster trans-continental round-trip (us-west4 to europe-west2 to us-east1) with 0 cold restarts and 77.1 GiB of cross-region GC.
   - On 4x RTX PRO 6000 (g4-standard-192, Gemma 2 9B MultiKueue), 4 organic preemptions completed 2 cross-continent warm failovers (including recovering a 4.66 h-old 228.7 GiB snapshot across the Atlantic in 71.97 s) and 3 root-caused cold restarts: 1 from multi-rank quiesce cleanup timeout at Hour 4, and 2 when a dying physical GCE GPU raised hardware `Xid 79` twice on us-east5 before GKE cordoned the host (`v0.2.0` addresses both with parallel multi-rank quiesce cleanup and hard node avoidance after host GPU faults).
   - Direct Job (a3-megagpu-8g, 124,770 steps) and PyTorchJob `mp.spawn` (a2-highgpu-8g, 50,540 steps) ran continuously for 48 h with 0 organic preemptions.
7. **48.11 h high-churn multi-GPU FSDP soak (`v0.1.1`):** 8 sharded multi-GPU FSDP Gemma 2 workloads (2B, 9B, and 27B) ran on 52 Spot GPUs across 7 machine types and 6 accelerator families (a3-megagpu-8g, a3-highgpu-8g, a3-ultragpu-8g on COS, g4-standard-384, g4-standard-192 with 4x RTX PRO 6000, a2-highgpu-8g, and g2-standard-48 with 4x L4), in high-churn Spot zones.
   - GCE triggered 19 organic Spot preemptions. All 19 checkpoints committed. All 16 homogeneous multi-GPU restores were warm; 2 saves happened at the 48 h cutoff, and 1 cross-region move cold-restarted because the source and target nodes ran different GKE node patch versions. There were 0 unexpected cold restarts, 0 NaN or checksum errors after restore, and 0 daemon restarts.
   - On 8x A100 40GB (a2-highgpu-8g, Gemma 2 9B, about 304.7 GiB snapshots), 9 preemptions saved in 72.68 s to 95.49 s, and 8 warm restores completed locally in 21.71 s to 23.21 s, covering 2.44 TiB of cumulative restored state.
   - On 8x RTX PRO 6000 (g4-standard-384, Gemma 2 27B, 651.7 GiB) and 4x RTX PRO 6000 (g4-standard-192, Gemma 2 9B, 228.6 GiB) JobSets, preemptions saved in 56.80 s and 26.13 s and warm-restored in 56.53 s and 16.92 s.
   - On 4x L4 (g2-standard-48, Gemma 2 2B, 71.1 GiB to 94.1 GiB), a PyTorchJob using `mp.spawn` without `LOCAL_WORLD_SIZE` saved 8 preemptions in 27.11 s to 45.16 s. It completed 4 in-region warm restores in 9.33 s to 10.45 s, including one after a 15 h zonal Spot stockout, and 2 MultiKueue warm restores, including a cross-Pacific move from asia-southeast1-c to us-east7-b that restored locally in 14.68 s.
   - Earlier on the same MultiKueue workload, a move from us-west4-c to asia-southeast1-b reached nodes on a different GKE node patch version (kernel 6.8.0-1062-gke with driver 580.65.06, versus kernel 6.8.0-1066-gke with driver 580.178.04). The compatibility preflight refused the warm restore in 5.635 s without downloading any snapshot data, and the workload cold-restarted as configured. Later moves between aligned node versions restored warm.
8. **48.02 h Gemma 2 soak (`v0.1.0`):** 6 8-GPU workloads ran across direct Job (a3-megagpu-8g), JobSet (g4-standard-384), PyTorchJob (a2-ultragpu-8g), single-cluster Kueue (a3-megagpu-8g), and MultiKueue (g2-standard-96 and a3-ultragpu-8g). Five ran on Spot hosts; a2-ultragpu-8g Spot capacity was unavailable, and the MultiKueue workloads failed over across initial regional stockouts and ran for more than 46 h. The soak recorded 0 false triggers and 1 organic 8-GPU preemption on g4-standard-384, which saved 774.9 GiB of compressed state in 49.408 s and restored across zones, from us-east1-d to us-east1-b, in 64.780 s, with 0 NaN or Inf errors.

For daemon memory measured during these soaks, see [section 2.6](#26-daemon-memory-and-file-descriptors).

---

## 5. Streaming Architecture & Wire Compression Reference

### 5.1 Metadata-Only CRIU Page-Server (`PE_DIRECT_PROC_VM`) vs. Single-Socket CRIU

Allocating `72.00 GiB` per GPU (`576.00 GiB` total tensor VRAM across `8x H100 80GB` on `a3-megagpu-8g`, `90%` of physical HBM3) plus `23.37 GiB` of CPU RAM produces a `619.22 GiB` checkpoint image. Standard single-socket CRIU `page-server` serializes memory over one loopback TCP pipe (`275.45 s` total, exceeding GCE's `120 s` Spot preemption window). With **`PE_DIRECT_PROC_VM`**, patched CRIU emits compact 32-byte `(real_pid, vaddr, nr_pages)` descriptors while parallel Go `process_vm_readv` workers read target RAM directly into sharded GCS upload buffers:

| Metric (`a3-megagpu-8g` `8x H100 80GB`) | Single-Socket CRIU Parasite Pipe | **`PE_DIRECT_PROC_VM` (Metadata-Only CRIU + Parallel Go `process_vm_readv`)** |
| :--- | :---: | :---: |
| **Total Snapshot Size (`VRAM` + `CPU RAM`)** | `619.22 GiB` (`576.00 GiB` + `23.37 GiB`) | **`619.22 GiB` (`576.00 GiB` + `23.37 GiB`)** |
| **CRIU + Parallel GCS Stream Phase** | `244.48 s` (`2.53 GiB/s`) | **`65.11 s` (`9.51 GiB/s`, `3.75x` faster)** |
| **Post-Dump GCS Tail (`Finish`)** | `607 ms` | **`474 ms`** |
| **Total Evacuation Time** | `275.45 s` (exceeds `120 s` Spot window) | **`94.83 s` (`2.90x` faster; further reduced to `44.05-46.30 s` in `v0.1.1`)** |

### 5.2 Zero-Chunk Elision, Adaptive `zstd` Compression & Ephemeral Spillover

- **Zero-Chunk Elision & Adaptive `zstd`:** `gcsstore` elides all-zero memory chunks (`0` wire bytes) and applies adaptive `zstd` compression to compressible host-RAM pages while passing incompressible high-entropy fp16/bf16 GPU tensor chunks straight through without wasted CPU cycles. On CPU-RAM-heavy DataLoader workloads (`~176 GiB` CPU heap + `84.6 GiB` GPU VRAM on `g4-standard-384`), zero-elision and `zstd` reduce GCS wire bytes by **`51.7% - 54.7%`** (`287.6 GiB -> 132.7 GiB` and `62.3 GiB -> 30.1 GiB`) with `0` checksum errors.
- **`2 MiB` PMD Hugepage Staging & Disk Spillover:** Mounting `/checkpoints` `tmpfs` with `huge=always` (`agent.tmpfsHugepages: true`) backs `99.98% - 99.99%` of staged pages with `2 MiB` PMD hugepages for multi-GiB/s `process_vm_readv` and `mmap`/`pread64` throughput, while `agent.ephemeralStaging.enabled: true` spills excess chunks onto `/ephemeral-staging` automatically when `/checkpoints` `tmpfs` is constrained.

---

<a id="2-9-sku-checkpoint--restore-benchmarks-v011"></a>

## 6. Previous release baseline (v0.1.1)

These results were measured with v0.1.1 in different regions, including asia-southeast1 and europe-north1, with LiveTail overlapping capture and restore on 2-node pools (see [section 1.2](#12-methodology-and-definitions)). They remain the reference for a2-ultragpu-8g and for the detailed sub-phase breakdown.

### 6.1 Multi-hop warm cycles and v0.1.0 comparison (18 profiles, 54 warm cycles)

| # | SKU (GPUs, Pool) | Profile | Stored (GiB) | v0.1.0 Save (DtoH) / Restore | v0.1.1 Save (DtoH, 3/3 within 107 s, Spot margin) / Post-Start Restore (Local Exec \| Cold Est) | DtoH Speedup (v0.1.1 vs v0.1.0) | Upload (MiB/s) |
| :- | :--- | :--- | :---: | :--- | :--- | :-: | :---: |
| 1 | g2-standard-96 (8x L4, 1n) | VRAM-Max | 169.31 | 27.38 s (15.72 s) / 35.95 s | 29.03 s (9.93 s, 3/3, +78.0 s) / 36.05 s (10.81 s \| 36.05 s) | 1.58x | 6,292 |
| 2 | g2-standard-96 (8x L4, 1n) | VRAM+RAM-Max | 297.31 | 48.90 s (16.05 s) / 64.20 s | 47.40 s (10.18 s, 3/3, +59.6 s) / 67.39 s (21.22 s \| 67.39 s) | 1.58x | 6,737 |
| 3 | g4-standard-384 (8x RTX PRO 6000, 2n) | VRAM-Max | 665.00 | 67.77 s (14.41 s) / 45.87 s | 61.22 s (5.92 s, 3/3, +45.8 s) / 71.74 s (9.73 s \| 82.38 s) | 2.43x | 11,221 |
| 4 | g4-standard-384 (8x RTX PRO 6000, 2n) | VRAM+RAM-Max | 1,119.00 | 109.57 s (14.67 s) / 80.95 s | 98.10 s (5.95 s, 3/3, +8.9 s) / 89.91 s (21.93 s \| 100.88 s) | 2.46x | 12,123 |
| 5 | a2-highgpu-8g (8x A100 40GB, 2n) | VRAM-Max | 292.27 | 46.29 s (31.70 s) / 73.48 s | 60.10 s (16.16 s, 3/3, +46.9 s) / 68.85 s (17.54 s \| 79.01 s) | 1.96x | 5,229 |
| 6 | a2-highgpu-8g (8x A100 40GB, 2n) | VRAM+RAM-Max | 528.27 | 80.54 s (31.15 s) / 121.92 s | 106.17 s (15.60 s, 3/3, +0.8 s) / 131.35 s (35.75 s \| 149.98 s) | 2.00x | 5,274 |
| 7 | a2-megagpu-16g (16x A100 40GB, 2n) | VRAM-Max | 582.36 | 81.72 s (47.60 s) / 143.57 s | 89.98 s (34.90 s, 3/3, +17.0 s) / 144.96 s (43.61 s \| 164.16 s) | 1.36x | 6,734 |
| 8 | a2-megagpu-16g (16x A100 40GB, 1n) | VRAM+RAM-Max | 1,054.37 | 141.00 s (50.07 s) / 222.68 s | 147.05 s (36.30 s, eviction-only) / 249.80 s (64.78 s \| 249.80 s) | 1.38x | 7,693 |
| 9 | a2-ultragpu-8g (8x A100 80GB, 1n, *Experimental*) | VRAM-Max | 558.31 | 75.84 s (62.64 s) / 119.17 s | 80.79 s (37.10 s, 3/3, +26.2 s) / 117.65 s (22.24 s \| 117.65 s) | 1.69x | 7,152 |
| 10 | a2-ultragpu-8g (8x A100 80GB, 1n, *Experimental*) | VRAM+RAM-Max | 1,056.32 | 137.76 s (64.47 s) / 243.58 s | 142.87 s (35.10 s, eviction-only) / 223.40 s (63.83 s \| 223.40 s) | 1.84x | 7,967 |
| 11 | a3-highgpu-8g (8x H100 80GB, 2n) | VRAM-Max | 564.74 | 48.71 s (41.68 s) / 57.81 s | 47.01 s (15.78 s, 3/3, +60.0 s) / 61.32 s (17.32 s \| 70.02 s) | 2.64x | 12,623 |
| 12 | a3-highgpu-8g (8x H100 80GB, 2n) | VRAM+RAM-Max | 1,454.76 | 117.68 s (39.21 s) / 181.69 s | 112.14 s (15.72 s, upload-bound) / 185.51 s (73.20 s \| 207.15 s) | 2.49x | 14,289 |
| 13 | a3-megagpu-8g (8x H100 Mega 80GB, 2n) | VRAM-Max | 562.74 | 49.75 s (37.96 s) / 58.69 s | 46.30 s (15.72 s, 3/3, +60.7 s) / 71.12 s (16.60 s \| 78.24 s) | 2.41x | 12,714 |
| 14 | a3-megagpu-8g (8x H100 Mega 80GB, 2n) | VRAM+RAM-Max | 1,454.76 | 130.63 s (25.80 s) / 179.73 s | 112.95 s (15.29 s, upload-bound) / 183.00 s (71.12 s \| 196.67 s) | 1.69x | 14,026 |
| 15 | a3-ultragpu-8g (8x H200 141GB, 2n) | VRAM-Max | 969.73 | 62.81 s (30.49 s) / 67.70 s | 67.19 s (21.15 s, 3/3, +39.8 s) / 91.35 s (21.86 s \| 99.65 s) | 1.44x | 14,904 |
| 16 | a3-ultragpu-8g (8x H200 141GB, 2n) | VRAM+RAM-Max | 2,295.75 | 146.75 s (31.92 s) / 214.84 s | 149.09 s (21.20 s, eviction-only) / 227.07 s (101.29 s \| 242.20 s) | 1.51x | 16,799 |
| 17 | a4-highgpu-8g (8x B200 180GB, 1n) | VRAM-Max | 1,232.58 | 80.16 s (39.32 s) / 90.23 s | 85.83 s (26.82 s, 3/3, +21.2 s) / 94.37 s (28.15 s \| 94.37 s) | 1.47x | 14,802 |
| 18 | a4-highgpu-8g (8x B200 180GB, 1n) | VRAM+RAM-Max | 3,084.61 | 196.57 s (39.80 s) / 295.06 s | 204.23 s (26.86 s, eviction-only) / 299.17 s (139.28 s \| 299.17 s) | 1.48x | 16,286 |

*(Note: Pure local GPU DtoH accelerated by 1.36x - 2.64x across all 18/18 profiles; small differences in end-to-end save duration across regions reflect regional Cloud Storage bandwidth, such as a2-highgpu-8g running in asia-southeast1 at 5.2 GiB/s GCS vs us-central1 in v0.1.0.)*

### 6.2 Real GCE Spot preemption checks and micro-benchmarks

| Verification Check | Machine Type & Zone (Pool) | Footprint (GiB) | Save (Local / DtoH) | 107s Spot Margin | Replacement Restore (Cold Est) | Continuity & Verification Outcome |
| :--- | :--- | :---: | :--- | :-: | :--- | :--- |
| Real Spot 8x L4 | g2-standard-96 (asia-southeast1-c, 1n) | 169.31 (VRAM-Max) | 28.38 s (18.94 s) | +78.62 s | *MIG post-save stockout* (36.05 s in 3/3 warm cycles) | Real Spot checkpoint committed `<= 107 s`, 0 errs |
| Real Spot 8x RTX PRO 6000 | g4-standard-384 (europe-north1-b, 2n) | 664.98 (VRAM-Max) | 62.31 s (12.76 s / 8.29 s) | +44.69 s | 45.48 s (51.44 s) | Step `13 -> 14`, 0 VRAM/CPU/Xid/mount errs |
| Real Spot 8x A100-40GB | a2-highgpu-8g (asia-southeast1-a, 2n) | 292.26 (VRAM-Max) | 63.02 s (25.26 s / 15.80 s) | +43.98 s | 58.59 s (67.39 s) | Step `14 -> 15`, 0 VRAM/CPU/Xid/mount errs |
| Real Spot 16x A100-40GB | a2-megagpu-16g (us-central1-f, 1n) | 582.33 (VRAM-Max) | 96.60 s (85.71 s / 38.26 s) | +10.40 s | 142.86 s (142.86 s) | Step `29 -> 30`, 16 peers, 0 VRAM/CPU/Xid/mount errs |
| Real Spot 8x A100-80GB | a2-ultragpu-8g (us-central1-a, 1n) | 558.29 (VRAM-Max) | 93.47 s (71.16 s / 47.20 s) | +13.53 s | 110.19 s (110.19 s) | Step `16 -> 17`, `pauseNvmlCollectors=auto` active, 0 Xids |
| Real Spot 8x H100 | a3-highgpu-8g (europe-west2-c, 2n) | 564.72 (VRAM-Max) | 47.81 s (19.43 s / 14.02 s) | +59.19 s | 72.12 s (84.59 s) | Step `11 -> 12`, 0 VRAM/CPU/Xid/mount errs |
| Real Spot 8x H100 Mega | a3-megagpu-8g (asia-southeast1-b, 2n) | 562.72 (VRAM-Max) | 44.05 s (20.58 s / 15.56 s) | +62.95 s | 79.67 s (87.01 s) | Step `19 -> 20`, 0 VRAM/CPU/Xid/mount errs |
| Real Spot 8x H200 | a3-ultragpu-8g (europe-west1-b, 2n) | 969.72 (VRAM-Max) | 66.33 s (25.65 s / 20.43 s) | +40.67 s | 87.81 s (95.92 s) | Step `10 -> 11`, 0 VRAM/CPU/Xid/mount errs |
| Real Spot 8x B200 | a4-highgpu-8g (europe-west1-b, 1n) | 1,232.54 (VRAM-Max) | 84.80 s (31.99 s) | +22.20 s | *MIG post-save stockout* (94.37 s in 3/3 warm cycles) | Real Spot 1.20 TiB checkpoint committed `<= 107 s`, 0 errs |
| 3x Real Spot 1.42 TiB N-1 Rollback | a3-megagpu-8g (asia-southeast1-b, 2n, 3 runs) | 1,454.7 (VRAM+RAM-Max) | 110 s cap enforced (114.66 s seed) | -7.7 s vs 107 s | 178.42 - 182.58 s | 3/3 clean N-1 rollbacks to prior snapshot (0 corrupt manifests, 0 bit errs) |
| Bounce Window A/B (512 vs 2048 MiB/rank) | a3-megagpu-8g (asia-southeast1-b, 2n, 2+2 cycles) | 562.7 (VRAM-Max) | 512 MiB: 44.55 s (16.28 s DtoH)<br/>2048 MiB: 46.16 s (15.81 s DtoH) | +60.8 - 62.5 s | 77.40 s / 76.10 s | 512 MiB/rank (4 GiB agg) already saturates 97% of 2,048 MiB/rank DtoH speed |
| CPU-Limited Pod (`limits.cpu: 16` vs 96 vCPUs) | g2-standard-96 (asia-southeast1-c, 1n, 2+3 cycles) | 169.3 (VRAM-Max) | 16 vCPU: 27.57 s (12.73 s DtoH)<br/>96 vCPU: 29.04 s (9.93 s DtoH) | +78.0 - 79.4 s | 38.65 s / 36.05 s | 2 vCPUs/GPU adds only +2.80 s DtoH (0 errors) |

### 6.3 Checkpoint and restore sub-phases (3-cycle means)

The tables below break down the v0.1.1 3-cycle mean checkpoint and warm-restore durations from section 6.1 across thread quiesce, parallel `write_parallel` GPU `DtoH` sidecar evacuation, `cuda-checkpoint` driver serialization, CRIU `PE_DIRECT_PROC_VM` host-RAM streaming (`86.3% - 99.0%` of chunks streamed live to GCS before `criu dump` exits), post-dump GCS tail upload, `LiveTail` pre-staging, CRIU `--auto-dedup` restore, and parallel `CuInterpose` reload:

#### Checkpoint (save) sub-phases

| Machine Type (Profile, Pool) | Stored (GiB) | Thread Quiesce | GPU DtoH (`write_parallel`) | cuda-checkpoint | CRIU + `process_vm_readv` | Local Dump Total (% Streamed Live) | Post-Dump GCS Tail | Total Save |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| g2-standard-96 (VRAM-Max, 1n) | 169.31 | 143.7 ms | 9.93 s | 2.47 s | 6.18 s | 18.94 s (86.3%) | 8.67 s | 29.03 s |
| g2-standard-96 (VRAM+RAM-Max, 1n) | 297.31 | 572.0 ms | 10.18 s | 2.42 s | 29.92 s | 43.29 s (91.6%) | 1.99 s | 47.40 s |
| g4-standard-384 (VRAM-Max, 2n) | 665.00 | 65.7 ms | 5.92 s | 1.78 s | 1.91 s | 9.80 s (95.6%) | 50.95 s | 61.22 s |
| g4-standard-384 (VRAM+RAM-Max, 2n) | 1,119.00 | 76.0 ms | 5.95 s | 1.78 s | 39.55 s | 47.49 s (97.4%) | 47.70 s | 98.10 s |
| a2-highgpu-8g (VRAM-Max, 2n) | 292.27 | 193.7 ms | 16.16 s | 3.18 s | 6.62 s | 26.35 s (91.4%) | 30.95 s | 60.10 s |
| a2-highgpu-8g (VRAM+RAM-Max, 2n) | 528.27 | 140.0 ms | 15.60 s | 2.95 s | 62.33 s | 81.18 s (95.0%) | 21.46 s | 106.17 s |
| a2-megagpu-16g (VRAM-Max, 2n) | 582.36 | 244.0 ms | 34.90 s | 19.07 s | 26.10 s | 80.69 s (91.5%) | 7.92 s | 89.98 s |
| a2-megagpu-16g (VRAM+RAM-Max, 1n) | 1,054.37 | 260.0 ms | 36.30 s | 19.89 s | 76.32 s | 133.61 s (95.0%) | 6.79 s | 147.05 s |
| a2-ultragpu-8g (VRAM-Max, 1n) | 558.31 | 443.7 ms | 37.10 s | 4.64 s | 18.03 s | 60.51 s (95.3%) | 19.49 s | 80.79 s |
| a2-ultragpu-8g (VRAM+RAM-Max, 1n) | 1,056.32 | 147.0 ms | 35.10 s | 4.72 s | 65.60 s | 105.94 s (97.4%) | 29.87 s | 142.87 s |
| a3-highgpu-8g (VRAM-Max, 2n) | 564.74 | 72.0 ms | 15.78 s | 2.53 s | 2.87 s | 21.45 s (94.9%) | 24.69 s | 47.01 s |
| a3-highgpu-8g (VRAM+RAM-Max, 2n) | 1,454.76 | 68.7 ms | 15.72 s | 2.44 s | 62.39 s | 80.92 s (98.0%) | 23.68 s | 112.14 s |
| a3-megagpu-8g (VRAM-Max, 2n) | 562.74 | 351.7 ms | 15.72 s | 2.34 s | 2.66 s | 21.26 s (95.0%) | 24.15 s | 46.30 s |
| a3-megagpu-8g (VRAM+RAM-Max, 2n) | 1,454.76 | 67.7 ms | 15.29 s | 2.38 s | 65.09 s | 82.99 s (98.0%) | 23.35 s | 112.95 s |
| a3-ultragpu-8g (VRAM-Max, 2n) | 969.73 | 67.3 ms | 21.15 s | 2.34 s | 2.40 s | 26.11 s (97.0%) | 40.57 s | 67.19 s |
| a3-ultragpu-8g (VRAM+RAM-Max, 2n) | 2,295.75 | 65.7 ms | 21.20 s | 2.38 s | 78.90 s | 102.71 s (98.7%) | 37.28 s | 149.09 s |
| a4-highgpu-8g (VRAM-Max, 1n) | 1,232.58 | 68.7 ms | 26.82 s | 3.67 s | 2.40 s | 33.10 s (97.6%) | 52.22 s | 85.83 s |
| a4-highgpu-8g (VRAM+RAM-Max, 1n) | 3,084.61 | 66.0 ms | 26.86 s | 3.68 s | 113.61 s | 144.49 s (99.0%) | 49.61 s | 204.23 s |

*(Note: Total Save also includes final manifest HMAC commit, Hibernaut.status CAS promotion, WorkloadState persistence, and source cgroup termination after Post-Dump GCS Tail finishes.)*

#### Warm restore sub-phases

| Machine Type (Profile, Pool) | LiveTail Reused (Chunks) | Remaining GCS Download | Prepare + Mount | CRIU Restore (LeaveStopped) | CUDA + CuInterpose Reload | Local Exec Total | Post-Start Restore (lastRestoreDuration) | Cold Est (Non-Prestaged) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| g2-standard-96 (VRAM-Max, 1n) | 0.0 GiB (0) | 27.29 s | 334.3 ms | 2.24 s | 8.34 s | 10.81 s | 36.05 s | 36.05 s |
| g2-standard-96 (VRAM+RAM-Max, 1n) | 0.0 GiB (0) | 47.58 s | 196.3 ms | 12.47 s | 8.56 s | 21.22 s | 67.39 s | 67.39 s |
| g4-standard-384 (VRAM-Max, 2n) | 165.7 GiB (2,671) | 32.16 s | 125.3 ms | 1.11 s | 8.43 s | 9.73 s | 71.74 s | 82.38 s |
| g4-standard-384 (VRAM+RAM-Max, 2n) | 178.7 GiB (2,868) | 57.89 s | 121.3 ms | 14.02 s | 7.74 s | 21.93 s | 89.91 s | 100.88 s |
| a2-highgpu-8g (VRAM-Max, 2n) | 57.8 GiB (924) | 41.75 s | 318.3 ms | 2.64 s | 14.59 s | 17.54 s | 68.85 s | 79.01 s |
| a2-highgpu-8g (VRAM+RAM-Max, 2n) | 104.2 GiB (1,671) | 76.09 s | 250.0 ms | 21.39 s | 14.09 s | 35.75 s | 131.35 s | 149.98 s |
| a2-megagpu-16g (VRAM-Max, 2n) | 93.6 GiB (1,498) | 100.84 s | 414.3 ms | 2.82 s | 40.44 s | 43.61 s | 144.96 s | 164.16 s |
| a2-megagpu-16g (VRAM+RAM-Max, 1n) | 0.0 GiB (0) | 187.10 s | 729.7 ms | 22.68 s | 41.64 s | 64.78 s | 249.80 s | 249.80 s |
| a2-ultragpu-8g (VRAM-Max, 1n) | 0.0 GiB (0) | 97.23 s | 310.0 ms | 2.60 s | 19.30 s | 22.24 s | 117.65 s | 117.65 s |
| a2-ultragpu-8g (VRAM+RAM-Max, 1n) | 0.0 GiB (0) | 160.63 s | 490.3 ms | 43.56 s | 19.81 s | 63.83 s | 223.40 s | 223.40 s |
| a3-highgpu-8g (VRAM-Max, 2n) | 105.8 GiB (1,693) | 37.73 s | 180.0 ms | 2.30 s | 14.84 s | 17.32 s | 61.32 s | 70.02 s |
| a3-highgpu-8g (VRAM+RAM-Max, 2n) | 264.7 GiB (4,240) | 97.49 s | 175.3 ms | 58.17 s | 14.86 s | 73.20 s | 185.51 s | 207.15 s |
| a3-megagpu-8g (VRAM-Max, 2n) | 91.0 GiB (1,456) | 36.91 s | 174.3 ms | 2.07 s | 14.33 s | 16.60 s | 71.12 s | 78.24 s |
| a3-megagpu-8g (VRAM+RAM-Max, 2n) | 177.2 GiB (2,837) | 98.76 s | 170.7 ms | 56.72 s | 14.24 s | 71.12 s | 183.00 s | 196.67 s |
| a3-ultragpu-8g (VRAM-Max, 2n) | 153.9 GiB (2,462) | 44.24 s | 195.3 ms | 2.11 s | 19.56 s | 21.86 s | 91.35 s | 99.65 s |
| a3-ultragpu-8g (VRAM+RAM-Max, 2n) | 284.7 GiB (4,559) | 107.11 s | 175.0 ms | 81.24 s | 19.88 s | 101.29 s | 227.07 s | 242.20 s |
| a4-highgpu-8g (VRAM-Max, 1n) | 0.0 GiB (0) | 67.53 s | 225.3 ms | 2.19 s | 25.77 s | 28.15 s | 94.37 s | 94.37 s |
| a4-highgpu-8g (VRAM+RAM-Max, 1n) | 0.0 GiB (0) | 160.68 s | 207.0 ms | 113.37 s | 25.74 s | 139.28 s | 299.17 s | 299.17 s |

*(Note: On 2n warm pools, the replacement container starts on the peer node while the source node is still completing Post-Dump GCS Tail, so Post-Start Restore includes LiveTail overlap waiting for source SnapshotSaved commit before Remaining GCS Download runs; on 1n pools, Prestage begins downloading as soon as spec.nodeName is bound slightly ahead of container start.)*
