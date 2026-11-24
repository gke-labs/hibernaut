# Performance & Benchmark Reference (`v0.1.1`)

> **Sibling Lineage Note:** **GKE Hibernaut** (`hibernaut.gke.io/v1alpha1`) is a complementary GPU-training sibling to GKE Labs [`pod-migration`](https://github.com/gke-labs/pod-migration), sharing the pod-level evacuation and replacement model (using `CuInterpose` + `CRIU` rather than gVisor) with potential long-term convergence.

**Tested Platform:** `GKE Standard 1.37.1` (`UBUNTU_CONTAINERD` Linux `6.8` and `COS_CONTAINERD` Linux `6.18`, GKE-managed NVIDIA `R580+` drivers, upstream CRIU development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b`, post-`v4.2.1`)  
**Benchmark Regions:** `us-central1`, `us-east1`, `us-east5`, `us-east7`, `us-west4`, `europe-west1`, `europe-west2`, `europe-west4`, `europe-north1`, and `asia-southeast1` across all `9` GKE Standard multi-GPU Spot machine families (`8x L4`, `8x RTX PRO 6000 Blackwell`, `8x A100 40GB`, `16x A100 40GB`, `8x A100 80GB`, `8x H100`, `8x H100 Mega`, `8x H200`, `8x B200`).

---

## 1. Executive Summary & Benchmark Methodology

### 1.1 Key Performance Highlights (`v0.1.1`)

- **`9/9` Multi-GPU Spot Machine Families Verified Under Real GCE Spot Preemption (`<= 107 s`):**
  - Across all `9` GKE Standard multi-GPU Spot machine families, `v0.1.1` completed `54/54` multi-hop warm checkpoint/restore cycles (`18/18` profiles: `VRAM-Max` at `~86%` physical GPU VRAM + baseline host RAM, and `VRAM+RAM-Max` at `~86%` physical GPU VRAM + `79%` host `MemTotal`), **`9/9` real GCE Spot `simulate-maintenance-event --with-extended-notifications=False` checkpoint saves (`28.38 s` on `8x L4` to `96.60 s` on `16x A100` and `84.80 s` on `8x B200` `1.20 TiB`)**, and controlled bounce-window, CPU-limit, and `1.42 TiB` `N-1` rollback checks (`71/71` total verified restore cycles with `0` GPU/CPU bit errors and `0` NVIDIA Xid errors).
  - Parallel `4`-thread `write_parallel` sidecar saves (`256 MiB` stripes with `2 MiB` `MADV_POPULATE_WRITE`-prefaulted `MAP_SHARED` `tmpfs` copies) accelerated pure GPU `DtoH` capture by **`1.36x - 2.64x` across all `9` multi-GPU SKUs** compared to `v0.1.0` (including `2.41x - 2.64x` on `~563-565 GiB` `8x H100`, reducing `VRAM-Max` `DtoH` from `37.96-41.68 s` to `15.72-15.78 s` and end-to-end real Spot save to `44.05-47.81 s`).
- **`8x H100` (`1.42 TiB`) Regional GCS Upload-Bound Envelope & Multi-TiB Eviction Scope:**
  - Full `1.42 TiB` (`1,454.8 GiB` `VRAM+RAM-Max`) on `8x H100` (`a3-highgpu-8g` / `a3-megagpu-8g`) requires `>= 13.7 GiB/s` sustained regional GCS upload bandwidth: runs in peak GCS cells commit inside `98-104 s <= 107 s`, whereas `13.7-14.0 GiB/s` regional cells extend total save to `112.14-112.95 s`, cleanly aborting at `spotCaptureTimeoutSeconds=110` and rolling back to `N-1` (`3/3` consecutive real GCE Spot `N-1` rollbacks verified with `0` corrupt manifests or bit errors). **Keep `8x H100` host RAM `<= 650 GiB` (`~1.2 TiB` total) for reliable GCE Spot margin**, and treat `> 650 GiB` host RAM (`1.42 TiB`) as best-effort on Spot (or Kueue / API eviction-backed with `terminationGracePeriodSeconds >= 330`).
  - Combined `79% MemTotal` stress profiles exceeding `~107 s` (`142.87 s` to `204.23 s` on `a2-megagpu-16g`, `a2-ultragpu-8g`, `a3-ultragpu-8g` `2.24 TiB`, and `a4-highgpu-8g` `3.01 TiB`) apply **strictly to Kubernetes API / Kueue evictions (`terminationGracePeriodSeconds >= 330`), never to `120 s` GCE Spot VM preemption**.
- **Negligible Steady-State Training Overhead (`CuInterpose` `500`-Step A/B):**
  - Compute-bound `500`-step single-GPU training benchmarks measured **`-0.0544%` throughput delta** on `g2-standard-8` (`1x NVIDIA L4`: `37.6877` vs `37.6672 steps/s`) and **`-0.0475%` to `-0.1957%` throughput delta** on `g4-standard-48` (`1x NVIDIA RTX PRO 6000 Blackwell`: `212.6198` vs `212.5189 steps/s`), within single-run GPU thermal noise with bit-identical `final_loss = 0.414062`.
- **Multi-Day Organic GCE Spot Soak Validation (`96+` Cumulative Soak Hours):**
  - Verified across a **`48.02 h` `v0.1.0` `Gemma 2` (`2B`/`9B`/`27B` `FSDP`/`DDP`) organic GCE Spot soak** across direct Kubernetes, single-cluster Kueue, and MultiKueue workloads (`0` false triggers, flat `~13-15 MiB` agent RSS, `49.41 s` save / `64.78 s` cross-zone restore on `g4-standard-384`) and a **`48.11 h` `v0.1.1` high-churn multi-GPU `FSDP` `Gemma 2` organic GCE Spot soak** (`8` sharded `4-GPU` and `8-GPU` `FSDP` workloads across `52` Spot GPUs / `7` Spot GPU machine types / `6` accelerator families, **`19/19` real organic GCE Spot preemptions saved cleanly**, **`16/16` homogeneous multi-GPU warm restores** + `2` saves right at the `48 h` cutoff + `1` cross-patch-wave `GatePreflight` `ColdRestart`, `0` unexpected homogeneous cold restarts, `0` `NaN`/checksum errors, and `0` memory/FD leaks with `VmRSS == VmHWM` at `12.61-14.66 MiB`).

### 1.2 Capture Budget, Restore Latency & Streaming Scope Definitions

1. **Effective GCE Spot Capture Budget (`~107 s`) & `/dev/shm` Sizing:**
   - On Hibernaut `ComputeClass` or [`deploy/cluster/system-config.yaml`](../deploy/cluster/system-config.yaml) nodes (`120 s` kubelet total shutdown grace, `5 s` critical-pod grace = `115 s` non-critical grace), the effective GCE Spot capture budget is **`min(110 s, 115 s - 8 s) = 107 s` minus GCE preemption detection lag** (`500 ms` metadata polling).
   - Because CRIU `tmpfs` capture compresses `/dev/shm` via single-threaded `gzip` (`~8-21 MB/s`) inside GCE's `120 s` window, **keep `/dev/shm` dense and `< 512 MiB` on Spot workloads**.
2. **`Post-Start Restore` (`lastRestoreDuration`) vs. `Local Exec` vs. `Cold Est` Non-Prestaged Equivalent:**
   - `Hibernaut.status.lastRestoreDuration` (and `hibernaut_restore_duration_seconds`, reported as **`Post-Start Restore`** below) measures **post-container-start restore latency** inside `restorePodOnce`: any wait for in-flight source `LiveTail` commit plus remaining GCS chunk download after the replacement container starts, plus **`Local Exec`** (`Prepare + Mount + CRIU Restore + CUDA + CuInterpose Reload`).
   - It excludes `LiveTail` / pre-staged GCS chunks already downloaded into `/checkpoints` while the replacement Pod/container was initializing (`57.8 GiB` to `284.7 GiB` on 2-node pools). On 1-node pools (`LiveTail = 0.0 GiB`), `Post-Start Restore` equals the full non-prestaged **`Cold Est`** (`Download + Local Exec`) duration; on 2-node pools, **`Cold Est`** explicitly reports the estimated cold non-prestaged download + local restore equivalent alongside `Post-Start Restore`.
3. **Zero-`tar` Bulk Streaming vs. Confined Capture-Only `tar` Scope:**
   - Host process RAM (`pages-*.img` via `PE_DIRECT_PROC_VM` `process_vm_readv` page-server) and GPU VRAM (`carriers/*.bin` via `CuInterpose` sidecar carrier streaming) stream directly to and from sharded GCS chunks with **zero `tar` involvement**.
   - `/snapshot-binaries/tar` is absent from the runtime bundle: on **restore**, writable container overlay and verified `emptyDir` diffs (`rootfs-diff.tar`) extract in pure Go via `archive/tar` + `openat2`, and CRIU `tmpfs` archives (`/dev/shm`) extract via static `nsrestore --extract-criu-tmpfs-fd` over `fexecve` (`0` `tar` invocations on restore). Standard Ubuntu `/bin/tar` inside `hibernaut-agent` is invoked strictly during **capture** at arm's length against an `openat2`-pinned `upperDir` FD (`/proc/self/fd/3`), with `Keep` entries appended in-process in Go.

---

## 2. 9-SKU Checkpoint & Restore Benchmarks (`v0.1.1`)

### 2.1 Multi-Hop Warm Cycle & `v0.1.0` Comparison Across All 9 Multi-GPU SKUs (`18` Profiles, `54` Warm Cycles)

| # | SKU (`GPUs`, Pool) | Profile | Stored (`GiB`) | `v0.1.0` Save (`DtoH`) / Restore | `v0.1.1` Save (`DtoH`, `<=107s`) / Post-Start Restore (`Local Exec` \| `Cold Est`) | `DtoH` Speedup (`v0.1.1` vs `v0.1.0`) | Upload (`MiB/s`) |
| :- | :--- | :--- | :---: | :--- | :--- | :-: | :---: |
| 1 | `g2-standard-96` (`8x L4`, `1n`) | `VRAM-Max` | `169.31` | `27.38 s` (`15.72 s`) / `35.95 s` | **`29.03 s`** (`9.93 s`, `3/3`, `+78.0 s`) / **`36.05 s`** (`10.81 s` \| `36.05 s`) | **`1.58x`** | `6,292` |
| 2 | `g2-standard-96` (`8x L4`, `1n`) | `VRAM+RAM-Max` | `297.31` | `48.90 s` (`16.05 s`) / `64.20 s` | **`47.40 s`** (`10.18 s`, `3/3`, `+59.6 s`) / **`67.39 s`** (`21.22 s` \| `67.39 s`) | **`1.58x`** | `6,737` |
| 3 | `g4-standard-384` (`8x RTX PRO 6000`, `2n`) | `VRAM-Max` | `665.00` | `67.77 s` (`14.41 s`) / `45.87 s` | **`61.22 s`** (`5.92 s`, `3/3`, `+45.8 s`) / **`71.74 s`** (`9.73 s` \| `82.38 s`) | **`2.43x`** | `11,221` |
| 4 | `g4-standard-384` (`8x RTX PRO 6000`, `2n`) | `VRAM+RAM-Max` | `1,119.00` | `109.57 s` (`14.67 s`) / `80.95 s` | **`98.10 s`** (`5.95 s`, `3/3`, `+8.9 s`) / **`89.91 s`** (`21.93 s` \| `100.88 s`) | **`2.46x`** | `12,123` |
| 5 | `a2-highgpu-8g` (`8x A100 40GB`, `2n`) | `VRAM-Max` | `292.27` | `46.29 s` (`31.70 s`) / `73.48 s` | **`60.10 s`** (`16.16 s`, `3/3`, `+46.9 s`) / **`68.85 s`** (`17.54 s` \| `79.01 s`) | **`1.96x`** | `5,229` |
| 6 | `a2-highgpu-8g` (`8x A100 40GB`, `2n`) | `VRAM+RAM-Max` | `528.27` | `80.54 s` (`31.15 s`) / `121.92 s` | **`106.17 s`** (`15.60 s`, `3/3`, `+0.8 s`) / **`131.35 s`** (`35.75 s` \| `149.98 s`) | **`2.00x`** | `5,274` |
| 7 | `a2-megagpu-16g` (`16x A100 40GB`, `2n`) | `VRAM-Max` | `582.36` | `81.72 s` (`47.60 s`) / `143.57 s` | **`89.98 s`** (`34.90 s`, `3/3`, `+17.0 s`) / **`144.96 s`** (`43.61 s` \| `164.16 s`) | **`1.36x`** | `6,734` |
| 8 | `a2-megagpu-16g` (`16x A100 40GB`, `1n`) | `VRAM+RAM-Max` | `1,054.37` | `141.00 s` (`50.07 s`) / `222.68 s` | **`147.05 s`** (`36.30 s`, eviction-only) / **`249.80 s`** (`64.78 s` \| `249.80 s`) | **`1.38x`** | `7,693` |
| 9 | `a2-ultragpu-8g` (`8x A100 80GB`, `1n`, *Experimental*) | `VRAM-Max` | `558.31` | `75.84 s` (`62.64 s`) / `119.17 s` | **`80.79 s`** (`37.10 s`, `3/3`, `+26.2 s`) / **`117.65 s`** (`22.24 s` \| `117.65 s`) | **`1.69x`** | `7,152` |
| 10 | `a2-ultragpu-8g` (`8x A100 80GB`, `1n`, *Experimental*) | `VRAM+RAM-Max` | `1,056.32` | `137.76 s` (`64.47 s`) / `243.58 s` | **`142.87 s`** (`35.10 s`, eviction-only) / **`223.40 s`** (`63.83 s` \| `223.40 s`) | **`1.84x`** | `7,967` |
| 11 | `a3-highgpu-8g` (`8x H100 80GB`, `2n`) | `VRAM-Max` | `564.74` | `48.71 s` (`41.68 s`) / `57.81 s` | **`47.01 s`** (`15.78 s`, `3/3`, `+60.0 s`) / **`61.32 s`** (`17.32 s` \| `70.02 s`) | **`2.64x`** | `12,623` |
| 12 | `a3-highgpu-8g` (`8x H100 80GB`, `2n`) | `VRAM+RAM-Max` | `1,454.76` | `117.68 s` (`39.21 s`) / `181.69 s` | **`112.14 s`** (`15.72 s`, upload-bound) / **`185.51 s`** (`73.20 s` \| `207.15 s`) | **`2.49x`** | `14,289` |
| 13 | `a3-megagpu-8g` (`8x H100 Mega 80GB`, `2n`) | `VRAM-Max` | `562.74` | `49.75 s` (`37.96 s`) / `58.69 s` | **`46.30 s`** (`15.72 s`, `3/3`, `+60.7 s`) / **`71.12 s`** (`16.60 s` \| `78.24 s`) | **`2.41x`** | `12,714` |
| 14 | `a3-megagpu-8g` (`8x H100 Mega 80GB`, `2n`) | `VRAM+RAM-Max` | `1,454.76` | `130.63 s` (`25.80 s`) / `179.73 s` | **`112.95 s`** (`15.29 s`, upload-bound) / **`183.00 s`** (`71.12 s` \| `196.67 s`) | **`1.69x`** | `14,026` |
| 15 | `a3-ultragpu-8g` (`8x H200 141GB`, `2n`) | `VRAM-Max` | `969.73` | `62.81 s` (`30.49 s`) / `67.70 s` | **`67.19 s`** (`21.15 s`, `3/3`, `+39.8 s`) / **`91.35 s`** (`21.86 s` \| `99.65 s`) | **`1.44x`** | `14,904` |
| 16 | `a3-ultragpu-8g` (`8x H200 141GB`, `2n`) | `VRAM+RAM-Max` | `2,295.75` | `146.75 s` (`31.92 s`) / `214.84 s` | **`149.09 s`** (`21.20 s`, eviction-only) / **`227.07 s`** (`101.29 s` \| `242.20 s`) | **`1.51x`** | `16,799` |
| 17 | `a4-highgpu-8g` (`8x B200 180GB`, `1n`) | `VRAM-Max` | `1,232.58` | `80.16 s` (`39.32 s`) / `90.23 s` | **`85.83 s`** (`26.82 s`, `3/3`, `+21.2 s`) / **`94.37 s`** (`28.15 s` \| `94.37 s`) | **`1.47x`** | `14,802` |
| 18 | `a4-highgpu-8g` (`8x B200 180GB`, `1n`) | `VRAM+RAM-Max` | `3,084.61` | `196.57 s` (`39.80 s`) / `295.06 s` | **`204.23 s`** (`26.86 s`, eviction-only) / **`299.17 s`** (`139.28 s` \| `299.17 s`) | **`1.48x`** | `16,286` |

*(Note: Pure local GPU `DtoH` accelerated by `1.36x - 2.64x` across all `18/18` profiles; small differences in end-to-end save duration across regions reflect regional GCS cell bandwidth, such as `a2-highgpu-8g` running in `asia-southeast1` at `5.2 GiB/s` GCS vs `us-central1` in `v0.1.0`.)*

### 2.2 Real GCE Spot VM Preemption Verification (`simulate-maintenance-event`) & Micro-Benchmarks

| Verification Check | Machine Type & Zone (`Pool`) | Footprint (`GiB`) | Save (`Local` / `DtoH`) | `107s` Spot Margin | Replacement Restore (`Cold Est`) | Continuity & Verification Outcome |
| :--- | :--- | :---: | :--- | :-: | :--- | :--- |
| **Real Spot `8x L4`** | `g2-standard-96` (`asia-southeast1-c`, `1n`) | `169.31` (`VRAM-Max`) | **`28.38 s`** (`18.94 s`) | **`+78.62 s`** | *MIG post-save stockout* (`36.05 s` in `3/3` warm cycles) | Real Spot checkpoint committed `<= 107 s`, `0` errs |
| **Real Spot `8x RTX PRO 6000`** | `g4-standard-384` (`europe-north1-b`, `2n`) | `664.98` (`VRAM-Max`) | **`62.31 s`** (`12.76 s` / `8.29 s`) | **`+44.69 s`** | **`45.48 s`** (`51.44 s`) | Step `13 -> 14`, `0` VRAM/CPU/Xid/mount errs |
| **Real Spot `8x A100-40GB`** | `a2-highgpu-8g` (`asia-southeast1-a`, `2n`) | `292.26` (`VRAM-Max`) | **`63.02 s`** (`25.26 s` / `15.80 s`) | **`+43.98 s`** | **`58.59 s`** (`67.39 s`) | Step `14 -> 15`, `0` VRAM/CPU/Xid/mount errs |
| **Real Spot `16x A100-40GB`** | `a2-megagpu-16g` (`us-central1-f`, `1n`) | `582.33` (`VRAM-Max`) | **`96.60 s`** (`85.71 s` / `38.26 s`) | **`+10.40 s`** | **`142.86 s`** (`142.86 s`) | Step `29 -> 30`, `16` peers, `0` VRAM/CPU/Xid/mount errs |
| **Real Spot `8x A100-80GB`** | `a2-ultragpu-8g` (`us-central1-a`, `1n`) | `558.29` (`VRAM-Max`) | **`93.47 s`** (`71.16 s` / `47.20 s`) | **`+13.53 s`** | **`110.19 s`** (`110.19 s`) | Step `16 -> 17`, `pauseNvmlCollectors=auto` active, `0` Xids |
| **Real Spot `8x H100`** | `a3-highgpu-8g` (`europe-west2-c`, `2n`) | `564.72` (`VRAM-Max`) | **`47.81 s`** (`19.43 s` / `14.02 s`) | **`+59.19 s`** | **`72.12 s`** (`84.59 s`) | Step `11 -> 12`, `0` VRAM/CPU/Xid/mount errs |
| **Real Spot `8x H100 Mega`** | `a3-megagpu-8g` (`asia-southeast1-b`, `2n`) | `562.72` (`VRAM-Max`) | **`44.05 s`** (`20.58 s` / `15.56 s`) | **`+62.95 s`** | **`79.67 s`** (`87.01 s`) | Step `19 -> 20`, `0` VRAM/CPU/Xid/mount errs |
| **Real Spot `8x H200`** | `a3-ultragpu-8g` (`europe-west1-b`, `2n`) | `969.72` (`VRAM-Max`) | **`66.33 s`** (`25.65 s` / `20.43 s`) | **`+40.67 s`** | **`87.81 s`** (`95.92 s`) | Step `10 -> 11`, `0` VRAM/CPU/Xid/mount errs |
| **Real Spot `8x B200`** | `a4-highgpu-8g` (`europe-west1-b`, `1n`) | `1,232.54` (`VRAM-Max`) | **`84.80 s`** (`31.99 s`) | **`+22.20 s`** | *MIG post-save stockout* (`94.37 s` in `3/3` warm cycles) | Real Spot `1.20 TiB` checkpoint committed `<= 107 s`, `0` errs |
| **`3x` Real Spot `1.42 TiB` `N-1` Rollback** | `a3-megagpu-8g` (`asia-southeast1-b`, `2n`, `3` runs) | `1,454.7` (`VRAM+RAM-Max`) | `110 s` cap enforced (`114.66 s` seed) | `-7.7 s` vs `107 s` | **`178.42 - 182.58 s`** | `3/3` clean `N-1` rollbacks to prior snapshot (`0` corrupt manifests, `0` bit errs) |
| **Bounce Window A/B (`512` vs `2048 MiB`/rank)** | `a3-megagpu-8g` (`asia-southeast1-b`, `2n`, `2+2` cycles) | `562.7` (`VRAM-Max`) | `512 MiB`: **`44.55 s`** (`16.28 s` `DtoH`)<br/>`2048 MiB`: **`46.16 s`** (`15.81 s` `DtoH`) | `+60.8 - 62.5 s` | `77.40 s` / `76.10 s` | `512 MiB`/rank (`4 GiB` agg) already saturates `97%` of `2,048 MiB`/rank `DtoH` speed |
| **CPU-Limited Pod (`limits.cpu: 16` vs `96` vCPUs)** | `g2-standard-96` (`asia-southeast1-c`, `1n`, `2+3` cycles) | `169.3` (`VRAM-Max`) | `16` vCPU: **`27.57 s`** (`12.73 s` `DtoH`)<br/>`96` vCPU: **`29.04 s`** (`9.93 s` `DtoH`) | `+78.0 - 79.4 s` | `38.65 s` / `36.05 s` | `2` vCPUs/GPU adds only `+2.80 s` `DtoH` (`0` errors) |

### 2.3 Checkpoint & Restore Sub-Phase Anatomy Across Machine Families (`v0.1.1`, `3-Cycle Mean`)

The tables below break down the `v0.1.1` 3-cycle mean checkpoint and warm-restore durations from Section 2.1 across thread quiesce, parallel `write_parallel` GPU `DtoH` sidecar evacuation, `cuda-checkpoint` driver serialization, CRIU `PE_DIRECT_PROC_VM` host-RAM streaming (`86.3% - 99.0%` of chunks streamed live to GCS before `criu dump` exits), post-dump GCS tail upload, `LiveTail` pre-staging, CRIU `--auto-dedup` restore, and parallel `CuInterpose` reload:

#### Checkpoint (Save) Sub-Phases (`v0.1.1`, `3-Cycle Mean`)

| Machine Type (`Profile`, Pool) | Stored (`GiB`) | Thread Quiesce | GPU `DtoH` (`write_parallel`) | `cuda-checkpoint` | CRIU + `process_vm_readv` | Local Dump Total (`% Streamed Live`) | Post-Dump GCS Tail | **Total Save** |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `g2-standard-96` (`VRAM-Max`, `1n`) | `169.31` | `143.7 ms` | `9.93 s` | `2.47 s` | `6.18 s` | `18.94 s` (`86.3%`) | `8.67 s` | **`29.03 s`** |
| `g2-standard-96` (`VRAM+RAM-Max`, `1n`) | `297.31` | `572.0 ms` | `10.18 s` | `2.42 s` | `29.92 s` | `43.29 s` (`91.6%`) | `1.99 s` | **`47.40 s`** |
| `g4-standard-384` (`VRAM-Max`, `2n`) | `665.00` | `65.7 ms` | `5.92 s` | `1.78 s` | `1.91 s` | `9.80 s` (`95.6%`) | `50.95 s` | **`61.22 s`** |
| `g4-standard-384` (`VRAM+RAM-Max`, `2n`) | `1,119.00` | `76.0 ms` | `5.95 s` | `1.78 s` | `39.55 s` | `47.49 s` (`97.4%`) | `47.70 s` | **`98.10 s`** |
| `a2-highgpu-8g` (`VRAM-Max`, `2n`) | `292.27` | `193.7 ms` | `16.16 s` | `3.18 s` | `6.62 s` | `26.35 s` (`91.4%`) | `30.95 s` | **`60.10 s`** |
| `a2-highgpu-8g` (`VRAM+RAM-Max`, `2n`) | `528.27` | `140.0 ms` | `15.60 s` | `2.95 s` | `62.33 s` | `81.18 s` (`95.0%`) | `21.46 s` | **`106.17 s`** |
| `a2-megagpu-16g` (`VRAM-Max`, `2n`) | `582.36` | `244.0 ms` | `34.90 s` | `19.07 s` | `26.10 s` | `80.69 s` (`91.5%`) | `7.92 s` | **`89.98 s`** |
| `a2-megagpu-16g` (`VRAM+RAM-Max`, `1n`) | `1,054.37` | `260.0 ms` | `36.30 s` | `19.89 s` | `76.32 s` | `133.61 s` (`95.0%`) | `6.79 s` | **`147.05 s`** |
| `a2-ultragpu-8g` (`VRAM-Max`, `1n`) | `558.31` | `443.7 ms` | `37.10 s` | `4.64 s` | `18.03 s` | `60.51 s` (`95.3%`) | `19.49 s` | **`80.79 s`** |
| `a2-ultragpu-8g` (`VRAM+RAM-Max`, `1n`) | `1,056.32` | `147.0 ms` | `35.10 s` | `4.72 s` | `65.60 s` | `105.94 s` (`97.4%`) | `29.87 s` | **`142.87 s`** |
| `a3-highgpu-8g` (`VRAM-Max`, `2n`) | `564.74` | `72.0 ms` | `15.78 s` | `2.53 s` | `2.87 s` | `21.45 s` (`94.9%`) | `24.69 s` | **`47.01 s`** |
| `a3-highgpu-8g` (`VRAM+RAM-Max`, `2n`) | `1,454.76` | `68.7 ms` | `15.72 s` | `2.44 s` | `62.39 s` | `80.92 s` (`98.0%`) | `23.68 s` | **`112.14 s`** |
| `a3-megagpu-8g` (`VRAM-Max`, `2n`) | `562.74` | `351.7 ms` | `15.72 s` | `2.34 s` | `2.66 s` | `21.26 s` (`95.0%`) | `24.15 s` | **`46.30 s`** |
| `a3-megagpu-8g` (`VRAM+RAM-Max`, `2n`) | `1,454.76` | `67.7 ms` | `15.29 s` | `2.38 s` | `65.09 s` | `82.99 s` (`98.0%`) | `23.35 s` | **`112.95 s`** |
| `a3-ultragpu-8g` (`VRAM-Max`, `2n`) | `969.73` | `67.3 ms` | `21.15 s` | `2.34 s` | `2.40 s` | `26.11 s` (`97.0%`) | `40.57 s` | **`67.19 s`** |
| `a3-ultragpu-8g` (`VRAM+RAM-Max`, `2n`) | `2,295.75` | `65.7 ms` | `21.20 s` | `2.38 s` | `78.90 s` | `102.71 s` (`98.7%`) | `37.28 s` | **`149.09 s`** |
| `a4-highgpu-8g` (`VRAM-Max`, `1n`) | `1,232.58` | `68.7 ms` | `26.82 s` | `3.67 s` | `2.40 s` | `33.10 s` (`97.6%`) | `52.22 s` | **`85.83 s`** |
| `a4-highgpu-8g` (`VRAM+RAM-Max`, `1n`) | `3,084.61` | `66.0 ms` | `26.86 s` | `3.68 s` | `113.61 s` | `144.49 s` (`99.0%`) | `49.61 s` | **`204.23 s`** |

*(Note: `Total Save` also includes final manifest HMAC commit, `Hibernaut.status` CAS promotion, `WorkloadState` persistence, and source cgroup termination after `Post-Dump GCS Tail` finishes.)*

#### Warm Restore Sub-Phases (`v0.1.1`, `3-Cycle Mean`)

| Machine Type (`Profile`, Pool) | `LiveTail` Reused (`Chunks`) | Remaining GCS Download | Prepare + Mount | CRIU Restore (`LeaveStopped`) | CUDA + `CuInterpose` Reload | **Local Exec Total** | **Post-Start Restore (`lastRestoreDuration`)** | **Cold Est (`Non-Prestaged`)** |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `g2-standard-96` (`VRAM-Max`, `1n`) | `0.0 GiB` (`0`) | `27.29 s` | `334.3 ms` | `2.24 s` | `8.34 s` | **`10.81 s`** | **`36.05 s`** | **`36.05 s`** |
| `g2-standard-96` (`VRAM+RAM-Max`, `1n`) | `0.0 GiB` (`0`) | `47.58 s` | `196.3 ms` | `12.47 s` | `8.56 s` | **`21.22 s`** | **`67.39 s`** | **`67.39 s`** |
| `g4-standard-384` (`VRAM-Max`, `2n`) | `165.7 GiB` (`2,671`) | `32.16 s` | `125.3 ms` | `1.11 s` | `8.43 s` | **`9.73 s`** | **`71.74 s`** | **`82.38 s`** |
| `g4-standard-384` (`VRAM+RAM-Max`, `2n`) | `178.7 GiB` (`2,868`) | `57.89 s` | `121.3 ms` | `14.02 s` | `7.74 s` | **`21.93 s`** | **`89.91 s`** | **`100.88 s`** |
| `a2-highgpu-8g` (`VRAM-Max`, `2n`) | `57.8 GiB` (`924`) | `41.75 s` | `318.3 ms` | `2.64 s` | `14.59 s` | **`17.54 s`** | **`68.85 s`** | **`79.01 s`** |
| `a2-highgpu-8g` (`VRAM+RAM-Max`, `2n`) | `104.2 GiB` (`1,671`) | `76.09 s` | `250.0 ms` | `21.39 s` | `14.09 s` | **`35.75 s`** | **`131.35 s`** | **`149.98 s`** |
| `a2-megagpu-16g` (`VRAM-Max`, `2n`) | `93.6 GiB` (`1,498`) | `100.84 s` | `414.3 ms` | `2.82 s` | `40.44 s` | **`43.61 s`** | **`144.96 s`** | **`164.16 s`** |
| `a2-megagpu-16g` (`VRAM+RAM-Max`, `1n`) | `0.0 GiB` (`0`) | `187.10 s` | `729.7 ms` | `22.68 s` | `41.64 s` | **`64.78 s`** | **`249.80 s`** | **`249.80 s`** |
| `a2-ultragpu-8g` (`VRAM-Max`, `1n`) | `0.0 GiB` (`0`) | `97.23 s` | `310.0 ms` | `2.60 s` | `19.30 s` | **`22.24 s`** | **`117.65 s`** | **`117.65 s`** |
| `a2-ultragpu-8g` (`VRAM+RAM-Max`, `1n`) | `0.0 GiB` (`0`) | `160.63 s` | `490.3 ms` | `43.56 s` | `19.81 s` | **`63.83 s`** | **`223.40 s`** | **`223.40 s`** |
| `a3-highgpu-8g` (`VRAM-Max`, `2n`) | `105.8 GiB` (`1,693`) | `37.73 s` | `180.0 ms` | `2.30 s` | `14.84 s` | **`17.32 s`** | **`61.32 s`** | **`70.02 s`** |
| `a3-highgpu-8g` (`VRAM+RAM-Max`, `2n`) | `264.7 GiB` (`4,240`) | `97.49 s` | `175.3 ms` | `58.17 s` | `14.86 s` | **`73.20 s`** | **`185.51 s`** | **`207.15 s`** |
| `a3-megagpu-8g` (`VRAM-Max`, `2n`) | `91.0 GiB` (`1,456`) | `36.91 s` | `174.3 ms` | `2.07 s` | `14.33 s` | **`16.60 s`** | **`71.12 s`** | **`78.24 s`** |
| `a3-megagpu-8g` (`VRAM+RAM-Max`, `2n`) | `177.2 GiB` (`2,837`) | `98.76 s` | `170.7 ms` | `56.72 s` | `14.24 s` | **`71.12 s`** | **`183.00 s`** | **`196.67 s`** |
| `a3-ultragpu-8g` (`VRAM-Max`, `2n`) | `153.9 GiB` (`2,462`) | `44.24 s` | `195.3 ms` | `2.11 s` | `19.56 s` | **`21.86 s`** | **`91.35 s`** | **`99.65 s`** |
| `a3-ultragpu-8g` (`VRAM+RAM-Max`, `2n`) | `284.7 GiB` (`4,559`) | `107.11 s` | `175.0 ms` | `81.24 s` | `19.88 s` | **`101.29 s`** | **`227.07 s`** | **`242.20 s`** |
| `a4-highgpu-8g` (`VRAM-Max`, `1n`) | `0.0 GiB` (`0`) | `67.53 s` | `225.3 ms` | `2.19 s` | `25.77 s` | **`28.15 s`** | **`94.37 s`** | **`94.37 s`** |
| `a4-highgpu-8g` (`VRAM+RAM-Max`, `1n`) | `0.0 GiB` (`0`) | `160.68 s` | `207.0 ms` | `113.37 s` | `25.74 s` | **`139.28 s`** | **`299.17 s`** | **`299.17 s`** |

*(Note: On `2n` warm pools, the replacement container starts on the peer node while the source node is still completing `Post-Dump GCS Tail`, so `Post-Start Restore` includes `LiveTail` overlap waiting for source `SnapshotSaved` commit before `Remaining GCS Download` runs; on `1n` pools, `Prestage` begins downloading as soon as `spec.nodeName` is bound slightly ahead of container start.)*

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

1. **`48.02 h` `Gemma 2` (`2B` / `9B` / `27B` `FSDP` / `DDP`) Organic GCE Spot Soak (`v0.1.0`):**
   - Submitted `6` `8-GPU` workloads across direct Kubernetes (`Job` on `a3-megagpu-8g`, `JobSet` on `g4-standard-384`, `PyTorchJob` on `a2-ultragpu-8g`), single-cluster Kueue (`a3-megagpu-8g`), and MultiKueue (`g2-standard-96` and `a3-ultragpu-8g`): `5` workloads ran on active `8-GPU` Spot hosts (`a2-ultragpu-8g` Spot was stocked out; MultiKueue workloads failed over cleanly across initial regional stockouts and ran `46+ h`).
   - Recorded **`0` false triggers, flat `~13-15 MiB` `hibernaut-agent` RSS, and `1` organic `8-GPU` GCE Spot preemption + cross-zone warm restore on `g4-standard-384`** (`774.9 GiB` compressed state saved in **`49.408 s`**, restored in **`64.780 s`** with `11.036 s` local `CRIU`+`CuInterpose` execution across `us-east1-d -> us-east1-b` at step `434`, `0` `NaN`/`Inf` errors).
2. **`48.11 h` High-Churn Multi-GPU `FSDP` `Gemma 2` (`2B` / `9B` / `27B` `FULL_SHARD` & `SHARD_GRAD_OP`) Organic GCE Spot Soak (`v0.1.1`):**
   - Deployed `8` sharded multi-GPU `FSDP` workloads across `52` Spot GPUs spanning `7` Spot GPU machine types across `6` accelerator families (`a3-megagpu-8g`, `a3-highgpu-8g`, `a3-ultragpu-8g` on `COS`, `g4-standard-384`, `g4-standard-192` `4x RTX PRO 6000`, `a2-highgpu-8g` `8x A100-40GB`, and `g2-standard-48` `4x L4`), with static sharded VRAM `1.6x - 5.2x` single-GPU capacity in `85% - 98.8%` saturated GCE Spot zones.
   - Observed **`19` real organic GCE hypervisor Spot preemptions (`0` synthetic triggers, `19/19` [`100%`] checkpoint saves committed cleanly, `16/16` [`100%`] homogeneous multi-GPU warm restores + `2` saves right at the `48 h` cutoff + `1` cross-patch-wave `GatePreflight` `ColdRestart`, `0` unexpected homogeneous cold restarts, `0` post-restore `NaN`/Inf/checksum errors, `13` superseded multi-hop snapshots auto-pruned by `N-1` GC, and byte-for-byte `VmRSS == VmHWM` [`12.61 - 14.66 MiB` / `12,912 - 15,012 KiB`, `101 - 163` FDs, `0` restarts] at `T=48.1h`)**:
     - **`8` Consecutive Multi-Hop NVLink Warm Restores on `8x A100-40GB` (`a2-highgpu-8g`, `Gemma 2 9B` `FULL_SHARD`, `~304.7 GiB` snapshot / `145.65 GiB` static sharded VRAM):** `9/9` real organic Spot preemptions saved in **`72.68 s - 95.49 s`** (`14.74 s - 16.09 s` `DtoH`, `28.78 s - 37.60 s` local dump, `peers=8`) and `8/8` warm-restored in **`21.71 s - 23.21 s`** local (`11.41 s - 11.73 s` `HtoD`, `60.22 s - 66.28 s` GCS pre-stage download; `+1` saved right at the `48 h` cutoff) across `2.44 TiB` cumulative restored state (`step 39,207+`, `loss 2.515 -> 0.230`, `0` cold restarts, `0` latency drift).
     - **`651.7 GiB` `8x RTX PRO 6000` (`g4-standard-384`, `Gemma 2 27B` `FULL_SHARD`, `413.66 GiB` static / `515.08 GiB` peak VRAM) & `228.6 GiB` `4x RTX PRO 6000` (`g4-standard-192`, `Gemma 2 9B` `FULL_SHARD`) `JobSet`s:** Organic Spot preemptions saved in **`56.80 s`** (`10.11 s` `DtoH`, `17.96 s` dump, `11,770 MiB/s` = `94.2 Gbps` upload) and **`26.13 s`** (`4.07 s` `DtoH`, `7.31 s` dump, `8,985 MiB/s` = `71.9 Gbps` upload), warm-restoring in **`56.53 s`** (`8.92 s` `HtoD`, `44.63 s` / `14,945 MiB/s` = `119.6 Gbps` pre-stage download, step `7,051 -> 7,052`) and **`16.92 s`** (`3.34 s` `HtoD`, `16.80 s` / `13,929 MiB/s` = `111.4 Gbps` pre-stage download, step `16,619 -> 16,620`).
     - **`4`-Hop `mp.spawn` (`LOCAL_WORLD_SIZE` Unset, incl. `15 h` GCS Hibernation) & Trans-Pacific `MultiKueue` Warm Restore on `4x L4` (`g2-standard-48`, `Gemma 2 2B` `FULL_SHARD`, `71.1 - 94.1 GiB` snapshot):** `8/8` real organic Spot preemptions saved in **`27.11 s - 45.16 s`** (`6.41 s - 7.99 s` `DtoH`, `peers=4` auto-discovered), completing `4` intra-region `PyTorchJob` + `mp.spawn` warm restores in **`9.33 s - 10.45 s`** local (including seamless recovery after a `15 h` zonal Spot stockout hibernation) plus `2` `MultiKueue` warm restores including a **trans-Pacific cross-cluster failover (`asia-southeast1-c -> us-east7-b`) restored in `14.68 s` local (`3.93 s` `HtoD`, `72.60 s` trans-Pacific GCS download, step `5,609 -> 5,610`, `all_same_step=True`, `NaN=0`)**.
     - **Cross-Pacific `MultiKueue` Compatibility Preflight Across Staggered GKE `RAPID` Patch Waves (`4x L4` `us-west4-c -> asia-southeast1-b`):** Earlier on that `MultiKueue` workload, an organic Spot preemption saved cleanly in **`43.813 s`** (`7.68 s` `DtoH`) and failed over across stocked-out regions to `asia-southeast1-b`, where `GatePreflight` detected staggered GKE `RAPID` node patch versions (`kernel 6.8.0-1062-gke / driver 580.65.06` vs `kernel 6.8.0-1066-gke / driver 580.178.04`) in **`5.635 s`** (`0` wasted chunk downloads across the Pacific), cleanly executed `fallbackPolicy=ColdRestart`, and subsequently warm-restored twice across aligned `1.37.1-gke.3020000` worker pools (`ase1-b -> ase1-c -> use7-b`).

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
