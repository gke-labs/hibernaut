# Performance and benchmark reference

This page reports measured checkpoint and restore times for Hibernaut on GKE Standard Spot GPU machine types, and explains how they were measured. Use it with the [sizing guide](./known-issues.md#2-9-sku-state-sizing-guide-against-the-107-s-gce-spot-preemption-budget) to check whether your workload state fits the GCE Spot preemption budget.

**Test platform:** GKE Standard 1.37 (Ubuntu and Container-Optimized OS containerd node images), GKE-managed NVIDIA R580 or later drivers, and CRIU built from upstream development snapshot `f3c21d7092fc81a4a4b7751f6bb6d190e2c7b03b` (after v4.2.1).

> [!NOTE]
> Sections 1 to 6 report the `v0.1.2` 9-SKU benchmark and 48 h Spot soak, measured in November 2026. The [`v0.2.0` verification results](#v020-verification-results) were measured in December 2026 on the final `v0.2.0` runtime code. The [`v0.2.1` verification results](#v021-verification-results) and the `v0.2.1` 36.10 h soak in [section 4](#4-multi-day-organic-gce-spot-soak-validation) reflect point-in-time test runs completed on 2026-12-14 on the final `v0.2.1` runtime code (with the `a2-ultragpu-8g` Flex-Start check and 8-family CPU-only envelope measured immediately prior to the final release-candidate freeze). Measurements reflect point-in-time test runs on the listed configurations; actual save and restore times vary by workload memory layout, region, bucket bandwidth, and cluster conditions.

## v0.2.1 verification results

### 8-GPU single-digest non-regression check

All 6 re-measured 8-GPU machine types ran on the single frozen `v0.2.1` release-candidate image digest against regional Cloud Storage Standard buckets (LiveTail off on the `a3-*` / `a4-*` benchmark harness; `g2-standard-96` and `g4-standard-384` cross-node across 2-node pools). All 13 cycles (12 VRAM-Max plus 1 VRAM+RAM-Max) restored warm with bit-exact GPU and host checksums, 0 cold restarts, 0 NVIDIA Xids, 0 OOM kills, and 0 memory cgroup rejections. Every SKU saved faster than its `v0.2.0` measurement.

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

1. Save deltas versus `v0.2.0` (from exact cycle means): `a4-highgpu-8g` -5.40% (DtoH -3.84%), `a3-ultragpu-8g` VRAM-Max -4.20% (DtoH -4.55%, restore -22.14%), `a3-ultragpu-8g` VRAM+RAM-Max -4.93% (DtoH -7.46%, restore -19.47%, eviction only, upload 16.36 GiB/s inside the 14.0 to 16.8 GiB/s class), `a3-megagpu-8g` -10.35% (DtoH -2.10%), `a3-highgpu-8g` -10.15% (DtoH +0.75%), `g4-standard-384` -2.45% vs. `us-east5-a` / -5.58% vs. `europe-north1-c` (slightly smaller 657.3 GiB logical size vs. 664.7 GiB), `g2-standard-96` -8.80% (165.2 GiB vs. 169.1 GiB). For `g4-standard-384` and `g2-standard-96`, the parenthesized DtoH value reports GPU `save_allocations` (total DtoH including overhead was 5.05 s and 10.09 s).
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
- **Integrity & status:** **0** Xid 119/62 errors, **0** integrity failures, **0** cold restarts. `a2-ultragpu-8g` remains **Experimental** in `v0.2.1` because a 12 h soak was not run.

### x86_64 CPU-only envelope and NIC-egress lookup

All 8 x86_64 CPU families were benchmarked across **211 of 211** cycles (**75 of 75** cells) with 0 cold restarts, 0 OOM kills, and 0 checksum failures (full-buffer parallel BLAKE2b-256 verification; Linux `6.18.60+`; regional Cloud Storage buckets). Compressible payloads achieved a 2.99x ratio under adaptive `zstd` (`SpeedFastest`); incompressible payloads achieved 1.00x (bypassing `zstd`). Kueue preemption cells ran 3 cycles each (`terminationGracePeriodSeconds: 300`, observed 290 s capture budget); real 120 s Spot preemption cells ran 1 cycle each (`simulate-maintenance-event`, observed 106.97 s to 106.98 s capture budget, 85% margin bar 90.9 s, all 7 confirmed in Cloud Audit logs).

Values below are **median save times** in seconds (`compressible / incompressible`):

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
3. **Cross-family restore refusal (`c3d` -> `n2d`):** Forced cross-family restore from `c3d` (AMD Genoa) to `n2d` (AMD Milan) in `us-east5` was refused in **517 ms** during preflight before any chunk download on missing `avx512_*` / `gfni` / `xsaves` CPU features. The target node was added to `status.incompatibleRestoreNodes` with 0 `restoreAttempts` charged and no `SIGILL`; the replacement Pod stayed `Pending` in `Migrating` phase because the 3-minute automatic `IncompatibleAcceleratorFallback` cold-restart timer applies only to GPU `status.incompatibleAccelerators`.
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

### Experimental CPU-only workloads (x86_64)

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

Organic soaks run real training workloads on Spot capacity for 36 to 48 hours and count every preemption that GCE triggers on its own separately from controlled and simulated preemptions:

1. **36.10 h high-coverage organic soak (`v0.2.1`):** 7 concurrent workload scenarios ran from `2026-12-13T08:25:03Z` to `2026-12-14T20:30:59Z` (0 code edits) across 8 active GKE `1.37.3-gke.1094000` worker clusters (within a 12-worker fleet rolled out to the frozen release-candidate digest) plus a MultiKueue manager (`1.36.6-gke.1146000`):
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

2. **36.13 h multi-workload Spot soak (`v0.2.0`):** 7 concurrent workload scenarios ran on 9 GKE 1.37 clusters in 9 regions plus a MultiKueue manager: 8-GPU FSDP training as a JobSet (g4-standard-384, Zonal Rapid Storage) and as a PyTorchJob with `mp.spawn` (a3-megagpu-8g); eight 1-GPU Indexed Job and JobSet Pods co-packed on g2-standard-96 and g2-standard-48 nodes; Kueue Topology Aware Scheduling with `restartPolicy: Never` and `OnFailure`, a Kueue PodGroup, and a CUDA workload that exits right after each restore (g4-standard-384 and a2-highgpu-2g); MultiKueue cross-region failover (g2-standard-96 and g4-standard-192); and Experimental CPU-only workloads (n4, n2d, and e2).
   - The soak recorded 118 real preemptions: 43 organic GCE Spot preemptions across 15 Spot VMs, 8 Kueue evictions of sibling Pods that followed organic Spot preemptions, 62 controlled Kueue priority, manual-trigger, and MultiKueue preemptions, 4 GCE `simulate-maintenance-event` preemptions, and 1 GKE node-upgrade eviction.
   - 114 preemptions warm-restored with 0 checksum or NaN errors and 0 `SnapshotSuperseded` events, including 78 of 78 on the co-packed 1-GPU Pods, 29 of 29 on the Topology Aware Scheduling, PodGroup, and exit-after-restore workloads, and 2 of 2 cross-region MultiKueue warm failovers (158.5 GiB across the US in 53.33 s and 135.0 GiB within Europe in 30.48 s, with 0 overlapping running Pods). A 616.4 GiB cross-zone restore from Zonal Rapid Storage took 39.98 s.
   - The other 4 preemptions cold-restarted as designed: in 3, the replacement node ran a different kernel or NVIDIA driver version after a GKE auto-upgrade, so the compatibility check refused the warm restore; in 1, the Zonal Rapid bucket reached its `rapid_zonal_bytes` quota, so Hibernaut stopped the upload and removed the partial snapshot in 576 ms. One more cold restart followed a `SIGBUS` in one rank of an 8-GPU workload, 6.8 h after its last warm restore, while GKE reinstalled the NVIDIA driver on that node during a control-plane upgrade. The timing points to the driver reinstall, but the cause was not conclusively proven; because that test cluster ran with `maxFallbackSnapshots: 0`, no previous snapshot was left to restore.
   - A forced controller leader failover completed in 18.13 s without disrupting a running 8x H100 workload. From hour 12 to hour 36, the highest controller RSS at each check stayed between 99.6 MiB and 120.7 MiB, with at most 28 open FDs, 0 controller or agent restarts, and 0 Kubernetes API authorization failures for Hibernaut service accounts.
3. **48.22 h high-churn organic Spot soak (`v0.1.2`):** 8 sharded multi-GPU FSDP Gemma 2 workloads (2B, 9B, and 27B) ran across 5 GPU SKUs (a3-megagpu-8g, a3-highgpu-8g, g4-standard-384, g4-standard-192, g2-standard-48, and a2-highgpu-8g) on GKE 1.37 Spot clusters. 7 workloads ran through T=48 h (278,280 training steps); 1 Kueue PodGroup workload (4x RTX PRO 6000) was parked at Hour 19 after isolating a webhook-ordering `kueue.x-k8s.io/role-hash` mismatch that is fixed in `v0.1.2` via the default `z-hibernaut-webhook` name (live-verified on Kueue `v0.19.10`).
   - GCE triggered 20 organic Spot preemptions, with 19 warm restores, 0 `SnapshotSuperseded` events, 0 NaN or checksum errors after restore, and flat daemon RSS and FDs across 238 15-minute samples.
   - On 8x RTX PRO 6000 (g4-standard-384, Gemma 2 27B JobSet using GCS Zonal Rapid Storage XML with `roles/storage.objectAdmin` only), 10 organic preemptions completed 10 of 10 warm restores (peak 16,865 MiB/s, 53.97 s to 58.62 s restores), including 2 mid-restore organic preemptions with 0 cold restarts and clean N-1 rollback when a 651.8 GiB fallback snapshot plus new upload hit the default 1 TiB `rapid_zonal_bytes` quota.
   - On 8x H100 (a3-highgpu-8g, Gemma 2 27B single-cluster Kueue Job), 2 of 2 organic preemptions warm-restored (612.7 GiB to 620.8 GiB, peak 12,487 MiB/s), including recovery after a 2.2 h regional Spot stockout.
   - On 4x L4 (g2-standard-48, Gemma 2 2B), a custom CRD workload (`hibernaut.gke.io/workload-key` with `max-fallback-snapshots: "0"`) warm-restored in 10.34 s and kept 0 leftover GCS objects for 44 h; a MultiKueue workload completed a 3-cluster trans-continental round-trip (us-west4 to europe-west2 to us-east1) with 0 cold restarts and 77.1 GiB of cross-region GC.
   - On 4x RTX PRO 6000 (g4-standard-192, Gemma 2 9B MultiKueue), 4 organic preemptions completed 2 cross-continent warm failovers (including recovering a 4.66 h-old 228.7 GiB snapshot across the Atlantic in 71.97 s) and 3 root-caused cold restarts: 1 from multi-rank quiesce cleanup timeout at Hour 4, and 2 when a dying physical GCE GPU raised hardware `Xid 79` twice on us-east5 before GKE cordoned the host (`v0.2.0` addresses both with parallel multi-rank quiesce cleanup and hard node avoidance after host GPU faults).
   - Direct Job (a3-megagpu-8g, 124,770 steps) and PyTorchJob `mp.spawn` (a2-highgpu-8g, 50,540 steps) ran continuously for 48 h with 0 organic preemptions.
4. **48.11 h high-churn multi-GPU FSDP soak (`v0.1.1`):** 8 sharded multi-GPU FSDP Gemma 2 workloads (2B, 9B, and 27B) ran on 52 Spot GPUs across 7 machine types and 6 accelerator families (a3-megagpu-8g, a3-highgpu-8g, a3-ultragpu-8g on COS, g4-standard-384, g4-standard-192 with 4x RTX PRO 6000, a2-highgpu-8g, and g2-standard-48 with 4x L4), in high-churn Spot zones.
   - GCE triggered 19 organic Spot preemptions. All 19 checkpoints committed. All 16 homogeneous multi-GPU restores were warm; 2 saves happened at the 48 h cutoff, and 1 cross-region move cold-restarted because the source and target nodes ran different GKE node patch versions. There were 0 unexpected cold restarts, 0 NaN or checksum errors after restore, and 0 daemon restarts.
   - On 8x A100 40GB (a2-highgpu-8g, Gemma 2 9B, about 304.7 GiB snapshots), 9 preemptions saved in 72.68 s to 95.49 s, and 8 warm restores completed locally in 21.71 s to 23.21 s, covering 2.44 TiB of cumulative restored state.
   - On 8x RTX PRO 6000 (g4-standard-384, Gemma 2 27B, 651.7 GiB) and 4x RTX PRO 6000 (g4-standard-192, Gemma 2 9B, 228.6 GiB) JobSets, preemptions saved in 56.80 s and 26.13 s and warm-restored in 56.53 s and 16.92 s.
   - On 4x L4 (g2-standard-48, Gemma 2 2B, 71.1 GiB to 94.1 GiB), a PyTorchJob using `mp.spawn` without `LOCAL_WORLD_SIZE` saved 8 preemptions in 27.11 s to 45.16 s. It completed 4 in-region warm restores in 9.33 s to 10.45 s, including one after a 15 h zonal Spot stockout, and 2 MultiKueue warm restores, including a cross-Pacific move from asia-southeast1-c to us-east7-b that restored locally in 14.68 s.
   - Earlier on the same MultiKueue workload, a move from us-west4-c to asia-southeast1-b reached nodes on a different GKE node patch version (kernel 6.8.0-1062-gke with driver 580.65.06, versus kernel 6.8.0-1066-gke with driver 580.178.04). The compatibility preflight refused the warm restore in 5.635 s without downloading any snapshot data, and the workload cold-restarted as configured. Later moves between aligned node versions restored warm.
5. **48.02 h Gemma 2 soak (`v0.1.0`):** 6 8-GPU workloads ran across direct Job (a3-megagpu-8g), JobSet (g4-standard-384), PyTorchJob (a2-ultragpu-8g), single-cluster Kueue (a3-megagpu-8g), and MultiKueue (g2-standard-96 and a3-ultragpu-8g). Five ran on Spot hosts; a2-ultragpu-8g Spot capacity was unavailable, and the MultiKueue workloads failed over across initial regional stockouts and ran for more than 46 h. The soak recorded 0 false triggers and 1 organic 8-GPU preemption on g4-standard-384, which saved 774.9 GiB of compressed state in 49.408 s and restored across zones, from us-east1-d to us-east1-b, in 64.780 s, with 0 NaN or Inf errors.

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
